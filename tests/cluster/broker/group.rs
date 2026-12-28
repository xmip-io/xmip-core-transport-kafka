//! The cluster's one consumer group: its members named and joined, their
//! shares handed on, and where it stands kept.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::MutexGuard;
use std::time::Duration;

use codec::cursor::Cursor;
use codec::writer::ByteWriter;
use transport::error::{Result, protocol_error};
use xcore::lock::Locked;
use xmip_core_transport_kafka::wire::{
    ILLEGAL_GENERATION, Kafka, KafkaWrite, MEMBER_ID_REQUIRED, REBALANCE_IN_PROGRESS,
    UNKNOWN_MEMBER_ID,
};

use super::{Cluster, State, TOPIC};

#[derive(Default)]
pub(super) struct Group {
    pub(super) generation: i32,
    pub(super) named: u32,
    /// The members given a name and not joined yet.
    pub(super) expected: BTreeSet<String>,
    pub(super) members: BTreeMap<String, Vec<u8>>,
    pub(super) joining: BTreeSet<String>,
    pub(super) rebalancing: bool,
    pub(super) shares: Option<BTreeMap<String, Vec<u8>>>,
    pub(super) stands: BTreeMap<i32, i64>,
}

/// A member, the generation it joined and every member's subscription.
type Joined = (String, i32, BTreeMap<String, Vec<u8>>);

impl Group {
    /// The next generation, once every member has joined.
    pub(super) fn complete(&mut self) {
        if self.rebalancing && self.joining.iter().eq(self.members.keys()) {
            self.generation += 1;
            self.rebalancing = false;
            self.joining.clear();
            self.shares = None;
        }
    }

    pub(super) fn judged(&self, generation: i32, member: &str) -> i16 {
        if !self.members.contains_key(member) {
            UNKNOWN_MEMBER_ID
        } else if self.rebalancing {
            REBALANCE_IN_PROGRESS
        } else if generation != self.generation {
            ILLEGAL_GENERATION
        } else {
            0
        }
    }
}

impl Cluster {
    pub(super) fn join(&self, asked: &mut Cursor<'_>, answer: &mut Vec<u8>) -> Result<()> {
        asked.nullable_string()?;
        asked.skip(8)?; // session and rebalance
        let member = asked.nullable_string()?.unwrap_or_default().to_owned();
        asked.nullable_string()?;
        asked.count()?;
        if asked.nullable_string()? != Some("range") {
            return Err(protocol_error("the assignor every client offers is range"));
        }
        let subscription = asked.nullable_bytes()?.unwrap_or_default().to_vec();
        answer.i32_be(0);
        let refused = |answer: &mut Vec<u8>, error, member: &str| -> Result<()> {
            answer.i16_be(error).i32_be(-1);
            for named in ["", "", member] {
                answer.nullable_string(Some(named))?;
            }
            answer.count(0)?;
            Ok(())
        };
        if member.is_empty() {
            // As a broker does since KIP-394: the name first, at once.
            let group = &mut self.state.locked().group;
            group.named += 1;
            let member = format!("member-{}", group.named);
            group.expected.insert(member.clone());
            return refused(answer, MEMBER_ID_REQUIRED, &member);
        }
        let Some((member, generation, members)) = self.joined(member, subscription) else {
            return refused(answer, UNKNOWN_MEMBER_ID, "");
        };
        let leader = members.keys().next().cloned().unwrap_or_default();
        answer
            .i16_be(0)
            .i32_be(generation)
            .nullable_string(Some("range"))?
            .nullable_string(Some(&leader))?
            .nullable_string(Some(&member))?;
        if leader != member {
            answer.count(0)?;
            return Ok(());
        }
        answer.count(members.len())?;
        for (name, subscription) in &members {
            answer
                .nullable_string(Some(name))?
                .nullable_bytes(Some(subscription))?;
        }
        Ok(())
    }

    /// The state once it is no longer `quiet`, or after the 100 ms a fetch
    /// asks a broker to hold it; never, where the broker fell silent.
    pub(super) fn waited(&self, quiet: impl Fn(&mut State) -> bool) -> MutexGuard<'_, State> {
        let state = self.state.locked();
        let most = Duration::from_millis(100);
        let waited = self.changed.wait_timeout_while(state, most, quiet);
        let mut state = waited.expect("the lock").0;
        if state.silent {
            state.unanswered += 1;
        }
        let waited = self.changed.wait_while(state, |state| state.silent);
        waited.expect("the lock")
    }

    /// The member, its generation and every member, once all have joined;
    /// `None` where the group knows no such member.
    fn joined(&self, member: String, subscription: Vec<u8>) -> Option<Joined> {
        let mut state = self.state.locked();
        let group = &mut state.group;
        if !group.expected.remove(&member) && !group.members.contains_key(&member) {
            return None;
        }
        let before = group.generation;
        group.members.insert(member.clone(), subscription);
        group.joining.insert(member.clone());
        group.rebalancing = true;
        group.complete();
        drop(state);
        self.changed.notify_all();
        let (generation, members) = self.until(
            |state| state.group.generation != before,
            |state| (state.group.generation, state.group.members.clone()),
        );
        Some((member, generation, members))
    }

    pub(super) fn sync(&self, asked: &mut Cursor<'_>, answer: &mut Vec<u8>) -> Result<()> {
        asked.nullable_string()?;
        asked.i32_be()?;
        let member = asked.nullable_string()?.unwrap_or_default().to_owned();
        let mut shares = BTreeMap::new();
        for _ in 0..asked.count()? {
            let name = asked.nullable_string()?.unwrap_or_default().to_owned();
            shares.insert(name, asked.nullable_bytes()?.unwrap_or_default().to_vec());
        }
        if !shares.is_empty() {
            self.state.locked().group.shares = Some(shares);
            self.changed.notify_all();
        }
        let given = self.until(
            |state| state.group.shares.is_some(),
            |state| state.group.shares.as_ref()?.get(&member).cloned(),
        );
        answer
            .i16_be(0)
            .nullable_bytes(Some(&given.unwrap_or_default()))?;
        Ok(())
    }

    pub(super) fn commit(&self, asked: &mut Cursor<'_>, answer: &mut Vec<u8>) -> Result<()> {
        asked.nullable_string()?;
        let generation = asked.i32_be()?;
        let member = asked.nullable_string()?.unwrap_or_default().to_owned();
        asked.i64_be()?;
        asked.count()?;
        asked.nullable_string()?;
        let count = asked.count()?;
        let group = &mut self.state.locked().group;
        let error = group.judged(generation, &member);
        answer
            .count(1)?
            .nullable_string(Some(TOPIC))?
            .count(count)?;
        for _ in 0..count {
            let (partition, at) = (asked.i32_be()?, asked.i64_be()?);
            asked.nullable_string()?;
            // A group joining again still takes where its members stood.
            if error == 0 || error == REBALANCE_IN_PROGRESS {
                group.stands.insert(partition, at);
                answer.i32_be(partition).i16_be(0);
            } else {
                answer.i32_be(partition).i16_be(error);
            }
        }
        Ok(())
    }

    pub(super) fn committed(&self, asked: &mut Cursor<'_>, answer: &mut Vec<u8>) -> Result<()> {
        asked.nullable_string()?;
        asked.count()?;
        asked.nullable_string()?;
        let count = asked.count()?;
        answer
            .count(1)?
            .nullable_string(Some(TOPIC))?
            .count(count)?;
        let stands = &self.state.locked().group.stands;
        for _ in 0..count {
            let partition = asked.i32_be()?;
            answer
                .i32_be(partition)
                .i64_be(stands.get(&partition).copied().unwrap_or(-1))
                .nullable_string(None)?
                .i16_be(0);
        }
        Ok(())
    }
}
