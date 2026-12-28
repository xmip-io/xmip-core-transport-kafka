//! What a member asks its group's coordinator, each one request and its
//! answer. An error the group's own state explains
//! is the caller's to judge, so each answers the broker's code.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use codec::cursor::Cursor;
use codec::writer::ByteWriter;
use transport::error::Result;

use super::sharing::{CONSUMER, Divided, RANGE, assignment, subscribed};
use crate::client::{Client, broker_error};
use crate::metadata::broker;
use crate::wire::{
    API_FIND_COORDINATOR, API_HEARTBEAT, API_JOIN_GROUP, API_LEAVE_GROUP, API_OFFSET_COMMIT,
    API_OFFSET_FETCH, API_SYNC_GROUP, Kafka, KafkaWrite, each,
};

/// How long a coordinator keeps a member it hears nothing from, and how
/// long it waits for every member to join again: Kafka's own client's
/// session. A Message carried for longer costs the member its partitions,
/// and the next member reads it again.
pub(super) const SESSION: Duration = Duration::from_secs(45);

/// [`SESSION`] as the wire counts it, in milliseconds.
const SESSION_MILLIS: i32 = 45_000;

/// A member of a group in one of its generations.
#[derive(Clone, Copy, Debug)]
pub(super) struct Standing<'a> {
    pub(super) group: &'a str,
    pub(super) member: &'a str,
    pub(super) generation: i32,
}

/// What a join answered: the member's name, and, where it is the leader,
/// every member with the topics it reads.
#[derive(Debug)]
pub(super) struct Joined {
    pub(super) error: i16,
    pub(super) generation: i32,
    pub(super) member: String,
    pub(super) leads: bool,
    pub(super) members: BTreeMap<String, BTreeSet<String>>,
}

/// The coordinator of `group`, as `host:port` (`FindCoordinator` v0).
pub(super) fn coordinator(client: &mut Client, group: &str) -> Result<String> {
    client.renewed()?;
    let mut body = Vec::new();
    body.nullable_string(Some(group))?;
    let answer = client.call(API_FIND_COORDINATOR, 0, &body)?;
    let mut reader = Cursor::new(&answer);
    let error = reader.i16_be()?;
    if error != 0 {
        return Err(broker_error(
            error,
            &format!("the coordinator of the group {group}"),
        ));
    }
    broker(&mut reader).map(|(_, address)| address)
}

/// `JoinGroup` v4 as `member`, no name the first time, subscribed as
/// `subscription` says: answered once every member has joined, and one with
/// no name at once, with the name to join by.
pub(super) fn join(
    client: &mut Client,
    (group, member): (&str, &str),
    subscription: &[u8],
) -> Result<Joined> {
    client.renewed()?;
    let mut body = Vec::new();
    body.nullable_string(Some(group))?
        .i32_be(SESSION_MILLIS)
        .i32_be(SESSION_MILLIS)
        .nullable_string(Some(member))?
        .nullable_string(Some(CONSUMER))?
        .count(1)?
        .nullable_string(Some(RANGE))?
        .nullable_bytes(Some(subscription))?;
    let answer = client.waiting_longer(SESSION, |client| client.call(API_JOIN_GROUP, 4, &body))?;
    let mut reader = Cursor::new(&answer);
    reader.i32_be()?; // throttle
    let error = reader.i16_be()?;
    let generation = reader.i32_be()?;
    reader.nullable_string()?; // the assignor, the one offered
    let leader = reader.nullable_string()?.unwrap_or_default();
    let member = reader.nullable_string()?.unwrap_or_default();
    let mut members = BTreeMap::new();
    for _ in 0..reader.count()? {
        let name = reader.nullable_string()?.unwrap_or_default().to_owned();
        let topics = subscribed(reader.nullable_bytes()?.unwrap_or_default());
        members.insert(name, topics);
    }
    Ok(Joined {
        error,
        generation,
        member: member.to_owned(),
        leads: leader == member,
        members,
    })
}

/// `SyncGroup` v0: the leader hands in every member's share, and each
/// member is answered its own.
pub(super) fn sync(
    client: &mut Client,
    standing: Standing<'_>,
    shares: &Divided,
) -> Result<(i16, Vec<u8>)> {
    client.renewed()?;
    let mut body = Vec::new();
    stood(&mut body, standing)?.count(shares.len())?;
    for (member, share) in shares {
        body.nullable_string(Some(member))?
            .nullable_bytes(Some(&assignment(share)?))?;
    }
    let answer = client.waiting_longer(SESSION, |client| client.call(API_SYNC_GROUP, 0, &body))?;
    let mut reader = Cursor::new(&answer);
    let error = reader.i16_be()?;
    let given = reader.nullable_bytes()?.unwrap_or_default().to_vec();
    Ok((error, given))
}

/// `Heartbeat` v0: the member is still here, and hears whether its group
/// is joining again.
pub(super) fn heartbeat(client: &mut Client, standing: Standing<'_>) -> Result<i16> {
    client.renewed()?;
    let mut body = Vec::new();
    stood(&mut body, standing)?;
    let answer = client.call(API_HEARTBEAT, 0, &body)?;
    Ok(Cursor::new(&answer).i16_be()?)
}

/// `LeaveGroup` v0: the member's partitions go to the others now, and not
/// once its session ends.
pub(super) fn leave(client: &mut Client, (group, member): (&str, &str)) -> Result<i16> {
    client.renewed()?;
    let mut body = Vec::new();
    body.nullable_string(Some(group))?
        .nullable_string(Some(member))?;
    let answer = client.call(API_LEAVE_GROUP, 0, &body)?;
    Ok(Cursor::new(&answer).i16_be()?)
}

/// `OffsetCommit` v2: the group stands at each of `moved`, a partition of
/// `topic` and the offset read next. The first error answered, 0 for none.
pub(super) fn commit(
    client: &mut Client,
    standing: Standing<'_>,
    (topic, moved): (&str, &[(i32, i64)]),
) -> Result<i16> {
    client.renewed()?;
    let mut body = Vec::new();
    body.nullable_string(Some(standing.group))?
        .i32_be(standing.generation)
        .nullable_string(Some(standing.member))?
        .i64_be(-1) // kept as long as the broker keeps any
        .count(1)?
        .nullable_string(Some(topic))?
        .count(moved.len())?;
    for (partition, offset) in moved {
        body.i32_be(*partition)
            .i64_be(*offset)
            .nullable_string(None)?;
    }
    let answer = client.call(API_OFFSET_COMMIT, 2, &body)?;
    let mut first = 0;
    each(&mut Cursor::new(&answer), topic, |reader| {
        reader.i32_be()?;
        let error = reader.i16_be()?;
        if first == 0 {
            first = error;
        }
        Ok(())
    })?;
    Ok(first)
}

/// `OffsetFetch` v1: where the group stands in each of `partitions` of
/// `topic`; a partition it never committed is left out.
pub(super) fn committed(
    client: &mut Client,
    group: &str,
    (topic, partitions): (&str, &BTreeSet<i32>),
) -> Result<BTreeMap<i32, i64>> {
    client.renewed()?;
    let mut body = Vec::new();
    body.nullable_string(Some(group))?
        .count(1)?
        .nullable_string(Some(topic))?
        .count(partitions.len())?;
    for partition in partitions {
        body.i32_be(*partition);
    }
    let answer = client.call(API_OFFSET_FETCH, 1, &body)?;
    let mut stands = BTreeMap::new();
    each(&mut Cursor::new(&answer), topic, |reader| {
        let partition = reader.i32_be()?;
        let offset = reader.i64_be()?;
        reader.nullable_string()?; // metadata
        let error = reader.i16_be()?;
        if error != 0 {
            return Err(broker_error(error, "where the group stands"));
        }
        if offset >= 0 {
            stands.insert(partition, offset);
        }
        Ok(())
    })?;
    Ok(stands)
}

/// The group, generation and member a request opens with.
fn stood<'a>(body: &'a mut Vec<u8>, standing: Standing<'_>) -> Result<&'a mut Vec<u8>> {
    body.nullable_string(Some(standing.group))?
        .i32_be(standing.generation)
        .nullable_string(Some(standing.member))
}
