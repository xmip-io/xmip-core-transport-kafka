//! A Receive Location as a member of a consumer group: the coordinator
//! shares the topic's partitions among the members and keeps where the
//! group stands in each, so nodes added share the work, and a node that
//! goes leaves its partitions to the others, each read on from there.
//!
//! **What the group is told is what Xmip has made durable.** Each partition
//! has its own cursor ([`Reading`]), which a record's acknowledgement
//! moves after the runtime's whole receive cycle; the next receive commits
//! where the cursors stand, before it fetches, and so does the end of this
//! transport, which then leaves the group. A record committed was
//! received; one received and not committed is read again, by whichever
//! member has its partition then, and the Ledger knows it by its topic,
//! partition and offset.
//!
//! **Nothing runs between receives.** A receive says the member is there
//! when [`BEAT`] has passed on the node's clock, and hears that way that
//! the group is joining again. A member silent for its session
//! (`asking::SESSION`) — a node that went, or one carrying a Message for
//! longer — loses its partitions, and joins again at its next receive.
//!
//! A partition the group never committed is read from its beginning, so
//! nothing it holds is passed over.

mod asking;
mod fetching;
mod generation;
mod leaving;
mod sharing;
mod stopping;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use transport::Arrived;
use transport::error::{Result, TransportError};
use transport::pool::Pooled;
use xcore::clock::nanos;
use xcore::lock::Locked;

use self::asking::{Joined, Standing};
use self::fetching::{Fetching, Leaders};
use self::generation::{Generation, shares_from};
use self::sharing::Divided;
use self::stopping::Stopping;
use crate::client::{Client, broker_error};
use crate::security::Security;
use crate::wire::{
    ILLEGAL_GENERATION, MEMBER_ID_REQUIRED, REBALANCE_IN_PROGRESS, UNKNOWN_MEMBER_ID,
};

/// How often a member says it is there, and hears whether its group is
/// joining again: as Kafka's own client does.
const BEAT: Duration = Duration::from_secs(3);

/// What a member connects by, and reads.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Dialing<'a> {
    /// The technology whose origins the arrivals carry.
    pub(crate) technology: &'static str,
    pub(crate) bootstrap: &'a str,
    pub(crate) topic: &'a str,
    /// The `client.id`.
    pub(crate) client: &'a str,
    pub(crate) timeout: Option<Duration>,
    pub(crate) security: &'a Arc<Security>,
}

impl Dialing<'_> {
    fn to(&self, broker: &str) -> Result<Client> {
        Client::secured(broker, self.client, self.timeout, self.security)
    }

    fn now(&self) -> i128 {
        self.security.clock.monotonic_nanos()
    }
}

/// The consumer group a Location receives in, and its membership.
pub(crate) struct Group {
    name: String,
    member: Mutex<Member>,
    stopping: Arc<Stopping>,
}

impl fmt::Debug for Group {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Group")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl Group {
    pub(crate) fn named(name: impl Into<String>) -> Self {
        let name = name.into();
        let stopping = Arc::new(Stopping::default());
        let member = Mutex::new(Member::of(name.clone(), Arc::clone(&stopping)));
        Self {
            name,
            member,
            stopping,
        }
    }

    /// The node stops: end what a receive under way waits for, a join above
    /// all, and wait in none after.
    pub(crate) fn stop_waiting(&self) {
        self.stopping.end();
    }

    /// At most `most` records of the partitions this member has now, each
    /// handed up once; none where the group is joining again, which the
    /// next receive does, and none once the node stops: a member stopped
    /// while it joined leaves the group, which goes on without it.
    ///
    /// # Errors
    /// Where a broker could not be reached or refused, or the group has no
    /// partition for this member.
    pub(crate) fn receive(&self, dialing: &Dialing<'_>, most: usize) -> Result<Vec<Arrived>> {
        self.member.locked().receive(dialing, most)
    }
}

struct Member {
    group: String,
    /// The connection to the group's coordinator.
    coordinator: Option<Client>,
    /// The name the coordinator gave, none before the first join.
    name: String,
    generation: Option<Generation>,
    stopping: Arc<Stopping>,
}

impl Member {
    const fn of(group: String, stopping: Arc<Stopping>) -> Self {
        Self {
            group,
            coordinator: None,
            name: String::new(),
            generation: None,
            stopping,
        }
    }

    fn receive(&mut self, dialing: &Dialing<'_>, most: usize) -> Result<Vec<Arrived>> {
        if self.stopping.came() {
            return Ok(Vec::new());
        }
        let received = self.received(dialing, most);
        if received.is_err() && self.stopping.came() {
            self.leave_unjoined(dialing);
            return Ok(Vec::new());
        }
        received
    }

    fn received(&mut self, dialing: &Dialing<'_>, most: usize) -> Result<Vec<Arrived>> {
        if self.generation.is_none() {
            self.join(dialing)?;
        }
        self.commit(dialing)?;
        self.beat(dialing)?;
        self.fetch(dialing, most)
    }

    /// `ask` the group's coordinator, found where no connection to it is
    /// kept; one an ask failed on is let go.
    fn ask<T>(
        &mut self,
        dialing: &Dialing<'_>,
        ask: impl FnOnce(&mut Client, (&str, &str)) -> Result<T>,
    ) -> Result<T> {
        let kept = self
            .coordinator
            .take()
            .and_then(|mut kept| kept.usable().then_some(kept));
        let mut client = if let Some(kept) = kept {
            kept
        } else {
            let mut first = dialing.to(dialing.bootstrap)?;
            let coordinator = asking::coordinator(&mut first, &self.group)?;
            dialing.to(&coordinator)?
        };
        let answered = ask(&mut client, (&self.group, &self.name))?;
        self.coordinator = Some(client);
        Ok(answered)
    }

    /// Whether the member stands as it did, by the `error` answered `what`:
    /// where its generation is over it has none until it joins again.
    ///
    /// # Errors
    /// Any other error, the coordinator let go.
    fn stands(&mut self, error: i16, what: &str) -> Result<bool> {
        match error {
            0 => return Ok(true),
            UNKNOWN_MEMBER_ID => self.name.clear(),
            ILLEGAL_GENERATION | REBALANCE_IN_PROGRESS => {}
            other => {
                self.coordinator = None;
                return Err(broker_error(other, what));
            }
        }
        self.generation = None;
        Ok(false)
    }

    /// Join the group, and take the partitions it gives this member, each
    /// from where the group stands. No generation where the group is
    /// joining again already.
    fn join(&mut self, dialing: &Dialing<'_>) -> Result<()> {
        let topic = dialing.topic;
        let subscription = sharing::subscription(topic)?;
        let mut joined = self.join_as_named(dialing, &subscription)?;
        if joined.error == MEMBER_ID_REQUIRED {
            self.name = joined.member;
            joined = self.join_as_named(dialing, &subscription)?;
        }
        if !self.stands(joined.error, "joining the group")? {
            return Ok(());
        }
        self.name = joined.member;
        let number = joined.generation;
        let shares = if joined.leads {
            self.divide(dialing, &joined.members)?
        } else {
            Divided::new()
        };
        let stopping = Arc::clone(&self.stopping);
        let (error, given) = self.ask(dialing, |client, (group, member)| {
            let standing = Standing {
                group,
                member,
                generation: number,
            };
            stopping.waited(client, |client| asking::sync(client, standing, &shares))
        })?;
        if !self.stands(error, "the group's shares")? {
            return Ok(());
        }
        let given = sharing::assigned(&given, topic)?;
        let mut generation = Generation {
            number,
            topic: topic.to_owned(),
            beat_at: dialing.now().saturating_add(nanos(BEAT)),
            shares: BTreeMap::new(),
            fetching: None,
        };
        if !given.is_empty() {
            let stands = self.ask(dialing, |client, (group, _)| {
                asking::committed(client, group, (topic, &given))
            })?;
            let mut leaders = self.leaders(dialing, given.into_iter().collect())?;
            generation.shares = shares_from(topic, &stands, &mut leaders)?;
            generation.fetching = Some(Fetching::over(leaders, topic, &self.stopping)?);
        }
        self.generation = Some(generation);
        Ok(())
    }

    /// Ask the coordinator to join, by the name it gave: none the first
    /// time, which it answers with one.
    fn join_as_named(&mut self, dialing: &Dialing<'_>, subscription: &[u8]) -> Result<Joined> {
        let stopping = Arc::clone(&self.stopping);
        self.ask(dialing, |client, named| {
            stopping.waited(client, |client| asking::join(client, named, subscription))
        })
    }

    /// Leave a group this member asked to join and stopped waiting for, so
    /// that the others are not kept waiting for it. Said on a connection of
    /// its own: a broker reads no further on one it has not answered.
    fn leave_unjoined(&mut self, dialing: &Dialing<'_>) {
        if self.generation.is_none() && !self.name.is_empty() {
            #[expect(
                clippy::let_underscore_must_use,
                reason = "a member that cannot say so is let go once its session ends"
            )]
            let _ = self.ask(dialing, asking::leave);
        }
    }

    /// Every member's share, divided by this one, the group's leader.
    fn divide(
        &mut self,
        dialing: &Dialing<'_>,
        members: &BTreeMap<String, BTreeSet<String>>,
    ) -> Result<Divided> {
        let topics: BTreeSet<&String> = members.values().flatten().collect();
        let counts = self.ask(dialing, |client, _| {
            let mut counts = BTreeMap::new();
            for topic in topics {
                match client.metadata(topic) {
                    Ok(known) => {
                        counts.insert(topic.clone(), known.leaders.len());
                    }
                    Err(failed) if topic == dialing.topic => return Err(failed),
                    // Another member's topic that is not there has nothing
                    // to divide.
                    Err(_) => {}
                }
            }
            Ok(counts)
        })?;
        Ok(sharing::divided(members, &counts))
    }

    fn leaders(&mut self, dialing: &Dialing<'_>, partitions: Vec<i32>) -> Result<Leaders> {
        let known = self.ask(dialing, |client, _| client.metadata(dialing.topic))?;
        fetching::leaders(dialing, &known, partitions)
    }

    /// Tell the group where its records were acknowledged to.
    fn commit(&mut self, dialing: &Dialing<'_>) -> Result<()> {
        let Some(generation) = &self.generation else {
            return Ok(());
        };
        let (number, moved) = (generation.number, generation.moved());
        if moved.is_empty() {
            return Ok(());
        }
        let topic = generation.topic.clone();
        let error = self.ask(dialing, |client, (group, member)| {
            let standing = Standing {
                group,
                member,
                generation: number,
            };
            asking::commit(client, standing, (&topic, &moved))
        })?;
        if self.stands(error, "where the group stands")?
            && let Some(generation) = &mut self.generation
        {
            for (partition, offset) in moved {
                if let Some(share) = generation.shares.get_mut(&partition) {
                    share.committed = offset;
                }
            }
        }
        Ok(())
    }

    /// Say the member is there, where that is due.
    fn beat(&mut self, dialing: &Dialing<'_>) -> Result<()> {
        let now = dialing.now();
        let Some(generation) = self.generation.as_mut().filter(|g| now >= g.beat_at) else {
            return Ok(());
        };
        generation.beat_at = now.saturating_add(nanos(BEAT));
        let number = generation.number;
        let error = self.ask(dialing, |client, (group, member)| {
            let standing = Standing {
                group,
                member,
                generation: number,
            };
            asking::heartbeat(client, standing)
        })?;
        self.stands(error, "the member's heartbeat").map(|_| ())
    }

    /// What the first leader to answer has of this member's partitions.
    fn fetch(&mut self, dialing: &Dialing<'_>, most: usize) -> Result<Vec<Arrived>> {
        let Some(generation) = &self.generation else {
            return Ok(Vec::new());
        };
        if generation.shares.is_empty() {
            return Err(TransportError::retryable(format!(
                "the group {} has no partition of {} for this member: its other members have \
                 them all",
                self.group, dialing.topic
            )));
        }
        if generation.fetching.is_none() {
            let partitions: Vec<i32> = generation.shares.keys().copied().collect();
            let leaders = self.leaders(dialing, partitions)?;
            let fetching = Fetching::over(leaders, dialing.topic, &self.stopping)?;
            if let Some(generation) = &mut self.generation {
                generation.fetching = Some(fetching);
            }
        }
        let Some(generation) = &mut self.generation else {
            return Ok(Vec::new());
        };
        generation.fetch(dialing, most).inspect_err(|_| {
            // A partition's leader may be another by the next receive.
            generation.fetching = None;
        })
    }
}
