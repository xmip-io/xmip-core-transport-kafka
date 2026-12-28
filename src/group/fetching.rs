//! A member's partitions fetched from every broker that leads one, at once.
//!
//! A broker holds a fetch until a record is there, so asking the leaders
//! in turn would keep a record on one waiting for the silence of another.
//! Each leader therefore has a connection and a thread that asks it, and a
//! receive takes whichever answers first; the others' fetches stay out for
//! the next. A thread asks only when a receive told it to, so nothing is
//! fetched that nobody waits for. They end with this: their reads are ended
//! (`net::reads`) and they are joined.

use std::collections::{BTreeMap, VecDeque};
use std::fmt;

use std::sync::mpsc::{self, Receiver, Sender};
use std::thread::{Builder, JoinHandle};

use net::reads::{Cut, Reads};
use transport::Subscribed;
use transport::error::{Result, TransportError, classify};

use super::Dialing;
use super::stopping::{Stopping, stopped};
use crate::client::Client;
use crate::fetch::Part;
use crate::metadata::TopicMetadata;

/// The partitions a fetch asks of, and the offset each is read from.
type Asked = Vec<(i32, i64)>;

/// What one leader answered: which, what it was asked, and its answer.
type Told = (usize, Asked, Result<Vec<Part>>);

/// A connection to each broker leading some of a member's partitions, and
/// the partitions it leads.
pub(super) type Leaders = Vec<(Client, Vec<i32>)>;

/// A connection to each leader of `partitions`, as `known` names them.
///
/// # Errors
/// Where a partition has no leader now, or its leader cannot be reached.
pub(super) fn leaders(
    dialing: &Dialing<'_>,
    known: &TopicMetadata,
    partitions: Vec<i32>,
) -> Result<Leaders> {
    let mut led: BTreeMap<&str, Vec<i32>> = BTreeMap::new();
    for partition in partitions {
        let leader = known.leader(dialing.topic, partition)?;
        led.entry(leader).or_default().push(partition);
    }
    led.into_iter()
        .map(|(leader, partitions)| Ok((dialing.to(leader)?, partitions)))
        .collect()
}

/// One leader: how it is asked, and its partitions in the order they are
/// asked of, the one served last at the end, since a broker fills its
/// answer in that order.
struct Leader {
    ask: Option<Sender<Asked>>,
    turn: VecDeque<i32>,
    /// Whether a fetch is out with it.
    out: bool,
    /// What ends its fetch under way, and each after.
    cut: Cut,
    thread: Option<JoinHandle<()>>,
}

/// Every leader of a member's partitions, and what they answer.
pub(super) struct Fetching {
    leaders: Vec<Leader>,
    told: Receiver<Told>,
}

impl fmt::Debug for Fetching {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Fetching")
            .field("leaders", &self.leaders.len())
            .finish_non_exhaustive()
    }
}

impl Fetching {
    /// Fetching `topic` from `leaders`.
    ///
    /// # Errors
    /// Where a thread cannot be started.
    pub(super) fn over(leaders: Leaders, topic: &str, stopping: &Stopping) -> Result<Self> {
        let (tell, told) = mpsc::channel();
        let mut fetching = Self {
            leaders: Vec::with_capacity(leaders.len()),
            told,
        };
        for (at, (client, partitions)) in leaders.into_iter().enumerate() {
            let reads = client.reads()?;
            stopping.ends(&reads);
            let cut = reads.cut();
            let (ask, asks) = mpsc::channel();
            let (tell, topic) = (tell.clone(), topic.to_owned());
            let thread = Builder::new()
                .name("kafka-fetch".to_owned())
                .spawn(move || {
                    asking((client, &reads), &topic, &asks, |asked, parts| {
                        tell.send((at, asked, parts)).is_ok()
                    });
                })
                .map_err(|e| classify("starting a fetch", &e))?;
            fetching.leaders.push(Leader {
                ask: Some(ask),
                turn: partitions.into(),
                out: false,
                cut,
                thread: Some(thread),
            });
        }
        Ok(fetching)
    }

    /// The first answer of any leader: every one with no fetch out is asked
    /// for its partitions, each from where `next` says.
    ///
    /// # Errors
    /// Where the leader's connection broke, or none answers any more.
    pub(super) fn first(&mut self, next: impl Fn(i32) -> i64) -> Result<(Asked, Vec<Part>)> {
        for leader in self.leaders.iter_mut().filter(|leader| !leader.out) {
            let asked = leader.turn.iter().map(|of| (*of, next(*of))).collect();
            leader.out = leader
                .ask
                .as_ref()
                .is_some_and(|ask| ask.send(asked).is_ok());
        }
        if !self.leaders.iter().any(|leader| leader.out) {
            return Err(ended());
        }
        let Ok((at, asked, parts)) = self.told.recv() else {
            return Err(ended());
        };
        if let Some(leader) = self.leaders.get_mut(at) {
            leader.out = false;
        }
        Ok((asked, parts?))
    }

    /// `partition` was served: every other its leader leads goes before it.
    pub(super) fn served(&mut self, partition: i32) {
        for leader in &mut self.leaders {
            if let Some(at) = leader.turn.iter().position(|of| *of == partition) {
                leader.turn.remove(at);
                leader.turn.push_back(partition);
            }
        }
    }
}

impl Drop for Fetching {
    fn drop(&mut self) {
        for leader in &mut self.leaders {
            leader.ask = None;
            leader.cut.end();
        }
        for thread in self.leaders.iter_mut().filter_map(|l| l.thread.take()) {
            #[expect(
                clippy::let_underscore_must_use,
                reason = "a thread that panicked has ended, and said so"
            )]
            let _ = thread.join();
        }
    }
}

/// One leader's thread: each fetch asked for, made and told, until nobody
/// asks or hears.
fn asking(
    (mut client, reads): (Client, &Reads),
    topic: &str,
    asks: &Receiver<Asked>,
    tell: impl Fn(Asked, Result<Vec<Part>>) -> bool,
) {
    for asked in asks {
        let parts = reads
            .waited(|| client.fetch_each(topic, &asked))
            .unwrap_or_else(|| Err(stopped()));
        if !tell(asked, parts) {
            return;
        }
    }
}

fn ended() -> TransportError {
    TransportError::retryable("the fetches of the group's partitions ended")
}
