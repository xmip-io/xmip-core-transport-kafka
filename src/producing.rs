//! A send a broker appends once, however often it is tried again: the
//! idempotent producer (KIP-98).
//!
//! A record goes out under a stamp, its producer's id and its number among
//! what that producer sent the partition, and a broker appends a stamp
//! once. Each connection has a producer id of its own, so sends side by
//! side never wait on each other's numbers. An attempt whose answer was lost
//! may have been appended or not: its stamp is kept ([`Doubts`]), and the
//! next attempt at the same record goes out under it, on whichever
//! connection and to whichever broker leads by then. Nothing else is ever
//! sent under it, since the broker would drop that as a repeat.
//!
//! The stamps are in memory, as every Kafka producer's are: a send tried
//! again by a node that started since is a new producer's, and its key is
//! what a consumer recognizes it by.

use std::collections::VecDeque;
use std::sync::Mutex;

use codec::digest::Sha256;
use transport::error::{Result, TransportError};
use xcore::lock::Locked;

use crate::client::{Client, broker_error};
use crate::records::{Entry, Stamp};
use crate::wire::{
    DUPLICATE_SEQUENCE_NUMBER, INVALID_PRODUCER_EPOCH, OUT_OF_ORDER_SEQUENCE_NUMBER,
    UNKNOWN_PRODUCER_ID,
};

/// The most stamps in doubt kept; the oldest is let go past it, and its
/// record, tried again, is a new one to the broker.
const MOST: usize = 1024;

/// One record to one partition, told from every other: its topic,
/// partition, key and value.
type Print = [u8; 32];

/// The stamps of the attempts whose answer was lost, each by its record.
#[derive(Debug, Default)]
pub(crate) struct Doubts(Mutex<VecDeque<(Print, Stamp)>>);

/// One attempt at one keyed record.
pub(crate) struct Attempt<'a> {
    pub(crate) topic: &'a str,
    pub(crate) partition: i32,
    pub(crate) key: &'a str,
    pub(crate) value: &'a [u8],
}

impl Attempt<'_> {
    fn print(&self) -> Print {
        let mut digest = Sha256::new();
        let partition = self.partition.to_be_bytes();
        for field in [
            self.topic.as_bytes(),
            &partition,
            self.key.as_bytes(),
            self.value,
        ] {
            digest.update(&(field.len() as u64).to_be_bytes());
            digest.update(field);
        }
        digest.finish()
    }

    /// Run `exchange`, which produces this record by [`produced`] under the
    /// stamp handed it: the one an attempt before left in doubt, or none.
    /// Where this one is left in doubt too, its stamp is kept.
    ///
    /// # Errors
    /// As `exchange`.
    pub(crate) fn made(
        &self,
        doubts: &Doubts,
        exchange: impl FnOnce(&mut Option<Stamp>) -> Result<()>,
    ) -> Result<()> {
        let mut stamp = doubts.take(self);
        let done = exchange(&mut stamp);
        if let Err(failed) = &done
            && failed.retryable
            && let Some(stamp) = stamp
        {
            doubts.keep(self.print(), stamp);
        }
        done
    }
}

impl Doubts {
    fn take(&self, attempt: &Attempt<'_>) -> Option<Stamp> {
        // A record is digested only where an attempt is in doubt.
        if self.0.locked().is_empty() {
            return None;
        }
        let print = attempt.print();
        let mut kept = self.0.locked();
        let at = kept.iter().position(|(of, _)| *of == print)?;
        kept.remove(at).map(|(_, stamp)| stamp)
    }

    fn keep(&self, print: Print, stamp: Stamp) {
        let mut kept = self.0.locked();
        if kept.len() >= MOST {
            kept.pop_front();
        }
        kept.push_back((print, stamp));
    }
}

/// `entry` produced on `client`, its partition's leader, under `stamp`, or
/// under the connection's next where there is none. `stamp` then holds the
/// one it went out under, or none where the broker takes no more under it.
///
/// # Errors
/// Where the broker went away or answered an error.
pub(crate) fn produced(
    client: &mut Client,
    (topic, partition): (&str, i32),
    entry: Entry<'_>,
    stamp: &mut Option<Stamp>,
) -> Result<()> {
    let under = match *stamp {
        Some(doubted) => doubted,
        None => client.stamp(topic, partition)?,
    };
    let own = stamp.replace(under).is_none();
    let answered = client.produce_stamped((topic, partition), entry, under)?;
    match answered.error {
        0 | DUPLICATE_SEQUENCE_NUMBER => {
            if own {
                client.stamped(topic, partition, under);
            }
            Ok(())
        }
        code @ (OUT_OF_ORDER_SEQUENCE_NUMBER | INVALID_PRODUCER_EPOCH | UNKNOWN_PRODUCER_ID) => {
            *stamp = None;
            Err(TransportError::retryable(format!(
                "the broker keeps no such producer any more (error {code}): the record goes \
                 again as a new one's"
            )))
        }
        code => Err(broker_error(code, "the produce")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const STAMP: Stamp = Stamp {
        producer: 7,
        epoch: 0,
        sequence: 3,
    };

    fn attempt(value: &[u8]) -> Attempt<'_> {
        Attempt {
            topic: "orders",
            partition: 0,
            key: "journey",
            value,
        }
    }

    /// The stamp an attempt at `value` is handed, ending as `ended`.
    fn handed(doubts: &Doubts, value: &[u8], ended: Result<()>) -> Option<Stamp> {
        let mut found = None;
        let done = attempt(value).made(doubts, |stamp| {
            found = stamp.replace(STAMP);
            ended
        });
        drop(done);
        found
    }

    #[test]
    fn a_stamp_in_doubt_is_handed_to_the_same_record_alone_and_once() {
        let doubts = Doubts::default();
        let lost = || Err(TransportError::retryable("no answer"));
        assert_eq!(handed(&doubts, b"a", lost()), None);
        assert_eq!(handed(&doubts, b"b", Ok(())), None, "another record's");
        assert_eq!(handed(&doubts, b"a", lost()), Some(STAMP));
        assert_eq!(handed(&doubts, b"a", Ok(())), Some(STAMP));
        assert_eq!(handed(&doubts, b"a", Ok(())), None, "answered");
        let refused = Err(TransportError::permanent("too large"));
        assert_eq!(handed(&doubts, b"c", refused), None);
        assert_eq!(handed(&doubts, b"c", Ok(())), None, "refused for good");
    }

    #[test]
    fn no_more_stamps_are_kept_than_the_most() {
        let doubts = Doubts::default();
        for n in 0..=MOST {
            let value = n.to_string();
            handed(
                &doubts,
                value.as_bytes(),
                Err(TransportError::retryable("")),
            );
        }
        assert_eq!(doubts.0.locked().len(), MOST);
        assert_eq!(handed(&doubts, b"0", Ok(())), None, "the oldest let go");
        assert_eq!(handed(&doubts, b"1", Ok(())), Some(STAMP));
    }

    #[test]
    fn the_sequence_after_the_last_an_int32_holds_is_the_first() {
        let last = Stamp {
            sequence: i32::MAX,
            ..STAMP
        };
        assert_eq!((STAMP.next().sequence, last.next().sequence), (4, 0));
    }
}
