//! What a Receive Location asks a partition's leader: its records from an
//! offset on, those of a transaction once it is committed; and, where the
//! leader keeps nothing at that offset any more, the oldest it does keep.
//!
//! **A gap is said, never passed over silently.** A topic's retention
//! deletes records whoever has read them. A Location that comes back to an
//! offset deleted since goes on from the oldest record kept, as a consumer
//! told `auto.offset.reset=earliest` does, and its receive fails once in
//! words that name the offsets missed, which the runtime audits before it
//! asks again. One that never stood anywhere missed nothing.

use codec::cursor::Cursor;
use codec::writer::ByteWriter;
use transport::Arrived;
use transport::error::{Result, TransportError, protocol_error};

use crate::client::{Client, broker_error};
use crate::reading::Reading;
use crate::records::{Aborted, Fetched, fetched};
use crate::wire::{API_FETCH, API_LIST_OFFSETS, Kafka, KafkaWrite, OFFSET_OUT_OF_RANGE, each};

/// The isolation level that leaves an open transaction's records at the
/// broker and has an aborted one's named: `read_committed`.
const READ_COMMITTED: i8 = 1;

/// The timestamp that asks for a partition's first offset.
pub(crate) const EARLIEST: i64 = -2;

/// What a Fetch answered of one partition.
#[derive(Clone, Debug)]
pub(crate) struct Part {
    pub(crate) partition: i32,
    /// The broker's error, 0 for none.
    pub(crate) error: i16,
    /// The oldest offset the partition keeps, asked for where the one asked
    /// of is not there.
    pub(crate) oldest: Option<i64>,
    pub(crate) fetched: Fetched,
}

impl Part {
    /// Whether the broker refused the fetch itself, as one that leads the
    /// partition no more does.
    pub(crate) const fn refused(&self) -> bool {
        self.error != 0 && self.oldest.is_none()
    }

    /// Its records handed up by `reading`, which asked from `from`, at most
    /// `most`, of `origin`.
    ///
    /// # Errors
    /// Retryable where records were deleted unread: `reading` then stands at
    /// the oldest kept. For good where the partition ends before `from`; and
    /// as the broker refused.
    pub(crate) fn handed_up(
        self,
        (reading, from): (&Reading, i64),
        most: usize,
        origin: &str,
    ) -> Result<Vec<Arrived>> {
        match self.oldest {
            _ if self.refused() => Err(broker_error(self.error, &format!("the fetch of {origin}"))),
            None => reading.hand_up(from, self.fetched, most, origin),
            Some(oldest) if oldest > from => {
                if !reading.skip(from, oldest) {
                    // What was handed up before the gap is in its cycle.
                    return Ok(Vec::new());
                }
                Err(TransportError::retryable(format!(
                    "{origin} no longer has the records at offset {from} to {}: the broker \
                     deleted them, as its retention says, before they were received; reading \
                     goes on from offset {oldest}, the oldest it keeps",
                    oldest.saturating_sub(1)
                )))
            }
            Some(_) => Err(TransportError::permanent(format!(
                "{origin} ends before offset {from}, where this Location reads on: the topic was \
                 created again or lost its latest records, or the offset was never there. A \
                 Location of another name, or in another group, starts anew"
            ))),
        }
    }
}

impl Client {
    /// The records of `partition` of `topic` from `offset` on.
    ///
    /// # Errors
    /// Where the broker went away or answered an error.
    pub fn fetch(&mut self, topic: &str, partition: i32, offset: i64) -> Result<Fetched> {
        let part = self.fetch_one(topic, partition, offset)?;
        if part.error != 0 {
            return Err(broker_error(part.error, "the fetch"));
        }
        Ok(part.fetched)
    }

    /// The same, an offset the partition does not hold the caller's to
    /// judge. Where the broker refuses otherwise the connection carries no
    /// more: another may lead the partition.
    ///
    /// # Errors
    /// As [`Client::fetch`].
    pub(crate) fn fetch_one(&mut self, topic: &str, partition: i32, offset: i64) -> Result<Part> {
        let parts = self.fetch_each(topic, &[(partition, offset)])?;
        let part = parts
            .into_iter()
            .find(|part| part.partition == partition)
            .ok_or_else(|| protocol_error("a fetch answered without its partition"))?;
        if part.refused() {
            self.spend();
            return Err(broker_error(part.error, "the fetch"));
        }
        Ok(part)
    }

    /// Fetch v10: each of `asked`, a partition of `topic` this broker leads
    /// and the offset to read it from, answered as soon as one of them has
    /// a record. Version 10 is the first a broker answers a topic
    /// compressed with zstd in.
    ///
    /// # Errors
    /// Where the broker went away, or answered an error for the whole.
    pub(crate) fn fetch_each(&mut self, topic: &str, asked: &[(i32, i64)]) -> Result<Vec<Part>> {
        self.renewed()?;
        // The fields around the topic take 41 bytes, each partition 28.
        let fields = asked.len().saturating_mul(28).saturating_add(41);
        let mut body = Vec::with_capacity(topic.len().saturating_add(fields));
        body.i32_be(-1) // a consumer, no replica
            .i32_be(100) // the most the broker waits, in milliseconds
            .i32_be(1)
            .i32_be(1 << 20)
            .i8(READ_COMMITTED)
            .i32_be(0) // no fetch session
            .i32_be(-1)
            .count(1)?
            .nullable_string(Some(topic))?
            .count(asked.len())?;
        for (partition, offset) in asked {
            body.i32_be(*partition)
                .i32_be(-1) // the leader's epoch, not kept
                .i64_be(*offset)
                .i64_be(-1) // a replica's log start
                .i32_be(1 << 20);
        }
        body.count(0)?; // topics a session forgets
        let answer = self.call(API_FETCH, 10, &body)?;
        let mut reader = Cursor::new(&answer);
        reader.i32_be()?; // throttle
        let error = reader.i16_be()?;
        if error != 0 {
            return Err(broker_error(error, "the fetch"));
        }
        reader.i32_be()?; // session
        let mut parts = Vec::new();
        each(&mut reader, topic, |reader| {
            parts.push(part(reader)?);
            Ok(())
        })?;
        for part in &mut parts {
            if part.error == OFFSET_OUT_OF_RANGE {
                part.oldest = Some(self.earliest(topic, part.partition)?);
            }
        }
        Ok(parts)
    }

    /// `ListOffsets` v1: the first offset `partition` of `topic` still
    /// holds, asked of its leader.
    ///
    /// # Errors
    /// Where the broker went away or answered an error.
    pub(crate) fn earliest(&mut self, topic: &str, partition: i32) -> Result<i64> {
        self.renewed()?;
        let mut body = Vec::new();
        body.i32_be(-1) // a consumer, no replica
            .count(1)?
            .nullable_string(Some(topic))?
            .count(1)?
            .i32_be(partition)
            .i64_be(EARLIEST);
        let answer = self.call(API_LIST_OFFSETS, 1, &body)?;
        let mut first = None;
        each(&mut Cursor::new(&answer), topic, |reader| {
            let of = reader.i32_be()?;
            let error = reader.i16_be()?;
            reader.i64_be()?; // timestamp
            let offset = reader.i64_be()?;
            if error != 0 {
                return Err(broker_error(error, "a partition's first offset"));
            }
            if of == partition {
                first = Some(offset);
            }
            Ok(())
        })?;
        first.ok_or_else(|| protocol_error("a partition's first offset was not answered"))
    }
}

/// One partition of a Fetch's answer.
fn part(reader: &mut Cursor<'_>) -> Result<Part> {
    let partition = reader.i32_be()?;
    let error = reader.i16_be()?;
    reader.skip(24)?; // high watermark, last stable offset, log start
    let mut aborted = Vec::new();
    for _ in 0..reader.count()? {
        aborted.push(Aborted {
            producer: reader.i64_be()?,
            first: reader.i64_be()?,
        });
    }
    let set = reader.nullable_bytes()?.unwrap_or(&[]);
    Ok(Part {
        partition,
        error,
        oldest: None,
        fetched: fetched(set, aborted)?,
    })
}
