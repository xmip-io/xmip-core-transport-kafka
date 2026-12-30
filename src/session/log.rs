//! What a session answers from the logs it keeps in memory: Metadata
//! naming itself the leader, Produce appending, Fetch reading on from an
//! offset. Apart from the connection and its login (`crate::session`).

use codec::cursor::Cursor;
use codec::writer::ByteWriter;
use transport::Taken;
use transport::error::Result;

use super::{Event, Session};
use crate::fetch::EARLIEST;
use crate::records::{Entry, Record, decode_batches, encode_batch};
use crate::wire::{Kafka, KafkaWrite, OFFSET_OUT_OF_RANGE};

impl Session {
    /// Metadata v1: this session is broker 0 and leads partition 0 of every
    /// topic asked for.
    pub(super) fn answer_metadata(
        &self,
        reader: &mut Cursor<'_>,
        answer: &mut Vec<u8>,
    ) -> Result<()> {
        // The count is the peer's word: the topics grow as they are read,
        // never ahead of them.
        let mut topics = Vec::new();
        for _ in 0..reader.count()? {
            topics.push(reader.nullable_string()?.unwrap_or_default());
        }
        let (host, port) = net::authority::parse(&self.local).unwrap_or((&self.local, None));
        answer.count(1)?.i32_be(0).nullable_string(Some(host))?;
        answer
            .i32_be(port.map_or(0, i32::from))
            .nullable_string(None)?
            .i32_be(0);
        answer.count(topics.len())?;
        for topic in topics {
            answer
                .i16_be(0)
                .nullable_string(Some(topic))?
                .i8(0)
                .count(1)?;
            answer
                .i16_be(0)
                .i32_be(0)
                .i32_be(0)
                .count(1)?
                .i32_be(0)
                .count(1)?
                .i32_be(0);
        }
        Ok(())
    }

    /// Produce v3: append every batch, answer the base offset of each — or,
    /// while [`Session::refusing`], the error it names and nothing kept.
    pub(super) fn answer_produce(
        &mut self,
        reader: &mut Cursor<'_>,
        answer: &mut Vec<u8>,
    ) -> Result<Option<Event>> {
        reader.nullable_string()?;
        self.acks = Some(reader.i16_be()?);
        reader.i32_be()?;
        let topics = reader.count()?;
        answer.count(topics)?;
        let mut first = None;
        let mut refused = None;
        if let Some((code, times)) = self.refusing
            && let Some(left) = times.checked_sub(1)
        {
            self.refusing = Some((code, left));
            refused = Some(code);
        }
        for _ in 0..topics {
            let topic = reader.nullable_string()?.unwrap_or_default();
            let partitions = reader.count()?;
            answer.nullable_string(Some(topic))?.count(partitions)?;
            for _ in 0..partitions {
                let partition = reader.i32_be()?;
                let set = reader.nullable_bytes()?.unwrap_or(&[]);
                if let Some(code) = refused {
                    answer.i32_be(partition).i16_be(code).i64_be(-1).i64_be(-1);
                    continue;
                }
                let base = self.append(topic, partition, set, &mut first)?;
                answer.i32_be(partition).i16_be(0).i64_be(base).i64_be(-1);
            }
        }
        answer.i32_be(0);
        Ok(first.map(Event::Produced))
    }

    /// Fetch v10: the records from the offset on, in one batch — or, served
    /// [`Session::in_batches`], from the start of the batch that holds it.
    pub(super) fn answer_fetch(
        &self,
        reader: &mut Cursor<'_>,
        answer: &mut Vec<u8>,
    ) -> Result<Option<Event>> {
        for _ in 0..4 {
            reader.i32_be()?;
        }
        reader.i8()?;
        reader.skip(8)?; // the fetch session, which none is kept of
        let topics = reader.count()?;
        answer.i32_be(0).i16_be(0).i32_be(0).count(topics)?;
        let mut fetched = None;
        for _ in 0..topics {
            let topic = reader.nullable_string()?.unwrap_or_default();
            let partitions = reader.count()?;
            answer.nullable_string(Some(topic))?.count(partitions)?;
            for _ in 0..partitions {
                let partition = reader.i32_be()?;
                reader.i32_be()?; // the leader's epoch
                let offset = reader.i64_be()?;
                reader.skip(12)?; // a replica's log start, the most asked
                let log = self.logs.get(topic).and_then(|held| held.get(&partition));
                let high = log.map_or(0, |l| i64::try_from(l.len()).unwrap_or(0));
                let beyond = offset < 0 || offset > high;
                let set = match log.filter(|_| !beyond) {
                    Some(log) => self.served(log, offset)?,
                    None => Vec::new(),
                };
                answer
                    .i32_be(partition)
                    .i16_be(if beyond { OFFSET_OUT_OF_RANGE } else { 0 })
                    .i64_be(high)
                    .i64_be(high)
                    .i64_be(0); // the log's start
                answer.count(0)?.nullable_bytes(Some(&set))?;
                fetched = Some(Event::Fetched {
                    topic: topic.to_owned(),
                    offset,
                });
            }
        }
        Ok(fetched)
    }

    /// `ListOffsets` v1: every log here begins at 0, and ends past its last
    /// record.
    pub(super) fn answer_offsets(
        &self,
        reader: &mut Cursor<'_>,
        answer: &mut Vec<u8>,
    ) -> Result<()> {
        reader.i32_be()?; // the replica
        let topics = reader.count()?;
        answer.count(topics)?;
        for _ in 0..topics {
            let topic = reader.nullable_string()?.unwrap_or_default();
            let partitions = reader.count()?;
            answer.nullable_string(Some(topic))?.count(partitions)?;
            for _ in 0..partitions {
                let partition = reader.i32_be()?;
                let offset = if reader.i64_be()? == EARLIEST {
                    0
                } else {
                    i64::try_from(self.log(topic, partition).len()).unwrap_or(i64::MAX)
                };
                answer.i32_be(partition).i16_be(0).i64_be(-1).i64_be(offset);
            }
        }
        Ok(())
    }

    /// The records of `log` from `offset` on, in one batch — or, served
    /// [`Session::in_batches`], from the start of the batch that holds it.
    fn served(&self, log: &[Record], offset: i64) -> Result<Vec<u8>> {
        let asked = usize::try_from(offset).unwrap_or(0).min(log.len());
        // A remainder is never more than what it divides: nothing saturates.
        let from = self
            .batch
            .and_then(|size| asked.checked_rem(size))
            .map_or(asked, |into| asked.saturating_sub(into));
        let held = log.get(from..).unwrap_or_default();
        let records: Vec<Entry<'_>> = held.iter().map(Entry::from).collect();
        if records.is_empty() {
            return Ok(Vec::new());
        }
        encode_batch(i64::try_from(from).unwrap_or(offset), &records)
    }

    /// Append the records of `set` to the log; the base offset, and the
    /// first record into `first`, the rest pending.
    fn append(
        &mut self,
        topic: &str,
        partition: i32,
        set: &[u8],
        first: &mut Option<Taken>,
    ) -> Result<i64> {
        let records = decode_batches(set)?;
        let partitions = match self.logs.get_mut(topic) {
            Some(partitions) => partitions,
            // The topic's first produce: its name is copied once, here.
            None => self.logs.entry(topic.to_owned()).or_default(),
        };
        let log = partitions.entry(partition).or_default();
        let base = i64::try_from(log.len()).unwrap_or(0);
        for (offset, record) in (base..).zip(records) {
            let origin = format!("kafka://{}/{topic}/{partition}?offset={offset}", self.peer);
            // Two keep the value for good: the Taken handed up, whose bytes
            // are its own, and the log a Fetch reads. One copy is the least
            // while `Taken` holds a `Vec<u8>`.
            let arrived = Taken::new(origin, record.value.clone().unwrap_or_default());
            if first.is_none() {
                *first = Some(arrived);
            } else {
                self.pending.push_back(arrived);
            }
            log.push(Record { offset, ..record });
        }
        Ok(base)
    }
}
