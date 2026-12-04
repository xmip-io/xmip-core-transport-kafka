//! What a session answers from the logs it keeps in memory: Metadata
//! naming itself the leader, Produce appending, Fetch reading on from an
//! offset. Apart from the connection and its login (`crate::session`).

use codec::cursor::Cursor;
use codec::writer::ByteWriter;
use transport::Taken;
use transport::error::Result;

use super::{Event, Session};
use crate::records::{Entry, Record, decode_batches, encode_batch};
use crate::wire::{Kafka, KafkaWrite};

impl Session {
    /// Metadata v1: this session is broker 0 and leads partition 0 of every
    /// topic asked for.
    pub(super) fn answer_metadata(
        &self,
        reader: &mut Cursor<'_>,
        answer: &mut Vec<u8>,
    ) -> Result<()> {
        let count = reader.count()?;
        let mut topics = Vec::with_capacity(count);
        for _ in 0..count {
            topics.push(reader.nullable_string()?.unwrap_or_default());
        }
        let (host, port) = self.local.rsplit_once(':').unwrap_or((&self.local, "0"));
        answer.count(1).i32_be(0).nullable_string(Some(host));
        answer
            .i32_be(port.parse().unwrap_or(0))
            .nullable_string(None)
            .i32_be(0);
        answer.count(topics.len());
        for topic in &topics {
            answer.i16_be(0).nullable_string(Some(topic)).i8(0).count(1);
            answer
                .i16_be(0)
                .i32_be(0)
                .i32_be(0)
                .count(1)
                .i32_be(0)
                .count(1)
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
        answer.count(topics);
        let mut first = None;
        let refused = match self.refusing {
            Some((code, times)) if times > 0 => {
                self.refusing = Some((code, times - 1));
                Some(code)
            }
            _ => None,
        };
        for _ in 0..topics {
            let topic = reader.nullable_string()?.unwrap_or_default();
            let partitions = reader.count()?;
            answer.nullable_string(Some(&topic)).count(partitions);
            for _ in 0..partitions {
                let partition = reader.i32_be()?;
                let set = reader.nullable_bytes()?.unwrap_or(&[]);
                if let Some(code) = refused {
                    answer.i32_be(partition).i16_be(code).i64_be(-1).i64_be(-1);
                    continue;
                }
                let base = self.append(&topic, partition, set, &mut first)?;
                answer.i32_be(partition).i16_be(0).i64_be(base).i64_be(-1);
            }
        }
        answer.i32_be(0);
        Ok(first.map(Event::Produced))
    }

    /// Fetch v4: the records from the offset on, in one batch — or, served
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
        let topics = reader.count()?;
        answer.i32_be(0).count(topics);
        let mut fetched = None;
        for _ in 0..topics {
            let topic = reader.nullable_string()?.unwrap_or_default();
            let partitions = reader.count()?;
            answer.nullable_string(Some(&topic)).count(partitions);
            for _ in 0..partitions {
                let partition = reader.i32_be()?;
                let offset = reader.i64_be()?;
                reader.i32_be()?;
                let log = self.logs.get(&(topic.clone(), partition));
                let high = log.map_or(0, |l| i64::try_from(l.len()).unwrap_or(0));
                let set = log.map_or_else(Vec::new, |l| {
                    let asked = usize::try_from(offset).unwrap_or(0).min(l.len());
                    let from = self.batch.map_or(asked, |size| asked - asked % size.max(1));
                    let records: Vec<Entry<'_>> = l[from..].iter().map(Entry::from).collect();
                    if records.is_empty() {
                        Vec::new()
                    } else {
                        encode_batch(i64::try_from(from).unwrap_or(offset), &records)
                    }
                });
                answer.i32_be(partition).i16_be(0).i64_be(high).i64_be(high);
                answer.count(0).nullable_bytes(Some(&set));
                fetched = Some(Event::Fetched {
                    topic: topic.clone(),
                    offset,
                });
            }
        }
        Ok(fetched)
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
        let log = self.logs.entry((topic.to_string(), partition)).or_default();
        let base = i64::try_from(log.len()).unwrap_or(0);
        for (i, record) in records.into_iter().enumerate() {
            let offset = base + i64::try_from(i).unwrap_or(0);
            let origin = format!("kafka://{}/{topic}/{partition}?offset={offset}", self.peer);
            let arrived = Taken::new(origin, record.value.clone().unwrap_or_default());
            if first.is_none() {
                *first = Some(arrived);
            } else {
                self.pending.push(arrived);
            }
            log.push(Record { offset, ..record });
        }
        Ok(base)
    }
}
