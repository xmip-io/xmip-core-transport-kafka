//! What a Metadata v1 answers about one topic: which partitions it has and
//! the broker leading each.

use std::collections::BTreeMap;

use codec::cursor::Cursor;
use transport::error::{Result, TransportError, protocol_error};

use crate::client::broker_error;
use crate::wire::Kafka;

/// The partitions of one topic, each with its leader's `host:port`: none
/// while the cluster elects one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TopicMetadata {
    pub leaders: BTreeMap<i32, Option<String>>,
}

impl TopicMetadata {
    /// The leader of `partition` of `topic`, the topic these are of.
    ///
    /// # Errors
    /// Retryable where the topic has no such partition now, or the cluster
    /// is electing its leader.
    pub fn leader(&self, topic: &str, partition: i32) -> Result<&str> {
        let held = self.leaders.get(&partition).ok_or_else(|| {
            TransportError::retryable(format!(
                "{topic} has no partition {partition}: it has {}",
                self.leaders.len()
            ))
        })?;
        held.as_deref().ok_or_else(|| {
            TransportError::retryable(format!(
                "partition {partition} of {topic} has no leader available"
            ))
        })
    }

    /// `answer`, a Metadata v1, read for `topic`. A partition whose leader is
    /// none of the brokers listed has none, whatever error says why.
    ///
    /// # Errors
    /// Where the answer breaks off, holds an error for the topic, or does
    /// not hold the topic.
    pub(crate) fn read(topic: &str, answer: &[u8]) -> Result<Self> {
        let mut reader = Cursor::new(answer);
        let mut brokers = BTreeMap::new();
        for _ in 0..reader.count()? {
            let (node, address) = broker(&mut reader)?;
            reader.nullable_string()?; // rack
            brokers.insert(node, address);
        }
        reader.i32_be()?; // controller
        let mut found = None;
        for _ in 0..reader.count()? {
            let error = reader.i16_be()?;
            let name = reader.nullable_string()?.unwrap_or_default();
            reader.i8()?; // internal
            let mut leaders = BTreeMap::new();
            for _ in 0..reader.count()? {
                reader.i16_be()?; // why it has no leader, where it has none
                let partition = reader.i32_be()?;
                let leader = reader.i32_be()?;
                for _ in 0..reader.count()? {
                    reader.i32_be()?; // replica
                }
                for _ in 0..reader.count()? {
                    reader.i32_be()?; // in-sync replica
                }
                leaders.insert(partition, brokers.get(&leader).cloned());
            }
            if name == topic {
                if error != 0 {
                    return Err(broker_error(error, &format!("metadata for {topic}")));
                }
                found = Some(Self { leaders });
            }
        }
        found.ok_or_else(|| protocol_error(format!("no metadata for {topic}")))
    }
}

/// A broker as Kafka lists one: its node, and its host and port as an
/// address, an IPv6 host in brackets.
///
/// # Errors
/// Where the answer breaks off.
pub(crate) fn broker(reader: &mut Cursor<'_>) -> Result<(i32, String)> {
    let node = reader.i32_be()?;
    let host = reader.nullable_string()?.unwrap_or_default();
    let port = reader.i32_be()?;
    let address = if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    };
    Ok((node, address))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::KafkaWrite;
    use codec::writer::ByteWriter;

    /// Two brokers, and partitions 0 to 2 led by nodes 1, 2 and none.
    fn answer() -> Result<Vec<u8>> {
        let mut answer = Vec::new();
        answer.count(2)?;
        for (node, host) in [(1, "broker"), (2, "::1")] {
            answer
                .i32_be(node)
                .nullable_string(Some(host))?
                .i32_be(9000 + node)
                .nullable_string(None)?;
        }
        answer
            .i32_be(1)
            .count(1)?
            .i16_be(0)
            .nullable_string(Some("orders"))?
            .i8(0)
            .count(3)?;
        for (partition, error, leader) in [(0, 0, 1), (1, 9, 2), (2, 5, -1)] {
            answer
                .i16_be(error)
                .i32_be(partition)
                .i32_be(leader)
                .count(0)?
                .count(0)?;
        }
        Ok(answer)
    }

    #[test]
    fn each_partition_has_its_own_leader_or_none() {
        let read = TopicMetadata::read("orders", &answer().expect("written")).expect("read");
        assert_eq!(read.leader("orders", 0).expect("led"), "broker:9001");
        assert_eq!(read.leader("orders", 1).expect("led"), "[::1]:9002");
        let electing = read.leader("orders", 2).expect_err("no leader");
        assert!(electing.message.contains("no leader available"));
        let none = read.leader("orders", 3).expect_err("no partition");
        assert!(none.message.contains("no partition 3: it has 3"), "{none}");
        assert!(electing.retryable && none.retryable);
    }
}
