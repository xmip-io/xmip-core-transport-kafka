//! One partition of the simulated cluster, and what is asked and answered
//! about one.

use std::collections::BTreeMap;

use codec::cursor::Cursor;
use codec::writer::ByteWriter;
use transport::error::Result;
use xmip_core_transport_kafka::records::decode_batches;
use xmip_core_transport_kafka::wire::{Kafka, KafkaWrite};

use super::TOPIC;

/// One partition: the broker leading it, its first offset and its values.
#[derive(Default)]
pub(super) struct Partition {
    pub(super) leader: usize,
    pub(super) begins: usize,
    pub(super) values: Vec<Vec<u8>>,
    /// When each batch produced says it was created, in milliseconds since
    /// 1970: what a broker's retention counts from.
    pub(super) created: Vec<i64>,
    /// Each producer's last sequence here.
    pub(super) producers: BTreeMap<i64, i32>,
}

impl Partition {
    pub(super) fn append(&mut self, batch: &[u8]) -> Result<()> {
        // The first timestamp: bytes 27 to 35.
        self.created.push(Cursor::new(&batch[27..35]).i64_be()?);
        let records = decode_batches(batch)?.into_iter();
        self.values
            .extend(records.map(|record| record.value.unwrap_or_default()));
        Ok(())
    }
}

/// The one partition of the one topic a request asks of.
pub(super) fn one_partition(asked: &mut Cursor<'_>) -> Result<i32> {
    asked.count()?;
    asked.nullable_string()?;
    asked.count()?;
    Ok(asked.i32_be()?)
}

/// An answer of one topic and one partition, as far as the partition.
pub(super) fn answered(answer: &mut Vec<u8>, partition: i32) -> Result<()> {
    answer
        .count(1)?
        .nullable_string(Some(TOPIC))?
        .count(1)?
        .i32_be(partition);
    Ok(())
}
