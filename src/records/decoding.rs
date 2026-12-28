//! Record batches read: what a Fetch answers with, and what a Produce
//! carries.

use std::collections::BTreeSet;

use codec::crc::CRC_32_ISCSI;
use codec::cursor::Cursor;
use codec::varint::unzigzag;
use transport::error::{Result, fitting, protocol_error};

use super::{CONTROL, Header, Record, TRANSACTIONAL};
use crate::compression::decompressed;
use crate::wire::MAX_MESSAGE;

/// Every record in `bytes`, one batch after another.
///
/// # Errors
/// A batch that breaks off, a magic that is not 2, a CRC that does not
/// check, a record that runs past its length, a record whose offset is past
/// what an `INT64` holds, or a header key that is not UTF-8.
pub fn decode_batches(bytes: &[u8]) -> Result<Vec<Record>> {
    decode_set(bytes)
}

/// What a Fetch answered of one partition: the records, and where the next
/// fetch reads from.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Fetched {
    pub records: Vec<Record>,
    /// Past the last batch answered whole, whether it held a record or not:
    /// a transaction's marker and a batch compaction emptied hold none.
    pub next: i64,
}

/// A transaction aborted among what a fetch answered: its producer's, from
/// its first offset to the producer's next marker.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Aborted {
    pub(crate) producer: i64,
    pub(crate) first: i64,
}

/// What a fetch answered, as far as its last whole batch: the broker ends
/// the bytes where they are full, and the next fetch reads from there on.
/// Unlike a produce, which is read strictly. The records of the transactions
/// `aborted` names are left out, and read past.
///
/// # Errors
/// As [`decode_batches`].
pub(crate) fn fetched(bytes: &[u8], mut aborted: Vec<Aborted>) -> Result<Fetched> {
    aborted.sort_unstable_by_key(|transaction| transaction.first);
    let mut aborted = aborted.into_iter().peekable();
    // The producers whose aborted transaction the batches have come to.
    let mut aborting = BTreeSet::new();
    let mut read = Fetched::default();
    let mut made = 0usize;
    let mut batches = Cursor::new(bytes);
    // Decompressing stops at the most one message may be: the rest is left
    // for the next fetch.
    while made < MAX_MESSAGE
        && let Some(batch) = next_batch(&mut batches, true)?
    {
        while let Some(begun) = aborted.next_if(|begun| begun.first < batch.after) {
            aborting.insert(begun.producer);
        }
        if batch.attributes & CONTROL != 0 {
            // The producer's marker: its transaction ends here.
            aborting.remove(&batch.producer);
        } else if batch.attributes & TRANSACTIONAL == 0 || !aborting.contains(&batch.producer) {
            made = made.saturating_add(batch.records(&mut read.records)?);
        }
        read.next = batch.after;
    }
    Ok(read)
}

fn decode_set(bytes: &[u8]) -> Result<Vec<Record>> {
    let mut records = Vec::new();
    let mut batches = Cursor::new(bytes);
    while let Some(batch) = next_batch(&mut batches, false)? {
        batch.records(&mut records)?;
    }
    Ok(records)
}

/// One batch, its CRC checked and its records not read yet.
struct Batch<'a> {
    base_offset: i64,
    /// The offset after its last record's.
    after: i64,
    attributes: i16,
    producer: i64,
    count: usize,
    /// The records, compressed as the attributes say.
    held: &'a [u8],
}

/// The next batch of `batches`: `None` at their end, or, where `cut` says
/// the bytes may end inside one, where they do.
fn next_batch<'a>(batches: &mut Cursor<'a>, cut: bool) -> Result<Option<Batch<'a>>> {
    if batches.remaining().len() < 12 {
        return Ok(None);
    }
    let base_offset = batches.i64_be()?;
    let length: usize = fitting(batches.i32_be()?, "a negative batch length")?;
    if cut && length > batches.remaining().len() {
        return Ok(None);
    }
    let mut batch = Cursor::new(batches.take(length)?);
    batch.skip(4)?; // partition leader epoch
    if batch.byte()? != 2 {
        return Err(protocol_error("a batch that is not format version 2"));
    }
    let crc = batch.u32_be()?;
    let body = batch.take_rest();
    if CRC_32_ISCSI.checksum(body) != crc {
        return Err(protocol_error("a batch CRC that does not check"));
    }
    let mut body = Cursor::new(body);
    let attributes = body.i16_be()?;
    let last = i64::from(body.i32_be()?);
    body.skip(16)?; // first and max timestamp
    let producer = body.i64_be()?;
    body.skip(6)?; // its epoch and the base sequence
    Ok(Some(Batch {
        base_offset,
        after: base_offset.saturating_add(last).saturating_add(1),
        attributes,
        producer,
        count: usize::try_from(body.i32_be()?).unwrap_or(0),
        held: body.take_rest(),
    }))
}

impl Batch<'_> {
    /// Its records after what `into` holds, and how many bytes they were
    /// read from: none of a control batch.
    fn records(&self, into: &mut Vec<Record>) -> Result<usize> {
        if self.attributes & CONTROL != 0 {
            return Ok(0);
        }
        let made = decompressed(self.attributes, self.held)?;
        let bytes = made.as_deref().unwrap_or(self.held);
        let mut body = Cursor::new(bytes);
        for _ in 0..self.count {
            let length: usize = fitting(unzigzag(body.varint()?), "a negative record length")?;
            into.push(self.record(&mut Cursor::new(body.take(length)?))?);
        }
        Ok(bytes.len())
    }

    fn record(&self, record: &mut Cursor<'_>) -> Result<Record> {
        record.skip(1)?; // attributes
        record.varint()?; // timestamp delta
        let delta = unzigzag(record.varint()?);
        let offset = self.base_offset.checked_add(delta).ok_or_else(|| {
            protocol_error(format!(
                "a record {delta} from offset {}, past what an INT64 holds",
                self.base_offset
            ))
        })?;
        Ok(Record {
            offset,
            key: field(record)?,
            value: field(record)?,
            headers: headers(record)?,
        })
    }
}

/// A record's key or value: a zig-zagged length, -1 being `None`.
fn field(record: &mut Cursor<'_>) -> Result<Option<Vec<u8>>> {
    let Ok(length) = usize::try_from(unzigzag(record.varint()?)) else {
        return Ok(None);
    };
    Ok(Some(record.take(length)?.to_vec()))
}

/// A record's headers: a zig-zagged count, then each key and value. A
/// record that ends before its count — written before format 2 settled on
/// headers — has none.
pub(super) fn headers(record: &mut Cursor<'_>) -> Result<Vec<Header>> {
    if record.is_empty() {
        return Ok(Vec::new());
    }
    let count = usize::try_from(unzigzag(record.varint()?)).unwrap_or(0);
    let mut headers = Vec::with_capacity(count.min(64));
    for _ in 0..count {
        let key = field(record)?.unwrap_or_default();
        let key = String::from_utf8(key).map_err(|unread| {
            protocol_error(format!("a record header key that is not UTF-8: {unread}"))
        })?;
        headers.push((key, field(record)?.unwrap_or_default()));
    }
    Ok(headers)
}
