//! The record batch, message format version 2: a header with a CRC-32C over
//! everything after it, then records each behind a varint length — the
//! unit a Produce carries and a Fetch returns.
//!
//! A record's fields are zig-zagged varints; the varint, the zig-zag and
//! CRC-32C (`CRC_32_ISCSI`) are codec's. A record carries its headers
//! after its value — a count, then each key and value behind its length —
//! which is where the wire event's Kafka binding puts an event's `ce_`
//! attributes and its `content-type`. Nothing was written there, and
//! nothing read, until 2026-09-26.

use codec::crc::CRC_32_ISCSI;
use codec::cursor::Cursor;
use codec::varint::{unzigzag, zigzag};
use codec::writer::ByteWriter;
use transport::error::{Result, protocol_error};

use crate::wire::prefix;

/// A record header: its key and its value. A null value — length -1 on
/// the wire — is read as an empty one.
pub type Header = (String, Vec<u8>);

/// One record as it was read: its offset in the partition, its key, its
/// value and its headers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    pub offset: i64,
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
    pub headers: Vec<Header>,
}

/// A record to write: its key and its value, each nullable, and its
/// headers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Entry<'a> {
    pub key: Option<&'a [u8]>,
    pub value: Option<&'a [u8]>,
    pub headers: &'a [Header],
}

impl<'a> Entry<'a> {
    /// A key and a value, no headers.
    #[must_use]
    pub const fn new(key: Option<&'a [u8]>, value: Option<&'a [u8]>) -> Self {
        Self {
            key,
            value,
            headers: &[],
        }
    }

    /// The same entry carrying `headers`.
    #[must_use]
    pub const fn with_headers(mut self, headers: &'a [Header]) -> Self {
        self.headers = headers;
        self
    }
}

impl<'a> From<&'a Record> for Entry<'a> {
    fn from(record: &'a Record) -> Self {
        Self::new(record.key.as_deref(), record.value.as_deref()).with_headers(&record.headers)
    }
}

/// `value` zig-zagged, as a record's fields carry a signed integer: a
/// length or a delta, `field` naming it.
fn signed(value: usize, field: &str) -> Result<u64> {
    Ok(zigzag(prefix(value, field)?))
}

/// One batch of `records`, key, value and headers each, starting at
/// `base_offset`.
///
/// # Errors
/// More records, or a longer batch, than its `INT32` prefix holds.
pub fn encode_batch(base_offset: i64, records: &[Entry<'_>]) -> Result<Vec<u8>> {
    let count: i32 = prefix(records.len(), "a batch's records")?;
    let mut body = Vec::new();
    body.i16_be(0) // attributes: no compression
        .i32_be(count.saturating_sub(1).max(0)) // the last offset delta
        .i64_be(0) // first timestamp
        .i64_be(0) // max timestamp
        .i64_be(-1) // producer id
        .i16_be(-1) // producer epoch
        .i32_be(-1) // base sequence
        .i32_be(count);
    for (delta, entry) in records.iter().enumerate() {
        let mut record = vec![0u8]; // attributes
        // The timestamp and offset deltas.
        record
            .varint(zigzag(0))
            .varint(signed(delta, "an offset delta")?);
        for field in [entry.key, entry.value] {
            match field {
                Some(bytes) => record
                    .varint(signed(bytes.len(), "a key or a value")?)
                    .bytes(bytes),
                None => record.varint(zigzag(-1)),
            };
        }
        record.varint(signed(entry.headers.len(), "a record's headers")?);
        for (key, value) in entry.headers {
            record
                .varint(signed(key.len(), "a header key")?)
                .bytes(key.as_bytes())
                .varint(signed(value.len(), "a header value")?)
                .bytes(value);
        }
        body.varint(signed(record.len(), "a record")?)
            .bytes(&record);
    }
    // The batch's length counts the epoch, the magic and the CRC (9 bytes)
    // before the body; past what a usize holds is past what its prefix does.
    let length = body.len().saturating_add(9);
    let mut out = Vec::with_capacity(length.saturating_add(12));
    out.i64_be(base_offset)
        .i32_be(prefix(length, "a batch")?)
        .i32_be(-1) // partition leader epoch
        .byte(2) // magic
        .u32_be(CRC_32_ISCSI.checksum(&body))
        .bytes(&body);
    Ok(out)
}

/// Every record in `bytes`, one batch after another.
///
/// # Errors
/// A batch that breaks off, a magic that is not 2, a CRC that does not
/// check, a record that runs past its length, a record whose offset is past
/// what an `INT64` holds, or a header key that is not UTF-8.
#[expect(
    clippy::map_err_ignore,
    reason = "a TryFromIntError says only that a length was negative, which the message says"
)]
pub fn decode_batches(bytes: &[u8]) -> Result<Vec<Record>> {
    let mut records = Vec::new();
    let mut batches = Cursor::new(bytes);
    while batches.remaining().len() >= 12 {
        let base_offset = batches.i64_be()?;
        let length = usize::try_from(batches.i32_be()?)
            .map_err(|_| protocol_error("a negative batch length"))?;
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
        body.skip(36)?; // attributes to base sequence
        let count = usize::try_from(body.i32_be()?).unwrap_or(0);
        for _ in 0..count {
            let length = usize::try_from(unzigzag(body.varint()?))
                .map_err(|_| protocol_error("a negative record length"))?;
            let mut record = Cursor::new(body.take(length)?);
            record.skip(1)?; // attributes
            record.varint()?; // timestamp delta
            let offset_delta = unzigzag(record.varint()?);
            let offset = base_offset.checked_add(offset_delta).ok_or_else(|| {
                protocol_error(format!(
                    "a record {offset_delta} from offset {base_offset}, past what an INT64 holds"
                ))
            })?;
            let key = field(&mut record)?;
            let value = field(&mut record)?;
            let headers = headers(&mut record)?;
            records.push(Record {
                offset,
                key,
                value,
                headers,
            });
        }
    }
    Ok(records)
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
fn headers(record: &mut Cursor<'_>) -> Result<Vec<Header>> {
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

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use super::*;

    #[test]
    fn batches_round_trip() {
        let batch = encode_batch(
            10,
            &[
                Entry::new(Some(b"k1"), Some(b"first")),
                Entry::new(None, Some(b"second\r\n\0")),
                Entry::new(Some(b""), None),
            ],
        )
        .expect("encoded");
        let records = decode_batches(&batch).expect("decode");
        assert_eq!(records.len(), 3);
        assert_eq!(records[0].offset, 10);
        assert_eq!(records[0].key.as_deref(), Some(&b"k1"[..]));
        assert_eq!(records[1].offset, 11);
        assert_eq!(records[1].key, None);
        assert_eq!(records[1].value.as_deref(), Some(&b"second\r\n\0"[..]));
        assert_eq!(records[2].key.as_deref(), Some(&b""[..]));
        assert_eq!(records[2].value, None);
        assert!(records.iter().all(|record| record.headers.is_empty()));
        let third = encode_batch(13, &[Entry::new(None, Some(b"third"))]).expect("encoded");
        let two = [batch, third].concat();
        let records = decode_batches(&two).expect("decode two");
        assert_eq!(records.len(), 4);
        assert_eq!(records[3].offset, 13);
        assert_eq!(decode_batches(&[]).expect("empty"), [] as [Record; 0]);
    }

    #[test]
    fn headers_travel_with_their_record_in_order() {
        let headers: Vec<Header> = vec![
            ("ce_specversion".to_string(), b"1.0".to_vec()),
            ("content-type".to_string(), b"application/json".to_vec()),
            ("empty".to_string(), Vec::new()),
            ("bytes".to_string(), vec![0, 0xff, b'\n']),
        ];
        let batch = encode_batch(
            0,
            &[
                Entry::new(None, Some(b"{}")).with_headers(&headers),
                Entry::new(Some(b"k"), Some(b"bare")),
            ],
        )
        .expect("encoded");
        let records = decode_batches(&batch).expect("decode");
        assert_eq!(records[0].headers, headers);
        assert_eq!(records[0].value.as_deref(), Some(&b"{}"[..]));
        assert_eq!(records[1].headers, [] as [(String, Vec<u8>); 0]);
        let again = encode_batch(5, &[Entry::from(&records[0])]).expect("encoded");
        let read = decode_batches(&again).expect("again");
        assert_eq!(read[0].headers, headers, "a record written as it was read");
    }

    #[test]
    fn a_header_the_record_does_not_hold_is_refused() {
        let mut two_claimed = Vec::new();
        two_claimed
            .varint(zigzag(2))
            .varint(zigzag(1))
            .bytes(b"k")
            .varint(zigzag(-1));
        let error = headers(&mut Cursor::new(&two_claimed)).expect_err("one short");
        assert!(error.message.contains("end inside"), "{}", error.message);
        let mut null = Vec::new();
        null.varint(zigzag(1))
            .varint(zigzag(1))
            .bytes(b"k")
            .varint(zigzag(-1));
        let read = headers(&mut Cursor::new(&null)).expect("a null value");
        assert_eq!(read, [("k".to_string(), Vec::new())]);
        let mut binary_key = Vec::new();
        binary_key
            .varint(zigzag(1))
            .varint(zigzag(1))
            .bytes(&[0xff])
            .varint(zigzag(0));
        assert_matches!(headers(&mut Cursor::new(&binary_key)), Err(_), "not UTF-8");
        assert_eq!(
            headers(&mut Cursor::new(&[])).expect("none"),
            [] as [(String, Vec<u8>); 0]
        );
    }

    #[test]
    fn a_broken_batch_is_refused() {
        let one = || encode_batch(0, &[Entry::new(None, Some(b"x"))]).expect("encoded");
        let mut batch = one();
        let last = batch.len() - 1;
        batch[last] ^= 0xff;
        assert_matches!(decode_batches(&batch), Err(_), "CRC");
        let mut batch = one();
        batch[16] = 1;
        assert_matches!(decode_batches(&batch), Err(_), "magic");
        let batch = one();
        let error = decode_batches(&batch[..batch.len() - 3]).expect_err("cut");
        assert!(error.message.contains("runs past"), "{}", error.message);
        assert!(!error.retryable);
    }

    #[test]
    fn an_offset_past_what_an_int64_holds_is_refused() {
        let last = Entry::new(None, Some(b"last"));
        let batch = encode_batch(i64::MAX, &[last]).expect("encoded");
        let read = decode_batches(&batch).expect("the last offset an INT64 holds");
        assert_eq!(read[0].offset, i64::MAX);
        let past = Entry::new(None, Some(b"past"));
        let batch = encode_batch(i64::MAX, &[last, past]).expect("encoded");
        let error = decode_batches(&batch).expect_err("i64::MAX + 1");
        assert!(
            error.message.contains("past what an INT64 holds"),
            "{error}"
        );
        assert!(!error.retryable, "a broker that said it says it again");
    }
}
