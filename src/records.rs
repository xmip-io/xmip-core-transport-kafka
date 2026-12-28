//! The record batch, message format version 2: a header with a CRC-32C over
//! everything after it, then records each behind a varint length — the
//! unit a Produce carries and a Fetch returns.
//!
//! A record's fields are zig-zagged varints; the varint, the zig-zag and
//! CRC-32C (`CRC_32_ISCSI`) are codec's. A record carries its headers
//! after its value — a count, then each key and value behind its length —
//! which is where the wire event's Kafka binding puts an event's `ce_`
//! attributes and its `content-type`. Records a producer compressed are
//! decompressed as they are read (`crate::compression`).

mod decoding;

use codec::crc::CRC_32_ISCSI;
use codec::varint::{MAX_LENGTH, zigzag};
use codec::writer::ByteWriter;
use transport::error::{Result, fitting};

pub(crate) use self::decoding::{Aborted, fetched};
pub use self::decoding::{Fetched, decode_batches};
use crate::wire::fill;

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

    /// The most bytes this entry takes as a record, its length before it:
    /// its keys and values, a byte of attributes, and at most
    /// [`MAX_LENGTH`] for each varint — the length, the two deltas, the
    /// key's, the value's, the header count and two for each header.
    fn most(&self) -> usize {
        let varints = self.headers.len().saturating_mul(2).saturating_add(6);
        let fields = [self.key, self.value]
            .into_iter()
            .flatten()
            .map(<[u8]>::len);
        let headers = self
            .headers
            .iter()
            .flat_map(|(key, value)| [key.len(), value.len()]);
        fields
            .chain(headers)
            .fold(varints.saturating_mul(MAX_LENGTH), usize::saturating_add)
            .saturating_add(1)
    }
}

impl<'a> From<&'a Record> for Entry<'a> {
    fn from(record: &'a Record) -> Self {
        Self::new(record.key.as_deref(), record.value.as_deref()).with_headers(&record.headers)
    }
}

/// Who produced a batch and where it stands among theirs: what a broker
/// tells a batch produced again by, and appends it once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stamp {
    /// The producer id a broker gave.
    pub producer: i64,
    pub epoch: i16,
    /// The first record's number among what the producer produced to its
    /// partition.
    pub sequence: i32,
}

impl Stamp {
    /// No producer's: the broker appends the batch however often it comes.
    pub const NONE: Self = Self {
        producer: -1,
        epoch: -1,
        sequence: -1,
    };

    /// The stamp of the batch after a batch of one record: the sequence
    /// after the last an INT32 holds is 0, as Kafka counts it.
    #[must_use]
    pub fn next(self) -> Self {
        Self {
            sequence: self.sequence.checked_add(1).unwrap_or(0),
            ..self
        }
    }
}

/// `value` zig-zagged, as a record's fields carry a signed integer: a
/// length or a delta, `field` naming it.
fn signed(value: usize, field: &str) -> Result<u64> {
    let value: i64 = fitting(value, format_args!("{field} past what a varint holds"))?;
    Ok(zigzag(value))
}

/// The bytes of a batch's header: its base offset and its length, the
/// partition leader epoch, the magic and the CRC, then the attributes to
/// the record count.
const BATCH_HEADER: usize = 61;

/// The time of a batch that says none.
const UNTIMED: i64 = -1;

/// The most bytes a batch of `records` takes: what [`put_batch`] reserves.
#[must_use]
pub fn batch_most(records: &[Entry<'_>]) -> usize {
    records.iter().fold(BATCH_HEADER, |most, entry| {
        most.saturating_add(entry.most())
    })
}

/// One batch of `records`, key, value and headers each, starting at
/// `base_offset`.
///
/// # Errors
/// More records, or a longer batch, than its `INT32` prefix holds.
pub fn encode_batch(base_offset: i64, records: &[Entry<'_>]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    put_batch(&mut out, base_offset, records, Stamp::NONE, UNTIMED)?;
    Ok(out)
}

/// One batch of `records`, key, value and headers each, starting at
/// `base_offset`, stamped `stamp`, created at `created`, in milliseconds since
/// 1970, written after what `out` holds: a request takes the batch
/// where it goes, rather than a copy of one written apart.
///
/// # Errors
/// More records, or a longer batch, than its `INT32` prefix holds; `out`
/// is then as it was.
pub fn put_batch(
    out: &mut Vec<u8>,
    base_offset: i64,
    records: &[Entry<'_>],
    stamp: Stamp,
    created: i64,
) -> Result<()> {
    let start = out.len();
    let put = write_batch(out, start, (base_offset, stamp, created), records);
    if put.is_err() {
        out.truncate(start);
    }
    put
}

/// What [`put_batch`] writes, from `start` in `out` on.
fn write_batch(
    out: &mut Vec<u8>,
    start: usize,
    (base_offset, stamp, created): (i64, Stamp, i64),
    records: &[Entry<'_>],
) -> Result<()> {
    let count: i32 = fitting(records.len(), "a batch's records over its four-byte count")?;
    out.reserve(batch_most(records));
    // The length and the CRC count what follows them: zeros hold their
    // places until that is written.
    out.i64_be(base_offset)
        .i32_be(0) // the length, filled in below
        .i32_be(-1) // partition leader epoch
        .byte(2) // magic
        .u32_be(0) // the CRC, filled in below
        .i16_be(0) // attributes: no compression
        .i32_be(count.saturating_sub(1).max(0)) // the last offset delta
        .i64_be(created) // first timestamp
        .i64_be(created) // max timestamp
        .i64_be(stamp.producer)
        .i16_be(stamp.epoch)
        .i32_be(stamp.sequence)
        .i32_be(count);
    // A record goes behind its length, so it is written here first: one
    // buffer for the batch, as long as its longest record.
    let longest = records.iter().map(Entry::most).max();
    let mut record = Vec::with_capacity(longest.unwrap_or_default());
    for (delta, entry) in records.iter().enumerate() {
        record.clear();
        record
            .byte(0) // attributes
            .varint(zigzag(0)) // the timestamp delta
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
        out.varint(signed(record.len(), "a record")?).bytes(&record);
    }
    // The length counts from the partition leader epoch on, 12 bytes in;
    // the CRC from the attributes on, 21 bytes in. The header was written
    // above, so neither subtraction saturates.
    let written = out.len().saturating_sub(start);
    let length: i32 = fitting(
        written.saturating_sub(12),
        "a batch over its four-byte length",
    )?;
    fill(out, start.saturating_add(8), length.to_be_bytes())?;
    let checked = out.get(start.saturating_add(21)..).unwrap_or_default();
    let crc = CRC_32_ISCSI.checksum(checked);
    fill(out, start.saturating_add(17), crc.to_be_bytes())
}

/// The attribute bit of a batch within its producer's transaction.
const TRANSACTIONAL: i16 = 0x10;

/// The attribute bit of a control batch: a transaction's marker, whose
/// records are the broker's and no producer's.
const CONTROL: i16 = 0x20;

#[cfg(test)]
mod tests {
    use super::decoding::headers;
    use codec::cursor::Cursor;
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
        let first = batch.len();
        let two = [batch, third].concat();
        for end in first..two.len() {
            let prefix = fetched(&two[..end], Vec::new()).expect("prefix");
            assert_eq!((prefix.records.len(), prefix.next), (3, 13));
        }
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
    fn a_batch_is_put_after_what_the_buffer_holds_within_its_most() {
        let headers: Vec<Header> = vec![("ce_id".to_string(), b"1".to_vec())];
        let entries = [
            Entry::new(Some(b"k"), Some(b"first")).with_headers(&headers),
            Entry::new(None, Some(&[0; 300])),
        ];
        let mut out = b"held".to_vec();
        put_batch(&mut out, 7, &entries, Stamp::NONE, UNTIMED).expect("put");
        let alone = encode_batch(7, &entries).expect("encoded");
        assert_eq!(out, [&b"held"[..], &alone].concat());
        assert!(alone.len() <= batch_most(&entries), "{}", alone.len());
        let read = decode_batches(&out[4..]).expect("decode");
        assert_eq!(read[1].value.as_deref(), Some(&[0; 300][..]));
        let mut short = [0u8; 3];
        assert_matches!(fill(&mut short, 0, [1, 2, 3, 4]), Err(_), "past the end");
        assert_matches!(fill(&mut short, 4, [1]), Err(_), "past the end");
        fill(&mut short, 1, [1, 2]).expect("in place");
        assert_eq!(short, [0, 1, 2]);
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

    /// `batch` with `attributes` for its own, and its CRC over them.
    fn attributed(mut batch: Vec<u8>, attributes: i16) -> Vec<u8> {
        batch[21..23].copy_from_slice(&attributes.to_be_bytes());
        let crc = CRC_32_ISCSI.checksum(&batch[21..]);
        batch[17..21].copy_from_slice(&crc.to_be_bytes());
        batch
    }

    #[test]
    fn a_control_batch_hands_up_nothing_and_the_next_fetch_reads_past_it() {
        let one =
            |at, value: &[u8]| encode_batch(at, &[Entry::new(None, Some(value))]).expect("encoded");
        let set = [one(4, b"kept"), attributed(one(5, b"marker"), 0x30)].concat();
        let read = fetched(&set, Vec::new()).expect("read");
        assert_eq!(read.records.len(), 1);
        assert_eq!((read.records[0].offset, read.next), (4, 6));
    }

    #[test]
    fn an_aborted_transactions_records_are_left_out_to_its_producers_marker() {
        let one = |at, producer, attributes| {
            let stamp = Stamp {
                producer,
                epoch: 0,
                sequence: 0,
            };
            let mut out = Vec::new();
            put_batch(&mut out, at, &[Entry::new(None, Some(b"v"))], stamp, 0).expect("written");
            attributed(out, attributes)
        };
        let (within, marker) = (TRANSACTIONAL, TRANSACTIONAL | CONTROL);
        let set = [
            one(0, 7, within), // committed
            one(1, 7, marker),
            one(2, 7, within), // aborted
            one(3, 8, within), // another producer's, committed
            one(4, 7, 0),      // in no transaction
            one(5, 7, within), // aborted
            one(6, 7, marker),
            one(7, 7, within), // committed
            one(8, 9, within), // aborted, its marker not reached
        ]
        .concat();
        // As it comes: a broker says them in no order.
        let aborted = [(9, 8), (7, 2)].map(|(producer, first)| Aborted { producer, first });
        let read = fetched(&set, aborted.to_vec()).expect("read");
        let offsets: Vec<i64> = read.records.iter().map(|record| record.offset).collect();
        assert_eq!(offsets, [0, 3, 4, 7]);
        assert_eq!(read.next, 9, "read past what was left out");
    }
    #[test]
    fn a_compressed_batch_is_read_and_one_that_is_not_what_it_says_is_refused() {
        let mut batch = encode_batch(7, &[Entry::new(None, Some(b"squeezed"))]).expect("encoded");
        let squeezed = snap::raw::Encoder::new()
            .compress_vec(&batch[BATCH_HEADER..])
            .expect("compressed");
        batch.truncate(BATCH_HEADER);
        batch.extend_from_slice(&squeezed);
        let length = i32::try_from(batch.len() - 12).expect("short");
        batch[8..12].copy_from_slice(&length.to_be_bytes());
        let read = fetched(&attributed(batch.clone(), 2), Vec::new()).expect("read");
        assert_eq!(read.records[0].value.as_deref(), Some(&b"squeezed"[..]));
        assert_eq!((read.records[0].offset, read.next), (7, 8));
        assert_matches!(
            fetched(&attributed(batch, 1), Vec::new()),
            Err(_),
            "not gzip"
        );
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
