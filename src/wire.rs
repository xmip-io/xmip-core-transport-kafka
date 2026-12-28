//! The Kafka protocol's primitive types and message framing: a request
//! header and a response header, each message behind a four-byte size.
//!
//! Integers are big-endian and read and written through codec's byte cursor
//! and writer (`i16_be`, `i32_be`, ...). What is Kafka's own is here: the
//! nullable string behind an `INT16` length, nullable bytes behind an
//! `INT32` length, and an array's count, as [`Kafka`] on the cursor and
//! [`KafkaWrite`] on the bytes being written.

use std::io::Read;

use codec::cursor::Cursor;
use codec::writer::ByteWriter;
use transport::error::{Result, fitting, protocol_error};

pub const API_PRODUCE: i16 = 0;
pub const API_FETCH: i16 = 1;
/// `ListOffsets`: where a partition begins now.
pub const API_LIST_OFFSETS: i16 = 2;
pub const API_METADATA: i16 = 3;
pub const API_OFFSET_COMMIT: i16 = 8;
pub const API_OFFSET_FETCH: i16 = 9;
/// `FindCoordinator`: the broker that keeps a consumer group.
pub const API_FIND_COORDINATOR: i16 = 10;
pub const API_JOIN_GROUP: i16 = 11;
pub const API_HEARTBEAT: i16 = 12;
pub const API_LEAVE_GROUP: i16 = 13;
pub const API_SYNC_GROUP: i16 = 14;
/// `SaslHandshake` (KIP-43): the mechanism a client asks for, and those the
/// broker offers.
pub const API_SASL_HANDSHAKE: i16 = 17;
pub const API_VERSIONS: i16 = 18;
/// `InitProducerId` (KIP-98): the producer id an idempotent producer stamps
/// its batches with.
pub const API_INIT_PRODUCER_ID: i16 = 22;
/// `SaslAuthenticate` (KIP-152): one SASL message each way, and from v1 the
/// session's lifetime (KIP-368).
pub const API_SASL_AUTHENTICATE: i16 = 36;

/// The partition holds nothing at the offset asked for: deleted since, or
/// not there yet.
pub const OFFSET_OUT_OF_RANGE: i16 = 1;
/// The group's coordinator is another broker now.
pub const NOT_COORDINATOR: i16 = 16;
/// The member's generation of its group is over.
pub const ILLEGAL_GENERATION: i16 = 22;
/// The group knows no such member: it was away longer than its session.
pub const UNKNOWN_MEMBER_ID: i16 = 25;
/// The group's members are joining again.
pub const REBALANCE_IN_PROGRESS: i16 = 27;
/// The user may not do this on the cluster.
pub const CLUSTER_AUTHORIZATION_FAILED: i16 = 31;
/// The broker does not offer the mechanism asked for.
pub const UNSUPPORTED_SASL_MECHANISM: i16 = 33;
/// A SASL request out of its place: before a handshake, or after it ended.
pub const ILLEGAL_SASL_STATE: i16 = 34;
/// The broker refused the client's proof.
pub const SASL_AUTHENTICATION_FAILED: i16 = 58;

/// The batch does not follow the last one the broker has of its producer.
pub const OUT_OF_ORDER_SEQUENCE_NUMBER: i16 = 45;
/// The broker has the batch already.
pub const DUPLICATE_SEQUENCE_NUMBER: i16 = 46;
/// The producer id is another's now.
pub const INVALID_PRODUCER_EPOCH: i16 = 47;
/// The broker keeps nothing of the producer id any more.
pub const UNKNOWN_PRODUCER_ID: i16 = 59;

/// The name a member joins its group by is given it first (KIP-394).
pub const MEMBER_ID_REQUIRED: i16 = 79;

/// The most one message may be.
pub const MAX_MESSAGE: usize = 100 * 1024 * 1024;

/// Kafka's own fields, read off codec's cursor.
pub trait Kafka<'a> {
    /// A nullable string: length -1 is `None`. Lent from the bytes read; a
    /// caller that keeps it copies it.
    ///
    /// # Errors
    /// Past the end, or not UTF-8.
    fn nullable_string(&mut self) -> Result<Option<&'a str>>;

    /// Nullable bytes: length -1 is `None`.
    ///
    /// # Errors
    /// Past the end.
    fn nullable_bytes(&mut self) -> Result<Option<&'a [u8]>>;

    /// An array's count, a null array being zero.
    ///
    /// # Errors
    /// Past the end.
    fn count(&mut self) -> Result<usize>;
}

impl<'a> Kafka<'a> for Cursor<'a> {
    fn nullable_string(&mut self) -> Result<Option<&'a str>> {
        let Ok(length) = usize::try_from(self.i16_be()?) else {
            return Ok(None);
        };
        str::from_utf8(self.take(length)?)
            .map(Some)
            .map_err(|unread| protocol_error(format!("a string that is not UTF-8: {unread}")))
    }

    fn nullable_bytes(&mut self) -> Result<Option<&'a [u8]>> {
        let Ok(length) = usize::try_from(self.i32_be()?) else {
            return Ok(None);
        };
        Ok(Some(self.take(length)?))
    }

    fn count(&mut self) -> Result<usize> {
        Ok(usize::try_from(self.i32_be()?).unwrap_or(0))
    }
}

/// An answer's topics, each with its partitions, `read` of every partition;
/// one of another topic than the one asked of is refused.
///
/// # Errors
/// Past the end, another topic, or as `read`.
pub(crate) fn each(
    answer: &mut Cursor<'_>,
    topic: &str,
    mut read: impl FnMut(&mut Cursor<'_>) -> Result<()>,
) -> Result<()> {
    for _ in 0..answer.count()? {
        let named = answer.nullable_string()?.unwrap_or_default();
        if named != topic {
            return Err(protocol_error(format!(
                "the broker answered of {named}, and was asked of {topic}"
            )));
        }
        for _ in 0..answer.count()? {
            read(answer)?;
        }
    }
    Ok(())
}

/// `bytes` over what `out` holds from `at` on: a length or a checksum
/// known only once what it counts is written behind it.
///
/// # Errors
/// Where `out` ends before `at` and the bytes after it.
pub(crate) fn fill<const N: usize>(out: &mut [u8], at: usize, bytes: [u8; N]) -> Result<()> {
    let place = out
        .get_mut(at..)
        .and_then(<[u8]>::first_chunk_mut::<N>)
        .ok_or_else(|| protocol_error(format!("no room for {N} bytes at {at}")))?;
    *place = bytes;
    Ok(())
}

/// Kafka's own fields, written beside codec's writer: each length only
/// where it fits its prefix ([`fitting`]), so the prefix always says what
/// follows: one that says other than the bytes after it is never written.
pub trait KafkaWrite {
    /// A nullable string: `None` is length -1.
    ///
    /// # Errors
    /// A string longer than an `INT16` counts.
    fn nullable_string(&mut self, value: Option<&str>) -> Result<&mut Self>;

    /// Nullable bytes: `None` is length -1.
    ///
    /// # Errors
    /// More bytes than an `INT32` counts.
    fn nullable_bytes(&mut self, value: Option<&[u8]>) -> Result<&mut Self>;

    /// An array's count; the elements follow.
    ///
    /// # Errors
    /// A count more than an `INT32` holds.
    fn count(&mut self, count: usize) -> Result<&mut Self>;
}

impl KafkaWrite for Vec<u8> {
    fn nullable_string(&mut self, value: Option<&str>) -> Result<&mut Self> {
        Ok(match value {
            Some(text) => self
                .i16_be(fitting(text.len(), "a string over its two-byte length")?)
                .bytes(text.as_bytes()),
            None => self.i16_be(-1),
        })
    }

    fn nullable_bytes(&mut self, value: Option<&[u8]>) -> Result<&mut Self> {
        Ok(match value {
            Some(bytes) => self
                .i32_be(fitting(bytes.len(), "bytes over their four-byte length")?)
                .bytes(bytes),
            None => self.i32_be(-1),
        })
    }

    fn count(&mut self, count: usize) -> Result<&mut Self> {
        Ok(self.i32_be(fitting(count, "an array over its four-byte count")?))
    }
}

/// A request: the size, the header, and `body`.
///
/// # Errors
/// A client id longer than an `INT16` counts, or a request longer than its
/// `INT32` size.
pub fn request(
    api_key: i16,
    api_version: i16,
    correlation: i32,
    client: &str,
    body: &[u8],
) -> Result<Vec<u8>> {
    // Key, version and correlation (8 bytes), the client id's length (2) and
    // the id.
    let mut out = sized(client.len().saturating_add(10), body)?;
    out.i16_be(api_key)
        .i16_be(api_version)
        .i32_be(correlation)
        .nullable_string(Some(client))?
        .bytes(body);
    Ok(out)
}

/// A response: the size, the correlation id, and `body`.
///
/// # Errors
/// A response longer than its `INT32` size.
pub fn response(correlation: i32, body: &[u8]) -> Result<Vec<u8>> {
    let mut out = sized(4, body)?;
    out.i32_be(correlation).bytes(body);
    Ok(out)
}

/// One buffer for a message of `header` bytes and `body`, its size written
/// first, so that the body is copied once.
///
/// # Errors
/// A message longer than its `INT32` size.
fn sized(header: usize, body: &[u8]) -> Result<Vec<u8>> {
    // Past what a usize holds is past what the prefix does.
    let size = header.saturating_add(body.len());
    let mut out = Vec::with_capacity(size.saturating_add(4));
    out.i32_be(fitting(size, "a message over its four-byte size")?);
    Ok(out)
}

/// Read one message behind its size, or `None` when the peer closed
/// between messages.
///
/// # Errors
/// A connection that closes mid-message, a negative size, or a size over
/// [`MAX_MESSAGE`].
pub fn read_message(reader: &mut impl Read) -> Result<Option<Vec<u8>>> {
    let Some(size) = net::read::header::<4>(reader, "a message size")? else {
        return Ok(None);
    };
    let size: usize = fitting(i32::from_be_bytes(size), "a negative message size")?;
    net::ceiling::within(size, MAX_MESSAGE, "Xmip reads in one message")?;
    Ok(Some(net::read::exact(reader, size, "a message")?))
}

/// The header of a request: api key, version, correlation id, client id,
/// and the body after them, the client id lent from the message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RequestHeader<'a> {
    pub api_key: i16,
    pub api_version: i16,
    pub correlation: i32,
    pub client: Option<&'a str>,
}

/// Split a request message into its header and body.
///
/// # Errors
/// A message shorter than a header.
pub fn read_request(message: &[u8]) -> Result<(RequestHeader<'_>, &[u8])> {
    let mut cursor = Cursor::new(message);
    let header = RequestHeader {
        api_key: cursor.i16_be()?,
        api_version: cursor.i16_be()?,
        correlation: cursor.i32_be()?,
        client: cursor.nullable_string()?,
    };
    Ok((header, cursor.remaining()))
}

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use super::*;

    /// Every primitive and every one of Kafka's own fields, written.
    fn fields() -> Result<Vec<u8>> {
        let mut body = Vec::new();
        body.i8(-1)
            .i16_be(300)
            .i32_be(-70_000)
            .i64_be(1 << 40)
            .nullable_string(Some("orders"))?
            .nullable_string(None)?
            .nullable_bytes(Some(b"bin"))?
            .nullable_bytes(None)?
            .count(2)?;
        Ok(body)
    }

    #[test]
    fn primitives_and_framing_round_trip() {
        let body = fields().expect("written");
        let request = request(API_PRODUCE, 3, 7, "xmip", &body).expect("framed");
        let message = read_message(&mut request.as_slice())
            .expect("read")
            .expect("one");
        let (header, rest) = read_request(&message).expect("header");
        assert_eq!(
            header,
            RequestHeader {
                api_key: API_PRODUCE,
                api_version: 3,
                correlation: 7,
                client: Some("xmip")
            }
        );
        let mut cursor = Cursor::new(rest);
        assert_eq!(cursor.i8().expect("i8"), -1);
        assert_eq!(cursor.i16_be().expect("i16"), 300);
        assert_eq!(cursor.i32_be().expect("i32"), -70_000);
        assert_eq!(cursor.i64_be().expect("i64"), 1 << 40);
        assert_eq!(cursor.nullable_string().expect("s"), Some("orders"));
        assert_eq!(cursor.nullable_string().expect("null"), None);
        assert_eq!(cursor.nullable_bytes().expect("b"), Some(&b"bin"[..]));
        assert_eq!(cursor.nullable_bytes().expect("null"), None);
        assert_eq!(cursor.count().expect("array"), 2);
        assert!(cursor.is_empty());
        let error = cursor.count().expect_err("past the end");
        assert!(error.message.contains("runs past"), "{}", error.message);
        assert!(!error.retryable);
        let response = response(7, &[1, 2]).expect("framed");
        let message = read_message(&mut response.as_slice())
            .expect("read")
            .expect("one");
        assert_eq!(Cursor::new(&message).i32_be().expect("correlation"), 7);
        assert_matches!(read_message(&mut &[][..]).expect("closed"), None);
        assert_matches!(read_message(&mut &[0, 0, 0, 5, 1][..]), Err(_), "short");
        assert_matches!(read_message(&mut &[0x7f, 0, 0, 0][..]), Err(_), "too big");
    }

    #[test]
    fn a_length_more_than_its_prefix_holds_is_refused_and_nothing_written() {
        let mut out = Vec::new();
        let fits = "x".repeat(32_767);
        assert_eq!(
            out.nullable_string(Some(&fits)).expect("fits").len(),
            2 + 32_767
        );
        out.clear();
        let error = out
            .nullable_string(Some(&"x".repeat(32_768)))
            .expect_err("over what an INT16 counts");
        assert!(
            error
                .message
                .contains("a string over its two-byte length: 32768"),
            "{error}"
        );
        assert!(!error.retryable);
        assert!(
            out.is_empty(),
            "no prefix that says other than what follows"
        );
        let error = out.count(usize::MAX).expect_err("over what an INT32 holds");
        assert!(
            error.message.contains("an array over its four-byte count"),
            "{error}"
        );
        assert!(out.is_empty(), "no count that says other than what follows");
    }
}
