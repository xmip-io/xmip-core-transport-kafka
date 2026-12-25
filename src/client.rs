//! The client's side of one connection to a broker: metadata, produce,
//! fetch — the three requests a Location needs to append to a partition
//! and to read on from an offset — over the connection its [`Security`]
//! secures, logged in before the first and again before its session's
//! lifetime ends (`crate::sasl`).

use std::fmt;
use std::io::{BufReader, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::Duration;

use codec::cursor::Cursor;
use codec::writer::ByteWriter;
use transport::error::{Result, TransportError, classify, fitting, protocol_error};
use transport::pool::{Pooled, alive};
use transport::socket;

use crate::records::{Entry, Record, batch_most, fetched, put_batch};
use crate::security::{Duplex, Security};
use crate::wire::{
    API_FETCH, API_METADATA, API_PRODUCE, Kafka, KafkaWrite, fill, read_message, request,
};

/// The `acks` a produce asks for: -1, every in-sync replica has the record
/// before the broker answers. The leader alone (1) loses an acknowledged
/// record when it fails over before a follower copied it, and Xmip
/// acknowledges only what is durable, so there is no setting for it; how
/// many replicas are in sync at least is the topic's
/// `min.insync.replicas`.
pub const ALL_IN_SYNC_REPLICAS: i16 = -1;

/// What a Metadata answered about one topic.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TopicMetadata {
    pub partitions: Vec<i32>,
    /// The leader of partition 0, as `host:port`.
    pub leader: String,
}

/// One connection to a broker, kept between requests while the broker
/// keeps it open.
pub struct Client {
    /// The connection, TLS or not, read through one buffer for its life
    /// and written through it unbuffered.
    connection: BufReader<Box<dyn Duplex>>,
    /// The socket beneath, which says whether the broker closed it.
    socket: TcpStream,
    /// The `client.id` every request names.
    name: String,
    pub(crate) security: Arc<Security>,
    /// When the session is logged in again, on the Clock's monotonic
    /// reading: before its lifetime ends (KIP-368).
    pub(crate) renew_at: Option<i128>,
    correlation: i32,
    destination: String,
    route: Option<(String, i32)>,
}

/// The connection has no `Debug`; a client is shown by its name, how it is
/// secured and where its requests stand.
impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client")
            .field("name", &self.name)
            .field("security", &self.security)
            .field("renew_at", &self.renew_at)
            .field("correlation", &self.correlation)
            .finish_non_exhaustive()
    }
}

impl Client {
    /// Connect to `broker` in the clear, logging in by nothing.
    ///
    /// # Errors
    /// Where the broker could not be reached.
    pub fn connect(broker: &str, client: &str, timeout: Option<Duration>) -> Result<Self> {
        let plain = Arc::new(Security::plain(env!("CARGO_PKG_NAME")));
        Self::secured(broker, client, timeout, &plain)
    }

    /// Connect to `broker` as `security` says: in TLS where it asks, and
    /// logged in by its SASL mechanism before this returns.
    ///
    /// # Errors
    /// Where the broker could not be reached, TLS could not be agreed, or
    /// the login was refused; each in words.
    pub fn secured(
        broker: &str,
        client: &str,
        timeout: Option<Duration>,
        security: &Arc<Security>,
    ) -> Result<Self> {
        let tcp = socket::connect_tcp(broker, timeout)?;
        let socket = tcp
            .try_clone()
            .map_err(|e| classify("cloning the connection", &e))?;
        let host = net::authority::host_of(broker);
        let connection = BufReader::new(security.wrap(host, tcp)?);
        let mut client = Self {
            connection,
            socket,
            name: client.to_string(),
            security: Arc::clone(security),
            renew_at: None,
            correlation: 0,
            destination: broker.to_owned(),
            route: None,
        };
        if let Some(sasl) = security.sasl {
            client.log_in(sasl)?;
        }
        Ok(client)
    }

    /// When the connection is logged in again, on the Clock's monotonic
    /// reading: where the broker answered a session lifetime.
    #[must_use]
    pub const fn renews_at(&self) -> Option<i128> {
        self.renew_at
    }

    /// Connect to the leader of `topic`'s partitions, asking `bootstrap`
    /// who that is: the connection to `bootstrap` itself where it leads for partition zero. The one leader lookup, for kafka and redpanda both.
    ///
    /// # Errors
    /// Where no broker could be reached or the topic has no leader.
    pub fn to_leader(
        bootstrap: &str,
        topic: &str,
        client: &str,
        timeout: Option<Duration>,
        security: &Arc<Security>,
    ) -> Result<Self> {
        let mut near = Self::secured(bootstrap, client, timeout, security)?;
        near.follow(topic, 0, timeout)?;
        Ok(near)
    }

    /// Keep a connection for the selected partition. A rejected exchange
    /// leaves the pool, so the next attempt consults metadata again.
    pub(crate) fn follow(
        &mut self,
        topic: &str,
        partition: i32,
        timeout: Option<Duration>,
    ) -> Result<()> {
        if self
            .route
            .as_ref()
            .is_some_and(|(name, n)| name == topic && *n == partition)
        {
            return Ok(());
        }
        let leader = self.for_partition(topic, partition)?.leader;
        if leader.is_empty() {
            return Err(TransportError::retryable("no partition leader available"));
        }
        if leader != self.destination {
            *self = Self::secured(&leader, &self.name, timeout, &self.security)?;
        }
        self.route = Some((topic.to_owned(), partition));
        Ok(())
    }

    /// Metadata v1 for `topic`.
    ///
    /// # Errors
    /// Where the broker went away, or answered an error for the topic.
    pub fn metadata(&mut self, topic: &str) -> Result<TopicMetadata> {
        self.for_partition(topic, 0)
    }

    fn for_partition(&mut self, topic: &str, wanted: i32) -> Result<TopicMetadata> {
        self.renewed()?;
        // The count and the topic's length take 6 bytes.
        let mut body = Vec::with_capacity(topic.len().saturating_add(6));
        body.count(1)?.nullable_string(Some(topic))?;
        let answer = self.call(API_METADATA, 1, &body)?;
        Self::decode_metadata(topic, wanted, &answer)
    }

    fn decode_metadata(topic: &str, wanted: i32, answer: &[u8]) -> Result<TopicMetadata> {
        let mut reader = Cursor::new(answer);
        let mut brokers = Vec::new();
        for _ in 0..reader.count()? {
            let node = reader.i32_be()?;
            let host = reader.nullable_string()?.unwrap_or_default();
            let port = reader.i32_be()?;
            reader.nullable_string()?; // rack
            let address = if host.contains(':') && !host.starts_with('[') {
                format!("[{host}]:{port}")
            } else {
                format!("{host}:{port}")
            };
            brokers.push((node, address));
        }
        reader.i32_be()?; // controller
        let mut metadata = None;
        for _ in 0..reader.count()? {
            let error = reader.i16_be()?;
            let name = reader.nullable_string()?.unwrap_or_default();
            reader.i8()?; // internal
            let mut partitions = Vec::new();
            let mut leader = String::new();
            for _ in 0..reader.count()? {
                let partition_error = reader.i16_be()?;
                let partition = reader.i32_be()?;
                let leader_node = reader.i32_be()?;
                for _ in 0..reader.count()? {
                    reader.i32_be()?; // replica
                }
                for _ in 0..reader.count()? {
                    reader.i32_be()?; // isr
                }
                if partition == wanted && name == topic {
                    if partition_error != 0 {
                        return Err(broker_error(partition_error, "partition metadata"));
                    }
                    leader = brokers
                        .iter()
                        .find(|(node, _)| *node == leader_node)
                        .map_or_default(|(_, address)| address.clone());
                }
                partitions.push(partition);
            }
            if name == topic {
                if error != 0 {
                    return Err(broker_error(error, &format!("metadata for {topic}")));
                }
                metadata = Some(TopicMetadata { partitions, leader });
            }
        }
        metadata.ok_or_else(|| protocol_error(format!("no metadata for {topic}")))
    }

    /// Produce v3: one record to `partition` of `topic`, acknowledged by
    /// all in-sync replicas; the offset it was written at.
    ///
    /// # Errors
    /// Where the broker went away or answered an error.
    pub fn produce(
        &mut self,
        topic: &str,
        partition: i32,
        key: Option<&[u8]>,
        value: &[u8],
    ) -> Result<i64> {
        self.produce_entry(topic, partition, Entry::new(key, Some(value)))
    }

    /// Produce v3: one record — its key, value and headers — to
    /// `partition` of `topic`, acknowledged by all in-sync replicas
    /// ([`ALL_IN_SYNC_REPLICAS`]); the offset it was written at.
    ///
    /// # Errors
    /// Where the broker went away or answered an error, or the topic or the
    /// record is longer than its length prefix holds.
    pub fn produce_entry(&mut self, topic: &str, partition: i32, entry: Entry<'_>) -> Result<i64> {
        self.renewed()?;
        let entries = [entry];
        // The fields around the topic and the batch take 26 bytes. The batch
        // is written in its place, behind an INT32 size filled in after it.
        let fields = topic.len().saturating_add(26);
        let mut body = Vec::with_capacity(fields.saturating_add(batch_most(&entries)));
        body.nullable_string(None)?
            .i16_be(ALL_IN_SYNC_REPLICAS)
            .i32_be(10_000)
            .count(1)?
            .nullable_string(Some(topic))?
            .count(1)?
            .i32_be(partition)
            .i32_be(0); // the batch's size, filled in below
        let at = body.len();
        put_batch(&mut body, 0, &entries)?;
        let size: i32 = fitting(
            body.len().saturating_sub(at),
            "a batch over its four-byte size",
        )?;
        fill(&mut body, at.saturating_sub(4), size.to_be_bytes())?;
        let answer = self.call(API_PRODUCE, 3, &body)?;
        let mut reader = Cursor::new(&answer);
        if reader.count()? == 0 {
            return Err(protocol_error("a produce answered without a topic"));
        }
        reader.nullable_string()?;
        if reader.count()? == 0 {
            return Err(protocol_error("a produce answered without a partition"));
        }
        reader.i32_be()?;
        let error = reader.i16_be()?;
        let base_offset = reader.i64_be()?;
        if error != 0 {
            return Err(broker_error(error, "the produce"));
        }
        Ok(base_offset)
    }

    /// Fetch v4: the records of `partition` of `topic` from `offset` on.
    ///
    /// # Errors
    /// Where the broker went away or answered an error.
    pub fn fetch(&mut self, topic: &str, partition: i32, offset: i64) -> Result<Vec<Record>> {
        self.renewed()?;
        // The fields around the topic take 43 bytes.
        let mut body = Vec::with_capacity(topic.len().saturating_add(43));
        body.i32_be(-1)
            .i32_be(100)
            .i32_be(1)
            .i32_be(1 << 20)
            .i8(0)
            .count(1)?
            .nullable_string(Some(topic))?
            .count(1)?
            .i32_be(partition)
            .i64_be(offset)
            .i32_be(1 << 20);
        let answer = self.call(API_FETCH, 4, &body)?;
        let mut reader = Cursor::new(&answer);
        reader.i32_be()?; // throttle
        if reader.count()? == 0 {
            return Err(protocol_error("a fetch answered without a topic"));
        }
        reader.nullable_string()?;
        if reader.count()? == 0 {
            return Err(protocol_error("a fetch answered without a partition"));
        }
        reader.i32_be()?;
        let error = reader.i16_be()?;
        reader.i64_be()?; // high watermark
        reader.i64_be()?; // last stable offset
        for _ in 0..reader.count()? {
            reader.i64_be()?;
            reader.i64_be()?;
        }
        let set = reader.nullable_bytes()?.unwrap_or(&[]);
        if error != 0 {
            return Err(broker_error(error, "the fetch"));
        }
        fetched(set)
    }

    /// One request and its answer, past the correlation ID.
    ///
    /// # Errors
    /// Where the broker went away, closed before answering, or answered
    /// another request.
    pub(crate) fn call(&mut self, api_key: i16, api_version: i16, body: &[u8]) -> Result<Vec<u8>> {
        // A connection kept long enough counts past what an INT32 holds:
        // the ID only tells one answer from the next, so it wraps.
        self.correlation = self.correlation.wrapping_add(1);
        let message = request(api_key, api_version, self.correlation, &self.name, body)?;
        let writer = self.connection.get_mut();
        writer
            .write_all(&message)
            .map_err(|e| classify("writing a request", &e))?;
        writer
            .flush()
            .map_err(|e| classify("flushing a request", &e))?;
        let mut answer = read_message(&mut self.connection)?.ok_or_else(|| {
            protocol_error(format!(
                "the broker closed before answering: a listener that asks for SASL or TLS \
                 closes so, and the Location connects {}",
                self.security.protocol()
            ))
        })?;
        if Cursor::new(&answer).i32_be()? != self.correlation {
            return Err(protocol_error("an answer to another request"));
        }
        answer.drain(..4);
        Ok(answer)
    }
}

impl Pooled for Client {
    /// While the broker has not closed the connection.
    fn usable(&mut self) -> bool {
        alive(&self.socket)
    }
}

/// A broker error code as an error: the retriable ones retryable.
pub(crate) fn broker_error(code: i16, what: &str) -> TransportError {
    let message = format!("the broker answered {what} with error {code}");
    match code {
        3 | 5 | 6 | 7 | 8 | 9 | 13 | 14 | 15 | 16 | 19 | 20 => TransportError::retryable(message),
        _ => TransportError::permanent(message),
    }
}

#[cfg(test)]
mod routing_tests {
    use super::*;
    #[test]
    fn metadata_selects_the_leader_of_the_requested_partition() {
        let result = partition_metadata().expect("metadata");
        assert_eq!(result.leader, "broker:9002");
    }

    fn partition_metadata() -> Result<TopicMetadata> {
        let mut answer = Vec::new();
        answer.count(2)?;
        for node in 1..=2 {
            answer
                .i32_be(node)
                .nullable_string(Some("broker"))?
                .i32_be(9000 + node)
                .nullable_string(None)?;
        }
        answer
            .i32_be(1)
            .count(1)?
            .i16_be(0)
            .nullable_string(Some("orders"))?
            .i8(0)
            .count(2)?;
        for partition in 0..=1 {
            answer
                .i16_be(0)
                .i32_be(partition)
                .i32_be(partition + 1)
                .count(0)?
                .count(0)?;
        }
        Client::decode_metadata("orders", 1, &answer)
    }
}
