//! The client's side of one connection to a broker: metadata and produce —
//! what a Location needs to append to a partition — over the connection its
//! [`Security`] secures, logged in before the first and again before its
//! session's lifetime ends (`crate::sasl`). What reads on from an offset is
//! `crate::fetch`.

mod kept;

use std::collections::BTreeMap;
use std::fmt;
use std::io::{BufReader, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::Duration;

use codec::cursor::Cursor;
use codec::writer::ByteWriter;
use transport::error::{Result, TransportError, classify, fitting, protocol_error};
use transport::socket;

use crate::metadata::TopicMetadata;
use crate::records::{Entry, Stamp, batch_most, put_batch};
use crate::security::{Duplex, Security};
use crate::wire::{
    API_INIT_PRODUCER_ID, API_METADATA, API_PRODUCE, CLUSTER_AUTHORIZATION_FAILED, Kafka,
    KafkaWrite, fill, read_message, request,
};

/// The `acks` a produce asks for: -1, every in-sync replica has the record
/// before the broker answers. The leader alone (1) loses an acknowledged
/// record when it fails over before a follower copied it, and Xmip
/// acknowledges only what is durable, so there is no setting for it; how
/// many replicas are in sync at least is the topic's
/// `min.insync.replicas`.
pub const ALL_IN_SYNC_REPLICAS: i16 = -1;

/// What a broker answered a produce: its error, 0 for none, and the offset
/// the record is at.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Answered {
    pub(crate) error: i16,
    pub(crate) offset: i64,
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
    /// The broker connected to, `host:port`.
    pub(crate) destination: String,
    route: Option<(String, i32)>,
    /// Whether it carries no more: an exchange broke off part way, so the
    /// next answer is not the next request's.
    spent: bool,
    /// The producer id the broker gave this connection, once one was asked
    /// for, stamped with no sequence yet.
    producer: Option<Stamp>,
    /// The stamp of the next batch to each partition produced to.
    stamps: BTreeMap<(String, i32), Stamp>,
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
            spent: false,
            producer: None,
            stamps: BTreeMap::new(),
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
        let known = self.metadata(topic)?;
        let leader = known.leader(topic, partition)?;
        if leader != self.destination {
            *self = Self::secured(leader, &self.name, timeout, &self.security)?;
        }
        self.route = Some((topic.to_owned(), partition));
        Ok(())
    }

    /// Metadata v1 for `topic`.
    ///
    /// # Errors
    /// Where the broker went away, or answered an error for the topic.
    pub fn metadata(&mut self, topic: &str) -> Result<TopicMetadata> {
        self.renewed()?;
        // The count and the topic's length take 6 bytes.
        let mut body = Vec::with_capacity(topic.len().saturating_add(6));
        body.count(1)?.nullable_string(Some(topic))?;
        let answer = self.call(API_METADATA, 1, &body)?;
        TopicMetadata::read(topic, &answer)
    }

    /// The stamp of the next record to `partition` of `topic`, under the
    /// producer id this connection asks its broker for once
    /// (`InitProducerId` v0, KIP-98).
    ///
    /// # Errors
    /// Where the broker went away or gives this user no producer id.
    pub(crate) fn stamp(&mut self, topic: &str, partition: i32) -> Result<Stamp> {
        let key = (topic.to_owned(), partition);
        if let Some(next) = self.stamps.get(&key) {
            return Ok(*next);
        }
        let first = match self.producer {
            Some(first) => first,
            None => self.producer_id()?,
        };
        self.producer = Some(first);
        Ok(first)
    }

    /// The record stamped `stamp` is at the broker: the next to the
    /// partition follows it.
    pub(crate) fn stamped(&mut self, topic: &str, partition: i32, stamp: Stamp) {
        self.stamps
            .insert((topic.to_owned(), partition), stamp.next());
    }

    fn producer_id(&mut self) -> Result<Stamp> {
        self.renewed()?;
        let mut body = Vec::with_capacity(6);
        // No transactional ID, so its timeout says nothing.
        body.nullable_string(None)?.i32_be(i32::MAX);
        let answer = self.call(API_INIT_PRODUCER_ID, 0, &body)?;
        let mut reader = Cursor::new(&answer);
        reader.i32_be()?; // throttle
        let error = reader.i16_be()?;
        let producer = reader.i64_be()?;
        let epoch = reader.i16_be()?;
        match error {
            0 => Ok(Stamp {
                producer,
                epoch,
                sequence: 0,
            }),
            CLUSTER_AUTHORIZATION_FAILED => Err(self.security.refused(
                "the broker lets this user produce no idempotent record: allow it \
                 IDEMPOTENT_WRITE on the cluster, or set idempotent = false",
            )),
            other => Err(broker_error(other, "the producer id")),
        }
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
        let answered = self.produce_stamped((topic, partition), entry, Stamp::NONE)?;
        if answered.error != 0 {
            return Err(broker_error(answered.error, "the produce"));
        }
        Ok(answered.offset)
    }

    /// The same, stamped `stamp`: what the broker answered, its error the
    /// caller's to judge.
    ///
    /// # Errors
    /// Where the broker went away, or as [`Client::produce_entry`] refuses.
    pub(crate) fn produce_stamped(
        &mut self,
        (topic, partition): (&str, i32),
        entry: Entry<'_>,
        stamp: Stamp,
    ) -> Result<Answered> {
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
        let created = self.security.clock.unix_timestamp_nanos();
        put_batch(&mut body, 0, &entries, stamp, millis(created))?;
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
        Ok(Answered {
            error: reader.i16_be()?,
            offset: reader.i64_be()?,
        })
    }

    /// Run `asking` with the broker's answers waited on for `longer` than
    /// the Location's timeout: a group's join is answered once its other
    /// members have joined too.
    ///
    /// # Errors
    /// Where the wait cannot be set, or as `asking`.
    pub(crate) fn waiting_longer<T>(
        &mut self,
        longer: Duration,
        asking: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        let waits = |failed: &std::io::Error| classify("setting the wait", failed);
        let kept = self.socket.read_timeout().map_err(|e| waits(&e))?;
        let most = kept.map(|kept| kept.saturating_add(longer));
        self.socket.set_read_timeout(most).map_err(|e| waits(&e))?;
        let asked = asking(self);
        self.socket.set_read_timeout(kept).map_err(|e| waits(&e))?;
        asked
    }

    /// One request and its answer, past the correlation ID.
    ///
    /// # Errors
    /// Where the broker went away, closed before answering, or answered
    /// another request.
    pub(crate) fn call(&mut self, api_key: i16, api_version: i16, body: &[u8]) -> Result<Vec<u8>> {
        let answered = self.answered(api_key, api_version, body);
        self.spent = answered.is_err();
        answered
    }

    /// The connection carries no more, whatever its broker still says on it.
    pub(crate) const fn spend(&mut self) {
        self.spent = true;
    }

    fn answered(&mut self, api_key: i16, api_version: i16, body: &[u8]) -> Result<Vec<u8>> {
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
        let first = self.correlation == 1;
        let mut answer = read_message(&mut self.connection)?.ok_or_else(|| {
            if !first {
                // It answered before, so it is a broker that stops.
                return TransportError::retryable("the broker closed before answering");
            }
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

/// `nanos` since 1970 as a record's time counts them, in milliseconds.
fn millis(nanos: i128) -> i64 {
    i64::try_from(nanos.div_euclid(1_000_000)).unwrap_or(i64::MAX)
}

/// A broker error code as an error: the retriable ones retryable.
pub(crate) fn broker_error(code: i16, what: &str) -> TransportError {
    let message = format!("the broker answered {what} with error {code}");
    match code {
        3 | 5..=9 | 13..=16 | 19 | 20 | 56 | 74 | 75 | 78 => TransportError::retryable(message),
        _ => TransportError::permanent(message),
    }
}
