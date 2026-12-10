//! The broker's side of one connection: what a test puts at the far end,
//! and what a Location that lets a producer write straight into Xmip runs.
//!
//! Not a broker. One session answers one client from logs kept in memory:
//! Metadata names itself the leader of every partition, Produce appends,
//! Fetch reads on from an offset. Replication, retention, consumer groups
//! and the rest of a cluster are a broker's.
//!
//! A session answers in TLS where it is accepted through the node's guard
//! ([`Session::guarded`], the `tls` feature), what the handshake proved of
//! the client kept under the names the identity gates read; and logs its
//! client in by SASL where it is handed an [`Admission`], the gates it asks
//! (`crate::admission`). What it answers from its logs is `log.rs`.

mod log;

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::io::{BufReader, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::time::Duration;

use codec::cursor::Cursor;
use codec::writer::ByteWriter;
use transport::Taken;
use transport::error::{Result, TransportError, classify, protocol_error};
use transport::socket;

use crate::admission::{Admission, unadmitted};
use crate::records::Record;
use crate::security::Duplex;
use crate::wire::{
    API_FETCH, API_METADATA, API_PRODUCE, API_SASL_AUTHENTICATE, API_SASL_HANDSHAKE, API_VERSIONS,
    KafkaWrite, read_message, read_request, response,
};

/// What the client did, as [`Session::next_event`] reports it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    /// The client produced; here is what it produced, one per record.
    Produced(Taken),
    /// The client fetched `topic`'s partition from this offset.
    Fetched { topic: String, offset: i64 },
}

pub struct Session {
    /// The connection, TLS or not, read through one buffer for its life
    /// and written through it unbuffered.
    connection: BufReader<Box<dyn Duplex>>,
    /// The socket beneath, which a session closes.
    socket: TcpStream,
    peer: SocketAddr,
    local: String,
    /// What a TLS handshake proved of the client, under the names the
    /// identity gates read; nothing in the clear.
    observed: Vec<(String, String)>,
    /// The key exchange a TLS handshake agreed.
    key_exchange: Option<String>,
    /// What protects the connection: TLS where it was accepted through the
    /// node's guard, what a login is opened on.
    channel: transport::Channel,
    /// The gates a client logs in through, where it must.
    admission: Option<Admission>,
    /// Each topic's partitions, looked up by the name as it was read.
    logs: BTreeMap<String, BTreeMap<i32, Vec<Record>>>,
    pending: VecDeque<Taken>,
    refusing: Option<(i16, u32)>,
    acks: Option<i16>,
    batch: Option<usize>,
}

/// The connection has no `Debug`; what a session is shown by is its ends,
/// its channel and who logged in.
impl fmt::Debug for Session {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Session")
            .field("peer", &self.peer)
            .field("local", &self.local)
            .field("channel", &self.channel)
            .field("admission", &self.admission)
            .finish_non_exhaustive()
    }
}

impl Session {
    /// Accept one client on `listener`, in the clear.
    ///
    /// # Errors
    /// Where the connection could not be accepted.
    pub fn accept(listener: &TcpListener, timeout: Option<Duration>) -> Result<Self> {
        let (stream, peer) = socket::accept_tcp(listener, timeout)?;
        let beneath = beneath(&stream, peer)?;
        Ok(Self::over(
            Box::new(stream),
            beneath,
            transport::Channel::clear(),
        ))
    }

    /// Accept one client on `listener` in TLS, answered through `guard`,
    /// the node's: its handshake finished before a request is read, and
    /// what it proved of the client kept ([`Session::observed`]).
    ///
    /// # Errors
    /// Where the connection could not be accepted, or its handshake failed:
    /// a client that is not TLS, or whose certificate the guard does not
    /// take.
    #[cfg(feature = "tls")]
    pub fn guarded(
        listener: &TcpListener,
        timeout: Option<Duration>,
        guard: &transport::Guard,
    ) -> Result<Self> {
        let (stream, peer) = socket::accept_tcp(listener, timeout)?;
        let beneath = beneath(&stream, peer)?;
        let (guarded, observed) = guard.answer(stream)?;
        let key_exchange = guarded
            .conn
            .negotiated_key_exchange_group()
            .map(|group| format!("{:?}", group.name()));
        let mut session = Self::over(Box::new(guarded), beneath, transport::Channel::protected());
        session.observed = observed;
        session.key_exchange = key_exchange;
        Ok(session)
    }

    /// A session over `connection`, what is [`Beneath`] it, on `channel`:
    /// TLS protecting it, or clear.
    fn over(connection: Box<dyn Duplex>, beneath: Beneath, channel: transport::Channel) -> Self {
        let Beneath {
            socket,
            peer,
            local,
        } = beneath;
        Self {
            connection: BufReader::new(connection),
            socket,
            peer,
            local,
            observed: Vec::new(),
            key_exchange: None,
            channel,
            admission: None,
            logs: BTreeMap::new(),
            pending: VecDeque::new(),
            refusing: None,
            acks: None,
            batch: None,
        }
    }

    /// Log the client in through `admission` before answering anything
    /// but `ApiVersions` and the login itself.
    #[must_use]
    pub fn admitting(mut self, admission: Admission) -> Self {
        self.admission = Some(admission);
        self
    }

    /// Who the client proved to be and the mechanism it proved it by, once
    /// it logged in.
    #[must_use]
    pub fn logged_in(&self) -> Option<(&str, &str)> {
        self.admission.as_ref().and_then(Admission::logged_in)
    }

    /// What the TLS handshake proved of the client, under the names the
    /// identity gates read: its certificate's subject, issuer and
    /// fingerprint; nothing in the clear or where it presented none.
    #[must_use]
    pub fn observed(&self) -> &[(String, String)] {
        &self.observed
    }

    /// The key exchange the TLS handshake agreed, as TLS names it:
    /// `X25519MLKEM768` first; `None` in the clear.
    #[must_use]
    pub fn key_exchange(&self) -> Option<&str> {
        self.key_exchange.as_deref()
    }

    /// Answer a fetch as a broker does, with the whole batch that holds the
    /// offset asked for: the log in batches of `records` from offset 0, so
    /// a fetch from inside one returns the records before the offset too.
    #[must_use]
    pub const fn in_batches(mut self, records: usize) -> Self {
        self.batch = Some(records);
        self
    }

    /// The `acks` the latest produce asked for: -1 every in-sync replica,
    /// 1 the leader alone, 0 no answer; `None` before a produce.
    #[must_use]
    pub const fn acks(&self) -> Option<i16> {
        self.acks
    }

    /// Answer the next `times` produces with broker error `code`, keeping
    /// nothing: how a far end shows a producer a leader that moved (6) or a
    /// request that timed out (7), and the producer's retry.
    #[must_use]
    pub const fn refusing(mut self, code: i16, times: u32) -> Self {
        self.refusing = Some((code, times));
        self
    }

    /// What `topic`'s `partition` holds, in offset order, headers and all.
    #[must_use]
    pub fn log(&self, topic: &str, partition: i32) -> &[Record] {
        self.logs
            .get(topic)
            .and_then(|partitions| partitions.get(&partition))
            .map_or(&[], Vec::as_slice)
    }

    /// Hold `values` in `topic`'s partition 0 for a consumer to fetch.
    #[must_use]
    pub fn with_records(mut self, topic: &str, values: &[&[u8]]) -> Self {
        let log = self
            .logs
            .entry(topic.to_owned())
            .or_default()
            .entry(0)
            .or_default();
        for value in values {
            let offset = i64::try_from(log.len()).unwrap_or(0);
            log.push(Record {
                offset,
                key: None,
                value: Some(value.to_vec()),
                headers: Vec::new(),
            });
        }
        self
    }

    /// The next record the client produces, or `None` when it closed.
    /// Metadata and fetches are answered on the way.
    ///
    /// # Errors
    /// Where the connection broke, or nothing arrived before the timeout.
    pub fn next_produce(&mut self) -> Result<Option<Taken>> {
        loop {
            if let Some(arrived) = self.pending.pop_front() {
                return Ok(Some(arrived));
            }
            match self.next_event()? {
                Some(Event::Produced(arrived)) => return Ok(Some(arrived)),
                Some(Event::Fetched { .. }) => {}
                None => return Ok(None),
            }
        }
    }

    /// The next thing the client did, or `None` when it closed. A produce
    /// of several records reports the first here and the rest through
    /// [`Session::next_produce`].
    ///
    /// # Errors
    /// Where the connection broke, nothing arrived before the timeout, or
    /// the client asked for what this session does not serve.
    pub fn next_event(&mut self) -> Result<Option<Event>> {
        loop {
            let Some(message) = read_message(&mut self.connection)? else {
                return Ok(None);
            };
            let (header, body) = read_request(&message)?;
            if let Some(Err(refused)) = self.admission.as_ref().map(|a| a.admits(header.api_key)) {
                // Closed unanswered, as a broker closes a connection that
                // skips its login or outlives its session.
                #[expect(
                    clippy::let_underscore_must_use,
                    reason = "the refusal is what is told; a shutdown that fails finds the \
                              connection already closed"
                )]
                let _ = self.socket.shutdown(Shutdown::Both);
                return Err(refused);
            }
            let mut reader = Cursor::new(body);
            let mut answer = Vec::new();
            let mut closing = None;
            let event = match header.api_key {
                API_VERSIONS => {
                    self.answer_versions(&mut answer)?;
                    None
                }
                API_SASL_HANDSHAKE | API_SASL_AUTHENTICATE => {
                    closing = self.answer_login(header.api_key, &mut reader, &mut answer)?;
                    None
                }
                API_METADATA => {
                    self.answer_metadata(&mut reader, &mut answer)?;
                    None
                }
                API_PRODUCE => self.answer_produce(&mut reader, &mut answer)?,
                API_FETCH => self.answer_fetch(&mut reader, &mut answer)?,
                other => {
                    return Err(protocol_error(format!(
                        "api key {other} is not served here"
                    )));
                }
            };
            let bytes = response(header.correlation, &answer)?;
            let writer = self.connection.get_mut();
            writer
                .write_all(&bytes)
                .map_err(|e| classify("writing a response", &e))?;
            writer
                .flush()
                .map_err(|e| classify("flushing a response", &e))?;
            if let Some(refused) = closing {
                // Answered in words, then closed once the client has read it.
                #[expect(
                    clippy::let_underscore_must_use,
                    reason = "the refusal is what is told; a close that fails finds the client \
                              already gone"
                )]
                let _ = socket::finish(&self.socket);
                return Err(refused);
            }
            if let Some(event) = event {
                return Ok(Some(event));
            }
        }
    }

    /// `ApiVersions`: what this session serves, the login among it where
    /// it admits clients.
    fn answer_versions(&self, answer: &mut Vec<u8>) -> Result<()> {
        let served = [(API_PRODUCE, 3), (API_FETCH, 4), (API_METADATA, 1)];
        let sasl = [(API_SASL_HANDSHAKE, 1), (API_SASL_AUTHENTICATE, 1)];
        let login: &[(i16, i16)] = if self.admission.is_some() { &sasl } else { &[] };
        let listed = served.iter().chain(login);
        answer.i16_be(0).count(listed.clone().count())?;
        for (key, version) in listed {
            answer.i16_be(*key).i16_be(*version).i16_be(*version);
        }
        Ok(())
    }

    /// `SaslHandshake` or `SaslAuthenticate`, through the admission where
    /// the session has one; refused as a broker's listener without SASL
    /// refuses them where it has none. Why the connection closes once
    /// answered, where it does.
    fn answer_login(
        &mut self,
        api_key: i16,
        reader: &mut Cursor<'_>,
        answer: &mut Vec<u8>,
    ) -> Result<Option<TransportError>> {
        let Some(admission) = self.admission.as_mut() else {
            unadmitted(api_key, answer)?;
            return Ok(Some(TransportError::retryable(
                "the client asked to log in by SASL, and this far end logs no client in",
            )));
        };
        if api_key == API_SASL_HANDSHAKE {
            admission.handshake(reader, answer, self.channel)?;
            Ok(None)
        } else {
            admission.authenticate(reader, answer)
        }
    }
}

/// What lies beneath a session's connection: the socket it closes, the
/// client's address and its own.
struct Beneath {
    socket: TcpStream,
    peer: SocketAddr,
    local: String,
}

/// What lies beneath `stream`, a connection accepted from `peer`.
///
/// # Errors
/// Where the socket could not be cloned or its address read: a client that
/// already hung up.
fn beneath(stream: &TcpStream, peer: SocketAddr) -> Result<Beneath> {
    let socket = stream
        .try_clone()
        .map_err(|e| classify("cloning the connection", &e))?;
    let local = stream
        .local_addr()
        .map_err(|e| classify("reading the local address", &e))?
        .to_string();
    Ok(Beneath {
        socket,
        peer,
        local,
    })
}
