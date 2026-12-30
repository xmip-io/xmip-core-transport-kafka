//! The far end's side of a SASL login, as a broker's listener takes one:
//! `SaslHandshake` v1 names the mechanism, `SaslAuthenticate` v1 carries
//! each message, and the session's lifetime is answered with the last
//! (KIP-43, KIP-152, KIP-368).
//!
//! **The far end asks; it never answers for itself.** Whether a client
//! proved who it is, and may connect, is the identity gates' (ADR-0019
//! clause 2): a [`Session`](crate::Session) admitting clients is handed an
//! `identity::authenticate::admit::Admit` and steps each exchange through it, as every
//! far end in the estate that logs a client in does, opening each on the
//! channel the session answers over. The mechanisms' messages are their
//! modules', both sides in one, so the two cannot disagree; Kafka frames
//! them alone (ADR-0068).
//!
//! **A broker's rules, kept.** Before a client logs in, only `ApiVersions`
//! and the login itself are answered; anything else closes the connection,
//! as a broker closes one that skips the login. A login refused is answered
//! with its words, and then the connection closes. A session with a
//! lifetime that ends before the client logs in again closes at its next
//! request; a client logs in again as the user it logged in as, or the
//! connection closes.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use codec::cursor::Cursor;
use codec::writer::ByteWriter;
use transport::Channel;
use transport::admit::{Admit, Admitting, Answer, Opening};
use transport::error::{Result, TransportError};
use xcore::{Clock, SystemClock};

use crate::wire::{
    API_SASL_AUTHENTICATE, API_SASL_HANDSHAKE, API_VERSIONS, ILLEGAL_SASL_STATE, Kafka, KafkaWrite,
    SASL_AUTHENTICATION_FAILED, UNSUPPORTED_SASL_MECHANISM,
};

/// What a far end logs its clients in through: the gates it asks, how long
/// a session lasts, and the clock that says when it ended.
pub struct Admission {
    admit: Arc<dyn Admit>,
    lifetime: Option<Duration>,
    clock: Arc<dyn Clock>,
    /// The exchange a handshake began, and its mechanism.
    exchange: Option<(String, Box<dyn Admitting>)>,
    /// Who the client proved to be, and by which mechanism.
    logged_in: Option<(String, String)>,
    /// When the session ends, on the Clock's monotonic reading.
    ends_at: Option<i128>,
}

impl fmt::Debug for Admission {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Admission")
            .field("mechanisms", &self.admit.mechanisms())
            .field("lifetime", &self.lifetime)
            .field("logged_in", &self.logged_in)
            .finish_non_exhaustive()
    }
}

impl Admission {
    /// Logging clients in through `admit`, a session lasting until the
    /// connection closes.
    #[must_use]
    pub fn new(admit: Arc<dyn Admit>) -> Self {
        Self {
            admit,
            lifetime: None,
            clock: Arc::new(SystemClock),
            exchange: None,
            logged_in: None,
            ends_at: None,
        }
    }

    /// The same, a session lasting `lifetime` from each login, told by
    /// `clock`: the client logs in again before it ends.
    #[must_use]
    pub fn lasting(mut self, lifetime: Duration, clock: &Arc<dyn Clock>) -> Self {
        self.lifetime = Some(lifetime);
        self.clock = Arc::clone(clock);
        self
    }

    /// Who the client proved to be and the mechanism it proved it by, once
    /// it logged in.
    #[must_use]
    pub fn logged_in(&self) -> Option<(&str, &str)> {
        self.logged_in
            .as_ref()
            .map(|(user, mechanism)| (user.as_str(), mechanism.as_str()))
    }

    /// Whether `api_key` is answered now: `ApiVersions` and the login
    /// always, anything else once the client logged in and while its
    /// session lasts.
    ///
    /// # Errors
    /// Where it is not, saying why: the connection closes.
    pub(crate) fn admits(&self, api_key: i16) -> Result<()> {
        if matches!(
            api_key,
            API_VERSIONS | API_SASL_HANDSHAKE | API_SASL_AUTHENTICATE
        ) {
            return Ok(());
        }
        if self.logged_in.is_none() {
            return Err(TransportError::retryable(format!(
                "the client asked for api key {api_key} before it logged in, and the far end \
                 logs every client in by {}",
                self.admit.mechanisms().join(", ")
            )));
        }
        let now = self.clock.monotonic_nanos();
        match (self.ends_at, self.lifetime) {
            (Some(ends), Some(lifetime)) if now >= ends => Err(TransportError::retryable(format!(
                "the client's session ended {} ms after its login, and it did not log in again",
                lifetime.as_millis()
            ))),
            _ => Ok(()),
        }
    }

    /// `SaslHandshake` v1: the exchange of the mechanism asked begun on
    /// `channel` where the gates offer it, and every mechanism they offer
    /// answered.
    ///
    /// # Errors
    /// Where the request cannot be read, or a mechanism's name is longer
    /// than its prefix holds.
    pub(crate) fn handshake(
        &mut self,
        body: &mut Cursor<'_>,
        answer: &mut Vec<u8>,
        channel: Channel,
    ) -> Result<()> {
        let mechanism = body.nullable_string()?.unwrap_or_default();
        let offered = self.admit.mechanisms();
        self.exchange = self
            .admit
            .exchange(mechanism, &Opening::on(channel))
            .map(|exchange| (mechanism.to_owned(), exchange));
        let error = if self.exchange.is_some() {
            0
        } else {
            UNSUPPORTED_SASL_MECHANISM
        };
        answer.i16_be(error).count(offered.len())?;
        for name in &offered {
            answer.nullable_string(Some(name))?;
        }
        Ok(())
    }

    /// `SaslAuthenticate` v1: the client's message stepped through the
    /// exchange its handshake began, and the gates' step answered — the
    /// challenge, or the last message and the session's lifetime, or the
    /// refusal in words. Where the client is refused, or authenticates with
    /// no handshake, why: the connection closes once it is answered.
    ///
    /// # Errors
    /// Where the request cannot be read, or the answer's words or bytes are
    /// longer than their prefix holds.
    pub(crate) fn authenticate(
        &mut self,
        body: &mut Cursor<'_>,
        answer: &mut Vec<u8>,
    ) -> Result<Option<TransportError>> {
        let response = body.nullable_bytes()?.unwrap_or_default();
        let Some((mechanism, mut exchange)) = self.exchange.take() else {
            let why = "the client authenticated before a handshake named its mechanism";
            answered(answer, ILLEGAL_SASL_STATE, Some(why), &[], 0)?;
            return Ok(Some(TransportError::retryable(why)));
        };
        match exchange.step(response) {
            Answer::Challenge(challenge) => {
                self.exchange = Some((mechanism, exchange));
                answered(answer, 0, None, &challenge, 0)?;
                Ok(None)
            }
            Answer::Admitted { user, last } => {
                if let Some((before, _)) = self.logged_in.as_ref().filter(|(was, _)| *was != user) {
                    let why = format!(
                        "a session logs in again as the user it logged in as, {before}, and \
                         the client proved to be {user}"
                    );
                    answered(answer, SASL_AUTHENTICATION_FAILED, Some(&why), &[], 0)?;
                    return Ok(Some(TransportError::retryable(why)));
                }
                // A lifetime past what the answer's milliseconds or the
                // clock's nanoseconds hold is the most they hold: a ceiling.
                let lifetime = self.lifetime.map_or(0, |lasting| {
                    i64::try_from(lasting.as_millis()).unwrap_or(i64::MAX)
                });
                self.ends_at = self.lifetime.map(|lasting| {
                    let nanos = i128::try_from(lasting.as_nanos()).unwrap_or(i128::MAX);
                    self.clock.monotonic_nanos().saturating_add(nanos)
                });
                self.logged_in = Some((user, mechanism));
                answered(answer, 0, None, &last, lifetime)?;
                Ok(None)
            }
            refused => {
                let why = match refused {
                    Answer::Refused(why) => why,
                    _ => format!("the gates answered {mechanism} as this far end cannot"),
                };
                answered(answer, SASL_AUTHENTICATION_FAILED, Some(&why), &[], 0)?;
                Ok(Some(TransportError::retryable(format!(
                    "the client's login by {mechanism} was refused: {why}"
                ))))
            }
        }
    }
}

/// A far end that admits no SASL login: a handshake or an authenticate
/// answered as a broker's `PLAINTEXT` or `SSL` listener answers one, its
/// state illegal, so the client says so in words.
///
/// # Errors
/// An answer longer than its prefix holds, which its fixed words never are.
pub(crate) fn unadmitted(api_key: i16, answer: &mut Vec<u8>) -> Result<()> {
    if api_key == API_SASL_HANDSHAKE {
        answer.i16_be(ILLEGAL_SASL_STATE).count(0)?;
        Ok(())
    } else {
        let why = "the listener logs no client in by SASL";
        answered(answer, ILLEGAL_SASL_STATE, Some(why), &[], 0)
    }
}

/// A `SaslAuthenticate` v1 answer: its error, its message, the server's
/// bytes and the session's lifetime in milliseconds.
///
/// # Errors
/// Words or bytes longer than their prefix holds.
fn answered(
    answer: &mut Vec<u8>,
    error: i16,
    message: Option<&str>,
    bytes: &[u8],
    lifetime: i64,
) -> Result<()> {
    answer
        .i16_be(error)
        .nullable_string(message)?
        .nullable_bytes(Some(bytes))?
        .i64_be(lifetime);
    Ok(())
}
