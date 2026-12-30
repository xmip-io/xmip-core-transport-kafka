//! The client's side of a SASL login, and of its renewal: `SaslHandshake`
//! v1 asks for the mechanism (KIP-43), `SaslAuthenticate` v1 carries each
//! message and answers the session's lifetime (KIP-152, KIP-368), and a
//! session with a lifetime logs in again on its own connection before the
//! lifetime ends, so the broker never closes it under a producer.
//!
//! What each message says is the mechanism's, in its module
//! (`identity::authenticate::present`; ADR-0068): Kafka frames the presenter's
//! exchange, each step answering the broker's last word, and computes
//! nothing of it. What the login presents, the identity's secret, is
//! read at each login and kept no longer ([`Security::login`]).

use codec::cursor::Cursor;
use transport::error::Result;
use transport::{Exchange, Step};

use crate::client::{Client, broker_error};
use crate::security::Security;
use crate::wire::{
    API_SASL_AUTHENTICATE, API_SASL_HANDSHAKE, ILLEGAL_SASL_STATE, Kafka, KafkaWrite,
    SASL_AUTHENTICATION_FAILED, UNSUPPORTED_SASL_MECHANISM,
};

/// How far into a session's lifetime the client logs in again: at 85 per
/// cent, as Kafka's own client renews no later than, leaving the rest for a
/// broker that answers slowly.
pub const RENEW_AT_PERCENT: i128 = 85;

/// The most messages a login sends before its exchange is done: far over
/// SCRAM's two, and a bound on an exchange that never ends.
const MOST_MESSAGES: usize = 8;

impl Security {
    /// The exchange a login by `sasl` steps, its secret read now: the
    /// identity going out in that mechanism, presented on the channel this
    /// Location connects over.
    ///
    /// # Errors
    /// Where neither the Location nor a Party names a secret, the secret
    /// cannot be read, or its presenter refuses it — PLAIN on a clear
    /// channel to another machine among them.
    pub(crate) fn login(&self, broker: &str, sasl: &str) -> Result<Box<dyn Exchange>> {
        let presenting = self.presenting.as_ref().ok_or_else(|| {
            self.refused(format!(
                "the Location logs in by {sasl}, and neither it nor a Party names a secret to \
                 present"
            ))
        })?;
        let (held, form) = self.identity_in(presenting, sasl)?;
        held.exchange(form, &self.user, &self.channel(broker), self.technology)
    }
}

impl Client {
    /// Log in by the Location's `sasl` on this connection, the first time
    /// or again: the handshake, each message of the mechanism, and the
    /// moment to log in again where the broker answers a lifetime.
    ///
    /// # Errors
    /// Where the broker does not offer the mechanism, refuses the login,
    /// or does not prove itself where the mechanism checks it does —
    /// SCRAM's signature; each in words.
    pub(crate) fn log_in(&mut self, sasl: &str) -> Result<()> {
        let mut exchange = self.security.login(&self.destination, sasl)?;
        self.handshake(sasl)?;
        let (mut answered, mut lifetime) = (Vec::new(), 0);
        for _ in 0..=MOST_MESSAGES {
            let step = exchange.step(&answered).map_err(|failure| {
                self.security
                    .refused(format!("the login by {sasl} did not complete: {failure}"))
            })?;
            match step {
                Step::Send(said) => (answered, lifetime) = self.step(sasl, said.bytes())?,
                Step::Done => {
                    self.renew_at = (lifetime > 0).then(|| {
                        // An INT64 of milliseconds, in nanoseconds and times the
                        // percent, stays far inside an i128: nothing saturates.
                        let lifetime = i128::from(lifetime)
                            .saturating_mul(1_000_000)
                            .saturating_mul(RENEW_AT_PERCENT)
                            .div_euclid(100);
                        self.security
                            .clock
                            .monotonic_nanos()
                            .saturating_add(lifetime)
                    });
                    return Ok(());
                }
            }
        }
        Err(self.security.refused(format!(
            "the login by {sasl} sent {MOST_MESSAGES} messages and did not finish"
        )))
    }

    /// Log in again where the session's lifetime is near its end: what
    /// every request asks first.
    ///
    /// # Errors
    /// As [`Client::log_in`].
    pub(crate) fn renewed(&mut self) -> Result<()> {
        let due = self
            .renew_at
            .is_some_and(|at| self.security.clock.monotonic_nanos() >= at);
        match self.security.sasl {
            Some(sasl) if due => self.log_in(sasl),
            _ => Ok(()),
        }
    }

    /// `SaslHandshake` v1 for `sasl`.
    fn handshake(&mut self, sasl: &str) -> Result<()> {
        // The mechanism behind its INT16 length.
        let mut body = Vec::with_capacity(sasl.len().saturating_add(2));
        body.nullable_string(Some(sasl))?;
        let answer = self.call(API_SASL_HANDSHAKE, 1, &body)?;
        let mut reader = Cursor::new(&answer);
        let error = reader.i16_be()?;
        let mut offered = Vec::new();
        for _ in 0..reader.count()? {
            offered.push(reader.nullable_string()?.unwrap_or_default());
        }
        match error {
            0 => Ok(()),
            UNSUPPORTED_SASL_MECHANISM => Err(self.security.refused(format!(
                "the broker logs a client in by {}, and the Location by {sasl}",
                offered.join(", ")
            ))),
            ILLEGAL_SASL_STATE => Err(self.security.refused(format!(
                "the broker's listener logs no client in by SASL (PLAINTEXT or SSL), and the \
                 Location logs in by {sasl}"
            ))),
            other => Err(broker_error(other, "the SASL handshake")),
        }
    }

    /// One `SaslAuthenticate` v1: `bytes` out, the broker's answer and the
    /// session's lifetime in milliseconds back, 0 for none.
    fn step(&mut self, sasl: &str, bytes: &[u8]) -> Result<(Vec<u8>, i64)> {
        // The bytes behind their INT32 length.
        let mut body = Vec::with_capacity(bytes.len().saturating_add(4));
        body.nullable_bytes(Some(bytes))?;
        let answer = self.call(API_SASL_AUTHENTICATE, 1, &body)?;
        let mut reader = Cursor::new(&answer);
        let error = reader.i16_be()?;
        let said = reader.nullable_string()?.unwrap_or_default();
        let answered = reader.nullable_bytes()?.unwrap_or_default().to_vec();
        let lifetime = reader.i64_be()?;
        match error {
            0 => Ok((answered, lifetime)),
            SASL_AUTHENTICATION_FAILED => Err(self
                .security
                .refused(format!("the broker refused the login by {sasl}: {said}"))),
            other => Err(broker_error(other, "a SASL login")),
        }
    }
}
