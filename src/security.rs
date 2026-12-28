//! How a Location's connections to a broker are secured: in the clear or in
//! TLS, and logged in by SASL or not — Kafka's four security protocols,
//! `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT` and `SASL_SSL`, chosen by two
//! settings, `tls` and `sasl`.
//!
//! **TLS is Xmip's own** (`xmip-core-library-tls`, the `tls` feature): the
//! hybrid key exchange first, the broker's certificate checked against the
//! operating system's trust store for the broker's host or `tls_name`, no
//! session resumed, and a client certificate presented where the identity
//! handed holds one — a Party's `mutual-tls` identity or Xmip's own — read
//! at each connection ([`tls::ClientSettings::presenting`]).
//!
//! **SASL presents the identity handed** (ADR-0019 clause 3): the `sasl`
//! setting names the mechanism as a broker lists it, and the identity goes
//! out by the presenter whose form is that mechanism in SASL
//! (`transport::Presenting::offered`) — a Party's, or the Location's own
//! secret in the form the Location names ([`Security::own`]). What each
//! mechanism says is its module's, handed in by the build (ADR-0068):
//! Kafka frames the messages and computes none of them. An identity the
//! Location cannot log in with is refused in words as the node starts; the
//! secret is read at each login (`crate::sasl`), never kept, and a
//! mechanism whose standard forbids a clear channel — PLAIN — refuses there
//! as it logs in, saying so.

use std::fmt;
use std::net::TcpStream;
use std::sync::Arc;

use transport::error::{Result, TransportError};
use transport::{Channel, Form, Frame, Presented, Presenting, Whose};
use xcore::settings::Read;
use xcore::{Clock, SystemClock};

use crate::declaration::SASL_MECHANISMS;

/// A connection a client reads and writes: TCP, or TLS over it.
pub trait Duplex: std::io::Read + std::io::Write + Send {}

impl<T: std::io::Read + std::io::Write + Send> Duplex for T {}

/// How a Location's connections are secured, and the identity it presents.
#[derive(Clone)]
pub struct Security {
    /// The technology whose words a refusal speaks in.
    pub(crate) technology: &'static str,
    /// Whether the connection is TLS: the `tls` setting.
    pub(crate) tls: bool,
    /// The name the broker's certificate must carry, where not its host.
    pub(crate) tls_name: Option<String>,
    /// The trust the broker's certificate is checked against.
    #[cfg(feature = "tls")]
    pub(crate) trust: tls::ClientSettings,
    /// The SASL mechanism every connection logs in by, as a broker lists
    /// it: the `sasl` setting.
    pub(crate) sasl: Option<&'static str>,
    /// The `user` setting: the user a password logs in as, where the
    /// identity handed names none.
    pub(crate) user: String,
    /// The `scram_iterations` setting: the most a broker may ask a
    /// password to be hashed with.
    pub(crate) scram_iterations: u32,
    pub(crate) presenting: Option<Presenting>,
    pub(crate) clock: Arc<dyn Clock>,
}

impl fmt::Debug for Security {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Security")
            .field("protocol", &self.protocol())
            .field("sasl", &self.sasl)
            .field("presenting", &self.presenting)
            .finish_non_exhaustive()
    }
}

impl Security {
    /// `PLAINTEXT`: in the clear, logged in by nothing; a refusal said in
    /// `technology`'s words.
    #[must_use]
    pub fn plain(technology: &'static str) -> Self {
        Self {
            technology,
            tls: false,
            tls_name: None,
            #[cfg(feature = "tls")]
            trust: tls::ClientSettings::native(),
            sasl: None,
            user: String::new(),
            scram_iterations: Channel::MOST_ITERATIONS,
            presenting: None,
            clock: Arc::new(SystemClock),
        }
    }

    /// As a Location's `settings` say: the ones every technology speaking
    /// Kafka declares ([`crate::declaration::SECURITY`]).
    ///
    /// # Errors
    /// Where `tls` is set and this build links no TLS, or `sasl` names a
    /// mechanism Kafka here does not log in by.
    pub fn read(technology: &'static str, settings: &Read) -> Result<Self> {
        let mut security = Self::plain(technology);
        security.tls = settings.optional_boolean("tls").unwrap_or(false);
        security.tls_name = settings.optional_text("tls_name").map(str::to_string);
        security.sasl = match settings.optional_text("sasl") {
            Some(named) => Some(security.mechanism(named)?),
            None => None,
        };
        security.user = settings
            .optional_text("user")
            .unwrap_or_default()
            .to_string();
        security.scram_iterations = settings
            .optional_integer("scram_iterations")
            .and_then(|most| u32::try_from(most).ok())
            .unwrap_or(Channel::MOST_ITERATIONS);
        security.checked()
    }

    /// The SASL mechanism `named`, as the declaration lists it.
    fn mechanism(&self, named: &str) -> Result<&'static str> {
        SASL_MECHANISMS
            .iter()
            .copied()
            .find(|listed| *listed == named)
            .ok_or_else(|| {
                self.refused(format!(
                    "\"sasl\" names '{named}', and Kafka here logs in by {}",
                    SASL_MECHANISMS.join(", ")
                ))
            })
    }

    /// What the settings ask, refused where it cannot be.
    fn checked(self) -> Result<Self> {
        if self.tls && cfg!(not(feature = "tls")) {
            return Err(self.refused(
                "the Location asks for TLS (tls = true), and this build of Xmip links no TLS \
                 for Kafka: build it with the technology's tls feature",
            ));
        }
        Ok(self)
    }

    /// Kafka's name for how the connection is secured.
    #[must_use]
    pub const fn protocol(&self) -> &'static str {
        match (self.tls, self.sasl.is_some()) {
            (false, false) => "PLAINTEXT",
            (true, false) => "SSL",
            (false, true) => "SASL_PLAINTEXT",
            (true, true) => "SASL_SSL",
        }
    }

    /// What the connection to `broker` is told as, and the most iterations its broker may
    /// ask for, as a presenter is told them.
    #[must_use]
    pub fn channel(&self, broker: &str) -> Channel {
        transport::presenting::channel_to(broker, self.tls).hashing_at_most(self.scram_iterations)
    }

    /// The forms the Location's own secret goes out in: the mechanism its
    /// `sasl` names, in SASL; none where it names none.
    #[must_use]
    pub fn own(&self) -> Vec<Form> {
        self.sasl
            .map(|name| Form::new(Frame::Sasl, name))
            .into_iter()
            .collect()
    }

    /// The same, in TLS checked against `trust` rather than the operating
    /// system's store: a test's authority, a Party's own.
    #[cfg(feature = "tls")]
    #[must_use]
    pub fn trusting(mut self, trust: tls::ClientSettings) -> Self {
        self.tls = true;
        self.trust = trust;
        self
    }

    /// The same, logging in by the SASL mechanism `sasl` as `user` where
    /// the identity handed names no user.
    ///
    /// # Errors
    /// As [`Security::read`].
    pub fn logging_in(mut self, sasl: &str, user: &str) -> Result<Self> {
        self.sasl = Some(self.mechanism(sasl)?);
        self.user = user.to_string();
        self.checked()
    }

    /// The same, telling time by `clock`: when a session is logged in
    /// again.
    #[must_use]
    pub fn timed_by(mut self, clock: &Arc<dyn Clock>) -> Self {
        self.clock = Arc::clone(clock);
        self
    }

    /// The same, presenting `presenting`, the identity its Location was
    /// handed: a client certificate in TLS, and the identity going out in
    /// its `sasl` mechanism in SASL.
    ///
    /// # Errors
    /// Where a Party presents a certificate alone and the Location asks for
    /// no TLS, an identity to log in with and the Location names no
    /// `sasl`, none going out in the mechanism it names, or a login with no
    /// user to present it for. Xmip's own certificate goes unpresented in
    /// the clear.
    pub fn presenting(mut self, presenting: Presenting) -> Result<Self> {
        let login = presenting
            .identities()
            .iter()
            .any(|held| held.form_in(Frame::Certificate).is_none());
        let party = matches!(presenting.whose(), Whose::Party(_));
        if party && !login && !self.tls {
            return Err(self.refused(format!(
                "{} presents a client certificate alone, and the Location asks for no TLS: \
                 set tls = true",
                presenting.whose()
            )));
        }
        match self.sasl {
            None if login => {
                return Err(self.refused(format!(
                    "{} presents '{}', and the Location names no \"sasl\" mechanism to log in by",
                    presenting.whose(),
                    presenting.first().secured().name()
                )));
            }
            Some(sasl) => {
                let (held, _) = self.identity_in(&presenting, sasl)?;
                if held.user(&self.user).is_empty() {
                    return Err(transport::presenting::without_user(held, "user"));
                }
            }
            None => {}
        }
        self.presenting = Some(presenting);
        Ok(self)
    }

    /// How another port of the same broker's, one that speaks no Kafka, is
    /// connected to: in TLS where `tls` says, under the same trust and
    /// name, presenting `presenting`'s certificate where it is asked for
    /// one, and logging in by no SASL.
    ///
    /// # Errors
    /// Where `tls` is asked for and this build links none.
    pub fn beside(&self, tls: bool, presenting: Option<Presenting>) -> Result<Self> {
        let beside = Self {
            tls,
            sasl: None,
            presenting,
            ..self.clone()
        };
        beside.checked()
    }

    /// The identity `sasl` logs in with, from `presenting`, and its form:
    /// the first going out in that mechanism in SASL.
    pub(crate) fn identity_in<'a>(
        &self,
        presenting: &'a Presenting,
        sasl: &str,
    ) -> Result<(&'a Presented, Form)> {
        presenting.offered(Frame::Sasl, &[sasl]).ok_or_else(|| {
            self.refused(format!(
                "the Location logs in by {sasl}, and {} holds no identity this build presents \
                 in it",
                presenting.whose()
            ))
        })
    }

    /// `tcp`, to `host`, as the connection is secured: TLS with the client
    /// certificate the identity holds read now, or the connection as it is.
    ///
    /// # Errors
    /// Where the certificate cannot be read or presented, or the handshake
    /// fails.
    pub fn wrap(&self, host: &str, tcp: TcpStream) -> Result<Box<dyn Duplex>> {
        if !self.tls {
            return Ok(Box::new(tcp));
        }
        self.guarded(host, tcp)
    }

    #[cfg(feature = "tls")]
    fn guarded(&self, host: &str, tcp: TcpStream) -> Result<Box<dyn Duplex>> {
        let mut settings = self.trust.clone();
        if let Some(name) = &self.tls_name {
            settings = settings.named(name.clone());
        }
        let certificate = self.presenting.as_ref().and_then(Presenting::certificate);
        if let Some(held) = certificate {
            let pem = held.text(xcore::SecretKind::Certificate, self.technology)?;
            settings = settings
                .presenting(pem.as_bytes())
                .map_err(|failed| self.refused(failed.message))?;
        }
        let mut guarded = settings
            .client(host, tcp)
            .map_err(|failed| TransportError::retryable(failed.message))?;
        while guarded.conn.is_handshaking() {
            guarded
                .conn
                .complete_io(&mut guarded.sock)
                .map_err(|failed| handshake_failed(&failed))?;
        }
        Ok(Box::new(guarded))
    }

    #[cfg(not(feature = "tls"))]
    fn guarded(&self, _host: &str, _tcp: TcpStream) -> Result<Box<dyn Duplex>> {
        Err(self.refused("this build of Xmip links no TLS for Kafka"))
    }

    /// A refusal for good, saying `why` in the technology's words.
    pub(crate) fn refused(&self, why: impl fmt::Display) -> TransportError {
        TransportError::permanent(format!("{}: {why}", self.technology))
    }
}

/// A TLS handshake that failed, said in words: a broker that answers no TLS
/// fails it so. Retryable where the connection broke, as any connection's.
#[cfg(feature = "tls")]
fn handshake_failed(error: &std::io::Error) -> TransportError {
    let failed = transport::error::classify("the TLS handshake with the broker", error);
    let said = format!(
        "{}: the Location asks for TLS (tls = true), and a broker whose listener is \
         PLAINTEXT or SASL_PLAINTEXT, or whose certificate the trust does not take, fails it",
        failed.message
    );
    if failed.retryable {
        TransportError::retryable(said)
    } else {
        TransportError::permanent(said)
    }
}
