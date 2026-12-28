//! This technology's declaration: the transport guide's "The declaration",
//! `module/core/capability/transport/doc/adding-a-transport.md`. What
//! kafka's transport reads — the topic, the partition, the offset, the group,
//! whether a send is idempotent and the timeout, and the settings that secure
//! a connection to a broker ([`SECURITY`]) — is said once here, for every
//! technology that speaks Kafka on the wire and so has that transport for its
//! own.

use xcore::settings::{Applies, Fixed, Kind, Presence, Setting, Settings};

/// The topic fetched and produced to.
pub const TOPIC: Setting = Setting {
    name: "topic",
    kind: Kind::Text,
    presence: Presence::Required,
    meaning: "The topic a Receive Location fetches and a Send Location produces to when a \
              target names no topic.",
    applies: Applies::Both,
};

/// The partition fetched and produced to, as far as Kafka numbers one.
pub const PARTITION: Setting = Setting {
    name: "partition",
    kind: Kind::Integer {
        minimum: 0,
        maximum: i32::MAX as i64,
    },
    presence: Presence::Optional,
    meaning: "The partition fetched from and produced to; partition 0 when left out.",
    applies: Applies::Both,
};

/// Where a Receive Location starts reading.
pub const OFFSET: Setting = Setting {
    name: "offset",
    kind: Kind::Integer {
        minimum: 0,
        maximum: i64::MAX,
    },
    presence: Presence::Optional,
    meaning: "The offset a Receive Location starts fetching from; the oldest record the \
              partition still keeps when left out.",
    applies: Applies::Receive,
};

/// The consumer group a Receive Location is a member of.
pub const GROUP: Setting = Setting {
    name: "group",
    kind: Kind::Text,
    presence: Presence::Optional,
    meaning: "The consumer group to receive in: its coordinator gives the Location its share \
              of the topic's partitions and keeps where the group stands in each, read from \
              the oldest record kept where it stands nowhere yet; partition and offset are \
              left out with it. The one partition is read, and Xmip keeps where, when left \
              out.",
    applies: Applies::Receive,
};

/// Whether a broker appends a record tried again once.
pub const IDEMPOTENT: Setting = Setting {
    name: "idempotent",
    kind: Kind::Boolean,
    presence: Presence::Default(Fixed::Boolean(true)),
    meaning: "Produce so that the broker appends a record once, however often its send is \
              tried again after a lost answer. A broker before Kafka 3.0 gives a producer \
              its id only where the user has IDEMPOTENT_WRITE on the cluster; false produces \
              without one.",
    applies: Applies::Send,
};

/// How long a broker is waited on: the capability's `timeout`.
pub const TIMEOUT: Setting = transport::configured::timeout(
    Applies::Both,
    None,
    "How long a broker that stops mid-message is waited on; unbounded when left out.",
);

/// The SASL mechanisms a Location logs in by, as a broker lists them: what
/// the `sasl` setting chooses among.
pub const SASL_MECHANISMS: &[&str] = &["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"];

/// Whether every connection to a broker is TLS.
pub const TLS: Setting = Setting {
    name: "tls",
    kind: Kind::Boolean,
    presence: Presence::Default(Fixed::Boolean(false)),
    meaning: "Connect to every broker in TLS, Xmip's own: the broker's certificate checked \
              against the system's trust store, and a client certificate presented where the \
              Party or Xmip's own identity holds one (SSL, or SASL_SSL with sasl).",
    applies: Applies::Both,
};

/// The name a broker's certificate must carry.
pub const TLS_NAME: Setting = Setting {
    name: "tls_name",
    kind: Kind::Text,
    presence: Presence::Optional,
    meaning: "The name the broker's certificate must carry, where it is not the broker's \
              host: b-1.example.",
    applies: Applies::Both,
};

/// The SASL mechanism every connection logs in by.
pub const SASL: Setting = Setting {
    name: "sasl",
    kind: Kind::Choice {
        choices: SASL_MECHANISMS,
    },
    presence: Presence::Optional,
    meaning: "The SASL mechanism every connection logs in by, presenting the Location's \
              secret or the Party's password; none when left out (PLAINTEXT, or SSL with \
              tls). PLAIN only over TLS.",
    applies: Applies::Both,
};

/// The user a login presents a password for.
pub const USER: Setting = Setting {
    name: "user",
    kind: Kind::Text,
    presence: Presence::Optional,
    meaning: "The user PLAIN and SCRAM log in as, where the identity presented names none.",
    applies: Applies::Both,
};

/// The most iterations a broker may ask a password to be hashed with, from
/// RFC 7677's least.
pub const SCRAM_ITERATIONS: Setting = Setting {
    name: "scram_iterations",
    kind: Kind::Integer {
        minimum: 4096,
        maximum: u32::MAX as i64,
    },
    presence: Presence::Default(Fixed::Integer(transport::Channel::MOST_ITERATIONS as i64)),
    meaning: "The most iterations a broker may ask the password to be hashed with in a SCRAM \
              login: a broker that asks for more is refused.",
    applies: Applies::Both,
};

/// What secures a connection to a broker, in the order a Location's
/// settings list it: every technology speaking Kafka declares these, read by
/// one reading (`crate::security::Security::read`).
pub const SECURITY: [Setting; 5] = [TLS, TLS_NAME, SASL, USER, SCRAM_ITERATIONS];

/// Every setting a Location takes beyond its address, the bootstrap
/// broker, `host:9092`, both sides ask first.
pub const SETTINGS: &Settings = &Settings {
    technology: env!("CARGO_PKG_NAME"),
    settings: &[
        TOPIC,
        PARTITION,
        OFFSET,
        GROUP,
        IDEMPOTENT,
        TIMEOUT,
        TLS,
        TLS_NAME,
        SASL,
        USER,
        SCRAM_ITERATIONS,
    ],
};

/// This technology's schemes, as [`transport::Configured::SCHEMES`] defines
/// them.
pub const SCHEMES: &[&str] = &["kafka"];
