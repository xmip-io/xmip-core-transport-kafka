//! A technology that speaks Kafka on the wire, as the one transport here
//! speaks for it ([`crate::KafkaTransport`]): kafka itself, and every
//! technology whose transport is this one — redpanda. What it names is what
//! the transport answers to and writes; the protocol, the security, the
//! cursor and the connections are the transport's, written once.

use net::Target;

/// What a technology speaking Kafka on the wire names of its own.
#[derive(Debug)]
pub struct Technology {
    /// The transport's name, as its repository writes it, and the scheme
    /// its origins are written in: `kafka://broker/orders/0?offset=41`.
    pub name: &'static str,
    /// The package whose words a refusal speaks in, its `CARGO_PKG_NAME`.
    pub package: &'static str,
    /// The schemes a send's target naming its own broker opens with: the
    /// technology's declared ones.
    pub schemes: &'static [&'static str],
    /// How a send's target names a broker of its own.
    pub naming: Naming,
}

/// How a send's target names a broker of its own, beside a topic alone on
/// the configured one.
#[derive(Clone, Copy, Debug)]
pub enum Naming {
    /// Under one of the technology's schemes: `kafka://host:9092/orders`
    /// (`net::Target::under`).
    Scheme,
    /// Under one of its schemes, or bare as `host:9092/orders`
    /// (`net::Target::naming_server`).
    SchemeOrBare,
}

impl Naming {
    /// `target` read as naming a broker of its own under `schemes`; `None`
    /// where it names none.
    pub(crate) fn read<'a>(self, schemes: &[&str], target: &'a str) -> Option<Target<'a>> {
        match self {
            Self::Scheme => Target::under(schemes, target),
            Self::SchemeOrBare => Target::naming_server(schemes, target),
        }
    }
}

/// Kafka itself.
pub(crate) static KAFKA: Technology = Technology {
    name: "kafka",
    package: env!("CARGO_PKG_NAME"),
    schemes: crate::declaration::SCHEMES,
    naming: Naming::Scheme,
};
