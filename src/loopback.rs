//! Both ends of one Kafka exchange on this machine (ADR-0051): a
//! [`crate::Session`] at an ephemeral local port takes the one record a
//! producer of its own sends to the transport's topic, for kafka and for
//! every technology whose transport is kafka's.

use std::net::TcpListener;
use std::time::Duration;

use transport::arrived::next_arrival;
use transport::error::Result;
use transport::listening::{Accepting, Listening};
use transport::loopback::{FarEnd, LOOPBACK_TIMEOUT, Loopback};
use transport::{ArrivalIdentity, Configured, Transport};

use crate::{KafkaTransport, Session, Technology};

impl KafkaTransport {
    /// Both ends on this machine: an ephemeral local port, the loopback
    /// timeout, one topic called `probe`.
    #[must_use]
    pub fn loopback() -> Self {
        Self::loopback_as(&crate::technology::KAFKA)
    }

    /// The same, speaking as `technology`.
    #[must_use]
    pub fn loopback_as(technology: &'static Technology) -> Self {
        Self::speaking_as(technology, "127.0.0.1:0", "probe").timing_out_after(LOOPBACK_TIMEOUT)
    }
}

/// What a far end does with its one producer and its one record, waiting
/// `timeout` on each: the leader's side of a loopback round. It holds the
/// timeout rather than the transport: the transport carries a cursor under
/// a lock, and a far end has no offset to keep.
fn producing(timeout: Option<Duration>) -> impl Accepting {
    move |listener: &TcpListener| {
        next_arrival(
            Session::accept(listener, timeout)?.next_produce()?,
            "the client closed without producing",
        )
    }
}

impl Loopback for KafkaTransport {
    fn arrival_identity(&self) -> ArrivalIdentity {
        ArrivalIdentity::Unnamed(
            "the broker delivers it: its headers say who sent it, the peer is the broker",
        )
    }

    fn far_end(&self) -> Result<Box<dyn FarEnd>> {
        Ok(Box::new(Listening::new(
            producing(self.timeout),
            self.bind()?,
        )))
    }

    /// A producer of its own to `address`, speaking as this transport
    /// does, one record on its topic, acknowledged by all in-sync replicas
    /// before it returns.
    fn send_to(&self, address: &str, payload: &[u8]) -> Result<()> {
        let mut near =
            Self::speaking_as(self.technology, address, &self.topic).on_partition(self.partition);
        near.timeout = self.timeout;
        near.send(&self.topic, payload)
    }
}
