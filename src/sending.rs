//! The one send of a [`KafkaTransport`].

use transport::destination;
use transport::error::Result;

use crate::producing::{Attempt, produced};
use crate::records::{Entry, Stamp};
use crate::{Client, KafkaTransport};

impl KafkaTransport {
    /// Where a target names the broker and topic itself, as its
    /// technology's [`Naming`] reads it — `kafka://host:9092/orders` — or
    /// is a topic alone on this transport's cluster, or empty and this
    /// transport's topic (`transport::destination::on_server`).
    pub(super) fn resolve<'a>(&'a self, target: &'a str) -> (&'a str, &'a str) {
        let named = self.technology.naming.read(self.technology.schemes, target);
        destination::on_server(target, named, (&self.bootstrap, &self.topic))
    }

    /// The one send: one record on the target's topic, under `key` where
    /// there is one, on the connection kept for its broker, followed to the
    /// partition's leader. A keyed one tried again after its answer was
    /// lost goes out as it did then, so a broker that has it appends no
    /// second one ([`producing`]).
    pub(super) fn produce(&self, target: &str, bytes: &[u8], key: Option<&str>) -> Result<()> {
        let (broker, topic) = self.resolve(target);
        let place = (topic, self.partition);
        let entry = Entry::new(key.map(str::as_bytes), Some(bytes));
        let once = |stamp: &mut Option<Stamp>| {
            self.producers.exchange_once(
                broker,
                || Client::secured(broker, &self.client, self.timeout, &self.security),
                |client| {
                    client.follow(topic, self.partition, self.timeout)?;
                    if self.idempotent {
                        produced(client, place, entry, stamp)
                    } else {
                        client
                            .produce_entry(topic, self.partition, entry)
                            .map(|_| ())
                    }
                },
            )
        };
        let Some(key) = key else {
            return once(&mut None);
        };
        let attempt = Attempt {
            topic,
            partition: self.partition,
            key,
            value: bytes,
        };
        attempt.made(&self.doubts, once)
    }
}
