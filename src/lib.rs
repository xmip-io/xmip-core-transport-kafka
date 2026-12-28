#![forbid(unsafe_code)]
#![cfg_attr(
    not(test),
    warn(
        clippy::arithmetic_side_effects,
        clippy::indexing_slicing,
        reason = "a Party's bytes are read checked; a test indexes what it built"
    )
)]

//! Streams that arrive as Kafka records. One record is one Stream, the
//! topic, partition and offset kept beside it.
//!
//! Kafka is the event backbone: partitioned logs on a cluster of brokers,
//! producers that append, consumers that read on from an offset they keep,
//! on port 9092. A Receive Location fetches its partition past what it
//! handed up and hands each record's value up once ([`Reading`]); the
//! record's acknowledgement, after the runtime's receive cycle, moves the
//! cursor past it when accepted or refused for good and leaves it when the
//! cycle failed, so a failed record is fetched again. A Send Location
//! produces, and a record counts as sent only once every in-sync replica
//! has it: Xmip acknowledges only what is durable, so a leader that fails
//! over loses nothing acknowledged. [`Session`] is one broker's worth of
//! protocol for one connection over logs kept in memory, the far end a
//! test stands up (ADR-0051); no Location accepts clients through it.
//!
//! What is here is the protocol as it stands since message format 2:
//! Metadata v1 to find each partition's leader, which every produce and
//! fetch goes to; Produce v3 acknowledged by all in-sync replicas, stamped
//! so that a broker appends a record tried again once ([`producing`]);
//! Fetch v10; record batches with their CRC-32C, read as their producer
//! compressed them ([`compression`]). A Receive Location reads one
//! partition from an offset, or, naming a `group`, the partitions the
//! group's coordinator gives it, from where the group stands ([`group`]).
//!
//! **Every connection is secured as its Location says** ([`security`]):
//! in TLS, Xmip's own, presenting a Party's or Xmip's own certificate where
//! the broker asks (the `tls` feature); and logged in by SASL — PLAIN over
//! TLS, SCRAM-SHA-256 or SCRAM-SHA-512 — presenting the Location's secret
//! or its Party's identity through the mechanism's presenter, and logged in
//! again before the session's lifetime ends ([`sasl`]). The far end takes
//! both: a [`Session`] accepted through the node's guard answers in TLS,
//! and one handed an [`Admission`] logs its client in through the identity
//! gates it asks ([`admission`]). The mechanisms are their modules', handed
//! in by the build; Kafka frames their messages and links none (ADR-0068).
//! Not spoken yet: GSSAPI, OAUTHBEARER and `AWS_MSK_IAM`; transactions.
//!
//! The origin URI carries what the fetch knew: `kafka://broker/orders/0?offset=41`.
//!
//! The event capability rides this transport (ADR-0065 clause 3):
//! [`event_wire`] produces a `WireEvent` as one record — the body
//! its value, the attributes and the content type its headers, as the
//! wire event's Kafka binding says — and reads one back off a record.
//!
//! **A technology that speaks Kafka on the wire has this transport for
//! its own** ([`Technology`]): redpanda's holds one speaking as Redpanda,
//! with Redpanda's name, origins, refusals and target forms, and adds only
//! its Admin API's check before a receive.
//!
//! **Built with its `declaration` feature alone** the crate is
//! [`declaration`].

#[cfg(feature = "default")]
pub mod admission;
#[cfg(feature = "default")]
pub mod client;
#[cfg(feature = "default")]
mod compression;
#[cfg(feature = "default")]
mod configured;
#[cfg(feature = "declaration")]
pub mod declaration;
#[cfg(feature = "default")]
pub mod event_wire;
#[cfg(feature = "default")]
mod fetch;
#[cfg(feature = "default")]
mod group;
#[cfg(feature = "default")]
mod loopback;
#[cfg(feature = "default")]
pub mod metadata;
#[cfg(feature = "default")]
mod opening;
#[cfg(feature = "default")]
mod producing;
#[cfg(feature = "default")]
pub mod reading;
#[cfg(feature = "default")]
pub mod records;
#[cfg(feature = "default")]
pub mod sasl;
#[cfg(feature = "default")]
pub mod security;
#[cfg(feature = "default")]
mod sending;
#[cfg(feature = "default")]
pub mod session;
#[cfg(feature = "default")]
mod technology;
#[cfg(feature = "default")]
pub mod wire;

#[cfg(feature = "default")]
use std::sync::Arc;
#[cfg(feature = "default")]
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(feature = "default")]
use std::time::Duration;

#[cfg(feature = "default")]
pub use admission::Admission;
#[cfg(feature = "default")]
pub use client::Client;
#[cfg(feature = "default")]
use fetch::Part;
#[cfg(feature = "default")]
use group::Group;
#[cfg(feature = "default")]
pub use metadata::TopicMetadata;
#[cfg(feature = "default")]
use producing::Doubts;
#[cfg(feature = "default")]
pub use reading::Reading;
#[cfg(feature = "default")]
pub use records::{Fetched, Record};
#[cfg(feature = "default")]
pub use security::Security;
#[cfg(feature = "default")]
pub use session::{Event, Session};
#[cfg(feature = "default")]
use technology::KAFKA;
#[cfg(feature = "default")]
pub use technology::{Naming, Technology};
#[cfg(feature = "default")]
use transport::error::Result;
#[cfg(feature = "default")]
use transport::{Arrived, Directions, Pool, Transport};

/// Kafka's transport, for kafka and for every technology that speaks Kafka
/// on the wire ([`Technology`]).
#[cfg(feature = "default")]
#[derive(Debug)]
pub struct KafkaTransport {
    /// The technology this transport speaks for: what it answers to and
    /// writes, and how its targets name a broker.
    technology: &'static Technology,
    bootstrap: String,
    topic: String,
    partition: i32,
    client: String,
    /// The cursor a record's acknowledgement moves, and the mark of what
    /// was handed up, which the next receive reads from.
    reading: Reading,
    /// Whether it reads on from an offset: one configured, restored or
    /// fetched from. Until then it starts at the oldest its partition keeps.
    placed: AtomicBool,
    timeout: Option<Duration>,
    /// The connections a send produces on, connected once per broker and
    /// kept.
    producers: Pool<Client>,
    /// The connection a receive fetches on, to the partition's leader:
    /// connected on the first receive and kept.
    fetchers: Pool<Client>,
    /// How every connection is secured, and the identity it presents.
    security: Arc<Security>,
    /// The consumer group a receive reads as a member of, where one is
    /// named: its partitions and where it stands in them.
    group: Option<Group>,
    /// Whether a send is stamped, so that a broker appends it once.
    idempotent: bool,
    /// The sends whose answer was lost, each under the stamp it goes again
    /// with.
    doubts: Doubts,
}

#[cfg(feature = "default")]
impl KafkaTransport {
    /// Speak to the cluster at `bootstrap` about `topic`, partition 0,
    /// reading from the oldest record it keeps, in the clear.
    #[must_use]
    pub fn new(bootstrap: impl Into<String>, topic: impl Into<String>) -> Self {
        Self::speaking_as(&KAFKA, bootstrap, topic)
    }

    /// The same, speaking as `technology`: answering to its name, writing
    /// its origins, refusing in its words, and reading its targets.
    #[must_use]
    pub fn speaking_as(
        technology: &'static Technology,
        bootstrap: impl Into<String>,
        topic: impl Into<String>,
    ) -> Self {
        Self {
            technology,
            bootstrap: bootstrap.into(),
            topic: topic.into(),
            partition: 0,
            client: "xmip".to_string(),
            reading: Reading::new(0),
            placed: AtomicBool::new(false),
            timeout: None,
            producers: Pool::new(),
            fetchers: Pool::new(),
            security: Arc::new(Security::plain(technology.package)),
            group: None,
            idempotent: true,
            doubts: Doubts::default(),
        }
    }

    /// Every connection secured as `security` says.
    #[must_use]
    pub fn secured_by(mut self, security: Security) -> Self {
        self.security = Arc::new(security);
        self
    }

    /// How every connection is secured.
    #[must_use]
    pub fn security(&self) -> &Security {
        &self.security
    }

    /// This partition rather than 0.
    #[must_use]
    pub const fn on_partition(mut self, partition: i32) -> Self {
        self.partition = partition;
        self
    }

    /// Start reading from this offset rather than the oldest kept.
    #[must_use]
    pub fn reading_from(self, offset: i64) -> Self {
        self.place(offset);
        self
    }

    /// Read on from `offset`.
    fn place(&self, offset: i64) {
        self.reading.set(offset);
        self.placed.store(true, Ordering::SeqCst);
    }

    /// What the partition's leader has past what was handed up, and the
    /// offset asked for. A Location that stands nowhere yet and finds
    /// nothing at the partition's beginning starts at the oldest kept.
    fn fetched(&self, client: &mut Client) -> Result<(i64, Part)> {
        let from = self.reading.next();
        let part = client.fetch_one(&self.topic, self.partition, from)?;
        if let Some(oldest) = part.oldest
            && !self.placed.load(Ordering::SeqCst)
        {
            self.place(oldest);
            let part = client.fetch_one(&self.topic, self.partition, oldest)?;
            return Ok((oldest, part));
        }
        self.placed.store(true, Ordering::SeqCst);
        Ok((from, part))
    }

    /// Receive as a member of the consumer group `group`: the partitions
    /// its coordinator gives this member, each from where the group stands.
    #[must_use]
    pub fn in_group(mut self, group: impl Into<String>) -> Self {
        self.group = Some(Group::named(group));
        self
    }

    /// Past the last record acknowledged in order: where a receive reads
    /// from once nothing it handed up is still in its receive cycle.
    #[must_use]
    pub fn cursor(&self) -> i64 {
        self.reading.cursor()
    }
}

#[cfg(feature = "default")]
impl Transport for KafkaTransport {
    fn name(&self) -> &'static str {
        self.technology.name
    }

    fn directions(&self) -> Directions {
        Directions::BOTH
    }

    /// None in a group: its coordinator keeps where it stands.
    fn checkpoint_scope(&self) -> Option<Vec<String>> {
        if self.group.is_some() {
            return None;
        }
        Some(vec![
            self.technology.name.to_string(),
            self.bootstrap.clone(),
            self.topic.clone(),
            self.partition.to_string(),
        ])
    }
    fn restore_position(&self, position: &str) -> Result<()> {
        let offset = position
            .parse::<i64>()
            .ok()
            .filter(|v| *v >= 0)
            .ok_or_else(|| transport::TransportError::permanent("invalid Kafka position"))?;
        self.place(offset);
        Ok(())
    }
    fn arrivals(&self) -> transport::Arrivals {
        transport::Arrivals::Ordered("a cursor moves only contiguously")
    }

    fn waiting(&self) -> transport::Waiting {
        transport::Waiting::Waits("a fetch waits on the broker for a record, up to 100 ms")
    }

    /// The records past those already handed up, fetched on the connection
    /// the first receive opened to the leader and kept, each handed up once
    /// ([`Reading`]): a record below the offset asked for, which a Fetch
    /// returns with the rest of its batch, is skipped. Nothing moves the
    /// cursor here: a record's [`transport::Verdict::Accepted`] moves it
    /// past that record, and only where it stands at that record, so it
    /// advances contiguously; [`transport::Verdict::Refused`] moves it the
    /// same way, as a log has no place to reject a record into and a
    /// refused one is not read again; [`transport::Verdict::Failed`] leaves
    /// it, and the failed record and those after it are fetched again (at
    /// least once, never a skip). In a group, the same of every partition
    /// this member is given ([`group`]). Records deleted before they were
    /// received fail one receive, in words, and the next goes on from the
    /// oldest kept (`fetch`).
    fn receive_up_to(&self, most: usize) -> Result<Vec<Arrived>> {
        if let Some(group) = &self.group {
            return group.receive(&self.dialing(), most);
        }
        let mut fetched = self.fetchers.delivered(
            self.bootstrap.as_str(),
            || self.connect(),
            1,
            |client| self.fetched(client).map(Some),
        )?;
        let Some((from, part)) = fetched.pop() else {
            return Ok(Vec::new());
        };
        let origin = format!(
            "{}://{}/{}/{}",
            self.technology.name, self.bootstrap, self.topic, self.partition
        );
        part.handed_up((&self.reading, from), most, &origin)
    }

    /// A fetch the broker holds, and a group's join, which waits for every
    /// other member's.
    fn stop_waiting(&self) {
        self.fetchers.stop_waiting();
        if let Some(group) = &self.group {
            group.stop_waiting();
        }
    }

    fn sending(&self) -> transport::Sending {
        transport::Sending::Gathered("a record batch carries its CRC-32C over the whole of it")
    }

    fn taking(&self) -> transport::Taking {
        transport::Taking::Whole("a fetch answers whole record batches")
    }

    /// Produce on the connection kept for the broker, connected on the
    /// first send to it, acknowledged by all in-sync replicas.
    /// The key is the record's key: what this transport tells a send tried
    /// again by, and, where another node tries it, what a consumer
    /// recognizes a repeat by and a compacted topic keeps one record of.
    fn send_from(&self, target: &str, outgoing: transport::Outgoing<'_>) -> Result<()> {
        let bytes: &[u8] = &outgoing.gather()?;
        self.produce(target, bytes, outgoing.key())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::assert_matches;
    use transport::Configured;
    use transport::Refusal;
    use transport::arrived::next_arrival;
    use transport::loopback::Loopback;
    use transport::payload::{edge_payloads, sized_payloads};
    use xcore::settings::Applies;

    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    #[test]
    fn a_replacement_reader_restores_the_published_position() {
        let reader = KafkaTransport::new("broker", "orders");
        let position = "105";
        assert!(reader.checkpoint_scope().is_some());
        reader.restore_position(position).expect("restore");
        assert!(reader.restore_position("invalid").is_err());
        assert_eq!(reader.cursor(), 105);
    }

    #[test]
    fn kafka_declares_its_settings_and_reads_through_them() {
        use xcore::settings::{Given, given};
        KafkaTransport::SETTINGS.assert_sound();
        let given = [
            given("topic", "orders"),
            ("partition".to_string(), Given::Integer(3)),
            ("offset".to_string(), Given::Integer(41)),
            given("timeout", "5s"),
        ];
        let built = KafkaTransport::open("broker:9092", Applies::Receive, &given).expect("built");
        assert_eq!(
            (built.bootstrap.as_str(), built.topic.as_str()),
            ("broker:9092", "orders")
        );
        assert_eq!((built.partition, built.cursor()), (3, 41));
        assert_eq!(built.timeout, Some(secs(5)));
        let Err(refused) = KafkaTransport::open("broker:9092", Applies::Send, &given) else {
            panic!("a Send Location reads from no offset");
        };
        assert!(refused.message.contains("\"offset\""), "{refused}");
    }

    #[test]
    fn a_send_location_produces_to_its_topic_and_a_target_naming_another_wins() {
        use xcore::settings::given;
        let far_end = KafkaTransport::new("127.0.0.1:0", "orders").timing_out_after(secs(2));
        let (listener, address) = far_end.bind().expect("binding");
        let location = format!("kafka://{address}");
        let near = std::thread::spawn(move || {
            let given = [given("topic", "orders"), given("timeout", "2s")];
            let near = KafkaTransport::open(&location, Applies::Send, &given)?;
            near.send(KafkaTransport::own_target(&location), b"own")?;
            near.send("invoices", b"other")
        });
        let mut session = far_end.accept_one(&listener).expect("accepting");
        let own = session.next_produce().expect("own").expect("a record");
        assert!(own.origin_uri.contains("/orders/0?"), "{}", own.origin_uri);
        let other = session.next_produce().expect("other").expect("a record");
        assert!(
            other.origin_uri.contains("/invoices/0?"),
            "{}",
            other.origin_uri
        );
        near.join().expect("thread").expect("producing");
    }

    #[test]
    fn a_producer_appends_to_a_session_and_the_offsets_count() {
        let far_end = KafkaTransport::new("127.0.0.1:0", "orders").timing_out_after(secs(2));
        let (listener, address) = far_end.bind().expect("binding");
        let producer = std::thread::spawn(move || {
            let mut client = Client::connect(&address, "probe", Some(secs(2)))?;
            let metadata = client.metadata("orders")?;
            let first = client.produce("orders", 0, Some(b"k"), b"first")?;
            let second = client.produce("orders", 0, None, b"second\r\n\0")?;
            let fetched = client.fetch("orders", 0, 1)?.records;
            Ok::<_, transport::TransportError>((metadata, first, second, fetched))
        });
        let mut session = far_end.accept_one(&listener).expect("accepting");
        let one = session.next_produce().expect("first").expect("a record");
        assert_eq!(one.bytes, b"first");
        assert!(one.origin_uri.ends_with("/orders/0?offset=0"));
        let two = session.next_produce().expect("second").expect("a record");
        assert_eq!(two.bytes, b"second\r\n\0");
        assert!(two.origin_uri.ends_with("?offset=1"));
        assert_matches!(session.next_produce().expect("closed"), None);
        let (metadata, first, second, fetched) =
            producer.join().expect("thread").expect("producing");
        assert_eq!(metadata.leaders.len(), 1);
        assert!(
            metadata
                .leader("orders", 0)
                .expect("led")
                .starts_with("127.0.0.1:")
        );
        assert_eq!((first, second), (0, 1));
        assert_eq!(fetched.len(), 1);
        assert_eq!(fetched[0].offset, 1);
        assert_eq!(fetched[0].value.as_deref(), Some(&b"second\r\n\0"[..]));
    }

    #[test]
    fn the_transport_trait_sends_and_receives_on_from_its_cursor() {
        let far_end = KafkaTransport::new("127.0.0.1:0", "orders").timing_out_after(secs(2));
        let (listener, address) = far_end.bind().expect("binding");
        let near = std::thread::spawn(move || {
            let near = KafkaTransport::new(address.clone(), "orders")
                .reading_from(1)
                .timing_out_after(secs(2));
            near.send(&format!("kafka://{address}/orders"), b"produced")?;
            let mut arrived = near.receive()?.into_iter();
            let one = arrived.next().expect("offset 1").taken()?;
            let accepted = near.cursor();
            arrived
                .next()
                .expect("offset 2")
                .refused(Refusal::Unacceptable)?;
            let refused = near.cursor();
            arrived.next().expect("offset 3").failed()?;
            let failed = near.cursor();
            let again = next_arrival(near.receive()?, "offset 3 again")?.taken()?;
            let cursors = [accepted, refused, failed, near.cursor()];
            Ok::<_, transport::TransportError>((one, cursors, again))
        });
        let mut session = far_end.accept_one(&listener).expect("accepting");
        assert_eq!(
            session.next_produce().expect("produce").expect("one").bytes,
            b"produced"
        );
        // The producer keeps its connection; the receive opens its own.
        drop(session);
        let mut session = far_end
            .accept_one(&listener)
            .expect("second")
            .with_records("orders", &[b"zero", b"one", b"two", b"three"]);
        let mut fetched_from = Vec::new();
        while let Some(event) = session.next_event().expect("serving") {
            if let Event::Fetched { offset, .. } = event {
                fetched_from.push(offset);
            }
        }
        let (one, cursors, again) = near.join().expect("thread").expect("round trip");
        assert_eq!(one.bytes, b"one");
        assert_eq!(
            cursors,
            [2, 3, 3, 4],
            "accepted and refused move the cursor past their record, failed leaves it"
        );
        assert_eq!(again.bytes, b"three");
        assert!(again.origin_uri.ends_with("/orders/0?offset=3"));
        assert_eq!(
            fetched_from,
            [1, 3],
            "only the failed record is fetched again"
        );
        assert!(far_end.claims().is_none());
    }

    #[test]
    fn a_produce_asks_every_in_sync_replica_to_acknowledge() {
        let far_end = KafkaTransport::new("127.0.0.1:0", "orders").timing_out_after(secs(2));
        let (listener, address) = far_end.bind().expect("binding");
        let near = KafkaTransport::new(address, "orders").timing_out_after(secs(2));
        std::thread::scope(|scope| {
            let sender = scope.spawn(|| near.send("orders", b"durable"));
            let mut session = far_end.accept_one(&listener).expect("accepting");
            assert_eq!(session.acks(), None);
            let produced = session.next_produce().expect("produce").expect("one");
            assert_eq!(produced.bytes, b"durable");
            assert_eq!(
                session.acks(),
                Some(-1),
                "acks on the wire: all in-sync replicas"
            );
            sender.join().expect("thread").expect("sending");
        });
    }

    #[test]
    fn whole_batches_fetched_hand_each_record_up_once_in_order() {
        let far_end = KafkaTransport::new("127.0.0.1:0", "orders").timing_out_after(secs(2));
        let (listener, address) = far_end.bind().expect("binding");
        let near = KafkaTransport::new(address, "orders")
            .reading_from(2)
            .timing_out_after(secs(2));
        std::thread::scope(|scope| {
            let receiver = scope.spawn(|| {
                // Asked again at once, as the runtime asks a waiting
                // Location, while the first two are still in their cycle.
                let first = near.receive_up_to(2)?;
                let second = near.receive_up_to(2)?;
                let mut seen = Vec::new();
                for arrived in first.into_iter().chain(second) {
                    seen.push(arrived.taken()?.bytes);
                }
                let rest = near.receive()?.len();
                Ok::<_, transport::TransportError>((seen, rest))
            });
            let values: [&[u8]; 6] = [b"zero", b"one", b"two", b"three", b"four", b"five"];
            let mut session = far_end
                .accept_one(&listener)
                .expect("accepting")
                .with_records("orders", &values)
                .in_batches(4);
            let mut fetched_from = Vec::new();
            while let Some(event) = session.next_event().expect("serving") {
                if let Event::Fetched { offset, .. } = event {
                    fetched_from.push(offset);
                }
                if fetched_from.len() == 3 {
                    break;
                }
            }
            let (seen, rest) = receiver.join().expect("thread").expect("receiving");
            assert_eq!(seen, [&b"two"[..], b"three", b"four", b"five"]);
            assert_eq!(
                rest, 0,
                "the batch's records below 6 are not handed up again"
            );
            assert_eq!(fetched_from, [2, 4, 6]);
        });
        assert_eq!(near.cursor(), 6);
    }

    #[test]
    fn a_thousand_receives_connect_once_and_a_connection_the_broker_closed_is_replaced() {
        const RECEIVES: usize = 1000;
        let far_end = KafkaTransport::new("127.0.0.1:0", "orders").timing_out_after(secs(5));
        let (listener, address) = far_end.bind().expect("binding");
        let near = KafkaTransport::new(address, "orders").timing_out_after(secs(5));
        let fetched = |session: &mut Session, from: i64| {
            let event = session.next_event().expect("fetch");
            assert_matches!(
                event,
                Some(Event::Fetched { offset, .. }) if offset == from,
                "{event:?}"
            );
        };
        std::thread::scope(|scope| {
            let receiver = scope.spawn(|| {
                let mut arrived = 0;
                for _ in 0..RECEIVES {
                    for record in near.receive()? {
                        assert!(record.source_record().is_some());
                        record.taken()?;
                        arrived += 1;
                    }
                }
                for record in near.receive()? {
                    record.taken()?;
                    arrived += 1;
                }
                Ok::<_, transport::TransportError>(arrived)
            });
            // One connection for every fetch: one session accepted.
            let mut session = far_end
                .accept_one(&listener)
                .expect("accepting")
                .with_records("orders", &[b"zero"]);
            fetched(&mut session, 0);
            for _ in 1..RECEIVES {
                fetched(&mut session, 1);
            }
            drop(session);
            let mut again = far_end
                .accept_one(&listener)
                .expect("a new connection")
                .with_records("orders", &[b"zero", b"one"]);
            fetched(&mut again, 1);
            assert_eq!(receiver.join().expect("thread").expect("fetched"), 2);
        });
        assert_eq!(near.cursor(), 2);
        assert_eq!(near.fetchers.opened(), 2);
    }

    #[test]
    fn a_thousand_sends_connect_once_and_a_connection_the_broker_closed_is_replaced() {
        const SENDS: usize = 1000;
        let far_end = KafkaTransport::new("127.0.0.1:0", "orders").timing_out_after(secs(5));
        let (listener, address) = far_end.bind().expect("binding");
        let near = Arc::new(KafkaTransport::new(address, "orders").timing_out_after(secs(5)));
        // The last send starts after the peer closed. Racing the close
        // would test an ambiguous write, which must never be auto-replayed.
        let (closed, wait) = std::sync::mpsc::channel();
        let sending = Arc::clone(&near);
        let sender = std::thread::spawn(move || {
            for n in 0..SENDS {
                sending.send("orders", n.to_string().as_bytes())?;
            }
            wait.recv().expect("broker closed");
            sending.send("orders", b"after the close")
        });
        // One connection for every produce: one session accepted.
        let mut session = far_end.accept_one(&listener).expect("accepting");
        for n in 0..SENDS {
            let produced = session.next_produce().expect("produce").expect("one");
            assert_eq!(produced.bytes, n.to_string().as_bytes());
        }
        drop(session);
        closed.send(()).expect("notify sender");
        let mut again = far_end.accept_one(&listener).expect("a new connection");
        let last = again.next_produce().expect("produce").expect("one");
        assert_eq!(last.bytes, b"after the close");
        sender.join().expect("thread").expect("sending");
        assert_eq!(near.producers.opened(), 2);
    }

    #[test]
    fn the_loopback_round_returns_the_payload_and_its_origin() {
        let loopback = KafkaTransport::loopback();
        let arrived = loopback.round(b"record").expect("round");
        assert_eq!(arrived.bytes, b"record");
        assert!(arrived.origin_uri.starts_with("kafka://127.0.0.1:"));
        assert!(arrived.origin_uri.ends_with("/probe/0?offset=0"));
        assert_matches!(loopback.ceiling(), None);
        assert_matches!(loopback.refuses(b"anything"), None);
    }

    #[test]
    fn the_loopback_returns_the_edge_payloads_whole() {
        let loopback = KafkaTransport::loopback();
        for (name, payload) in [edge_payloads(), sized_payloads()].concat() {
            let arrived = loopback.round(&payload).expect(name);
            assert!(arrived.bytes == payload, "{name} came back changed");
        }
    }
}
