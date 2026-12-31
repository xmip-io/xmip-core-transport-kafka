//! What the event-wire tests and the timing program share: the Party's
//! hub, its subscription and Event, the leader that takes its records and
//! the wire that reaches it.

use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::{Duration, Instant};

use audit::program_audit::ProgramAudit;
use audit_file::FileSink;
use audit_file::temporary::Folder;
use event::Event;
use event::filter::Filter;
use event::outcome::Outcome;
use identity_party::authorize::PartyPolicy;
use node::Stage;
use xcluster::delivery::hub::{EventSubscription, Hub};
use xcluster::delivery::subscriber::fixture;
use xcore::{PartyId, XmipJourneyId};
use xmip_core_transport_kafka::Session;
use xmip_core_transport_kafka::event_wire::{EventWire, Topic};
use xmip_core_transport_kafka::records::Record;

/// The subscriber, a remote Party.
pub(crate) const PARTY: PartyId = PartyId::new(21);

/// A hub whose policy allows the Party these tests subscribe as: being in
/// this process admits nobody (ADR-0065, amendment 2026-09-26).
pub(crate) fn allowing() -> Hub {
    Hub::new(vec![Arc::new(PartyPolicy::new().allow(PARTY))])
}

pub(crate) const TOPIC: &str = "xmip.events";

pub(crate) const TIMEOUT: Duration = Duration::from_secs(2);

/// A temporary audit directory of its own, not made yet and never the
/// estate's, in a folder removed when the test ends, once audit's keeper
/// kept what was handed to it.
pub(crate) fn audit_at(name: &str) -> (Folder, PathBuf) {
    let folder = Folder::new(&format!("kafka-{name}"));
    let at = folder.join("audit");
    (folder, at)
}

pub(crate) fn subscribed(hub: &Hub, at: &Path) -> EventSubscription {
    let audit = ProgramAudit::new("xmip-core-transport-kafka tests", Some(FileSink::new(at)));
    hub.subscribe(
        fixture::subscriber(&fixture::party(PARTY), audit),
        Filter::everything(),
        0,
    )
    .expect("allowed")
}

pub(crate) fn published() -> Event {
    Event::completed(
        Stage::Send,
        Outcome::Failure,
        format!(
            "{}/SendPort/billing",
            configure::fixture::test_cluster().node_scope(0)
        ),
    )
    .in_journey(XmipJourneyId::new(7))
    .on_artifact("billing")
    .about(PARTY)
    .saying("status", "503 Service Unavailable")
}

/// The far end: one broker session after another, the first `refusing`
/// produces answered `REQUEST_TIMED_OUT`, each record kept handed over with
/// the moment it arrived.
pub(crate) fn far_end(refusing: u32) -> (String, Receiver<(Instant, Record)>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a port");
    let address = listener.local_addr().expect("address").to_string();
    let (tell, told) = mpsc::channel();
    thread::spawn(move || {
        let mut refusing = refusing;
        while let Ok(session) = Session::accept(&listener, Some(TIMEOUT)) {
            // A refused attempt drops its connection, so each session
            // refuses once while refusals are left.
            let mut session = session.refusing(7, u32::from(refusing > 0));
            refusing = refusing.saturating_sub(1);
            while let Ok(Some(_)) = session.next_produce() {
                let now = Instant::now();
                let record = session.log(TOPIC, 0).last().expect("kept").clone();
                if tell.send((now, record)).is_err() {
                    return;
                }
            }
        }
    });
    (address, told)
}

pub(crate) fn wire(address: &str) -> EventWire {
    EventWire::new()
        .to(PARTY, Topic::new(address, TOPIC).presenting("xmip-events"))
        .timing_out_after(TIMEOUT)
}
