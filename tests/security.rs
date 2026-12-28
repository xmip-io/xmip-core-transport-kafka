//! A connection to a broker secured both ways: a Location's client logs in
//! by SASL — PLAIN, SCRAM-SHA-256, SCRAM-SHA-512 — and connects in Xmip's
//! TLS with a Party's certificate, and the far end answers in TLS through
//! the node's guard and logs its client in through the gates it is handed
//! (`authenticate::admit::Admit`). What each mechanism says is a stand-in's
//! here (`security/stand_in.rs`): these tests prove Kafka's framing, never
//! a mechanism's messages. Every refusal is said in words.

use std::assert_matches;
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use event::binding::Carried;
use event::wire::Wire;
use transport::admit::Admit;
use transport::secured::Kept;
use transport::{Configured, Form, Frame, Transport};
use xcore::clock::Stepped;
use xcore::settings::{Applies, Given, given};
use xcore::{Clock, PartyId, SecretKind};
use xmip_core_transport_kafka::event_wire::{EventWire, Topic};
use xmip_core_transport_kafka::{
    Admission, Client, KafkaTransport, Security, Session, declaration,
};

#[path = "security/stand_in.rs"]
mod stand_in;

use stand_in::Gates;

const TIMEOUT: Duration = Duration::from_secs(5);
const TECHNOLOGY: &str = "xmip-core-transport-kafka";
const USER: &str = "orders";
/// The secret a Location names, its password.
const SECRET: &str = "kafka-login";
const SCRAM_512: &str = "SCRAM-SHA-512";

/// Secrets holding the Location's password, `password`.
fn kept(password: &str) -> Arc<Kept> {
    let kept = Arc::new(Kept::default());
    kept.set(SECRET, SecretKind::Password, password);
    kept
}

// The helpers that expect are marked a test's, so their expect is read as one.

/// A Location logging in by `sasl` as [`USER`] with `password`, in the clear.
#[cfg(test)]
fn logging_in(sasl: &'static str, password: &str) -> Security {
    Security::plain(TECHNOLOGY)
        .logging_in(sasl, USER)
        .expect("asked")
        .presenting(stand_in::own(&kept(password), SECRET, sasl))
        .expect("presented")
}

/// Gates admitting [`USER`] with `pencil` by `offered`.
fn gates(offered: &[&'static str]) -> Arc<dyn Admit> {
    Arc::new(Gates::admitting(USER, "pencil", offered))
}

/// A far end's listener on loopback, and its address.
#[cfg(test)]
fn bound() -> (TcpListener, String) {
    KafkaTransport::new("127.0.0.1:0", "orders")
        .bind()
        .expect("bound")
}

/// A far end that logs its client in through gates offering every
/// mechanism Kafka lists.
#[cfg(test)]
fn admitting(listener: &TcpListener) -> Session {
    Session::accept(listener, Some(TIMEOUT))
        .expect("accepted")
        .admitting(Admission::new(gates(declaration::SASL_MECHANISMS)))
}

/// A client of its own to `address`, secured by `security`, producing
/// `value`.
fn produced(address: &str, security: Security, value: &[u8]) -> transport::Result<i64> {
    let mut client = Client::secured(address, "probe", Some(TIMEOUT), &Arc::new(security))?;
    client.produce("orders", 0, None, value)
}

#[test]
fn a_login_of_several_messages_is_framed_each_way_and_a_wrong_password_refused_in_words() {
    for sasl in ["SCRAM-SHA-256", SCRAM_512] {
        for (password, admitted) in [("pencil", true), ("pen", false)] {
            let (listener, address) = bound();
            let near = KafkaTransport::new(address, "orders")
                .timing_out_after(TIMEOUT)
                .secured_by(logging_in(sasl, password));
            thread::scope(|scope| {
                let sender = scope.spawn(|| near.send("orders", b"logged in"));
                let mut session = admitting(&listener);
                let produced = session.next_produce();
                let sent = sender.join().expect("the sender");
                if admitted {
                    let record = produced.expect("produced").expect("one");
                    assert_eq!(record.bytes, b"logged in");
                    assert_eq!(session.logged_in(), Some((USER, sasl)));
                    sent.expect("sent");
                } else {
                    let closed = produced.expect_err("refused");
                    assert!(closed.message.contains("was refused"), "{closed}");
                    let refused = sent.expect_err("refused");
                    let said = format!("refused the login by {sasl}: the proof is not orders's");
                    assert!(refused.message.contains(&said), "{refused}");
                    assert!(!refused.retryable, "{refused}");
                }
            });
        }
    }
}

#[test]
fn a_mechanism_the_far_end_does_not_offer_is_refused_naming_those_it_does() {
    let (listener, address) = bound();
    thread::scope(|scope| {
        let client = scope.spawn(|| produced(&address, logging_in(SCRAM_512, "pencil"), b"x"));
        let mut session = Session::accept(&listener, Some(TIMEOUT))
            .expect("accepted")
            .admitting(Admission::new(gates(&["SCRAM-SHA-256"])));
        assert_matches!(session.next_produce().expect("closed"), None);
        let refused = client.join().expect("the client").expect_err("not offered");
        let said = "logs a client in by SCRAM-SHA-256, and the Location by SCRAM-SHA-512";
        assert!(refused.message.contains(said), "{refused}");
    });
}

#[test]
fn a_client_that_does_not_log_in_is_closed_unanswered_and_told_why() {
    let (listener, address) = bound();
    thread::scope(|scope| {
        let client = scope.spawn(|| produced(&address, Security::plain(TECHNOLOGY), b"x"));
        let closed = admitting(&listener)
            .next_produce()
            .expect_err("not logged in");
        assert!(closed.message.contains("before it logged in"), "{closed}");
        let refused = client.join().expect("the client").expect_err("closed");
        assert!(
            refused.message.contains("closed before answering"),
            "{refused}"
        );
        assert!(refused.message.contains("PLAINTEXT"), "{refused}");
    });
}

#[test]
fn a_far_end_that_logs_no_client_in_is_told_apart_in_words() {
    let (listener, address) = bound();
    thread::scope(|scope| {
        let client = scope.spawn(|| produced(&address, logging_in(SCRAM_512, "pencil"), b"x"));
        let mut session = Session::accept(&listener, Some(TIMEOUT)).expect("accepted");
        let closed = session.next_produce().expect_err("no login here");
        assert!(closed.message.contains("logs no client in"), "{closed}");
        let refused = client.join().expect("the client").expect_err("no SASL");
        let said = "logs no client in by SASL (PLAINTEXT or SSL)";
        assert!(refused.message.contains(said), "{refused}");
    });
}

#[test]
fn a_session_is_logged_in_again_before_its_lifetime_ends_and_closed_once_it_has() {
    let lifetime = Duration::from_mins(1);
    let stepped = Arc::new(Stepped::default());
    let clock: Arc<dyn Clock> = Arc::clone(&stepped) as Arc<dyn Clock>;
    // Renewed: the client counts on the same clock, and logs in again at
    // 85 per cent of the lifetime.
    let (listener, address) = bound();
    let security = Arc::new(logging_in(SCRAM_512, "pencil").timed_by(&clock));
    thread::scope(|scope| {
        let client = scope.spawn(|| {
            let mut client = Client::secured(&address, "probe", Some(TIMEOUT), &security)?;
            let first = client.renews_at();
            client.produce("orders", 0, None, b"first")?;
            stepped.pass(Duration::from_secs(52));
            client.produce("orders", 0, None, b"second")?;
            Ok::<_, transport::TransportError>((first, client.renews_at()))
        });
        let mut session = Session::accept(&listener, Some(TIMEOUT))
            .expect("accepted")
            .admitting(Admission::new(gates(&[SCRAM_512])).lasting(lifetime, &clock));
        for value in [&b"first"[..], b"second"] {
            let record = session.next_produce().expect("produced").expect("one");
            assert_eq!(record.bytes, value);
        }
        assert_eq!(session.logged_in(), Some((USER, SCRAM_512)));
        let renewed = client.join().expect("the client").expect("renewed");
        let at = |seconds: i128| Some(seconds * 1_000_000_000);
        assert_eq!(renewed, (at(51), at(52 + 51)));
    });
    // Not renewed: the client counts on its own clock, the far end's passes
    // the lifetime, and the next request closes the connection.
    let (listener, address) = bound();
    let (passed, waited) = mpsc::channel::<()>();
    thread::scope(|scope| {
        let client = scope.spawn(move || {
            let security = Arc::new(logging_in(SCRAM_512, "pencil"));
            let mut client = Client::secured(&address, "probe", Some(TIMEOUT), &security)?;
            client.produce("orders", 0, None, b"first")?;
            waited.recv().expect("the far end's clock passed");
            client.produce("orders", 0, None, b"late")
        });
        let mut session = Session::accept(&listener, Some(TIMEOUT))
            .expect("accepted")
            .admitting(Admission::new(gates(&[SCRAM_512])).lasting(lifetime, &clock));
        session.next_produce().expect("produced").expect("one");
        stepped.pass(lifetime);
        passed.send(()).expect("told");
        let closed = session.next_produce().expect_err("ended");
        assert!(
            closed.message.contains("ended 60000 ms after its login"),
            "{closed}"
        );
        let refused = client.join().expect("the client").expect_err("closed");
        assert!(
            refused.message.contains("closed before answering"),
            "{refused}"
        );
    });
}

#[test]
fn plain_is_refused_in_the_clear_by_its_presenter_as_the_login_is_made() {
    let (listener, address) = bound();
    thread::scope(|scope| {
        let client = scope.spawn(|| produced(&address, logging_in("PLAIN", "pencil"), b"x"));
        let mut session = admitting(&listener);
        assert_matches!(
            session.next_produce(),
            Ok(None) | Err(_),
            "nothing produced"
        );
        assert_eq!(session.logged_in(), None);
        let refused = client
            .join()
            .expect("the client")
            .expect_err("in the clear");
        assert!(
            refused.message.contains("on a channel TLS protects alone"),
            "the channel is the Location's, told to the presenter: {refused}"
        );
    });
}

#[test]
fn what_cannot_be_presented_is_refused_as_the_node_starts() {
    let unnamed = Security::plain(TECHNOLOGY)
        .presenting(kept("pencil").presenting(SECRET))
        .expect_err("no sasl");
    assert!(unnamed.message.contains("names no \"sasl\""), "{unnamed}");
    let unknown = Security::plain(TECHNOLOGY)
        .logging_in("GSSAPI", USER)
        .expect_err("not listed");
    assert!(unknown.message.contains("logs in by PLAIN"), "{unknown}");

    let held = kept("pencil");
    let (_, certificate) = tls::fixture::signed("party-x.example");
    held.set("party-x-certificate", SecretKind::Certificate, &certificate);
    let party = held.party(
        "party-x",
        &[(Frame::Certificate, "party-x.example", "party-x-certificate")],
    );
    let alone = Security::plain(TECHNOLOGY)
        .presenting(party)
        .expect_err("a certificate in the clear");
    assert!(
        alone.message.contains("client certificate alone"),
        "{alone}"
    );
    let bearer = held.party("party-y", &[(Frame::Authorization, "party-y", SECRET)]);
    let unheld = Security::plain(TECHNOLOGY)
        .logging_in(SCRAM_512, USER)
        .and_then(|security| security.presenting(bearer))
        .expect_err("none in SASL");
    assert!(
        unheld
            .message
            .contains("holds no identity this build presents in it"),
        "{unheld}"
    );
    let own = Security::plain(TECHNOLOGY)
        .logging_in(SCRAM_512, "")
        .and_then(|security| security.presenting(stand_in::own(&held, SECRET, SCRAM_512)))
        .expect_err("for no user");
    assert!(own.message.contains("\"user\""), "{own}");

    let most = |security: &Security| security.channel().most_iterations();
    assert_eq!(most(&Security::plain(TECHNOLOGY)), 1_000_000);
    let raised = [
        given("topic", "orders"),
        ("scram_iterations".to_string(), Given::Integer(2_000_000)),
    ];
    let read = KafkaTransport::SETTINGS
        .read(Applies::Send, &raised)
        .expect("a ceiling a Location may raise");
    let raised = Security::read(TECHNOLOGY, &read).expect("the security should read");
    assert_eq!(most(&raised), 2_000_000);

    let logging_in = |sasl: &str| [given("topic", "orders"), given("sasl", sasl)];
    for sasl in declaration::SASL_MECHANISMS {
        let opened = KafkaTransport::open("broker:9092", Applies::Send, &logging_in(sasl));
        assert_matches!(opened, Ok(_), "{sasl}");
    }
}

#[test]
fn the_security_settings_are_declared_once_and_the_frames_and_own_form_are_said() {
    KafkaTransport::SETTINGS.assert_sound();
    for security in declaration::SECURITY {
        let declared = KafkaTransport::SETTINGS
            .settings
            .iter()
            .any(|setting| setting.name == security.name);
        assert!(declared, "{}", security.name);
    }
    assert_eq!(KafkaTransport::FRAMES, [Frame::Certificate, Frame::Sasl]);
    let logging = KafkaTransport::new("broker:9092", "orders").secured_by(
        Security::plain(TECHNOLOGY)
            .logging_in(SCRAM_512, USER)
            .expect("asked"),
    );
    assert_eq!(logging.own(), [Form::new(Frame::Sasl, SCRAM_512)]);
    assert_eq!(
        KafkaTransport::new("broker:9092", "orders").own(),
        [] as [Form; 0]
    );
}

#[test]
fn the_event_wire_logs_in_as_its_partys_topic_says() {
    let party = PartyId::new(7);
    let (listener, address) = bound();
    let topic = Topic::new(address, "events").secured_by(logging_in(SCRAM_512, "pencil"));
    let wire = EventWire::new().to(party, topic).timing_out_after(TIMEOUT);
    thread::scope(|scope| {
        let message = Carried {
            body: b"an event".to_vec(),
            ..Carried::default()
        };
        let carrying = scope.spawn(move || wire.carry(party, &message));
        let mut session = admitting(&listener);
        let record = session.next_produce().expect("produced").expect("one");
        assert_eq!(record.bytes, b"an event");
        assert_eq!(session.logged_in(), Some((USER, SCRAM_512)));
        carrying.join().expect("the carrying").expect("carried");
    });
}

// cfg(test) on its own, as clippy reads a test's helpers: all(test, ..) it does not.
#[cfg(test)]
#[cfg(feature = "tls")]
#[path = "security/in_tls.rs"]
mod in_tls;
