//! The connection in Xmip's TLS: the Party's certificate presented, a
//! login by PLAIN inside it, and a broker that answers no TLS told apart in
//! words.

use super::*;

/// The node's guard, presenting the far end's certificate `server` and
/// its secret, and asking a client for one `clients` issued where given.
fn guard(server: &str, secret: &str, clients: Option<&str>) -> transport::Guard {
    let config = match clients {
        Some(anchors) => {
            tls::Identity::from_pem(server.as_bytes(), secret.as_bytes(), anchors.as_bytes())
                .and_then(|identity| identity.server())
        }
        None => tls::server_config(server.as_bytes(), secret.as_bytes()),
    };
    transport::Guard::new(Arc::new(config.expect("a server")))
}

/// A Location in TLS trusting `server` alone, for `localhost`.
fn trusting(server: &str) -> Security {
    let trust = tls::ClientSettings::anchored(server.as_bytes()).expect("anchored");
    Security::plain(TECHNOLOGY).trusting(trust.named("localhost"))
}

#[test]
fn tls_agrees_the_hybrid_key_exchange_and_presents_the_partys_certificate() {
    let (server, secret) = tls::fixture::signed("localhost");
    let (client, certificate) = tls::fixture::signed("party-x.example");
    let held = Arc::new(Kept::default());
    held.set("party-x-certificate", SecretKind::Certificate, &certificate);
    let party = held.party(
        "party-x",
        &[(Frame::Certificate, "party-x.example", "party-x-certificate")],
    );
    let security = trusting(&server).presenting(party).expect("presented");
    assert_eq!(security.protocol(), "SSL");
    let guard = guard(&server, &secret, Some(&client));
    let (listener, address) = bound();
    let near = KafkaTransport::new(address, "orders")
        .timing_out_after(TIMEOUT)
        .secured_by(security);
    thread::scope(|scope| {
        let sender = scope.spawn(|| near.send("orders", b"in tls"));
        let mut session = Session::guarded(&listener, Some(TIMEOUT), &guard).expect("answered");
        assert_eq!(session.key_exchange(), Some("X25519MLKEM768"));
        assert_eq!(
            session.observed().len(),
            4,
            "the Party's certificate, proven"
        );
        let record = session.next_produce().expect("produced").expect("one");
        assert_eq!(record.bytes, b"in tls");
        sender.join().expect("the sender").expect("sent");
    });
}

#[test]
fn plain_logs_in_over_tls_and_a_wrong_password_is_refused() {
    let (server, secret) = tls::fixture::signed("localhost");
    let guard = guard(&server, &secret, None);
    for (password, admitted) in [("pencil", true), ("pen", false)] {
        let security = trusting(&server)
            .logging_in("PLAIN", USER)
            .expect("over TLS")
            .presenting(stand_in::own(&kept(password), SECRET, "PLAIN"))
            .expect("presented");
        assert_eq!(security.protocol(), "SASL_SSL");
        let (listener, address) = bound();
        thread::scope(|scope| {
            let client = scope.spawn(|| produced(&address, security, b"plain"));
            let mut session = Session::guarded(&listener, Some(TIMEOUT), &guard)
                .expect("answered")
                .admitting(Admission::new(gates(declaration::SASL_MECHANISMS)));
            let record = session.next_produce();
            let sent = client.join().expect("the client");
            if admitted {
                assert_eq!(record.expect("produced").expect("one").bytes, b"plain");
                assert_eq!(session.logged_in(), Some((USER, "PLAIN")));
                sent.expect("sent");
            } else {
                let closed = record.expect_err("refused");
                assert!(closed.message.contains("was refused"), "{closed}");
                let refused = sent.expect_err("refused");
                let said = "refused the login by PLAIN: the password is not orders's";
                assert!(refused.message.contains(said), "{refused}");
            }
        });
    }
}

#[test]
fn a_broker_that_answers_no_tls_fails_the_handshake_in_words() {
    let (server, _) = tls::fixture::signed("localhost");
    let (listener, address) = bound();
    thread::scope(|scope| {
        let client = scope.spawn(|| produced(&address, trusting(&server), b"x"));
        let mut session = Session::accept(&listener, Some(TIMEOUT)).expect("accepted");
        session
            .next_produce()
            .expect_err("a handshake is no Kafka request");
        drop(session);
        let refused = client.join().expect("the client").expect_err("no TLS");
        assert!(
            refused
                .message
                .contains("the TLS handshake with the broker"),
            "{refused}"
        );
        assert!(refused.message.contains("tls = true"), "{refused}");
    });
}
