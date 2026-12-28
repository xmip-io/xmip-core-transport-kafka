//! The transport against real brokers, Apache Kafka or one that speaks as
//! it does: left out of every run that names none.
//!
//! `XMIP_KAFKA=host:port` names the bootstrap broker, one that creates a
//! topic on first use with three partitions (`num.partitions=3`). Each test
//! has topics and groups of its own, named anew each run.
//!
//! `XMIP_KAFKA_COMPRESSED=topic,topic` names topics holding the lines 1 to
//! 1000 in one partition each, produced by another client, compressed:
//! `seq 1000 | kafka-console-producer.sh --compression-codec zstd --topic …`.
//!
//! `XMIP_KAFKA_TLS=host:port` names a listener in TLS, and `XMIP_KAFKA_CA`
//! the file of the certificate to trust.
//!
//! `cargo test -p xmip-core-transport-kafka --all-features --test brokers -- --ignored`

use std::collections::BTreeSet;
use std::thread;
use std::time::Duration;

use transport::{Configured, Outgoing, Transport};
use xcore::{Clock, SystemClock};
use xmip_core_transport_kafka::records::{Entry, Stamp, encode_batch, put_batch};
use xmip_core_transport_kafka::{Client, KafkaTransport};

// A test's own, so a helper's expect is read as a test's.
#[cfg(test)]
mod raw;

use raw::Raw;

const TIMEOUT: Duration = Duration::from_secs(30);

/// Now, as a batch says when it was created.
#[cfg(test)]
fn now() -> i64 {
    let since = SystemClock.unix_timestamp_nanos() / 1_000_000;
    i64::try_from(since).expect("this age")
}

#[cfg(test)]
fn bootstrap() -> String {
    std::env::var("XMIP_KAFKA").expect("XMIP_KAFKA=host:port")
}

/// `what`, told from every other run's.
fn own(what: &str) -> String {
    format!("xmip-{what}-{}", SystemClock.unix_timestamp_nanos())
}

fn near(topic: &str) -> KafkaTransport {
    KafkaTransport::new(bootstrap(), topic).timing_out_after(TIMEOUT)
}

/// `topic`, there with a leader for each of its partitions, how many.
#[cfg(test)]
fn created(topic: &str) -> i32 {
    loop {
        let mut client = Client::connect(&bootstrap(), "xmip", Some(TIMEOUT)).expect("connected");
        match client.metadata(topic) {
            Ok(known) if known.leaders.values().all(Option::is_some) => {
                return i32::try_from(known.leaders.len()).expect("few");
            }
            Ok(_) => {}
            Err(failed) => assert!(failed.retryable, "{failed}"),
        }
        thread::sleep(Duration::from_millis(200));
    }
}

/// What one receive hands up, each record taken: nothing yet where a broker
/// still finds a new group's coordinator.
#[cfg(test)]
fn taken(near: &KafkaTransport) -> Vec<String> {
    let arrived = match near.receive() {
        Ok(arrived) => arrived,
        Err(failed) if failed.retryable && failed.message.contains("the group") => {
            thread::sleep(Duration::from_millis(200));
            return Vec::new();
        }
        Err(failed) => panic!("received: {failed}"),
    };
    arrived
        .into_iter()
        .map(|one| String::from_utf8(one.taken().expect("taken").bytes).expect("text"))
        .collect()
}

/// `value` sent on `near`: again where a broker that has just started has no
/// producer id to give yet, as the runtime sends it again.
#[cfg(test)]
fn send(near: &KafkaTransport, topic: &str, value: &str) {
    let keyed = || Outgoing::held(value.as_bytes()).keyed("k");
    while let Err(failed) = near.send_from(topic, keyed()) {
        assert!(failed.message.contains("the producer id"), "{failed}");
        thread::sleep(Duration::from_millis(200));
    }
}

/// `count` records, over as many receives as they take.
fn all(near: &KafkaTransport, count: usize) -> Vec<String> {
    let mut seen = Vec::new();
    while seen.len() < count {
        seen.extend(taken(near));
    }
    seen
}

fn numbered(numbers: std::ops::RangeInclusive<i32>) -> Vec<String> {
    numbers.map(|n| n.to_string()).collect()
}

#[test]
#[ignore = "needs a real broker: XMIP_KAFKA=host:port"]
fn a_record_goes_to_each_partitions_leader_and_comes_back_whole() {
    let topic = own("whole");
    let partitions = created(&topic);
    let big = "x".repeat(900_000);
    for partition in 0..partitions {
        let near = near(&topic).on_partition(partition);
        for value in ["one", "", "é€😀", &big] {
            send(&near, &topic, value);
        }
        assert!(all(&near, 4) == ["one", "", "é€😀", &big], "{partition}");
        assert_eq!(taken(&near), [] as [String; 0]);
        assert_eq!(near.cursor(), 4);
    }
}

#[test]
#[ignore = "needs a real broker: XMIP_KAFKA=host:port"]
fn a_record_produced_again_under_its_stamp_is_kept_once() {
    let topic = own("idempotent");
    created(&topic);
    let near = near(&topic);
    // Unkeyed and keyed sends share a connection's numbers.
    for n in numbered(1..=300) {
        send(&near, &topic, &n);
    }
    let mut raw = Raw::leading(&topic, 0);
    let stamp = raw.producer(None);
    for (sequence, value) in [(0, "a"), (0, "a"), (1, "b"), (0, "a")] {
        let stamp = Stamp { sequence, ..stamp };
        let mut batch = Vec::new();
        let entry = [Entry::new(None, Some(value.as_bytes()))];
        put_batch(&mut batch, 0, &entry, stamp, now()).expect("written");
        assert_eq!(raw.produce(None, &topic, 0, &batch), 0, "{sequence}");
    }
    let mut expected = numbered(1..=300);
    expected.extend(["a".to_string(), "b".to_string()]);
    assert_eq!(all(&near, 302), expected);
    assert_eq!(taken(&near), [] as [String; 0]);
}

#[test]
#[ignore = "needs a real broker: XMIP_KAFKA=host:port"]
fn a_record_is_kept_for_as_long_as_its_topic_keeps_one() {
    let topic = own("kept");
    created(&topic);
    let near = near(&topic);
    send(&near, &topic, "kept");
    // The broker looks every two seconds (log.retention.check.interval.ms).
    thread::sleep(Duration::from_secs(10));
    assert_eq!(taken(&near), ["kept"], "its time is now, not 1970");
}

#[test]
#[ignore = "needs a real broker: XMIP_KAFKA=host:port"]
fn members_share_a_group_and_one_that_leaves_hands_its_partitions_on() {
    let (topic, group) = (own("shared"), own("group"));
    let partitions = created(&topic);
    let send_each = |of: &str| {
        for partition in 0..partitions {
            let near = near(&topic).on_partition(partition);
            send(&near, &topic, &format!("{of}{partition}"));
        }
    };
    let expected =
        |of: &str| -> BTreeSet<String> { (0..partitions).map(|n| format!("{of}{n}")).collect() };
    send_each("a");
    let count = expected("a").len();
    let first = near(&topic).in_group(&group);
    let seen: BTreeSet<String> = all(&first, count).into_iter().collect();
    assert_eq!(seen, expected("a"));
    let (told, joined) = std::sync::mpsc::channel();
    thread::scope(|scope| {
        let second = scope.spawn(|| {
            let second = near(&topic).in_group(&group);
            // Its first receive answers once it has joined.
            let mut seen = taken(&second);
            told.send(()).expect("told");
            while seen.is_empty() {
                seen = taken(&second);
            }
            seen
        });
        // The first joins again as it hears of the second.
        while joined.try_recv().is_err() {
            assert_eq!(taken(&first), [] as [String; 0]);
        }
        send_each("b");
        let mut seen: BTreeSet<String> = second.join().expect("the second").into_iter().collect();
        assert_ne!(seen.len(), 0, "the second had a share");
        // It has left: what it did not read is the first's.
        while seen.len() < count {
            for one in taken(&first) {
                assert!(seen.insert(one.clone()), "{one} twice");
            }
        }
        assert_eq!(seen, expected("b"));
    });
    drop(first);
    send_each("c");
    let third = near(&topic).in_group(&group);
    let seen: BTreeSet<String> = all(&third, count).into_iter().collect();
    assert_eq!(seen, expected("c"), "on from where the group stood");
}

#[test]
#[ignore = "needs a real broker: XMIP_KAFKA=host:port"]
fn a_stop_ends_a_join_the_other_members_hold_up() {
    let (topic, group) = (own("stopped"), own("group"));
    created(&topic);
    let first = near(&topic).in_group(&group);
    send(&near(&topic), &topic, "first");
    assert_eq!(all(&first, 1), ["first"]);
    // The first receives no more, so the second's join waits for it.
    let second = near(&topic).in_group(&group);
    thread::scope(|scope| {
        let joining = scope.spawn(|| second.receive().map(|arrived| arrived.len()));
        thread::sleep(Duration::from_secs(2));
        assert!(!joining.is_finished(), "it waits for the first");
        let stopped = std::time::Instant::now();
        second.stop_waiting();
        assert_eq!(joining.join().expect("the second").expect("a stop"), 0);
        assert!(stopped.elapsed() < Duration::from_secs(1));
    });
    drop(second);
    // The second left as it stopped: the first is alone and gets them all.
    send(&near(&topic), &topic, "on");
    assert_eq!(all(&first, 1), ["on"]);
}

#[test]
#[ignore = "needs a real broker: XMIP_KAFKA=host:port"]
fn a_location_starts_at_the_oldest_record_kept_and_says_what_it_missed() {
    let (topic, group) = (own("retained"), own("group"));
    created(&topic);
    let near = || near(&topic);
    for n in numbered(0..=9) {
        send(&near(), &topic, &n);
    }
    let (grouped, alone) = (near().in_group(&group), near());
    assert_eq!(all(&grouped, 10), numbered(0..=9));
    // It commits the first ten as it goes.
    drop(grouped);
    assert_eq!(all(&alone, 10), numbered(0..=9));
    for n in numbered(10..=19) {
        send(&near(), &topic, &n);
    }
    Raw::leading(&topic, 0).delete_before(&topic, 0, 15);
    assert_eq!(all(&near(), 5), numbered(15..=19), "nothing said: new here");
    let restored = near();
    restored.restore_position("10").expect("restored");
    for behind in [near().in_group(&group), alone, restored] {
        let missed = loop {
            match behind.receive() {
                Ok(none) => assert_eq!(none.len(), 0, "before it said what it missed"),
                Err(missed) => break missed,
            }
        };
        assert!(missed.retryable, "{missed}");
        assert!(missed.message.contains("offset 10 to 14"), "{missed}");
        assert_eq!(all(&behind, 5), numbered(15..=19));
    }
    let ahead = near().reading_from(400);
    let refused = ahead.receive().expect_err("past the end");
    assert!(!refused.retryable, "{refused}");
}

#[test]
#[ignore = "needs a real broker: XMIP_KAFKA=host:port"]
fn an_aborted_transactions_records_are_left_out() {
    let topic = own("transactions");
    created(&topic);
    let near = near(&topic);
    let id = own("transaction");
    let mut raw = Raw::leading(&topic, 0);
    let mut stamp = raw.producer(Some(&id));
    let batch = |stamp: Stamp, value: &str| raw::transactional(stamp, value.as_bytes());
    for (values, commits) in [(["a", "b"], true), (["c", "d"], false), (["e", "f"], true)] {
        raw.begin(&id, stamp, &topic, 0);
        for value in values {
            assert_eq!(raw.produce(Some(&id), &topic, 0, &batch(stamp, value)), 0);
            stamp = stamp.next();
            // Another producer's, between a transaction's.
            let apart = encode_batch(0, &[Entry::new(None, Some(b"-"))]).expect("written");
            assert_eq!(raw.produce(None, &topic, 0, &apart), 0);
        }
        raw.end(&id, stamp, commits);
    }
    let expected = ["a", "-", "b", "-", "-", "-", "e", "-", "f", "-"];
    assert_eq!(all(&near, 10), expected);
    // Ten records, two left out and three markers; Redpanda marks a beginning too.
    assert!(near.cursor() >= 15, "past the last marker");
    // An open transaction's are handed up once it is committed.
    raw.begin(&id, stamp, &topic, 0);
    assert_eq!(raw.produce(Some(&id), &topic, 0, &batch(stamp, "g")), 0);
    assert_eq!(taken(&near), [] as [String; 0]);
    raw.end(&id, stamp, true);
    assert_eq!(all(&near, 1), ["g"]);
}

#[test]
#[ignore = "needs a real broker: XMIP_KAFKA=host:port, XMIP_KAFKA_COMPRESSED=topic,topic"]
fn what_another_client_compressed_is_read() {
    let topics = std::env::var("XMIP_KAFKA_COMPRESSED").expect("XMIP_KAFKA_COMPRESSED=topic");
    for topic in topics.split(',') {
        assert_eq!(all(&near(topic), 1000), numbered(1..=1000), "{topic}");
    }
}

#[cfg(feature = "tls")]
#[test]
#[ignore = "needs a real broker in TLS: XMIP_KAFKA_TLS=host:port, XMIP_KAFKA_CA=file"]
fn a_record_goes_and_comes_in_tls() {
    let broker = std::env::var("XMIP_KAFKA_TLS").expect("XMIP_KAFKA_TLS=host:port");
    let trusted = std::env::var("XMIP_KAFKA_CA").expect("XMIP_KAFKA_CA=file");
    let trusted = std::fs::read(trusted).expect("the certificate");
    let trust = tls::ClientSettings::anchored(&trusted).expect("anchored");
    let security = xmip_core_transport_kafka::Security::plain("test").trusting(trust);
    let topic = own("tls");
    let near = KafkaTransport::new(broker, &topic)
        .secured_by(security)
        .timing_out_after(TIMEOUT);
    while let Err(failed) = near.send(&topic, b"secured") {
        assert!(failed.retryable, "{failed}");
        thread::sleep(Duration::from_millis(200));
    }
    assert_eq!(all(&near, 1), ["secured"]);
}
