//! What a Location does on a cluster of more than one broker: each record
//! goes to and comes from its partition's leader, also once another leads
//! it; a send tried again after a lost answer is appended once; members of
//! one consumer group share its partitions and read on from where it
//! stands; records deleted unread are told of; and a stop ends every wait.

use std::sync::Arc;
use std::thread;
use std::time::Duration;

use transport::{Configured, Outgoing, Transport};
use xcore::Clock;
use xcore::clock::Stepped;
use xcore::settings::{Applies, Given, given};
use xmip_core_transport_kafka::KafkaTransport;

// A test's own, so a helper's expect is read as a test's.
#[cfg(test)]
mod broker;

use broker::{Cluster, TOPIC};

const TIMEOUT: Duration = Duration::from_secs(5);

fn near(cluster: &Cluster) -> KafkaTransport {
    KafkaTransport::new(cluster.bootstrap(), TOPIC).timing_out_after(TIMEOUT)
}

/// What one receive hands up, each record taken.
#[cfg(test)]
fn taken(near: &KafkaTransport) -> Vec<String> {
    let arrived = near.receive().expect("received");
    arrived
        .into_iter()
        .map(|one| String::from_utf8(one.taken().expect("taken").bytes).expect("text"))
        .collect()
}

/// `count` records, over as many receives as they take, in order of value.
fn all(near: &KafkaTransport, count: usize) -> Vec<String> {
    let mut seen = Vec::new();
    while seen.len() < count {
        seen.extend(taken(near));
    }
    seen.sort();
    seen
}

#[test]
fn a_send_goes_to_its_partitions_leader_and_to_the_next_once_another_leads() {
    let cluster = Cluster::of(2, &[0, 1]);
    let near = near(&cluster).on_partition(1);
    near.send(TOPIC, b"one").expect("to the second broker");
    cluster.lead(1, 0);
    let moved = near.send(TOPIC, b"two").expect_err("led by another now");
    assert!(moved.retryable, "{moved}");
    near.send(TOPIC, b"two").expect("to the first broker");
    assert_eq!(cluster.values(1), ["one", "two"]);
    assert_eq!(cluster.values(0), [] as [String; 0]);
}

#[test]
fn a_receive_reads_its_partition_from_its_leader_also_once_another_leads() {
    let cluster = Cluster::of(2, &[0, 1]).holding(1, &["one"]);
    let near = near(&cluster).on_partition(1);
    assert_eq!(taken(&near), ["one"]);
    cluster.lead(1, 0);
    cluster.append(1, "two");
    assert_eq!(taken(&near), ["two"], "the leader asked for again");
}

#[test]
fn a_send_tried_again_after_a_lost_answer_is_appended_once() {
    let cluster = Cluster::of(2, &[1]);
    let near = near(&cluster);
    let send = |key, value: &'static [u8]| near.send_from(TOPIC, Outgoing::held(value).keyed(key));
    send("a", b"first").expect("sent");
    cluster.lose_an_answer();
    let lost = send("b", b"second").expect_err("no answer");
    assert!(lost.retryable, "{lost}");
    send("c", b"third").expect("another record waits for none in doubt");
    send("b", b"second").expect("the broker has it already");
    assert_eq!(cluster.values(0), ["first", "second", "third"]);
    // In doubt no more: the same record sent anew is a new one.
    send("b", b"second").expect("sent");
    assert_eq!(cluster.values(0).len(), 4);
}

#[test]
fn a_send_told_not_to_be_idempotent_is_appended_as_often_as_it_is_tried() {
    let cluster = Cluster::of(1, &[0]);
    let given = [
        given("topic", TOPIC),
        ("idempotent".to_string(), Given::Boolean(false)),
    ];
    let near = KafkaTransport::open(cluster.bootstrap(), Applies::Send, &given).expect("built");
    let send = || near.send_from(TOPIC, Outgoing::held(b"again").keyed("a"));
    cluster.lose_an_answer();
    send().expect_err("no answer");
    send().expect("sent");
    assert_eq!(cluster.values(0), ["again", "again"]);
}

#[test]
fn a_group_reads_every_partition_from_its_beginning_and_goes_on_where_it_stood() {
    let cluster = Cluster::of(3, &[0, 1, 2])
        .holding(0, &["a", "b"])
        .holding(1, &["gone", "c"])
        .holding(2, &["d"]);
    // Retention let the first record go: the partition begins at 1.
    cluster.begin(1, 1);
    let first = near(&cluster).in_group("xmip");
    assert_eq!(first.checkpoint_scope(), None, "the group keeps it");
    assert_eq!(all(&first, 4), ["a", "b", "c", "d"]);
    // A failed record is not where the group stands.
    cluster.append(0, "failed");
    let mut failed = Vec::new();
    while failed.is_empty() {
        failed = first.receive().expect("received");
    }
    for one in failed {
        one.failed().expect("told");
    }
    drop(first);
    assert_eq!(cluster.members(), 0, "it left the group");
    assert_eq!(cluster.stands(), [(0, 2), (1, 2), (2, 1)].into());
    cluster.lead(2, 0);
    cluster.append(2, "e");
    let second = near(&cluster).in_group("xmip");
    assert_eq!(all(&second, 2), ["e", "failed"]);
}

#[test]
fn a_member_that_joins_takes_its_share_and_no_record_arrives_twice() {
    let cluster = Cluster::of(2, &[0, 1])
        .holding(0, &["a"])
        .holding(1, &["b"]);
    let clock = Arc::new(Stepped::default());
    let time: Arc<dyn Clock> = Arc::<Stepped>::clone(&clock);
    let first = near(&cluster).in_group("xmip").timed_by(&time);
    assert_eq!(all(&first, 2), ["a", "b"]);
    thread::scope(|scope| {
        let second = scope.spawn(|| {
            let second = near(&cluster).in_group("xmip");
            all(&second, 1)
        });
        // The first hears of the second at its next heartbeat.
        while cluster.generation() < 2 {
            clock.pass(Duration::from_secs(3));
            assert_eq!(taken(&first), [] as [String; 0]);
        }
        cluster.append(0, "c");
        cluster.append(1, "d");
        assert_eq!(all(&first, 1), ["c"]);
        assert_eq!(second.join().expect("the second"), ["d"]);
    });
}

#[test]
fn a_member_the_group_forgot_joins_again_and_reads_on() {
    let cluster = Cluster::of(1, &[0]).holding(0, &["a"]);
    let near = near(&cluster).in_group("xmip");
    assert_eq!(all(&near, 1), ["a"]);
    cluster.forget_members();
    cluster.append(0, "b");
    // Its commit is refused, so the group never heard of the first.
    assert_eq!(all(&near, 2), ["a", "b"]);
    assert_eq!(cluster.members(), 1);
}

#[test]
fn a_member_with_no_partition_says_so_and_is_asked_again() {
    let cluster = Cluster::of(1, &[]);
    let near = near(&cluster).in_group("xmip");
    let none = near.receive().expect_err("nothing to read");
    assert!(none.retryable, "{none}");
    assert!(none.message.contains("no partition"), "{none}");
}

#[test]
fn a_group_beside_a_partition_or_an_offset_is_refused_as_the_node_starts() {
    for setting in ["partition", "offset"] {
        let given = [
            given("topic", TOPIC),
            given("group", "xmip"),
            (setting.to_string(), Given::Integer(3)),
        ];
        let refused =
            KafkaTransport::open("broker:9092", Applies::Receive, &given).expect_err("refused");
        assert!(refused.message.contains(setting), "{refused}");
        assert!(!refused.retryable);
    }
}

#[test]
fn a_record_says_when_it_was_sent_so_that_retention_keeps_it() {
    let cluster = Cluster::of(1, &[0]);
    let clock: Arc<dyn Clock> = Arc::new(Stepped::at(1_800_000_000_123_999_999));
    let near = near(&cluster).timed_by(&clock);
    near.send(TOPIC, b"now").expect("sent");
    assert_eq!(cluster.created(0), [1_800_000_000_123]);
}

#[test]
fn a_location_starts_at_the_oldest_record_kept_and_says_what_was_deleted_since() {
    let cluster = Cluster::of(1, &[0]).holding(0, &["0", "1", "2", "3", "4", "5"]);
    cluster.begin(0, 2);
    let alone = near(&cluster);
    assert_eq!(
        taken(&alone),
        ["2", "3", "4", "5"],
        "nothing missed: new here"
    );
    let grouped = near(&cluster).in_group("xmip");
    assert_eq!(all(&grouped, 4), ["2", "3", "4", "5"]);
    for value in ["6", "7", "8"] {
        cluster.append(0, value);
    }
    cluster.begin(0, 8);
    let restored = near(&cluster);
    restored.restore_position("6").expect("restored");
    for behind in [alone, grouped, restored] {
        let missed = behind.receive().expect_err("two were deleted unread");
        assert!(missed.retryable, "{missed}");
        assert!(missed.message.contains("offset 6 to 7"), "{missed}");
        assert_eq!(taken(&behind), ["8"], "on from the oldest kept, once told");
        assert_eq!(taken(&behind), [] as [String; 0]);
    }
}

#[test]
fn a_location_past_the_end_of_its_partition_stops_in_words() {
    let cluster = Cluster::of(1, &[0]).holding(0, &["a"]);
    let refused = near(&cluster)
        .reading_from(7)
        .receive()
        .expect_err("no offset 7");
    assert!(!refused.retryable, "{refused}");
    assert!(
        refused.message.contains("ends before offset 7"),
        "{refused}"
    );
}

/// `near` receiving, stopped once `waits` says it does: what it had come to.
/// It waits on its broker for ever, so only the stop ends it.
#[cfg(test)]
fn stopped(near: &KafkaTransport, waits: impl Fn() -> bool) -> usize {
    thread::scope(|scope| {
        let receiving = scope.spawn(|| near.receive());
        while !waits() {
            thread::yield_now();
        }
        near.stop_waiting();
        let ended = receiving.join().expect("the receive");
        ended.expect("a stop is no failure").len()
    })
}

#[test]
fn a_stop_ends_a_join_at_once_and_the_group_goes_on_without_the_member() {
    let cluster = Cluster::of(2, &[0]).holding(0, &["a"]);
    let first = near(&cluster).in_group("xmip");
    assert_eq!(all(&first, 1), ["a"]);
    // The first is busy and joins no more, so the second's join waits.
    let second = KafkaTransport::new(cluster.bootstrap(), TOPIC).in_group("xmip");
    assert_eq!(stopped(&second, || cluster.joining() == 1), 0);
    assert_eq!(cluster.members(), 1, "it left");
    let after = second.receive().expect("a stopped one asks nothing");
    assert_eq!(after.len(), 0);
    assert_eq!(cluster.members(), 1);
}

#[test]
fn a_stop_ends_a_fetch_a_silent_broker_leaves_unanswered() {
    let cluster = Cluster::of(1, &[0]);
    cluster.fall_silent();
    let near = || KafkaTransport::new(cluster.bootstrap(), TOPIC);
    assert_eq!(stopped(&near(), || cluster.unanswered() == 1), 0);
    let member = near().in_group("xmip");
    assert_eq!(stopped(&member, || cluster.unanswered() == 2), 0);
    drop(member);
    assert_eq!(cluster.members(), 0, "it left as it ended");
}
