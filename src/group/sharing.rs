//! How a consumer group's members share its topics' partitions, as every
//! Kafka consumer does it: each says which topics it reads, and the member
//! the coordinator names its leader divides them by the `range` assignor,
//! the one every client offers, so Xmip's nodes share a group with any
//! other consumer. What travels is the `consumer` protocol, version 0: the
//! coordinator hands it on unread.

use std::collections::{BTreeMap, BTreeSet};

use codec::cursor::Cursor;
use codec::writer::ByteWriter;
use transport::error::Result;

use crate::wire::{Kafka, KafkaWrite};

/// The protocol type a consumer joins under.
pub(super) const CONSUMER: &str = "consumer";

/// The assignor offered.
pub(super) const RANGE: &str = "range";

/// Each member's partitions, by topic.
pub(super) type Divided = BTreeMap<String, BTreeMap<String, Vec<i32>>>;

/// A member's subscription to `topic`.
///
/// # Errors
/// A topic longer than its length prefix holds.
pub(super) fn subscription(topic: &str) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    out.i16_be(0) // version
        .count(1)?
        .nullable_string(Some(topic))?
        .nullable_bytes(None)?; // no user data
    Ok(out)
}

/// The topics a member's subscription names: none of one that cannot be
/// read, which costs that member its share and nobody else theirs.
pub(super) fn subscribed(bytes: &[u8]) -> BTreeSet<String> {
    let read = || -> Result<BTreeSet<String>> {
        let mut reader = Cursor::new(bytes);
        reader.i16_be()?; // version
        let mut topics = BTreeSet::new();
        for _ in 0..reader.count()? {
            topics.extend(reader.nullable_string()?.map(str::to_owned));
        }
        Ok(topics)
    };
    read().unwrap_or_default()
}

/// Each topic's partitions, `count` of them, divided among the members
/// subscribed to it: in the order of their names, each the next run of
/// partitions, the first members one more where they do not divide evenly.
pub(super) fn divided(
    members: &BTreeMap<String, BTreeSet<String>>,
    counts: &BTreeMap<String, usize>,
) -> Divided {
    let mut shares: Divided = members
        .keys()
        .map(|member| (member.clone(), BTreeMap::new()))
        .collect();
    for (topic, count) in counts {
        let reading: Vec<&String> = members
            .iter()
            .filter(|(_, topics)| topics.contains(topic))
            .map(|(member, _)| member)
            .collect();
        let (Some(each), Some(more)) = (
            count.checked_div(reading.len()),
            count.checked_rem(reading.len()),
        ) else {
            continue;
        };
        let mut partitions = 0..i32::try_from(*count).unwrap_or(i32::MAX);
        for (place, member) in reading.into_iter().enumerate() {
            let run = each.saturating_add(usize::from(place < more));
            let taken: Vec<i32> = partitions.by_ref().take(run).collect();
            if !taken.is_empty()
                && let Some(share) = shares.get_mut(member)
            {
                share.insert(topic.clone(), taken);
            }
        }
    }
    shares
}

/// One member's share, as the coordinator hands it to that member.
///
/// # Errors
/// More topics or partitions than their counts hold.
pub(super) fn assignment(share: &BTreeMap<String, Vec<i32>>) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    out.i16_be(0).count(share.len())?;
    for (topic, partitions) in share {
        out.nullable_string(Some(topic))?.count(partitions.len())?;
        for partition in partitions {
            out.i32_be(*partition);
        }
    }
    out.nullable_bytes(None)?;
    Ok(out)
}

/// The partitions of `topic` an assignment gives; none where it is empty,
/// as a member left without a share is answered.
///
/// # Errors
/// An assignment that breaks off.
pub(super) fn assigned(bytes: &[u8], topic: &str) -> Result<BTreeSet<i32>> {
    let mut given = BTreeSet::new();
    if bytes.is_empty() {
        return Ok(given);
    }
    let mut reader = Cursor::new(bytes);
    reader.i16_be()?; // version
    for _ in 0..reader.count()? {
        let ours = reader.nullable_string()? == Some(topic);
        for _ in 0..reader.count()? {
            let partition = reader.i32_be()?;
            if ours {
                given.insert(partition);
            }
        }
    }
    Ok(given)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn topics(named: &[&str]) -> BTreeSet<String> {
        named.iter().map(ToString::to_string).collect()
    }

    #[test]
    fn partitions_are_divided_in_runs_among_the_members_that_read_the_topic() {
        let members = BTreeMap::from([
            ("a".to_string(), topics(&["orders"])),
            ("b".to_string(), topics(&["orders", "invoices"])),
            ("c".to_string(), topics(&["orders"])),
            ("d".to_string(), topics(&[])),
        ]);
        let counts = BTreeMap::from([
            ("orders".to_string(), 5),
            ("invoices".to_string(), 1),
            ("unread".to_string(), 9),
        ]);
        let shares = divided(&members, &counts);
        assert_eq!(shares["a"]["orders"], [0, 1]);
        assert_eq!(shares["b"]["orders"], [2, 3]);
        assert_eq!(shares["b"]["invoices"], [0]);
        assert_eq!(shares["c"]["orders"], [4]);
        assert_eq!(shares["d"], BTreeMap::new(), "answered, with none");
    }

    #[test]
    fn a_share_is_read_as_it_was_written_and_one_that_breaks_off_is_refused() {
        let share = BTreeMap::from([
            ("invoices".to_string(), vec![7]),
            ("orders".to_string(), vec![0, 3]),
        ]);
        let written = assignment(&share).expect("written");
        let read = assigned(&written, "orders").expect("read");
        assert_eq!(read, BTreeSet::from([0, 3]));
        assert_eq!(assigned(&[], "orders").expect("none"), BTreeSet::new());
        let cut = assigned(&written[..written.len() - 9], "orders");
        assert!(!cut.expect_err("cut").retryable);
    }

    #[test]
    fn a_subscription_that_cannot_be_read_names_no_topic() {
        let written = subscription("orders").expect("written");
        assert_eq!(subscribed(&written), topics(&["orders"]));
        assert_eq!(subscribed(&written[..7]), topics(&[]));
        assert_eq!(subscribed(&[0, 0, 0x7f, 0xff, 0xff, 0xff]), topics(&[]));
    }
}
