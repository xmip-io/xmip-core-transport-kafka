//! What a member has in one generation of its group: its partitions, where
//! it reads each and where the group stands in it.

use std::collections::BTreeMap;

use transport::Arrived;
use transport::error::Result;

use super::Dialing;
use super::fetching::{Fetching, Leaders};
use crate::client::broker_error;
use crate::reading::Reading;

/// One partition this member has: its cursor, and where the group stands.
#[derive(Debug)]
pub(super) struct Share {
    pub(super) reading: Reading,
    pub(super) committed: i64,
}

/// What a member has in one generation of its group.
#[derive(Debug)]
pub(super) struct Generation {
    pub(super) number: i32,
    pub(super) topic: String,
    /// When the member next says it is there, on the clock's monotonic
    /// reading.
    pub(super) beat_at: i128,
    pub(super) shares: BTreeMap<i32, Share>,
    /// The fetches from its partitions' leaders, until one moves.
    pub(super) fetching: Option<Fetching>,
}

impl Generation {
    /// Each partition acknowledged past where the group stands.
    pub(super) fn moved(&self) -> Vec<(i32, i64)> {
        self.shares
            .iter()
            .map(|(partition, share)| (*partition, share.reading.cursor(), share.committed))
            .filter(|(_, cursor, committed)| cursor != committed)
            .map(|(partition, cursor, _)| (partition, cursor))
            .collect()
    }
}

impl Generation {
    pub(super) fn fetch(&mut self, dialing: &Dialing<'_>, most: usize) -> Result<Vec<Arrived>> {
        let Some(fetching) = &mut self.fetching else {
            return Ok(Vec::new());
        };
        let shares = &self.shares;
        let (asked, parts) =
            fetching.first(|of| shares.get(&of).map_or(0, |share| share.reading.next()))?;
        if let Some(refused) = parts.iter().find(|part| part.refused()) {
            let what = format!("the fetch of partition {}", refused.partition);
            return Err(broker_error(refused.error, &what));
        }
        let mut arrived = Vec::new();
        for part in parts {
            let from = asked.iter().find(|(of, _)| *of == part.partition);
            let share = shares.get(&part.partition);
            let (Some((_, from)), Some(share)) = (from, share) else {
                continue;
            };
            let left = most.saturating_sub(arrived.len());
            // One moved back while the fetch was out is read again from there.
            if left == 0 || share.reading.next() != *from {
                continue;
            }
            let origin = format!(
                "{}://{}/{}/{}",
                dialing.technology, dialing.bootstrap, dialing.topic, part.partition
            );
            let partition = part.partition;
            let handed = part.handed_up((&share.reading, *from), left, &origin)?;
            if !handed.is_empty() {
                fetching.served(partition);
            }
            arrived.extend(handed);
        }
        Ok(arrived)
    }
}

/// Each partition `leaders` lead, read from where `stands` says the group
/// stands, or from the oldest record kept, which its leader is asked for.
pub(super) fn shares_from(
    topic: &str,
    stands: &BTreeMap<i32, i64>,
    leaders: &mut Leaders,
) -> Result<BTreeMap<i32, Share>> {
    let mut shares = BTreeMap::new();
    for (client, partitions) in leaders {
        for partition in partitions {
            let at = match stands.get(partition) {
                Some(at) => *at,
                None => client.earliest(topic, *partition)?,
            };
            let share = Share {
                reading: Reading::new(at),
                committed: at,
            };
            shares.insert(*partition, share);
        }
    }
    Ok(shares)
}
