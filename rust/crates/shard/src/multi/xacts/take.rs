//! Version layout of a single placed Xact take (R87 §2.4-X X1-S).

use std::{collections::{BTreeMap, BTreeSet}, ops::Range};

use rtdb_format::log_record::shard::ShardId;
use rtdb_value::{coord::Version, error::{Anomaly, Result}};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct HolderSlots {
    pub(crate) held_at: Version,
    pub(crate) terminal_at: Version,
}

/// The ordered version positions of a take. The join range ends at the transaction's version.
#[derive(Debug)]
pub(crate) struct XactTake {
    pub(crate) joined: Range<Version>,
    pub(crate) decision_at: Version,
    pub(crate) holders: BTreeMap<ShardId, HolderSlots>,
}

impl XactTake {
    /// Partition the versions starting at `first` into Held slots, joined frames, the Xact pair
    /// and terminal slots. Only holders take slots, in shard order on both sides of the pair.
    pub(crate) fn at(first: Version, coordinator: ShardId, joined: u64, holders: &BTreeSet<ShardId>) -> Result<Self> {
        if holders.contains(&coordinator) {
            return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "The coordinator cannot hold its own Xact"));
        }

        let advance = |at: Version, count: u64| at.0.checked_add(count).map(Version).ok_or_else(|| {
            Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "The Xact take exhausts the version line")
        });
        let holder_count = holders.len() as u64;
        let joined_start = advance(first, holder_count)?;
        let v = advance(joined_start, joined)?;
        let decision_at = advance(v, 1)?;
        advance(decision_at, holder_count)?;

        let holders = holders.iter().copied().enumerate().map(|(index, shard)| {
            let index = index as u64;
            (shard, HolderSlots {
                held_at: Version(first.0 + index),
                terminal_at: Version(decision_at.0 + 1 + index),
            })
        }).collect();
        Ok(Self { joined: joined_start..v, decision_at, holders })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn xact_take_places_holds_and_terminals_around_one_contiguous_join_and_decision() {
        let holders = BTreeSet::from([ShardId(7), ShardId::HOME]);
        let take = XactTake::at(Version(10), ShardId(4), 2, &holders).unwrap();
        assert_eq!(take.joined, Version(12)..Version(14));
        assert_eq!(take.decision_at, Version(15));
        assert_eq!(take.holders, BTreeMap::from([
            (ShardId::HOME, HolderSlots { held_at: Version(10), terminal_at: Version(16) }),
            (ShardId(7), HolderSlots { held_at: Version(11), terminal_at: Version(17) }),
        ]));
    }

    #[test]
    fn xact_take_without_holders_starts_with_the_xact_when_nothing_joins() {
        let take = XactTake::at(Version(u64::MAX - 1), ShardId::HOME, 0, &BTreeSet::new()).unwrap();
        assert_eq!(take.joined, Version(u64::MAX - 1)..Version(u64::MAX - 1));
        assert_eq!(take.decision_at, Version(u64::MAX));
        assert!(take.holders.is_empty());
    }

    #[test]
    fn xact_take_refuses_a_coordinator_slot_or_version_overflow() {
        let holders = BTreeSet::from([ShardId(1)]);
        let bad_coordinator = XactTake::at(Version(10), ShardId(1), 0, &holders).unwrap_err();
        assert_eq!(bad_coordinator.code, crate::errors::TOPOLOGY_INVALID);
        let overflowing_terminal = XactTake::at(Version(u64::MAX - 2), ShardId::HOME, 0, &holders).unwrap_err();
        assert_eq!(overflowing_terminal.code, rtdb_fold_persisted::errors::TRANSACTION_ORDER);
    }
}
