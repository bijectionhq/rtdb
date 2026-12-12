//! R87 T5. Home indexes changed grant bounds by generation. Seated readers use a
//! contiguous snapshot with their own durable evidence, or ask Home for V5′.

use std::{collections::BTreeMap, ops::Bound::{Excluded, Unbounded}};

use rtdb_format::log_record::shard::ShardId;
use rtdb_value::{coord::{Version, WriterEpoch}, timestamp::Timestamp};

use crate::GrantVector;

const CHANGE_HORIZON: u64 = 1024;

/// Upper bounds on versions issued to each owner, including participant copies.
/// A release can make a bound conservative. Home still knows the exact obligations.
#[derive(Default)]
pub(in crate::multi) struct GrantBounds {
    generation: u64,
    owners: BTreeMap<ShardId, (Version, u64)>,
    changed_at: BTreeMap<u64, ShardId>,
}

impl GrantBounds {
    pub(in crate::multi) fn note(&mut self, shard: ShardId, through: Version) {
        if let Some(&(old, stamp)) = self.owners.get(&shard) {
            if old >= through {
                return;
            }
            self.changed_at.remove(&stamp);
        }
        self.generation += 1;
        self.owners.insert(shard, (through, self.generation));
        self.changed_at.insert(self.generation, shard);
    }

    pub(in crate::multi) fn update(
        &self, home_epoch: WriterEpoch, seen: u64, top: Version, time_floor: Option<Timestamp>,
    ) -> GrantVector {
        let to = self.generation;
        let from = if seen <= to && seen >= to.saturating_sub(CHANGE_HORIZON) { seen } else { 0 };
        let changed = self.changed_at.range((Excluded(from), Unbounded))
            .map(|(_, shard)| (*shard, self.owners[shard].0))
            .collect();
        GrantVector { home_epoch, from, to, top, changed, time_floor }
    }
}

#[derive(Default)]
pub(in crate::multi) struct OwnerGrantVector(Option<GrantVector>);

impl OwnerGrantVector {
    pub(in crate::multi) fn seen(&self, epoch: WriterEpoch) -> u64 {
        self.0.as_ref().filter(|held| held.home_epoch == epoch).map_or(0, |held| held.to)
    }

    pub(in crate::multi) fn apply(&mut self, mut update: GrantVector) {
        if update.from != 0 {
            let Some(mut held) = self.0.take() else { return };
            if update.home_epoch != held.home_epoch || update.from != held.to || update.top < held.top {
                return;
            }
            held.changed.append(&mut update.changed);
            update.changed = held.changed;
        }
        self.0 = Some(update);
    }

    pub(in crate::multi) fn proves(&self, shard: ShardId, through: Version, durable: Version) -> bool {
        self.0.as_ref().is_some_and(|held| {
            let last = held.changed.get(&shard).copied().unwrap_or(Version(0));
            through <= held.top && last <= durable
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grant_vector_discards_a_gap_and_recovers_on_a_full_reply() {
        let epoch = WriterEpoch(3);
        let owner = ShardId(1);
        let mut home = GrantBounds::default();
        home.note(owner, Version(5));
        let mut cache = OwnerGrantVector::default();
        cache.apply(home.update(epoch, 0, Version(5), None));
        assert!(cache.proves(owner, Version(5), Version(5)));

        let seen = cache.seen(epoch);
        home.note(owner, Version(8));
        let dropped = home.update(epoch, seen, Version(8), None);
        home.note(owner, Version(10));
        cache.apply(home.update(epoch, dropped.to, Version(10), None));
        assert_eq!(cache.seen(epoch), 0);
        assert!(!cache.proves(owner, Version(5), Version(5)));

        cache.apply(home.update(epoch, cache.seen(epoch), Version(10), None));
        assert!(!cache.proves(owner, Version(8), Version(5)));
        assert!(!cache.proves(owner, Version(11), Version(10)));
        assert!(cache.proves(owner, Version(10), Version(10)));
        assert_eq!(cache.seen(WriterEpoch(4)), 0);
    }

    #[test]
    fn grant_vector_replay_composes_a_fresh_delta_and_an_old_ack_gets_full() {
        let epoch = WriterEpoch(3);
        let owner = ShardId(1);
        let mut home = GrantBounds::default();
        home.note(owner, Version(1));
        let first = home.update(epoch, 0, Version(1), None);
        home.note(ShardId(2), Version(2));
        let replay = home.update(epoch, first.to, Version(2), Some(Timestamp(20)));
        assert_eq!(replay.changed, BTreeMap::from([(ShardId(2), Version(2))]));
        assert_eq!(replay.time_floor, Some(Timestamp(20)));

        for version in 3..=CHANGE_HORIZON + 2 {
            home.note(owner, Version(version));
        }
        let fresh = home.update(epoch, first.to, Version(CHANGE_HORIZON + 2), None);
        assert_eq!(fresh.from, 0);
        assert_eq!(fresh.changed.len(), 2);
    }
}
