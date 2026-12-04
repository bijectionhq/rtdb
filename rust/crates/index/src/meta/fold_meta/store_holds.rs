//! The Store holds a database has admitted, folded with the history floor each was applied under, so that a root
//! carries them and the compaction horizon is a function of root and tail alone.

use rtdb_format::db_log::OrderedStoreHold;
use rtdb_types::Timestamp;
use serde::{Deserialize, Serialize};

use super::StoreFence;

/// An admitted Store hold, with the history floor where it was applied.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreHeld {
    pub hold: OrderedStoreHold,
    pub floor: Timestamp,
}

impl StoreHeld {
    /// Whether the hold still retains history once the writer's lower clock bound is `lower`: an ordered watch turn
    /// retains until it drains, any other hold until its deadline.
    pub fn retains(&self, lower: i64) -> bool {
        self.hold.watch_turn.is_some() || lower < self.hold.expires_at_micros
    }
}

impl StoreFence {
    pub fn holds(&self) -> impl Iterator<Item = &StoreHeld> + '_ { self.holds.values() }

    pub fn hold(&self, id: &[u8; 16]) -> Option<&StoreHeld> { self.holds.get(id) }

    /// The lowest history floor any folded Store hold was applied under: the compaction horizon stays at or below it.
    pub fn oldest_hold_floor(&self) -> Option<Timestamp> {
        self.holds.values().map(|held| held.floor).min()
    }

    /// The lowest history floor of the folded Store holds that still retain once keeper-witnessed time is past
    /// `witnessed`: what a collector keeps root objects for, so an expired hold the fold has not dropped yet keeps none.
    /// With no witness every folded hold counts, which retires late, never early.
    pub fn live_hold_floor(&self, witnessed: Option<Timestamp>) -> Option<Timestamp> {
        self.holds.values().filter(|held| witnessed.is_none_or(|lower| held.retains(lower.0))).map(|held| held.floor).min()
    }

    pub(super) fn retain_hold(&mut self, held: StoreHeld, lower: i64) {
        self.holds.insert(held.hold.id, held);
        self.expire_holds(lower);
    }

    pub(super) fn release_hold(&mut self, id: &[u8; 16], lower: i64) {
        self.holds.remove(id);
        self.expire_holds(lower);
    }

    pub(super) fn expire_holds(&mut self, lower: i64) {
        let expired: Vec<_> = self.holds.iter()
            .filter_map(|(id, held)| (!held.retains(lower)).then_some(*id))
            .collect();
        for id in expired {
            self.holds.remove(&id);
        }
    }
}

#[cfg(test)]
mod tests {
    use rtdb_format::db_log::{OrderedStoreWatchTurn, StoreWatchReceiver};
    use rtdb_types::rtdb_v1::Basis;

    use crate::meta::fold_meta::FoldMeta;

    use super::*;

    #[test]
    fn store_hold_expiry_preserves_an_undrained_watch() {
        let mut meta = FoldMeta::new([1; 16]);
        let ordinary = OrderedStoreHold {
            basis: Basis::new([1; 16], 4), id: [2; 16], reader: [3; 32],
            expires_at_micros: 10, change_history: false, watch_turn: None,
        };
        let watch = OrderedStoreHold {
            id: [4; 16], change_history: true,
            watch_turn: Some(OrderedStoreWatchTurn {
                receipt: [5; 16], receiver: StoreWatchReceiver { session: [6; 16], drain_key: [7; 32] },
            }),
            ..ordinary
        };
        meta.store.retain_hold(StoreHeld { hold: ordinary, floor: Timestamp(1) }, 9);
        meta.store.retain_hold(StoreHeld { hold: watch, floor: Timestamp(2) }, 9);
        assert_eq!(meta.store().oldest_hold_floor(), Some(Timestamp(1)));
        assert_eq!(meta.store().live_hold_floor(Some(Timestamp(9))), Some(Timestamp(1)));
        assert_eq!(meta.store().live_hold_floor(Some(Timestamp(10))), Some(Timestamp(2)), "an expired hold the fold still holds keeps nothing");
        assert_eq!(meta.store().live_hold_floor(None), Some(Timestamp(1)), "unwitnessed, every folded hold counts");

        meta.store.expire_holds(10);
        assert_eq!(meta.store().holds().map(|held| held.hold.id).collect::<Vec<_>>(), [watch.id]);
        assert_eq!(meta.store().oldest_hold_floor(), Some(Timestamp(2)));

        meta.store.release_hold(&watch.id, 10);
        assert_eq!(meta.store().oldest_hold_floor(), None);
    }
}
