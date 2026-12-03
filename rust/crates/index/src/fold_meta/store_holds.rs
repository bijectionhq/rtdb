//! The Store holds a database has admitted, folded with the history floor each was applied under, so that a root
//! carries them and the compaction horizon is a function of root and tail alone.

use rtdb_format::journal::OrderedStoreHold;
use rtdb_types::Timestamp;
use serde::{Deserialize, Serialize};

use super::FoldMeta;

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

impl FoldMeta {
    pub fn store_holds(&self) -> impl Iterator<Item = &StoreHeld> + '_ { self.store_holds.values() }

    pub fn store_hold(&self, id: &[u8; 16]) -> Option<&StoreHeld> { self.store_holds.get(id) }

    /// The lowest history floor any folded Store hold was applied under: the compaction horizon stays at or below it.
    pub fn oldest_store_hold_floor(&self) -> Option<Timestamp> {
        self.store_holds.values().map(|held| held.floor).min()
    }

    pub(super) fn retain_store_hold(&mut self, held: StoreHeld, lower: i64) {
        self.store_holds.insert(held.hold.id, held);
        self.expire_store_holds(lower);
    }

    pub(super) fn release_store_hold(&mut self, id: &[u8; 16], lower: i64) {
        self.store_holds.remove(id);
        self.expire_store_holds(lower);
    }

    pub(super) fn expire_store_holds(&mut self, lower: i64) {
        let expired: Vec<_> = self.store_holds.iter()
            .filter_map(|(id, held)| (!held.retains(lower)).then_some(*id))
            .collect();
        for id in expired {
            self.store_holds.remove(&id);
        }
    }
}

#[cfg(test)]
mod tests {
    use rtdb_format::journal::{OrderedStoreWatchTurn, StoreWatchReceiver};
    use rtdb_types::rtdb_v1::Basis;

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
        meta.retain_store_hold(StoreHeld { hold: ordinary, floor: Timestamp(1) }, 9);
        meta.retain_store_hold(StoreHeld { hold: watch, floor: Timestamp(2) }, 9);
        assert_eq!(meta.oldest_store_hold_floor(), Some(Timestamp(1)));

        meta.expire_store_holds(10);
        assert_eq!(meta.store_holds().map(|held| held.hold.id).collect::<Vec<_>>(), [watch.id]);
        assert_eq!(meta.oldest_store_hold_floor(), Some(Timestamp(2)));

        meta.release_store_hold(&watch.id, 10);
        assert_eq!(meta.oldest_store_hold_floor(), None);
    }
}
