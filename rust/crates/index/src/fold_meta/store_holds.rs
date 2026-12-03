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
