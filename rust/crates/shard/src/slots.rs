//! The row-deadline slots a handoff carries (SHARD-v2 R4, R12, SHARD-v1 V8).
//!
//! A row's deadline slot is part of the state of the place the row lies at, so it moves with the place: a split, a
//! merge and a failover that gives places to another database carry the slots of those places to the receiver's head
//! before the receiver's `Adopted`, and the receiver's state for the moved places then equals the giver's, deadline
//! slots included. A seat transfer moves a writer, not a database: its head, and the slots on it, stay where they are.
//!
//! The giver keeps what it held: it owns no moved place, and nothing reads a slot of a place its database does not own
//! (the owner of a place is resolved at the placement head, never from which database holds a slot).

use std::collections::BTreeMap;

use rtdb_format::log_record::shard::PlaceRange;
use rtdb_fold_persisted::history::PlacedRange;
use rtdb_history::row_deadline::RowAddress;
use rtdb_history::row_deadline::Slots;
use rtdb_tx::typed::placer::Locator;
use rtdb_value::id::{Place, TableRef};

/// The slots of some rows, as a head holds them.
pub type DeadlineSlots = BTreeMap<RowAddress, Slots>;

/// The places one handoff moves, and how a typed row's place name is located at one under its table: which rows' slots the
/// handoff carries.
#[derive(Clone, Debug)]
pub struct MovedPlaces {
    ranges: Vec<PlacedRange>,
    places: Locator,
}

impl MovedPlaces {
    /// The places `ranges` name, with typed row names located by `places`, the placer bound to the head they are carried at.
    pub fn new(ranges: &[PlaceRange], places: Locator) -> Self {
        Self { ranges: ranges.iter().map(PlacedRange::from).collect(), places }
    }

    /// Whether the handoff moves `place`.
    pub fn holds_place(&self, place: Place) -> bool { self.ranges.iter().any(|range| range.holds(place)) }

    /// Whether the handoff moves the logical place a kept-total carry lies at, named by its place bytes (R28).
    pub fn holds_carry(&self, table: &TableRef, place: &[u8]) -> bool { self.holds_place(self.places.place(table, place)) }

    /// Whether the handoff moves the place `row` lies at.
    pub fn holds(&self, row: &RowAddress) -> bool {
        let place = super::writer::row_place_by(&self.places, &row.table, &row.row_key);
        self.ranges.iter().any(|range| range.holds(place))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rtdb_fold_persisted::{catalog::PageCache, head::HeadState, history::DbHead};
    use rtdb_tx::typed::placer::{Locator, TypedPlaces};
    use rtdb_value::{coord::DatabaseId, id::TableRef};

    use super::*;

    const ONE: Place = Place::At([0x50, 0, 0, 0]);

    /// Guessed fixture: only `app.placed` places `alpha` at `ONE`; every other table lies at `Home`.
    fn placed_alpha(_: &HeadState, table: &TableRef, name: &[u8]) -> Place {
        if table.table == "placed" && name == b"alpha" { ONE } else { Place::Home }
    }

    fn locator(places: TypedPlaces) -> Locator {
        let store: Arc<rtdb_unit_store::unit_store::UnitStore> = rtdb_unit_store::memory::writer();
        let head = HeadState::empty(
            DatabaseId([3; 32]), DbHead::genesis([1; 16]), &store, PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)),
            rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys(),
        );
        Locator::new(&head, places)
    }

    #[test]
    fn a_handoff_moves_the_slots_and_carries_of_a_placed_table_and_not_those_of_an_unplaced_one() {
        let moved = MovedPlaces::new(&[PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x60, 0, 0, 0]) }], locator(placed_alpha));
        let address = |table: &str| RowAddress { table: TableRef::new("app", table), row_key: rtdb_value::place::row_key(b"alpha", b"r1") };
        assert!(moved.holds(&address("placed")), "a row of a placed table follows its place into the moved range");
        assert!(!moved.holds(&address("unplaced")), "the same place name of an unplaced table lies at Home, which is not moved");
        assert!(moved.holds_carry(&TableRef::new("app", "placed"), b"alpha"));
        assert!(!moved.holds_carry(&TableRef::new("app", "unplaced"), b"alpha"));
    }
}
