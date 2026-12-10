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
use rtdb_value::{cell::Cell, error::Result, id::{Place, TableRef}};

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

    /// Whether the handoff moves the row at `cell`: row-scoped state (a row, its deadline slot, its index entries) moves by
    /// the cell it lies at (SHARD-v2 R57 §1).
    pub fn holds_cell(&self, cell: Cell) -> bool { self.ranges.iter().any(|range| range.holds(cell)) }

    /// Whether the handoff moves every cell of `place`: what a place-scoped aggregate (a kept-total carry, an epoch set) moves
    /// by. A handoff that moves part of a place moves no aggregate of it (the giver keeps its partial, SHARD-v2 R57 §3);
    /// [`Self::require_whole_places`] refuses such a handoff before an aggregate is asked.
    pub fn holds_place(&self, place: Place) -> bool {
        match place.cells() {
            None => self.ranges.contains(&PlacedRange::Home),
            Some(window) => PlacedRange::coalesced(&self.ranges).iter().any(|run| run.cells().is_some_and(|run| run.covers(&window))),
        }
    }

    /// Whether the handoff moves the logical place a kept-total carry lies at, named by its place bytes (R28).
    pub fn holds_carry(&self, table: &TableRef, place: &[u8]) -> bool { self.holds_place(self.places.place(table, place)) }

    /// Whether the handoff moves the row `row`: the cell its base row lies at.
    pub fn holds(&self, row: &RowAddress) -> bool { self.holds_cell(self.places.cell(&row.table, &row.row_key)) }

    /// Refuses [`PLACE_SPLIT`](rtdb_fold_persisted::errors::PLACE_SPLIT) a handoff that names a range beginning or ending inside a
    /// place. R57-L3: the carries and the slots of a handoff of part of a place are the split protocol's, not yet written; this
    /// one moves whole places only, and fails closed on the rest.
    pub fn require_whole_places(&self) -> Result<()> {
        if self.ranges.iter().filter_map(PlacedRange::cells).all(|range| range.is_place_aligned()) {
            return Ok(());
        }
        Err(rtdb_value::error::Anomaly::from_code(rtdb_fold_persisted::errors::PLACE_SPLIT,
            "A handoff of part of a place needs the split protocol, which is not yet written"))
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
    fn a_handoff_of_part_of_a_place_moves_its_rows_by_cell_and_no_aggregate_and_is_refused_as_a_whole_place_handoff() {
        let part = PlaceRange::Cells { start: (0x50u64 << 56 | 0x8000_0000).to_be_bytes(), end: Some((0x51u64 << 56).to_be_bytes()) };
        let moved = MovedPlaces::new(&[part], locator(placed_alpha));
        let key = rtdb_value::place::row_key(b"alpha", b"r1");
        let address = RowAddress { table: TableRef::new("app", "placed"), row_key: key.clone() };
        let cell = moved.places.cell(&address.table, &key);
        assert_eq!(cell.place(), ONE, "a row of the place lies in its cells");
        assert_eq!(moved.holds(&address), moved.holds_cell(cell), "a row moves by its own cell");
        assert!(!moved.holds_carry(&TableRef::new("app", "placed"), b"alpha"), "no aggregate of a place moves with a part of it");
        assert_eq!(moved.require_whole_places().unwrap_err().code, rtdb_fold_persisted::errors::PLACE_SPLIT);
        let whole = MovedPlaces::new(&[PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x60, 0, 0, 0]) }], locator(placed_alpha));
        assert!(whole.require_whole_places().is_ok() && whole.holds_place(ONE));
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
