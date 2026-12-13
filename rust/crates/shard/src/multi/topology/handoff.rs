//! The row-deadline slots a handoff carries (SHARD-v2 R4, R12, SHARD-v1 V8).
//!
//! A row's deadline slot is part of the state of the place the row lies at, so it moves with the place: a split, a
//! merge and a failover that gives places to another database carry the slots of those places to the receiver's head
//! before the receiver's `Adopted`, and the receiver's state for the moved places then equals the giver's, deadline
//! slots included. A seat transfer moves a writer, not a database: its head, and the slots on it, stay where they are.
//!
//! The giver keeps what it held: it owns no moved place, and nothing reads a slot of a place its database does not own
//! (the owner of a place is resolved at the placement head, never from which database holds a slot).
//!
//! A row's automatic expiries travel the same way, by the cell its base row lies at (SHARD-v2 R69, R57 §1), with one
//! difference: an owner's sweep reads its own index by time, so the giver releases what it handed over once the receiver
//! holds it, and the receiver's adoption only adds, so a handoff repeated after the release keeps what the first adopted.

use crate::write::placement::PlacementFold;
use std::collections::BTreeMap;

use rtdb_format::log_record::shard::PlaceRange;
use rtdb_fold_persisted::history::{PlacedRange, ShardPlacement};
use rtdb_format::log_record::shard::ShardId;
use rtdb_history::row_deadline::RowAddress;
use rtdb_history::row_deadline::Slots;
use rtdb_tx::typed::placer::Locator;
use rtdb_typed::submit::reaction::ReactionAddress;
use rtdb_value::{cell::{Cell, CellMask, CellRange}, coord::Version, error::{Anomaly, Result}, id::{Place, TableRef}};

/// The slots of some rows, as a head holds them.
pub type DeadlineSlots = BTreeMap<RowAddress, Slots>;

/// The automatic expiries of some rows, as an owner's index holds them (SHARD-v2 R69): what a handoff carries beside their slots.
pub type HandedExpiries = std::collections::BTreeSet<rtdb_fold_persisted::row_deadlines::ExpiryDeadline>;

/// The places one handoff moves, and how a typed row's place name is located at one under its table: which rows' slots the
/// handoff carries.
#[derive(Clone, Debug)]
pub struct MovedPlaces {
    ranges: Vec<PlacedRange>,
    places: Locator,
    /// The placement map and the version of the `Place` this handoff runs under, which decide whether it hands over a
    /// reaction custody slot (SHARD-v2 R73): `None` where the handoff carries no reaction custody.
    custody: Option<(ShardPlacement, Version)>,
    slots: HandoffSlots,
    lane_checkpoint: Option<Version>,
}

#[derive(Clone, Debug)]
enum HandoffSlots { All, Reactions }

impl MovedPlaces {
    /// The places `ranges` name, with typed row names located by `places`, the placer bound to the head they are carried at.
    pub fn new(ranges: &[PlaceRange], places: Locator) -> Self {
        Self { ranges: ranges.iter().map(PlacedRange::from).collect(), places, custody: None, slots: HandoffSlots::All, lane_checkpoint: None }
    }

    /// The places `ranges` name as a `Place` folded them ([`rtdb_fold_persisted::history::PlacementChange::places`]), with typed row
    /// names located by `places`: a handoff read back from the placement trail, as a restore that rebuilds its custody replays it.
    pub fn of_placed(ranges: Vec<PlacedRange>, places: Locator) -> Self { Self { ranges, places, custody: None, slots: HandoffSlots::All, lane_checkpoint: None } }

    /// This handoff, run under the `Place` at `place` of `placement`, which decides the reaction custody it hands over.
    pub fn with_custody(self, placement: &ShardPlacement, place: Version) -> Self {
        Self { custody: Some((placement.clone(), place)), lane_checkpoint: Some(place), ..self }
    }

    /// Replays the reaction part of a handoff after a restore reconciled each owner's ordinary slots.
    pub(crate) fn reactions_only(self, marker: Version) -> Self {
        Self { slots: HandoffSlots::Reactions, lane_checkpoint: Some(marker), ..self }
    }

    pub(crate) fn lane_checkpoint(&self) -> Option<Version> { self.lane_checkpoint }

    pub(crate) fn touches_reaction(&self, address: &ReactionAddress) -> bool {
        ReactionAddress::parts(&address.row().row_key)
            .is_some_and(|(member, _)| self.touches_place(&address.row().table, member))
    }

    /// Whether the handoff hands over the giver's reaction custody slot of the logical cursor at `row` (SHARD-v2 R73, R57
    /// §3.1). Custody is cell-scoped: each owner holds its own slot of a cursor for the cells of the member place it owns,
    /// so a handoff of part of the place leaves the giver's slot with the giver, and the receiver observes the cells it
    /// takes in a slot of its own. The slot moves only with the giver's last cell of the place, the giver then owning none,
    /// and the receiver reconciles it with any slot of its own ([`rtdb_history::row_deadline::Slots::reconcile_reaction`]).
    /// A handoff with no custody decision hands over the slot of a place it moves whole.
    pub fn holds_reaction(&self, row: &RowAddress) -> bool {
        let Some((name, _)) = ReactionAddress::parts(&row.row_key) else { return false };
        let place = self.place_of(&row.table, name);
        match &self.custody {
            Some((placement, at)) => match self.giver(placement, *at) {
                Ok(Some(giver)) => self.gives_partial(placement, giver, place, *at).unwrap_or(false),
                _ => false,
            },
            None => self.holds_place(place),
        }
    }

    /// Whether the handoff moves the row at `cell`: row-scoped state (a row, its deadline slot, its index entries) moves by
    /// the cell it lies at (SHARD-v2 R57 §1).
    pub fn holds_cell(&self, cell: Cell) -> bool { self.ranges.iter().any(|range| range.holds(cell)) }

    /// Whether the handoff moves every cell of `place`: what a place-scoped aggregate (a kept-total carry, an epoch set) moves
    /// by. A handoff that moves part of a place moves no aggregate of it (the giver keeps its partial, SHARD-v2 R57 §3);
    /// a handoff of part of a place carries its rows, slots and index entries by cell, and its aggregates by partial (R57 §3).
    pub fn holds_place(&self, place: Place) -> bool {
        match place.cells() {
            None => self.ranges.contains(&PlacedRange::Home),
            Some(window) => PlacedRange::coalesced(&self.ranges).iter().any(|run| run.cells().is_some_and(|run| run.covers(&window))),
        }
    }

    /// The place the logical place `name` of `table` lies at, by the placer this handoff was opened with.
    pub fn place_of(&self, table: &TableRef, name: &[u8]) -> Place { self.places.place(table, name) }

    /// Whether the handoff moves the anchor cell of the logical place `name` of `table` (`Place::anchor_cell`): what a shared
    /// place's published text history moves with (SHARD-v2 R57 §3.1).
    pub fn holds_anchor(&self, table: &TableRef, name: &[u8]) -> bool { self.holds_cell(self.place_of(table, name).anchor_cell()) }

    /// Whether the handoff moves the logical place a kept-total carry lies at, named by its place bytes (R28).
    pub fn holds_carry(&self, table: &TableRef, place: &[u8]) -> bool { self.holds_place(self.places.place(table, place)) }

    /// Whether the handoff moves the row `row`: the cell its base row lies at. A reaction custody address names no row: it
    /// moves by [`Self::holds_reaction`], never by the cell an ordinary row of its key would lie at.
    pub fn holds(&self, row: &RowAddress) -> bool {
        if ReactionAddress::parts(&row.row_key).is_some() { return self.holds_reaction(row); }
        matches!(self.slots, HandoffSlots::All) && self.holds_cell(self.places.cell(&row.table, &row.row_key))
    }

    pub fn holds_expiry(&self, expiry: &rtdb_fold_persisted::row_deadlines::ExpiryDeadline) -> bool {
        match &expiry.escrow {
            Some(escrow) => matches!(self.slots, HandoffSlots::All) && self.holds_cell(escrow.cell),
            None => self.holds(&expiry.row),
        }
    }

    /// Whether the handoff moves some cell of `place`, whole or in part.
    pub fn touches_place(&self, table: &TableRef, name: &[u8]) -> bool {
        match self.places.place(table, name).cells() {
            None => self.ranges.contains(&PlacedRange::Home),
            Some(window) => self.ranges.iter().filter_map(PlacedRange::cells).any(|range| range.overlaps(&window)),
        }
    }

    /// The predecessor owner of a single-giver handoff, including all its cell runs.
    pub fn giver(&self, placement: &ShardPlacement, place: Version) -> Result<Option<ShardId>> {
        let selected = CellMask::of(self.ranges.iter().filter_map(PlacedRange::cells));
        let mut givers = if selected.is_empty() {
            std::collections::BTreeSet::new()
        } else {
            placement.partition_cells_at(&selected, place.0.saturating_sub(1))?.into_keys().collect()
        };
        if self.ranges.contains(&PlacedRange::Home) {
            givers.insert(ShardId::HOME);
        }
        if givers.len() > 1 {
            return Err(super::invalid("A single-giver handoff cannot carry cells from multiple predecessor owners"));
        }
        Ok(givers.pop_first())
    }

    /// Whether `shard` owned any cell of `place` just below the `Place` at `at`: the receiver that did holds a partial of the
    /// place already and absorbs the giver's beside it; one that did not holds none, and takes the giver's as its own.
    pub fn owned_before(&self, placement: &ShardPlacement, shard: ShardId, place: Place, at: Version) -> Result<bool> {
        let Some(window) = place.cells() else { return Ok(false) };
        Ok(placement.cells_of_at(shard, at.0.saturating_sub(1))?.iter().any(|held| held.overlaps(&window)))
    }

    /// Whether this handoff moves the giver's partial of `place` (SHARD-v2 R57 §3.1): only when the giver hands over the last
    /// cell it held of the place, every cell it owned of the place just below the `Place` at `at` lying in the moved ranges.
    /// A giver that keeps a cell of the place keeps its partial too, and its partial is summed at the cut as it stands.
    pub fn gives_partial(&self, placement: &ShardPlacement, giver: ShardId, place: Place, at: Version) -> Result<bool> {
        let Some(window) = place.cells() else { return Ok(self.ranges.contains(&PlacedRange::Home)) };
        let held: Vec<CellRange> = placement.cells_of_at(giver, at.0.saturating_sub(1))?.iter().filter_map(|range| range.intersect(&window)).collect();
        let moved: Vec<CellRange> = PlacedRange::coalesced(&self.ranges).iter().filter_map(PlacedRange::cells).collect();
        Ok(!held.is_empty() && held.iter().all(|range| moved.iter().any(|run| run.covers(range))))
    }

    /// Decides, for each logical place a partial is named by, whether this handoff moves it and how the receiver takes it:
    /// [`PartialHandoff::replaces`] for a receiver that held no cell of the place, [`PartialHandoff::absorbs`] for one that did.
    /// A refusal of the placement map (a cut below its trail) is kept and reported once by [`PartialHandoff::finish`].
    pub fn partials<'a>(&'a self, placement: &'a ShardPlacement, receiver: ShardId, at: Version) -> Result<PartialHandoff<'a>> {
        Ok(PartialHandoff { moved: self, placement, receiver, at, giver: self.giver(placement, at)?, refused: std::cell::RefCell::new(None) })
    }
}

/// How one handoff moves the giver's partials of the places it names ([`MovedPlaces::partials`]).
pub struct PartialHandoff<'a> {
    moved: &'a MovedPlaces,
    placement: &'a ShardPlacement,
    receiver: ShardId,
    at: Version,
    giver: Option<ShardId>,
    refused: std::cell::RefCell<Option<Anomaly>>,
}

impl PartialHandoff<'_> {
    /// The shard that gives up its partials, and the version of the `Place` that moves them: the key an absorbed partial is
    /// kept under, never the shard alone.
    pub fn origin(&self) -> Option<(ShardId, Version)> { self.giver.map(|giver| (giver, self.at)) }

    fn decide(&self, table: &TableRef, name: &[u8]) -> Option<bool> {
        let giver = self.giver?;
        let place = self.moved.places.place(table, name);
        let decided = self.moved.gives_partial(self.placement, giver, place, self.at)
            .and_then(|gives| Ok(if gives { Some(self.moved.owned_before(self.placement, self.receiver, place, self.at)?) } else { None }));
        match decided {
            Ok(decided) => decided,
            Err(error) => {
                self.refused.borrow_mut().get_or_insert(error);
                None
            }
        }
    }

    /// Whether the receiver takes the giver's partial of `name` as its own: the giver gives its last cell and the receiver held none.
    pub fn replaces(&self, table: &TableRef, name: &[u8]) -> bool { self.decide(table, name) == Some(false) }

    /// Whether the receiver absorbs the giver's partial of `name` beside its own: the giver gives its last cell and the receiver
    /// holds other cells of the place.
    pub fn absorbs(&self, table: &TableRef, name: &[u8]) -> bool { self.decide(table, name) == Some(true) }

    /// Answers the refusal, if any, the placement map gave while the handoff decided.
    pub fn finish(&self) -> Result<()> { self.refused.borrow_mut().take().map_or(Ok(()), Err) }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rtdb_fold_persisted::{catalog::PageCache, head::HeadState, history::DbHead};
    use rtdb_tx::typed::placer::{Locator, TypedPlaces};
    use rtdb_value::{coord::SpaceId, id::TableRef};

    use super::*;

    const ONE: Place = Place::At([0x50, 0, 0, 0]);

    /// Guessed fixture: only `app.placed` places `alpha` at `ONE`; every other table lies at `Home`.
    fn placed_alpha(_: &HeadState, table: &TableRef, name: &[u8]) -> Place {
        if table.table == "placed" && name == b"alpha" { ONE } else { Place::Home }
    }

    fn locator(places: TypedPlaces) -> Locator {
        let store: Arc<rtdb_unit_store::unit_store::UnitStore> = rtdb_unit_store::memory::writer();
        let head = HeadState::empty(
            SpaceId([3; 32]), DbHead::genesis([1; 16]), &store, PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)),
            rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys(),
        );
        Locator::new(&head, places)
    }

    #[test]
    fn a_handoff_of_part_of_a_place_moves_its_rows_by_cell_and_no_aggregate() {
        let part = PlaceRange::Cells { start: (0x50u64 << 56 | 0x8000_0000).to_be_bytes(), end: Some((0x51u64 << 56).to_be_bytes()) };
        let moved = MovedPlaces::new(&[part], locator(placed_alpha));
        let key = rtdb_value::place::row_key(b"alpha", b"r1");
        let address = RowAddress { table: TableRef::new("app", "placed"), row_key: key.clone() };
        let cell = moved.places.cell(&address.table, &key);
        assert_eq!(cell.place(), ONE, "a row of the place lies in its cells");
        assert_eq!(moved.holds(&address), moved.holds_cell(cell), "a row moves by its own cell");
        assert!(!moved.holds_carry(&TableRef::new("app", "placed"), b"alpha"), "no aggregate of a place moves with a part of it");
        let whole = MovedPlaces::new(&[PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x60, 0, 0, 0]) }], locator(placed_alpha));
        assert!(whole.holds_place(ONE));
    }

    /// The placement after `Place` records at versions 10 and 20: shard 1 takes the cells from the middle of place 0x50 to the
    /// end of place 0x51 from home, and shard 2 then takes the cells of place 0x51 from shard 1. Guessed fixture.
    fn placement_with_a_split_place() -> ShardPlacement {
        use rtdb_format::log_record::shard::ShardRecord;
        let place = |start: u64, end: u64, shard: u32| ShardRecord::Place {
            places: vec![PlaceRange::Cells { start: start.to_be_bytes(), end: Some(end.to_be_bytes()) }],
            shard: ShardId(shard), epoch: 1, seat: None,
        };
        ShardPlacement::default()
            .fold_record(&place(0x50 << 32 | 0x8000_0000, 0x52 << 32, 1), 10).unwrap()
            .fold_record(&place(0x51 << 32, 0x52 << 32, 2), 20).unwrap()
    }

    #[test]
    fn a_givers_partial_moves_only_with_its_last_cell_of_the_place() {
        let placement = placement_with_a_split_place();
        let (half, whole) = (Place::At([0x50, 0, 0, 0]), Place::At([0x51, 0, 0, 0]));
        let to_two = MovedPlaces::new(&[PlaceRange::Cells { start: (0x51u64 << 32).to_be_bytes(), end: Some((0x52u64 << 32).to_be_bytes()) }], locator(placed_alpha));
        assert_eq!(to_two.giver(&placement, Version(20)).unwrap(), Some(ShardId(1)), "the owner of the first moved cell just below the Place");
        assert!(to_two.gives_partial(&placement, ShardId(1), whole, Version(20)).unwrap(), "every cell the giver held of place 0x51 moves");
        assert!(!to_two.gives_partial(&placement, ShardId(1), half, Version(20)).unwrap(), "the giver keeps the cells of place 0x50, and its partial of it");
        assert!(!to_two.gives_partial(&placement, ShardId(3), whole, Version(20)).unwrap(), "a shard that held none gives none");
    }

    #[test]
    fn a_receiver_that_owned_a_cell_of_the_place_absorbs_and_one_that_did_not_takes_the_partial_as_its_own() {
        let placement = placement_with_a_split_place();
        let moved = MovedPlaces::new(&[PlaceRange::Cells { start: (0x51u64 << 32).to_be_bytes(), end: Some((0x52u64 << 32).to_be_bytes()) }], locator(placed_alpha));
        let table = TableRef::new("app", "placed");
        let as_two = moved.partials(&placement, ShardId(2), Version(20)).unwrap();
        assert_eq!(as_two.origin(), Some((ShardId(1), Version(20))), "an absorbed partial is keyed by its giver and its Place version");
        assert!(!as_two.replaces(&table, b"alpha") && !as_two.absorbs(&table, b"alpha"),
            "alpha lies at place 0x50, whose cells the giver keeps, so no partial of it moves");
        assert!(as_two.finish().is_ok());
        let as_three = moved.partials(&placement, ShardId(3), Version(20)).unwrap();
        assert!(!as_three.absorbs(&table, b"alpha"));
        let owned = moved.owned_before(&placement, ShardId(1), Place::At([0x50, 0, 0, 0]), Version(20)).unwrap();
        assert!(owned, "the giver owned cells of the half place just below the Place");
        assert!(!moved.owned_before(&placement, ShardId(2), Place::At([0x51, 0, 0, 0]), Version(20)).unwrap());
    }

    /// SHARD-v2 R73: a reaction custody slot of a split place stays with a giver that keeps a cell of the place, and moves with
    /// its last cell. Guessed fixture: `alpha` of `app.placed` lies at place 0x50 (`ONE`), whose upper half of cells shard 1
    /// took from home at version 10.
    #[test]
    fn a_single_giver_handoff_refuses_a_place_with_multiple_predecessor_owners() {
        use rtdb_format::log_record::shard::ShardRecord;

        let cells = |start: u64, end: u64| PlaceRange::Cells { start: start.to_be_bytes(), end: Some(end.to_be_bytes()) };
        let placement = ShardPlacement::default().fold_record(&ShardRecord::Place {
            places: vec![cells(20, 30)], shard: ShardId(1), epoch: 1, seat: None,
        }, 10).unwrap().fold_record(&ShardRecord::Place {
            places: vec![cells(15, 25)], shard: ShardId(2), epoch: 1, seat: None,
        }, 20).unwrap();
        let loc = locator(placed_alpha);
        let moved = MovedPlaces::new(&[cells(15, 25)], loc.clone());
        assert_eq!(moved.partials(&placement, ShardId(2), Version(20)).err().unwrap().code, crate::errors::TOPOLOGY_INVALID);
        let remote = MovedPlaces::new(&[cells(20, 25)], loc.clone());
        assert_eq!(remote.giver(&placement, Version(20)).unwrap(), Some(ShardId(1)));
        let home = MovedPlaces::new(&[cells(15, 20)], loc);
        assert_eq!(home.giver(&placement, Version(20)).unwrap(), Some(ShardId::HOME));
    }

    #[test]
    fn a_reaction_custody_slot_moves_with_the_givers_last_cell_of_its_place() {
        use rtdb_format::log_record::shard::ShardRecord;
        let cells = |start: u64, end: u64| PlaceRange::Cells { start: start.to_be_bytes(), end: Some(end.to_be_bytes()) };
        let (low, high) = (0x50u64 << 56, 0x51u64 << 56);
        let placement = ShardPlacement::default()
            .fold_record(&ShardRecord::Place { places: vec![cells(low | 0x8000_0000, high)], shard: ShardId(1), epoch: 1, seat: None }, 10)
            .unwrap();
        let table = TableRef::new("app", "placed");
        let custody = ReactionAddress::new(table.clone(), b"alpha", uuid::Uuid::from_u128(7)).unwrap().row().clone();
        let part = MovedPlaces::new(&[cells(low | 0xC000_0000, high)], locator(placed_alpha)).with_custody(&placement, Version(30));
        assert!(!part.holds(&custody), "shard 1 keeps cells of the place, and its custody slot with them");
        let last = MovedPlaces::new(&[cells(low | 0x8000_0000, high)], locator(placed_alpha)).with_custody(&placement, Version(30));
        assert!(last.holds(&custody), "the giver's last cell of the place hands its custody slot over");
        let ordinary = RowAddress { table: table.clone(), row_key: rtdb_value::place::row_key(b"alpha", b"r1") };
        assert_eq!(last.holds(&ordinary), last.holds_cell(last.places.cell(&table, &ordinary.row_key)), "an ordinary row still moves by its cell");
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
