//! The ownership key of a row (SHARD-v2 R57 §1): its cell.
//!
//! A placed row's iid is `place (4 bytes) ‖ digest (12 bytes)`, and the digest is the table-keyed HMAC of the row's identity,
//! so its first four bytes are uniform. A row's **cell** is `iid[0..4] ‖ iid[4..8]`, read big-endian as one 64-bit number:
//! the place, then a coordinate within it. No iid byte changes, so the iid derivation, N = 1 and every existing row are
//! unchanged, and everything keyed by iid routes without its key bytes.
//!
//! Ownership is a function of a cell. A place's cells are the `2^32` cells `[p << 32, (p + 1) << 32)`; `Place::Home` has no
//! cells and cannot be split. A **slice** is a maximal run of cells with one owner at a cut: it has no id of its own, and
//! the placement map is an interval map over the 64-bit cell space.
//! Home's units anchor under [`HOME_UNIT_PREFIX`].
//!
//! **One canonical range encoding.** A range is the half-open `[start, end)` over the 64-bit cell numbers, `end` `None`
//! reaching the top (`2^64`). A bound written as a (place, coordinate) pair has one spelling: `(p, 2^32)` is written
//! `(p + 1, 0)` ([`CellRange::end_bound`]), so two ranges over the same cells are equal as values.

#![allow(unexpected_cfgs)]

use serde::{Deserialize, Serialize};
#[cfg(verus_keep_ghost)]
use rtdb_value::big_endian::value32;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::{
    big_endian::word32,
    error::{Anomaly, Result},
    cell::Cell,
    id::Place,
};

mod hash_range;
pub use hash_range::KeyHashRange;

/// The number of cells in one place: the coordinate is four bytes.
#[cfg_attr(verus_keep_ghost, verus_spec)]
pub const PLACE_CELLS: u64 = 0x1_0000_0000;

/// The number of cells in the whole space.
#[cfg_attr(verus_keep_ghost, verus_spec)]
const TOP: u128 = 0x1_0000_0000_0000_0000;

/// A canonical half-open range `[start, end)` of cell numbers; `end` `None` reaches the top of the cell space, `2^64`.
/// A range is never empty.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct CellRange {
    pub start: u64,
    pub end: Option<u64>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The first number that is no cell.
pub open spec fn top() -> int { 0x1_0000_0000_0000_0000 }

/// The first number that a range with this `end` does not reach.
pub open spec fn end_of(end: Option<u64>) -> int {
    match end {
        Some(end) => end as int,
        None => top(),
    }
}

impl CellRange {
    pub open spec fn holds(self, cell: int) -> bool { self.start <= cell < end_of(self.end) }

    /// It is not empty. The fields are public, so a range written out by hand may be.
    pub open spec fn stands(self) -> bool { self.start < end_of(self.end) }
}

} // verus!

/// How a set of ranges fails to tile a space.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tiling {
    /// A cell no range holds, from `at`.
    Gap { at: u64 },
    /// A cell two ranges hold, from `at`.
    Overlap { at: u64 },
    /// A range reaches beyond the space it should tile.
    Outside { at: u64 },
}

impl CellRange {
    /// Every cell of the 64-bit cell space.
    pub const ALL: Self = Self { start: 0, end: None };

    /// The range `[start, end)`, refused where it is empty.
    pub fn new(start: u64, end: Option<u64>) -> Result<Self> {
        if end.is_some_and(|end| end <= start) {
            return Err(Anomaly::from_code(rtdb_value::errors::INVALID_CELL_RANGE, "A cell range ends after it starts")
                .with_context("start", start.into()));
        }
        Ok(Self { start, end })
    }

    /// The exclusive end bound the (place, coordinate) pair `(place, coordinate)` names, in its one canonical spelling:
    /// the pair `(p, 2^32)`, the end of place `p`'s cells, is `(p + 1, 0)`, and `(2^32 - 1, 2^32)` is the top of the cell
    /// space, `None`. `coordinate` is at most `2^32`.
    pub fn end_bound(place: u32, coordinate: u64) -> Result<Option<u64>> {
        if coordinate > PLACE_CELLS {
            return Err(Anomaly::from_code(rtdb_value::errors::INVALID_CELL_RANGE, "A cell coordinate is at most 2^32")
                .with_context("coordinate", coordinate.into()));
        }
        Ok(Self::narrow((u128::from(place) << 32) + u128::from(coordinate)))
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CellRange {
    /// The cells of this place: `[p << 32, (p + 1) << 32)`. `None` at `Home`, which has none and cannot be split.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match (place, out) {
        (Place::Home, _) => out is None,
        (Place::At(prefix), Some(cells)) => cells.stands() && forall|cell: int| #[trigger] cells.holds(cell)
            <==> 0 <= cell && cell / 0x1_0000_0000 == value32(prefix@),
        (Place::At(_), None) => false,
    }))]
    pub fn of_place(place: Place) -> Option<CellRange> {
        match place {
            Place::Home => None,
            Place::At(prefix) => {
                let start = u64::from(word32(prefix)) * PLACE_CELLS;
                Some(CellRange { start, end: Self::narrow(u128::from(start) + u128::from(PLACE_CELLS)) })
            }
        }
    }

    /// The exclusive end as a number of cells up to `2^64`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == end_of(self.end)))]
    pub fn end_wide(&self) -> u128 {
        match self.end {
            Some(end) => u128::from(end),
            None => TOP,
        }
    }

    /// The canonical (place, coordinate) pair of the end: `(p, 2^32)` is `(p + 1, 0)`, and the top of the space is
    /// `(2^32, 0)`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 * 0x1_0000_0000 + out.1 == end_of(self.end)))]
    pub fn end_parts(&self) -> (u64, u32) {
        let end = self.end_wide();
        ((end / u128::from(PLACE_CELLS)) as u64, (end % u128::from(PLACE_CELLS)) as u32)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match cell {
        Cell::Home => false,
        Cell::At(cell) => self.holds(cell as int),
    }))]
    pub fn contains(&self, cell: Cell) -> bool {
        match cell {
            Cell::Home => false,
            Cell::At(cell) => self.start <= cell && u128::from(cell) < self.end_wide(),
        }
    }

    /// Whether some cell lies in both ranges.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self.stands() && other.stands() ==> out == (exists|cell: int| #[trigger] self.holds(cell) && other.holds(cell)),
    ))]
    pub fn overlaps(&self, other: &Self) -> bool {
        let meet = u128::from(self.start) < other.end_wide() && u128::from(other.start) < self.end_wide();
        #[cfg(verus_keep_ghost)]
        proof! {
            if meet && self.stands() && other.stands() {
                let first = if self.start <= other.start { other.start as int } else { self.start as int };
                assert(self.holds(first) && other.holds(first));
            }
        }
        meet
    }

    /// Whether `other` lies wholly within this range.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out ==> forall|cell: int| #[trigger] other.holds(cell) ==> self.holds(cell),
        other.stands() && !out ==> exists|cell: int| #[trigger] other.holds(cell) && !self.holds(cell),
    ))]
    pub fn covers(&self, other: &Self) -> bool {
        let covered = self.start <= other.start && other.end_wide() <= self.end_wide();
        #[cfg(verus_keep_ghost)]
        proof! {
            if !covered && other.stands() {
                let outside = if self.start <= other.start { end_of(other.end) - 1 } else { other.start as int };
                assert(other.holds(outside) && !self.holds(outside));
            }
        }
        covered
    }

    /// The part of this range inside `other`, `None` where they do not meet.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        Some(both) => both.stands()
            && forall|cell: int| #[trigger] both.holds(cell) <==> self.holds(cell) && other.holds(cell),
        None => forall|cell: int| #[trigger] self.holds(cell) ==> !other.holds(cell),
    }))]
    pub fn intersect(&self, other: &Self) -> Option<Self> {
        let start = if self.start < other.start { other.start } else { self.start };
        let end = if self.end_wide() < other.end_wide() { self.end_wide() } else { other.end_wide() };
        Self::wide(u128::from(start), end)
    }

    /// Whether this range is a union of whole places: its bounds lie on place boundaries (low 32 bits zero, or the top).
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.start % 0x1_0000_0000 == 0 && end_of(self.end) % 0x1_0000_0000 == 0),
        out ==> forall|cell: int, near: int| #![trigger self.holds(cell), self.holds(near)]
            0 <= near && cell / 0x1_0000_0000 == near / 0x1_0000_0000 && self.holds(cell) ==> self.holds(near),
    ))]
    pub fn is_place_aligned(&self) -> bool {
        self.start % PLACE_CELLS == 0 && self.end_wide() % u128::from(PLACE_CELLS) == 0
    }

    /// The range `[start, end)` over wide numbers, `end` up to `2^64`; `None` where it is empty.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        Some(range) => range.stands() && range.start == start && end_of(range.end) == end,
        None => start >= end || end > top(),
    }))]
    pub fn wide(start: u128, end: u128) -> Option<Self> {
        if start < end && end <= TOP { Some(Self { start: start as u64, end: Self::narrow(end) }) } else { None }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        end <= top() ==> end_of(out) == end,
        end > top() ==> out is None,
    ))]
    fn narrow(end: u128) -> Option<u64> { if end < TOP { Some(end as u64) } else { None } }
}

impl CellRange {
    /// Sorts `ranges` and joins every pair that touches or overlaps: the maximal runs they cover.
    pub fn coalesce(mut ranges: Vec<Self>) -> Vec<Self> {
        ranges.sort();
        let mut runs: Vec<Self> = Vec::with_capacity(ranges.len());
        for range in ranges {
            match runs.last_mut() {
                Some(last) if u128::from(range.start) <= last.end_wide() => {
                    let end = last.end_wide().max(range.end_wide());
                    last.end = Self::narrow(end);
                }
                _ => runs.push(range),
            }
        }
        runs
    }

    /// Whether `parts` tile `whole` exactly: every cell of `whole` lies in one range and no cell in two, and no range
    /// reaches outside it (SHARD-v2 R57 §4). Returns the first fault otherwise.
    pub fn tiles(parts: &[Self], whole: &Self) -> std::result::Result<(), Tiling> {
        let mut sorted = parts.to_vec();
        sorted.sort();
        let mut reached = u128::from(whole.start);
        for part in sorted {
            if u128::from(part.start) < u128::from(whole.start) || part.end_wide() > whole.end_wide() {
                return Err(Tiling::Outside { at: part.start });
            }
            let start = u128::from(part.start);
            if start < reached {
                return Err(Tiling::Overlap { at: part.start });
            }
            if start > reached {
                return Err(Tiling::Gap { at: reached as u64 });
            }
            reached = part.end_wide();
        }
        if reached < whole.end_wide() {
            return Err(Tiling::Gap { at: reached as u64 });
        }
        Ok(())
    }
}

/// A set of cells (SHARD-v2 R60 P1): its ranges sorted, disjoint and never touching, so two masks over the same cells are
/// equal as values. A file's **owned-cells mask** is the cells whose rows its catalog is authoritative for; the empty mask
/// holds no cell. It never holds `Cell::Home`: a table placed at `Home` has no cells, and no mask names one.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct CellMask(Vec<CellRange>);

impl CellMask {
    /// Every cell of the 64-bit cell space.
    pub fn all() -> Self { Self(vec![CellRange::ALL]) }

    /// The cells `ranges` hold, coalesced into maximal runs.
    pub fn of(ranges: impl IntoIterator<Item = CellRange>) -> Self { Self(CellRange::coalesce(ranges.into_iter().collect())) }

    /// The mask whose maximal runs are `runs`, refused unless they are sorted, disjoint and apart: the one spelling a
    /// decoded mask may have.
    pub fn from_runs(runs: Vec<CellRange>) -> Result<Self> {
        if !runs.is_sorted_by(|run, next| run.end_wide() < u128::from(next.start)) {
            return Err(Anomaly::from_code(rtdb_value::errors::INVALID_CELL_RANGE, "A cell mask's runs are out of order, overlap or touch"));
        }
        Ok(Self(runs))
    }

    /// Its maximal runs, in cell order.
    pub fn runs(&self) -> &[CellRange] { &self.0 }

    pub fn is_empty(&self) -> bool { self.0.is_empty() }

    /// Whether the mask holds `cell`; never `Cell::Home`.
    pub fn holds(&self, cell: Cell) -> bool {
        let Cell::At(cell) = cell else { return false };
        let after = self.0.partition_point(|run| run.start <= cell);
        after.checked_sub(1).and_then(|index| self.0.get(index)).is_some_and(|run| u128::from(cell) < run.end_wide())
    }

    /// Whether some cell of `range` lies in the mask.
    pub fn meets(&self, range: &CellRange) -> bool { self.0.iter().any(|run| run.overlaps(range)) }

    /// Whether every cell of `range` lies in the mask.
    pub fn covers(&self, range: &CellRange) -> bool { self.0.iter().any(|run| run.covers(range)) }

    /// The cells in both masks.
    pub fn intersect(&self, other: &Self) -> Self {
        Self::of(self.0.iter().flat_map(|left| other.0.iter().filter_map(move |right| left.intersect(right))))
    }

    /// The cells of the mask that lie in `range`.
    pub fn within(&self, range: &CellRange) -> Self { self.intersect(&Self(vec![*range])) }

    /// The cells in either mask.
    pub fn union(&self, other: &Self) -> Self { Self::of(self.0.iter().chain(&other.0).copied()) }

    /// The cells of the mask that `other` does not hold.
    pub fn minus(&self, other: &Self) -> Self {
        let mut kept = Vec::with_capacity(self.0.len());
        for run in &self.0 {
            let mut from = u128::from(run.start);
            for cut in other.0.iter().filter(|cut| cut.overlaps(run)) {
                kept.extend(CellRange::wide(from, u128::from(cut.start)));
                from = from.max(cut.end_wide());
            }
            kept.extend(CellRange::wide(from, run.end_wide()));
        }
        Self(kept)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_place_s_cells_are_the_two_to_the_thirty_two_cells_after_its_prefix() {
        let range = CellRange::of_place(Place::At([0, 0, 0, 3])).unwrap();
        assert_eq!(range, CellRange { start: 3 << 32, end: Some(4 << 32) });
        assert!(range.contains(Cell::At(3 << 32)) && range.contains(Cell::At((4 << 32) - 1)));
        assert!(!range.contains(Cell::At(4 << 32)));
        assert!(!range.contains(Cell::Home));
        assert_eq!(CellRange::of_place(Place::At([0xff; 4])).unwrap(), CellRange { start: 0xffff_ffff << 32, end: None });
        assert_eq!(CellRange::of_place(Place::Home), None, "home has no cells and cannot be split");
        assert_eq!(Place::At([0, 0, 0, 3]).anchor_cell(), Cell::At(3 << 32), "an anchor routes by the first cell of its place");
        assert_eq!(Place::Home.anchor_cell(), Cell::Home);
        assert!(range.is_place_aligned());
        assert!(!CellRange { start: 3 << 32 | 5, end: Some(4 << 32) }.is_place_aligned());
    }

    #[test]
    fn the_end_of_a_place_has_one_canonical_spelling() {
        assert_eq!(CellRange::end_bound(5, PLACE_CELLS).unwrap(), CellRange::end_bound(6, 0).unwrap(), "(p, 2^32) is written (p + 1, 0)");
        assert_eq!(CellRange::end_bound(5, 0).unwrap(), Some(5 << 32));
        assert_eq!(CellRange::end_bound(5, 9).unwrap(), Some(5 << 32 | 9));
        assert_eq!(CellRange::end_bound(0xffff_ffff, PLACE_CELLS).unwrap(), None, "the end of the last place is the top of the cell space");
        assert_eq!(CellRange::end_bound(0xffff_ffff, 9).unwrap(), Some(0xffff_ffff << 32 | 9));
        assert_eq!(CellRange::end_bound(5, PLACE_CELLS + 1).unwrap_err().code, rtdb_value::errors::INVALID_CELL_RANGE);
        let range = CellRange::new(5 << 32, Some(6 << 32)).unwrap();
        assert_eq!(range.end_parts(), (6, 0), "a range ending at a place's end is written (p + 1, 0)");
        assert_eq!(CellRange::ALL.end_parts(), (PLACE_CELLS, 0));
        assert_eq!(CellRange::new(4, Some(4)).unwrap_err().code, rtdb_value::errors::INVALID_CELL_RANGE);
    }

    #[test]
    fn ranges_coalesce_into_maximal_runs_and_tile_a_space_exactly_or_name_the_fault() {
        let r = |start, end: Option<u64>| CellRange { start, end };
        assert_eq!(CellRange::coalesce(vec![r(10, Some(20)), r(0, Some(10)), r(30, None), r(15, Some(25))]), vec![r(0, Some(25)), r(30, None)]);
        let whole = r(0, None);
        assert_eq!(CellRange::tiles(&[r(0, Some(10)), r(10, None)], &whole), Ok(()));
        assert_eq!(CellRange::tiles(&[r(10, None), r(0, Some(10))], &whole), Ok(()), "order is irrelevant");
        assert_eq!(CellRange::tiles(&[r(0, Some(9)), r(10, None)], &whole), Err(Tiling::Gap { at: 9 }));
        assert_eq!(CellRange::tiles(&[r(0, Some(11)), r(10, None)], &whole), Err(Tiling::Overlap { at: 10 }));
        assert_eq!(CellRange::tiles(&[r(0, Some(10))], &whole), Err(Tiling::Gap { at: 10 }), "a tail no owner answers for is a gap");
        assert_eq!(CellRange::tiles(&[], &whole), Err(Tiling::Gap { at: 0 }));
        let place = r(4 << 32, Some(5 << 32));
        assert_eq!(CellRange::tiles(&[r(4 << 32, Some(4 << 32 | 8)), r(4 << 32 | 8, Some(5 << 32))], &place), Ok(()));
        assert_eq!(CellRange::tiles(&[r(3 << 32, Some(5 << 32))], &place), Err(Tiling::Outside { at: 3 << 32 }));
        assert_eq!(r(0, Some(10)).intersect(&r(5, None)), Some(r(5, Some(10))));
        assert_eq!(r(0, Some(5)).intersect(&r(5, None)), None);
    }

    #[test]
    fn a_cell_mask_is_canonical_and_its_set_algebra_holds() {
        let r = |start, end| CellRange::new(start, end).unwrap();
        let mask = CellMask::of([r(10, Some(20)), r(0, Some(10)), r(30, Some(40))]);
        assert_eq!(mask.runs(), [r(0, Some(20)), r(30, Some(40))], "touching ranges join");
        assert!(mask.holds(Cell::At(0)) && mask.holds(Cell::At(19)) && !mask.holds(Cell::At(20)) && mask.holds(Cell::At(39)));
        assert!(!mask.holds(Cell::Home), "a mask never holds Home");
        assert!(mask.meets(&r(19, Some(31))) && !mask.meets(&r(20, Some(30))));
        assert!(mask.covers(&r(5, Some(15))) && !mask.covers(&r(15, Some(35))));
        let moved = CellMask::of([r(15, Some(35))]);
        assert_eq!(mask.minus(&moved).runs(), [r(0, Some(15)), r(35, Some(40))]);
        assert_eq!(mask.intersect(&moved).runs(), [r(15, Some(20)), r(30, Some(35))]);
        assert_eq!(mask.minus(&moved).union(&mask.intersect(&moved)), mask, "the parts a merge splits a mask into join back to it");
        assert_eq!(CellMask::all().minus(&CellMask::all()), CellMask::default());
        assert_eq!(CellMask::all().minus(&CellMask::of([r(5, None)])).runs(), [r(0, Some(5))]);
        assert_eq!(mask.within(&r(18, None)).runs(), [r(18, Some(20)), r(30, Some(40))]);
        assert!(CellMask::from_runs(vec![r(0, Some(10)), r(10, Some(20))]).is_err(), "touching runs are not canonical");
        assert_eq!(CellMask::from_runs(mask.runs().to_vec()).unwrap(), mask);
    }
}
