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

impl CellRange {
    /// Every cell of the 64-bit cell space.
    pub const ALL: Self = Self { start: 0, end: None };

    /// The range `[start, end)`, refused where it is empty.
    pub fn new(start: u64, end: Option<u64>) -> Result<Self> {
        Self::checked(start, end).map_err(|error| error.with_context("start", start.into()))
    }

    /// The exclusive end bound the (place, coordinate) pair `(place, coordinate)` names, in its one canonical spelling:
    /// the pair `(p, 2^32)`, the end of place `p`'s cells, is `(p + 1, 0)`, and `(2^32 - 1, 2^32)` is the top of the cell
    /// space, `None`. `coordinate` is at most `2^32`.
    pub fn end_bound(place: u32, coordinate: u64) -> Result<Option<u64>> {
        Self::checked_end(place, coordinate).map_err(|error| error.with_context("coordinate", coordinate.into()))
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CellRange {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> start < end_of(end),
        out matches Ok(range) ==> range.stands() && range.start == start && range.end == end,
        out matches Err(error) ==> error.raised_by(rtdb_value::errors::INVALID_CELL_RANGE),
    ))]
    fn checked(start: u64, end: Option<u64>) -> Result<Self> {
        let range = Self { start, end };
        if range.end_wide() <= u128::from(start) {
            return Err(Anomaly::from_code(rtdb_value::errors::INVALID_CELL_RANGE, "A cell range ends after it starts"));
        }
        Ok(range)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> coordinate <= 0x1_0000_0000,
        out matches Ok(end) ==> end_of(end) == place * 0x1_0000_0000 + coordinate,
        out matches Err(error) ==> error.raised_by(rtdb_value::errors::INVALID_CELL_RANGE),
    ))]
    fn checked_end(place: u32, coordinate: u64) -> Result<Option<u64>> {
        if coordinate > PLACE_CELLS {
            return Err(Anomaly::from_code(rtdb_value::errors::INVALID_CELL_RANGE, "A cell coordinate is at most 2^32"));
        }
        Ok(Self::narrow(u128::from(place) * u128::from(PLACE_CELLS) + u128::from(coordinate)))
    }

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
    fn the_last_cell_stands_alone_and_rejections_keep_the_offending_bound() {
        let last = CellRange::new(u64::MAX, None).unwrap();
        assert_eq!(last.end_parts(), (PLACE_CELLS, 0));
        assert!(last.contains(Cell::At(u64::MAX)));
        let backwards = CellRange::new(u64::MAX, Some(1)).unwrap_err();
        assert_eq!(backwards.context.get("start").and_then(|v| v.as_u64()), Some(u64::MAX));
        let outside = CellRange::end_bound(u32::MAX, PLACE_CELLS + 1).unwrap_err();
        assert_eq!(outside.context.get("coordinate").and_then(|v| v.as_u64()), Some(PLACE_CELLS + 1));
    }

    #[test]
    fn a_common_part_is_a_range_or_none() {
        let r = |start, end: Option<u64>| CellRange { start, end };
        assert_eq!(r(0, Some(10)).intersect(&r(5, None)), Some(r(5, Some(10))));
        assert_eq!(r(0, Some(5)).intersect(&r(5, None)), None);
    }
}
