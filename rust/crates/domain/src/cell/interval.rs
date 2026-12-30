//! Half-open ranges over the 64-bit placement space.

#![allow(unexpected_cfgs)]

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use serde::{Deserialize, Serialize};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The number of cells in one place: the coordinate is four bytes.
#[cfg_attr(verus_keep_ghost, verus_spec)]
pub const PLACE_CELLS: u64 = 0x1_0000_0000;

/// The number of cells in the whole space.
#[cfg_attr(verus_keep_ghost, verus_spec)]
const TOP: u128 = 0x1_0000_0000_0000_0000;

/// A canonical half-open range `[start, end)` of cell numbers; `end` `None` reaches the top of the cell space, `2^64`.
/// A range is never empty.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Serialize, Deserialize))]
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

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CellRange {
    /// The exclusive end as a number of cells up to `2^64`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == end_of(self.end)))]
    pub fn end_wide(&self) -> u128 {
        match self.end {
            Some(end) => u128::from(end),
            None => TOP,
        }
    }

    /// A range constructed from raw bounds still needs to contain at least one cell.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.stands()))]
    pub(super) fn is_nonempty(&self) -> bool {
        u128::from(self.start) < self.end_wide()
    }

    /// The canonical (place, coordinate) pair of the end: `(p, 2^32)` is `(p + 1, 0)`, and the top of the space is
    /// `(2^32, 0)`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 * 0x1_0000_0000 + out.1 == end_of(self.end)))]
    pub fn end_parts(&self) -> (u64, u32) {
        let end = self.end_wide();
        ((end / u128::from(PLACE_CELLS)) as u64, (end % u128::from(PLACE_CELLS)) as u32)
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
    pub(super) fn narrow(end: u128) -> Option<u64> { if end < TOP { Some(end as u64) } else { None } }
}
