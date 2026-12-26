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

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod interval;
pub use interval::{CellRange, PLACE_CELLS};
#[cfg(verus_keep_ghost)]
pub use interval::{end_of, top};

impl TryFrom<(u32, u64)> for KeyHashRange {
    type Error = &'static str;

    fn try_from((start, end): (u32, u64)) -> std::result::Result<Self, Self::Error> {
        Self::new(start, end).ok_or("The hash range is outside the placement coordinate")
    }
}

impl From<KeyHashRange> for (u32, u64) {
    fn from(range: KeyHashRange) -> Self { (range.start(), range.end()) }
}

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
    fn the_last_hash_coordinate_lifts_to_exactly_the_last_cell() {
        let window = KeyHashRange::new(u32::MAX, PLACE_CELLS).unwrap();
        assert_eq!(<(u32, u64)>::from(window), (u32::MAX, PLACE_CELLS));
        assert!(window.contains(u32::MAX));
        assert!(!window.contains(u32::MAX - 1));
        assert!(KeyHashRange::try_from((u32::MAX, u64::from(u32::MAX))).is_err());
        assert!(KeyHashRange::try_from((0, PLACE_CELLS + 1)).is_err());

        let last = window.in_place([0xff; 4]);
        let earlier = CellRange::wide(0, u128::from(u64::MAX)).unwrap();
        assert_eq!(last, CellRange { start: u64::MAX, end: None });
        assert!(!last.is_place_aligned());
        assert!(!earlier.overlaps(&last));
        assert_eq!(earlier.intersect(&last), None);
        assert!(CellRange::ALL.covers(&last));
        assert_eq!(CellRange::ALL.intersect(&last), Some(last));
        assert_eq!(CellRange::wide(0, (1u128 << 64) + 1), None);
    }

    #[test]
    fn a_common_part_is_a_range_or_none() {
        let r = |start, end: Option<u64>| CellRange { start, end };
        assert_eq!(r(0, Some(10)).intersect(&r(5, None)), Some(r(5, Some(10))));
        assert_eq!(r(0, Some(5)).intersect(&r(5, None)), None);
    }
}
