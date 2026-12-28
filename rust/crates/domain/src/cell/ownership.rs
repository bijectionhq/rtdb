//! The half-open range of cells in a place. Home has no cells.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::id::Place;
use rtdb_value::big_endian::word32;
#[cfg(verus_keep_ghost)]
use rtdb_value::big_endian::value32;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::{Cell, CellRange, PLACE_CELLS};
#[cfg(verus_keep_ghost)]
use super::interval::end_of;

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CellRange {
    /// The cells of this place: `[p << 32, (p + 1) << 32)`. `None` at `Home`, which has none and cannot be split.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match (place, out) {
        (Place::Home, _) => out is None,
        (Place::At(prefix), Some(cells)) => cells.stands()
            && cells.start == value32(prefix@) * 0x1_0000_0000
            && end_of(cells.end) == cells.start + 0x1_0000_0000
            && forall|cell: int| #[trigger] cells.holds(cell)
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
