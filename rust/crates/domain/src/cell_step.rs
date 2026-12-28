//! The cell that a row lies in, and whether an iid starts with its place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use super::routing::Cell;
use rtdb_storage_encoding::id::Place;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A home iid is a whole digest, so it starts with no place.
pub open spec fn starts_with(row: Seq<u8>, place: Place) -> bool {
    match place {
        Place::Home => true,
        Place::At(prefix) => row.take(4) == prefix@,
    }
}

pub open spec fn row_cell(place: Place, number: u64) -> Cell {
    match place {
        Place::Home => Cell::Home,
        Place::At(_) => Cell::At(number),
    }
}

}

/// Whether the iid of a row starts with the four bytes of its place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> starts_with(row@, place)))]
pub(super) fn at_place(row: &[u8; 16], place: Place) -> bool {
    match place {
        Place::Home => true,
        Place::At(prefix) => {
            #[cfg(verus_keep_ghost)]
            proof! {
                let head = row@.take(4);
                assert(head[0] == row@[0] && head[1] == row@[1] && head[2] == row@[2] && head[3] == row@[3]);
                if row@[0] == prefix@[0] && row@[1] == prefix@[1] && row@[2] == prefix@[2] && row@[3] == prefix@[3] {
                    assert(head =~= prefix@);
                }
            }
            row[0] == prefix[0] && row[1] == prefix[1] && row[2] == prefix[2] && row[3] == prefix[3]
        }
    }
}

/// The cell of a row at `place` whose iid starts with `number`. A home iid names no cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == row_cell(place, number)))]
pub(super) fn cell_of(place: Place, number: u64) -> Cell {
    match place {
        Place::Home => Cell::Home,
        Place::At(_) => Cell::At(number),
    }
}
