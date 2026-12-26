//! The entry points for deciding ownership agree on every standing range.

use crate::{CellRange, Place, big_endian::{bytes, value_bytes32}, hash_range::KeyHashRange, routing::Cell, row_address};
use vstd::prelude::*;

verus! {

pub fn intersection_agrees_with_overlap(left: CellRange, right: CellRange)
    requires left.stands(), right.stands(),
{
    let overlap = left.overlaps(&right);
    match left.intersect(&right) {
        Some(common) => {
            assert(common.holds(common.start as int));
            assert(left.holds(common.start as int) && right.holds(common.start as int));
            assert(overlap);
            let inside_left = left.covers(&common);
            let inside_right = right.covers(&common);
            assert(inside_left && inside_right);
        },
        None => {
            assert(!overlap) by {
                if overlap {
                    let witness = choose|cell: int| #[trigger] left.holds(cell) && right.holds(cell);
                    assert(!right.holds(witness));
                }
            }
        },
    }
}

pub fn lifting_preserves_membership(window: KeyHashRange, prefix: [u8; 4], coordinate: u32)
    requires window.stands(),
{
    let admitted = window.contains(coordinate);
    let cells = window.in_place(prefix);
    let routed = Cell::in_place(Place::At(prefix), coordinate);
    let anchor = Place::At(prefix).anchor_cell();
    match (routed, anchor) {
        (Cell::At(cell), Cell::At(first)) => {
            assert(cell == first + coordinate);
            assert(cells.holds(cell as int) == admitted);
        },
        _ => { assert(routed is At && anchor is At); },
    }
}

pub fn route_round_trip(prefix: [u8; 4], coordinate: u32) {
    let routed = Cell::in_place(Place::At(prefix), coordinate);
    let read = routed.place();
    let low = routed.coordinate();
    let numeric = routed.number();
    let home = routed.is_home();
    assert(!home);
    match (read, low, numeric) {
        (Place::At(high), Some(suffix), Some(cell)) => {
            proof {
                assert(bytes(cell).take(4) =~= prefix@);
                assert(bytes(cell).skip(4) =~= crate::big_endian::bytes32(coordinate));
                value_bytes32(coordinate);
                value_bytes32(suffix);
            }
            assert(high@ == prefix@ && suffix == coordinate);
        },
        _ => { assert(read is At && low is Some && numeric is Some); },
    }
}

pub fn a_stated_row_routes_to_its_own_place(prefix: [u8; 4], home: &[u8; 16], other: [u8; 4]) {
    let stated = row_address::of_row(Place::At(prefix), home);
    let here = row_address::is_stated(Some(Place::At(other)), home, &stated);
    let at_home = row_address::is_stated(Some(Place::Home), home, &stated);
    assert(stated@.subrange(0, 4) =~= prefix@);
    if here {
        assert(stated@.subrange(0, 4) =~= other@);
    }
    assert(here == (prefix@ == other@));
    assert(!at_home);
}

} // verus!
