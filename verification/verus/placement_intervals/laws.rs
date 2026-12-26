//! The entry points for deciding ownership agree on every standing range.

use crate::{CellRange, big_endian::value32, hash_range::KeyHashRange};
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
    let ghost cell = (value32(prefix@) as int) * 0x1_0000_0000 + coordinate;
    assert(0 <= cell < crate::interval::top());
    assert(cells.holds(cell) == admitted);
}

} // verus!
