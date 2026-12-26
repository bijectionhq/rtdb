use crate::cells::{CellId, cell, lowest, over};
use crate::spatial_key::{
    KeyRange, append_cover_ranges, appended, common_cells_meet, empty_key, empty_range, holds_key,
    joined, meets, place, pushed, rising, sought,
};
use vstd::prelude::*;

verus! {

/// A shape with a leaf in common with a query's cover is sought by the key of the cell that holds the leaf.
fn a_meeting_shape_is_sought(cover: &[CellId], q: usize, held: Ghost<u64>, leaf: Ghost<u64>)
    requires
        forall|i: int| 0 <= i < cover@.len() ==> cell((#[trigger] cover@[i]).id()),
        q < cover@.len(), cell(held@), over(held@, leaf@), over(cover@[q as int].id(), leaf@),
{
    let mut ranges: Vec<KeyRange> = Vec::new();
    append_cover_ranges(&mut ranges, 9, cover);
    proof {
        common_cells_meet(cover@[q as int].id(), held@, leaf@);
        assert(meets(cover@[q as int].id(), held@));
        assert(sought(ranges@, place(9, held@)));
    }
}

/// Every point and shape cell precedes the one key found by an empty equality lookup.
fn empty_equality_is_exact(probe: i64, class: u8, raw: u64)
    requires class <= 9, cell(raw),
{
    let key = empty_key();
    let range = empty_range();
    let mut ranges: Vec<KeyRange> = Vec::new();
    proof {
        assert(place(class, raw) < key);
        appended(ranges@, range);
        pushed(ranges@, range, probe as int);
    }
    ranges.push(range);
    let found = holds_key(&ranges, probe);
    assert(found == (probe == key));
}

/// Cells of two classes have different keys.
proof fn classes_are_apart(a: u8, b: u8, left: u64, right: u64)
    requires cell(left), cell(right), a < b,
    ensures place(a, left) < place(b, right),
{
    lowest(left);
    assert(a * 0x0400_0000_0000_0000 + 0x0400_0000_0000_0000 <= b * 0x0400_0000_0000_0000);
}

/// A posting whose key a sought range holds is never passed over, however the ranges were joined.
pub fn a_sought_posting_is_not_passed_over(ranges: &[KeyRange], key: i64)
    requires rising(ranges@), sought(ranges@, key as int),
{
    let cover = joined(ranges);
    let passes = holds_key(&cover, key);
    assert(sought(cover@, key as int));
    assert(passes);
}

}
