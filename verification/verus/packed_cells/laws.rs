// What a writer and a decoder of cells rely on.

use crate::packed_cells::{cells_of, PackedCells};
use vstd::prelude::*;

verus! {

/// Two cells written one after the other are read back apart.
fn two_cells_read_back(first: &[u8], second: &[u8])
{
    let mut cells = PackedCells::with_capacity(2, 0);
    if !cells.push(first) { return; }
    if !cells.push(second) { return; }
    let a = cells.get(0);
    let b = cells.get(1);
    let past = cells.get(2);
    assert(a->0@ == first@ && b->0@ == second@);
    assert(past is None);
}

/// Offsets that differ part the same bytes otherwise, so a reader needs both halves of the form.
pub proof fn a_moved_cut_moves_a_byte()
    ensures cells_of(seq![0u32, 1, 2], seq![7u8, 8]) != cells_of(seq![0u32, 0, 2], seq![7u8, 8]),
{
    let left = cells_of(seq![0u32, 1, 2], seq![7u8, 8]);
    let right = cells_of(seq![0u32, 0, 2], seq![7u8, 8]);
    assert(left[0].len() == 1);
    assert(right[0].len() == 0);
}

}
