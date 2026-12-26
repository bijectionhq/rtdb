// What the charge of a column's buffers rests on.

use crate::charge_step::{blocks_for, covers, packed_floats};
use vstd::prelude::*;

verus! {

/// Every component in a dense union needs one tag and a four-byte child offset.
fn dense_floats_cover_their_ordinary_layout(count: usize, rows: usize, field: usize) {
    if let Some((dense, offsets)) = packed_floats(count, rows, field, true) {
        let ordinary = packed_floats(count, rows, field, false);
        assert(ordinary is Some);
        if let Some((plain, entries)) = ordinary {
            assert(entries == offsets && plain + 5 * count == dense);
        }
    }
}

/// What lies in a part of a buffer lies in the buffer.
fn a_view_of_a_view_is_covered(held: (usize, usize), part: (usize, usize), view: (usize, usize)) {
    if covers(held.0, held.1, part.0, part.1) && covers(part.0, part.1, view.0, view.1) {
        let whole = covers(held.0, held.1, view.0, view.1);
        assert(whole);
    }
}

/// The slice of `bytes` bytes that is made over the blocks ends inside them, and a buffer with bytes has a block.
fn blocks_never_run_short(bytes: usize) {
    let blocks = blocks_for(bytes);
    assert(bytes <= 64 * blocks);
    assert(bytes > 0 ==> blocks > 0);
}

}
