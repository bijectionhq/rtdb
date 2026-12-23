// What a read of a series relies on when it passes over a block by its entry alone.

use crate::block_entry::{Passed, Stated, end_after, passed, sound, states};
use vstd::prelude::*;

verus! {

/// A block with a sample in the window is read, wherever its entry states it.
fn a_block_with_a_sample_in_the_window_is_read(
    stated: Stated, Ghost(first): Ghost<i64>, Ghost(last): Ghost<i64>, Ghost(at): Ghost<i64>, from: i64, to: i64,
) -> (out: Option<Passed>)
    requires
        states(stated, stated.rows, Some((first, last))),
        first <= at <= last, from <= at <= to,
    ensures out is None,
{
    passed(stated, from, to)
}

/// The entry that a writer makes for a block in order is never refused.
proof fn the_entry_of_a_block_is_sound(stated: Stated, rows: usize, span: Option<(i64, i64)>)
    requires
        states(stated, rows, span),
        rows == 0 <==> span is None,
        span matches Some((first, last)) ==> first <= last,
    ensures sound(stated),
{
    if let Some((first, last)) = span { assert(first <= end_after(last)); }
}

}
