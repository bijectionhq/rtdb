// What pages say together, and why a dropped row is not missed.

use crate::whole_answer::*;
use vstd::prelude::*;

verus! {

/// WHOLE-ANSWER-1: the page behind a page starts where that one ended, and it has a row.
fn the_next_page_goes_on(len: usize, start: usize, size: usize)
    requires start <= len, size > 0,
{
    let (end, more) = page(len, start, size);
    if more {
        let (last, _) = page(len, end, size);
        assert(start < end < last <= len);
    } else {
        assert(end == len);
    }
}

/// WHOLE-ANSWER-2: a new row moves no other one forward. So a row above the limit stays above it, and it is dropped for good.
proof fn a_new_row_moves_none_forward(copies: Seq<u64>, place: int, new: u64, row: int)
    requires 0 <= place <= copies.len(), 0 <= row <= copies.len(),
    ensures
        row <= place ==> ahead(copies.insert(place, new), row) == ahead(copies, row),
        row >= place ==> ahead(copies.insert(place, new), row + 1) == ahead(copies, row) + new,
    decreases row,
{
    let after = copies.insert(place, new);
    if row > 0 { a_new_row_moves_none_forward(copies, place, new, row - 1); }
    if row <= place && row > 0 { assert(after[row - 1] == copies[row - 1]); }
    if row >= place {
        assert(after[place] == new);
        if row > place { assert(after[row] == copies[row - 1]); }
        assert(ahead(after, row + 1) == ahead(after, row) + after[row]);
    }
}

/// WHOLE-ANSWER-3: the rank of a row that is kept does not change where the last one is dropped.
proof fn a_dropped_row_changes_no_rank(copies: Seq<u64>, row: int)
    requires 0 <= row < copies.len(),
    ensures ahead(copies.drop_last(), row) == ahead(copies, row),
    decreases row,
{
    if row > 0 {
        a_dropped_row_changes_no_rank(copies, row - 1);
        assert(copies.drop_last()[row - 1] == copies[row - 1]);
    }
}

}
