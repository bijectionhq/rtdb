//! The groups that a merge takes are those of one pass over all rows, in its order.

use crate::group_order::{head, is_next, waits};
use vstd::prelude::*;

verus! {

pub open spec fn rises(rows: Seq<usize>) -> bool { forall|a: int, b: int| 0 <= a < b < rows.len() ==> rows[a] < rows[b] }

/// GROUP-ORDER-1. The group that a merge takes after another one has a later first row. No two workers read one row.
pub proof fn the_first_rows_rise(rows: Seq<&[usize]>, cursors: Seq<usize>, next: int, later: Seq<usize>, after: int)
    requires
        rows.len() == cursors.len(),
        forall|at: int| 0 <= at < rows.len() ==> rises(#[trigger] rows[at]@),
        forall|one: int, other: int, a: int, b: int|
            0 <= one < rows.len() && 0 <= other < rows.len() && one != other && 0 <= a < rows[one]@.len()
                && 0 <= b < rows[other]@.len() ==> #[trigger] rows[one]@[a] != #[trigger] rows[other]@[b],
        is_next(rows, cursors, next),
        later == cursors.update(next, (cursors[next] + 1) as usize),
        is_next(rows, later, after),
    ensures
        head(rows, cursors, next) < head(rows, later, after),
{
    assert(waits(rows, cursors, next) && waits(rows, later, after));
    if after == next {
        assert(rises(rows[next]@));
        assert(later[next] == cursors[next] + 1);
    } else {
        assert(later[after] == cursors[after]);
        assert(waits(rows, cursors, after));
        assert(rows[next]@[cursors[next] as int] != rows[after]@[cursors[after] as int]);
    }
}

/// GROUP-ORDER-2. Where the first rows rise, a key is first met at the smallest of its rows.
pub proof fn a_key_is_first_met_at_its_first_row<K>(rows: Seq<usize>, keys: Seq<K>, first: int, other: int)
    requires
        rises(rows),
        rows.len() == keys.len(),
        0 <= first < rows.len(),
        0 <= other < rows.len(),
        keys[first] == keys[other],
        forall|before: int| 0 <= before < first ==> #[trigger] keys[before] != keys[first],
    ensures
        rows[first] <= rows[other],
{
    if other < first { assert(keys[other] != keys[first]); }
}

} // verus!
