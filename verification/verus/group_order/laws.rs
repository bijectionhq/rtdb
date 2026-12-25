//! The groups that a merge takes are those of one pass over all rows, in its order.

use crate::group_order::{Head, first, is_late, is_next, merged, waits};
use vstd::prelude::*;

verus! {

pub open spec fn rises(rows: Seq<usize>) -> bool { forall|a: int, b: int| 0 <= a < b < rows.len() ==> rows[a] < rows[b] }

/// GROUP-ORDER-1. Where the first rows of each worker rise and no two workers have one row, a merge that took a group does
/// not refuse the one after it.
pub proof fn no_group_is_late(heads: Seq<Head<'_>>, next: int)
    requires
        forall|at: int| 0 <= at < heads.len() ==> rises((#[trigger] heads[at]).rows@),
        forall|at: int| 0 <= at < heads.len() ==> (#[trigger] heads[at]).rows@.len() <= usize::MAX,
        forall|one: int, other: int, a: int, b: int|
            0 <= one < heads.len() && 0 <= other < heads.len() && one != other && 0 <= a < heads[one].rows@.len()
                && 0 <= b < heads[other].rows@.len() ==> #[trigger] heads[one].rows@[a] != #[trigger] heads[other].rows@[b],
        is_next(heads, next),
    ensures
        !is_late(merged(heads, next), Some(first(heads[next]))),
{
    let later = merged(heads, next);
    assert forall|after: int| #[trigger] is_next(later, after) implies first(heads[next]) < first(later[after]) by {
        assert(waits(later[after]));
        if after == next {
            assert(rises(heads[next].rows@));
            assert(later[next].rows@ == heads[next].rows@ && later[next].taken == heads[next].taken + 1);
        } else {
            assert(later[after] == heads[after]);
            assert(waits(heads[after]));
            assert(heads[next].rows@[heads[next].taken as int] != heads[after].rows@[heads[after].taken as int]);
        }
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
