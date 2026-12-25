use vstd::prelude::*;

use crate::series_members::{gives, member};

verus! {

/// What `member_at` requires holds for each member that is counted: it lies between the start and the end.
pub proof fn a_member_lies_between_the_ends(start: int, end: int, step: int, inclusive: bool, index: int)
    requires
        0 <= index,
        step != 0,
        gives(member(start, step, index), end, step, inclusive),
    ensures
        start <= member(start, step, index) <= end || end <= member(start, step, index) <= start,
{
    if step > 0 {
        assert(step * index >= 0) by (nonlinear_arith) requires step > 0, index >= 0;
    } else {
        assert(step * index <= 0) by (nonlinear_arith) requires step < 0, index >= 0;
    }
}

/// A series without its end has the members of the inclusive one but the end.
pub proof fn the_end_is_the_only_difference(at: int, end: int, step: int)
    ensures
        gives(at, end, step, true) <==> gives(at, end, step, false) || at == end,
{
}

}
