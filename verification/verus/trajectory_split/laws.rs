//! Candidate offsets, split bounds and score retention use the same source run.

use crate::simplify_step as span;
use vstd::prelude::*;

verus! {

proof fn each_candidate_is_strictly_inside_the_span(first: int, last: int, offset: int)
    requires 0 <= offset < span::interior(first, last),
    ensures span::splittable(first, last), first < span::original(first, offset) < last,
{
}

proof fn splitting_removes_exactly_the_winner(first: int, last: int, offset: int)
    requires 0 <= offset < span::interior(first, last),
    ensures span::interior(first, span::original(first, offset))
        + span::interior(span::original(first, offset), last) + 1 == span::interior(first, last),
{
}

/// Every enumerated offset names a split in the original run.
/// The two children partition the remaining candidates and inherit the parent's cap.
fn split_at_a_candidate<T: Copy>(first: usize, last: usize, offset: usize, cap: T)
    requires offset < span::interior(first as int, last as int),
{
    let active = span::has_interior(first, last);
    assert(active);
    let count = span::interior_count(first, last);
    let start = span::interior_start(first);
    let winner = span::source_index(first, offset);
    assert(start + count == last);
    assert(winner == start + offset);
    let (left, right) = span::children(first, winner, last, cap);
    assert(left.0 == first && left.1 == right.0 && right.1 == last);
    assert(left.2 == cap && right.2 == cap);
    assert(span::interior(left.0 as int, left.1 as int) == offset);
    assert(span::interior(right.0 as int, right.1 as int) + 1 + offset == count);
}

}
