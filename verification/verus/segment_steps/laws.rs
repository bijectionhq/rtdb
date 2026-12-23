use vstd::prelude::*;

use crate::segment_steps::{counted, covers, steps};

verus! {

/// A row that changes its group at `middle` counts in exactly one of the two groups at each instant that it covers.
pub fn a_row_that_moves_counts_in_one_group(start: i64, middle: i64, end: i64, now: i64, Ghost(at): Ghost<i64>)
    requires now <= start < middle < end, now <= at, covers(start, end, at),
{
    let before = steps(start, middle, now);
    let after = steps(middle, end, now);
    assert(counted(before.0, before.1, at) + counted(after.0, after.1, at) == 1);
}

/// The instant at which a segment ends is free again.
pub fn an_ended_segment_frees_its_place(start: i64, end: i64, now: i64)
    requires now <= start < end < i64::MAX,
{
    let ended = steps(start, end, now);
    assert(counted(ended.0, ended.1, end) == 0);
}

}
