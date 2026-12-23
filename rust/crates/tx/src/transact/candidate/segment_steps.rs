//! The steps that one visible segment of a row adds to the count of a grouped constraint.
//!
//! The count at an instant is the sum of the steps at or before it. The Verus area `segment_steps` proves that a segment
//! counts one at each instant from the head on that it covers, and nothing at any other.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// What a step up at `from` and a step down at `until` count at `at`.
pub open spec fn counted(from: i64, until: Option<i64>, at: i64) -> int {
    (if from <= at { 1int } else { 0int }) - (match until {
        Some(until) => if until <= at { 1int } else { 0int },
        None => 0int,
    })
}

/// Whether the segment from `start` to `end` holds `at`. The last instant as `end` stands for a segment without an end.
pub open spec fn covers(start: i64, end: i64, at: i64) -> bool {
    start <= at && (at < end || end == i64::MAX)
}

} // verus!

/// When the segment from `start` to `end` steps the count up, and when it steps it down again. A segment that the head
/// `now` cuts counts from the start of time, where the count of the head stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures now <= start < end ==> forall|at: i64| now <= at ==>
        #[trigger] counted(out.0, out.1, at) == (if covers(start, end, at) { 1int } else { 0int }),
))]
pub(super) fn steps(start: i64, end: i64, now: i64) -> (i64, Option<i64>) {
    let from = if start == now { i64::MIN } else { start };
    let until = if end == i64::MAX { None } else { Some(end) };
    (from, until)
}
