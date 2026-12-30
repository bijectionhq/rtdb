//! Which run of a row line holds a row, from the rows where the runs start.
//!
//! The pages of a held table and the partitions of a sorted window are such runs. [`place`] finds the page of a row and
//! its place there, and [`partition`] gives the partition of a row as `[lower, upper)`. Two rows get one partition
//! exactly when no partition starts between them (`rows_share_a_partition`).
//!
//! `verification/verus/run_starts` mounts this file. That the starts rise, and that a partition starts where the sorted
//! partition number changes, stays with the callers.

#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "A cut lies within the starts, and the first start is 0.")]

use rtdb_storage_encoding::algebra::cut;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// No run starts before the one in front of it. Runs that start at one row are empty, but for the last of them.
pub open spec fn rising(starts: Seq<usize>) -> bool {
    forall|i: int, j: int| 0 <= i < j < starts.len() ==> #[trigger] starts[i] <= #[trigger] starts[j]
}

/// `[lower, upper)` is the partition of the row `index` of `total`: no partition starts inside it, and each end is a
/// start or an end of the rows.
pub open spec fn partitions(starts: Seq<usize>, total: usize, index: usize, lower: usize, upper: usize) -> bool {
    &&& lower <= index < upper <= total
    &&& lower == 0 || starts.contains(lower)
    &&& upper == total || starts.contains(upper)
    &&& forall|i: int| 0 <= i < starts.len() ==> !(lower < #[trigger] starts[i] < upper)
}

/// `[first, last]` are the runs from the one that holds the row `lower` to the one that holds the last row before `upper`.
pub open spec fn reaches(starts: Seq<usize>, lower: usize, upper: usize, first: usize, last: usize) -> bool {
    &&& first <= last < starts.len()
    &&& starts[first as int] <= lower
    &&& starts[last as int] < upper
    &&& forall|later: int| last < later < starts.len() ==> upper <= #[trigger] starts[later]
}

/// The row at the place `at` of a run lies in `[lower, upper)`.
pub open spec fn held(start: usize, len: usize, lower: usize, upper: usize, at: int) -> bool {
    0 <= at < len && lower <= start + at < upper
}

proof fn rising_descends(starts: Seq<usize>, index: usize)
    requires rising(starts),
    ensures cut::descends(starts, |start: usize| start <= index, 0, starts.len() as int),
{
}

}

/// How many runs start at the row `index` or before it.
#[cfg_attr(verus_keep_ghost, verus_spec(started =>
    requires rising(starts@),
    ensures cut::cut(starts@, |start: usize| start <= index, 0, started as int, starts@.len() as int),
))]
fn started(starts: &[usize], index: usize) -> usize {
    let test = {
        #[cfg_attr(verus_keep_ghost, verus_spec(held => ensures held == (*start <= index)))]
        |start: &usize| -> bool { *start <= index }
    };
    #[cfg(verus_keep_ghost)]
    proof! { rising_descends(starts@, index); }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|start: usize| start <= index) }
    let started = cut::partition_point(starts, test);
    started
}

/// The run that holds the row `index`, and the place of the row in it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires rising(starts@), 0 < starts@.len(), starts@[0] == 0,
    ensures
        out.0 < starts@.len(),
        starts@[out.0 as int] + out.1 == index,
        forall|later: int| out.0 < later < starts@.len() ==> index < #[trigger] starts@[later],
))]
pub fn place(starts: &[usize], index: usize) -> (usize, usize) {
    let started = started(starts, index);
    #[cfg(verus_keep_ghost)]
    proof! { assert(starts@[0] <= index); }
    let run = started - 1;
    (run, index - starts[run])
}

/// The first and the last run that hold a row of `[lower, upper)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires rising(starts@), 0 < starts@.len(), starts@[0] == 0, lower < upper,
    ensures reaches(starts@, lower, upper, out.0, out.1),
))]
pub fn reach(starts: &[usize], lower: usize, upper: usize) -> (usize, usize) {
    let (first, _) = place(starts, lower);
    let (last, _) = place(starts, upper - 1);
    #[cfg(verus_keep_ghost)]
    proof! {
        if last < first { assert(upper - 1 < starts@[first as int]); }
    }
    (first, last)
}

/// The places of the run of `len` rows from `start` whose rows lie in `[lower, upper)`. The run ends before neither.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires lower <= upper, start <= upper, lower <= start + len,
    ensures
        out.0 <= out.1 <= len,
        forall|at: int| (out.0 <= at < out.1) <==> #[trigger] held(start, len, lower, upper, at),
))]
pub fn part(start: usize, len: usize, lower: usize, upper: usize) -> (usize, usize) {
    let first = if start < lower { lower - start } else { 0 };
    let end = upper - start;
    (first, if end < len { end } else { len })
}

/// The partition `[lower, upper)` of the row `index` of `total` rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        rising(starts@),
        index < total,
        forall|i: int| 0 <= i < starts@.len() ==> #[trigger] starts@[i] < total,
    ensures partitions(starts@, total, index, out.0, out.1),
))]
pub fn partition(starts: &[usize], total: usize, index: usize) -> (usize, usize) {
    let started = started(starts, index);
    let lower = if started == 0 { 0 } else { starts[started - 1] };
    let upper = if started < starts.len() { starts[started] } else { total };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int| 0 <= i < starts@.len() implies !(lower < #[trigger] starts@[i] < upper) by {
            if i < started - 1 { assert(starts@[i] <= starts@[started - 1]); }
            if started < i { assert(starts@[started as int] <= starts@[i]); }
        }
    }
    (lower, upper)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_row_lies_in_the_last_run_that_starts_at_it_or_before_it() {
        let starts = [0, 3, 3, 5];
        assert_eq!([0, 2, 3, 4, 5, 9].map(|index| place(&starts, index)), [(0, 0), (0, 2), (2, 0), (2, 1), (3, 0), (3, 4)]);
    }

    #[test]
    fn the_parts_of_the_runs_that_a_span_reaches_are_its_rows() {
        let (starts, lens) = ([0, 3, 3, 5], [3, 0, 2, 4]);
        for lower in 0..9 {
            for upper in lower + 1..=9 {
                let (first, last) = reach(&starts, lower, upper);
                let rows: Vec<usize> = (first..=last).flat_map(|run| {
                    let (from, to) = part(starts[run], lens[run], lower, upper);
                    (from..to).map(move |at| starts[run] + at)
                }).collect();
                assert_eq!(rows, (lower..upper).collect::<Vec<_>>(), "{lower} {upper}");
            }
        }
    }

    #[test]
    fn a_partition_reaches_from_start_to_start() {
        assert_eq!([0, 2, 3, 6].map(|index| partition(&[0, 3, 4], 7, index)), [(0, 3), (0, 3), (3, 4), (4, 7)]);
        assert_eq!(partition(&[], 7, 6), (0, 7));
        let starts = [0, 1, 4, 5];
        for left in 0..8 {
            for right in left..8 {
                let apart = starts.iter().any(|start| (left + 1..=right).contains(start));
                assert_eq!(partition(&starts, 8, left) != partition(&starts, 8, right), apart, "{left} {right}");
            }
        }
    }
}
