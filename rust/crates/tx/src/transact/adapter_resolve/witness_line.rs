//! What ends a witnessed answer first, from the parts that observed it up to one judged version.
//!
//! A part tells changes that end the answer whatever they wrote, and commits that the matcher of the answer still has to
//! judge. A commit at or after the first such change is not judged, since the answer has ended by then.
//! `verification/verus/witness_line` mounts this file.

#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A known position of `changes` that the judged version covers.
pub(super) open spec fn told(changes: Seq<Option<u64>>, through: u64, at: u64) -> bool {
    at <= through && changes.contains(Some(at))
}

/// `out` is the least position that `changes` tells, and none where they tell none.
pub(super) open spec fn first_told(changes: Seq<Option<u64>>, through: u64, out: Option<u64>) -> bool {
    match out {
        Some(first) => told(changes, through, first) && forall|at: u64| #[trigger] told(changes, through, at) ==> first <= at,
        None => forall|at: u64| !(#[trigger] told(changes, through, at)),
    }
}

/// The answer has not ended when the commit at `at` is judged.
pub(super) open spec fn open_at(at: u64, change: Option<u64>, through: u64) -> bool {
    at <= through && (change matches Some(first) ==> at < first)
}

} // verus!

/// The first of `changes` that the judged version covers. A part that saw no change tells none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures first_told(changes@, through, out)))]
pub(super) fn first_change(changes: &[Option<u64>], through: u64) -> Option<u64> {
    let mut first = None;
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= changes@.len(),
            first matches Some(least) ==> told(changes@, through, least),
            forall|j: int| #![trigger changes@[j]] 0 <= j < i ==> (changes@[j] matches Some(at)
                ==> at <= through ==> (first matches Some(least) && least <= at)),
        decreases changes@.len() - i,
    ))]
    while i < changes.len() {
        if let Some(at) = changes[i] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(changes@[i as int] == Some(at)); }
            if at <= through {
                first = earliest(first, Some(at));
            }
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|at: u64| #[trigger] told(changes@, through, at) implies (first matches Some(least) && least <= at) by {
            let j = choose|j: int| 0 <= j < changes@.len() && changes@[j] == Some(at);
            assert(changes@[j] == Some(at));
        }
    }
    first
}

/// Whether the commit at `at` is still judged, where `change` ends the answer whatever it wrote.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == open_at(at, change, through)))]
pub(super) fn is_judged(at: u64, change: Option<u64>, through: u64) -> bool {
    match change {
        Some(first) => at < first && at <= through,
        None => at <= through,
    }
}

/// The earlier of two positions, where either is known.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> left is None && right is None,
        out is Some ==> out == left || out == right,
        out matches Some(at) ==> (left matches Some(other) ==> at <= other) && (right matches Some(other) ==> at <= other),
))]
pub(super) fn earliest(left: Option<u64>, right: Option<u64>) -> Option<u64> {
    match (left, right) {
        (Some(one), Some(other)) => Some(if one <= other { one } else { other }),
        (Some(one), None) => Some(one),
        (None, other) => other,
    }
}

/// Where a guard at `time` finds the witnessed answer ended: at its first change, or at the judged version where a row that it
/// read has expired by then. None says that the answer still holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> change is None && (expiry matches Some(at) ==> time < at),
        change is Some ==> out == change,
        change is None && out is Some ==> out == Some(through),
))]
pub(super) fn ended(change: Option<u64>, expiry: Option<i64>, time: i64, through: u64) -> Option<u64> {
    match (change, expiry) {
        (Some(at), _) => Some(at),
        (None, Some(at)) if at <= time => Some(through),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_change_past_the_judged_version_ends_nothing_there() {
        assert_eq!(first_change(&[Some(9), None, Some(5), Some(7)], 8), Some(5));
        assert_eq!(first_change(&[Some(9), None], 8), None);
        assert!(is_judged(4, Some(5), 8) && !is_judged(5, Some(5), 8) && !is_judged(9, None, 8));
        assert_eq!(earliest(Some(4), Some(5)), Some(4));
        assert_eq!((earliest(None, Some(5)), earliest(None, None)), (Some(5), None));
    }

    #[test]
    fn a_row_that_expires_at_the_time_of_the_guard_ends_the_answer_there() {
        assert_eq!(ended(None, Some(10), 10, 8), Some(8));
        assert_eq!(ended(None, Some(11), 10, 8), None);
        assert_eq!(ended(Some(3), Some(1), 10, 8), Some(3));
    }
}
