//! What a terminal seal compares before it ends a database in favour of its successor.
//!
//! The Verus area `terminal_step` proves both comparisons.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the order expects the time that the cut has. A cut without a time meets only an order that expects none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (expected == recorded)))]
pub(crate) fn expected_time_holds(expected: Option<i64>, recorded: Option<i64>) -> bool {
    match (expected, recorded) {
        (None, None) => true,
        (Some(expected), Some(recorded)) => expected == recorded,
        (_, _) => false,
    }
}

/// Whether a fork at `at`, read as of `as_of` when its cut was a time, holds everything up to the cut that the order names.
/// A fork as of a time before that cut's own misses what the cut recorded last.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (at == expected && !(as_of is Some && time is Some && as_of->0 < time->0)),
))]
pub(crate) fn forks_at(at: u64, as_of: Option<i64>, expected: u64, time: Option<i64>) -> bool {
    at == expected && match (as_of, time) {
        (Some(as_of), Some(time)) => as_of >= time,
        (_, _) => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_expected_time_holds_only_when_it_is_the_time_read_absence_included() {
        assert!(expected_time_holds(None, None), "a cut at which no batch assigned a time expects none");
        assert!(expected_time_holds(Some(700), Some(700)));
        assert!(!expected_time_holds(Some(700), None), "a time where none was assigned");
        assert!(!expected_time_holds(None, Some(700)), "no time where one was assigned");
        assert!(!expected_time_holds(Some(700), Some(701)));
    }

    #[test]
    fn a_successor_passes_only_as_a_fork_at_the_expected_cut() {
        assert!(forks_at(47, None, 47, Some(700)));
        assert!(forks_at(47, Some(700), 47, Some(700)), "as of the expected head's own time");
        assert!(!forks_at(47, Some(699), 47, Some(700)), "as of a time before it");
        assert!(!forks_at(7, None, 47, Some(700)), "the physical terminal LSN cannot stand in for the selected version");
        assert!(!forks_at(49, None, 47, Some(700)), "a later fork");
        assert!(forks_at(47, Some(1), 47, None), "no batch time for an as-of cut to miss");
    }
}
