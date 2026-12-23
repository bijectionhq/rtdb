//! What a terminal seal compares before it ends a database in favour of its successor or of its split children.
//!
//! The Verus area `terminal_step` proves every comparison.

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

/// Whether a split may end a parked parent whose children fork it at `cut`, a version that the parent has applied.
/// `head` is the newest version applied, and `decided` the newest one that anything but RTDB's own expiry sweeps can have
/// decided. RTDB sweeps expired rows and publishes the park after the cut, so the head may be past it. A decision past the
/// cut is in no child, and an unknown one ([`None`]) may be.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (decided is Some && decided->0 <= cut && cut <= head),
))]
pub(crate) fn ends_past_cut(decided: Option<u64>, cut: u64, head: u64) -> bool {
    match decided {
        Some(decided) => decided <= cut && cut <= head,
        None => false,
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
    fn a_split_ends_its_parent_past_the_cut_only_while_nothing_later_was_decided() {
        assert!(ends_past_cut(Some(47), 47, 47), "at the cut");
        assert!(ends_past_cut(Some(47), 47, 52), "swept and parked after the cut");
        assert!(ends_past_cut(Some(40), 47, 52), "a cut that itself decided nothing");
        assert!(!ends_past_cut(Some(48), 47, 52), "a later write is in no child");
        assert!(!ends_past_cut(Some(40), 47, 46), "a cut that the parent never reached");
        assert!(!ends_past_cut(None, 47, 47), "a head that does not say is no proof");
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
