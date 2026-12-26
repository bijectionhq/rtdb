//! When the sweep of expired rows comes, waits and starts over, and what a seed of the deadline index does next.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The microseconds from `now` to `at`, which are none once `at` has come and at most `i64::MAX`.
pub(super) open spec fn micros_between(now: int, at: int) -> int {
    if at <= now { 0 } else if at - now > i64::MAX { i64::MAX as int } else { at - now }
}

/// A sweep at `now` finds an entry of `at` due.
pub(super) open spec fn due_at(at: int, now: int) -> bool { at <= now }

/// An entry that is due by the local clock and not by the clock of the keepers, whose time is `through`.
pub(super) open spec fn held_back(next: Option<i64>, through: i64, now: i64) -> bool {
    next is Some && due_at(next->0 as int, now as int) && !due_at(next->0 as int, through as int)
}

/// The least key above `key`.
pub(super) open spec fn next_key(key: Seq<u8>) -> Seq<u8> { key.push(0u8) }

}

/// What an open does with the deadline index that it finds.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Opening {
    /// It covers this incarnation, so its first entry is the next expiry.
    Reads,
    /// It covers nothing, and no table of the head has an expiry.
    Nothing,
    /// The folded entries are written to it first.
    Seeds,
}

/// Whether `deadline` comes before everything that the timer knows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (next is None || deadline < next->0)))]
pub(super) fn comes_first(next: Option<i64>, deadline: i64) -> bool {
    match next {
        Some(next) => deadline < next,
        None => true,
    }
}

/// Only a strictly earlier arm can interrupt the retry pause of the current expiry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == Some(match next { Some(at) => if at <= deadline { at } else { deadline }, None => deadline }),
    out.1 == if next is Some && next->0 <= deadline { retry } else { None },
))]
pub(super) fn arm<R>(next: Option<i64>, retry: Option<R>, deadline: i64) -> (Option<i64>, Option<R>) {
    if comes_first(next, deadline) { (Some(deadline), None) } else { (next, retry) }
}

/// How many microseconds the timer still waits for `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == micros_between(now as int, at as int)))]
pub(super) fn micros_until(now: i64, at: i64) -> u64 {
    if at <= now {
        return 0;
    }
    let left = at as i128 - now as i128;
    if left > i64::MAX as i128 { i64::MAX as u64 } else { left as u64 }
}

/// Whether the expiry at `at` has come.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> due_at(at as int, now as int)))]
pub(super) fn has_come(at: i64, now: i64) -> bool {
    at <= now
}

/// What an open does with an index that covers `covered` in the incarnation `restore` of the head.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Reads <==> covered == Some(restore),
        out is Nothing <==> covered is None && !expires,
        out is Seeds <==> covered != Some(restore) && (covered is Some || expires),
))]
pub(super) fn opening(covered: Option<u64>, restore: u64, expires: bool) -> Opening {
    match covered {
        Some(known) => if known == restore { Opening::Reads } else { Opening::Seeds },
        None => if expires { Opening::Seeds } else { Opening::Nothing },
    }
}

/// Whether an entry is left out because no shown version has its end. `takes_up` is none for a row without a shown version.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> takes_up != Some(true)))]
pub(super) fn has_ended(takes_up: Option<bool>) -> bool {
    match takes_up {
        Some(taken) => !taken,
        None => true,
    }
}

/// Where a walk goes on after `last`. No key lies between the two, so the walk passes over none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == next_key(last@)))]
pub(super) fn behind(last: Vec<u8>) -> Vec<u8> {
    let mut next = last;
    next.push(0);
    next
}

/// Whether the sweep starts over: it went on behind a stuck entry, and nothing due is left there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (due == 0 && stuck)))]
pub(super) fn starts_over(due: usize, stuck: bool) -> bool {
    due == 0 && stuck
}

/// Whether the sweep waits for the clock of the keepers, whose time is `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held_back(next, through, now)))]
pub(super) fn waits_for_keepers(next: Option<i64>, through: i64, now: i64) -> bool {
    match next {
        Some(at) => through < at && at <= now,
        None => false,
    }
}

/// Whether the same page is refused at each try.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!too_large && !over_memory)))]
pub(super) fn is_refused_again(too_large: bool, over_memory: bool) -> bool {
    too_large || over_memory
}

/// Whether the head still names the segment of the seat. `same` is none for a head without a segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same == Some(true)))]
pub(super) fn keeps_seat(same: Option<bool>) -> bool {
    match same {
        Some(same) => same,
        None => false,
    }
}

#[test]
fn only_a_new_earliest_expiry_releases_the_wait() {
    let paused = Some(42u64);
    assert_eq!(arm(None, paused, 1), (Some(1), None));
    assert_eq!(arm(Some(-1), paused, -1), (Some(-1), paused));
    assert_eq!(arm(Some(-1), paused, i64::MAX), (Some(-1), paused));
    assert_eq!(arm(Some(-1), paused, i64::MIN), (Some(i64::MIN), None));
}
