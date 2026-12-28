//! How far a wall clock is from a round of trusted time, and the latest instant that has passed for certain.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The certain distance of the wall clock from the round. It is zero where the round explains the reading.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct WallError {
    pub(crate) behind_us: i64,
    pub(crate) ahead_us: i64,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn measured(at: int, local: int) -> int {
    if at <= local { 0 } else if at - local > i64::MAX { i64::MAX as int } else { at - local }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == measured(at as int, local as int)))]
fn distance(at: i64, local: i64) -> i64 {
    if at <= local { return 0; }
    match at.checked_sub(local) { Some(gap) => gap, None => i64::MAX }
}

/// The wall clock read `before` when the round began and `after` when it ended. The time was at least `lower` at the end of
/// the round, and at most `upper` at its start.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.behind_us == measured(lower as int, after as int),
        out.ahead_us == measured(before as int, upper as int),
))]
pub(crate) fn wall_error(before: i64, after: i64, lower: i64, upper: i64) -> WallError {
    WallError { behind_us: distance(lower, after), ahead_us: distance(before, upper) }
}

/// Rounds can end out of order, and an earlier one never takes back what a later one proved.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match held { Some(held) if held > lower => held, _ => lower },
))]
pub(crate) fn raised(held: Option<i64>, lower: i64) -> i64 {
    match held {
        Some(held) => if held > lower { held } else { lower },
        None => lower,
    }
}
