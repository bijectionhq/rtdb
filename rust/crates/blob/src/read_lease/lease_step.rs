//! How much time the cutoffs of a read lease leave, and which of them ends first.
//!
//! `verification/verus/w20_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The microseconds from `now` to `deadline`, none once it has passed.
pub(crate) open spec fn left(deadline: i64, now: i64) -> int {
    if now < deadline { deadline - now } else { 0 }
}

pub(crate) open spec fn sooner(one: i64, other: i64) -> i64 {
    if one <= other { one } else { other }
}

/// Where a window that opens at `from` ends.
pub(crate) open spec fn end(from: u128, window: u128) -> int {
    if from + window <= u128::MAX { from + window } else { u128::MAX as int }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == left(deadline, now)))]
pub(crate) fn micros_left(deadline: i64, now: i64) -> u64 {
    if now < deadline { (deadline as i128 - now as i128) as u64 } else { 0 }
}

/// The earlier of two deadlines on one clock.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == sooner(held, other)))]
pub(crate) fn nearer(held: i64, other: i64) -> i64 {
    if held <= other { held } else { other }
}

/// The joined deadline of two cutoffs. Readings of two clocks have no order, so their deadlines never join.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if same_clock { Some(sooner(held, other)) } else { None },
))]
pub(crate) fn joined_deadline(same_clock: bool, held: i64, other: i64) -> Option<i64> {
    if same_clock { Some(nearer(held, other)) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == end(from, window)))]
pub(crate) fn window_end(from: u128, window: u128) -> u128 {
    if window <= u128::MAX - from { from + window } else { u128::MAX }
}

/// The end of the window on the count that a host suspend does not stop, where the clock had one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match counted {
        Some(from) => out matches Some(at) && at == end(from, window),
        None => out is None,
    },
))]
#[allow(clippy::manual_map)] // The contract needs the explicit match.
pub(crate) fn counted_end(counted: Option<u128>, window: u128) -> Option<u128> {
    match counted {
        Some(from) => Some(window_end(from, window)),
        None => None,
    }
}

/// Whether the next cutoff takes the place of the held one. Of two that end together, the first stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> next < held))]
pub(crate) fn ends_sooner(next: u128, held: u128) -> bool {
    next < held
}
