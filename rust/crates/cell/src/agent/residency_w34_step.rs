//! The counts and signed times that a node plans its visits with.
//!
//! `verification/verus/w34_c09_steps` mounts this file and `rust/crates/cell` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The number of `places` as the pause counts it. More places than it can count are the most that it can.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        places <= u32::MAX ==> out == places,
        places > u32::MAX ==> out == u32::MAX,
))]
pub(super) fn place_count(places: usize) -> u32 {
    if places <= u32::MAX as usize { places as u32 } else { u32::MAX }
}

/// The nanoseconds of a pause. A longer pause than they can tell is the longest one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        nanos <= u64::MAX ==> out == nanos,
        nanos > u64::MAX ==> out == u64::MAX,
))]
pub(super) fn pause_nanos(nanos: u128) -> u64 {
    if nanos <= u64::MAX as u128 { nanos as u64 } else { u64::MAX }
}

/// A time seen from now: `ahead` if it is still to come, and otherwise as far below zero as it is `behind`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        ahead matches Some(left) ==> out == left,
        ahead is None && behind >= 0 ==> out == -behind,
        ahead is None ==> out <= 0,
))]
pub(super) fn signed_nanos(ahead: Option<i64>, behind: i64) -> i64 {
    match ahead {
        Some(left) => left,
        None => if behind >= 0 { -behind } else { 0 },
    }
}
