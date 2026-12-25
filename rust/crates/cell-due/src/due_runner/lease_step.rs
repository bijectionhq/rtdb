//! How much of a claim its holder leaves unused.
//!
//! The next node takes a claimed item by its own wall clock, which can be ahead of the holder's. So the holder stops before the
//! end of the claim. `verification/verus/due_lease` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The part of a claim of `ceiling` that its holder does not use, where two clocks lie at most `apart` from each other.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= apart, out >= ceiling / 2, out == apart || out == ceiling / 2,
))]
pub(super) fn unused(ceiling: u64, apart: u64) -> u64 {
    let half = ceiling / 2;
    if half < apart { apart } else { half }
}

/// Whether the wall clock says that a claim which ends at `at` is spent for its holder.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (at <= now + unused)))]
pub(super) fn spent(at: i64, now: i64, unused: i64) -> bool {
    at as i128 <= now as i128 + unused as i128
}

#[test]
fn a_holder_stops_before_a_faster_clock_can_take_its_claim() {
    assert_eq!([unused(60, 2), unused(60, 45), unused(0, 0)], [30, 45, 0]);
    assert!(spent(100, 70, 30) && !spent(101, 70, 30) && spent(i64::MIN, 0, i64::MAX));
}
