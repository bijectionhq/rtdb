//! Where a changed answer is told to have changed, and which rows a clock of its summary reads.
//!
//! `verification/verus/w33_c05_steps` mounts this file and `rust/crates/tx` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The rows from which the clock of a summary starts.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ClockRows {
    /// The rows as they stood at the cut of the witness.
    Stood,
    /// The rows that end after it.
    Ending,
    Nothing,
}

/// An observed write or reaching the first expiry requires a comparison at the ordering clock.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!changed && match expiry { None => true, Some(end) => now < end }),
))]
pub(super) fn before_expiry(changed: bool, expiry: Option<i64>, now: i64) -> bool {
    if changed { return false; }
    match expiry { None => true, Some(end) => now < end }
}

/// Sections of a registry table do not invalidate the data table's generation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (data && witnessed != current),
))]
pub(super) fn redefined(data: bool, witnessed: u64, current: u64) -> bool {
    data && witnessed != current
}

/// The version that a change is told at, or `None` where nothing changed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> changed, out matches Some(told) ==> told == at,
))]
pub(super) fn changed_at(changed: bool, at: u64) -> Option<u64> {
    if changed { Some(at) } else { None }
}

/// Which rows a summary's clock reads. A total over a `moving` valid time can lose any row, and another one only a row that `expires`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Stood <==> moving,
        out is Nothing <==> !moving && !expires,
))]
pub(super) fn clock_rows(moving: bool, expires: bool) -> ClockRows {
    if moving {
        ClockRows::Stood
    } else if expires {
        ClockRows::Ending
    } else {
        ClockRows::Nothing
    }
}
