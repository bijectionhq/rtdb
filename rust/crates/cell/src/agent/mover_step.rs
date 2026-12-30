//! Writer lookup, pacing, order and report rules for a node that moves its databases away.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// The most bytes to flush first, and of two alike the smaller name.
pub open spec fn precedes(bytes: u64, id: u128, other_bytes: u64, other: u128) -> bool {
    bytes > other_bytes || (bytes == other_bytes && id < other)
}
}

/// A lookup without permission to wake still checks a local demand hold.
/// Its caller needs the seat refusal on a miss, even when that hold used the same kind as an explicit wake.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match wake {
    Some(kind) => out == (kind, not_held),
    None => out == (demand, not_seat),
}))]
pub(super) fn writer_wake_step<W, F>(wake: Option<W>, demand: W, not_held: F, not_seat: F) -> (W, F) {
    match wake {
        Some(kind) => (kind, not_held),
        None => (demand, not_seat),
    }
}

/// The ranked followers that a read may try, and the rotation among them. A single placement keeps its primary and has
/// `tries` candidates in all.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        width == 1 ==> out == (tries, 0u64),
        width != 1 ==> out == (width, ticket),
))]
pub(super) fn follower_window(width: usize, ticket: u64, tries: usize) -> (usize, u64) {
    if width == 1 { (tries, 0) } else { (width, ticket) }
}

/// The databases that a drain starts to move in one second. It always moves some.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= 1, rate >= 1 ==> out == rate, rate == 0 ==> out == 1,
))]
pub(super) fn drain_rate(rate: u32) -> u32 {
    if rate == 0 { 1 } else { rate }
}

/// Whether the candidate at `at` is the last one, which may use all the time that is left.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (at + 1 == candidates),
))]
pub(super) fn last_candidate(at: usize, candidates: usize) -> bool {
    candidates > 0 && at == candidates - 1
}

/// A retry delay in the range of the timer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if millis <= u32::MAX as u128 { millis as int } else { u32::MAX as int },
))]
pub(super) fn retry_millis(millis: u128) -> u32 {
    if millis <= u32::MAX as u128 { millis as u32 } else { u32::MAX }
}

/// Whether one more question may start beside those that run.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (running + 1 <= most),
))]
pub(super) fn has_room(running: usize, most: usize) -> bool {
    running < most
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> precedes(bytes, id, other_bytes, other),
))]
pub(super) fn moves_before(bytes: u64, id: u128, other_bytes: u64, other: u128) -> bool {
    bytes > other_bytes || (bytes == other_bytes && id < other)
}

/// Why a drain left a database: 0 a quarantine holds it, 1 this node still serves it, 2 this node fenced it and nobody
/// confirmed that it took it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == 0 <==> quarantined,
        out == 1 <==> (!quarantined && held),
        out == 2 <==> (!quarantined && !held),
))]
pub(super) fn left_why(quarantined: bool, held: bool) -> u8 {
    if quarantined {
        0
    } else if held {
        1
    } else {
        2
    }
}
