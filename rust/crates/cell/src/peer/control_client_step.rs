//! What a pool still has to ask Control for, and what it may say when no answer came.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether Control waits for these bounds already. `covers` is none where no statement stands or none can be read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> covers == Some(true)))]
pub(super) fn is_registered(covers: Option<bool>) -> bool {
    match covers {
        Some(covers) => covers,
        None => false,
    }
}

/// Whether Control knows a floor at `lo` already. `told` is the last floor that it answered, and whether the policy that was
/// told with it covers this one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (told matches Some(last) && lo <= last.0 && last.1),
))]
pub(super) fn is_reported(told: Option<(i64, bool)>, lo: i64) -> bool {
    match told {
        Some((last, covers)) => lo <= last && covers,
        None => false,
    }
}

/// Whether a step that deleted so many births left none behind. A step without a limit deletes all of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> limit > 0 && deleted >= limit))]
pub(super) fn is_drained(limit: u32, deleted: u64) -> bool {
    limit == 0 || deleted < limit as u64
}

/// Whether the request may have been carried out where the node has no answer: an earlier process stayed silent, or this one
/// was asked and the time ended first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !doubted && !in_flight))]
pub(super) fn may_have_acted(doubted: bool, in_flight: bool) -> bool {
    doubted || in_flight
}
