//! What the acts on a database do about a writer that they let go.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a held seat is asked for the incident of its writer. `handed_off` says so of a seat that is held, and only a
/// seat that let its writer go has one to tell.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> handed_off == Some(true),
))]
pub(super) fn asks_report(handed_off: Option<bool>) -> bool {
    match handed_off { Some(handed_off) => handed_off, None => false }
}

/// Discard the log position while keeping the revision paired with its standing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (head.0, head.2),
))]
pub(super) fn without_position<S>(head: (u64, u64, S)) -> (u64, S) {
    (head.0, head.2)
}
