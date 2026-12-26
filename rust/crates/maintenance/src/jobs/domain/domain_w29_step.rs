//! What a failed index section records, which form a run has, and when a removal is judged by its measured rate.
//!
//! `verification/verus/w29_c04_steps` mounts this file and `rust/crates/maintenance` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the marker of a failed section says.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Marker {
    /// The row that no build takes.
    Row,
    /// Only the reason why the section waits.
    Reason,
    /// Nothing is recorded, and the failure is the answer.
    Nothing,
}

/// A coverage answer tells of the marker of a hot run only, so a `cold` run records no failure that can pass.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Row <==> lasts,
        out is Reason <==> !lasts && waits && !cold,
        out is Nothing <==> !lasts && (!waits || cold),
))]
pub(super) fn failure_marker(lasts: bool, waits: bool, cold: bool) -> Marker {
    if lasts {
        Marker::Row
    } else if waits && !cold {
        Marker::Reason
    } else {
        Marker::Nothing
    }
}

/// Only a historical run above level 0 has the form that the archive keeps.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> historical && level > 0))]
pub(super) fn is_settled_history(historical: bool, level: u32) -> bool {
    historical && level >= 1
}

/// Without a witnessed time the scan names files that are not due, and with an unread table it misses some. Neither says at
/// what rate the removal goes on.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> witnessed && unread == 0))]
pub(super) fn judges_rate(witnessed: bool, unread: usize) -> bool {
    witnessed && unread == 0
}
