//! What the acts on a database do about a writer that they let go.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Which writer a fence for a move may end.
#[derive(Clone, Copy)]
pub(super) enum Fence {
    /// Whichever writer is held.
    Held,
    /// One tenure, whose records this node reads.
    Tenure,
    /// One tenure, whose records this node cannot read.
    Unread,
}

/// Whether the writer finishes its erase and confirms the end of its log before the fence. Both read records.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> fence is Unread,
))]
pub(super) fn settles_first(fence: Fence) -> bool {
    match fence {
        Fence::Held | Fence::Tenure => true,
        Fence::Unread => false,
    }
}

/// Whether a held seat is asked for the equivocation of its writer. `handed_off` says so of a seat that is held, and only a
/// seat that let its writer go has one to tell.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> handed_off == Some(true),
))]
pub(super) fn asks_report(handed_off: Option<bool>) -> bool {
    match handed_off { Some(handed_off) => handed_off, None => false }
}
