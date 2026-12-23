//! What a served claim names for a position that is about to be released to readers.
//!
//! `verification/verus/served_claim` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub(super) enum Standing {
    /// The position lies on a sealed predecessor of the observed segment, which needs no claim.
    Sealed,
    /// The claim names the observed segment.
    Observed,
    /// Another segment may hold the position. It is not released.
    Ambiguous,
}

/// A position that was read while the seat stood on the segment that begins at `base`. `stands` says that the seat still
/// stands there, and `rolled_end` is the recorded end of that segment if the seat rolled off it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Sealed <==> position < base,
        out is Observed <==> position >= base && (stands || (rolled_end matches Some(end) && position <= end)),
))]
pub(super) fn after_read(position: u64, base: u64, stands: bool, rolled_end: Option<u64>) -> Standing {
    if position < base { return Standing::Sealed; }
    let held = match rolled_end {
        Some(end) => position <= end,
        None => false,
    };
    if stands || held { Standing::Observed } else { Standing::Ambiguous }
}

/// A position of an append that a quorum acknowledged through `end` on the segment that begins at `base`. The append says
/// nothing of a later position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ambiguous <==> position > end,
        out is Observed <==> base <= position <= end,
))]
pub(super) fn after_append(position: u64, base: u64, end: u64) -> Standing {
    if position > end {
        Standing::Ambiguous
    } else if position < base {
        Standing::Sealed
    } else {
        Standing::Observed
    }
}
