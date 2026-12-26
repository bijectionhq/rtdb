//! Which head a local write cut may be taken from.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Only the seat resolves a write against its own committed head. A followed replica and a cut view hold none to offer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(head) ==> seat && committed == Some(head),
        out is None ==> !seat || committed is None,
))]
pub(super) fn local_head<H>(seat: bool, committed: Option<H>) -> Option<H> {
    if seat { committed } else { None }
}
