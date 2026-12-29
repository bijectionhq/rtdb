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
