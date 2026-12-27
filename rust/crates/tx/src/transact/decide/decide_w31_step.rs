//! Which errors of a judgment are answers, and which arm a request takes.
//!
//! `verification/verus/w31_c08_steps` mounts this file and `rust/crates/tx` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether an error leaves the request undecided, so that no receipt records it: the reads were short, a protected row
/// could not be read, or the basis is not known here.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> needs_reads || unknown_basis || unreadable))]
pub(super) fn is_undecided(needs_reads: bool, unreadable: bool, unknown_basis: bool) -> bool {
    needs_reads || unknown_basis || unreadable
}

/// Whether the request takes its first arm: no guard failed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> failed == 0))]
pub(super) fn takes_then(failed: usize) -> bool {
    failed == 0
}
