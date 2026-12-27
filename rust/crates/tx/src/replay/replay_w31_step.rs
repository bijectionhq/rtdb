//! When a trim moves the floor of a replay, and what the first cut of a child builds on.
//!
//! `verification/verus/w31_c08_steps` mounts this file and `rust/crates/tx` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a scan that begins at `floor` lets records of the held prefix go.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held < floor))]
pub(super) fn raises_floor(held: u64, floor: u64) -> bool {
    floor > held
}

/// Whether the first cut writes its pages over the catalog of the parent, since the child has no root of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !has_root && has_fork))]
pub(super) fn inherits_base(has_root: bool, has_fork: bool) -> bool {
    !has_root && has_fork
}
