//! Which place a cursor of armed deadlines names, and whether an arm marks the claim that it meets.
//!
//! `verification/verus/w34_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a cursor names a place in the time index of a shard: a part of a key after the prefix, in a pool that a key can name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (suffix == 0 || !pool)))]
pub(super) fn names_position(suffix: usize, pool: bool) -> bool {
    suffix != 0 && pool
}

/// Whether an arm marks the claim on the item that it meets. `rearmed` says of a claim whether an earlier arm marked it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> rearmed == Some(false)))]
pub(super) fn marks_claim(rearmed: Option<bool>) -> bool {
    match rearmed {
        Some(marked) => !marked,
        None => false,
    }
}
