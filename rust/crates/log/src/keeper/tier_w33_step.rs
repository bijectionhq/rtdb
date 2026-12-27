//! What a tier accepts of its configuration, and which scope is its own.
//!
//! `verification/verus/w33_c10_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a call of the keepers ends within the longest time that a tier accepts. Both count nanoseconds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> call <= longest))]
pub(super) fn call_ends_in_time(call: u128, longest: u128) -> bool {
    call <= longest
}

/// Whether a scope is the one of the tier. The same pool name in another cell is another scope.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !cell || !pool))]
pub(super) fn is_own_scope(cell: bool, pool: bool) -> bool {
    cell && pool
}
