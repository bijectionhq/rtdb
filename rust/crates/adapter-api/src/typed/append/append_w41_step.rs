//! The place of a mutation in an append, and whether a condition states anything.
//!
//! `verification/verus/w41_c03_steps` mounts this file, and `rust/crates/adapter-api` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The index of the mutation after the one at `index`. A guard has none, so it is not counted.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    index < u32::MAX ==> out == index + 1,
    index == u32::MAX ==> out == u32::MAX,
))]
pub(super) fn following(index: u32) -> u32 {
    if index < u32::MAX { index + 1 } else { u32::MAX }
}

/// Whether a condition of `members` states anything. An empty one would hold of every database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> members != 0))]
pub(super) fn states_any(members: usize) -> bool {
    members > 0
}
