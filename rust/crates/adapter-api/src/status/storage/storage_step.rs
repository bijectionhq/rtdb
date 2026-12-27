//! Whether a refusal on the wire says that nothing was applied.
//!
//! `verification/verus/w37_c08_steps` mounts this file and `rust/crates/adapter-api` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Only the one number that says so. Every other one, also one of a later build, leaves the outcome unknown.
pub(super) open spec fn unapplied(effect: i32, not_applied: i32) -> bool {
    effect == not_applied
}

}

/// `not_applied` is the wire number of the effect that leaves nothing behind.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == unapplied(effect, not_applied)))]
pub(super) fn is_unapplied(effect: i32, not_applied: i32) -> bool {
    effect == not_applied
}
