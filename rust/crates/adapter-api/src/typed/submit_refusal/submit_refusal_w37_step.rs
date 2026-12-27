//! What the fields of a refusal on the wire say together, before the refusal is built from them.
//!
//! `verification/verus/w37_c01_steps` mounts this file and `rust/crates/adapter-api` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The index of an operation, a guard or a reference from its ordinal on the wire.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == ordinal as int))]
pub(super) fn index(ordinal: u32) -> usize {
    ordinal as usize
}

/// Whether a capacity refusal is about a full pin register, which is no bound of a submission.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (class == 0 && unaccounted)))]
pub(super) fn is_pin_register(class: i32, unaccounted: bool) -> bool {
    class != 0 || !unaccounted
}
