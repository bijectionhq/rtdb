//! Whether a charge stays below the temporary cap of a speculative step.
//!
//! `verification/verus/w41_c09_steps` mounts this file and `rust/crates/budget` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// What is charged and the `bytes` more do not pass the ceiling, if there is one.
pub(super) open spec fn stays_within(charged: u64, bytes: u64, ceiling: Option<u64>) -> bool {
    match ceiling { Some(most) => charged + bytes <= most, None => true }
}

}

/// Whether `bytes` more may be charged. A sum past `u64` passes every ceiling, and no ceiling refuses nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stays_within(charged, bytes, ceiling)))]
pub(super) fn is_within(charged: u64, bytes: u64, ceiling: Option<u64>) -> bool {
    match ceiling {
        Some(most) => charged <= most && bytes <= most - charged,
        None => true,
    }
}
