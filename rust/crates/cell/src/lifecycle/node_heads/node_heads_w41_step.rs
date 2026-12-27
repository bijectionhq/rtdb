//! Whether a head still stands where a seal expects it.
//!
//! `verification/verus/w41_c07_steps` mounts this file and `rust/crates/cell` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A seal is admitted over one version of the head, and over no later one.
pub(super) open spec fn stands(found: u64, expected: u64) -> bool { found == expected }

}

/// Whether the head that was read is the one that the order of a restore was admitted over.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> stands(found, expected)))]
pub(super) fn stands_at(found: u64, expected: u64) -> bool {
    found == expected
}
