//! The sum of one counter over the key homes of a process.
//!
//! `verification/verus/w41_c05_steps` mounts this file and `rust/crates/host` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A sum that stays at the largest count instead of wrapping.
pub(super) open spec fn capped(total: int, more: int) -> int {
    if total + more <= u64::MAX { total + more } else { u64::MAX as int }
}

}

/// The count of one more key home, added to those before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(total as int, more as int)))]
pub(super) fn added(total: u64, more: u64) -> u64 {
    if more <= u64::MAX - total { total + more } else { u64::MAX }
}
