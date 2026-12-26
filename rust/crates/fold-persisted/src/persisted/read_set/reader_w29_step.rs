//! How a read of selected ids counts the versions that it went through.
//!
//! `verification/verus/w29_c15_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// A count that stays at the greatest number once it gets there.
pub open spec fn capped(count: int) -> int {
    if count > u64::MAX { u64::MAX as int } else { count }
}
}

/// The versions gone through so far, with those of one more page.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(total + page)))]
pub(super) fn add_versions(total: u64, page: u64) -> u64 {
    if page <= u64::MAX - total { total + page } else { u64::MAX }
}
