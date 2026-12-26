//! The cut at which every stored mask of a series block is seen.
//!
//! `verification/verus/w22_c02_steps` mounts this file and `rust/crates/fold-persisted` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A mask is seen from the version that made it on.
pub open spec fn sees(cut: u64, mask: u64) -> bool { mask <= cut }

}

/// The cut that sees every mask, for the question whether a row was ever retracted.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures forall|mask: u64| #[trigger] sees(out, mask)))]
pub(super) fn last_cut() -> u64 {
    u64::MAX
}
