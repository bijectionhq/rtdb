//! Which stored votes can show that a sealed batch committed.
//!
//! `verification/verus/w41_c04_steps` mounts this file, and `rust/crates/writer` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Votes for the batch that ends at `voted` hold every batch of the segment up to it.
pub(super) open spec fn reaches(voted: u64, sealed: u64) -> bool { sealed <= voted }

/// A proof carries its votes only within a bound of bytes.
pub(super) open spec fn carried(bytes: usize, most: usize) -> bool { bytes <= most }

}

/// Whether votes for the batch that ends at `voted` say anything of the one that ends at `sealed`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == reaches(voted, sealed)))]
pub(super) fn votes_reach(voted: u64, sealed: u64) -> bool {
    voted >= sealed
}

/// Whether votes of `bytes` bytes fit in a proof.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == carried(bytes, most)))]
pub(super) fn votes_fit(bytes: usize, most: usize) -> bool {
    bytes <= most
}
