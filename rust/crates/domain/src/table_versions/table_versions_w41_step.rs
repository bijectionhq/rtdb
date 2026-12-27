//! The version that is in force where none was written, and the erasure version that a check observes.
//!
//! `verification/verus/w41_c04_steps` mounts this file, and `rust/crates/domain` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A table that no commit wrote has version 0.
pub(super) open spec fn in_effect(written: Option<u64>) -> u64 {
    match written {
        Some(version) => version,
        None => 0,
    }
}

/// An erasure version that an ancestor can change is not observed.
pub(super) open spec fn observed(complete: bool, version: u64) -> Option<u64> {
    if complete { Some(version) } else { None }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == in_effect(written)))]
pub(super) fn version_in_effect(written: Option<u64>) -> u64 {
    match written {
        Some(version) => version,
        None => 0,
    }
}

/// `complete` says that no ancestor's mask can change the version without a local commit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == observed(complete, version)))]
pub(super) fn observed_erasure(complete: bool, version: u64) -> Option<u64> {
    if complete { Some(version) } else { None }
}
