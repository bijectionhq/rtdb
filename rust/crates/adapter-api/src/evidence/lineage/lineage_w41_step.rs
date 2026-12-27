//! When a shown marker counts as a restore of a database, and where a shown chain of them claims to end.
//!
//! `verification/verus/w41_c09_steps` mounts this file and `rust/crates/adapter-api` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a shown chain of restores claims to end.
#[derive(Clone, Copy)]
pub(super) enum Claim {
    /// The last one shown is the first after the birth.
    Birth,
    /// The server showed none below this version.
    Floor(u64),
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn claimed(floor: Option<u64>) -> Claim {
    match floor { Some(version) => Claim::Floor(version), None => Claim::Birth }
}

}

/// What the floor of a shown chain claims. A floor of zero is still a floor, and not the birth.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == claimed(floor)))]
pub(super) fn claim_of(floor: Option<u64>) -> Claim {
    match floor {
        Some(version) => Claim::Floor(version),
        None => Claim::Birth,
    }
}

/// Whether an opened marker is a restore of the database: the signed digest commits to its plaintext, and its anchor admits it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!committed || !anchored)))]
pub(super) fn is_restore(committed: bool, anchored: bool) -> bool {
    committed && anchored
}
