//! Where the catalog and the masking of a birth stand, and whether a filtered birth keeps what its parent owes.
//!
//! `verification/verus/w40_c04_steps` mounts this file and `rust/crates/fold-persisted` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A catalog that was projected for the child is the child's own and stands where its log begins.
pub(super) open spec fn placed(filtered: bool, shared: bool, at: u64) -> u64 {
    if filtered || shared { 0 } else { at }
}

/// `own` is the mark of a root that the database cut itself. A birth stands before every record.
pub(super) open spec fn masked(own: Option<u64>) -> u64 {
    match own {
        Some(position) => position,
        None => 0,
    }
}

}

/// The position that the catalog of a child is named at, where `at` is the position of its parent.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == placed(filtered, shared, at)))]
pub(super) fn catalog_place(filtered: bool, shared: bool, at: u64) -> u64 {
    if filtered || shared { 0 } else { at }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == masked(own)))]
pub(super) fn last_masked(own: Option<u64>) -> u64 {
    match own {
        Some(position) => position,
        None => 0,
    }
}

/// Whether a birth hands on the erases that its parent owes. `same` compares them with those in the parent's checkpoint, and is
/// absent for a birth that embeds none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> same == Some(false)))]
pub(super) fn keeps_owed(same: Option<bool>) -> bool {
    match same {
        Some(same) => same,
        None => true,
    }
}
