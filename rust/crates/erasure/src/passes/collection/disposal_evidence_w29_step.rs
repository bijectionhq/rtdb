//! Whether the stored records of one disposal agree, and which members of a family are placed already.
//!
//! `verification/verus/w29_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether two tombstones are of one admission.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!same_ending || !same_parent)))]
pub(super) fn same_admission(same_ending: bool, same_parent: bool) -> bool {
    same_ending && same_parent
}

/// Whether the final retirement agrees with an ending. `None` says that no retirement is stored, which contradicts nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> same_ending == Some(false)))]
pub(super) fn retirement_agrees(same_ending: Option<bool>) -> bool {
    match same_ending {
        Some(same) => same,
        None => true,
    }
}

/// Whether the walk down the registers placed a member already, among those that ended or among those that live.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!ended && !living)))]
pub(super) fn is_placed(ended: bool, living: bool) -> bool {
    ended || living
}
