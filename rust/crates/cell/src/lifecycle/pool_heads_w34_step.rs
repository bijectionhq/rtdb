//! Which heads take no mark of a Drop.
//!
//! `verification/verus/w34_c09_steps` mounts this file and `rust/crates/cell` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a judged Drop leaves no mark on its head: a quarantined head takes no Resume, and one that `only_ends` has no version
/// left for a mark.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> !quarantined && !only_ends,
))]
pub(super) fn takes_no_mark(quarantined: bool, only_ends: bool) -> bool {
    quarantined || only_ends
}
