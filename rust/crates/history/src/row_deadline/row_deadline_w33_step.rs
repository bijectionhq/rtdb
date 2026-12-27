//! Which slots of a row an edit may name, and the marker that a restored slot keeps.
//!
//! `verification/verus/w33_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The marker under which a slot stands after a restore: its own, if an earlier restore had rekeyed it.
pub(super) open spec fn marked(own: Option<u64>, restore_at: u64) -> u64 {
    match own { Some(marker) => marker, None => restore_at }
}

}

/// Whether an application may edit the slot of a role. The slot of a reaction is no deadline of the row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> valid_role && !reaction))]
pub(super) fn is_editable(valid_role: bool, reaction: bool) -> bool {
    valid_role && !reaction
}

/// Whether a row that has `held` slots takes no other.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> held < limit))]
pub(super) fn is_full(held: usize, limit: usize) -> bool {
    held >= limit
}

/// The marker that a slot keeps after the restore at `restore_at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == marked(own, restore_at)))]
pub(super) fn kept_marker(own: Option<u64>, restore_at: u64) -> u64 {
    match own {
        Some(marker) => marker,
        None => restore_at,
    }
}
