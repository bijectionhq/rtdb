//! What a carried restore marker must show of its seal, and how deep its commitment path can be.
//!
//! `verification/verus/w41_c05_steps` mounts this file and `rust/crates/log` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the seal can speak for the marker: its segment is well formed, and its batch holds the position of the marker.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> well_formed && holds))]
pub(super) fn covers_marker(well_formed: bool, holds: bool) -> bool {
    well_formed && holds
}

/// The number of sibling hashes that a stored marker declares, unless no commitment tree is that deep.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> count <= 64,
        out matches Some(depth) ==> depth as int == count as int,
))]
pub(super) fn marker_depth(count: u32) -> Option<usize> {
    if count <= 64 { Some(count as usize) } else { None }
}
