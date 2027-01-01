//! Which link an overlay repair takes for the one of an erase, and when a pass leaves a landing to be judged later.
//!
//! `verification/verus/w31_c05_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a link is one that an erase puts on a metadata file, which has one page. No erase stands at position zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> page > 0 || erase == 0))]
pub(super) fn links_metadata(page: u32, erase: u64) -> bool {
    page == 0 && erase > 0
}

/// Whether a pass that no witness judged has a landing of its own to record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> punctured == 0))]
pub(super) fn records_landing(punctured: usize) -> bool {
    punctured > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> !same_scope || page != 0 || segment == 0 || !source_owned || !target_owned,
))]
pub(super) fn repair_publisher(same_scope: bool, page: u32, segment: u64, source_owned: bool, target_owned: bool) -> bool {
    same_scope && links_metadata(page, segment) && source_owned && target_owned
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> rings == 0))]
pub(super) fn checks_archive(rings: usize) -> bool {
    rings > 0
}
