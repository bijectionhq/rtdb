//! How a scan of the member advertisements bounds a page and shares its reads.
//!
//! `verification/verus/w41_c05_steps` mounts this file and `rust/crates/cell-registers` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a probe was given more keys than it asked for. It keeps what it asked for and tells that names are missing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> probe && keys > limit))]
pub(super) fn overfills(probe: bool, keys: usize, limit: usize) -> bool {
    probe && keys > limit
}

/// Whether the next read is of a member that was known before the listing. Those take at most half of the reads first, so
/// neither they nor the listed ones wait for all of the others.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> known_reads < reads / 2))]
pub(super) fn known_is_next(known_reads: usize, reads: usize) -> bool {
    known_reads < reads / 2
}
