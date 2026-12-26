//! When the turns of a flush go on, and what a prepared cut or a scanned fork is still held to.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether retention looks for the history that reactions hold. A placed database keeps its lanes elsewhere.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (index && slots && !placed),
))]
pub(super) fn reads_held_history(index: bool, slots: bool, placed: bool) -> bool {
    index && slots && !placed
}

/// Whether the erase ledgers are read for a prepared cut. One that is already overtaken needs no such read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (stands && basis_matches),
))]
pub(super) fn reads_ledgers(stands: bool, basis_matches: bool) -> bool {
    stands && basis_matches
}

/// Whether a head was flushed more often than it may take to get empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> flushes > limit,
))]
pub(super) fn flushes_spent(flushes: usize, limit: usize) -> bool {
    limit < flushes
}

/// Whether the head that a fork was scanned at is still the applied one. Only then does its settlement count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!same_meta || !same_catalog),
))]
pub(super) fn is_scanned_head(same_meta: bool, same_catalog: bool) -> bool {
    same_meta && same_catalog
}
