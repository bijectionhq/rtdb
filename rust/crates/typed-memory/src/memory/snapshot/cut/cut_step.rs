//! Decisions about the edit that takes one retained snapshot to the next.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (gone == 0 && put == 0)))]
// lean-link: memory_cut = RTDB.Recovery.MemoryCut.emptyEdit
pub(super) fn empty_edit(gone: usize, put: usize) -> bool {
    gone == 0 && put == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (removals && writes)))]
// lean-link: memory_cut = RTDB.Recovery.MemoryCut.orderedEdit
pub(super) fn ordered_edit(removals: bool, writes: bool) -> bool {
    removals && writes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (interests || deadlines)))]
// lean-link: memory_cut = RTDB.Recovery.MemoryCut.checkPairs
pub(super) fn check_pairs(interests: bool, deadlines: bool) -> bool {
    interests || deadlines
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (version != 0)))]
// lean-link: memory_cut = RTDB.Recovery.MemoryCut.storedVersion
pub(super) fn stored_version(version: u64) -> bool {
    version != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (empty && catalog == next_catalog && erasure == next_erasure)))]
// lean-link: memory_cut = RTDB.Recovery.MemoryCut.keepVersions
pub(super) fn keep_versions(empty: bool, catalog: u64, erasure: u64, next_catalog: u64, next_erasure: u64) -> bool {
    empty && catalog == next_catalog && erasure == next_erasure
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (counts && settled && grouped && held == reflected)))]
// lean-link: memory_cut = RTDB.Recovery.MemoryCut.keepCarries
pub(super) fn keep_carries(counts: bool, settled: bool, grouped: bool, held: usize, reflected: usize) -> bool {
    counts && settled && grouped && held == reflected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (left < right)))]
// lean-link: memory_cut = RTDB.Recovery.MemoryCut.sampleBefore
pub(super) fn sample_before(left: i64, right: i64) -> bool {
    left < right
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (redefined || visibility_changed)))]
// lean-link: memory_cut = RTDB.Recovery.MemoryCut.recountStats
pub(super) fn recount_stats(redefined: bool, visibility_changed: bool) -> bool {
    redefined || visibility_changed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same && !recount && rows_empty && stats_kept)))]
// lean-link: memory_cut = RTDB.Recovery.MemoryCut.omitTable
pub(super) fn omit_table(same: bool, recount: bool, rows_empty: bool, stats_kept: bool) -> bool {
    same && !recount && rows_empty && stats_kept
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (version_matches && interval_matches)))]
// lean-link: memory_cut = RTDB.Recovery.MemoryCut.sameEvent
pub(super) fn same_event(version_matches: bool, interval_matches: bool) -> bool {
    version_matches && interval_matches
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (index < length)))]
// lean-link: memory_cut = RTDB.Recovery.MemoryCut.eventSlot
pub(super) fn event_slot(index: usize, length: usize) -> bool {
    index < length
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (changed > 0 || removed > 0)))]
// lean-link: memory_cut = RTDB.Recovery.MemoryCut.rewritePrefix
pub(super) fn rewrite_prefix(changed: usize, removed: usize) -> bool {
    changed > 0 || removed > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (first == other)))]
// lean-link: memory_cut = RTDB.Recovery.MemoryCut.sampleVersion
pub(super) fn sample_version(first: u64, other: u64) -> bool {
    first == other
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (remaining != 0 && uniform)))]
// lean-link: memory_cut = RTDB.Recovery.MemoryCut.seriesDelta
pub(super) fn series_delta(remaining: usize, uniform: bool) -> bool {
    remaining != 0 && uniform
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (unnamed && known)))]
// lean-link: memory_cut = RTDB.Recovery.MemoryCut.tableHeader
pub(super) fn table_header(unnamed: bool, known: bool) -> bool {
    unnamed && known
}
