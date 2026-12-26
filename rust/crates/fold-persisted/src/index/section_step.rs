//! Pure verified state-decision, coverage, caching, and bounds steps for `index.rs`.
//!
//! Covers section build-failure selection, cold-manifest coverage filtering and saturating
//! run counting, paged front and ranged-decode eligibility, full-cache admission bounds,
//! resident section byte accounting, fork-capped occupancy filtering, cut visibility,
//! and scan-direction front ordering.
//!
//! `verification/verus/w12_fcfvi_steps` mounts this file and `rust/crates/fold-persisted` verifies it in place.

#![allow(unexpected_cfgs)]
#![forbid(unsafe_code)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a missing-section failure replaces the currently recorded stalled failure
/// (prefers the first failure, or upgrades an unpinned failure to one naming a specific row).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!has_stalled || (!stalled_has_row && candidate_has_row)),
))]
pub fn failure_replaces_stalled(
    has_stalled: bool,
    stalled_has_row: bool,
    candidate_has_row: bool,
) -> bool {
    !has_stalled || (!stalled_has_row && candidate_has_row)
}

/// Whether a cold archive manifest summary contributes to the covered or uncovered run count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (reaches_generation && covers_key == want_covered),
))]
pub fn cold_manifest_counts(
    reaches_generation: bool,
    covers_key: bool,
    want_covered: bool,
) -> bool {
    reaches_generation && covers_key == want_covered
}

/// Saturating `u64` addition for summing cold-manifest run counts without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (acc as int + delta as int <= u64::MAX as int)
            ==> out as int == acc as int + delta as int,
        (acc as int + delta as int > u64::MAX as int)
            ==> out == u64::MAX,
))]
pub fn saturating_add_u64(acc: u64, delta: u64) -> u64 {
    if delta <= u64::MAX - acc {
        acc + delta
    } else {
        u64::MAX
    }
}

/// Whether a section read must refuse because offloaded cold runs lack coverage.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (unsectioned_count != 0u64),
))]
pub fn cold_coverage_uncovered(unsectioned_count: u64) -> bool {
    unsectioned_count != 0
}

/// Whether a stored run's range fronts may be read page-by-page without full valid-time clipping.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_length && !cap_has_valid_time),
))]
pub fn paged_fronts_allowed(has_length: bool, cap_has_valid_time: bool) -> bool {
    has_length && !cap_has_valid_time
}

/// Whether a cold section miss may attempt full-section decoding for insertion into the decoded cache.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (cache_limit > 0usize && bytes_len <= cache_limit),
))]
pub fn try_full_cache_allowed(cache_limit: usize, bytes_len: usize) -> bool {
    cache_limit > 0 && bytes_len <= cache_limit
}

/// Computes the resident cache charge `max(base_bytes, 1).saturating_add(overhead)` for a decoded section.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (base_bytes == 0usize && 1 + overhead as int <= usize::MAX as int)
            ==> out as int == 1 + overhead as int,
        (base_bytes > 0usize && base_bytes as int + overhead as int <= usize::MAX as int)
            ==> out as int == base_bytes as int + overhead as int,
        ((base_bytes == 0usize && 1 + overhead as int > usize::MAX as int)
            || (base_bytes > 0usize && base_bytes as int + overhead as int > usize::MAX as int))
            ==> out == usize::MAX,
        out >= 1usize,
))]
pub fn resident_section_bytes(base_bytes: usize, overhead: usize) -> usize {
    let floored = if base_bytes == 0 { 1 } else { base_bytes };
    if overhead <= usize::MAX - floored {
        floored + overhead
    } else {
        usize::MAX
    }
}

/// Whether a decoded section fits inside the decoded cache and originates from non-empty bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (size_bytes <= cache_limit && bytes_nonempty),
))]
pub fn cache_insert_eligible(
    size_bytes: usize,
    cache_limit: usize,
    bytes_nonempty: bool,
) -> bool {
    size_bytes <= cache_limit && bytes_nonempty
}

/// Whether an uncached section decode can restrict directly to requested key ranges (only when uncapped).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_ranges && !has_cap),
))]
pub fn use_ranged_decode(has_ranges: bool, has_cap: bool) -> bool {
    has_ranges && !has_cap
}

/// Whether an occupancy entry's valid-from timestamp exceeds a bitemporal fork cap limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> match limit {
            Some(bound) => valid_from > bound,
            None => false,
        },
))]
pub fn occupancy_entry_exceeds_valid_limit(valid_from: i64, limit: Option<i64>) -> bool {
    match limit {
        Some(bound) => valid_from > bound,
        None => false,
    }
}

/// Whether a signed entry is visible at `cut` and not hidden by the erase mask.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (entry_at <= cut && !is_hidden),
))]
pub fn signed_entry_visible_at_cut(entry_at: u64, cut: u64, is_hidden: bool) -> bool {
    entry_at <= cut && !is_hidden
}

/// Whether a newly observed range-front stop key is nearer than the currently held stop key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (!has_nearest || (if is_forward { stop_lt_nearest } else { stop_gt_nearest })),
))]
pub fn stop_is_nearer(
    has_nearest: bool,
    is_forward: bool,
    stop_lt_nearest: bool,
    stop_gt_nearest: bool,
) -> bool {
    if !has_nearest {
        true
    } else if is_forward {
        stop_lt_nearest
    } else {
        stop_gt_nearest
    }
}
