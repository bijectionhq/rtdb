//! Pure Verus-verified guard-row, witness, unit-binding, cache, and series-label decisions
//! for `tx/src/transact/adapter_resolve/predecessor.rs`.
//!
//! `verification/verus/w10_wte_steps` mounts this file and `rust/crates/tx` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a row key still requires reading (absent from `rows` or missing cells in `lacks`).
#[cfg_attr(verus_keep_ghost, verus_spec(unread =>
    ensures
        unread == (!in_rows || in_lacks),
))]
pub fn row_needs_read(in_rows: bool, in_lacks: bool) -> bool {
    !in_rows || in_lacks
}

/// Computes the predecessor's effective `through` version (`max(head_through, override_through)`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        match override_through {
            Some(t) => out >= head_through && out >= t && (out == head_through || out == t),
            None => out == head_through,
        },
))]
pub fn predecessor_through_max(head_through: u64, override_through: Option<u64>) -> u64 {
    match override_through {
        Some(t) => if t > head_through { t } else { head_through },
        None => head_through,
    }
}

/// Whether `ViewPredecessor` sees an open ancestor (non-empty ancestors and not closed).
#[cfg_attr(verus_keep_ghost, verus_spec(open =>
    ensures
        open == (!ancestors_empty && !closed_ancestors),
))]
pub fn open_ancestor_flag(ancestors_empty: bool, closed_ancestors: bool) -> bool {
    !ancestors_empty && !closed_ancestors
}

/// Whether an `Unchanged` guard's `since` version lies at or below the predecessor head `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(avail =>
    ensures
        avail == (since <= through),
))]
pub fn unchanged_guard_available(since: u64, through: u64) -> bool {
    since <= through
}

/// Whether a row version matches the expiry-fold condition (valid at commit time and no longer live).
#[cfg_attr(verus_keep_ghost, verus_spec(expired =>
    ensures
        expired == (valid_contains && !live_at_time),
))]
pub fn expiry_fold_row_matches(valid_contains: bool, live_at_time: bool) -> bool {
    valid_contains && !live_at_time
}

/// Whether a unit binding reference is eligible for preloading during `preload_unit_bindings`.
#[cfg_attr(verus_keep_ghost, verus_spec(eligible =>
    ensures
        eligible == (!place_empty && place_len <= max_key_bytes && !already_loaded && at_cell),
))]
pub fn preload_binding_eligible(
    place_empty: bool,
    place_len: usize,
    max_key_bytes: usize,
    already_loaded: bool,
    at_cell: bool,
) -> bool {
    !place_empty && place_len <= max_key_bytes && !already_loaded && at_cell
}

/// Whether resolved binding evidence keeps the proposed unit open (either `Live` or `Vacant`).
#[cfg_attr(verus_keep_ghost, verus_spec(open =>
    ensures
        open == (is_live || is_vacant),
))]
pub fn binding_unit_is_open(is_live: bool, is_vacant: bool) -> bool {
    is_live || is_vacant
}

/// Whether `definitions_arc` may share the snapshot-memoized definitions map.
#[cfg_attr(verus_keep_ghost, verus_spec(eligible =>
    ensures
        eligible == (cut_matches_head && reads_match_head),
))]
pub fn definitions_cache_eligible(cut_matches_head: bool, reads_match_head: bool) -> bool {
    cut_matches_head && reads_match_head
}

/// Whether a memoized definitions entry hits for `current_gen`.
#[cfg_attr(verus_keep_ghost, verus_spec(hit =>
    ensures
        hit == (has_cached && cached_gen == current_gen),
))]
pub fn definitions_cache_hit(has_cached: bool, cached_gen: u64, current_gen: u64) -> bool {
    has_cached && cached_gen == current_gen
}

/// Whether an instant-series sample is visible at the cut and rejected by the caller's label predicate.
#[cfg_attr(verus_keep_ghost, verus_spec(blocked =>
    ensures
        blocked == (!hidden && !admitted),
))]
pub fn series_sample_visible_and_blocked(hidden: bool, admitted: bool) -> bool {
    !hidden && !admitted
}

/// Whether a staged unique-index condition requires loading coverage projections.
#[cfg_attr(verus_keep_ghost, verus_spec(eligible =>
    ensures
        eligible == (!already_defined && is_ordered),
))]
pub fn staged_unique_index_eligible(already_defined: bool, is_ordered: bool) -> bool {
    !already_defined && is_ordered
}

/// Whether a definition-table history event is visible at the requested cut.
#[cfg_attr(verus_keep_ghost, verus_spec(visible =>
    ensures
        visible == (same_cut || !is_after),
))]
pub fn definition_event_visible(same_cut: bool, is_after: bool) -> bool {
    same_cut || !is_after
}
