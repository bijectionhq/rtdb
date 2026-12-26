//! Pure verified decision steps carved from `database/src/feeds/adapter_read.rs`.
//!
//! Covers typed-definitions cache admission and memo capacity, empty-range history retention
//! checks, zone-map label/valid-range gating, key-window truncation and visibility checks,
//! active-erasure short-circuiting, HLL distinct-value gating and clamping, selectivity
//! basis-point bounds, columnar slice budgets, and wire-batch origin/filter decisions.
//!
//! `verification/verus/auth_db_engine_steps` mounts this file and `rust/crates/database` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A suffix belongs to its place. An exhausted place is only the exclusive lower bound of a new seek.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum BindingStart<T> {
    Seek(Option<T>),
    Resume(T),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match cursor {
        None => BindingStart::Seek(None),
        Some((position, length)) => if length > 0 {
            BindingStart::Resume(position)
        } else {
            BindingStart::Seek(Some(position))
        },
    },
))]
pub fn binding_start<T>(cursor: Option<(T, usize)>) -> BindingStart<T> {
    match cursor {
        None => BindingStart::Seek(None),
        Some((position, 0)) => BindingStart::Seek(Some(position)),
        Some((position, _)) => BindingStart::Resume(position),
    }
}

/// Fast-path classification before scanning per-trie unit filters for active erasures.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ActiveErasureCheck {
    Active,
    Inactive,
    CheckTries,
}

/// Gate deciding whether an HLL column sketch can answer a distinct-count query.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum HllDistinctGate {
    Zero,
    Stale,
    Estimate,
}

/// Whether a read may consult the memoized typed-definitions cache.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (memoizable && !buggify_miss),
))]
pub fn definitions_cache_admitted(memoizable: bool, buggify_miss: bool) -> bool {
    memoizable && !buggify_miss
}

/// Whether a cached typed-definitions entry remains valid under the current tries and leases.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == if tries_empty {
            leases_empty
        } else {
            !leases_empty && generation_matches && all_leases_admit
        },
))]
pub fn cached_defs_entry_valid(
    tries_empty: bool,
    leases_empty: bool,
    generation_matches: bool,
    all_leases_admit: bool,
) -> bool {
    if tries_empty {
        leases_empty
    } else {
        !leases_empty && generation_matches && all_leases_admit
    }
}

/// Whether the typed-definitions memo map has room (or already holds the cut key).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (map_len < max_entries || contains_key),
))]
pub fn definitions_memo_has_room(map_len: usize, contains_key: bool, max_entries: usize) -> bool {
    map_len < max_entries || contains_key
}

/// Whether an empty hash interval has complete retained definition and erase history.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (
            !before_time_floor
            && !before_floor_version
            && !has_restore_gap
            && !def_changed
            && !def_invalid
            && !has_erasures
        ),
))]
pub fn empty_range_history_admitted(
    before_time_floor: bool,
    before_floor_version: bool,
    has_restore_gap: bool,
    def_changed: bool,
    def_invalid: bool,
    has_erasures: bool,
) -> bool {
    !before_time_floor
        && !before_floor_version
        && !has_restore_gap
        && !def_changed
        && !def_invalid
        && !has_erasures
}

/// Whether a table's visibility label column is stable enough for zone-map label pruning.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (col_matches && vis_matches && !def_changed),
))]
pub fn zone_map_label_stable(col_matches: bool, vis_matches: bool, def_changed: bool) -> bool {
    col_matches && vis_matches && !def_changed
}

/// Whether valid-time zone-map pruning applies to a typed query.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (has_valid_time && !is_select_all),
))]
pub fn zone_map_valid_range_active(has_valid_time: bool, is_select_all: bool) -> bool {
    has_valid_time && !is_select_all
}

/// Whether a raw owner range length is complete (not truncated at the row-window cap).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == !(is_places_index && match wanted { Some(w) => length >= w, None => false }),
))]
pub fn place_window_complete(is_places_index: bool, length: usize, wanted: Option<usize>) -> bool {
    if !is_places_index {
        return true;
    }
    match wanted {
        Some(w) => length < w,
        None => true,
    }
}

/// Whether a freshly loaded definitions entry has valid leases for memoization.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (tries_empty || (has_resident && !leases_empty)),
))]
pub fn memo_leases_admitted(tries_empty: bool, has_resident: bool, leases_empty: bool) -> bool {
    tries_empty || (has_resident && !leases_empty)
}

/// Short-circuit check for `DurableSnapshotStats::has_active_erasure`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Active <==> (
            names_rows
            || inherits_erase
            || has_unit_masks
            || (has_closed_units && has_live_segments)
        ),
        out is Inactive <==> (
            !names_rows && !inherits_erase && !has_unit_masks && !has_closed_units
        ),
        out is CheckTries <==> (
            !names_rows && !inherits_erase && !has_unit_masks && has_closed_units && !has_live_segments
        ),
))]
pub fn active_erasure_fast_path(
    names_rows: bool,
    inherits_erase: bool,
    has_unit_masks: bool,
    has_closed_units: bool,
    has_live_segments: bool,
) -> ActiveErasureCheck {
    if names_rows || inherits_erase || has_unit_masks {
        ActiveErasureCheck::Active
    } else if !has_closed_units {
        ActiveErasureCheck::Inactive
    } else if has_live_segments {
        ActiveErasureCheck::Active
    } else {
        ActiveErasureCheck::CheckTries
    }
}

/// Gate for answering a distinct-value count from head HLL sketches.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Zero <==> total_rows == 0,
        out is Stale <==> total_rows > 0 && (flushed == 0 || live > flushed),
        out is Estimate <==> total_rows > 0 && flushed > 0 && live <= flushed,
))]
pub fn hll_distinct_gate(total_rows: u64, flushed: u64, live: u64) -> HllDistinctGate {
    if total_rows == 0 {
        HllDistinctGate::Zero
    } else if flushed == 0 || live > flushed {
        HllDistinctGate::Stale
    } else {
        HllDistinctGate::Estimate
    }
}

/// Clamps a rounded non-negative HLL estimate into `[1, max(total_rows, 1)]`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 1,
        total_rows >= 1 ==> out <= total_rows,
        total_rows == 0 ==> out == 1,
        (total_rows >= 1 && estimate >= 1 && estimate <= total_rows) ==> out == estimate,
))]
pub fn clamp_hll_estimate(estimate: u64, total_rows: u64) -> u64 {
    let upper = if total_rows < 1 { 1 } else { total_rows };
    if estimate < 1 {
        1
    } else if estimate > upper {
        upper
    } else {
        estimate
    }
}

/// Eligibility gate for `DurableSnapshotStats::table_column_distinct`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (
            is_all_access
            && !governed_or_restricted
            && !has_temporal_or_expiry
            && !has_expiry_col
            && cut_matches_head
            && !has_active_erasure
        ),
))]
pub fn column_distinct_eligible(
    is_all_access: bool,
    governed_or_restricted: bool,
    has_temporal_or_expiry: bool,
    has_expiry_col: bool,
    cut_matches_head: bool,
    has_active_erasure: bool,
) -> bool {
    is_all_access
        && !governed_or_restricted
        && !has_temporal_or_expiry
        && !has_expiry_col
        && cut_matches_head
        && !has_active_erasure
}

/// Whether row counts exist to serve `table_column_distinct`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (has_flushed || live > 0 || has_definitions),
))]
pub fn column_distinct_counts_available(has_flushed: bool, live: u64, has_definitions: bool) -> bool {
    has_flushed || live > 0 || has_definitions
}

/// Whether a table's column HLL sketches are usable (not dropped and emptied).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == !(sketches_dropped && hlls_empty),
))]
pub fn column_distinct_sketches_usable(sketches_dropped: bool, hlls_empty: bool) -> bool {
    !(sketches_dropped && hlls_empty)
}

/// Computes bounded selectivity in basis points `[1, 10_000]` from a positive NDV estimate.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        ndv >= 1,
    ensures
        1 <= out <= 10_000,
        (10_000u64 / ndv >= 1 && 10_000u64 / ndv <= 10_000) ==> out as u64 == 10_000u64 / ndv,
        (10_000u64 / ndv == 0) ==> out == 1,
))]
pub fn selectivity_bps_from_ndv(ndv: u64) -> u16 {
    let raw = 10_000u64 / ndv;
    if raw < 1 {
        1
    } else if raw > 10_000 {
        10_000
    } else {
        raw as u16
    }
}

/// Saturating valid-time slice budget for one columnar window (`plan_limit + 1024`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 1024,
        out >= plan_limit,
        (plan_limit as int + 1024 <= usize::MAX as int) ==> out as int == plan_limit as int + 1024,
        (plan_limit as int + 1024 > usize::MAX as int) ==> out == usize::MAX,
))]
pub fn slice_budget_limit(plan_limit: usize) -> usize {
    if plan_limit <= usize::MAX - 1024 {
        plan_limit + 1024
    } else {
        usize::MAX
    }
}

/// Consumes one slice slot from `remaining`, returning `None` when the budget is exhausted.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(next) <==> remaining > 0,
        out matches Some(next) ==> next as int == remaining as int - 1,
))]
pub fn consume_slice_budget(remaining: usize) -> Option<usize> {
    if remaining > 0 {
        Some(remaining - 1)
    } else {
        None
    }
}

/// Whether a decoded wire-batch origin position represents a staged (uncommitted) row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (origin_pos == 0),
))]
pub fn wire_origin_is_staged(origin_pos: u64) -> bool {
    origin_pos == 0
}

/// Whether a columnar window prefix requires applying its boolean filter mask.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (set_bits != output_end),
))]
pub fn columnar_filter_needed(set_bits: usize, output_end: usize) -> bool {
    set_bits != output_end
}

/// Whether a columnar window's filtered batch is appended to the page parts list.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (parts_empty || num_rows > 0),
))]
pub fn columnar_batch_part_kept(parts_empty: bool, num_rows: usize) -> bool {
    parts_empty || num_rows > 0
}
