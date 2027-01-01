//! Pure verified decision steps carved from `database/src/feeds/adapter_read.rs`.
//!
//! Covers typed-definitions cache admission and memo capacity,
//! zone-map label/valid-range gating, key-window truncation and visibility checks,
//! active-erasure short-circuiting, HLL distinct-value gating and clamping, selectivity
//! basis-point bounds, columnar slice budgets, and wire-batch origin/filter decisions.
//!
//! `verification/verus/auth_db_engine_steps` mounts this file and `rust/crates/database` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A time in the half-open window `from..to`.
pub open spec fn in_window(time: i64, from: i64, to: i64) -> bool { from <= time && time < to }

}

/// Fast-path classification before scanning per-trie unit filters for active erasures.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActiveErasureCheck {
    Active,
    Inactive,
    CheckTries,
}

/// Gate deciding whether an HLL column sketch can answer a distinct-count query.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

/// Whether definitions decoded at another commit cover a cut: of the same database, at or past every event that they rest
/// on, inside the valid window of all of them, and over as many flushed tries.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (same_database && min_position <= position && floor <= time && time < ceil && same_trie_count),
))]
pub fn cross_commit_defs_cover(
    same_database: bool,
    position: u64,
    min_position: u64,
    time: i64,
    floor: i64,
    ceil: i64,
    same_trie_count: bool,
) -> bool {
    same_database && position >= min_position && time >= floor && time < ceil && same_trie_count
}

/// Whether the shared definitions memo gives up its oldest database before it takes another.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> held >= most,
))]
pub fn definitions_memo_evicts(held: usize, most: usize) -> bool {
    held >= most
}

/// The least position that covers `held` and an event, by the position that the event states and the commit it came with.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= held,
        out >= commit,
        stated matches Some(position) ==> out >= position,
        out == held || out == commit || stated == Some(out),
))]
pub fn covering_position(held: u64, stated: Option<u64>, commit: u64) -> u64 {
    let reached = if commit > held { commit } else { held };
    match stated {
        Some(position) => if position > reached { position } else { reached },
        None => reached,
    }
}

/// The times in the window `floor..ceil` at which an event is also committed and valid.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        forall|t: i64| (#[trigger] in_window(t, out.0, out.1))
            <==> (in_window(t, floor, ceil) && committed <= t && in_window(t, from, to)),
))]
pub fn narrowed_window(floor: i64, ceil: i64, committed: i64, from: i64, to: i64) -> (i64, i64) {
    let start = if committed > floor { committed } else { floor };
    let start = if from > start { from } else { start };
    let end = if to < ceil { to } else { ceil };
    (start, end)
}

/// Whether a table's scope label column is stable enough for zone-map label pruning.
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
            && !read_denied
            && !has_temporal_or_expiry
            && !has_expiry_col
            && cut_matches_head
            && !has_active_erasure
        ),
))]
pub fn column_distinct_eligible(
    is_all_access: bool,
    read_denied: bool,
    has_temporal_or_expiry: bool,
    has_expiry_col: bool,
    cut_matches_head: bool,
    has_active_erasure: bool,
) -> bool {
    is_all_access
        && !read_denied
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

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_database && head_pos <= pos && head_time <= time),
))]
pub fn can_publish_definitions(same_database: bool, pos: u64, head_pos: u64, time: i64, head_time: i64) -> bool {
    same_database && pos >= head_pos && time >= head_time
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (resident && !archived),
))]
pub fn memoizable_source(resident: bool, archived: bool) -> bool {
    resident && !archived
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (metadata && data),
))]
pub fn same_trie_keys(metadata: bool, data: bool) -> bool {
    metadata && data
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (count == 1 || first_covers_all),
))]
pub fn single_history(count: usize, first_covers_all: bool) -> bool {
    count == 1 || first_covers_all
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> from < to,
))]
pub fn nonempty_slice(from: i64, to: i64) -> bool {
    from < to
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> tx >= 0,
        out matches Some(pos) ==> pos as int == tx as int,
))]
pub fn transaction_position(tx: i64) -> Option<u64> {
    if tx < 0 { None } else { Some(tx as u64) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (if enabled { stored } else { None }),
))]
pub fn entry_expiry(enabled: bool, stored: Option<i64>) -> Option<i64> {
    if enabled { stored } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        from is None ==> out == i64::MIN,
        from matches Some(bound) ==> out == bound,
))]
pub fn wire_lower_bound(from: Option<i64>) -> i64 {
    match from { Some(bound) => bound, None => i64::MIN }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod read_decision_tests {
    use super::*;

    #[test]
    fn shared_definitions_require_both_head_coordinates_and_both_keys() {
        assert!(can_publish_definitions(true, 4, 4, 7, 7));
        assert!(!can_publish_definitions(false, 4, 4, 7, 7));
        assert!(!can_publish_definitions(true, 3, 4, 8, 7));
        assert!(!can_publish_definitions(true, 5, 4, 6, 7));
        assert!(!memoizable_source(true, true));
        assert!(!memoizable_source(false, false));
        assert!(memoizable_source(true, false));
        assert!(!same_trie_keys(true, false));
        assert!(!same_trie_keys(false, true));
        assert!(same_trie_keys(true, true));
    }

    #[test]
    fn partial_histories_need_a_timeline_and_empty_slices_are_hidden() {
        assert!(single_history(1, false));
        assert!(single_history(2, true));
        assert!(!single_history(2, false));
        assert!(!nonempty_slice(3, 3));
        assert!(nonempty_slice(3, 4));
    }

    #[test]
    fn stored_coordinates_preserve_zero_and_distinguish_absence() {
        assert_eq!(transaction_position(-1), None);
        assert_eq!(transaction_position(0), Some(0));
        assert_eq!(wire_lower_bound(None), i64::MIN);
        assert_eq!(wire_lower_bound(Some(0)), 0);
        assert_eq!(entry_expiry(false, Some(0)), None);
        assert_eq!(entry_expiry(true, Some(0)), Some(0));
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> !(full || lookahead),
))]
pub fn grow_batch(lookahead: bool, full: bool) -> bool {
    !lookahead && !full
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (all_match && valid),
))]
pub fn index_terms_match(valid: bool, all_match: bool) -> bool {
    valid && all_match
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> !(considered == 0 && decoded == 0),
))]
pub fn observed_pages(considered: u64, decoded: u64) -> bool {
    considered != 0 || decoded != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        decoded > 0 ==> out == decoded,
        decoded == 0 ==> out == (if live { 1u64 } else { 0u64 }),
))]
pub fn base_page_reads(decoded: u64, live: bool) -> u64 {
    if decoded > 0 { decoded } else if live { 1 } else { 0 }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn ordered_page_limits_and_fetch_accounting() {
    assert!(!grow_batch(true, false));
    assert!(!grow_batch(false, true));
    assert!(grow_batch(false, false));
    assert!(!index_terms_match(false, true));
    assert!(!index_terms_match(true, false));
    assert!(index_terms_match(true, true));
    assert!(observed_pages(2, 0));
    assert!(!observed_pages(0, 0));
    assert_eq!(base_page_reads(0, true), 1);
    assert_eq!(base_page_reads(3, true), 3);
    assert_eq!(base_page_reads(0, false), 0);
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (multiple ==> place_access),
))]
pub fn count_window_allowed(place_access: bool, multiple: bool) -> bool {
    place_access || !multiple
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (rows && ancestry),
))]
pub fn needs_base_origin(rows: bool, ancestry: bool) -> bool {
    rows && ancestry
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (complete && !evaluator),
))]
pub fn section_answers(complete: bool, evaluator: bool) -> bool {
    complete && !evaluator
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn coverage_requires_complete_evidence() {
    assert!(!count_window_allowed(false, true));
    assert!(count_window_allowed(true, true));
    assert!(count_window_allowed(false, false));
    assert!(!needs_base_origin(false, true));
    assert!(needs_base_origin(true, true));
    assert!(!section_answers(false, false));
    assert!(!section_answers(true, true));
    assert!(section_answers(true, false));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 <==> (consumed && exhausted),
        out.1 <==> (consumed && !exhausted),
))]
pub fn range_progress(consumed: bool, exhausted: bool) -> (bool, bool) {
    (consumed && exhausted, consumed && !exhausted)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !out <==> (extension || !compatible),
))]
pub fn plain_arrow_cell(extension: bool, compatible: bool) -> bool {
    !extension && compatible
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn deferred_keys_do_not_end_or_drain_ranges() {
    assert_eq!(range_progress(false, true), (false, false));
    assert_eq!(range_progress(false, false), (false, false));
    assert_eq!(range_progress(true, false), (false, true));
    assert_eq!(range_progress(true, true), (true, false));
    assert!(plain_arrow_cell(false, true));
    assert!(!plain_arrow_cell(true, true));
    assert!(!plain_arrow_cell(false, false));
}
