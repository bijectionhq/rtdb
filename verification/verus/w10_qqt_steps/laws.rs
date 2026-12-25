//! Cross-step invariants over the pure state-machine decision modules carved from
//! `rtdb-typed` (`query/spatial`, `query/equijoin`, `judge/bounds`),
//! `rtdb-query-operators` (`group_table`, `reduction`, `vectorized_agg`), and
//! `rtdb-query-scan` (`partition`).

use crate::bounds_step;
use crate::equijoin_step;
use crate::group_table_step;
use crate::partition_step;
use crate::reduction_step;
use crate::spatial_step;
use crate::vectorized_agg_step;
use vstd::prelude::*;

verus! {

/// Spatial area classification separates distance queries from region queries,
/// leaf elevation never lowers below the floor, and region continuations clip
/// only the matching leaf cell.
fn spatial_step_invariants_hold(leaf: u64, floor: u64, cell: u64) {
    let dist_is_reg = spatial_step::area_is_region(spatial_step::AreaKind::Distance);
    let box_is_reg = spatial_step::area_is_region(spatial_step::AreaKind::Box);
    assert(!dist_is_reg && box_is_reg);
    let dist_cell = spatial_step::rank_cell_for_area(spatial_step::AreaKind::Distance, cell);
    let reg_cell = spatial_step::rank_cell_for_area(spatial_step::AreaKind::Region, cell);
    assert(dist_cell == 0u64 && reg_cell == cell);
    let eff = spatial_step::effective_leaf_cell(leaf, floor);
    assert(eff >= leaf && eff >= floor);
    let unclipped = spatial_step::leaf_continuation_action(false, cell, cell, true, false, 0u64);
    let adv = spatial_step::leaf_continuation_action(true, cell, cell, false, true, u64::MAX);
    assert(unclipped is Unclipped);
    assert(adv is AdvanceSuccessor);
    let res_max = spatial_step::resumes_at_order(true, spatial_step::OrderCmp::Equal, u64::MAX);
    assert(!res_max);
    let meets_no_resume = spatial_step::region_meets_here(Some(cell), cell, false);
    assert(!meets_no_resume);
    let before_none = spatial_step::classify_meet_before(false, true);
    assert(before_none is Nothing);
    let leave_no_last = spatial_step::resolve_meet_outcome(spatial_step::MeetNextKind::Leave, false);
    let leave_with_last = spatial_step::resolve_meet_outcome(spatial_step::MeetNextKind::Leave, true);
    assert(leave_no_last is Taken);
    assert(leave_with_last is Left);
    let bad_entry = spatial_step::split_entry_id_valid(true, true);
    assert(!bad_entry);
    let mapped = spatial_step::map_geometry_refusal(true);
    assert(mapped is RowCountLimit);
    let oversized = spatial_step::prepare_intersects_valid(spatial_step::MAX_WKB_BYTES + 1usize, false, true);
    assert(!oversized);
    let bad_dist = spatial_step::distance_score_decision(false, true, true);
    assert(bad_dist is Invalid);
}

/// Equijoin windows respect `SIDE_LIMIT`, semi/anti modes forbid right-column references
/// and multi-partner runs, and sorted key-run accounting monotonically tracks max fanout.
fn equijoin_step_invariants_hold(
    same_as_prev: bool,
    stats: equijoin_step::KeyRunStats,
    before: usize,
    chunk_len: usize,
    total_len: usize,
) {
    let over_probes = equijoin_step::probes_count_valid(equijoin_step::SIDE_LIMIT + 1usize);
    let zero_page = equijoin_step::page_window_valid(1usize, 1usize, 0usize);
    let zero_limit = equijoin_step::reduction_limit_valid(0usize);
    let bad_scale = equijoin_step::decimal_sum_scale_valid(equijoin_step::MAX_DECIMAL_PRECISION + 1u8);
    let semi_right = equijoin_step::right_column_allowed(false, true);
    assert(!over_probes && !zero_page && !zero_limit && !bad_scale && !semi_right);
    let emit_pair = equijoin_step::on_match_emission(true, false, false);
    let emit_left = equijoin_step::on_match_emission(false, true, true);
    let emit_skip = equijoin_step::on_match_emission(false, true, false);
    assert(emit_pair is EmitPair);
    assert(emit_left is EmitLeftAlone);
    assert(emit_skip is Skip);
    let bad_semi_run = equijoin_step::run_window_valid(false, false, 1usize, 2usize, 0usize);
    let pred_run = equijoin_step::run_window_valid(true, true, 1usize, 1usize, 0usize);
    let premature_unmatched = equijoin_step::unmatched_emits_at_end(false, false, true);
    let zero_keys = equijoin_step::materialized_keys_valid(0usize, 0usize, 10usize);
    let bad_measure = equijoin_step::measure_value_admitted(true, false, false);
    assert(!bad_semi_run && !pred_run && !premature_unmatched && !zero_keys && !bad_measure);
    let next = equijoin_step::step_key_run(same_as_prev, stats);
    assert(next.max_fanout >= stats.max_fanout && next.max_fanout >= next.run_len);
    let reached = equijoin_step::chunk_reaches_end(before, chunk_len, total_len);
    if reached {
        assert(before <= total_len && chunk_len == total_len - before);
    }
}

/// Bounds charging keeps erased untold rows charged when `!keeps_erased`, refuses
/// unauthorized debt dispositions, and settles credit updates without losing transitions.
fn bounds_step_invariants_hold(batch_pos: u64, prev_credit: u64, next_credit: u64) {
    let bad_id = bounds_step::block_row_identity_matches(true, false);
    let kept_erased = bounds_step::stays_charged_applies(true, true);
    let untold_charged = bounds_step::stays_charged_applies(false, true);
    let empty_lacks = bounds_step::goes_uncounted_applicable(true, true, true);
    let erase_kept = bounds_step::write_affects_total(true, true);
    let same_batch_seed = bounds_step::seed_from_earlier_batch(true, batch_pos, batch_pos);
    let unauth_owe = bounds_step::debit_authority_admitted(false, true);
    assert(!bad_id && !kept_erased && untold_charged && !empty_lacks && !erase_kept && !same_batch_seed && !unauth_owe);
    let closed_timed = bounds_step::close_precheck(true, false, true);
    let fresh_unclosable = bounds_step::close_precheck(false, false, true);
    let needs_read = bounds_step::close_precheck(false, false, false);
    assert(closed_timed is AlreadyClosed);
    assert(fresh_unclosable is FreshUnclosable);
    assert(needs_read is NeedsRead);
    let seed_fresh = bounds_step::reclaims_should_seed(true, true);
    let lease_for_good = bounds_step::account_lease_active(true, true);
    let full_zero = bounds_step::timeline_denial_is_full(0u64);
    let full_one = bounds_step::timeline_denial_is_full(1u64);
    assert(!seed_fresh && !lease_for_good && full_zero && !full_one);
    let action = bounds_step::credit_update_action(prev_credit, next_credit);
    if prev_credit == next_credit {
        assert(action is Unchanged);
    } else if next_credit == 0u64 {
        assert(action is RemoveCredit);
    } else {
        assert(action == bounds_step::CreditUpdateAction::SetCredit(next_credit));
    }
}

/// Group-table layouts exclude `Binary` from flat key stores, keep boolean slots in `0..3`,
/// detect Arrow `i32` text-offset overflow, and bound retained-byte overhead.
fn group_table_step_invariants_hold(cur: usize, add: usize, key: Option<bool>, inner: usize) {
    let slot = group_table_step::bool_group_slot(key);
    assert(slot < 3usize);
    let bin_ok = group_table_step::key_store_supported(group_table_step::FlatKeyTag::Binary);
    let lay_bool = group_table_step::choose_group_layout(1usize, group_table_step::FlatKeyTag::Bool);
    let lay_rows = group_table_step::choose_group_layout(2usize, group_table_step::FlatKeyTag::Bool);
    let conflict = group_table_step::slot_store_outcome(false, true);
    let grow = group_table_step::slot_store_outcome(true, true);
    let mismatch_kind = group_table_step::column_kind_compatible(true, false);
    assert(!bin_ok && !mismatch_kind);
    assert(lay_bool is Bools);
    assert(lay_rows is Rows);
    assert(conflict is Conflict);
    assert(grow is StoredAndGrow);
    let retained = group_table_step::retained_with_overhead(inner);
    assert(retained >= inner);
    if let Some(end) = group_table_step::text_offset_end(cur, add) {
        assert(end >= 0i32 && end as int == cur as int + add as int);
    }
}

/// Reduction guards enforce positive variance divisors, exact duration scaling,
/// decimal/small-int SUM factory refusals, and non-overflowing retained charges.
fn reduction_step_invariants_hold(count: i64, val: i64, ratio: i64, sq: u128) {
    let filtered_plan = reduction_step::is_filtered_execution(false, true);
    let keep_zero = reduction_step::fraction_charge_action(0usize, false);
    let reserve_pos = reduction_step::fraction_charge_action(16usize, false);
    let sq_ovf = reduction_step::float_square_overflows(true, false);
    let int_out_float_in = reduction_step::numeric_sum_admitted(reduction_step::NumericOutTag::Int32Or64, false);
    let avg_zero = reduction_step::average_has_rows(0i64);
    let pct_zero = reduction_step::percentile_request_valid(0usize, true);
    assert(!filtered_plan && sq_ovf && !int_out_float_in && !avg_zero && !pct_zero);
    assert(keep_zero is KeepExisting);
    assert(reserve_pos is ReserveNew);
    let small_int_verdict = reduction_step::judge_sum_factory(
        reduction_step::SumInputClass::Integer,
        reduction_step::SumOutputClass::SmallInt,
        true,
    );
    let union_verdict = reduction_step::judge_sum_factory(
        reduction_step::SumInputClass::NullOrNothing,
        reduction_step::SumOutputClass::UnionOrRee,
        true,
    );
    assert(small_int_verdict is SmallIntUnsupported);
    assert(union_verdict is UnsupportedInput);
    if count >= 2i64 {
        let d_sample = reduction_step::variance_divisor(count, true);
        let d_pop = reduction_step::variance_divisor(count, false);
        assert(d_sample >= 1i64 && d_pop >= 1i64);
    }
    if 1i64 <= ratio && ratio <= 1_000_000_000i64 {
        let scaled = reduction_step::scale_duration_value(val, ratio);
        assert(scaled as int == (val as int) * (ratio as int));
    }
    if let Some(narrow) = reduction_step::integer_square_fits_i64(sq) {
        assert(narrow >= 0i64 && narrow as u128 == sq);
    }
}

/// Vectorized aggregation guards keep growth deltas positive, forbid zero-allowance
/// parallel grouped execution, halve per-worker spill caps, and keep fraction growth non-negative.
fn vectorized_agg_step_invariants_hold(cur: usize, target: usize, before: usize, after: usize, allowance: usize) {
    if let Some(delta) = vectorized_agg_step::ensure_growth_needed(cur, target) {
        assert(delta > 0usize && cur + delta == target);
    }
    let null_all = vectorized_agg_step::text_emit_nullability(0usize, 5usize);
    let null_some = vectorized_agg_step::text_emit_nullability(3usize, 5usize);
    let null_none = vectorized_agg_step::text_emit_nullability(5usize, 5usize);
    assert(null_all is AllNull);
    assert(null_some is Nullable);
    assert(null_none is NonNull);
    let zero_spill = vectorized_agg_step::grouped_parallel_eligible(true, Some(0usize), true, true, true);
    let valid_row = vectorized_agg_step::f64_answer_row(true);
    let empty_row = vectorized_agg_step::f64_answer_row(false);
    assert(!zero_spill && valid_row == 0usize && empty_row == usize::MAX);
    let growth = vectorized_agg_step::fraction_growth(before, after);
    assert(after > before ==> growth == after - before);
    if let Some(cap) = vectorized_agg_step::per_worker_spill_cap(Some(allowance)) {
        assert(cap <= allowance);
    }
}

/// Partition scan guards keep redacted leaves unpruned when visible, require minimum
/// parallel headroom, clamp cold-read floors monotonically, and reject negative published row counts.
fn partition_step_invariants_hold(
    cur_cap: usize,
    elem_size: usize,
    floor: i64,
    v_min: i64,
    s_min: i64,
) {
    let vis_redacted = partition_step::leaf_match_precheck(false, true, false);
    let hid_pruned = partition_step::leaf_match_precheck(true, true, false);
    assert(vis_redacted is NeedsResolution);
    assert(hid_pruned is PrunedByZoneMap);
    let zero_trie = partition_step::trie_has_rows(Some(0u64));
    let unknown_trie = partition_step::trie_has_rows(None);
    let neg_pub = partition_step::published_rows_mismatch(Some(-1i64), 0usize);
    let no_headroom = partition_step::parallel_scan_allowed(false, false, false, false, 100usize, 100usize);
    let at_min_floor = partition_step::cold_second_pass_needed(true, true, i64::MIN);
    assert(!zero_trie && unknown_trie && neg_pub && !no_headroom && !at_min_floor);
    let bypass_start = partition_step::cold_read_window_start(true, false, true, v_min, s_min);
    let bypass_end = partition_step::cold_read_window_end(true, s_min);
    assert(bypass_start == i64::MIN && bypass_end == i64::MAX);
    let refined = partition_step::cold_floor_refine(true, true, floor, v_min, s_min);
    assert(refined <= floor && refined <= v_min && refined <= s_min);
    if let Some((cap, bytes)) = partition_step::resolved_group_next_cap(cur_cap, elem_size) {
        assert(cap >= 64usize && bytes as int == cap as int * elem_size as int);
    }
}

} // verus!
