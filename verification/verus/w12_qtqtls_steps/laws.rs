//! Cross-step invariants over the pure state-machine decision modules carved from
//! `rtdb-query` (`context`),
//! `rtdb-typed-memory` (`memory/deadlines`),
//! `rtdb-lang` (`functions/collection`, `value_ops`, `catalog`),
//! `rtdb-sql` (`bind`),
//! `rtdb-query-operators` (`expression_execution`), and
//! `rtdb-typed` (`maintained/fused_top_k`, `query/window`).

use crate::bind_step;
use crate::cancellation;
use crate::catalog_step;
use crate::collection_step;
use crate::context_step;
use crate::deadlines_step;
use crate::expression_execution_step;
use crate::fused_top_k_step;
use crate::pending_step;
use crate::value_ops_step;
use crate::window_step;
use vstd::prelude::*;

verus! {

/// An owner cancellation alone must stop evaluation with the same code as query cancellation.
fn either_token_stops_evaluation<C>(query: bool, owner: bool, code: C) -> (out: Result<(), C>)
    ensures
        out == if query || owner { Err(code) } else { Ok(()) },
{
    let observed = expression_execution_step::token_cancellation_active(query, owner);
    let outcome = cancellation::check_observation(observed, code);
    assert((outcome is Err) <==> (query || owner));
    outcome
}

/// Projection agrees with a firing at the same instant, including the due instant itself.
fn parked_deadline_agrees_with_firing(at: i64, lower: i64, terminal: bool, undone: bool) {
    let projected = pending_step::projected_lower(terminal, undone, lower);
    let shown = pending_step::deferred_due(at, projected);
    let due = deadlines_step::armed_slot_is_due(at, lower);
    assert(shown == (!terminal && !undone && due));
}

/// A later head can accept an old watermark but must prepare a new read.
fn older_mark_requires_new_preparation(cut: u64, prepared: u64, later: u64)
    requires cut <= prepared, prepared < later,
{
    let resumable = pending_step::resume_stands(true, cut, later, true);
    let current = pending_step::head_stands(prepared, later, true);
    assert(resumable && !current);
}

/// Query context steps require both parent span and tracer for operator evidence,
/// preserve 64-byte application-name overhead, pass non-one-read errors through untouched,
/// and trigger cancellation whenever either token fires.
fn context_step_invariants_hold(name_len: usize, table_count: usize) {
    let ev_both = context_step::operator_evidence_active(true, true);
    let ev_missing = context_step::operator_evidence_active(true, false);
    let pinned = context_step::statement_instant_mode(true);
    let observed = context_step::statement_instant_mode(false);
    assert(ev_both && !ev_missing && (pinned is Pinned) && (observed is Observed));
    if let Some(bytes) = context_step::application_name_reservation_bytes(name_len) {
        assert(bytes >= 64usize && bytes as int == name_len as int + 64);
    }
    let noop = context_step::statement_settings_noop(false, false, false);
    let non_noop = context_step::statement_settings_noop(true, false, false);
    let pass = context_step::ended_by_action(false, true);
    let end_unr = context_step::ended_by_action(true, true);
    assert(noop && !non_noop && (pass is PassThrough) && end_unr == context_step::EndedByAction::EndRead { sees_every_row: true });
    let open_ok = context_step::database_needs_open(true, false);
    let open_done = context_step::database_needs_open(true, true);
    let has_work = context_step::has_tables_to_open(table_count);
    let due_zero = context_step::check_cancelled_due_at(0usize);
    let due_one = context_step::check_cancelled_due_at(1usize);
    let canc = context_step::cancellation_triggered(false, true);
    assert(open_ok && !open_done && (has_work <==> table_count > 0) && due_zero && !due_one && canc);
    let judged = context_step::delivery_step(true);
    let direct = context_step::delivery_step(false);
    let res_ok = context_step::should_reserve_application_name(true, true);
    assert((judged is ServeWithGuard) && (direct is ServeDirect) && res_ok);
    if let Some(sb) = context_step::session_budget_bytes(32usize) {
        assert(sb as int == 32int * 1_048_576int);
    }
}

/// Deadline steps keep 1-based writer ordinals and 0-based feed indices inverse,
/// bound idle lane advancement strictly below `at` and at most `head`, keep check windows
/// ordered (`end >= since`), and reject schema changes from keyed location matching.
fn deadlines_step_invariants_hold(index: usize, after: u64, at: u64, head: u64, since: i64, now: i64) {
    let rm = deadlines_step::slot_map_action(true);
    let ins = deadlines_step::slot_map_action(false);
    let adm = deadlines_step::open_lane_table_and_members_admitted(true, false);
    assert((rm is Remove) && (ins is Insert) && !adm);
    if let Some(ord) = deadlines_step::feed_index_to_ordinal(index) {
        let back = deadlines_step::ordinal_to_feed_index(ord);
        assert(back == Some(index));
    }
    let zero_ord = deadlines_step::ordinal_to_feed_index(0u64);
    assert(zero_ord is None);
    if let Some(through) = deadlines_step::idle_lane_advance_target(after, at, head, false, false) {
        assert(at >= 1 && through > after && through <= head && through <= at - 1);
    }
    let blocked = deadlines_step::idle_lane_advance_target(after, at, head, true, false);
    assert(blocked is None);
    let plan_both = deadlines_step::lane_retention_plan(false);
    let plan_through = deadlines_step::lane_retention_plan(true);
    let erase_wake = deadlines_step::staged_erase_wakes_lane(true, 4u64, 5u64);
    let bound = deadlines_step::unnamed_erase_through_bound(at, head);
    assert((plan_both is CheckAfterAndThrough) && (plan_through is CheckThroughOnly) && erase_wake && bound <= at && bound <= head);
    if let Some(lost) = deadlines_step::birth_loss_version(at, head, after) {
        assert(lost > after && lost <= at && lost <= head);
    }
    let due_eq = deadlines_step::armed_slot_is_due(now, now);
    let scan_start = deadlines_step::restore_unnamed_scan_start(after);
    let eff = deadlines_step::idle_lane_effective_after(after, head);
    let win = deadlines_step::deadline_row_check_window(since, now);
    let schema_ev = deadlines_step::matches_keyed_event_location(true, true, true);
    let lane_ev = deadlines_step::lane_event_matches(true, true, false);
    assert(due_eq && scan_start >= after && eff >= after && eff >= head && win.0 == since && win.1 >= since && win.1 >= now && !schema_ev && !lane_ev);
}

/// Collection steps reject fixed-size lists and non-integer indices in `NTH`,
/// enforce dimension == 1 and i32 upper bounds for arrays, reject negative SQL trim counts,
/// and keep NULLIF/PATCH/KEYWORD/SET dispatch total.
fn collection_step_invariants_hold(keep: usize, count: i128) {
    let nth_fsl = collection_step::nth_type_decision(collection_step::NthSourceTag::FixedSizeList(keep), collection_step::NthIndexTag::SignedInt);
    let nth_list = collection_step::nth_type_decision(collection_step::NthSourceTag::List(keep), collection_step::NthIndexTag::SignedInt);
    let nth_bad_idx = collection_step::nth_type_decision(collection_step::NthSourceTag::List(keep), collection_step::NthIndexTag::Other);
    assert((nth_fsl is RejectFixedSizeList) && (nth_list is ReturnElementMaybe) && (nth_bad_idx is RejectNonIntIndex));
    assert(nth_list == collection_step::NthTypeDecision::ReturnElementMaybe(keep));
    let arr_bad_dim = collection_step::array_bound_action(Some(5usize), true, 2i64, false);
    let arr_low = collection_step::array_bound_action(Some(5usize), true, 1i64, true);
    let arr_up = collection_step::array_bound_action(Some(5usize), true, 1i64, false);
    let sql_empty = collection_step::sql_array_bound_is_empty(Some(0usize));
    assert((arr_bad_dim is InvalidDimension) && (arr_low is LowerOne) && arr_up == collection_step::ArrayBoundAction::UpperLength(5i32) && sql_empty);
    let trim_ok = collection_step::sql_trim_count_valid(count);
    assert(trim_ok <==> count >= 0i128);
    let fits = collection_step::trim_keep_fits_i32(keep);
    assert(fits <==> keep <= i32::MAX as usize);
    if let Some(bytes) = collection_step::trim_reservation_bytes(keep, 8usize) {
        assert(bytes as int == keep as int * 8int);
    }
    let nf_eq = collection_step::nullif_action(false, false, true);
    let nf_rnull = collection_step::nullif_action(false, true, true);
    let kw_bad = collection_step::keyword_arity_action(3usize);
    let p_base = collection_step::patch_action(false, true);
    let nt_null = collection_step::nullif_type_rule(true);
    let sr_empty = collection_step::set_element_rule(0usize);
    let es_dir = collection_step::eval_set_strategy(false);
    assert((nf_eq is ReturnNull) && (nf_rnull is ReturnLeft) && (kw_bad is Invalid) && (p_base is ReturnBase) && (nt_null is ReturnNull) && (sr_empty is EmptyNothing) && (es_dir is DirectSet));
}

/// Value-ops steps keep float widths in `{4, 8}`, keep copy reservations at least 256 bytes
/// above visible bytes, keep decimal scale deltas non-negative, and keep Arrow UTF-8/float-list
/// reservations above their fixed headers.
fn value_ops_step_invariants_hold(len: usize, text_len: usize, input_scale: i32, target_scale: i32) {
    let dir_same = value_ops_step::timestamp_direct_cast_eligible(true, true);
    let dir_diff = value_ops_step::timestamp_direct_cast_eligible(true, false);
    let w32 = value_ops_step::float_target_byte_width(true);
    let w64 = value_ops_step::float_target_byte_width(false);
    assert(dir_same && !dir_diff && w32 == 4usize && w64 == 8usize);
    if let (Some(vis), Some(copy_res)) = (
        value_ops_step::float_list_visible_bytes(len, 4usize, 1usize),
        value_ops_step::float_list_copy_reservation_bytes(len, 4usize),
    ) {
        assert(copy_res as int == vis as int + 256int);
    }
    let no_share = value_ops_step::float_list_can_share_backing(false, true, 0usize, 100usize);
    let nullable = value_ops_step::float_list_element_nullable(1usize);
    let all_null = value_ops_step::source_scalar_all_null(len, len);
    let len_eq = value_ops_step::sql_list_lengths_equal(len, len);
    assert(!no_share && nullable && all_null && len_eq);
    if input_scale <= target_scale {
        let delta = value_ops_step::decimal_term_scale_delta(input_scale, target_scale);
        assert(delta >= 0i64);
    }
    let dec_bad = value_ops_step::decimal_term_valid(15usize, 128u16, 2i32, 4i32);
    assert(!dec_bad);
    if let Some(ub) = value_ops_step::arrow_utf8_reservation_bytes(text_len) {
        assert(ub >= 4096usize);
    }
    if let Some(fb) = value_ops_step::arrow_float_list_reservation_bytes(0usize, 32usize, 8usize) {
        assert(fb == 8192usize);
    }
}

/// Catalog steps enforce parameter arity bounds, prioritize `Nothing` over `Null` across
/// all `ResultRule` derivations, bound `OverloadIndex` to `u16`, and keep planned-leg
/// row matching aligned with argument arity.
fn catalog_step_invariants_hold(len: usize, alias_count: usize, pos: usize) {
    if let Some(cap) = catalog_step::all_names_capacity(alias_count) {
        assert(cap >= 1usize && cap as int == alias_count as int + 1);
    }
    let opt_in = catalog_step::params_arity_matches(catalog_step::ParamsArity::Optional { min: 2usize, max: 4usize }, 3usize);
    let opt_out = catalog_step::params_arity_matches(catalog_step::ParamsArity::Optional { min: 2usize, max: 4usize }, 5usize);
    assert(opt_in && !opt_out);
    let fn_noth = catalog_step::fixed_nullable_action(true, true, true);
    let sa_null = catalog_step::same_as_arg_action(false, true, false);
    let pa_prom = catalog_step::promote_args_action(false, false);
    let pp_null = catalog_step::promote_present_action(false, true);
    assert((fn_noth is ReturnNothing) && (sa_null is ReturnNull) && (pa_prom is Promote) && (pp_null is ReturnNull));
    let single = catalog_step::dispatch_shape(false);
    let per_leg = catalog_step::dispatch_shape(true);
    assert((single is Single) && (per_leg is PerLeg));
    if let Some(idx) = catalog_step::overload_index_u16(pos) {
        assert(idx as usize == pos);
    }
    let like_rx = catalog_step::compute_mismatch_is_arity_error(true, true);
    let int_fit = catalog_step::planned_leg_arg_fits(false, false, true, true);
    let row_ok = catalog_step::planned_leg_matches_row(len, len, true);
    assert(!like_rx && int_fit && row_ok);
    if let Some(ncap) = catalog_step::union_combo_next_capacity(len, 2usize) {
        assert(ncap as int == len as int * 2int);
    }
}

/// SQL bind steps isolate non-default databases in transaction-scoped catalogs,
/// keep `setting_next_parameter_count` monotonic, enforce `CREATE TABLE` and vector-index
/// column rules, and refuse 0-based SQL ordinals.
fn bind_step_invariants_hold(current: usize, param_index: usize, number: usize) {
    let fwd = bind_step::transaction_catalog_action(true);
    let oos = bind_step::transaction_catalog_action(false);
    let plan_only = bind_step::explain_is_plan_only(true, false);
    let analyze = bind_step::explain_is_plan_only(true, true);
    let direct = bind_step::setting_value_is_direct(0usize);
    assert((fwd is ForwardToDefault) && (oos is EmptyOutOfScope) && plan_only && !analyze && direct);
    let next_p = bind_step::setting_next_parameter_count(current, param_index);
    assert(next_p >= current);
    let c_nn = bind_step::create_table_column_verdict(true, false, false, false, false);
    let c_pk = bind_step::create_table_column_verdict(false, true, false, false, false);
    let c_id = bind_step::create_table_column_verdict(false, true, true, false, true);
    assert((c_nn is NotNullUnsupported) && (c_pk is PrimaryKeyNotId) && (c_id is Valid));
    let lease_bad = bind_step::create_index_prepare_lease_valid(true, true, true);
    let v_bad = bind_step::vector_index_columns_verdict(2usize, false, false, false, false);
    let v_dims_zero = bind_step::vector_index_dimensions_valid(0i64);
    let rec_patch = bind_step::record_rows_temporal_valid(true, true, false, false, true);
    let rec_ins = bind_step::record_rows_temporal_valid(false, true, false, false, true);
    let ins_has = bind_step::insert_values_has_columns(0usize);
    let ins_w = bind_step::insert_schema_width_matches(0usize, 5usize);
    assert(!lease_bad && (v_bad is RequiresSingleColumn) && !v_dims_zero && rec_patch && !rec_ins && !ins_has && ins_w);
    if let Some(zero) = bind_step::ordinal_one_based_to_zero_based(number) {
        assert(number >= 1 && zero + 1 == number);
    }
    let zero_idx = bind_step::ordinal_one_based_to_zero_based(0usize);
    assert(zero_idx is None);
}

/// Expression-execution steps trigger cancellation on either token, route row errors
/// vs fatal errors distinctly, keep `OuterRows` lengths strictly increasing on prepend,
/// and require both frame presence and column position for correlated reads.
fn expression_execution_step_invariants_hold(current_len: usize, depth: usize, outer_len: usize) {
    let c_q = expression_execution_step::token_cancellation_active(true, false);
    let c_none = expression_execution_step::token_cancellation_active(false, false);
    let has_c = expression_execution_step::constants_have_work(1usize);
    let row_err = expression_execution_step::constant_error_action(true);
    let vec_fb = expression_execution_step::vector_eval_outcome(false);
    let nl_rej = expression_execution_step::numeric_list_item_action(false);
    assert(c_q && !c_none && has_c && (row_err is ReturnFalse) && (vec_fb is FallbackRow) && (nl_rej is RejectNonList));
    let col_in = expression_execution_step::outer_column_in_bounds(0usize, 1usize);
    let col_out = expression_execution_step::outer_column_in_bounds(1usize, 1usize);
    assert(col_in && !col_out);
    if let Some(res) = expression_execution_step::outer_rows_reservation_bytes(1usize) {
        assert(res == 256usize);
    }
    if let Some(next_len) = expression_execution_step::outer_rows_next_len(current_len) {
        assert(next_len > current_len && next_len == current_len + 1);
    }
    let in_d = expression_execution_step::correlated_depth_in_bounds(depth, outer_len);
    assert(in_d <==> depth < outer_len);
    let miss = expression_execution_step::correlated_lookup_step(false, Some(0usize));
    let read = expression_execution_step::correlated_lookup_step(true, Some(2usize));
    assert((miss is Missing) && read == expression_execution_step::CorrelatedLookupStep::ReadColumn(2usize));
}

/// Fused top-K and partner-join steps enforce leg/limit bounds, suppress completion and
/// truncation when poisoned, keep 1-based RRF ranks >= 1, keep leg own bytes <= retained,
/// and enforce strict `< cap` partner insertion bounds.
fn fused_top_k_step_invariants_hold(position: usize, retained: u64, repeated: u64, bucket_total: usize, bucket_len: usize) {
    let seed_ok = fused_top_k_step::fused_seed_bounds_valid(2usize, 10usize, 32usize, 128usize);
    let seed_one = fused_top_k_step::fused_seed_bounds_valid(1usize, 10usize, 32usize, 128usize);
    let leg_bad = fused_top_k_step::fused_leg_seed_valid(128usize, 128usize, true);
    let comp_p = fused_top_k_step::fused_all_legs_complete_flag(true, true);
    let trunc_p = fused_top_k_step::fused_truncated_flag(true, true);
    let cnt_eq = fused_top_k_step::fused_leg_count_matches(2usize, 2usize);
    let recomp = fused_top_k_step::fused_batch_needs_recompute(false, true);
    assert(seed_ok && !seed_one && !leg_bad && !comp_p && !trunc_p && cnt_eq && recomp);
    if let Some(rank) = fused_top_k_step::fused_leg_position_rank(position) {
        assert(rank >= 1u32 && rank as int == position as int + 1);
    }
    let wt = fused_top_k_step::fused_window_truncated(11usize, 10usize);
    let own = fused_top_k_step::fused_leg_own_bytes(retained, repeated);
    assert(wt && own <= retained);
    let p_seed = fused_top_k_step::partner_seed_bounds_valid(1usize, 64usize, 512usize, 512usize);
    let p_bkt = fused_top_k_step::partner_bucket_seed_valid(true, 64usize, 64usize);
    let p_ins_full = fused_top_k_step::partner_can_insert_row(512usize, 512usize, 0usize, 64usize);
    let p_guard = fused_top_k_step::partner_guard_can_update(false, false);
    assert(p_seed && p_bkt && !p_ins_full && p_guard);
    if let Some(tot) = fused_top_k_step::partner_bucket_total_next(bucket_total, bucket_len) {
        assert(tot >= bucket_total && tot as int == bucket_total as int + bucket_len as int);
    }
}

/// Partitioned window steps reject zero limits/names, clamp admission releases to `held`,
/// conserve bytes across finish settlement (`held + charge - release == final_bytes`),
/// and guard streaming-index selection behind disclosure, fallibility, and index-order gates.
fn window_step_invariants_hold(delta: u64, held: u64, final_bytes: u64, current: u64, add: u64, max_rows: usize) {
    let spec_zero_rl = window_step::window_spec_verdict(1usize, 1usize, 2usize, 10usize, Some(0u32), 8usize, 16usize);
    let spec_ok = window_step::window_spec_verdict(1usize, 1usize, 2usize, 10usize, Some(2u32), 8usize, 16usize);
    let page_zero = window_step::window_page_size_valid(0usize);
    let cw_ok = window_step::window_cursor_widths_match(1usize, 1usize, 2usize, 2usize, 3usize, 3usize);
    let rw_ok = window_step::window_input_row_width_valid(3usize, 3usize);
    let pl_hit = window_step::window_partition_limit_reached(10usize, 10usize);
    assert((spec_zero_rl is ZeroRankLimit) && (spec_ok is Valid) && !page_zero && cw_ok && rw_ok && pl_hit);
    let (released, next_held) = window_step::window_release_clamped(delta, held);
    assert(released <= delta && released <= held && next_held + released == held);
    let (to_charge, to_release) = window_step::window_finish_settlement(held, final_bytes);
    assert(held as int + to_charge as int - to_release as int == final_bytes as int);
    let tot_step = window_step::window_row_total_step(current, add, max_rows);
    if let window_step::RowTotalOutcome::WithinBound(n) = tot_step {
        assert(n <= max_rows as u64 && n as int == current as int + add as int);
    }
    if let Some(cp) = window_step::window_checked_add_copies(current, add) {
        assert(cp >= current && cp as int == current as int + add as int);
    }
    let fits_max = window_step::window_total_fits_i64(i64::MAX as u64);
    let last_ok = window_step::window_is_last_partition_entry(2usize, 3usize);
    let fb_topk = window_step::window_fallback_kind(true, false);
    let fb_mat = window_step::window_fallback_kind(false, false);
    let seek_ok = window_step::window_seek_decision(true, true, false, false, false, true, true, true, true, false);
    let seek_disc = window_step::window_seek_decision(false, true, false, false, false, true, true, true, true, false);
    assert(fits_max && last_ok && (fb_topk is TopKPerPartition) && (fb_mat is MaterializedSort));
    assert(seek_ok == window_step::WindowSeekDecision::StreamingIndex { null_phase_after: true } && (seek_disc is RejectDisclosure));
}

} // verus!
