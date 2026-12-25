//! Cross-step invariants over the pure state-machine modules carved from
//! query (`cursor`), plan (`explain`), lang (`types`), eval (`run`), sql (`parse`),
//! and session (`connection::control`, `statement`).

use crate::control_step;
use crate::cursor_step;
use crate::explain_step;
use crate::parse_step;
use crate::run_step;
use crate::statement_step;
use crate::types_step;
use vstd::prelude::*;

verus! {

/// Cursor lifecycle settles every failure into `Lost`, preserves `Complete` on release,
/// and keeps batch and column slices within bounds.
fn cursor_lifecycle_and_slice_bounds_hold(
    batch_len: usize, offset: usize, limit: usize, filled: usize,
    lexical: usize, relation: usize, settings: usize,
)
    requires
        offset <= batch_len,
        filled <= limit,
{
    let begin_at = cursor_step::cursor_pull_begin(cursor_step::CursorPhase::At);
    let begin_lost = cursor_step::cursor_pull_begin(cursor_step::CursorPhase::Lost);
    let fail_phase = cursor_step::cursor_pull_settle(true, true, false);
    let done_release = cursor_step::cursor_release_phase(cursor_step::CursorPhase::Complete);
    let active_release = cursor_step::cursor_release_phase(cursor_step::CursorPhase::At);
    let slice = cursor_step::batch_slice_step(batch_len, offset, limit, filled);
    let col = cursor_step::column_output_slice_step(batch_len, offset, limit);
    let req = cursor_step::required_parameter_count(lexical, relation, settings);
    let dep = cursor_step::dependency_verdict(false, true, false);
    let plan_bytes = cursor_step::checked_plan_reserve_bytes(0, settings);
    assert(begin_at is Consume && begin_lost is AlreadyLost);
    assert(fail_phase is Lost);
    assert(done_release is Complete && active_release is Lost);
    assert(slice.next_offset <= batch_len);
    assert(col.next_offset <= batch_len);
    assert(req >= lexical && req >= relation && req >= settings);
    assert(dep is SkipEmpty);
    assert(plan_bytes == Some(settings));
}

/// Explain work-region admission refuses closed regions, enforces retained-bytes bounds
/// on publication, and keeps output and text-sink growth above minimums.
fn explain_work_region_and_growth_hold(
    base: usize, cumulative: usize, delta: usize,
    cur_len: usize, cur_cap: usize, add_bytes: usize,
    index: usize, len: usize,
) {
    let closed_admit = explain_step::work_admit_step(explain_step::WorkPhase::Published, base, cumulative, delta);
    let closed_pub = explain_step::work_publish_step(explain_step::WorkPhase::Published, base, cumulative, 0, true, 3, 0);
    let bad_shape = explain_step::work_publish_step(explain_step::WorkPhase::Building, base, cumulative, 0, true, 2, 0);
    let grow_empty = explain_step::output_vec_growth(0, 0);
    let sink = explain_step::text_sink_growth(cur_len, cur_cap, add_bytes);
    let nibble_a = explain_step::hex_nibble_ascii(10);
    let esc_quote = explain_step::json_escape_class(b'"');
    let list_step = explain_step::list_view_step(index, len, index == 0);
    assert(closed_admit is RegionClosed && closed_pub is RegionClosed);
    assert(bad_shape is InvalidShape);
    assert(grow_empty == explain_step::GrowthStep::Grow(explain_step::MIN_OUTPUT_VEC_CAP));
    assert(nibble_a == b'a');
    assert(esc_quote is Quote);
    match sink {
        explain_step::SinkGrowth::Keep { required } => {
            assert(required as int == cur_len as int + add_bytes as int && required <= cur_cap);
        }
        explain_step::SinkGrowth::Grow { required, next_cap } => {
            assert(required as int == cur_len as int + add_bytes as int && next_cap >= required);
        }
        explain_step::SinkGrowth::Overflow => {}
    }
    if index >= len {
        assert(list_step is Close);
    } else {
        assert(list_step matches explain_step::ListViewStep::Emit { next_index, .. } && next_index == index + 1);
    }
}

/// Type validation rejects invalid interval pairings and precisions, resolves decimal
/// bit widths monotonically, and keeps RTDB's comparison matrix symmetric on text/numeric.
fn types_interval_and_comparison_matrix_hold(precision: i64, scale: i64) {
    let ym_ok = types_step::interval_units_verdict(types_step::IntervalUnitKind::Year, Some(types_step::IntervalUnitKind::Month));
    let ym_bad = types_step::interval_units_verdict(types_step::IntervalUnitKind::Year, Some(types_step::IntervalUnitKind::Day));
    let dur_ym = types_step::duration_to_interval_allowed(true, true);
    let lead_zero = types_step::leading_precision_verdict(0);
    let frac_ten = types_step::fractional_precision_verdict(10);
    let dec = types_step::decimal_cast_spec(Some(precision), Some(scale));
    let txt_num = types_step::comparable_pair_verdict(types_step::ScalarCompareClass::Utf8, types_step::ScalarCompareClass::Numeric);
    let num_txt = types_step::comparable_pair_verdict(types_step::ScalarCompareClass::Numeric, types_step::ScalarCompareClass::Utf8);
    let diff_iv = types_step::comparable_pair_verdict(types_step::ScalarCompareClass::IntervalYM, types_step::ScalarCompareClass::IntervalMDN);
    let dt_dt = types_step::comparable_pair_verdict(types_step::ScalarCompareClass::IntervalDT, types_step::ScalarCompareClass::IntervalDT);
    assert(ym_ok is Valid && ym_bad is YearNeedsMonth);
    assert(!dur_ym);
    assert(lead_zero is BelowMin && frac_ten is AboveMax);
    assert(txt_num is Ok && num_txt is Ok);
    assert(diff_iv is DifferentUnitIntervals && dt_dt is Incompatible);
    match dec {
        types_step::DecimalCastVerdict::Explicit { precision: ep, bit_width, .. } => {
            assert(ep <= types_step::MAX_DECIMAL_PRECISION as i32);
            assert(bit_width == 128u16 || bit_width == 256u16);
        }
        _ => {}
    }
}

/// Evaluator conjunctions absorb left row errors only on a definite right `False`,
/// preserve operand short-circuit ordering, and negate LIKE deterministically.
fn eval_conjunction_and_short_circuit_hold(
    null_is_left: bool, nulls_first: bool, matched: bool, negated: bool,
) {
    let after_row_err = run_step::conjunct_after_left(run_step::ConjunctOutcome::RowError);
    let absorb = run_step::conjunct_resolve_row_error(run_step::ConjunctOutcome::False);
    let fatal_wins = run_step::conjunct_resolve_row_error(run_step::ConjunctOutcome::FatalError);
    let keep_left = run_step::conjunct_resolve_row_error(run_step::ConjunctOutcome::True);
    let sign = run_step::null_ordering_nonnull_sign(null_is_left, nulls_first);
    let is_null_nonnull = run_step::unary_static_result(run_step::UnaryPredKind::IsNullOrUnknown, false, false, false, false);
    let like_res = run_step::like_apply_negation(matched, negated);
    let like_double = run_step::like_apply_negation(like_res, negated);
    let norm_empty = run_step::normalize_output_choice(true, true, false);
    assert(after_row_err is EvalRightAbsorbIfFalse);
    assert(absorb is ReturnFalse && fatal_wins is PropagateRightError && keep_left is PropagateLeftError);
    assert(sign == -1i32 || sign == 1i32);
    assert(is_null_nonnull == Some(false));
    assert(like_double == matched);
    assert(norm_empty is Null);
}

/// SQL parser parameter allocation rejects `$0`, advances anonymous slots monotonically,
/// and guards cacheable-read reservation and snapshot parameter indexing.
fn parse_param_alloc_and_row_use_hold(next_anon: usize, current_count: usize, slot_one_based: usize)
    requires
        next_anon < usize::MAX,
{
    let zero_slot = parse_step::allocate_param_step(next_anon, Some(0));
    let anon_step = parse_step::allocate_param_step(next_anon, None);
    let claimed = parse_step::claim_param_count(current_count, next_anon);
    let explain_cache = parse_step::cacheable_read_bytes_step(true, true, true, 0, 10, 10, 10);
    let semi_only = parse_step::empty_tokens_action(true, true);
    let snap = parse_step::snapshot_param_index(slot_one_based);
    assert(zero_slot is InvalidZeroIndex);
    assert(anon_step matches parse_step::ParamAllocStep::Assigned { index, next_anonymous }
        && index == next_anon && next_anonymous == next_anon + 1);
    assert(claimed >= current_count && claimed >= next_anon + 1);
    assert(explain_cache is None);
    assert(semi_only is TrailingSemiError);
    if slot_one_based == 0 {
        assert(snap is None);
    } else {
        assert(snap == Some((slot_one_based - 1) as usize));
    }
}

/// Session control admission separates transaction end/inspection/work, keeps `COMMIT`
/// after told failure rolling back, and bounds list compaction and SHOW reservations.
fn control_admission_and_list_bounds_hold(
    len: usize, mem_bytes: usize, has_nulls: bool,
) {
    let end_ask = control_step::control_asks_kind(true, true, true, false);
    let insp_ask = control_step::control_asks_kind(false, true, true, false);
    let rb_action = control_step::commit_control_action(true);
    let arity_bad = control_step::copy_target_arity(3);
    let stop_non_commit = control_step::control_stopped_write_maybe_held(false);
    let sel = control_step::selected_list_bound_step(len, mem_bytes, has_nulls);
    let packed_empty = control_step::packed_list_step(true, true, true, true, false, mem_bytes, 0);
    let f32_bytes = control_step::float_list_payload_bytes(0, control_step::FloatListKind::F32);
    assert(end_ask is End && insp_ask is Inspection);
    assert(rb_action is RollbackToldFailure);
    assert(arity_bad is Invalid);
    assert(!stop_non_commit);
    assert(packed_empty is Fallback);
    assert(f32_bytes == Some(control_step::FLOAT_LIST_BASE_BYTES));
    match sel {
        control_step::SelectedListStep::Admit { bound, must_compact } => {
            assert(bound as int <= mem_bytes as int + control_step::RETAINED_LIST_SLACK as int);
            assert(has_nulls ==> must_compact);
        }
        control_step::SelectedListStep::Overflow => {}
    }
}

/// Statement preparation keeps EXPLAIN unshareable, resolves bind-write outcomes
/// disjointly, and enforces exact parameter binding headers and reserve monotonicity.
fn statement_prepare_and_rebind_guards_hold(
    declared_len: usize, undeclared_count: usize, bound_len: usize, source_len: usize,
) {
    let explain_share = statement_step::statement_is_shareable(true, true);
    let dml_no_ret = statement_step::typed_prepare_skips_hints(true, false);
    let hint_utf8 = statement_step::typed_hint_action(false, true);
    let hdr = statement_step::binds_to_header_matches(true, true, true, declared_len, undeclared_count, bound_len);
    let bw_err = statement_step::bind_write_outcome(false, false);
    let bw_unread = statement_step::bind_write_outcome(false, true);
    let miss_oom = statement_step::shared_plan_miss_action(false, false, true);
    let admit = statement_step::source_admit_bytes(source_len);
    assert(!explain_share && dml_no_ret);
    assert(hint_utf8 is InsertUtf8Untyped);
    assert(hdr <==> (declared_len as int + undeclared_count as int == bound_len as int));
    assert(bw_err is PropagateBindError && bw_unread is UnreadableTableError);
    assert(miss_oom is ReturnNone);
    match admit {
        Some(bytes) => { assert(bytes as int == source_len as int + statement_step::SOURCE_ADMIT_OVERHEAD as int); }
        None => { assert(source_len as int + statement_step::SOURCE_ADMIT_OVERHEAD as int > usize::MAX as int); }
    }
}

} // verus!
