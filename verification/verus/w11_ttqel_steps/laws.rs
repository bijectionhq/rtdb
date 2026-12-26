//! Cross-step invariants over the pure state-machine decision modules carved from
//! `rtdb-query-operators` (`mark`, `sort/batches`),
//! `rtdb-lang` (`functions/string`, `functions/temporal`),
//! `rtdb-typed` (`changes`, `query/ranked`),
//! `rtdb-eval` (`run/column`), and
//! `rtdb-typed-memory` (`memory/predecessor`).

use crate::batches_step;
use crate::changes_step;
use crate::column_step;
use crate::mark_step;
use crate::predecessor_step;
use crate::ranked_step;
use crate::string_step;
use crate::temporal_step;
use vstd::prelude::*;

verus! {

/// Mark key routing partitions columns across the probe width, pair ordering enforces
/// probe < width <= build, type admission separates top-level from list-element scalars,
/// and held-frame memory share never exceeds the budget limit.
fn mark_step_invariants_hold(index: usize, probe_width: usize, left: usize, right: usize, limit_bytes: usize) {
    let side = mark_step::mark_row_side_index(index, probe_width);
    if index < probe_width {
        assert(side == mark_step::MarkRowSide::Probe(index));
    } else {
        assert(side == mark_step::MarkRowSide::Candidate((index - probe_width) as usize));
    }
    if let Some((p, b)) = mark_step::order_mark_key_pair(left, right, probe_width) {
        assert(p < probe_width);
        assert((left < right && p == left && b + probe_width == right)
            || (left >= right && p == right && b + probe_width == left));
    }
    let ts_top = mark_step::mark_key_admitted(mark_step::MarkKeyTypeTag::Timestamp, false);
    let ts_child = mark_step::mark_key_admitted(mark_step::MarkKeyTypeTag::Timestamp, true);
    let num_top = mark_step::mark_key_admitted(mark_step::MarkKeyTypeTag::NumericOrBool, false);
    let num_child = mark_step::mark_key_admitted(mark_step::MarkKeyTypeTag::NumericOrBool, true);
    let other_top = mark_step::mark_key_admitted(mark_step::MarkKeyTypeTag::Other, false);
    assert(ts_top && !ts_child && !num_top && num_child && !other_top);
    let share = mark_step::held_frames_memory_share(limit_bytes);
    assert(share <= limit_bytes);
    let bad_key = mark_step::batch_membership_key_valid(true, false, true);
    let not_exceeded = mark_step::build_exceeds_row_limit(10i64, 10i64);
    let turn_done = mark_step::parts_turn_finished(0usize, 5usize, true);
    let strip = mark_step::needs_key_column_strip(2usize, 4usize);
    assert(!bad_key && !not_exceeded && turn_done && strip);
}

/// Sort batch steps keep top-K retention disabled for limit == 0, keep offset slicing in bounds,
/// advance ready spill runs without skipping rows, and slice semantic spans within batch bounds.
fn batches_step_invariants_hold(offset: u64, batch_len: usize, row: usize, rows: usize, limit: usize) {
    let no_top_k = batches_step::top_k_retained_rows(0usize, 100usize, 64usize);
    let retained = batches_step::top_k_retained_rows(3usize, 100usize, 64usize);
    let no_heap = batches_step::top_k_heap_eligible(Some(0usize), retained, true);
    let ordinary_heap = batches_step::top_k_heap_eligible(None, retained, true);
    let preserving = batches_step::top_k_heap_eligible(Some(rows), retained, true);
    assert(ordinary_heap && !preserving);
    let threshold = batches_step::top_k_retained_rows(limit, usize::MAX, batch_len);
    let source = batches_step::block_bound_source(row, 0usize, None, threshold, rows, limit);
    let spilled = batches_step::block_bound_source(row, 1usize, None, threshold, rows, limit);
    let preserved = batches_step::block_bound_source(row, 0usize, Some(0usize), threshold, rows, limit);
    assert(source is Some <==> 0 < limit && limit <= rows);
    assert(spilled is None && preserved is None);
    let prune = batches_step::should_prune_retained_block(threshold, source.is_some(), rows, true);
    assert(prune <==> source is Some);
    let no_spill_mem = batches_step::should_spill_block(true, true, 1000usize, 10usize, false, false, 1000usize, 10usize);
    let no_tail_mem = batches_step::should_spill_tail(true, true, 1000usize, 10usize);
    assert((no_top_k is None) && !no_heap && !no_spill_mem && !no_tail_mem);
    let step = batches_step::offset_batch_step(offset, batch_len);
    if offset > 0 && offset < batch_len as u64 {
        assert(step matches batches_step::OffsetBatchStep::SliceFrom { start } && start > 0 && start < batch_len);
    }
    if row < batch_len {
        let adv = batches_step::run_advance_next_row(row, batch_len);
        if row + 1 == batch_len {
            assert(adv is Drained);
        } else {
            assert(adv == batches_step::RunAdvanceStep::NextRow((row + 1) as usize));
        }
    }
    if rows < limit {
        let sl = batches_step::semantic_slice_step(0usize, batch_len, rows, limit);
        assert(sl.next_offset <= batch_len && sl.count <= limit - rows);
        assert(sl.has_pending ==> rows + sl.count == limit);
        assert(batch_len > 0 ==> sl.count > 0);
    }
    let start = batches_step::SemanticRows { total: 0usize, completed: 0usize, tail: 0usize };
    let first = batches_step::track_semantic_batch(Some(0usize), start, batch_len, 64usize);
    assert(first is Some);
    if let Some(run) = first {
        let page = batches_step::semantic_page_row_count(run, 64usize);
        assert(page == batch_len);
        let more = batches_step::track_semantic_batch(Some(0usize), run, rows, 64usize);
        assert(more is Some <==> batch_len + rows <= usize::MAX);
        if let Some(next) = more {
            let size = batches_step::semantic_page_row_count(next, 64usize);
            assert(size == if batch_len > 64 && rows > 0 { 65int } else { batch_len + rows });
        }
    }
    let msize = batches_step::merge_batch_size(64usize, 10u64);
    let rcnt = batches_step::memory_run_next_count(10usize, 64usize);
    assert(msize == 10usize && rcnt == 10usize);
}

/// String step invariants keep binary substring/trim ranges ordered within bounds, enforce
/// SQL overlay start >= 1 and split_part != 0, and classify FORMAT/STRING_TO_ARRAY modes cleanly.
fn string_step_invariants_hold(len: usize, skip: usize, take: usize, start: usize, raw_end: usize) {
    let end = string_step::binary_trim_end_clamped(start, raw_end);
    assert(end >= start && end >= raw_end);
    let (from, to) = string_step::binary_substring_bounds(len, skip, take);
    assert(from <= to && to <= len);
    let ov_start = string_step::overlay_effective_start(-5i128);
    let ov_len = string_step::overlay_effective_remove_len(-3i128);
    let sql_bad = string_step::sql_overlay_start_valid(0i128);
    let split_bad = string_step::split_part_index_valid(0i128);
    let pos_absent = string_step::position_one_based(None);
    let pos_zero = string_step::position_one_based(Some(0usize));
    assert(ov_start == 1i128 && ov_len == 0i128 && !sql_bad && !split_bad);
    assert(pos_absent == Some(0usize) && pos_zero == Some(1usize));
    let spec_l = string_step::format_specifier_action(Some('L'));
    let spec_bad = string_step::format_specifier_action(Some('x'));
    let null_lit = string_step::format_null_action(spec_l, true);
    let null_str = string_step::format_null_action(string_step::FormatSpecifier::String, true);
    assert((spec_l is Literal) && (spec_bad is Invalid) && (null_lit is EmitNullKeyword) && (null_str is EmitEmpty));
    let bin_ilike = string_step::binary_like_eligible(true, true);
    let bad_esc = string_step::like_escape_valid(true);
    let mode_chars = string_step::string_to_array_mode(true, true, true);
    let mode_empty = string_step::string_to_array_mode(false, true, true);
    assert(!bin_ilike && !bad_esc && (mode_chars is Chars) && (mode_empty is EmptyList));
}

/// Temporal step invariants map clock precisions monotonically, keep decimal scales in `6..=9`,
/// enforce positive truncation quanta and whole-microsecond range-bin strides, and keep prev_month in `1..=12`.
fn temporal_step_invariants_hold(precision: u32, year: i32, month: u8) {
    let u0 = temporal_step::clock_unit_tag(0u32);
    let u3 = temporal_step::clock_unit_tag(3u32);
    let u6 = temporal_step::clock_unit_tag(6u32);
    let u9 = temporal_step::clock_unit_tag(9u32);
    assert((u0 is Second) && (u3 is Millisecond) && (u6 is Microsecond) && (u9 is Nanosecond));
    let _ = precision;
    let b32 = temporal_step::clock_time_bit_width(true);
    let b64 = temporal_step::clock_time_bit_width(false);
    let d9 = temporal_step::timestamp_fraction_digits(temporal_step::ClockUnitTag::Nanosecond);
    let (p, s) = temporal_step::seconds_decimal_shape(d9, temporal_step::epoch_whole_digits(d9));
    assert(b32 == 32u8 && b64 == 64u8 && d9 == 9i32 && s == 9i32 && p == 19i32);
    let mq = temporal_step::interval_month_quantum(temporal_step::IntervalMonthField::Year);
    let cq = temporal_step::interval_clock_quantum(0i64, 1i64);
    let fq = temporal_step::trunc_fraction_quantum(1i64, 1_000i64);
    assert(mq == 12i64 && cq >= 1i64 && fq >= 1i64);
    let loc_same = temporal_step::date_bin_localize_needed(true, true);
    let loc_diff = temporal_step::date_bin_localize_needed(true, false);
    let sv_zero = temporal_step::positive_stride_verdict(0i128);
    let sv_neg = temporal_step::positive_stride_verdict(-1i128);
    let bad_rb = temporal_step::range_bins_stride_micros(500i128);
    let ok_rb = temporal_step::range_bins_stride_micros(2_000i128);
    let bad_orig = temporal_step::range_bins_origin_micros(1i128);
    assert(!loc_same && loc_diff && (sv_zero is Zero) && (sv_neg is Negative));
    assert((bad_rb is None) && ok_rb == Some(2i64) && (bad_orig is None));
    if 1 <= month && month <= 12 && year > i32::MIN {
        let (_, pm) = temporal_step::age_prev_month(year, month);
        assert(1 <= pm && pm <= 12);
    }
}

fn a_projected_delivery_discloses_only_its_address(
    action: changes_step::ChangeActionTag, positioned: bool, receipt: bool, admission: bool,
    place: usize, id: usize, before: usize, limit: usize, ids: bool, all: bool, unfiltered: bool,
) {
    let delivery = changes_step::delivery_shape(action, positioned, receipt, admission, place, id, before, limit);
    let projected = action.admits_projection(ids, all, unfiltered, before);
    let named = action.names_place();
    if delivery.is_ok() && projected {
        assert(positioned ==> receipt);
        assert(named <==> place > 0);
        assert(place <= limit && id <= limit);
        assert(named && id == 0 ==> action is Erased);
        assert(ids ==> before == 0 && !(action is Put) && !(action is InstantSeries));
        assert(before != 0 ==> !ids && (action is Put || action is Delete));
        assert(action is InstantSeries ==> all && unfiltered);
    }
}

/// Changes step invariants keep series byte accounting above the header floor, enforce
/// erase-reader emptiness, protect incomplete series/masked column projections, and clamp history limits >= 1.
fn changes_step_invariants_hold(limit: usize, unit_len: usize) {
    let total = changes_step::series_event_total_bytes(1usize, 1usize, 0usize, 0usize, 0usize, 0usize, 0usize);
    let entry = changes_step::series_unit_entry_bytes(unit_len);
    assert(total >= 128usize && entry >= 32usize);
    let empty_lbl = changes_step::erase_reader_tag(changes_step::RowAccessTag::Labels, true);
    let non_empty_lbl = changes_step::erase_reader_tag(changes_step::RowAccessTag::Labels, false);
    let rem_place = changes_step::erased_row_remains_tag(true, false, Some(true));
    assert((empty_lbl is Nothing) && (non_empty_lbl is Labels) && rem_place == changes_step::RemainsTag::Place(false));
    let selected = changes_step::transition_selection(false, true, limit);
    let matched = changes_step::transition_matches(changes_step::ChangeActionTag::Delete, limit != 0);
    assert((selected && (matched is Some)) <==> limit == 1usize);
    assert(matched matches Some(count) ==> count == 1u32);
    let coal_schema = changes_step::coalescing_key_applicable(changes_step::ChangeActionTag::Schema);
    let coal_put = changes_step::coalescing_key_applicable(changes_step::ChangeActionTag::Put);
    let any_schema = changes_step::matching_is_anywhere(changes_step::ChangeActionTag::Schema, false);
    let any_addr_nonempty = changes_step::matching_is_anywhere(changes_step::ChangeActionTag::ErasedAddress, false);
    let adm_wrong_table = changes_step::matching_table_and_place_admitted(false, true, true);
    let skip_del = changes_step::matching_ids_delete_skipped(true, true, true);
    let clr_erased = changes_step::matching_clears_before(false, changes_step::ChangeActionTag::Erased);
    assert(!coal_schema && coal_put && any_schema && !any_addr_nonempty && !adm_wrong_table && skip_del && clr_erased);
    let ser_inc = changes_step::series_projection_incomplete(true, false, false, false);
    let mask_inc = changes_step::masked_columns_incomplete(true, true, true, true);
    let cell_bad = changes_step::projected_cell_valid(false, true, false);
    let end_open = changes_step::valid_end_bound(None);
    let eff = changes_step::visible_history_effective_limit(limit);
    let end_del_filtered = changes_step::end_action_is_unfiltered_non_delete(false, true);
    assert(ser_inc && mask_inc && !cell_bad && end_open == i64::MAX && eff >= 1usize && !end_del_filtered);
}

/// A filtered continuation needs a region. Even there the previous hit cannot recur.
fn only_regions_admit_hidden_candidates(order: ranked_step::RankedPageOrder, fresh: bool) {
    let native = ranked_step::page_order(order);
    let empty = ranked_step::projected_end(order, Some(None));
    let other = ranked_step::projected_end(order, Some(Some(false)));
    let last = ranked_step::projected_end(order, Some(Some(true)));
    let repeated = ranked_step::projected_hit(ranked_step::ProjectedStep::Region { repeated: true, fresh });
    let tied = ranked_step::projected_hit(ranked_step::ProjectedStep::Ordered(Some(false)));
    assert(last && !repeated && !tied);
    assert(empty == other && (empty == (order is SpatialRegion)));
    assert(empty ==> native is Spatial);
}

/// Ranked step invariants preserve overhead-added page sizes, bound first-batch hydration by available rows,
/// separate Row/Slice/Version equal-prefix cursor rules, and guard recall indices in bounds.
fn ranked_step_invariants_hold(limit: usize, available: usize, required: usize, held_len: usize, cursor_vf: i64) {
    let score_bad = ranked_step::ranked_score_valid(false, true);
    let region = ranked_step::ranked_identity(true, true, true, false, false, 1, 1, 1);
    let missing_leg = ranked_step::ranked_identity(true, false, true, false, true, 1, 1, 1);
    let leaf = ranked_step::ranked_position(region, true, 1);
    let distance = ranked_step::ranked_position(region, false, 1);
    let changed = ranked_step::ranked_successor(leaf, true, false, true);
    let repeat = ranked_step::ranked_successor(leaf, true, true, false);
    assert(leaf && !distance && !missing_leg && !changed && !repeat);
    let sp_cap = ranked_step::ranked_order_max_hits(true, 1000usize, 128usize);
    let rk_cap = ranked_step::ranked_order_max_hits(false, 1000usize, 128usize);
    assert(!score_bad && sp_cap == 1000usize && rk_cap == 128usize);
    let fb = ranked_step::first_batch_window_len(limit, available, false);
    assert(fb <= available);
    let row_eq = ranked_step::may_include_equal_prefix(ranked_step::AfterKind::Row, None, cursor_vf);
    let slice_eq = ranked_step::may_include_equal_prefix(ranked_step::AfterKind::Slice, Some(cursor_vf), cursor_vf);
    let ver_eq = ranked_step::may_include_equal_prefix(ranked_step::AfterKind::Version, Some(cursor_vf), cursor_vf);
    assert(!row_eq && !slice_eq && ver_eq);
    if let Some(idx) = ranked_step::recall_bound_index(required, held_len) {
        assert(idx < held_len && idx + 1 == required);
    }
    let cap_none = ranked_step::page_byte_capacity(Some(100u64), None);
    let cap_sub = ranked_step::page_byte_capacity(Some(100u64), Some(40u64));
    assert(cap_none == Some(0u64) && cap_sub == Some(60u64));
}

/// Column step invariants keep scalar materialization total, keep chunk upper bounds within `len`,
/// block polymorphic columns from direct kernels, and enforce lossless cast widening.
fn column_step_invariants_hold(start: usize, len: usize) {
    let p0 = column_step::materialize_scalar_plan(0usize);
    let p1 = column_step::materialize_scalar_plan(1usize);
    let p2 = column_step::materialize_scalar_plan(2usize);
    assert((p0 is Empty) && (p1 is Single) && (p2 is Broadcast));
    let null_zero = column_step::field_is_nullable(0usize);
    let direct_nothing = column_step::read_vector_direct_nullable(true, 5usize);
    let inv_not_null = column_step::unary_is_null_inverts(true);
    let u_poly = column_step::unary_column_kernel_eligible(true, true);
    let b_pred = column_step::binary_column_kernel_eligible(true, true, false, false);
    let dem_eq = column_step::demand_covers_all_rows(len, len);
    assert(!null_zero && !direct_nothing && !inv_not_null && !u_poly && !b_pred && dem_eq);
    if start <= len {
        let end = column_step::chunk_end_offset(start, len);
        assert(start <= end && end <= len);
    }
    let narrow_i32 = column_step::cast_widening_safe(column_step::WidenTargetTag::I32, column_step::WidenSourceTag::Int64);
    let wide_i64 = column_step::cast_widening_safe(column_step::WidenTargetTag::I64, column_step::WidenSourceTag::Int32);
    let dec_def = column_step::decimal_cast_preserved(true, 10i32, 2i32, 64u16, 18i32, 4i32, 128u16);
    let dec_mismatch = column_step::decimal_cast_preserved(false, 10i32, 2i32, 64u16, 18i32, 4i32, 128u16);
    assert(!narrow_i32 && wide_i64 && dec_def && !dec_mismatch);
}

/// Predecessor step invariants keep expiry windows strictly ordered, clamp expiry lookup below `i64::MAX`,
/// reject layout witnesses past `head`, and separate total vs non-total answer replay triggers.
fn predecessor_step_invariants_hold(since_time: i64, commit_time: i64, lookup_time: i64) {
    let direct_one = predecessor_step::probed_rows_direct_lookup(1usize);
    let direct_two = predecessor_step::probed_rows_direct_lookup(2usize);
    let no_scan = predecessor_step::guard_table_needs_unit_scan(true, false, false);
    let skip_exp = predecessor_step::unchanged_at_head_skips_history(5u64, 5u64, true);
    let hist_ok = predecessor_step::history_empty_is_ok(5u64, 6u64);
    assert(direct_one && !direct_two && !no_scan && !skip_exp && !hist_ok);
    if let Some(lo) = predecessor_step::expiring_window_open(since_time, commit_time) {
        assert(lo == since_time + 1 && lo <= commit_time);
    }
    let clamped = predecessor_step::expiry_lookup_time_clamped(lookup_time);
    assert(clamped <= i64::MAX - 1);
    let upper_max = predecessor_step::unique_slice_upper_bound(i64::MAX);
    let closed_bad = predecessor_step::unit_binding_closed_at_anchor(false, true);
    let rcpt_bad = predecessor_step::receipt_context_matches(true, false);
    let holder_bad = predecessor_step::scoped_holder_admitted(true, false);
    let lw_past_head = predecessor_step::layout_witness_context_valid(true, true, 10u64, 9u64);
    let lw_diff = predecessor_step::layout_witness_unchanged(true, false);
    let tot_no_erase = predecessor_step::answer_event_triggers_replay(true, false, true, true, false, true, false);
    let end_none = predecessor_step::ended_deadlines_triggered(false, false);
    assert(upper_max == i64::MAX && !closed_bad && !rcpt_bad && !holder_bad && !lw_past_head && !lw_diff && !tot_no_erase && !end_none);
}

} // verus!
