//! Cross-step invariants over the pure state-machine and accounting modules carved from
//! `rtdb-fold-persisted` (`live/state/table`, `history`), `rtdb-format` (`ipc/write`, `timeseries`),
//! `rtdb-columnar` (`funded`), `rtdb-blob` (`spaces`), and `rtdb-value` (`list_value`).

use crate::funded_step;
use crate::history_step;
use crate::list_value_step;
use crate::series_step;
use crate::spaces_step;
use crate::table_step;
use crate::write_step;
use vstd::prelude::*;

verus! {

/// Live-table binary-key gating, row bounds, erasure-mask payloads, and relayout field dispatch.
fn table_state_machine_invariants_hold(row: u32, count: usize, entry: usize, acc: usize, key_len: usize) {
    assert(!table_step::binary_keys_eligible(false, false));
    assert(table_step::binary_keys_eligible(true, false));
    assert(!table_step::binary_keys_should_sort(true, 1));
    assert(table_step::binary_keys_should_sort(true, 2));
    assert(!table_step::row_in_table_bounds(row, row));
    assert(!table_step::append_has_new_rows(row, row));
    assert(table_step::system_time_nondecreasing(None, 0));
    assert(!table_step::system_time_nondecreasing(Some(5), 4));
    assert(table_step::mask_carries_payload(false, false, false));
    assert(!table_step::mask_carries_payload(true, false, false));
    assert(!table_step::block_pages_use_recency(true, true));
    assert(!table_step::block_pages_reuse_sources(true, true));
    assert(table_step::copy_error_fallback(true) is ExhaustedFallback);
    assert(table_step::copy_error_fallback(false) is PropagateError);
    assert(table_step::align_field_action(true, true, false, false) is ReuseColumn);
    assert(table_step::align_field_action(true, false, true, false) is AlignOp);
    assert(table_step::align_field_action(false, false, false, true) is SynthesizeNull);
    assert(table_step::align_field_action(false, false, false, false) is Unsupported);
    assert(table_step::put_leg_copy_blocked(true, false, false, 0, false));
    assert(!table_step::put_leg_copy_blocked(false, true, false, 0, false));
    let total = table_step::binary_key_bytes_step(acc, key_len);
    assert(total >= acc);
    if let Some(bytes) = table_step::located_row_bytes_total(count, entry) {
        assert(bytes as int == count as int * entry as int + 256);
    }
}

/// History fold guards, checkpoint claim checks, ceiling watermarks, and reader wait verdicts.
fn history_state_machine_invariants_hold(a: u64, b: u64, c: u64, d: u64, t: i64) {
    assert(!history_step::reflection_in_window(a, a, b));
    assert(!history_step::changed_tables_eligible(None, a));
    assert(!history_step::changed_tables_eligible(Some(a), a));
    assert(!history_step::declares_any_accelerator(true, true));
    assert(!history_step::series_floor_needs_compact(a, a));
    assert(!history_step::series_lineage_mask_blocked(true, true));
    assert(history_step::erasure_within_head(a, a));
    assert(!history_step::host_registers_equal(true, false));
    assert(!history_step::snapshot_family_claimed(false, false, false));
    assert(history_step::claims_disjoint(false, false));
    assert(!history_step::claims_disjoint(true, false));
    assert(!history_step::fold_cut_advances(true, a, a));
    assert(!history_step::fold_cut_advances(false, 0, 1));
    assert(!history_step::fold_edep_valid(true, false));
    assert(history_step::fold_edep_valid(true, true));
    assert(history_step::fold_time_nondecreasing(t, t));
    assert(history_step::wait_cut_verdict(false, a, b, false) is ForeignDatabase);
    assert(history_step::wait_cut_verdict(true, a, a, true) is Ready);
    assert(history_step::wait_cut_verdict(true, 0, 1, true) is Closed);
    assert(history_step::wait_cut_verdict(true, 0, 1, false) is Wait);
    let ceil = history_step::checkpoint_edep_ceiling(a, b, c, d);
    assert(ceil >= a && ceil >= b && ceil >= c && ceil >= d);
}

/// Arrow IPC writer bounds, 64-byte alignment padding, span tracking, and schema prefix states.
fn ipc_write_state_machine_invariants_hold(len: usize, pos: u64, dicts: usize, target: usize, pending: usize, inp: usize) {
    assert(write_step::limited_write_fits(0, 0, 0));
    assert(!write_step::limited_write_fits(u64::MAX, 1, u64::MAX));
    assert(write_step::limited_written_count_valid(len, len));
    assert(write_step::byte_limit_admits_position(pos, pos));
    assert(write_step::stream_is_empty(0, 0));
    assert(!write_step::stream_is_empty(1, 0));
    assert(write_step::sink_buffer_capacity(None) == 0usize);
    assert(write_step::stream_writer_mode(true) is Canonical);
    assert(write_step::stream_writer_mode(false) is Standard);
    assert(write_step::uncompressed_spans_complete(0));
    assert(!write_step::uncompressed_spans_complete(1));
    assert(write_step::schema_frame_target(None) == 8usize);
    assert(write_step::schema_frame_progress(4, 8, None) is NeedMore);
    assert(write_step::schema_frame_progress(8, 8, None) is ParseHeader);
    assert(write_step::schema_frame_progress(16, 16, Some(16)) is Ready);
    let pad = write_step::alignment_padding_64(len);
    assert(pad < 64usize && (len as int + pad as int) % 64 == 0);
    if pending <= target {
        let take = write_step::schema_frame_take(target, pending, inp);
        assert(take <= inp && pending + take <= target);
    }
    if let Some(bound) = write_step::block_bound_bytes(dicts) {
        assert(bound as int == (dicts as int + 1) * 512);
    }
}

/// Time-series block and versioned-retraction bounds, saturation, and payload mode dispatch.
fn timeseries_state_machine_invariants_hold(n: u64, a: u64, b: u64, x: usize, y: usize, last: i64) {
    assert(series_step::retraction_delta_count_fits(n, n));
    assert(series_step::roaring_bitmap_size_fits(n, n));
    assert(series_step::roaring_consumed_exact(n, n));
    assert(series_step::retractions_empty(true, true));
    assert(!series_step::retractions_empty(true, false));
    assert(!series_step::retraction_base_needs_bitmap(true));
    assert(!series_step::delta_bitmap_nonempty(true));
    assert(!series_step::bool_index_in_bounds(x, x));
    assert(!series_step::should_compress_column(true));
    assert(series_step::columns_count_match(x, x));
    assert(series_step::column_payload_mode(false) is BorrowRaw);
    assert(series_step::column_payload_mode(true) is DecompressZstd);
    let upper = series_step::zone_map_upper_bound(last);
    assert(upper >= last);
    let sum_u64 = series_step::payload_bytes_step(a, b);
    assert(sum_u64 >= a && sum_u64 >= b);
    let sum_usize = series_step::block_memory_add(x, y);
    assert(sum_usize >= x && sum_usize >= y);
}

/// Funded allocation/column/batch ownership, relayout classification, and column mutation bounds.
fn funded_state_machine_invariants_hold(a: usize, b: usize, idx: usize, cols: usize, rows: usize) {
    assert(funded_step::allocation_is_empty(0, a));
    assert(funded_step::allocation_is_empty(a, 0));
    assert(funded_step::aligned_block_bytes_valid(a, a));
    assert(!funded_step::buffer_has_backing(0));
    assert(funded_step::run_array_is_empty(0));
    assert(funded_step::relayout_buffer_shared(true, false));
    assert(!funded_step::relayout_buffer_shared(false, false));
    assert(!funded_step::relayout_has_any_buffers(true, true));
    assert(funded_step::relayout_needs_shared_owner(false, true));
    assert(!funded_step::relayout_keep_source_owners(true, true, false));
    assert(funded_step::schema_width_matches(cols, cols));
    assert(funded_step::insert_column_valid(cols, cols, rows, rows));
    assert(!funded_step::replace_column_valid(cols, cols, rows, rows));
    assert(funded_step::sole_owner_kind(0) is Empty);
    assert(funded_step::sole_owner_kind(1) is Sole);
    assert(funded_step::sole_owner_kind(2) is Multiple);
    let desc = funded_step::relayout_descriptors_bytes(a, b);
    assert(desc <= a);
    let mx = funded_step::relayout_max_capacity(a, b);
    assert(mx >= a && mx >= b);
    let _ = idx;
}

/// Mounted blob-space token/key/extent/coverage validation and listing mode selection.
fn spaces_state_machine_invariants_hold(size: usize, mlen: usize, nlen: usize) {
    assert(spaces_step::completion_key_matches(true));
    assert(!spaces_step::completion_key_matches(false));
    assert(spaces_step::upload_token_in_mount(true));
    assert(spaces_step::list_prefix_mode(false) is MountRoot);
    assert(spaces_step::list_prefix_mode(true) is Subprefix);
    assert(!spaces_step::fork_token_matches(true, false));
    assert(spaces_step::fork_completion_contradicts(false, false));
    assert(spaces_step::fork_completion_contradicts(true, true));
    assert(!spaces_step::fork_completion_contradicts(true, false));
    assert(spaces_step::child_key_unreadable_inc(true) == 0u64);
    assert(spaces_step::child_key_unreadable_inc(false) == 1u64);
    assert(spaces_step::space_extent_fits(size, size));
    assert(!spaces_step::retirement_covers_space(true, false));
    assert(spaces_step::lease_namespace_matches(true));
    if mlen <= usize::MAX - nlen {
        assert(spaces_step::pending_marker_len_valid(mlen + nlen, mlen, nlen));
    }
}

/// ListValue bounds, time-bin geometry, element-type classification, and packing dispatch.
fn list_value_state_machine_invariants_hold(len: usize, cap: usize, elem: usize, lower: i128) {
    assert(!list_value_step::index_in_bounds(len, len));
    assert(!list_value_step::float_slice_valid(false, 0, 0, len));
    assert(list_value_step::float_slice_valid(true, 0, len, len));
    assert(!list_value_step::time_bins_width_valid(0));
    assert(list_value_step::time_bins_width_valid(1));
    assert(!list_value_step::time_bins_range_nonempty(lower, lower));
    assert(list_value_step::time_bins_unit(0, 0) == 1_000i128);
    assert(list_value_step::time_bins_unit(1, 0) == 1i128);
    assert(!list_value_step::entity_id_arrow_admissible(true, true, 1));
    assert(list_value_step::observed_numeric_range_valid(0, len, len, true, true));
    assert(!list_value_step::scalar_slice_all_null(true, len, len));
    assert(list_value_step::packed_element_kind(0, 0) is Empty);
    assert(list_value_step::packed_element_kind(3, 3) is AllNull);
    assert(list_value_step::packed_element_kind(3, 1) is MaybeScalar);
    assert(list_value_step::packed_element_kind(3, 0) is Scalar);
    assert(list_value_step::list_lengths_equal(len, len));
    assert(!list_value_step::both_packed_numeric(true, false));
    assert(list_value_step::list_pack_kind(true, true, false, false, true) is AllF32);
    assert(list_value_step::list_pack_kind(false, false, true, true, true) is AllF64);
    assert(list_value_step::list_pack_kind(false, false, false, false, true) is PackedNumeric);
    assert(list_value_step::list_pack_kind(false, false, false, false, false) is GenericValues);
    if let Some(inline) = list_value_step::retained_inline_bytes(cap, elem) {
        assert(inline as int == cap as int * elem as int);
    }
    if let Some(sum) = list_value_step::retained_bytes_add(cap, elem) {
        assert(sum as int == cap as int + elem as int);
    }
}

} // verus!
