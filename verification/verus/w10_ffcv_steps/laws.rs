//! Cross-step invariants over the pure state-machine, validation, framing, and accounting
//! modules carved from `rtdb-catalog` (`cold_manifest`), `rtdb-format` (`table_keys`, `zone_map`,
//! `ipc/admission`), `rtdb-columnar` (`documents/batch`), `rtdb-value` (`order`), and
//! `rtdb-fold-persisted` (`meta/fold_meta`, `persisted/read_set/reader`).

use crate::admission_step;
use crate::batch_step;
use crate::cold_manifest_step;
use crate::fold_meta_step;
use crate::order_step;
use crate::reader_step;
use crate::table_keys_step;
use crate::zone_map_step;
use vstd::prelude::*;

verus! {

/// Cold manifest source consistency, time/count bounds, settlement monotonicity, and wire tags.
fn cold_manifest_state_machine_invariants_hold(a: u64, b: u64, t: i64, n: usize) {
    assert(cold_manifest_step::source_matches_entry(true, true, true, true, true));
    assert(!cold_manifest_step::source_matches_entry(false, true, true, true, true));
    assert(cold_manifest_step::time_bounds_valid(t, t, t, t));
    assert(!cold_manifest_step::entry_count_valid(0, 256));
    assert(cold_manifest_step::entry_count_valid(1, 256));
    assert(cold_manifest_step::entry_count_valid(256, 256));
    assert(!cold_manifest_step::entry_count_valid(257, 256));
    assert(cold_manifest_step::manifest_version_valid(4, 4));
    assert(!cold_manifest_step::manifest_version_valid(3, 4));
    assert(!cold_manifest_step::needs_erasure_settlement(a, a));
    let adv = cold_manifest_step::advance_settled_version(a, b);
    assert(adv >= a && adv >= b);
    let tot = cold_manifest_step::saturating_byte_total(a, b);
    assert(tot >= a && tot >= b);
    assert(cold_manifest_step::option_tag_kind(0) is None);
    assert(cold_manifest_step::option_tag_kind(1) is Some);
    assert(cold_manifest_step::option_tag_kind(2) is Invalid);
    assert(cold_manifest_step::str_len_fits(n, n));
    assert(cold_manifest_step::read_through_action(true, false, true) is MergeBackfills);
    assert(cold_manifest_step::read_through_action(true, true, true) is KeepFollowed);
    assert(cold_manifest_step::replace_summary_verdict(false, true) is MissingOld);
    assert(cold_manifest_step::replace_summary_verdict(true, true) is DuplicateNew);
    assert(cold_manifest_step::replace_summary_verdict(true, false) is Apply);
    assert(cold_manifest_step::extra_referenced_object(false, false));
    assert(!cold_manifest_step::extra_referenced_object(true, false));
}

/// Table key format classification, path-component guards, trie/pack bounds, and ObjectId hex checks.
fn table_keys_state_machine_invariants_hold(ord: u64, nth: u64, n: usize, id: u32) {
    assert(table_keys_step::format_from_ext(true, true) is Parquet);
    assert(table_keys_step::format_from_ext(false, true) is ArrowIpc);
    assert(table_keys_step::format_from_ext(false, false) is Unknown);
    assert(table_keys_step::path_component_valid(false, false, false));
    assert(!table_keys_step::path_component_valid(true, false, false));
    assert(table_keys_step::artefact_packed_matches(true, true));
    assert(!table_keys_step::artefact_packed_matches(true, false));
    assert(!table_keys_step::compacted_level_valid(0));
    assert(table_keys_step::compacted_level_valid(1));
    assert(table_keys_step::trie_key_parts_valid(true, false));
    assert(!table_keys_step::trie_key_parts_valid(true, true));
    if let Some(sum) = table_keys_step::beside_ordinal(ord, nth) {
        assert(sum as int == ord as int + nth as int);
    }
    assert(table_keys_step::read_key_exact(n, n, true, false));
    assert(!table_keys_step::read_key_exact(n, n, false, false));
    assert(table_keys_step::artefact_pack_valid(2, 8, 512, false, true));
    assert(!table_keys_step::artefact_pack_valid(1, 8, 10, false, true));
    assert(table_keys_step::owner_parse_kind(true, false) is Pack);
    assert(table_keys_step::owner_parse_kind(false, true) is Group);
    assert(table_keys_step::owner_parse_kind(false, false) is Trie);
    assert(table_keys_step::object_id_hex_valid(64, true, false));
    assert(!table_keys_step::object_id_hex_valid(63, true, false));
    assert(table_keys_step::pack_members_len_valid(8, 8));
    assert(table_keys_step::artefact_record_names(id, id, true));
}

/// Zone-map flag predicates, closed-unit query compilation, observation routing, and label cells.
fn zone_map_state_machine_invariants_hold(mask: u64) {
    assert(zone_map_step::covers_labels_valid(true, true, 0u32, 1u32));
    assert(!zone_map_step::covers_labels_valid(true, true, 1u32, 1u32));
    assert(zone_map_step::page_is_empty(2u32, 2u32));
    assert(!zone_map_step::page_is_empty(0u32, 2u32));
    assert(!zone_map_step::may_contain_units_check(true, true));
    assert(zone_map_step::may_contain_units_check(false, true));
    assert(!zone_map_step::closed_units_enabled(true));
    assert(zone_map_step::compile_closed_unit_bloom(false, mask) == 0u64);
    assert(zone_map_step::compile_closed_unit_bloom(true, mask) == mask);
    assert(zone_map_step::stored_events_is_empty(0));
    assert(!zone_map_step::stored_events_is_empty(1));
    assert(zone_map_step::observe_label_valid(false, true));
    assert(zone_map_step::observe_op_kind(true, false) is Put);
    assert(zone_map_step::observe_op_kind(false, true) is Erase);
    assert(zone_map_step::observe_op_kind(false, false) is Control);
    assert(!zone_map_step::place_bytes_valid(true));
    assert(zone_map_step::cell_label_present(false, false));
    assert(!zone_map_step::cell_label_present(true, false));
    assert(zone_map_step::shares_compact_slots(false, false));
    assert(!zone_map_step::shares_compact_slots(true, false));
    assert(zone_map_step::decision_may_match(true));
}

/// Arrow IPC admission bounds, block consistency checks, stream termination, and codec sizing.
fn ipc_admission_state_machine_invariants_hold(a: usize, b: usize, c: usize) {
    if let Some(r) = admission_step::footer_reserve_bound(a) {
        assert(r as int == a as int * 2 + 65_536);
    }
    if let Some(f) = admission_step::file_footer_bound(a) {
        assert(f as int == a as int * 64 + 65_536);
    }
    let enc = admission_step::footer_encoded_bytes(a);
    assert(enc >= a);
    assert(admission_step::block_header_fits(a, a));
    assert(admission_step::block_kind_matches(true, true));
    assert(admission_step::block_body_length_matches(a, a));
    assert(admission_step::message_body_fits(a, a));
    assert(admission_step::null_batch_fast_path(true, true, true, true, true));
    assert(!admission_step::null_batch_fast_path(false, true, true, true, true));
    assert(admission_step::stream_end_marker_valid(false, a, b));
    assert(admission_step::stream_end_marker_valid(true, a, a));
    assert(admission_step::stream_eof_valid(false));
    assert(!admission_step::stream_eof_valid(true));
    assert(admission_step::codec_workspace_for_kind(0) == Some(67_108_864usize));
    assert(admission_step::codec_workspace_for_kind(1) == Some(1_048_576usize));
    assert(admission_step::codec_workspace_for_kind(2) is None);
    if let Some(s) = admission_step::checked_allocation_add(a, b) {
        assert(s as int == a as int + b as int);
    }
    if let Some(p) = admission_step::checked_allocation_mul(a, b) {
        assert(p as int == a as int * b as int);
    }
    if let Some(m) = admission_step::stream_metadata_entry_bytes(a, b) {
        assert(m as int == 512 + (a as int + b as int) * 8);
    }
    if let Some(f) = admission_step::schema_field_base_bytes(a, b, c) {
        assert(f as int == 2048 + c as int * 16 + (a as int + b as int) * 8);
    }
}

/// Columnar document batch builder capacity, presence/null inclusion, bitmap/offset layout, and bounds.
fn document_batch_state_machine_invariants_hold(a: usize, b: usize, off: i32) {
    assert(batch_step::next_row_capacity(0) == Some(4usize));
    assert(batch_step::next_row_capacity(4) == Some(8usize));
    assert(batch_step::rows_need_grow(a, a));
    assert(batch_step::builder_cell_kept(false, true));
    assert(!batch_step::builder_cell_kept(true, true));
    assert(batch_step::unique_columns_match(a, a));
    assert(batch_step::presence_len_matches(a, a));
    assert(batch_step::is_bottom_field(true, false));
    assert(!batch_step::is_bottom_field(true, true));
    assert(batch_step::preserve_null_cell(false, false, false));
    assert(batch_step::preserve_null_cell(false, true, true));
    assert(!batch_step::preserve_null_cell(false, true, false));
    assert(batch_step::include_arrow_child(false, false, false, true));
    assert(!batch_step::include_arrow_child(false, false, true, true));
    assert(batch_step::float_convert_depth_ok(128, 128));
    assert(!batch_step::float_convert_depth_ok(129, 128));
    assert(batch_step::float_list_depth_ok(128, 128, true));
    assert(!batch_step::float_list_depth_ok(128, 128, false));
    assert(batch_step::all_null_column(a, a));
    assert(batch_step::whole_bitmap_valid(0, 1, 8));
    assert(batch_step::whole_bitmap_valid(0, 2, 9));
    assert(!batch_step::whole_bitmap_valid(1, 1, 8));
    assert(batch_step::offsets_exact(1, 0, true, true));
    assert(!batch_step::offsets_exact(0, 0, true, true));
    assert(batch_step::fixed_width_exact(4, 8, 32));
    if let Some(n) = batch_step::next_doc_offset(off, a) {
        assert(n as int == off as int + a as int);
    }
    assert(batch_step::single_page_passthrough(false, false, true, false));
    assert(!batch_step::single_page_passthrough(false, false, true, true));
    if let Some(p) = batch_step::patch_param_bound(a, b) {
        assert(p as int == a as int + b as int * 32 + 8192);
    }
    if let Some(c) = batch_step::copy_column_base_bound(a, b) {
        assert(c as int == a as int * 64 + b as int * 64 + 4096);
    }
}

/// OrderKey bounds, union child selection, negative-zero bit recognition, and predicate dispatch.
fn order_state_machine_invariants_hold(row: usize, off: usize, rank: u8) {
    assert(!order_step::row_in_array_bounds(row, row));
    assert(order_step::union_child_row(true, off, row) == off);
    assert(order_step::union_child_row(false, off, row) == row);
    assert(order_step::ts_range_len_valid(2));
    assert(!order_step::ts_range_len_valid(1));
    assert(order_step::is_negative_zero_f16(0x8000u16));
    assert(!order_step::is_negative_zero_f16(0u16));
    assert(order_step::is_negative_zero_f32(0x8000_0000u32));
    assert(!order_step::is_negative_zero_f32(0u32));
    assert(order_step::is_negative_zero_f64(0x8000_0000_0000_0000u64));
    assert(!order_step::is_negative_zero_f64(0u64));
    assert(order_step::arrow_cell_is_null(true, false));
    assert(!order_step::arrow_cell_is_null(false, false));
    assert(order_step::predicate_pair_has_null(false, true));
    assert(!order_step::cross_family_bytes(rank, rank));
    assert(order_step::extremum_needs_zeros(true));
    assert(order_step::bound_precedes(true));
    assert(order_step::decimal_bytes_empty(0));
    assert(order_step::day_uses_utc_fast_path(true));
    assert(order_step::timestamp_needs_calendar_check(false));
    assert(!order_step::timestamp_needs_calendar_check(true));
}

/// Fold metadata range checks, definition windows, erase-birth gates, sighting modes, and limits.
fn fold_meta_state_machine_invariants_hold(a: u64, b: u64, t: i64, n: usize) {
    assert(fold_meta_step::count_range_unbounded(false, false));
    assert(!fold_meta_step::count_range_unbounded(true, false));
    assert(fold_meta_step::count_range_check_verdict(true, true, false, true) is InvalidBounds);
    assert(fold_meta_step::count_range_check_verdict(false, true, true, false) is Ok);
    assert(fold_meta_step::count_range_check_verdict(false, false, true, true) is CompoundRange);
    assert(fold_meta_step::count_range_check_verdict(false, false, false, false) is NonByteIndex);
    assert(fold_meta_step::count_range_check_verdict(false, false, false, true) is Ok);
    assert(fold_meta_step::carried_is_empty(true, true));
    assert(fold_meta_step::defined_carry_index(false, false, true));
    assert(!fold_meta_step::defined_carry_index(true, false, true));
    assert(fold_meta_step::defined_wire_kind(true, false) is Carrying);
    assert(fold_meta_step::defined_wire_kind(true, true) is Timed);
    assert(fold_meta_step::defined_wire_kind(false, false) is Untimed);
    assert(fold_meta_step::defined_reached_by(true, true));
    assert(!fold_meta_step::definition_in_window(true, a, a, b));
    assert(!fold_meta_step::definition_strictly_after(true, a, a));
    assert(!fold_meta_step::erase_after_birth(a, a));
    assert(fold_meta_step::left_erase_effective(None, a));
    assert(fold_meta_step::left_erase_effective(Some(a), a));
    assert(fold_meta_step::same_erase_history_check(true, true, true));
    assert(!fold_meta_step::closing_in_resolved_window(None, a, b));
    assert(!fold_meta_step::closing_in_resolved_window(Some(a), a, b));
    assert(fold_meta_step::sighting_decision(false, true) is ReadGroup);
    assert(fold_meta_step::sighting_decision(true, true) is Outside);
    assert(fold_meta_step::sighting_decision(true, false) is Unread);
    assert(fold_meta_step::census_floor_timestamp(None, t) == t);
    let fl = fold_meta_step::census_floor_timestamp(Some(t), t);
    assert(fl == t);
    assert(!fold_meta_step::register_limit_exceeded(n, n));
}

/// Read-set reader seek batch sizing, prefetch windows, waiting-key bytes, and query routing.
fn reader_state_machine_invariants_hold(n: usize, cap: usize, key: usize) {
    assert(!reader_step::range_uses_shared_pass(8));
    assert(reader_step::range_uses_shared_pass(9));
    assert(reader_step::prefetch_window_size(true, Some(2), 8) == 2usize);
    assert(reader_step::prefetch_window_size(false, Some(2), 8) == 8usize);
    let doubled = reader_step::spent_search_step(n, cap);
    assert(doubled <= cap);
    assert(reader_step::use_nomination_prefetch(false, 2, 2));
    assert(!reader_step::use_nomination_prefetch(true, 4, 4));
    assert(reader_step::seek_skip_entry(Some(0), false));
    assert(!reader_step::seek_skip_entry(Some(1), false));
    let added = reader_step::waiting_keys_add_bytes(n, key, 96);
    assert(added >= n);
    let rem = reader_step::waiting_keys_remove_bytes(n, key, 1, 96);
    assert(rem <= n);
    assert(reader_step::feed_probe_required(2, false));
    assert(!reader_step::feed_probe_required(1, false));
    assert(reader_step::effective_seek_query_mode(true, true, true, true) is AugmentQuery);
    assert(reader_step::effective_seek_query_mode(true, false, true, true) is BorrowQuery);
    assert(reader_step::effective_seek_query_mode(false, false, true, true) is UnrestrictedClosed);
    assert(reader_step::effective_seek_query_mode(false, false, true, false) is None);
    assert(reader_step::seek_versions_mode(true, false) is VisibleAt);
    assert(reader_step::seek_versions_mode(false, false) is VisibleAll);
    assert(reader_step::plain_iid_chunk_valid(true, true));
    assert(!reader_step::plain_iid_chunk_valid(true, false));
    assert(reader_step::open_history_missing_entry(false, false));
    assert(!reader_step::open_history_missing_entry(false, true));
}

} // verus!
