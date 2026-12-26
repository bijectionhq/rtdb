//! Cross-step invariants over the pure state-machine, validation, bounds, and accounting
//! modules carved from `rtdb-fold-persisted` (`index`, `live/transaction`, `history/snapshots`,
//! `catalog/pages/tables`), `rtdb-index` (`projection`, `router`), `rtdb-value` (`numeric_list`),
//! `rtdb-columnar` (`cell`), and `rtdb-format` (`parquet/read`).

use crate::cell_step;
use crate::numeric_list_step;
use crate::projection_step::{self, OrderedVariant};
use crate::read_step;
use crate::router_step;
use crate::section_step;
use crate::snapshots_step;
use crate::tables_step;
use crate::transaction_step;
use vstd::prelude::*;

verus! {

/// Physical index section coverage, caching, occupancy fork-cap, and scan-front ordering laws.
fn section_state_machine_invariants_hold(a: u64, b: u64, base: usize, overhead: usize) {
    assert(section_step::failure_replaces_stalled(false, false, false));
    assert(section_step::failure_replaces_stalled(true, false, true));
    assert(!section_step::failure_replaces_stalled(true, true, true));
    assert(section_step::cold_manifest_counts(true, true, true));
    assert(!section_step::cold_manifest_counts(false, true, true));
    let sum = section_step::saturating_add_u64(a, b);
    assert(sum >= a && sum >= b);
    assert(!section_step::cold_coverage_uncovered(0));
    assert(section_step::cold_coverage_uncovered(1));
    assert(section_step::paged_fronts_allowed(true, false));
    assert(!section_step::paged_fronts_allowed(true, true));
    assert(!section_step::try_full_cache_allowed(0, 0));
    assert(section_step::try_full_cache_allowed(1024, 512));
    let charge = section_step::resident_section_bytes(base, overhead);
    assert(charge >= 1usize);
    assert(section_step::cache_insert_eligible(64, 128, true));
    assert(!section_step::cache_insert_eligible(64, 128, false));
    assert(section_step::use_ranged_decode(true, false));
    assert(!section_step::use_ranged_decode(true, true));
    assert(!section_step::occupancy_entry_exceeds_valid_limit(10, None));
    assert(!section_step::occupancy_entry_exceeds_valid_limit(10, Some(10)));
    assert(section_step::occupancy_entry_exceeds_valid_limit(11, Some(10)));
    assert(section_step::signed_entry_visible_at_cut(a, a, false));
    assert(!section_step::signed_entry_visible_at_cut(a, a, true));
    assert(section_step::stop_is_nearer(false, true, false, false));
    assert(section_step::stop_is_nearer(true, true, true, false));
    assert(!section_step::stop_is_nearer(true, false, true, false));
}

/// Live transaction staging, admission guards, memory charges, and overlay visibility laws.
fn transaction_state_machine_invariants_hold(doc: usize, adm: usize, s: usize, t: usize) {
    assert(transaction_step::event_accepts_admission(false, false));
    assert(!transaction_step::event_accepts_admission(true, false));
    assert(!transaction_step::event_accepts_admission(false, true));
    assert(transaction_step::delete_event_accepts_units(false, true));
    assert(!transaction_step::delete_event_accepts_units(true, true));
    assert(transaction_step::event_positions_unassigned(0, false));
    assert(!transaction_step::event_positions_unassigned(1, false));
    assert(!transaction_step::event_positions_unassigned(0, true));
    if let Some(bytes) = transaction_step::event_admission_bytes(doc, adm, s, t) {
        assert(bytes as int == doc as int + adm as int + 4096 + s as int + t as int);
    }
    if let Some(hdr) = transaction_step::batch_header_reservation_bytes(s, t) {
        assert(hdr as int == s as int + t as int + 4096);
    }
    assert(!transaction_step::batch_has_rows(0));
    assert(transaction_step::batch_has_rows(1));
    assert(transaction_step::batch_can_concat(false));
    assert(!transaction_step::batch_can_concat(true));
    assert(transaction_step::table_visible_in_buffer(true, false));
    assert(!transaction_step::table_visible_in_buffer(false, false));
    assert(transaction_step::segment_is_current(true, true));
    assert(!transaction_step::segment_is_current(true, false));
    assert(transaction_step::sql_column_conflicts(true, false));
    assert(!transaction_step::sql_column_conflicts(true, true));
    assert(transaction_step::column_type_unchanged(true, true));
    assert(!transaction_step::column_type_unchanged(false, true));
    assert(transaction_step::placement_requires_declaration(false));
    assert(!transaction_step::placement_requires_declaration(true));
}

/// Register snapshot codec narrowing, partition, raised-floor, erase ordering, and domain laws.
fn snapshots_state_machine_invariants_hold(v: u64) {
    assert(snapshots_step::cap_index_u32(0) == Some(0u32));
    assert(snapshots_step::restore_cap_count_valid(2, 5, false));
    assert(!snapshots_step::restore_cap_count_valid(6, 5, false));
    assert(!snapshots_step::restore_cap_count_valid(2, 5, true));
    assert(snapshots_step::raised_floor_fields_state(false, false) is Absent);
    assert(snapshots_step::raised_floor_fields_state(true, true) is Complete);
    assert(snapshots_step::raised_floor_fields_state(true, false) is Partial);
    assert(!snapshots_step::reflected_version_valid(0));
    assert(snapshots_step::reflected_version_valid(1));
    assert(snapshots_step::applied_erase_ascending(true, true, v, v));
    assert(!snapshots_step::applied_erase_ascending(false, false, v, v));
    assert(snapshots_step::kept_count_has_unsupported_origin(true, false));
    assert(!snapshots_step::kept_count_has_unsupported_origin(false, false));
    assert(snapshots_step::kept_count_rows_valid(1, false));
    assert(!snapshots_step::kept_count_rows_valid(0, false));
    assert(!snapshots_step::kept_count_rows_valid(1, true));
    assert(snapshots_step::definition_history_valid(false, true));
    assert(!snapshots_step::definition_history_valid(true, true));
    assert(snapshots_step::domain_partition_valid(false, true));
    assert(!snapshots_step::domain_partition_valid(false, false));
    assert(snapshots_step::stage_owner_len_valid(64, 64));
    assert(!snapshots_step::stage_owner_len_valid(65, 64));
    assert(snapshots_step::decimal_bit_width_u16(256) == Some(256u16));
    assert(snapshots_step::decimal_bit_width_u16(u32::MAX) is None);
    assert(snapshots_step::time_bit_width_u8(64) == Some(64u8));
    assert(snapshots_step::time_bit_width_u8(256) is None);
}

/// Catalog table-page refcount, residency, pin matching, pruning horizon, and cold admission laws.
fn tables_state_machine_invariants_hold(c: usize, h: i64, v: u64) {
    assert(tables_step::refcount_decrement(0) == 0usize);
    assert(tables_step::refcount_decrement(3) == 2usize);
    assert(tables_step::refcount_is_zero(0));
    assert(!tables_step::refcount_is_zero(1));
    assert(tables_step::table_slot_equal(true, true));
    assert(!tables_step::table_slot_equal(true, false));
    assert(tables_step::table_page_changed(false));
    assert(!tables_step::table_page_changed(true));
    assert(tables_step::leaf_unchanged(true, false, false));
    assert(tables_step::leaf_unchanged(false, true, true));
    assert(!tables_step::leaf_unchanged(false, true, false));
    assert(tables_step::replacement_matches_catalog(true, true));
    assert(!tables_step::replacement_matches_catalog(false, true));
    assert(tables_step::publication_pin_matches(true, true));
    assert(!tables_step::publication_pin_matches(true, false));
    assert(tables_step::history_floor_covers_horizon(h, h, true));
    assert(!tables_step::history_floor_covers_horizon(h, h, false));
    assert(tables_step::table_needs_pruning_check(None, h));
    assert(!tables_step::table_needs_pruning_check(Some(h), h));
    assert(tables_step::table_retiring_eligible(64, 64));
    assert(!tables_step::table_retiring_eligible(63, 64));
    assert(tables_step::cold_admitted_version(true, v) == v);
    assert(tables_step::cold_admitted_version(false, v) == 0u64);
    assert(tables_step::resident_tries_allowed(false, false));
    assert(tables_step::resident_tries_allowed(true, true));
    assert(!tables_step::resident_tries_allowed(true, false));
    assert(c == 0usize ==> tables_step::refcount_is_zero(tables_step::refcount_decrement(c)));
}

/// Index projection tag uniqueness, dimension/decimal validation, capacity hints, and one-bit code laws.
fn projection_state_machine_invariants_hold(p: usize, id: usize, n: u32) {
    let t_rows = projection_step::ordered_kind_tag(OrderedVariant::Rows);
    let t_total = projection_step::ordered_kind_tag(OrderedVariant::Total);
    let t_sliced = projection_step::ordered_kind_tag(OrderedVariant::SlicedRows);
    let t_kept = projection_step::ordered_kind_tag(OrderedVariant::KeptTotal);
    let t_sql = projection_step::ordered_kind_tag(OrderedVariant::SqlRows);
    let t_exp0 = projection_step::ordered_kind_tag(OrderedVariant::ExpiryFolded { keeps_erased: false });
    let t_exp1 = projection_step::ordered_kind_tag(OrderedVariant::ExpiryFolded { keeps_erased: true });
    assert(t_rows == 1u8 && t_total == 5u8 && t_sliced == 6u8 && t_kept == 7u8 && t_sql == 13u8 && t_exp0 == 9u8 && t_exp1 == 10u8);
    assert(projection_step::cell_path_len_u8(12) == 12u8);
    assert(projection_step::cell_path_len_u8(300) == u8::MAX);
    assert(projection_step::vector_dimensions_valid(1, 4096));
    assert(!projection_step::vector_dimensions_valid(0, 4096));
    assert(!projection_step::vector_dimensions_valid(4097, 4096));
    assert(projection_step::decimal_sum_valid(38, 38));
    assert(!projection_step::decimal_sum_valid(0, 0));
    assert(!projection_step::decimal_sum_valid(10, 11));
    assert(projection_step::fields_all_distinct(p, p));
    assert(projection_step::vector_input_routable(8, 8, true));
    assert(!projection_step::vector_input_routable(7, 8, true));
    assert(projection_step::sql_vector_exception_tag(true) == 0u8);
    assert(projection_step::sql_vector_exception_tag(false) == 1u8);
    let cap = projection_step::entry_capacity_hint(p, id, 32);
    assert(cap >= p && cap >= id);
    let entries = projection_step::text_entry_count(p);
    assert(entries >= p);
    let inc = projection_step::saturating_inc_u32(n);
    assert(inc >= n);
    assert(projection_step::binary_code_bit(0, 0, false) == 0u8);
    assert(projection_step::binary_code_bit(0, 0, true) == 0x80u8);
    assert(projection_step::projection_has_text_kind(true, false));
    assert(!projection_step::projection_has_text_kind(false, false));
}

/// Learned vector router dimension, population, calibration stride, split-bound, and ownership laws.
fn router_state_machine_invariants_hold(sample: usize, left: u64, right: u64) {
    assert(router_step::dimensions_valid(1, 4096));
    assert(!router_step::dimensions_valid(0, 4096));
    assert(router_step::population_trains_router(257, 256));
    assert(!router_step::population_trains_router(256, 256));
    assert(router_step::decoded_router_valid(257, 256, false));
    assert(!router_step::decoded_router_valid(257, 256, true));
    assert(router_step::calibration_sample_status(1025, 1024) is TooLarge);
    assert(router_step::calibration_sample_status(1, 1024) is Trivial);
    assert(router_step::calibration_sample_status(2, 1024) is Measure);
    let stride = router_step::calibration_probe_stride(sample, 16);
    assert(stride as int * 16 >= sample as int);
    assert((stride as int - 1) * 16 < sample as int);
    assert(router_step::trial_probes_valid(16, 16));
    assert(!router_step::trial_probes_valid(17, 16));
    assert(router_step::trial_neighbours_valid(1, 128));
    assert(!router_step::trial_neighbours_valid(0, 128));
    assert(router_step::trial_cell_position_valid(1, 4));
    assert(!router_step::trial_cell_position_valid(0, 4));
    assert(router_step::node_can_split(1, 128, 64));
    assert(!router_step::node_can_split(0, 128, 64));
    assert(!router_step::node_can_split(1, 127, 64));
    assert(router_step::split_position_valid(64, 128, 64, true));
    assert(!router_step::split_position_valid(63, 128, 64, true));
    if let Some(tot) = router_step::branch_count_sum(left, right) {
        assert(tot as int == left as int + right as int);
    }
    assert(router_step::calibrated_by_owner(true, false, false));
    assert(router_step::calibrated_by_owner(true, true, true));
    assert(!router_step::calibrated_by_owner(true, true, false));
}

/// Numeric list decimal widths, sign fill, span bounds, union tags, and nullable-pair laws.
fn numeric_list_state_machine_invariants_hold(start: usize, len: usize, off: usize, cnt: usize) {
    assert(numeric_list_step::decimal_unscaled_len_valid(32, 4));
    assert(numeric_list_step::decimal_unscaled_len_valid(256, 32));
    assert(!numeric_list_step::decimal_unscaled_len_valid(64, 4));
    assert(numeric_list_step::decimal_suffix_start(32) == Some(28usize));
    assert(numeric_list_step::decimal_suffix_start(64) == Some(24usize));
    assert(numeric_list_step::decimal_suffix_start(128) == Some(16usize));
    assert(numeric_list_step::decimal_suffix_start(256) == Some(0usize));
    assert(numeric_list_step::decimal_suffix_start(16) is None);
    assert(numeric_list_step::extend_sign_fill_byte(0) == 0u8);
    assert(numeric_list_step::extend_sign_fill_byte(127) == 0u8);
    assert(numeric_list_step::extend_sign_fill_byte(128) == 255u8);
    assert(numeric_list_step::span_bounds_valid(true, true, 0, 4, 8));
    assert(!numeric_list_step::span_bounds_valid(true, true, 5, 4, 8));
    if let Some((ns, ne)) = numeric_list_step::span_slice_range(start, len, off, cnt) {
        assert(ne as int - ns as int == cnt as int);
    }
    assert(numeric_list_step::span_index_in_bounds(0, 1));
    assert(!numeric_list_step::span_index_in_bounds(1, 1));
    assert(numeric_list_step::leg_can_be_added(0));
    assert(!numeric_list_step::leg_can_be_added(i8::MAX as usize));
    assert(numeric_list_step::leg_tag_i8(127) == Some(127i8));
    assert(numeric_list_step::leg_tag_i8(128) is None);
    assert(numeric_list_step::builder_offset_i32(0) == Some(0i32));
    assert(numeric_list_step::nullable_pair_data_leg(0) == 1usize);
    assert(numeric_list_step::nullable_pair_data_leg(1) == 0usize);
    assert(numeric_list_step::union_scan_done(0, true));
    assert(!numeric_list_step::union_scan_done(1, true));
    let flags = numeric_list_step::scalar_observed_flags(4, 2);
    assert(flags.0 && flags.1);
}

/// Columnar Arrow cell byte-accounting, layout validity, null/undefined, and span selection laws.
fn cell_state_machine_invariants_hold(sz: usize, cnt: usize, acc: usize, tz: usize) {
    if let Some(ov) = cell_step::cell_type_overhead_bytes(sz) {
        assert(ov as int == sz as int * 16 + 256);
    }
    if let Some(tot) = cell_step::leaf_leg_type_bytes(sz, cnt, acc) {
        assert(tot as int == acc as int + (sz as int * 16 + 256) * cnt as int);
    }
    if let Some(sb) = cell_step::struct_field_payload_bytes(acc, sz, cnt) {
        assert(sb as int == acc as int + sz as int + 64 + cnt as int);
    }
    if let Some(qb) = cell_step::sequence_item_payload_bytes(acc, cnt) {
        assert(qb as int == acc as int + cnt as int + 32);
    }
    if let Some(tb) = cell_step::timestamp_payload_bytes(tz) {
        assert(tb as int == 32 + tz as int);
    }
    assert(cell_step::cell_is_unannotated_present(false, false));
    assert(!cell_step::cell_is_unannotated_present(true, false));
    assert(cell_step::cell_is_plain_integer_readable(false, true));
    assert(!cell_step::cell_is_plain_integer_readable(true, true));
    assert(cell_step::cell_layout_valid(true, 0, 1));
    assert(!cell_step::cell_layout_valid(true, 1, 1));
    assert(cell_step::cell_is_undefined(true, false));
    assert(!cell_step::cell_is_undefined(true, true));
    assert(cell_step::cell_is_null_value(false, true));
    assert(!cell_step::cell_is_null_value(false, false));
    if let Some((a, b)) = cell_step::span_selection_bounds(acc, 10, 2, 7) {
        assert(b as int - a as int == 5);
    }
    assert(cell_step::leaf_leg_matches(true, true, true));
    assert(!cell_step::leaf_leg_matches(true, true, false));
}

/// Parquet reader bounds, tail offsets, row-group decode reservation, and page index laws.
fn parquet_read_state_machine_invariants_hold(a: usize, b: usize, c: usize, start: u64, len: u64, file_len: u64) {
    assert(read_step::slice_read_has_data(1, 0, 10));
    assert(!read_step::slice_read_has_data(0, 0, 10));
    assert(!read_step::slice_read_has_data(1, 10, 10));
    let cap = read_step::slice_read_cap(a, b);
    assert(cap <= a && cap <= b);
    assert(read_step::seek_start_valid(file_len, file_len));
    if let Some(end) = read_step::byte_range_end(start, len, file_len) {
        assert(end as int == start as int + len as int && end <= file_len);
    }
    assert(read_step::file_meets_min_parquet_len(12));
    assert(!read_step::file_meets_min_parquet_len(11));
    assert(read_step::tail_offset(12) == Some(4u64));
    assert(read_step::tail_offset(11) is None);
    if let Some(ob) = read_step::opening_allocation_bound_bytes(a, b) {
        assert(ob as int == (a as int + b as int) * 2 + 16_384);
    }
    if let Some(fc) = read_step::footer_charge_bytes(a) {
        assert(fc as int == a as int + 4096);
    }
    assert(read_step::page_end_offset(100, Some(120)) == 120u64);
    assert(read_step::page_end_offset(100, None) == 100u64);
    if let Some(db) = read_step::row_group_decode_bound_bytes(a, b, c) {
        assert(db as int == a as int * 3 + b as int + c as int * 48 + 65_536);
    }
    assert(read_step::page_index_in_bounds(0, 1));
    assert(!read_step::page_index_in_bounds(1, 1));
    assert(read_step::row_group_has_rows(1));
    assert(!read_step::row_group_has_rows(0));
}

} // verus!
