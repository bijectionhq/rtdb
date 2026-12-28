//! Cross-step invariants over the pure state-machine, validation, bounds, and accounting
//! modules carved from `rtdb-fold-persisted` (`index`, `live/transaction`, `history/snapshots`,
//! `catalog/pages/tables`), `rtdb-index` (`projection`, `router`), `rtdb-storage-encoding` (`numeric_list`),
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
    let frs1 = section_step::failure_replaces_stalled(false, false, false);
    let frs2 = section_step::failure_replaces_stalled(true, false, true);
    let frs0 = section_step::failure_replaces_stalled(true, true, true);
    let cmc1 = section_step::cold_manifest_counts(true, true, true);
    let cmc0 = section_step::cold_manifest_counts(false, true, true);
    assert(frs1 && frs2 && !frs0 && cmc1 && !cmc0);
    let sum = section_step::saturating_add_u64(a, b);
    assert(sum >= a && sum >= b);
    let ccu0 = section_step::cold_coverage_uncovered(0);
    let ccu1 = section_step::cold_coverage_uncovered(1);
    let pfa1 = section_step::paged_fronts_allowed(true, false);
    let pfa0 = section_step::paged_fronts_allowed(true, true);
    let tfc0 = section_step::try_full_cache_allowed(0, 0);
    let tfc1 = section_step::try_full_cache_allowed(1024, 512);
    assert(!ccu0 && ccu1 && pfa1 && !pfa0 && !tfc0 && tfc1);
    let charge = section_step::resident_section_bytes(base, overhead);
    assert(charge >= 1usize);
    let cie1 = section_step::cache_insert_eligible(64, 128, true);
    let cie0 = section_step::cache_insert_eligible(64, 128, false);
    let urd1 = section_step::use_ranged_decode(true, false);
    let urd0 = section_step::use_ranged_decode(true, true);
    let oevn = section_step::occupancy_entry_exceeds_valid_limit(10, None);
    let oeve = section_step::occupancy_entry_exceeds_valid_limit(10, Some(10));
    let oevg = section_step::occupancy_entry_exceeds_valid_limit(11, Some(10));
    let sev1 = section_step::signed_entry_visible_at_cut(a, a, false);
    let sev0 = section_step::signed_entry_visible_at_cut(a, a, true);
    let sin1 = section_step::stop_is_nearer(false, true, false, false);
    let sin2 = section_step::stop_is_nearer(true, true, true, false);
    let sin0 = section_step::stop_is_nearer(true, false, true, false);
    assert(cie1 && !cie0 && urd1 && !urd0 && !oevn && !oeve && oevg && sev1 && !sev0 && sin1 && sin2 && !sin0);
}

/// Live transaction staging, admission guards, memory charges, and overlay visibility laws.
fn transaction_state_machine_invariants_hold(doc: usize, adm: usize, s: usize, t: usize) {
    let eaa1 = transaction_step::event_accepts_admission(false, false);
    let eaa0a = transaction_step::event_accepts_admission(true, false);
    let eaa0b = transaction_step::event_accepts_admission(false, true);
    let deu1 = transaction_step::delete_event_accepts_units(false, true);
    let deu0 = transaction_step::delete_event_accepts_units(true, true);
    let epu1 = transaction_step::event_positions_unassigned(0, false);
    let epu0a = transaction_step::event_positions_unassigned(1, false);
    let epu0b = transaction_step::event_positions_unassigned(0, true);
    assert(eaa1 && !eaa0a && !eaa0b && deu1 && !deu0 && epu1 && !epu0a && !epu0b);
    if let Some(bytes) = transaction_step::event_admission_bytes(doc, adm, s, t) {
        assert(bytes as int == doc as int + adm as int + 4096 + s as int + t as int);
    }
    if let Some(hdr) = transaction_step::batch_header_reservation_bytes(s, t) {
        assert(hdr as int == s as int + t as int + 4096);
    }
    let bhr0 = transaction_step::batch_has_rows(0);
    let bhr1 = transaction_step::batch_has_rows(1);
    let bcc1 = transaction_step::batch_can_concat(false);
    let bcc0 = transaction_step::batch_can_concat(true);
    let tvb1 = transaction_step::table_visible_in_buffer(true, false);
    let tvb0 = transaction_step::table_visible_in_buffer(false, false);
    let sic1 = transaction_step::segment_is_current(true, true);
    let sic0 = transaction_step::segment_is_current(true, false);
    let scc1 = transaction_step::sql_column_conflicts(true, false);
    let scc0 = transaction_step::sql_column_conflicts(true, true);
    let ctu1 = transaction_step::column_type_unchanged(true, true);
    let ctu0 = transaction_step::column_type_unchanged(false, true);
    let prd1 = transaction_step::placement_requires_declaration(false);
    let prd0 = transaction_step::placement_requires_declaration(true);
    assert(!bhr0 && bhr1 && bcc1 && !bcc0 && tvb1 && !tvb0 && sic1 && !sic0 && scc1 && !scc0 && ctu1 && !ctu0 && prd1 && !prd0);
}

/// Register snapshot codec narrowing, raised-floor and erase ordering laws.
fn snapshots_state_machine_invariants_hold(v: u64) {
    let ci0 = snapshots_step::cap_index_u32(0);
    let rcc1 = snapshots_step::restore_cap_count_valid(2, 5, false);
    let rcc0a = snapshots_step::restore_cap_count_valid(6, 5, false);
    let rcc0b = snapshots_step::restore_cap_count_valid(2, 5, true);
    let rfa = snapshots_step::raised_floor_fields_state(false, false);
    let rfc = snapshots_step::raised_floor_fields_state(true, true);
    let rfp = snapshots_step::raised_floor_fields_state(true, false);
    let rvv0 = snapshots_step::reflected_version_valid(0);
    let rvv1 = snapshots_step::reflected_version_valid(1);
    let aea1 = snapshots_step::applied_erase_ascending(true, true, v, v);
    let aea0 = snapshots_step::applied_erase_ascending(false, false, v, v);
    let kco1 = snapshots_step::kept_count_has_unsupported_origin(true, false);
    let kco0 = snapshots_step::kept_count_has_unsupported_origin(false, false);
    let kcr1 = snapshots_step::kept_count_rows_valid(1, false);
    let kcr0a = snapshots_step::kept_count_rows_valid(0, false);
    let kcr0b = snapshots_step::kept_count_rows_valid(1, true);
    let dhv1 = snapshots_step::definition_history_valid(false, true);
    let dhv0 = snapshots_step::definition_history_valid(true, true);
    let sol1 = snapshots_step::stage_owner_len_valid(64, 64);
    let sol0 = snapshots_step::stage_owner_len_valid(65, 64);
    let dbw1 = snapshots_step::decimal_bit_width_u16(256);
    let dbw0 = snapshots_step::decimal_bit_width_u16(u32::MAX);
    let tbw1 = snapshots_step::time_bit_width_u8(64);
    let tbw0 = snapshots_step::time_bit_width_u8(256);
    assert(ci0 == Some(0u32) && rcc1 && !rcc0a && !rcc0b && rfa is Absent && rfc is Complete && rfp is Partial);
    assert(!rvv0 && rvv1 && aea1 && !aea0 && kco1 && !kco0 && kcr1 && !kcr0a && !kcr0b);
    assert(dhv1 && !dhv0 && sol1 && !sol0 && dbw1 == Some(256u16) && dbw0 is None && tbw1 == Some(64u8) && tbw0 is None);
}

/// Catalog table-page refcount, residency, pin matching, pruning horizon, and cold admission laws.
fn tables_state_machine_invariants_hold(c: usize, h: i64, v: u64) {
    let rd0 = tables_step::refcount_decrement(0);
    let rd3 = tables_step::refcount_decrement(3);
    let rz0 = tables_step::refcount_is_zero(0);
    let rz1 = tables_step::refcount_is_zero(1);
    let tse1 = tables_step::table_slot_equal(true, true);
    let tse0 = tables_step::table_slot_equal(true, false);
    let tpc1 = tables_step::table_page_changed(false);
    let tpc0 = tables_step::table_page_changed(true);
    let lu1 = tables_step::leaf_unchanged(true, false, false);
    let lu2 = tables_step::leaf_unchanged(false, true, true);
    let lu0 = tables_step::leaf_unchanged(false, true, false);
    let rmc1 = tables_step::replacement_matches_catalog(true, true);
    let rmc0 = tables_step::replacement_matches_catalog(false, true);
    let ppm1 = tables_step::publication_pin_matches(true, true);
    let ppm0 = tables_step::publication_pin_matches(true, false);
    let hfc1 = tables_step::history_floor_covers_horizon(h, h, true);
    let hfc0 = tables_step::history_floor_covers_horizon(h, h, false);
    let tnp1 = tables_step::table_needs_pruning_check(None, h);
    let tnp0 = tables_step::table_needs_pruning_check(Some(h), h);
    let tre1 = tables_step::table_retiring_eligible(64, 64);
    let tre0 = tables_step::table_retiring_eligible(63, 64);
    let cav1 = tables_step::cold_admitted_version(true, v);
    let cav0 = tables_step::cold_admitted_version(false, v);
    let rta1 = tables_step::resident_tries_allowed(false, false);
    let rta2 = tables_step::resident_tries_allowed(true, true);
    let rta0 = tables_step::resident_tries_allowed(true, false);
    let dec_c = tables_step::refcount_decrement(c);
    let dec_c_zero = tables_step::refcount_is_zero(dec_c);
    assert(rd0 == 0usize && rd3 == 2usize && rz0 && !rz1 && tse1 && !tse0 && tpc1 && !tpc0);
    assert(lu1 && lu2 && !lu0 && rmc1 && !rmc0 && ppm1 && !ppm0 && hfc1 && !hfc0 && tnp1 && !tnp0);
    assert(tre1 && !tre0 && cav1 == v && cav0 == 0u64 && rta1 && rta2 && !rta0 && (c == 0usize ==> dec_c_zero));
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
    let cpl12 = projection_step::cell_path_len_u8(12);
    let cpl300 = projection_step::cell_path_len_u8(300);
    let vdv1 = projection_step::vector_dimensions_valid(1, 4096);
    let vdv0 = projection_step::vector_dimensions_valid(0, 4096);
    let vdvhi = projection_step::vector_dimensions_valid(4097, 4096);
    let dsv1 = projection_step::decimal_sum_valid(38, 38);
    let dsv0 = projection_step::decimal_sum_valid(0, 0);
    let dsvbad = projection_step::decimal_sum_valid(10, 11);
    let fad = projection_step::fields_all_distinct(p, p);
    let vir1 = projection_step::vector_input_routable(8, 8, true);
    let vir0 = projection_step::vector_input_routable(7, 8, true);
    let svet1 = projection_step::sql_vector_exception_tag(true);
    let svet0 = projection_step::sql_vector_exception_tag(false);
    assert(cpl12 == 12u8 && cpl300 == u8::MAX && vdv1 && !vdv0 && !vdvhi && dsv1 && !dsv0 && !dsvbad);
    assert(fad && vir1 && !vir0 && svet1 == 0u8 && svet0 == 1u8);
    let cap = projection_step::entry_capacity_hint(p, id, 32);
    assert(cap >= p && cap >= id);
    let entries = projection_step::text_entry_count(p);
    assert(entries >= p);
    let inc = projection_step::saturating_inc_u32(n);
    assert(inc >= n);
    let bcb0 = projection_step::binary_code_bit(0, 0, false);
    let bcb1 = projection_step::binary_code_bit(0, 0, true);
    let pht1 = projection_step::projection_has_text_kind(true, false);
    let pht0 = projection_step::projection_has_text_kind(false, false);
    assert((0u8 | (0x80u8 >> 0u8)) == 0x80u8) by (bit_vector);
    assert(bcb0 == 0u8 && bcb1 == 0x80u8 && pht1 && !pht0);
}

/// Learned vector router dimension, population, calibration stride, split-bound, and ownership laws.
fn router_state_machine_invariants_hold(sample: usize, left: u64, right: u64) {
    let dv1 = router_step::dimensions_valid(1, 4096);
    let dv0 = router_step::dimensions_valid(0, 4096);
    let ptr1 = router_step::population_trains_router(257, 256);
    let ptr0 = router_step::population_trains_router(256, 256);
    let drv1 = router_step::decoded_router_valid(257, 256, false);
    let drv0 = router_step::decoded_router_valid(257, 256, true);
    let cs_lg = router_step::calibration_sample_status(1025, 1024);
    let cs_tr = router_step::calibration_sample_status(1, 1024);
    let cs_ms = router_step::calibration_sample_status(2, 1024);
    assert(dv1 && !dv0 && ptr1 && !ptr0 && drv1 && !drv0 && cs_lg is TooLarge && cs_tr is Trivial && cs_ms is Measure);
    let stride = router_step::calibration_probe_stride(sample, 16);
    assert(stride as int * 16 >= sample as int);
    assert((stride as int - 1) * 16 < sample as int);
    let tpv1 = router_step::trial_probes_valid(16, 16);
    let tpv0 = router_step::trial_probes_valid(17, 16);
    let tnv1 = router_step::trial_neighbours_valid(1, 128);
    let tnv0 = router_step::trial_neighbours_valid(0, 128);
    let tcp1 = router_step::trial_cell_position_valid(1, 4);
    let tcp0 = router_step::trial_cell_position_valid(0, 4);
    let ncs1 = router_step::node_can_split(1, 128, 64);
    let ncs0a = router_step::node_can_split(0, 128, 64);
    let ncs0b = router_step::node_can_split(1, 127, 64);
    let spv1 = router_step::split_position_valid(64, 128, 64, true);
    let spv0 = router_step::split_position_valid(63, 128, 64, true);
    assert(tpv1 && !tpv0 && tnv1 && !tnv0 && tcp1 && !tcp0 && ncs1 && !ncs0a && !ncs0b && spv1 && !spv0);
    if let Some(tot) = router_step::branch_count_sum(left, right) {
        assert(tot as int == left as int + right as int);
    }
    let cbo1 = router_step::calibrated_by_owner(true, false, false);
    let cbo2 = router_step::calibrated_by_owner(true, true, true);
    let cbo0 = router_step::calibrated_by_owner(true, true, false);
    assert(cbo1 && cbo2 && !cbo0);
}

/// Numeric list decimal widths, sign fill, span bounds, union tags, and nullable-pair laws.
fn numeric_list_state_machine_invariants_hold(start: usize, end: usize, off: usize, cnt: usize, index: usize) {
    let dul1 = numeric_list_step::decimal_unscaled_len_valid(32, 4);
    let dul2 = numeric_list_step::decimal_unscaled_len_valid(256, 32);
    let dul0 = numeric_list_step::decimal_unscaled_len_valid(64, 4);
    let dss32 = numeric_list_step::decimal_suffix_start(32);
    let dss64 = numeric_list_step::decimal_suffix_start(64);
    let dss128 = numeric_list_step::decimal_suffix_start(128);
    let dss256 = numeric_list_step::decimal_suffix_start(256);
    let dss16 = numeric_list_step::decimal_suffix_start(16);
    let esf0 = numeric_list_step::extend_sign_fill_byte(0);
    let esf127 = numeric_list_step::extend_sign_fill_byte(127);
    let esf128 = numeric_list_step::extend_sign_fill_byte(128);
    let sbv1 = numeric_list_step::span_bounds_valid(true, true, 0, 4, 8);
    let sbv0 = numeric_list_step::span_bounds_valid(true, true, 5, 4, 8);
    assert(dul1 && dul2 && !dul0 && dss32 == Some(28usize) && dss64 == Some(24usize) && dss128 == Some(16usize) && dss256 == Some(0usize) && dss16 is None);
    assert(esf0 == 0u8 && esf127 == 0u8 && esf128 == 255u8 && sbv1 && !sbv0);
    if let Some((ns, ne)) = numeric_list_step::span_slice_range(start, end, off, cnt) {
        let length = numeric_list_step::span_len(ns, ne);
        let empty = numeric_list_step::span_is_empty(ns, ne);
        assert(length == cnt && (empty <==> cnt == 0));
        let position = numeric_list_step::span_position(ns, ne, index);
        assert(position is Some <==> index < cnt);
        assert(position matches Some(at) ==> at == start + off + index && at < end);
    }
    let lca1 = numeric_list_step::leg_can_be_added(0);
    let lca0 = numeric_list_step::leg_can_be_added(i8::MAX as usize);
    let lti127 = numeric_list_step::leg_tag_i8(127);
    let lti128 = numeric_list_step::leg_tag_i8(128);
    let boi0 = numeric_list_step::builder_offset_i32(0);
    let npd0 = numeric_list_step::nullable_pair_data_leg(0);
    let npd1 = numeric_list_step::nullable_pair_data_leg(1);
    let usd1 = numeric_list_step::union_scan_done(0, true);
    let usd0 = numeric_list_step::union_scan_done(1, true);
    assert(lca1 && !lca0 && lti127 == Some(127i8) && lti128 is None && boi0 == Some(0i32) && npd0 == 1usize && npd1 == 0usize && usd1 && !usd0);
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
    let cup1 = cell_step::cell_is_unannotated_present(false, false);
    let cup0 = cell_step::cell_is_unannotated_present(true, false);
    let cpi1 = cell_step::cell_is_plain_integer_readable(false, true);
    let cpi0 = cell_step::cell_is_plain_integer_readable(true, true);
    let clv1 = cell_step::cell_layout_valid(true, 0, 1);
    let clv0 = cell_step::cell_layout_valid(true, 1, 1);
    let ciu1 = cell_step::cell_is_undefined(true, false);
    let ciu0 = cell_step::cell_is_undefined(true, true);
    let cin1 = cell_step::cell_is_null_value(false, true);
    let cin0 = cell_step::cell_is_null_value(false, false);
    assert(cup1 && !cup0 && cpi1 && !cpi0 && clv1 && !clv0 && ciu1 && !ciu0 && cin1 && !cin0);
    if let Some((a, b)) = cell_step::span_selection_bounds(acc, 10, 2, 7) {
        assert(b as int - a as int == 5);
    }
    let llm1 = cell_step::leaf_leg_matches(true, true, true);
    let llm0 = cell_step::leaf_leg_matches(true, true, false);
    assert(llm1 && !llm0);
}

/// Parquet reader bounds, tail offsets, row-group decode reservation, and page index laws.
fn parquet_read_state_machine_invariants_hold(a: usize, b: usize, c: usize, start: u64, len: u64, file_len: u64) {
    let srh1 = read_step::slice_read_has_data(1, 0, 10);
    let srh0a = read_step::slice_read_has_data(0, 0, 10);
    let srh0b = read_step::slice_read_has_data(1, 10, 10);
    assert(srh1 && !srh0a && !srh0b);
    let cap = read_step::slice_read_cap(a, b);
    assert(cap <= a && cap <= b);
    let ssv = read_step::seek_start_valid(file_len, file_len);
    assert(ssv);
    if let Some(end) = read_step::byte_range_end(start, len, file_len) {
        assert(end as int == start as int + len as int && end <= file_len);
    }
    let fmp1 = read_step::file_meets_min_parquet_len(12);
    let fmp0 = read_step::file_meets_min_parquet_len(11);
    let to12 = read_step::tail_offset(12);
    let to11 = read_step::tail_offset(11);
    assert(fmp1 && !fmp0 && to12 == Some(4u64) && to11 is None);
    if let Some(ob) = read_step::opening_allocation_bound_bytes(a, b) {
        assert(ob as int == (a as int + b as int) * 2 + 16_384);
    }
    if let Some(fc) = read_step::footer_charge_bytes(a) {
        assert(fc as int == a as int + 4096);
    }
    let peo1 = read_step::page_end_offset(100, Some(120));
    let peo0 = read_step::page_end_offset(100, None);
    assert(peo1 == 120u64 && peo0 == 100u64);
    if let Some(db) = read_step::row_group_decode_bound_bytes(a, b, c) {
        assert(db as int == a as int * 3 + b as int + c as int * 48 + 65_536);
    }
    let pib1 = read_step::page_index_in_bounds(0, 1);
    let pib0 = read_step::page_index_in_bounds(1, 1);
    let rgh1 = read_step::row_group_has_rows(1);
    let rgh0 = read_step::row_group_has_rows(0);
    assert(pib1 && !pib0 && rgh1 && !rgh0);
}

} // verus!
