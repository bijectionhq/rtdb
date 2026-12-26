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

/// The assigned instant is the only one in a sliced prefix, except at the exclusive sentinel.
fn no_neighbor_contributes_to_a_sliced_count(at: i64, other: i64) {
    let slice = reader_step::count_slice(true, at);
    assert(slice is Some);
    if let Some((lo, hi)) = slice {
        assert(lo <= other < hi <==> other == at && at < i64::MAX);
    }
}

/// Reading one more row from each of two groups gives the same maximum in either visit order.
fn interleaved_groups_keep_their_maximum(left: u64, right: u64, largest: u64) {
    let (a, first) = reader_step::add_counted(left, largest);
    let (b, forward) = reader_step::add_counted(right, first);
    let (c, second) = reader_step::add_counted(right, largest);
    let (d, reverse) = reader_step::add_counted(left, second);
    assert(a == d && b == c && forward == reverse);
    assert(forward >= a && forward >= b && forward >= largest);
    assert(forward == a || forward == b || forward == largest);
}

/// Clipping twice preserves exactly the staged positions satisfying all three bounds.
fn a_staged_row_respects_every_cap(position: u64, cut: u64, cap: u64, staged: u64) {
    let through = reader_step::staged_through(position, cut);
    let clipped = reader_step::staged_through(through, cap);
    assert(staged <= clipped <==> staged <= position && staged <= cut && staged <= cap);
}

/// A projected mask input is available to the judge, then hidden exactly when the caller did not ask for it.
fn a_mask_column_stays_with_its_projection(asked: bool, column: u64) {
    let extra = reader_step::extra_mask_column(Some(asked), column);
    let whole = reader_step::extra_mask_column(None, column);
    assert(asked || extra == Some(column));
    assert(asked ==> extra is None);
    assert(whole is None);
}

/// Cold manifest source consistency, time/count bounds, settlement monotonicity, and wire tags.
fn cold_manifest_state_machine_invariants_hold(a: u64, b: u64, t: i64, n: usize) {
    let sme0 = cold_manifest_step::source_matches_entry(true, true, true, true, true);
    assert(sme0);
    let sme1 = cold_manifest_step::source_matches_entry(false, true, true, true, true);
    assert(!sme1);
    let tbv = cold_manifest_step::time_bounds_valid(t, t, t, t);
    assert(tbv);
    let ecv0 = cold_manifest_step::entry_count_valid(0, 256);
    assert(!ecv0);
    let ecv1 = cold_manifest_step::entry_count_valid(1, 256);
    assert(ecv1);
    let ecv2 = cold_manifest_step::entry_count_valid(256, 256);
    assert(ecv2);
    let ecv3 = cold_manifest_step::entry_count_valid(257, 256);
    assert(!ecv3);
    let mvv0 = cold_manifest_step::manifest_version_valid(4, 4);
    assert(mvv0);
    let mvv1 = cold_manifest_step::manifest_version_valid(3, 4);
    assert(!mvv1);
    let nes = cold_manifest_step::needs_erasure_settlement(a, a);
    assert(!nes);
    let adv = cold_manifest_step::advance_settled_version(a, b);
    assert(adv >= a && adv >= b);
    let tot = cold_manifest_step::saturating_byte_total(a, b);
    assert(tot >= a && tot >= b);
    let otk0 = cold_manifest_step::option_tag_kind(0);
    assert(otk0 is None);
    let otk1 = cold_manifest_step::option_tag_kind(1);
    assert(otk1 is Some);
    let otk2 = cold_manifest_step::option_tag_kind(2);
    assert(otk2 is Invalid);
    let slf = cold_manifest_step::str_len_fits(n, n);
    assert(slf);
    let rta0 = cold_manifest_step::read_through_action(true, false, true);
    assert(rta0 is MergeBackfills);
    let rta1 = cold_manifest_step::read_through_action(true, true, true);
    assert(rta1 is KeepFollowed);
    let rsv0 = cold_manifest_step::replace_summary_verdict(false, true);
    assert(rsv0 is MissingOld);
    let rsv1 = cold_manifest_step::replace_summary_verdict(true, true);
    assert(rsv1 is DuplicateNew);
    let rsv2 = cold_manifest_step::replace_summary_verdict(true, false);
    assert(rsv2 is Apply);
    let ero0 = cold_manifest_step::extra_referenced_object(false, false);
    assert(ero0);
    let ero1 = cold_manifest_step::extra_referenced_object(true, false);
    assert(!ero1);
}

/// Table key format classification, path-component guards, trie/pack bounds, and ObjectId hex checks.
fn table_keys_state_machine_invariants_hold(ord: u64, nth: u64, n: usize, id: u32) {
    let ffe0 = table_keys_step::format_from_ext(true, true);
    assert(ffe0 is Parquet);
    let ffe1 = table_keys_step::format_from_ext(false, true);
    assert(ffe1 is ArrowIpc);
    let ffe2 = table_keys_step::format_from_ext(false, false);
    assert(ffe2 is Unknown);
    let pcv0 = table_keys_step::path_component_valid(false, false, false);
    assert(pcv0);
    let pcv1 = table_keys_step::path_component_valid(true, false, false);
    assert(!pcv1);
    let apm0 = table_keys_step::artefact_packed_matches(true, true);
    assert(apm0);
    let apm1 = table_keys_step::artefact_packed_matches(true, false);
    assert(!apm1);
    let clv0 = table_keys_step::compacted_level_valid(0);
    assert(!clv0);
    let clv1 = table_keys_step::compacted_level_valid(1);
    assert(clv1);
    let tkpv0 = table_keys_step::trie_key_parts_valid(true, false);
    assert(tkpv0);
    let tkpv1 = table_keys_step::trie_key_parts_valid(true, true);
    assert(!tkpv1);
    if let Some(sum) = table_keys_step::beside_ordinal(ord, nth) {
        assert(sum as int == ord as int + nth as int);
    }
    let rke0 = table_keys_step::read_key_exact(n, n, true, false);
    assert(rke0);
    let rke1 = table_keys_step::read_key_exact(n, n, false, false);
    assert(!rke1);
    let apv0 = table_keys_step::artefact_pack_valid(2, 8, 512, false, true);
    assert(apv0);
    let apv1 = table_keys_step::artefact_pack_valid(1, 8, 10, false, true);
    assert(!apv1);
    let opk0 = table_keys_step::owner_parse_kind(true, false);
    assert(opk0 is Pack);
    let opk1 = table_keys_step::owner_parse_kind(false, true);
    assert(opk1 is Group);
    let opk2 = table_keys_step::owner_parse_kind(false, false);
    assert(opk2 is Trie);
    let oihv0 = table_keys_step::object_id_hex_valid(64, true, false);
    assert(oihv0);
    let oihv1 = table_keys_step::object_id_hex_valid(63, true, false);
    assert(!oihv1);
    let pmlv = table_keys_step::pack_members_len_valid(8, 8);
    assert(pmlv);
    let arn = table_keys_step::artefact_record_names(id, id, true);
    assert(arn);
}

/// Zone-map flag predicates, closed-unit query compilation, observation routing, and label cells.
fn zone_map_state_machine_invariants_hold(mask: u64) {
    assert((0u32 & 1u32) == 0u32) by (bit_vector);
    assert((1u32 & 1u32) == 1u32) by (bit_vector);
    assert((2u32 & 2u32) == 2u32) by (bit_vector);
    assert((0u32 & 2u32) == 0u32) by (bit_vector);
    let clv0 = zone_map_step::covers_labels_valid(true, true, 0u32, 1u32);
    assert(clv0);
    let clv1 = zone_map_step::covers_labels_valid(true, true, 1u32, 1u32);
    assert(!clv1);
    let pie0 = zone_map_step::page_is_empty(2u32, 2u32);
    assert(pie0);
    let pie1 = zone_map_step::page_is_empty(0u32, 2u32);
    assert(!pie1);
    let mcuc0 = zone_map_step::may_contain_units_check(true, true);
    assert(!mcuc0);
    let mcuc1 = zone_map_step::may_contain_units_check(false, true);
    assert(mcuc1);
    let cue = zone_map_step::closed_units_enabled(true);
    assert(!cue);
    let ccub0 = zone_map_step::compile_closed_unit_bloom(false, mask);
    assert(ccub0 == 0u64);
    let ccub1 = zone_map_step::compile_closed_unit_bloom(true, mask);
    assert(ccub1 == mask);
    let seie0 = zone_map_step::stored_events_is_empty(0);
    assert(seie0);
    let seie1 = zone_map_step::stored_events_is_empty(1);
    assert(!seie1);
    let olv = zone_map_step::observe_label_valid(false, true);
    assert(olv);
    let ook0 = zone_map_step::observe_op_kind(true, false);
    assert(ook0 is Put);
    let ook1 = zone_map_step::observe_op_kind(false, true);
    assert(ook1 is Erase);
    let ook2 = zone_map_step::observe_op_kind(false, false);
    assert(ook2 is Control);
    let pbv = zone_map_step::place_bytes_valid(true);
    assert(!pbv);
    let clp0 = zone_map_step::cell_label_present(false, false);
    assert(clp0);
    let clp1 = zone_map_step::cell_label_present(true, false);
    assert(!clp1);
    let scs0 = zone_map_step::shares_compact_slots(false, false);
    assert(scs0);
    let scs1 = zone_map_step::shares_compact_slots(true, false);
    assert(!scs1);
    let dmm = zone_map_step::decision_may_match(true);
    assert(dmm);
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
    let bhf = admission_step::block_header_fits(a, a);
    assert(bhf);
    let bkm = admission_step::block_kind_matches(true, true);
    assert(bkm);
    let bblm = admission_step::block_body_length_matches(a, a);
    assert(bblm);
    let mbf = admission_step::message_body_fits(a, a);
    assert(mbf);
    let nbfp0 = admission_step::null_batch_fast_path(true, true, true, true, true);
    assert(nbfp0);
    let nbfp1 = admission_step::null_batch_fast_path(false, true, true, true, true);
    assert(!nbfp1);
    let semv0 = admission_step::stream_end_marker_valid(false, a, b);
    assert(semv0);
    let semv1 = admission_step::stream_end_marker_valid(true, a, a);
    assert(semv1);
    let sev0 = admission_step::stream_eof_valid(false);
    assert(sev0);
    let sev1 = admission_step::stream_eof_valid(true);
    assert(!sev1);
    let cwfk0 = admission_step::codec_workspace_for_kind(0);
    assert(cwfk0 == Some(67_108_864usize));
    let cwfk1 = admission_step::codec_workspace_for_kind(1);
    assert(cwfk1 == Some(1_048_576usize));
    let cwfk2 = admission_step::codec_workspace_for_kind(2);
    assert(cwfk2 is None);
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
    let nrc0 = batch_step::next_row_capacity(0);
    assert(nrc0 == Some(4usize));
    let nrc1 = batch_step::next_row_capacity(4);
    assert(nrc1 == Some(8usize));
    let rng = batch_step::rows_need_grow(a, a);
    assert(rng);
    let bck0 = batch_step::builder_cell_kept(false, true);
    assert(bck0);
    let bck1 = batch_step::builder_cell_kept(true, true);
    assert(!bck1);
    let ucm = batch_step::unique_columns_match(a, a);
    assert(ucm);
    let plm = batch_step::presence_len_matches(a, a);
    assert(plm);
    let ibf0 = batch_step::is_bottom_field(true, false);
    assert(ibf0);
    let ibf1 = batch_step::is_bottom_field(true, true);
    assert(!ibf1);
    let pnc0 = batch_step::preserve_null_cell(false, false, false);
    assert(pnc0);
    let pnc1 = batch_step::preserve_null_cell(false, true, true);
    assert(pnc1);
    let pnc2 = batch_step::preserve_null_cell(false, true, false);
    assert(!pnc2);
    let iac0 = batch_step::include_arrow_child(false, false, false, true);
    assert(iac0);
    let iac1 = batch_step::include_arrow_child(false, false, true, true);
    assert(!iac1);
    let fcdo0 = batch_step::float_convert_depth_ok(128, 128);
    assert(fcdo0);
    let fcdo1 = batch_step::float_convert_depth_ok(129, 128);
    assert(!fcdo1);
    let fldo0 = batch_step::float_list_depth_ok(128, 128, true);
    assert(fldo0);
    let fldo1 = batch_step::float_list_depth_ok(128, 128, false);
    assert(!fldo1);
    let anc = batch_step::all_null_column(a, a);
    assert(anc);
    let wbv0 = batch_step::whole_bitmap_valid(0, 1, 8);
    assert(wbv0);
    let wbv1 = batch_step::whole_bitmap_valid(0, 2, 9);
    assert(wbv1);
    let wbv2 = batch_step::whole_bitmap_valid(1, 1, 8);
    assert(!wbv2);
    let oe0 = batch_step::offsets_exact(1, 0, true, true);
    assert(oe0);
    let oe1 = batch_step::offsets_exact(0, 0, true, true);
    assert(!oe1);
    let fwe = batch_step::fixed_width_exact(4, 8, 32);
    assert(fwe);
    if let Some(n) = batch_step::next_doc_offset(off, a) {
        assert(n as int == off as int + a as int);
    }
    let spp0 = batch_step::single_page_passthrough(false, false, true, false);
    assert(spp0);
    let spp1 = batch_step::single_page_passthrough(false, false, true, true);
    assert(!spp1);
    if let Some(p) = batch_step::patch_param_bound(a, b) {
        assert(p as int == a as int + b as int * 32 + 8192);
    }
    if let Some(c) = batch_step::copy_column_base_bound(a, b) {
        assert(c as int == a as int * 64 + b as int * 64 + 4096);
    }
}

/// OrderKey bounds, union child selection, negative-zero bit recognition, and predicate dispatch.
fn order_state_machine_invariants_hold(row: usize, off: usize, rank: u8) {
    let riab = order_step::row_in_array_bounds(row, row);
    assert(!riab);
    let ucr0 = order_step::union_child_row(true, off, row);
    assert(ucr0 == off);
    let ucr1 = order_step::union_child_row(false, off, row);
    assert(ucr1 == row);
    let trlv0 = order_step::ts_range_len_valid(2);
    assert(trlv0);
    let trlv1 = order_step::ts_range_len_valid(1);
    assert(!trlv1);
    let nz16_0 = order_step::is_negative_zero_f16(0x8000u16);
    assert(nz16_0);
    let nz16_1 = order_step::is_negative_zero_f16(0u16);
    assert(!nz16_1);
    let nz32_0 = order_step::is_negative_zero_f32(0x8000_0000u32);
    assert(nz32_0);
    let nz32_1 = order_step::is_negative_zero_f32(0u32);
    assert(!nz32_1);
    let nz64_0 = order_step::is_negative_zero_f64(0x8000_0000_0000_0000u64);
    assert(nz64_0);
    let nz64_1 = order_step::is_negative_zero_f64(0u64);
    assert(!nz64_1);
    let acin0 = order_step::arrow_cell_is_null(true, false);
    assert(acin0);
    let acin1 = order_step::arrow_cell_is_null(false, false);
    assert(!acin1);
    let pphn = order_step::predicate_pair_has_null(false, true);
    assert(pphn);
    let cfb = order_step::cross_family_bytes(rank, rank);
    assert(!cfb);
    let enz = order_step::extremum_needs_zeros(true);
    assert(enz);
    let bp = order_step::bound_precedes(true);
    assert(bp);
    let dbe = order_step::decimal_bytes_empty(0);
    assert(dbe);
    let duufp = order_step::day_uses_utc_fast_path(true);
    assert(duufp);
    let tncc0 = order_step::timestamp_needs_calendar_check(false);
    assert(tncc0);
    let tncc1 = order_step::timestamp_needs_calendar_check(true);
    assert(!tncc1);
}

/// Fold metadata range checks, definition windows, erase-birth gates, sighting modes, and limits.
fn fold_meta_state_machine_invariants_hold(a: u64, b: u64, t: i64, n: usize) {
    let cru0 = fold_meta_step::count_range_unbounded(false, false);
    assert(cru0);
    let cru1 = fold_meta_step::count_range_unbounded(true, false);
    assert(!cru1);
    let crcv0 = fold_meta_step::count_range_check_verdict(true, true, false, true);
    assert(crcv0 is InvalidBounds);
    let crcv1 = fold_meta_step::count_range_check_verdict(false, true, true, false);
    assert(crcv1 is Ok);
    let crcv2 = fold_meta_step::count_range_check_verdict(false, false, true, true);
    assert(crcv2 is CompoundRange);
    let crcv3 = fold_meta_step::count_range_check_verdict(false, false, false, false);
    assert(crcv3 is NonByteIndex);
    let crcv4 = fold_meta_step::count_range_check_verdict(false, false, false, true);
    assert(crcv4 is Ok);
    let cie = fold_meta_step::carried_is_empty(true, true);
    assert(cie);
    let dci0 = fold_meta_step::defined_carry_index(false, false, true);
    assert(dci0);
    let dci1 = fold_meta_step::defined_carry_index(true, false, true);
    assert(!dci1);
    let dwk0 = fold_meta_step::defined_wire_kind(true, false);
    assert(dwk0 is Carrying);
    let dwk1 = fold_meta_step::defined_wire_kind(true, true);
    assert(dwk1 is Timed);
    let dwk2 = fold_meta_step::defined_wire_kind(false, false);
    assert(dwk2 is Untimed);
    let drb = fold_meta_step::defined_reached_by(true, true);
    assert(drb);
    let diw = fold_meta_step::definition_in_window(true, a, a, b);
    assert(!diw);
    let dsa = fold_meta_step::definition_strictly_after(true, a, a);
    assert(!dsa);
    let eab = fold_meta_step::erase_after_birth(a, a);
    assert(!eab);
    let lee0 = fold_meta_step::left_erase_effective(None, a);
    assert(lee0);
    let lee1 = fold_meta_step::left_erase_effective(Some(a), a);
    assert(lee1);
    let sehc = fold_meta_step::same_erase_history_check(true, true, true);
    assert(sehc);
    let cirw0 = fold_meta_step::closing_in_resolved_window(None, a, b);
    assert(!cirw0);
    let cirw1 = fold_meta_step::closing_in_resolved_window(Some(a), a, b);
    assert(!cirw1);
    let sd0 = fold_meta_step::sighting_decision(false, true);
    assert(sd0 is ReadGroup);
    let sd1 = fold_meta_step::sighting_decision(true, true);
    assert(sd1 is Outside);
    let sd2 = fold_meta_step::sighting_decision(true, false);
    assert(sd2 is Unread);
    let cft = fold_meta_step::census_floor_timestamp(None, t);
    assert(cft == t);
    let fl = fold_meta_step::census_floor_timestamp(Some(t), t);
    assert(fl == t);
    let rle = fold_meta_step::register_limit_exceeded(n, n);
    assert(!rle);
}

/// Read-set reader seek batch sizing, prefetch windows, waiting-key bytes, and query routing.
fn reader_state_machine_invariants_hold(n: usize, cap: usize, key: usize) {
    let rusp0 = reader_step::range_uses_shared_pass(8);
    assert(!rusp0);
    let rusp1 = reader_step::range_uses_shared_pass(9);
    assert(rusp1);
    let pws0 = reader_step::prefetch_window_size(true, Some(2), 8);
    assert(pws0 == 2usize);
    let pws1 = reader_step::prefetch_window_size(false, Some(2), 8);
    assert(pws1 == 8usize);
    let doubled = reader_step::spent_search_step(n, cap);
    assert(doubled <= cap);
    let unp0 = reader_step::use_nomination_prefetch(false, 2, 2);
    assert(unp0);
    let unp1 = reader_step::use_nomination_prefetch(true, 4, 4);
    assert(!unp1);
    let sse0 = reader_step::seek_skip_entry(Some(0), false);
    assert(sse0);
    let sse1 = reader_step::seek_skip_entry(Some(1), false);
    assert(!sse1);
    let added = reader_step::waiting_keys_add_bytes(n, key, 96);
    assert(added >= n);
    let rem = reader_step::waiting_keys_remove_bytes(n, key, 1, 96);
    assert(rem <= n);
    let fpr0 = reader_step::feed_probe_required(2, false);
    assert(fpr0);
    let fpr1 = reader_step::feed_probe_required(1, false);
    assert(!fpr1);
    let esqm0 = reader_step::effective_seek_query_mode(true, true, true, true);
    assert(esqm0 is AugmentQuery);
    let esqm1 = reader_step::effective_seek_query_mode(true, false, true, true);
    assert(esqm1 is BorrowQuery);
    let esqm2 = reader_step::effective_seek_query_mode(false, false, true, true);
    assert(esqm2 is UnrestrictedClosed);
    let esqm3 = reader_step::effective_seek_query_mode(false, false, true, false);
    assert(esqm3 is None);
    let svm0 = reader_step::seek_versions_mode(true, false);
    assert(svm0 is VisibleAt);
    let svm1 = reader_step::seek_versions_mode(false, false);
    assert(svm1 is VisibleAll);
    let picv0 = reader_step::plain_iid_chunk_valid(true, true);
    assert(picv0);
    let picv1 = reader_step::plain_iid_chunk_valid(true, false);
    assert(!picv1);
    let ohme0 = reader_step::open_history_missing_entry(false, false);
    assert(ohme0);
    let ohme1 = reader_step::open_history_missing_entry(false, true);
    assert(!ohme1);
}

} // verus!
