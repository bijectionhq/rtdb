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
    let bke0 = table_step::binary_keys_eligible(false, false);
    assert(!bke0);
    let bke1 = table_step::binary_keys_eligible(true, false);
    assert(bke1);
    let bks1 = table_step::binary_keys_should_sort(true, 1);
    assert(!bks1);
    let bks2 = table_step::binary_keys_should_sort(true, 2);
    assert(bks2);
    let rib = table_step::row_in_table_bounds(row, row);
    assert(!rib);
    let ahn = table_step::append_has_new_rows(row, row);
    assert(!ahn);
    let stn0 = table_step::system_time_nondecreasing(None, 0);
    assert(stn0);
    let stn1 = table_step::system_time_nondecreasing(Some(5), 4);
    assert(!stn1);
    let mcp0 = table_step::mask_carries_payload(false, false, false);
    assert(mcp0);
    let mcp1 = table_step::mask_carries_payload(true, false, false);
    assert(!mcp1);
    let bpur = table_step::block_pages_use_recency(true, true);
    assert(!bpur);
    let bprs = table_step::block_pages_reuse_sources(true, true);
    assert(!bprs);
    let cef0 = table_step::copy_error_fallback(true);
    assert(cef0 is ExhaustedFallback);
    let cef1 = table_step::copy_error_fallback(false);
    assert(cef1 is PropagateError);
    let afa0 = table_step::align_field_action(true, true, false, false);
    assert(afa0 is ReuseColumn);
    let afa1 = table_step::align_field_action(true, false, true, false);
    assert(afa1 is AlignOp);
    let afa2 = table_step::align_field_action(false, false, false, true);
    assert(afa2 is SynthesizeNull);
    let afa3 = table_step::align_field_action(false, false, false, false);
    assert(afa3 is Unsupported);
    let plcb0 = table_step::put_leg_copy_blocked(true, false, false, 0, false);
    assert(plcb0);
    let plcb1 = table_step::put_leg_copy_blocked(false, true, false, 0, false);
    assert(!plcb1);
    let total = table_step::binary_key_bytes_step(acc, key_len);
    assert(total >= acc);
    if let Some(bytes) = table_step::located_row_bytes_total(count, entry) {
        assert(bytes as int == count as int * entry as int + 256);
    }
}

/// History fold guards, checkpoint claim checks, and reader wait verdicts.
fn history_state_machine_invariants_hold(a: u64, b: u64, t: i64) {
    let cte0 = history_step::changed_tables_eligible(None, a);
    assert(!cte0);
    let cte1 = history_step::changed_tables_eligible(Some(a), a);
    assert(!cte1);
    let daa = history_step::declares_any_accelerator(true, true);
    assert(!daa);
    let sfnc = history_step::series_floor_needs_compact(a, a);
    assert(!sfnc);
    let slmb = history_step::series_lineage_mask_blocked(true, true);
    assert(!slmb);
    let ewh = history_step::erasure_within_head(a, a);
    assert(ewh);
    let hre = history_step::host_registers_equal(true, false);
    assert(!hre);
    let sfc = history_step::snapshot_family_claimed(false, false, false);
    assert(!sfc);
    let cd0 = history_step::claims_disjoint(false, false);
    assert(cd0);
    let cd1 = history_step::claims_disjoint(true, false);
    assert(!cd1);
    let fca0 = history_step::fold_cut_advances(true, a, a);
    assert(!fca0);
    let fca1 = history_step::fold_cut_advances(false, 0, 1);
    assert(!fca1);
    let ftn = history_step::fold_time_nondecreasing(t, t);
    assert(ftn);
    let wcv0 = history_step::wait_cut_verdict(false, a, b, false);
    assert(wcv0 is ForeignDatabase);
    let wcv1 = history_step::wait_cut_verdict(true, a, a, true);
    assert(wcv1 is Ready);
    let wcv2 = history_step::wait_cut_verdict(true, 0, 1, true);
    assert(wcv2 is Closed);
    let wcv3 = history_step::wait_cut_verdict(true, 0, 1, false);
    assert(wcv3 is Wait);
}

/// A successful append reports exactly the new slice, even after an earlier append.
fn fragment_write_counts_are_per_call(previous: &[u8], bytes: &[u8]) {
    let first: Result<usize, u64> = write_step::fragment_write_result(Ok(()), previous);
    let next: Result<usize, u64> = write_step::fragment_write_result(Ok(()), bytes);
    assert(first == Ok(previous.len()));
    assert(next == Ok(bytes.len()));
}

/// Fragment refusal identity, Arrow IPC writer bounds, alignment, spans, and schema prefix states.
fn ipc_write_state_machine_invariants_hold(
    len: usize, pos: u64, dicts: usize, target: usize, pending: usize, inp: usize,
    bytes: &[u8], reason: u64,
) {
    let refused = write_step::fragment_write_result(Err(reason), bytes);
    assert(refused == Err(reason));
    let lwf0 = write_step::limited_write_fits(0, 0, 0);
    assert(lwf0);
    let lwf1 = write_step::limited_write_fits(u64::MAX, 1, u64::MAX);
    assert(!lwf1);
    let lwcv = write_step::limited_written_count_valid(len, len);
    assert(lwcv);
    let blap = write_step::byte_limit_admits_position(pos, pos);
    assert(blap);
    let sie0 = write_step::stream_is_empty(0, 0);
    assert(sie0);
    let sie1 = write_step::stream_is_empty(1, 0);
    assert(!sie1);
    let sbc = write_step::sink_buffer_capacity(None);
    assert(sbc == 0usize);
    let swm0 = write_step::stream_writer_mode(true);
    assert(swm0 is Canonical);
    let swm1 = write_step::stream_writer_mode(false);
    assert(swm1 is Standard);
    let usc0 = write_step::uncompressed_spans_complete(0);
    assert(usc0);
    let usc1 = write_step::uncompressed_spans_complete(1);
    assert(!usc1);
    let sft = write_step::schema_frame_target(None);
    assert(sft == 8usize);
    let sfp0 = write_step::schema_frame_progress(4, 8, None);
    assert(sfp0 is NeedMore);
    let sfp1 = write_step::schema_frame_progress(8, 8, None);
    assert(sfp1 is ParseHeader);
    let sfp2 = write_step::schema_frame_progress(16, 16, Some(16));
    assert(sfp2 is Ready);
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
    let rdcf = series_step::retraction_delta_count_fits(n, n);
    assert(rdcf);
    let rbsf = series_step::roaring_bitmap_size_fits(n, n);
    assert(rbsf);
    let rce = series_step::roaring_consumed_exact(n, n);
    assert(rce);
    let re0 = series_step::retractions_empty(true, true);
    assert(re0);
    let re1 = series_step::retractions_empty(true, false);
    assert(!re1);
    let rbnb = series_step::retraction_base_needs_bitmap(true);
    assert(!rbnb);
    let dbn = series_step::delta_bitmap_nonempty(true);
    assert(!dbn);
    let biib = series_step::bool_index_in_bounds(x, x);
    assert(!biib);
    let scc = series_step::should_compress_column(true);
    assert(!scc);
    let ccm = series_step::columns_count_match(x, x);
    assert(ccm);
    let cpm0 = series_step::column_payload_mode(false);
    assert(cpm0 is BorrowRaw);
    let cpm1 = series_step::column_payload_mode(true);
    assert(cpm1 is DecompressZstd);
    let upper = series_step::zone_map_upper_bound(last);
    assert(upper >= last);
    let sum_u64 = series_step::payload_bytes_step(a, b);
    assert(sum_u64 >= a && sum_u64 >= b);
    let sum_usize = series_step::block_memory_add(x, y);
    assert(sum_usize >= x && sum_usize >= y);
}

/// Funded allocation/column/batch ownership, relayout classification, and column mutation bounds.
fn funded_state_machine_invariants_hold(a: usize, b: usize, idx: usize, cols: usize, rows: usize) {
    let empty = funded_step::freeze_charge(0, a, b);
    assert(empty is None);
    let prefix = funded_step::freeze_charge(1, 2, 64);
    assert(prefix == Some(128usize));
    let saturated = funded_step::freeze_charge(1, usize::MAX, 2);
    assert(saturated == Some(usize::MAX));
    let aie0 = funded_step::allocation_is_empty(0, a);
    assert(aie0);
    let aie1 = funded_step::allocation_is_empty(a, 0);
    assert(aie1);
    let abbv = funded_step::aligned_block_bytes_valid(a, a);
    assert(abbv);
    let bhb = funded_step::buffer_has_backing(0);
    assert(!bhb);
    let raie = funded_step::run_array_is_empty(0);
    assert(raie);
    let rbs0 = funded_step::relayout_buffer_shared(true, false);
    assert(rbs0);
    let rbs1 = funded_step::relayout_buffer_shared(false, false);
    assert(!rbs1);
    let rhab = funded_step::relayout_has_any_buffers(true, true);
    assert(!rhab);
    let rnso = funded_step::relayout_needs_shared_owner(false, true);
    assert(rnso);
    let rkso = funded_step::relayout_keep_source_owners(true, true, false);
    assert(!rkso);
    let swm = funded_step::schema_width_matches(cols, cols);
    assert(swm);
    let icv = funded_step::insert_column_valid(cols, cols, rows, rows);
    assert(icv);
    let rcv = funded_step::replace_column_valid(cols, cols, rows, rows);
    assert(!rcv);
    let sok0 = funded_step::sole_owner_kind(0);
    assert(sok0 is Empty);
    let sok1 = funded_step::sole_owner_kind(1);
    assert(sok1 is Sole);
    let sok2 = funded_step::sole_owner_kind(2);
    assert(sok2 is Multiple);
    let desc = funded_step::relayout_descriptors_bytes(a, b);
    assert(desc <= a);
    let mx = funded_step::relayout_max_capacity(a, b);
    assert(mx >= a && mx >= b);
    let _ = idx;
}

/// Mounted blob-space token/key/extent/coverage validation and listing mode selection.
fn spaces_state_machine_invariants_hold(size: usize, mlen: usize, nlen: usize, prefix: &[u8], nonce: &[u8; 32]) {
    let ckm0 = spaces_step::completion_key_matches(true);
    assert(ckm0);
    let ckm1 = spaces_step::completion_key_matches(false);
    assert(!ckm1);
    let utim = spaces_step::upload_token_in_mount(true);
    assert(utim);
    let lpm0 = spaces_step::list_prefix_mode(false);
    assert(lpm0 is MountRoot);
    let lpm1 = spaces_step::list_prefix_mode(true);
    assert(lpm1 is Subprefix);
    let ftm = spaces_step::fork_token_matches(true, false);
    assert(!ftm);
    let fcc0 = spaces_step::fork_completion_contradicts(false, false);
    assert(fcc0);
    let fcc1 = spaces_step::fork_completion_contradicts(true, true);
    assert(fcc1);
    let fcc2 = spaces_step::fork_completion_contradicts(true, false);
    assert(!fcc2);
    let ckui0 = spaces_step::child_key_unreadable_inc(true);
    assert(ckui0 == 0u64);
    let ckui1 = spaces_step::child_key_unreadable_inc(false);
    assert(ckui1 == 1u64);
    let sef = spaces_step::space_extent_fits(size, size);
    assert(sef);
    let rcs = spaces_step::retirement_covers_space(true, false);
    assert(!rcs);
    let lnm = spaces_step::lease_namespace_matches(true);
    assert(lnm);
    if mlen <= usize::MAX - nlen {
        let pmlv = spaces_step::pending_marker_len_valid(mlen + nlen, mlen, nlen);
        assert(pmlv);
    }
    let marker = spaces_step::pending_marker(prefix, nonce);
    assert(marker@.take(prefix@.len() as int) =~= prefix@);
    assert(marker@.skip(prefix@.len() as int) =~= nonce@);
    let stored = spaces_step::pending_generation(prefix, &marker);
    assert(stored == Some(crate::big_endian::value(nonce@)));
    let action = spaces_step::resume_marker(stored, nonce);
    assert(action is Reuse);
}

/// ListValue bounds, time-bin geometry, element-type classification, and packing dispatch.
fn list_value_state_machine_invariants_hold(len: usize, cap: usize, elem: usize, lower: i128) {
    let iib = list_value_step::index_in_bounds(len, len);
    assert(!iib);
    let fsv0 = list_value_step::float_slice_valid(false, 0, 0, len);
    assert(!fsv0);
    let fsv1 = list_value_step::float_slice_valid(true, 0, len, len);
    assert(fsv1);
    let tbwv0 = list_value_step::time_bins_width_valid(0);
    assert(!tbwv0);
    let tbwv1 = list_value_step::time_bins_width_valid(1);
    assert(tbwv1);
    let tbrn = list_value_step::time_bins_range_nonempty(lower, lower);
    assert(!tbrn);
    let tbu0 = list_value_step::time_bins_unit(0, 0);
    assert(tbu0 == 1_000i128);
    let tbu1 = list_value_step::time_bins_unit(1, 0);
    assert(tbu1 == 1i128);
    let eiaa = list_value_step::entity_id_arrow_admissible(true, true, 1);
    assert(!eiaa);
    let onrv = list_value_step::observed_numeric_range_valid(0, len, len, true, true);
    assert(onrv);
    let ssan = list_value_step::scalar_slice_all_null(true, len, len);
    assert(!ssan);
    let pek0 = list_value_step::packed_element_kind(0, 0);
    assert(pek0 is Empty);
    let pek1 = list_value_step::packed_element_kind(3, 3);
    assert(pek1 is AllNull);
    let pek2 = list_value_step::packed_element_kind(3, 1);
    assert(pek2 is MaybeScalar);
    let pek3 = list_value_step::packed_element_kind(3, 0);
    assert(pek3 is Scalar);
    let lle = list_value_step::list_lengths_equal(len, len);
    assert(lle);
    let bpn = list_value_step::both_packed_numeric(true, false);
    assert(!bpn);
    let lpk0 = list_value_step::list_pack_kind(true, true, false, false, true);
    assert(lpk0 is AllF32);
    let lpk1 = list_value_step::list_pack_kind(false, false, true, true, true);
    assert(lpk1 is AllF64);
    let lpk2 = list_value_step::list_pack_kind(false, false, false, false, true);
    assert(lpk2 is PackedNumeric);
    let lpk3 = list_value_step::list_pack_kind(false, false, false, false, false);
    assert(lpk3 is GenericValues);
    if let Some(inline) = list_value_step::retained_inline_bytes(cap, elem) {
        assert(inline as int == cap as int * elem as int);
    }
    if let Some(sum) = list_value_step::retained_bytes_add(cap, elem) {
        assert(sum as int == cap as int + elem as int);
    }
}

} // verus!
