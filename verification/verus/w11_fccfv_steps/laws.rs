//! Cross-step invariants over the pure state-machine, validation, framing, and accounting
//! modules carved from `rtdb-catalog` (`trie_catalog`), `rtdb-columnar` (`values`),
//! `rtdb-fold-persisted` (`history/text_epochs`, `live/state/index`, `catalog/pages/root`,
//! `catalog/pages`), `rtdb-value` (`ordered`), and `rtdb-format` (`ipc/canonical`).

use crate::canonical_step;
use crate::index_step;
use crate::ordered_step;
use crate::pages_step;
use crate::root_step;
use crate::text_epochs_step;
use crate::trie_catalog_step;
use crate::values_step;
use vstd::prelude::*;

verus! {

/// Every accepted prefix contributes its full width to the same size used for admission.
fn schema_tail_funds_every_slice(full: usize, tail: usize, slot: usize, bytes: usize, limit: usize, registers: usize)
    requires full < usize::MAX,
{
    let last = root_step::schema_extent(full, full + 1, tail, 262144);
    let part = root_step::schema_extent(slot, full + 1, bytes, 262144);
    if last && part && slot < full {
        assert(bytes == 262144);
        if let Some(size) = root_step::schema_image_size(full, 262144, tail, limit) {
            assert((slot as int + 1) * 262144 <= size as int - tail as int);
            assert(size <= limit);
            let held = root_step::saturating_add_usize(registers, size);
            assert(held >= size && held >= registers);
        }
    }
}

/// M59. A pruning section needs a positional tail even when the version uses the implicit position.
fn catalog_frontier_round_trip(version: u64, through: u64, pruning: bool) {
    let stored = pages_step::distinct_frontier(version, through);
    let payload = pages_step::TopTail::with_frontier(stored);
    let (tail, section) = pages_step::catalog_tail(payload.is_empty(), !pruning);
    let field = if tail {
        let places = pages_step::absent_slot(payload.retired_places);
        let roots = pages_step::absent_slot(payload.retired_roots);
        assert(places && roots);
        payload.frontier
    } else { None };
    let opened = pages_step::frontier_at(field, through);
    assert(opened == version);
    assert(section == pruning);
    assert(tail == (version != through || pruning));
    let written_again = pages_step::distinct_frontier(opened, through);
    assert(written_again == field);
}

fn neither_retired_slot_can_be_set(places: Option<()>, roots: Option<()>) {
    let first = pages_step::absent_slot(places);
    let second = pages_step::absent_slot(roots);
    assert((first && second) <==> (places is None && roots is None));
}

/// Publication in a placed database preserves the owning share even
/// when no live share remains. Inherited masks use the same signer.
fn inherited_share(shares: bool, published: bool, placed: bool, labels: bool, owner: Option<u32>) {
    let split = crate::erase_path::kept_in_shares(shares, published, placed);
    let local = crate::erase_path::erase_path(split, true, labels, owner);
    let inherited = crate::erase_path::inherited_erase_path(split, labels, owner);
    assert((local is Unfit) == (inherited is None));
    assert((inherited is None) == ((shares || (published && placed)) && (labels || owner is None)));
    if let crate::erase_path::ErasePath::Share { owner: id } = local {
        assert(inherited == Some(crate::erase_path::InheritedPath::Share { owner: id }));
    }
}


/// Trie catalog descriptor bounds, coverage intervals, cap gating, offload eligibility, and capped counts.
fn trie_catalog_state_machine_invariants_hold(a: u64, b: u64, c: usize) {
    let us_pres = trie_catalog_step::unit_set_fields_valid(true, Some(1));
    let us_abs = trie_catalog_step::unit_set_fields_valid(false, None);
    let us_inv0 = trie_catalog_step::unit_set_fields_valid(true, Some(0));
    let us_invn = trie_catalog_step::unit_set_fields_valid(true, None);
    assert(us_pres is Present && us_abs is Absent && us_inv0 is Invalid && us_invn is Invalid);
    let pms0 = trie_catalog_step::positive_metadata_size(0);
    let pms1 = trie_catalog_step::positive_metadata_size(1);
    let dsi0 = trie_catalog_step::data_size_i64(0);
    let dsim = trie_catalog_step::data_size_i64(u64::MAX);
    assert(pms0 is None && pms1 == Some(1u64) && dsi0 == Some(0i64) && dsim is None);
    let cov_eq = trie_catalog_step::trie_covers_interval(a, a, b, None);
    let cov_ok = trie_catalog_step::trie_covers_interval(0, 10, 5, Some(10));
    let cov_hi = trie_catalog_step::trie_covers_interval(0, 10, 5, Some(11));
    assert(!cov_eq && cov_ok && !cov_hi);
    let mhc1 = trie_catalog_step::may_hold_under_cap(true, false);
    let mhc0 = trie_catalog_step::may_hold_under_cap(false, false);
    let ckb1 = trie_catalog_step::cap_allows_key_bounds(false);
    let ckb0 = trie_catalog_step::cap_allows_key_bounds(true);
    let ami1 = trie_catalog_step::artefact_matches_intrinsic(true, true);
    let ami0 = trie_catalog_step::artefact_matches_intrinsic(true, false);
    let dcr1 = trie_catalog_step::derived_covers_record(true, true, true, true);
    let dcr0 = trie_catalog_step::derived_covers_record(true, true, false, true);
    let tee1 = trie_catalog_step::table_entry_empty(true, true);
    let tee0 = trie_catalog_step::table_entry_empty(true, false);
    let oke1 = trie_catalog_step::offload_key_eligible(1, true);
    let oke0 = trie_catalog_step::offload_key_eligible(0, true);
    assert(mhc1 && !mhc0 && ckb1 && !ckb0 && ami1 && !ami0 && dcr1 && !dcr0 && tee1 && !tee0 && oke1 && !oke0);
    let inc = trie_catalog_step::capped_increment(c, true);
    assert(inc >= c);
    let dec = trie_catalog_step::capped_decrement(c, true);
    assert(dec <= c);
    let sid32 = trie_catalog_step::section_identity_len_valid(32);
    let sid31 = trie_catalog_step::section_identity_len_valid(31);
    let sha32 = trie_catalog_step::sha256_len_valid(32);
    let sha0 = trie_catalog_step::sha256_len_valid(0);
    assert(sid32 && !sid31 && sha32 && !sha0);
}

/// Columnar value admission, union leg counts, row bounds, decimal widths, and scalar repack guards.
fn values_state_machine_invariants_hold(n: usize, w: usize) {
    let afm1 = values_step::admission_fast_match(true, false, false);
    let afm0 = values_step::admission_fast_match(false, false, false);
    let unl1 = values_step::union_non_null_leg_count_valid(1);
    let unl2 = values_step::union_non_null_leg_count_valid(2);
    let usc1 = values_step::union_struct_count_valid(1);
    let usc2 = values_step::union_struct_count_valid(2);
    let fsl4 = values_step::fixed_size_list_len_i32(4);
    let llo0 = values_step::list_length_from_offsets(0);
    let llo1 = values_step::list_length_from_offsets(1);
    let roob = values_step::row_out_of_bounds(n, n);
    assert(afm1 && !afm0 && !unl1 && unl2 && usc1 && !usc2 && fsl4 == 4i32 && llo0 is None && llo1 == Some(0usize) && roob);
    let db32 = values_step::decimal_bit_width_valid(32);
    let db64 = values_step::decimal_bit_width_valid(64);
    let db128 = values_step::decimal_bit_width_valid(128);
    let db256 = values_step::decimal_bit_width_valid(256);
    let db16 = values_step::decimal_bit_width_valid(16);
    assert(db32 && db64 && db128 && db256 && !db16);
    if let Some(start) = values_step::decimal_unscaled_start(n, w) {
        assert(start as int + w as int == n as int);
    }
    let rrv1 = values_step::repack_range_valid(true, 0, 2, 4, true);
    let rrv0 = values_step::repack_range_valid(true, 3, 2, 4, true);
    let mlt127 = values_step::mixed_leg_tag_i8(127);
    let mlt128 = values_step::mixed_leg_tag_i8(128);
    let san0 = values_step::scalar_arrow_is_nullable(0);
    let san1 = values_step::scalar_arrow_is_nullable(1);
    let ncf = values_step::numeric_components_len_fits_i32(0);
    let fnp0 = values_step::float_nulls_present(0);
    let fnp1 = values_step::float_nulls_present(1);
    let mfa1 = values_step::map_field_allowed(true, false, false);
    let mfa0 = values_step::map_field_allowed(false, false, false);
    assert(rrv1 && !rrv0 && mlt127 == Some(127i8) && mlt128 is None && !san0 && san1 && ncf && !fnp0 && fnp1 && mfa1 && !mfa0);
}

/// Text epochs prefix bounds, rewind/validation windows, compaction, sample validation, and snapshot guards.
fn text_epochs_state_machine_invariants_hold(v: u64, cap: u64) {
    let mwp = text_epochs_step::mark_within_prefix(v, v);
    let krv = text_epochs_step::keep_rewound_version(cap, cap);
    let cet = text_epochs_step::correction_exceeds_through(v, v);
    let cfa0 = text_epochs_step::compact_floor_active(0);
    let cfa1 = text_epochs_step::compact_floor_active(1);
    let cbf = text_epochs_step::correction_below_floor(v, v);
    let scv1 = text_epochs_step::sample_correction_valid(5, 3, 5, false);
    let scv0 = text_epochs_step::sample_correction_valid(3, 3, 5, false);
    let scve = text_epochs_step::sample_correction_valid(5, 3, 5, true);
    let cic1 = text_epochs_step::checkpoint_is_current(v, v, true);
    let cic0 = text_epochs_step::checkpoint_is_current(v, v, false);
    let ats1 = text_epochs_step::admits_text_stats(false, false);
    let ats0 = text_epochs_step::admits_text_stats(true, false);
    let niu1 = text_epochs_step::noted_is_unbacked(false, false);
    let niu0 = text_epochs_step::noted_is_unbacked(false, true);
    let srv1 = text_epochs_step::snapshot_revision_valid(Some(2), 2, true);
    let srv0 = text_epochs_step::snapshot_revision_valid(None, 2, true);
    let srvf = text_epochs_step::snapshot_revision_valid(Some(2), 2, false);
    let lsf1 = text_epochs_step::legacy_snapshot_fields_empty(true, true, true, true, true);
    let lsf0 = text_epochs_step::legacy_snapshot_fields_empty(false, true, true, true, true);
    let cpe1 = text_epochs_step::corrections_payload_empty(true, true);
    let cpe0 = text_epochs_step::corrections_payload_empty(true, false);
    assert(mwp && krv && !cet && !cfa0 && cfa1 && cbf && scv1 && !scv0 && !scve);
    assert(cic1 && !cic0 && ats1 && !ats0 && niu1 && !niu0 && srv1 && !srv0 && !srvf && lsf1 && !lsf0 && cpe1 && !cpe0);
}

/// Live index row accounting, history eviction bounds, section completeness, and erasure-mask gating.
fn live_index_state_machine_invariants_hold(a: u64, b: u64, n: usize) {
    if let Some(s) = index_step::merged_row_count(a, b) {
        assert(s as int == a as int + b as int);
    }
    if let Some(r) = index_step::remaining_row_count(a, b) {
        assert(r as int + b as int == a as int);
    }
    let sat = index_step::saturating_add_u64(a, b);
    assert(sat >= a && sat >= b);
    let hac = index_step::history_at_capacity(n, n);
    let hes1 = index_step::history_entry_start(a, Some(b));
    let hes0 = index_step::history_entry_start(a, None);
    let sic1 = index_step::section_is_complete(true, true);
    let sic0 = index_step::section_is_complete(true, false);
    let shr0 = index_step::segment_holds_rows(0);
    let shr1 = index_step::segment_holds_rows(1);
    let sot1 = index_step::schema_only_table(0, false);
    let sot0 = index_step::schema_only_table(1, false);
    let sun0 = index_step::section_update_needed(false, true, true);
    let sun1 = index_step::section_update_needed(false, true, false);
    let csa1 = index_step::can_seal_active(true);
    let csa0 = index_step::can_seal_active(false);
    let asc1 = index_step::active_segment_clears(Some(false));
    let asc0 = index_step::active_segment_clears(Some(true));
    let ascn = index_step::active_segment_clears(None);
    let dch0 = index_step::default_crossing_hint(None);
    let dch1 = index_step::default_crossing_hint(Some(a));
    assert(hac && hes1 == b && hes0 == a && sic1 && !sic0 && !shr0 && shr1 && sot1 && !sot0);
    assert(!sun0 && sun1 && csa1 && !csa0 && asc1 && !asc0 && !ascn && dch0 == 1u64 && dch1 == a);
}

/// Catalog root memory accounting, schema-page emptiness, head-sections classification, and shift/delta guards.
fn catalog_root_state_machine_invariants_hold(a: usize, b: usize, c: usize, p: u64) {
    let s = root_step::saturating_add_usize(a, b);
    assert(s >= a && s >= b);
    let h = root_step::held_root_bytes(a, b, c);
    assert(h >= a && h >= b && h >= c);
    let cat = root_step::schema_catalog_bytes(a, b);
    assert(cat <= a);
    let spe1 = root_step::schema_page_is_empty(true, true, true, true, true);
    let spe0 = root_step::schema_page_is_empty(true, false, true, true, true);
    let bound = root_step::paged_register_bound(0, a);
    let hse = root_step::head_sections_state(true, true);
    let hsm = root_step::head_sections_state(true, false);
    let hsp = root_step::head_sections_state(false, true);
    let oau = root_step::oids_are_unique(a, a);
    let ssv = root_step::shift_start_valid(p, p);
    let sin0 = root_step::shift_is_noop(0);
    let sin1 = root_step::shift_is_noop(1);
    let dbv1 = root_step::delta_base_valid(true, p, p);
    let dbv0 = root_step::delta_base_valid(false, p, p);
    let hccm = root_step::head_child_count_matches(a, a);
    let sno0 = root_step::schema_next_oid_or_max(None);
    let sno7 = root_step::schema_next_oid_or_max(Some(7));
    assert(spe1 && !spe0 && bound == 0usize && hse is Empty && hsm is MissingHead && hsp is Present);
    assert(oau && ssv && sin0 && !sin1 && dbv1 && !dbv0 && hccm && sno0 == u32::MAX && sno7 == 7u32);
}

/// Catalog pages frontier sparseness, history-floor clamping, taint, erase watermarks, and directory checks.
fn catalog_pages_state_machine_invariants_hold(a: u64, b: u64, t: i64) {
    let df0 = pages_step::distinct_frontier(a, a);
    let df1 = pages_step::distinct_frontier(5, 4);
    let wm0 = pages_step::window_micros_i64(0);
    let wmm = pages_step::window_micros_i64(u128::MAX);
    let ssn = pages_step::saturating_sub_nonneg_i64(t, 0);
    let fit0 = pages_step::file_is_tainted(a, None);
    let fite = pages_step::file_is_tainted(a, Some(a));
    let eec = pages_step::erase_exceeds_catalog(a, a);
    assert(df0 is None && df1 == Some(5u64) && wm0 == 0i64 && wmm == i64::MAX && ssn == t && !fit0 && !fite && !eec);
    let ph = pages_step::max_pruning_horizon(Some(t), t);
    assert(ph == t);
    let me = pages_step::max_optional_erase(Some(a), b);
    assert(me >= a && me >= b);
    let ssar1 = pages_step::should_skip_absorbed_read(false, false);
    let ssar0 = pages_step::should_skip_absorbed_read(true, false);
    let ctm1 = pages_step::cold_target_matches(true, true);
    let ctm0 = pages_step::cold_target_matches(true, false);
    let hcn1 = pages_step::horizon_check_needed(true, true);
    let hcn0 = pages_step::horizon_check_needed(false, true);
    let su1 = pages_step::schema_unchanged(true, false);
    let su0 = pages_step::schema_unchanged(false, false);
    let div1 = pages_step::directory_is_valid(true, true);
    let div0 = pages_step::directory_is_valid(true, false);
    assert(ssar1 && !ssar0 && ctm1 && !ctm0 && hcn1 && !hcn0 && su1 && !su0 && div1 && !div0);
}

/// Ordered collection byte bounds, slot/capacity predicates, and sort/comparison short-circuits.
fn ordered_state_machine_invariants_hold(cap: usize, a: usize, b: usize) {
    if let Some(e) = ordered_step::entry_bytes(cap, a, b) {
        assert(e as int == cap as int * (a as int + b as int));
    }
    if let Some(bk) = ordered_step::load_factor_buckets(cap) {
        assert(bk as int == ((cap as int * 8) / 7) + 1);
    }
    if let Some(idx) = ordered_step::index_table_bytes(a, b) {
        assert(idx as int == a as int * (b as int + 1) + 16);
    }
    if let Some(tot) = ordered_step::total_table_bytes(cap, a, b) {
        assert(tot as int == cap as int + a as int + b as int);
    }
    let msl = ordered_step::maps_same_len(a, a);
    let hfs0 = ordered_step::has_first_slot(0);
    let hfs1 = ordered_step::has_first_slot(1);
    let cnz0 = ordered_step::capacity_nonzero(0);
    let cnz1 = ordered_step::capacity_nonzero(1);
    let ate0 = ordered_step::append_transfers_entries(0);
    let ate1 = ordered_step::append_transfers_entries(1);
    let sns1 = ordered_step::sorted_needs_sort(1);
    let sns2 = ordered_step::sorted_needs_sort(2);
    let hns1 = ordered_step::hash_needs_sort(1);
    let hns2 = ordered_step::hash_needs_sort(2);
    let evm1 = ordered_step::entry_value_matches(true, true);
    let evm0 = ordered_step::entry_value_matches(false, true);
    let cro0 = ordered_step::cmp_requires_ordering(0, 0);
    let cro1 = ordered_step::cmp_requires_ordering(0, 1);
    assert(msl && !hfs0 && hfs1 && !cnz0 && cnz1 && !ate0 && ate1 && !sns1 && sns2 && !hns1 && hns2 && evm1 && !evm0 && !cro0 && cro1);
}

/// Canonical Arrow IPC file framing, 8-byte alignment, metadata ordering, and buffer slice bounds.
fn canonical_ipc_state_machine_invariants_hold(pos: u64, m: u64, b: u64, w: usize, n: usize) {
    if let Some(p) = canonical_step::initial_file_position(m) {
        assert(p as int == 8 + m as int);
    }
    if let Some(np) = canonical_step::next_file_position(pos, m, b) {
        assert(np as int == pos as int + m as int + b as int);
    }
    let pbf1 = canonical_step::padded_body_fits(16, 16);
    let pbf0 = canonical_step::padded_body_fits(17, 16);
    assert(pbf1 && !pbf0);
    if let Some(cap) = canonical_step::padded_block_capacity(w, n) {
        assert(cap as int == w as int + n as int);
    }
    if let Some(tot) = canonical_step::framed_total_bytes(8, w, n) {
        assert(tot as int == 8 + w as int + n as int);
    }
    let mkg0 = canonical_step::metadata_key_group(true, false);
    let mkg1 = canonical_step::metadata_key_group(false, true);
    let mkg2 = canonical_step::metadata_key_group(false, false);
    let ime1 = canonical_step::include_metadata_entry(false, true);
    let ime0 = canonical_step::include_metadata_entry(true, true);
    let tbw32 = canonical_step::time_bit_width(true);
    let tbw64 = canonical_step::time_bit_width(false);
    let pad = canonical_step::align8_padding(w);
    let ccm = canonical_step::child_count_matches(w, w);
    let fns0 = canonical_step::fixed_width_needs_slice(0, w, w);
    let fns1 = canonical_step::fixed_width_needs_slice(1, w, w);
    assert(mkg0 == 0u8 && mkg1 == 1u8 && mkg2 == 2u8 && ime1 && !ime0 && tbw32 == 32i32 && tbw64 == 64i32);
    assert(pad < 8usize && (w as int + pad as int) % 8 == 0 && ccm && !fns0 && fns1);
    if let Some((start, len)) = canonical_step::fixed_width_slice_bounds(w, n, 8, n) {
        assert(start as int + len as int <= n as int);
    }
    if let Some((bo, bl)) = canonical_step::rebase_zero_slice_bounds(w, n, 4) {
        assert(bo as int == w as int * 4 && bl as int == (n as int + 1) * 4);
    }
    let reu1 = canonical_step::run_end_is_unsliced(0, Some(n), n);
    let reu0 = canonical_step::run_end_is_unsliced(1, Some(n), n);
    let reun = canonical_step::run_end_is_unsliced(0, None, n);
    assert(reu1 && !reu0 && !reun);
}

} // verus!
