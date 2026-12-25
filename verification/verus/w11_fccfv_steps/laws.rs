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

/// Trie catalog descriptor bounds, coverage intervals, cap gating, offload eligibility, and capped counts.
fn trie_catalog_state_machine_invariants_hold(a: u64, b: u64, c: usize) {
    assert(trie_catalog_step::unit_set_fields_valid(true, Some(1)) is Present);
    assert(trie_catalog_step::unit_set_fields_valid(false, None) is Absent);
    assert(trie_catalog_step::unit_set_fields_valid(true, Some(0)) is Invalid);
    assert(trie_catalog_step::unit_set_fields_valid(true, None) is Invalid);
    assert(trie_catalog_step::positive_metadata_size(0) is None);
    assert(trie_catalog_step::positive_metadata_size(1) == Some(1u64));
    assert(trie_catalog_step::data_size_i64(0) == Some(0i64));
    assert(trie_catalog_step::data_size_i64(u64::MAX) is None);
    assert(!trie_catalog_step::trie_covers_interval(a, a, b, None));
    assert(trie_catalog_step::trie_covers_interval(0, 10, 5, Some(10)));
    assert(!trie_catalog_step::trie_covers_interval(0, 10, 5, Some(11)));
    assert(trie_catalog_step::may_hold_under_cap(true, false));
    assert(!trie_catalog_step::may_hold_under_cap(false, false));
    assert(trie_catalog_step::cap_allows_key_bounds(false));
    assert(!trie_catalog_step::cap_allows_key_bounds(true));
    assert(trie_catalog_step::artefact_matches_intrinsic(true, true));
    assert(!trie_catalog_step::artefact_matches_intrinsic(true, false));
    assert(trie_catalog_step::derived_covers_record(true, true, true, true));
    assert(!trie_catalog_step::derived_covers_record(true, true, false, true));
    assert(trie_catalog_step::table_entry_empty(true, true));
    assert(!trie_catalog_step::table_entry_empty(true, false));
    assert(trie_catalog_step::offload_key_eligible(1, true));
    assert(!trie_catalog_step::offload_key_eligible(0, true));
    let inc = trie_catalog_step::capped_increment(c, true);
    assert(inc >= c);
    let dec = trie_catalog_step::capped_decrement(c, true);
    assert(dec <= c);
    assert(trie_catalog_step::section_identity_len_valid(32));
    assert(!trie_catalog_step::section_identity_len_valid(31));
    assert(trie_catalog_step::sha256_len_valid(32));
    assert(!trie_catalog_step::sha256_len_valid(0));
}

/// Columnar value admission, union leg counts, row bounds, decimal widths, and scalar repack guards.
fn values_state_machine_invariants_hold(n: usize, w: usize) {
    assert(values_step::admission_fast_match(true, false, false));
    assert(!values_step::admission_fast_match(false, false, false));
    assert(!values_step::union_non_null_leg_count_valid(1));
    assert(values_step::union_non_null_leg_count_valid(2));
    assert(values_step::union_struct_count_valid(1));
    assert(!values_step::union_struct_count_valid(2));
    assert(values_step::fixed_size_list_len_i32(4) == 4i32);
    assert(values_step::list_length_from_offsets(0) is None);
    assert(values_step::list_length_from_offsets(1) == Some(0usize));
    assert(values_step::row_out_of_bounds(n, n));
    assert(values_step::decimal_bit_width_valid(32));
    assert(values_step::decimal_bit_width_valid(64));
    assert(values_step::decimal_bit_width_valid(128));
    assert(values_step::decimal_bit_width_valid(256));
    assert(!values_step::decimal_bit_width_valid(16));
    if let Some(start) = values_step::decimal_unscaled_start(n, w) {
        assert(start as int + w as int == n as int);
    }
    assert(values_step::repack_range_valid(true, 0, 2, 4, true));
    assert(!values_step::repack_range_valid(true, 3, 2, 4, true));
    assert(values_step::mixed_leg_tag_i8(127) == Some(127i8));
    assert(values_step::mixed_leg_tag_i8(128) is None);
    assert(!values_step::scalar_arrow_is_nullable(0));
    assert(values_step::scalar_arrow_is_nullable(1));
    assert(values_step::numeric_components_len_fits_i32(0));
    assert(!values_step::float_nulls_present(0));
    assert(values_step::float_nulls_present(1));
    assert(values_step::map_field_allowed(true, false, false));
    assert(!values_step::map_field_allowed(false, false, false));
}

/// Text epochs prefix bounds, rewind/validation windows, compaction, sample validation, and snapshot guards.
fn text_epochs_state_machine_invariants_hold(v: u64, cap: u64) {
    assert(text_epochs_step::mark_within_prefix(v, v));
    assert(text_epochs_step::keep_rewound_version(cap, cap));
    assert(!text_epochs_step::correction_exceeds_through(v, v));
    assert(!text_epochs_step::compact_floor_active(0));
    assert(text_epochs_step::compact_floor_active(1));
    assert(text_epochs_step::correction_below_floor(v, v));
    assert(text_epochs_step::sample_correction_valid(5, 3, 5, false));
    assert(!text_epochs_step::sample_correction_valid(3, 3, 5, false));
    assert(!text_epochs_step::sample_correction_valid(5, 3, 5, true));
    assert(text_epochs_step::checkpoint_is_current(v, v, true));
    assert(!text_epochs_step::checkpoint_is_current(v, v, false));
    assert(text_epochs_step::admits_text_stats(false, false));
    assert(!text_epochs_step::admits_text_stats(true, false));
    assert(text_epochs_step::noted_is_unbacked(false, false));
    assert(!text_epochs_step::noted_is_unbacked(false, true));
    assert(text_epochs_step::snapshot_revision_valid(Some(2), 2, true));
    assert(!text_epochs_step::snapshot_revision_valid(None, 2, true));
    assert(!text_epochs_step::snapshot_revision_valid(Some(2), 2, false));
    assert(text_epochs_step::legacy_snapshot_fields_empty(true, true, true, true, true));
    assert(!text_epochs_step::legacy_snapshot_fields_empty(false, true, true, true, true));
    assert(text_epochs_step::corrections_payload_empty(true, true));
    assert(!text_epochs_step::corrections_payload_empty(true, false));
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
    assert(index_step::history_at_capacity(n, n));
    assert(index_step::history_entry_start(a, Some(b)) == b);
    assert(index_step::history_entry_start(a, None) == a);
    assert(index_step::section_is_complete(true, true));
    assert(!index_step::section_is_complete(true, false));
    assert(!index_step::segment_holds_rows(0));
    assert(index_step::segment_holds_rows(1));
    assert(index_step::schema_only_table(0, false));
    assert(!index_step::schema_only_table(1, false));
    assert(!index_step::section_update_needed(false, true, true));
    assert(index_step::section_update_needed(false, true, false));
    assert(index_step::can_seal_active(true));
    assert(!index_step::can_seal_active(false));
    assert(index_step::active_segment_clears(Some(false)));
    assert(!index_step::active_segment_clears(Some(true)));
    assert(!index_step::active_segment_clears(None));
    assert(index_step::default_crossing_hint(None) == 1u64);
    assert(index_step::default_crossing_hint(Some(a)) == a);
}

/// Catalog root memory accounting, schema-page emptiness, head-sections classification, and shift/delta guards.
fn catalog_root_state_machine_invariants_hold(a: usize, b: usize, c: usize, p: u64) {
    let s = root_step::saturating_add_usize(a, b);
    assert(s >= a && s >= b);
    let h = root_step::held_root_bytes(a, b, c);
    assert(h >= a && h >= b && h >= c);
    let cat = root_step::schema_catalog_bytes(a, b);
    assert(cat <= a);
    assert(root_step::schema_page_is_empty(true, true, true, true, true));
    assert(!root_step::schema_page_is_empty(true, false, true, true, true));
    let bound = root_step::paged_register_bound(0, a);
    assert(bound == 0usize);
    assert(root_step::head_sections_state(true, true) is Empty);
    assert(root_step::head_sections_state(true, false) is MissingHead);
    assert(root_step::head_sections_state(false, true) is Present);
    assert(root_step::oids_are_unique(a, a));
    assert(root_step::shift_start_valid(p, p));
    assert(root_step::shift_is_noop(0));
    assert(!root_step::shift_is_noop(1));
    assert(root_step::delta_base_valid(true, p, p));
    assert(!root_step::delta_base_valid(false, p, p));
    assert(root_step::head_child_count_matches(a, a));
    assert(root_step::schema_next_oid_or_max(None) == u32::MAX);
    assert(root_step::schema_next_oid_or_max(Some(7)) == 7u32);
}

/// Catalog pages frontier sparseness, history-floor clamping, taint, erase watermarks, and directory checks.
fn catalog_pages_state_machine_invariants_hold(a: u64, b: u64, t: i64) {
    assert(pages_step::distinct_frontier(a, a) is None);
    assert(pages_step::distinct_frontier(5, 4) == Some(5u64));
    assert(pages_step::window_micros_i64(0) == 0i64);
    assert(pages_step::window_micros_i64(u128::MAX) == i64::MAX);
    assert(pages_step::saturating_sub_nonneg_i64(t, 0) == t);
    assert(!pages_step::file_is_tainted(a, None));
    assert(!pages_step::file_is_tainted(a, Some(a)));
    assert(!pages_step::erase_exceeds_catalog(a, a));
    let ph = pages_step::max_pruning_horizon(Some(t), t);
    assert(ph == t);
    let me = pages_step::max_optional_erase(Some(a), b);
    assert(me >= a && me >= b);
    assert(pages_step::should_skip_absorbed_read(false, false));
    assert(!pages_step::should_skip_absorbed_read(true, false));
    assert(pages_step::cold_target_matches(true, true));
    assert(!pages_step::cold_target_matches(true, false));
    assert(pages_step::horizon_check_needed(true, true));
    assert(!pages_step::horizon_check_needed(false, true));
    assert(pages_step::schema_unchanged(true, false));
    assert(!pages_step::schema_unchanged(false, false));
    assert(pages_step::directory_is_valid(true, true));
    assert(!pages_step::directory_is_valid(true, false));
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
    assert(ordered_step::maps_same_len(a, a));
    assert(!ordered_step::has_first_slot(0));
    assert(ordered_step::has_first_slot(1));
    assert(!ordered_step::capacity_nonzero(0));
    assert(ordered_step::capacity_nonzero(1));
    assert(!ordered_step::append_transfers_entries(0));
    assert(ordered_step::append_transfers_entries(1));
    assert(!ordered_step::sorted_needs_sort(1));
    assert(ordered_step::sorted_needs_sort(2));
    assert(!ordered_step::hash_needs_sort(1));
    assert(ordered_step::hash_needs_sort(2));
    assert(ordered_step::entry_value_matches(true, true));
    assert(!ordered_step::entry_value_matches(false, true));
    assert(!ordered_step::cmp_requires_ordering(0, 0));
    assert(ordered_step::cmp_requires_ordering(0, 1));
}

/// Canonical Arrow IPC file framing, 8-byte alignment, metadata ordering, and buffer slice bounds.
fn canonical_ipc_state_machine_invariants_hold(pos: u64, m: u64, b: u64, w: usize, n: usize) {
    if let Some(p) = canonical_step::initial_file_position(m) {
        assert(p as int == 8 + m as int);
    }
    if let Some(np) = canonical_step::next_file_position(pos, m, b) {
        assert(np as int == pos as int + m as int + b as int);
    }
    assert(canonical_step::padded_body_fits(16, 16));
    assert(!canonical_step::padded_body_fits(17, 16));
    if let Some(cap) = canonical_step::padded_block_capacity(w, n) {
        assert(cap as int == w as int + n as int);
    }
    if let Some(tot) = canonical_step::framed_total_bytes(8, w, n) {
        assert(tot as int == 8 + w as int + n as int);
    }
    assert(canonical_step::metadata_key_group(true, false) == 0u8);
    assert(canonical_step::metadata_key_group(false, true) == 1u8);
    assert(canonical_step::metadata_key_group(false, false) == 2u8);
    assert(canonical_step::include_metadata_entry(false, true));
    assert(!canonical_step::include_metadata_entry(true, true));
    assert(canonical_step::time_bit_width(true) == 32i32);
    assert(canonical_step::time_bit_width(false) == 64i32);
    let pad = canonical_step::align8_padding(w);
    assert(pad < 8usize && (w as int + pad as int) % 8 == 0);
    assert(canonical_step::child_count_matches(w, w));
    assert(!canonical_step::fixed_width_needs_slice(0, w, w));
    assert(canonical_step::fixed_width_needs_slice(1, w, w));
    if let Some((start, len)) = canonical_step::fixed_width_slice_bounds(w, n, 8, n) {
        assert(start as int + len as int <= n as int);
    }
    if let Some((bo, bl)) = canonical_step::rebase_zero_slice_bounds(w, n, 4) {
        assert(bo as int == w as int * 4 && bl as int == (n as int + 1) * 4);
    }
    assert(canonical_step::run_end_is_unsliced(0, Some(n), n));
    assert(!canonical_step::run_end_is_unsliced(1, Some(n), n));
    assert(!canonical_step::run_end_is_unsliced(0, None, n));
}

} // verus!
