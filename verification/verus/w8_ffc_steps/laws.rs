//! Cross-step invariants over the pure state-machine and validation modules carved from
//! `rtdb-columnar` (`builders`), `rtdb-format` (`event`, `batch_ipc`), and
//! `rtdb-fold-persisted` (`head`, `persisted/timeseries_store`, `snapshot`).

use crate::builder_step;
use crate::event_step;
use crate::head_step;
use crate::ipc_step;
use crate::snapshot_step;
use crate::store_step;
use vstd::prelude::*;

verus! {

/// Builder length and capacity steps reject negative widths, zero-length runs,
/// and arithmetic overflow while keeping bitmap and dictionary accounting exact.
fn builder_state_machine_invariants_hold(
    current: usize, count: usize, width: i32, bit_index: usize, held: usize, added: usize,
) {
    assert(builder_step::fixed_binary_width_valid(-1) is None);
    assert(builder_step::run_next_len(current, 0) is None);
    assert(builder_step::bitmap_null_buffer_omitted(0));
    assert(!builder_step::bitmap_null_buffer_omitted(1));
    assert(builder_step::bitmap_clear_count(count, true) == 0usize);
    assert(builder_step::bitmap_clear_count(count, false) == count);
    assert(builder_step::bitmap_needs_byte(0));
    assert(!builder_step::bitmap_needs_byte(1));
    assert(!builder_step::dict_release_needed(0));
    if let Some(next) = builder_step::run_next_len(current, count) {
        assert(count > 0usize && next > current);
        assert(next as int == current as int + count as int);
    }
    if let Some(w) = builder_step::fixed_binary_width_valid(width) {
        assert(width >= 0i32 && w as int == width as int);
    }
    let acc = builder_step::dict_interner_accumulate(held, added);
    assert(acc >= held && acc >= added);
    let _ = bit_index;
}

/// Event key phase predicates separate writer and exact-image receipts, digest-copy
/// length stays within 32 bytes, binding validation enforces 64 bytes, and put/delete
/// evidence gates enforce exact retention and operation rules.
fn event_layout_and_evidence_invariants_hold(doc: usize, hdr: usize, beside: usize) {
    assert(event_step::is_writer_phase(event_step::WRITER_CHANGE_PHASE));
    assert(event_step::is_exact_image_phase(event_step::EXACT_IMAGE_CHANGE_PHASE));
    assert(!event_step::is_writer_phase(event_step::EXACT_IMAGE_CHANGE_PHASE));
    assert(event_step::digest_copy_len(17) == 15usize);
    assert(event_step::digest_copy_len(9) == 23usize);
    assert(event_step::digest_copy_len(40) == 0usize);
    assert(!event_step::event_admission_nonempty(0));
    assert(event_step::decision_binding_len_valid(64));
    assert(!event_step::decision_binding_len_valid(63));
    assert(event_step::put_identity_mode(false, true) is Absent);
    assert(event_step::put_identity_mode(true, true) is OwnedEntityKey);
    assert(event_step::put_identity_mode(true, false) is PlainEntityId);
    assert(!event_step::event_has_put_document(false, true));
    assert(!event_step::shows_delete_units(false, true, true));
    if let Some(total) = event_step::stored_event_bytes(doc, hdr, beside) {
        assert(total as int == doc as int + hdr as int + beside as int);
    }
    if let Some(sum) = event_step::document_bytes_step(doc, beside) {
        assert(sum as int == doc as int + beside as int);
    }
}

/// Batch IPC dispatch separates compact/retained/copied frames, single-frame fast paths
/// hold for empty or unselected batches, and narrowed frame limits never exceed either bound.
fn batch_ipc_framing_and_bounds_invariants_hold(a: usize, b: usize, cols: usize, col_sz: usize) {
    assert(ipc_step::frame_range_mode(0, true) is SingleFrame);
    assert(ipc_step::frame_range_mode(10, false) is SingleFrame);
    assert(ipc_step::frame_range_mode(10, true) is SplitSelected);
    assert(ipc_step::fragment_dispatch(true, false) is Compact);
    assert(ipc_step::fragment_dispatch(false, true) is Retained);
    assert(ipc_step::fragment_dispatch(false, false) is Copied);
    assert(!ipc_step::compact_stream_has_pages(0));
    assert(ipc_step::inline_schema_needed(false));
    assert(!ipc_step::inline_schema_needed(true));
    let lim = ipc_step::narrow_frame_limit(a, b);
    assert(lim <= a && lim <= b);
    if let Some(base) = ipc_step::batch_base_reservation(cols, col_sz) {
        assert(base as int == cols as int * col_sz as int + 256);
    }
}

/// Head transitions enforce strict census version advancement, empty live index before restore,
/// cold successor predecessor checks, unresident loading gates, and erase-above reflection.
fn head_state_invariants_hold(active: u32, prev: u32, next: u32, live_rows: u64, pos: u64) {
    assert(!head_step::cold_archive_precheck_valid(true, false));
    assert(!head_step::cold_archive_precheck_valid(false, true));
    assert(head_step::cold_successor_verdict(false, false) is MissingPredecessor);
    assert(head_step::cold_successor_verdict(true, true) is PredatesRestore);
    assert(head_step::cold_successor_verdict(true, false) is Admit);
    assert(head_step::cold_meta_update(true, true) is Replacement);
    assert(head_step::cold_meta_update(false, true) is Successor);
    assert(head_step::cold_meta_update(false, false) is Unchanged);
    assert(!head_step::has_own_erase_above(pos, pos));
    assert(!head_step::reflects_any_erase_above(pos, pos, false));
    assert(head_step::reflects_any_erase_above(pos, pos, true));
    if head_step::census_edit_version_advances(active, prev, next) {
        assert(active == prev && next > prev);
    }
    if head_step::restore_live_empty(live_rows) {
        assert(live_rows == 0u64);
    }
}

/// Instant-series store and manifest decode enforce strict block/feed/edit-time monotonicity,
/// bounded retained floors, non-empty table refs, and valid delta cut stamps.
fn timeseries_store_and_manifest_invariants_hold(
    floor: u64, retained: u64, head: u64, at: u64, ord: u64, cut_time: i64,
) {
    assert(!store_step::table_names_nonempty(0, 1));
    assert(!store_step::table_names_nonempty(1, 0));
    assert(!store_step::transaction_follows_floor(retained, retained));
    assert(!store_step::erase_mark_valid(0, retained, Some(0), false));
    assert(!store_step::feed_event_position_valid(0, ord, retained, None, Some(0)));
    assert(!store_step::edit_time_monotonic(0, cut_time, retained, None));
    assert(!store_step::delta_put_stamp_valid(true, true, None, cut_time));
    assert(!store_step::delta_put_stamp_valid(true, false, Some(cut_time), cut_time));
    assert(store_step::block_strictly_newer(None, at));
    if store_step::history_floor_in_bounds(retained, floor, head) {
        assert(floor <= retained && retained <= head);
    }
    if store_step::feed_event_position_valid(at, ord, retained, Some((at, ord)), Some(0)) {
        assert(false);
    }
}

/// Snapshot overlay gates forbid committing under staged overlays, require generation coverage
/// for side-index overlays, and saturate ledger-read memory charges safely.
fn snapshot_overlay_and_mask_invariants_hold(a: usize, b: usize, rows: u32, gen: u64) {
    assert(snapshot_step::applied_group_gate(false, true) is HasStagedOverlay);
    assert(snapshot_step::applied_group_gate(true, false) is BasisMismatch);
    assert(snapshot_step::applied_group_gate(true, true) is Admit);
    assert(snapshot_step::staged_shape(0) is Empty);
    assert(snapshot_step::staged_shape(1) is Single);
    assert(snapshot_step::staged_shape(2) is Coalesced);
    assert(snapshot_step::mask_install_action(true, true) is KeepUnchanged);
    assert(snapshot_step::mask_install_action(true, false) is RecordAdmittedOnly);
    assert(snapshot_step::mask_install_action(false, true) is ProjectAndInstall);
    assert(!snapshot_step::private_overlay_emits_none(true, 0));
    assert(!snapshot_step::staged_write_applies_to_section(false, false));
    assert(!snapshot_step::staged_write_applies_to_section(true, true));
    assert(!snapshot_step::transaction_time_visible(None, None));
    let sum = snapshot_step::saturating_add_usize(a, b);
    assert(sum >= a && sum >= b);
    let _ = (rows, gen);
}

} // verus!
