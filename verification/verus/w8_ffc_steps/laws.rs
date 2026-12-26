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

/// Moving a mask or field header into a per-item charge cannot change the measured size.
/// A saturated sum still refuses puts at every finite budget below the saturation point.
fn root_admission(held: usize, payload: usize, limit: usize) {
    let mask = store_step::root_charge(store_step::RootPart::Mask { serialized: payload });
    let charge = store_step::root_add(held, mask);
    let header = store_step::root_add(held, 32);
    let separate = store_step::root_add(header, payload);
    assert(charge == separate);
    let field = store_step::root_charge(store_step::RootPart::SampleField { bytes: payload });
    let sample = store_step::root_add(held, field);
    let prefix = store_step::root_add(held, 16);
    let original = store_step::root_add(prefix, payload);
    assert(sample == original);
    let measured = store_step::root_excess(Some(charge), limit);
    assert(limit < usize::MAX ==> ((measured is Some) == (held + 32 + payload > limit)));
    assert(measured matches Some(bytes) ==> bytes == charge);
    let exact = store_step::root_excess(Some(charge), charge);
    assert(exact is None);
    let removal = store_step::root_excess(None, limit);
    assert(removal is None);
}

/// Builder length and capacity steps reject negative widths, zero-length runs,
/// and arithmetic overflow while keeping bitmap and dictionary accounting exact.
fn builder_state_machine_invariants_hold(
    current: usize, count: usize, width: i32, bit_index: usize, held: usize, added: usize,
) {
    let neg_w = builder_step::fixed_binary_width_valid(-1);
    assert(neg_w is None);
    let zero_run = builder_step::run_next_len(current, 0);
    assert(zero_run is None);
    let bm0 = builder_step::bitmap_null_buffer_omitted(0);
    assert(bm0);
    let bm1 = builder_step::bitmap_null_buffer_omitted(1);
    assert(!bm1);
    let clr_t = builder_step::bitmap_clear_count(count, true);
    assert(clr_t == 0usize);
    let clr_f = builder_step::bitmap_clear_count(count, false);
    assert(clr_f == count);
    let need0 = builder_step::bitmap_needs_byte(0);
    assert(need0);
    let need1 = builder_step::bitmap_needs_byte(1);
    assert(!need1);
    let rel0 = builder_step::dict_release_needed(0);
    assert(!rel0);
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
    let is_w = event_step::is_writer_phase(event_step::WRITER_CHANGE_PHASE);
    assert(is_w);
    let is_ei = event_step::is_exact_image_phase(event_step::EXACT_IMAGE_CHANGE_PHASE);
    assert(is_ei);
    let not_w = event_step::is_writer_phase(event_step::EXACT_IMAGE_CHANGE_PHASE);
    assert(!not_w);
    let dc17 = event_step::digest_copy_len(17);
    assert(dc17 == 15usize);
    let dc9 = event_step::digest_copy_len(9);
    assert(dc9 == 23usize);
    let dc40 = event_step::digest_copy_len(40);
    assert(dc40 == 0usize);
    let adm0 = event_step::event_admission_nonempty(0);
    assert(!adm0);
    let bind64 = event_step::decision_binding_len_valid(64);
    assert(bind64);
    let bind63 = event_step::decision_binding_len_valid(63);
    assert(!bind63);
    let pm0 = event_step::put_identity_mode(false, true);
    assert(pm0 is Absent);
    let pm1 = event_step::put_identity_mode(true, true);
    assert(pm1 is OwnedEntityKey);
    let pm2 = event_step::put_identity_mode(true, false);
    assert(pm2 is PlainEntityId);
    let has_doc = event_step::event_has_put_document(false, true);
    assert(!has_doc);
    let del_u = event_step::shows_delete_units(false, true, true);
    assert(!del_u);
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
    let fm0 = ipc_step::frame_range_mode(0, true);
    assert(fm0 is SingleFrame);
    let fm1 = ipc_step::frame_range_mode(10, false);
    assert(fm1 is SingleFrame);
    let fm2 = ipc_step::frame_range_mode(10, true);
    assert(fm2 is SplitSelected);
    let fd0 = ipc_step::fragment_dispatch(true, false);
    assert(fd0 is Compact);
    let fd1 = ipc_step::fragment_dispatch(false, true);
    assert(fd1 is Retained);
    let fd2 = ipc_step::fragment_dispatch(false, false);
    assert(fd2 is Copied);
    let cs0 = ipc_step::compact_stream_has_pages(0);
    assert(!cs0);
    let is_n = ipc_step::inline_schema_needed(false);
    assert(is_n);
    let is_nn = ipc_step::inline_schema_needed(true);
    assert(!is_nn);
    let lim = ipc_step::narrow_frame_limit(a, b);
    assert(lim <= a && lim <= b);
    if let Some(base) = ipc_step::batch_base_reservation(cols, col_sz) {
        assert(base as int == cols as int * col_sz as int + 256);
    }
}

/// Head transitions enforce strict census version advancement, empty live index before restore,
/// cold successor predecessor checks, unresident loading gates, and erase-above reflection.
fn head_state_invariants_hold(active: u32, prev: u32, next: u32, live_rows: u64, pos: u64) {
    let ca0 = head_step::cold_archive_precheck_valid(true, false);
    assert(!ca0);
    let ca1 = head_step::cold_archive_precheck_valid(false, true);
    assert(!ca1);
    let sv0 = head_step::cold_successor_verdict(false, false);
    assert(sv0 is MissingPredecessor);
    let sv1 = head_step::cold_successor_verdict(true, true);
    assert(sv1 is PredatesRestore);
    let sv2 = head_step::cold_successor_verdict(true, false);
    assert(sv2 is Admit);
    let mu0 = head_step::cold_meta_update(true, true);
    assert(mu0 is Replacement);
    let mu1 = head_step::cold_meta_update(false, true);
    assert(mu1 is Successor);
    let mu2 = head_step::cold_meta_update(false, false);
    assert(mu2 is Unchanged);
    let own = head_step::has_own_erase_above(pos, pos);
    assert(!own);
    let ref0 = head_step::reflects_any_erase_above(pos, pos, false);
    assert(!ref0);
    let ref1 = head_step::reflects_any_erase_above(pos, pos, true);
    assert(ref1);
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
    let tn0 = store_step::table_names_nonempty(0, 1);
    assert(!tn0);
    let tn1 = store_step::table_names_nonempty(1, 0);
    assert(!tn1);
    let tf = store_step::transaction_follows_floor(retained, retained);
    assert(!tf);
    let em = store_step::erase_mark_valid(0, retained, Some(0), false);
    assert(!em);
    let fp = store_step::feed_event_position_valid(0, ord, retained, None, Some(0));
    assert(!fp);
    let et = store_step::edit_time_monotonic(0, cut_time, retained, None);
    assert(!et);
    let dp0 = store_step::delta_put_stamp_valid(true, true, None, cut_time);
    assert(!dp0);
    let dp1 = store_step::delta_put_stamp_valid(true, false, Some(cut_time), cut_time);
    assert(!dp1);
    let bn = store_step::block_strictly_newer(None, at);
    assert(bn);
    if store_step::history_floor_in_bounds(retained, floor, head) {
        assert(floor <= retained && retained <= head);
    }
    if store_step::feed_event_position_valid(at, ord, retained, Some((at, ord)), Some(0)) {
        assert(false);
    }
}

/// Snapshot overlay gates forbid committing under staged overlays, require generation coverage
/// for side-index overlays, and saturate ledger-read memory charges safely.
fn snapshot_overlay_and_mask_invariants_hold(a: usize, b: usize, rows: u32, generation: u64) {
    let ag0 = snapshot_step::applied_group_gate(false, true);
    assert(ag0 is HasStagedOverlay);
    let ag1 = snapshot_step::applied_group_gate(true, false);
    assert(ag1 is BasisMismatch);
    let ag2 = snapshot_step::applied_group_gate(true, true);
    assert(ag2 is Admit);
    let ss0 = snapshot_step::staged_shape(0);
    assert(ss0 is Empty);
    let ss1 = snapshot_step::staged_shape(1);
    assert(ss1 is Single);
    let ss2 = snapshot_step::staged_shape(2);
    assert(ss2 is Coalesced);
    let mi0 = snapshot_step::mask_install_action(true, true);
    assert(mi0 is KeepUnchanged);
    let mi1 = snapshot_step::mask_install_action(true, false);
    assert(mi1 is RecordAdmittedOnly);
    let mi2 = snapshot_step::mask_install_action(false, true);
    assert(mi2 is ProjectAndInstall);
    let po = snapshot_step::private_overlay_emits_none(true, 0);
    assert(!po);
    let sw0 = snapshot_step::staged_write_applies_to_section(false, false);
    assert(!sw0);
    let sw1 = snapshot_step::staged_write_applies_to_section(true, true);
    assert(!sw1);
    let tv = snapshot_step::transaction_time_visible(None, None);
    assert(!tv);
    let sum = snapshot_step::saturating_add_usize(a, b);
    assert(sum >= a && sum >= b);
    let _ = (rows, generation);
}

} // verus!
