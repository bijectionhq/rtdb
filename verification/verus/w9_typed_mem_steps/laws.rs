//! Cross-step invariants over the pure state-machine decision modules carved from
//! `rtdb-typed-model` and `rtdb-query` (`seek`, `planning`, `query_witness`, `query`, `read/primary`) and
//! `rtdb-typed-memory` (`memory/purge`).

use crate::planning_step;
use crate::primary_step;
use crate::purge_step;
use crate::query_step;
use crate::query_witness_step;
use crate::seek_step;
use vstd::prelude::*;

verus! {

/// The owner comparison and the first unit lookup can suppress later lookups
/// without changing which events a purge excludes.
fn purge_projection_preserves_eligibility(local: bool, hit: bool, closed: bool) {
    let full = purge_step::purge_settled_event_excluded(local, hit, closed);
    let reached = local && hit;
    let observed = purge_step::purge_settled_event_excluded(local, reached, reached && closed);
    assert(observed == full);
    assert((!observed) == (local && hit && !closed));
}

/// Seek prefix product stays within `MAX_ORDERED_PREFIXES`, consumed prefix lengths
/// never exceed key length, and place-label count admission refuses unverified counts.
fn seek_prefix_and_count_invariants_hold(
    product: usize, set_len: usize, key: &[u8], rest: &[u8],
) {
    let plcv0 = seek_step::place_label_count_verdict(true, true, false);
    assert(plcv0 is Refused);
    let plcv1 = seek_step::place_label_count_verdict(true, true, true);
    assert(plcv1 is AdmittedPlaceCount);
    let scr0 = seek_step::sought_column_role(true, true, true);
    assert(scr0 is Pinned);
    let scr1 = seek_step::sought_column_role(false, true, true);
    assert(scr1 is Window);
    let owrc = seek_step::ordered_window_range_count(false, set_len);
    assert(owrc == 0usize);
    let hcb = seek_step::histories_cover_batch(3usize, 2usize);
    assert(!hcb);
    if let Some(next) = seek_step::prefix_product_step(product, set_len) {
        assert(next <= crate::prefix::MAX_ORDERED_PREFIXES);
    }
    if let Some(prefix) = crate::prefix::consumed(key, rest) {
        assert(prefix@.len() <= key@.len());
        assert(prefix@ == key@.take(prefix@.len() as int));
    } else {
        assert(rest@.len() > key@.len());
    }
}

/// A receipt never appends a duplicate or an alternative outside its domain.
/// It can explain rejecting the chosen ordered seek only for cost or budget.
fn receipt_admission_respects_limits_and_domain(
    count: usize, duplicate: bool, compatible: bool, same: bool, ordered: bool, cost: bool,
) {
    let room = planning_step::receipt_push_admitted(count, duplicate);
    let allowed = planning_step::may_reject_candidate(compatible, same, ordered, cost);
    assert(room && allowed ==> count < planning_step::MAX_REJECTED_ALTERNATIVES && !duplicate && compatible);
    assert(allowed && same ==> ordered && cost);
    assert(compatible && !same && !duplicate && count == 0 ==> room && allowed);
}

/// Recorded-answer replay bounds reject backward cuts, ranked capture requires a derived
/// footprint, body tag selection is total, and visibility requires access admission.
fn query_witness_replay_and_tag_invariants_hold(
    through: u64, basis: u64, window: u64, instant: i64, cut: i64,
) {
    let derived = query_witness_step::ranked_capture_refused(true, false);
    assert(!derived);
    let places = query_witness_step::ranked_capture_refused(true, true);
    assert(places);
    let crce = query_witness_step::can_reuse_count_erasure(true, true, true, true, true, true);
    assert(!crce);
    let rbtk0 = query_witness_step::recorded_body_tag_kind(true, true);
    assert(rbtk0 is AggregatePage);
    let rbtk1 = query_witness_step::recorded_body_tag_kind(false, true);
    assert(rbtk1 is LiveAggregate);
    let rbtk2 = query_witness_step::recorded_body_tag_kind(false, false);
    assert(rbtk2 is Ordinary);
    let arv = query_witness_step::agrees_row_visible(true, true, false);
    assert(!arv);
    if query_witness_step::admits_series_replay_distance(through, basis, window) {
        assert(through >= basis && through - basis <= window);
    }
    if query_witness_step::should_update_live_at(instant, cut) {
        assert(instant > cut);
    }
}

/// Query projection join is dominated by `Expiry`, section resumption rejects staged
/// overlays, vector cursor layout separates temporal windows, and checked count add
/// never overflows `i64`.
fn query_projection_and_counter_invariants_hold(
    cur: query_step::ProjectionKind, total: Option<i64>, delta: i64,
    key_bytes: u64, shown_bytes: u64,
) {
    let cp = query_step::combine_projections(cur, query_step::ProjectionKind::Expiry);
    assert(cp is Expiry);
    let pkc0 = query_step::projection_keeps_column(query_step::ProjectionKind::All, false);
    assert(pkc0);
    let pkc1 = query_step::projection_keeps_column(query_step::ProjectionKind::Expiry, true);
    assert(!pkc1);
    let asr = query_step::admits_section_resume(true, false, true);
    assert(!asr);
    let vcl0 = query_step::vector_cursor_layout(true, false);
    assert(vcl0 == 4u8);
    let vcl1 = query_step::vector_cursor_layout(false, false);
    assert(vcl1 == 1u8);
    let lrp = query_step::live_rows_positive(0i64);
    assert(!lrp);
    if delta > 0i64 {
        if let Some(sum) = query_step::checked_count_add(total, delta) {
            assert(total matches Some(t) && sum as int == t as int + delta as int);
        }
    }
    if shown_bytes <= key_bytes {
        let rel = query_step::admit_group_release_bytes(key_bytes, shown_bytes, true);
        assert(rel <= key_bytes);
    }
}

/// Primary row windows keep unrestricted destination counts bounded, row-window
/// allowance respects `WINDOW_SLACK`, and unkept release never exceeds window charge.
fn primary_window_and_release_invariants_hold(
    limit: usize, window_charge: u64, kept: u64, output_end: usize,
) {
    let dww = primary_step::destinations_within_window(Some(limit), limit, true);
    assert(dww);
    let pra = primary_step::primary_ranges_admitted(true, true, true);
    assert(!pra);
    let poe = primary_step::primary_order_eligible(true, false, 1usize, true, false);
    assert(!poe);
    let rwa = primary_step::row_window_allowance(limit);
    assert(rwa >= primary_step::WINDOW_SLACK as u64);
    let cpap = primary_step::choose_primary_access_path(false, true);
    assert(cpap is PrimaryKeySeek);
    let sfeb0 = primary_step::system_from_extra_bytes(true);
    assert(sfeb0 == 8usize);
    let sfeb1 = primary_step::system_from_extra_bytes(false);
    assert(sfeb1 == 0usize);
    let released = primary_step::unkept_window_release(window_charge, kept);
    assert(released <= window_charge);
    if output_end < usize::MAX {
        let pee = primary_step::prefix_examined_end(output_end, true);
        assert(pee == output_end + 1usize);
    }
}

/// Purge series-forget, lineage birth clamping, reflection gating,
/// and snapshot validation preserve fail-closed family erasure invariants.
fn purge_family_and_snapshot_invariants_hold(
    shared: u64, birth: u64, at: u64, told: u64,
) {
    let put_flags = purge_step::series_forget_flags(true, false, false, true, false, false);
    assert(put_flags.reached && !put_flags.stands);
    let mio0 = purge_step::member_is_open(true, 1usize);
    assert(!mio0);
    let mio1 = purge_step::member_is_open(false, 0usize);
    assert(!mio1);
    let rma = purge_step::reflect_mask_applies(true, 5usize, 1usize);
    assert(!rma);
    let esip = purge_step::erase_status_is_pending(true, false);
    assert(esip);
    let psee = purge_step::purge_settled_event_excluded(false, true, false);
    assert(psee);
    let ssa = purge_step::single_snapshot_allowed(2usize, false);
    assert(!ssa);
    let next_shared = purge_step::shared_birth_min(shared, birth);
    assert(next_shared <= shared && next_shared <= birth);
    let expired = purge_step::release_key_expired(Some(at), told);
    assert(!expired <==> at >= told);
}

/// A surviving key belongs to this issuer and cannot survive its publication.
fn snapshot_target_is_local(at: u64, target: u64, published: bool, told: u64) {
    let accepted = purge_step::snapshot_key_matches(at, Some(target), published);
    let backed = purge_step::receipt_backed(true, published);
    assert(backed ==> !accepted);
    let expired = purge_step::release_key_expired(Some(target), told);
    let settled = purge_step::snapshot_key_matches(at, None, published);
    assert(settled);
    assert((accepted && !expired) <==> target == at && !published && at >= told);
}

} // verus!
