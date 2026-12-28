//! Cross-step invariants over the pure state-machine decision modules carved from
//! `rtdb-typed-model` and `rtdb-typed-engine` (`seek`, `planning`, `recorded_answer`, `query`, `read/primary`) and
//! `rtdb-typed-memory` (`memory/purge`).

use crate::planning_step;
use crate::primary_step;
use crate::purge_step;
use crate::query_step;
use crate::recorded_answer_step;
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
        assert(next <= seek_step::MAX_ORDERED_PREFIXES);
    }
    if let Some(prefix) = seek_step::consumed(key, rest) {
        assert(prefix@.len() <= key@.len());
        assert(prefix@ == key@.take(prefix@.len() as int));
    } else {
        assert(rest@.len() > key@.len());
    }
}

/// Planning join access forbids per-row membership batches, adaptive windows stay
/// within `1..=SIDE_LIMIT`, and join multipliers preserve left-join floor (`>= 1_000`)
/// and semi/anti probability ceiling (`<= 1_000`).
fn planning_access_window_and_multiplier_invariants_hold(
    remaining: u64, max_read: u64, observed: Option<u64>, max_rows: usize,
    fanout: u64, left_domain: Option<u64>, right_ndv: Option<u64>, sel: Option<u16>,
) {
    let per_row_non_unique = planning_step::choose_join_access(false, true, false, false, true, false);
    let per_row_unique_res = planning_step::choose_join_access(false, true, true, false, true, true);
    let clear_semi = planning_step::choose_join_access(false, false, false, false, true, false);
    assert(per_row_non_unique is Runs);
    assert(per_row_unique_res is Runs);
    assert(clear_semi is Existence);
    let target = planning_step::adaptive_target_bytes(remaining, max_read);
    assert(target <= remaining);
    let rows = planning_step::adaptive_window_rows(target, observed, max_rows);
    assert(1usize <= rows && rows <= planning_step::SIDE_LIMIT);
    let sel_bps = planning_step::multiplier_clamp_bps(sel);
    let prob = planning_step::match_prob_milli(left_domain, right_ndv);
    assert(sel_bps <= 10_000u64);
    assert(1u64 <= prob && prob <= 1_000u64);
    let left_mult = planning_step::inner_or_left_multiplier(true, fanout, prob, sel_bps);
    assert(left_mult >= 1_000u64);
    if let Some(semi_mult) = planning_step::semi_or_anti_multiplier(false, true, prob, sel_bps) {
        assert(semi_mult <= 1_000u64);
    }
    let rcv = planning_step::relationship_count_valid(0usize);
    assert(!rcv);
    let jodv = planning_step::join_order_determine_verdict(true, false, true, true, true, true, true, false);
    assert(jodv is Fixed);
    let pobs = planning_step::probe_overhead_by_shape(0u8, fanout);
    assert(pobs == 1_000u64);
}

/// Recorded-answer replay bounds reject backward cuts, ranked capture requires a derived
/// footprint, body tag selection is total, and visibility requires access admission.
fn recorded_answer_replay_and_tag_invariants_hold(
    through: u64, basis: u64, window: u64, instant: i64, cut: i64,
) {
    let derived = recorded_answer_step::ranked_capture_refused(true, false);
    assert(!derived);
    let places = recorded_answer_step::ranked_capture_refused(true, true);
    assert(places);
    let crce = recorded_answer_step::can_reuse_count_erasure(true, true, true, true, true, true);
    assert(!crce);
    let rbtk0 = recorded_answer_step::recorded_body_tag_kind(true, true);
    assert(rbtk0 is AggregatePage);
    let rbtk1 = recorded_answer_step::recorded_body_tag_kind(false, true);
    assert(rbtk1 is LiveAggregate);
    let rbtk2 = recorded_answer_step::recorded_body_tag_kind(false, false);
    assert(rbtk2 is Ordinary);
    let arv = recorded_answer_step::agrees_row_visible(true, true, false);
    assert(!arv);
    let apsd = recorded_answer_step::admits_place_set_dependency(true, 2usize);
    assert(!apsd);
    if recorded_answer_step::admits_series_replay_distance(through, basis, window) {
        assert(through >= basis && through - basis <= window);
    }
    if recorded_answer_step::should_update_live_at(instant, cut) {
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

/// Purge series-forget, lineage birth clamping, reflection gating, deadline origin,
/// and snapshot validation preserve fail-closed family erasure invariants.
fn purge_family_and_snapshot_invariants_hold(
    shared: u64, birth: u64, requested: Option<i64>, system_time: i64, at: u64, told: u64,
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
    let origin = purge_step::erase_deadline_origin(requested, system_time);
    assert(origin <= system_time);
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
