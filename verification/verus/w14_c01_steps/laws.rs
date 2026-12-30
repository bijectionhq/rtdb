//! Composition laws for decisions used together by production callers.

use crate::{answer_admission, answer_step, fold_step, history_pin_bound_step, images_step, mover_step, program_step};
use vstd::prelude::*;
use crate::row_admission_step as rows;
use crate::staged_admission as edits;

verus! {

/// Every admitted component contributes one dependency, report slot and flag to the same wire index.
fn all_fused_slots_cross<F, S>(footprints: &[F], served: &[S], truncated: &[bool], most: usize) {
    if let Some(columns) = answer_step::fused_columns(footprints, served, truncated, most) {
        let admissible = answer_step::components_sound(columns.footprints.len(), most);
        assert(admissible);
        assert(columns.served@.len() == columns.footprints@.len());
        assert(columns.truncated@.len() == columns.footprints@.len());
        assert forall|i: int| 0 <= i < footprints@.len() implies
            #[trigger] columns.footprints@[i] == footprints@[i]
                && columns.served@[i] == served@[i] && columns.truncated@[i] == truncated@[i] by {}
    }
}

/// No row page can claim the summary slot. A section aggregate keeps that exact slot.
fn section_evidence_routing(summary: Option<u64>, rows: Option<u64>, foreign: bool) {
    let own = answer_step::section_footprint(summary, Some(rows));
    let aggregate = answer_step::section_footprint(summary, None);
    let allowed = answer_step::local_evidence(summary.is_some(), foreign);
    assert(own == rows && aggregate == summary);
    assert(allowed ==> aggregate is None && !foreign);
}

/// Even when there are zero rows, the supplied column is present and untouched.
fn system_time_column_crosses(times: &[Option<i64>]) {
    let present = answer_step::system_column(times.len(), Some(times));
    let absent = answer_step::system_column::<Option<i64>>(times.len(), None);
    assert(present == Ok(Some(times)));
    assert(absent == Ok(None));
}

/// M59 at the protobuf field boundary for both the answer's next and the request's after.
fn contributor_round_trip(key: &[u8], start: i64, delivered: u64) {
    let (bytes, time, count) = answer_step::contributor_fields(key, start, delivered);
    let opened = answer_step::contributor_cursor(bytes, time, count);
    assert(opened is Some);
    if let Some((again, from, seen)) = opened {
        assert(again@ == key@ && from == start && seen == delivered);
    }
}

fn contributor_reencodes(key: &[u8], start: Option<i64>, delivered: Option<u64>) {
    let opened = answer_step::contributor_cursor(key, start, delivered);
    assert((opened is None) <==> (start is None || delivered is None));
    if let Some((bytes, time, count)) = opened {
        let (again, from, seen) = answer_step::contributor_fields(bytes, time, count);
        assert(again@ == key@ && from == start && seen == delivered);
    }
}

/// No source may claim a full-recall page on an approximate route or after an approximate prefix.
fn full_recall_binds_the_route(
    route: answer_admission::VectorRouteKind, bound: u64, examined: u64, beyond: u64,
    exact: bool, observed: bool, prior: bool,
) {
    let report = answer_admission::VectorReport {
        mode: answer_admission::VectorMode::Approximate(0x3ff0_0000_0000_0000),
        route, bound, examined, beyond, exact, after_approximate: prior,
    };
    let page = answer_admission::vector_consistent(report, observed);
    let explicit = answer_admission::vector_consistent(answer_admission::VectorReport {
        mode: answer_admission::VectorMode::Exact,
        route, bound, examined, beyond, exact, after_approximate: prior,
    }, observed);
    assert(explicit == page);
    let distance = answer_admission::valid_distance(bound);
    assert(page ==> exact && !prior && distance && beyond <= examined);
    assert(page && observed ==> route is Flat);
}

/// Without a ceiling, an exact request needs a full bound, a complete prefix and zero exclusions.
fn exact_vector_reaches_the_end(report: answer_admission::VectorReport) {
    let answered = answer_admission::vector_answers(Some(answer_admission::VectorMode::Exact), report, None);
    assert(answered ==> report.mode is Exact && report.exact && !report.after_approximate);
    assert(answered ==> report.bound == 4611686018427387904 && report.beyond == 0);
}

/// A vector answer may certify a shorter bound only with a strictly smaller caller ceiling.
fn an_exact_interior_bound_needs_a_ceiling(report: answer_admission::VectorReport, outside: Option<bool>) {
    let answered = answer_admission::vector_answers(Some(report.mode), report, outside);
    assert(answered && report.exact && report.bound != 4611686018427387904 ==> outside == Some(true));
}

/// With both coordinates present, a staged edit and a served row have identical address limits.
fn staged_and_served_agree(place: usize, id: usize, most: usize, allowed: bool) {
    let staged = crate::staged_admission::valid_address(place, id, most);
    let served = rows::ordered_cursor(true, id, Some(place), most, allowed);
    let omitted = rows::ordered_cursor(true, id, None, most, allowed);
    assert(served == (staged && allowed));
    assert(omitted == (1 <= id <= most));
}

fn staged_replacement_needs_a_served_key(
    place: usize, id: usize, most: usize, selected: bool, same_place: bool, same_id: bool, valid_span: bool,
) {
    let address = edits::valid_address(place, id, most);
    let payload = edits::replacement_fits(same_place, same_id, valid_span);
    let issue = edits::edit_issue(address, selected, Some(payload));
    let served = rows::ordered_cursor(true, id, Some(place), most, selected);
    assert((issue is None) <==> (served && same_place && same_id && valid_span));
    assert((issue == Some(edits::EditIssue::Address)) <==> !served);
}

fn staged_sample_checks_lifetime_after_selection(
    address: bool, selected: bool, expires: bool, accepted: bool, absolute: bool, relative: bool,
) {
    let lifetime = edits::sample_fits(expires, accepted, absolute, relative);
    let issue = edits::edit_issue(address, selected, Some(lifetime));
    assert((issue == Some(edits::EditIssue::Payload)) <==>
        (address && selected && (accepted || (!expires && (absolute || relative)))));
}

fn a_replacement_spends_two_edits(limit: usize) {
    let retract = edits::accepts_edit(None, false);
    let replace = edits::accepts_edit(Some(false), true);
    let fits = edits::edits_fit(1, 1, limit);
    assert((retract && replace && fits) <==> limit >= 2);
}

fn a_retraction_charges_both_coordinates(place: usize, id: usize, cap: usize) {
    let prefix = edits::charge_bytes(Some(0), place, cap);
    let total = edits::charge_bytes(prefix, id, cap);
    assert(match total {
        Some(used) => used == place + id && used <= cap,
        None => place + id > cap,
    });
}

fn only_an_empty_overlay_fits_both_storage_kinds(rows: usize, series: usize, limit: usize) {
    let ordinary = edits::storage_fits(false, rows, series, limit);
    let instant = edits::storage_fits(true, rows, series, limit);
    let empty = edits::empty(rows, series);
    assert((ordinary && instant) == empty);
}

fn ordered_continuation_needs_precision(selected: bool, advanced: Option<bool>, covered: Option<bool>) {
    let coarse = rows::ordered_end(selected, false, advanced, covered);
    let precise = rows::ordered_end(selected, true, advanced, covered);
    let progress = rows::admits_row_boundary(selected, advanced, covered);
    assert(!coarse && precise == progress);
}

/// At the bound only further slices of the last key fit, regardless of the resume evidence.
fn unit_limit_counts_keys(limit: usize, resume: Option<Option<bool>>) {
    let full = rows::UnitCount::Within(limit);
    let slice = rows::unit_next(full, limit, true);
    let excess = rows::unit_next(full, limit, false);
    let more = rows::unit_next(excess, limit, true);
    assert(slice == full && excess is Exceeded && more is Exceeded);
    let before = rows::unit_end(full, limit, resume);
    let same = rows::unit_end(slice, limit, resume);
    let refused = rows::unit_end(more, limit, resume);
    assert(before == same && !refused);
}

/// A unit page may omit a continuation at any size within budget. A supplied one needs a row.
fn unit_page_needs_a_last_identity(identities: usize, limit: usize) {
    let count = rows::UnitCount::Within(identities);
    let absent = rows::unit_end(count, limit, None);
    let empty = rows::unit_end(count, limit, Some(None));
    let matched = rows::unit_end(count, limit, Some(Some(true)));
    let other = rows::unit_end(count, limit, Some(Some(false)));
    assert(!empty && !other && absent == matched && matched == (identities <= limit));
}

fn primary_page_cannot_switch_precision(timed: bool, selected: bool) {
    let changed = rows::primary_bounds(true, Some(timed), true, Some(!timed), selected);
    let missing = rows::primary_bounds(true, Some(timed), true, None, selected);
    let kept = rows::primary_bounds(true, Some(timed), true, Some(timed), selected);
    assert(!changed && !missing && kept == selected);
}

/// Exact nearest answers with one probe per left hit use the same domain as the request.
fn nearest_request_matches_answer_bounds(limit: u32, rows: u32, per: u32, cap: u32, radius: u64, hits: usize) {
    let left = answer_admission::join_limit(limit, rows);
    let right = answer_admission::join_limit(per, cap);
    let distance = answer_admission::valid_distance(radius);
    let accepted = answer_admission::admits_nearest_join_bounds(true, limit, rows, per, cap, distance, hits, hits);
    assert(accepted == (left && right && answer_admission::valid_distance_spec(radius)));
}

/// The order in which a register lists its fences does not change the one that ends first.
proof fn earliest_fence_ignores_the_order(held: Option<i64>, one: i64, other: i64)
    ensures
        history_pin_bound_step::least(Some(history_pin_bound_step::least(held, one)), other)
            == history_pin_bound_step::least(Some(history_pin_bound_step::least(held, other)), one),
{
}

/// Neither operand can make a combination constant that the other one keeps from it.
proof fn a_constant_has_constant_operands(left: bool, right: bool, volatile: bool)
    ensures
        program_step::constant(left || right, volatile)
            <==> program_step::constant(left, volatile) && program_step::constant(right, volatile),
{
}

/// A moment that went on to the later of two never stands behind either.
proof fn a_later_moment_regresses_from_neither(at: i64, held: i64)
    ensures
        !fold_step::behind(fold_step::latest(at, held), held),
        !fold_step::behind(fold_step::latest(at, held), at),
        fold_step::behind(at, held) ==> fold_step::latest(at, held) == held,
{
}

/// Only a member without a root waits for one that owes nothing.
proof fn a_root_that_owes_nothing_settles_the_wait(count: usize)
    ensures
        images_step::owes(Some(count)) <==> count > 0,
        !images_step::owes(None),
{
}

/// The order of a drain is strict and total over databases with different names.
proof fn a_drain_orders_every_two_databases(a: u64, x: u128, b: u64, y: u128)
    ensures
        !(mover_step::precedes(a, x, b, y) && mover_step::precedes(b, y, a, x)),
        x != y ==> mover_step::precedes(a, x, b, y) || mover_step::precedes(b, y, a, x),
{
}

proof fn a_drain_order_is_transitive(a: u64, x: u128, b: u64, y: u128, c: u64, z: u128)
    requires mover_step::precedes(a, x, b, y), mover_step::precedes(b, y, c, z),
    ensures mover_step::precedes(a, x, c, z),
{
}

/// A sound hit names a component that ranked it, so a fusion without components has no hits.
proof fn a_ranked_hit_needs_a_component(ranks: Seq<Option<u32>>, components: nat, window: u32)
    requires answer_step::ranked(ranks, components, window),
    ensures components > 0, window >= 1,
{
    let i = choose|i: int| 0 <= i < ranks.len() && #[trigger] ranks[i] is Some;
    assert(answer_step::placed(ranks[i], window));
}
}
