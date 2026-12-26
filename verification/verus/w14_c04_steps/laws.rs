//! Laws over the steps of six callers: what two decisions of one path say together.

use crate::{append_step, bounded_step, generator_step, hold_step, predicates_step, row_deadlines_step};
use vstd::prelude::*;

verus! {

/// Both representations of an observation use the same guard budget.
/// The conditional guards and conditional mutations never use each other's budget.
fn observations_move_between_both_arms_without_changing_the_charge(
    primary: usize, fallback: usize, observed: usize, guards: usize, conditions: usize,
)
    requires
        observed <= primary + fallback,
        primary + fallback + conditions <= usize::MAX,
        guards + conditions + observed <= usize::MAX,
{
    let by_guard = append_step::record_counts(
        guards, append_step::ConditionCharge::Guards(conditions), observed, 0, 0, primary, fallback,
    );
    let by_write = append_step::record_counts(
        guards, append_step::ConditionCharge::Mutations(conditions), observed, 0, 0, fallback, primary,
    );
    assert(by_guard.0 == guards + conditions + observed);
    assert(by_write.1 == primary + fallback + conditions - observed);
    assert(by_guard.0 + by_guard.1 == by_write.0 + by_write.1);
    assert(by_guard.0 + by_guard.1 == guards + conditions + primary + fallback);
}

fn scoped_tuples_charge_each_side_once(tuples: usize, old_holders: usize, final_holders: usize) {
    let count = append_step::tuple_charge(tuples, old_holders, final_holders);
    let charged = append_step::record_counts(
        0, append_step::ConditionCharge::Mutations(count), 0, 0, 0, 0, 0,
    );
    assert(charged.0 == 0 && charged.1 == append_step::charged(tuples as int + old_holders + final_holders));
}

fn a_family_walk_keeps_the_whole_index_or_stops<T>(indexed: T, coverage: Option<bool>) {
    let children = hold_step::capture_children(indexed, coverage);
    assert(children is Some <==> coverage == Some(true));
    assert(children matches Some(retained) ==> retained == indexed);
}

fn only_contention_retries_and_foreign_issuers_are_asked_once<E>(contended: bool, refusal: E, foreign: bool) {
    let failed = hold_step::restore_failure(contended, refusal);
    assert(failed is None <==> contended);
    assert(failed matches Some(reason) ==> reason == refusal);
    let first = hold_step::probe_issuer(foreign, true);
    let second = hold_step::probe_issuer(foreign, false);
    assert(first == foreign && !second);
}

fn a_hot_opening_requires_the_same_segment_and_a_strict_successor(
    own: Option<u128>, fresh: u128, scoped: bool, held: u64, epoch: u64,
) {
    let pair = hold_step::CutPair::Hot(own, fresh);
    let ok = hold_step::stream_settles(pair, scoped, Some(held), epoch, false);
    assert(ok <==> own == Some(fresh) && scoped && held < epoch);
}

fn a_covered_lease_cannot_hide_a_new_head(stored: u64, fresh: u64, scoped: bool, lease: Option<u64>, epoch: u64) {
    let cold = hold_step::stream_settles(hold_step::CutPair::Cold(stored, fresh), scoped, lease, epoch, true);
    let changed = hold_step::stream_settles(hold_step::CutPair::Changed, scoped, lease, epoch, true);
    assert(cold <==> stored == fresh);
    assert(!changed);
}

/// Two puts of a shared row cost two copies on top of the original frame.
fn repeated_row_charge(
    prior: usize, primary: usize, alternative: usize, row: usize, per_op: u32, limit: u32,
) -> (out: Option<usize>)
    requires per_op < usize::MAX, limit < usize::MAX,
    ensures
        out is Some <==> (
            primary as int + row <= per_op && alternative as int + row <= per_op
            && prior as int + row + row <= limit
        ),
        out matches Some(total) ==> total as int == prior as int + row + row,
{
    match append_step::charge_row(prior, primary, row, per_op, limit) {
        None => None,
        Some(next) => append_step::charge_row(next, alternative, row, per_op, limit),
    }
}

/// On a formed request, separately funded recipe contents and append bytes partition the larger frame.
fn recipes_leave_all_framing(wire: usize, encoded: usize, recipes: usize, limit: usize) -> (out: Option<usize>)
    requires recipes <= encoded,
    ensures
        out is Some <==> recipes <= limit,
        out matches Some(bytes) ==> bytes as int + recipes == (if wire > encoded { wire } else { encoded }),
{
    if !append_step::operation_fits(recipes, limit) { return None; }
    Some(append_step::submission_bytes(wire, encoded, recipes))
}

/// Reserving space for the first renewal costs exactly as much as carrying its digest.
fn leased_stage_is_stable(encoded: usize) -> (out: usize)
    ensures out as int == append_step::charged(encoded as int + 34),
{
    let first = append_step::stage_bytes(encoded, true, false);
    let replacement = append_step::stage_bytes(first, true, true);
    assert(first == replacement);
    replacement
}

/// Replacing a lease within the reservation cannot change the measured route.
fn inline_attempt_is_covered(stable: usize, attached: usize, reserved: usize) -> (out: Option<usize>)
    ensures
        out is None <==> attached > reserved,
        out matches Some(total) ==> (
            total as int == append_step::charged(stable as int + reserved as int + 99)
            && total as int >= append_step::charged(stable as int + attached as int + 99)
        ),
{
    if !append_step::lease_fits(attached, reserved) { return None; }
    Some(append_step::inline_bytes(stable, reserved))
}

proof fn a_chart_that_leads_there_leads_back(source: bool, target: bool)
    requires source != target,
    ensures
        generator_step::route(false, source, target) == Some(source),
        generator_step::route(false, target, source) == Some(target),
        generator_step::route(true, source, target) is None,
{
}

proof fn a_rounded_buffer_holds_the_side_it_was_built_for(outer: bool, inner: bool, asked_outer: bool)
    requires
        outer,
        inner,
    ensures
        generator_step::side_held(
            generator_step::kept(outer, true, asked_outer), generator_step::kept(inner, true, !asked_outer),
            if asked_outer { generator_step::Side::Outer } else { generator_step::Side::Inner },
        ),
        generator_step::side_held(false, false, generator_step::Side::Nearest),
        !(generator_step::kept(outer, true, asked_outer) && generator_step::kept(inner, true, !asked_outer)),
{
}

proof fn the_antimeridian_alone_is_no_band(equal: bool, from_west_end: bool, from_east_end: bool, to_west_end: bool)
    requires
        !equal,
        !(from_west_end && from_east_end),
        predicates_step::no_width(equal, from_east_end, to_west_end),
    ensures !predicates_step::turns_round(from_west_end, true),
{
}

proof fn a_place_is_its_own_whatever_its_longitude(polar: bool, whole_turn: bool)
    ensures
        predicates_step::one_place(true, true, polar, whole_turn),
        predicates_step::one_place(false, true, true, whole_turn),
        !predicates_step::one_place(false, false, polar, whole_turn),
{
}

proof fn nothing_that_a_restore_undid_is_at_its_ends(restored: u64, at: u64)
    ensures
        !hold_step::in_undone(restored, restored, at),
        !hold_step::in_undone(restored, at, at),
{
}

proof fn successive_restores_undo_no_version_twice(first: u64, first_at: u64, second: u64, second_at: u64, version: u64)
    requires
        first_at <= second,
        hold_step::in_undone(first, version, first_at),
    ensures !hold_step::in_undone(second, version, second_at),
{
}

proof fn a_further_byte_never_lowers_the_tags(text: Seq<u8>, end: int)
    requires 0 <= end < text.len(),
    ensures
        bounded_step::tags_in(text, end) <= bounded_step::tags_in(text, end + 1),
        bounded_step::tags_in(text, end + 1) <= bounded_step::tags_in(text, end) + 1,
{
}

proof fn a_later_layout_serves_every_earlier_question(generation: u64, earlier: u64, later: u64)
    requires
        earlier <= later,
        !row_deadlines_step::behind(Some(generation), later),
    ensures !row_deadlines_step::behind(Some(generation), earlier),
{
}

proof fn an_attach_is_no_other_intent(descendant: bool, must_exist: bool)
    requires append_step::compatible(must_exist, descendant, true),
    ensures
        !append_step::compatible(must_exist, false, true),
        append_step::compatible(must_exist, descendant, false),
{
}

proof fn sixteen_zero_bytes_name_no_event(bytes: Seq<u8>)
    requires forall|i: int| 0 <= i < bytes.len() ==> #[trigger] bytes[i] == 0,
    ensures !append_step::named_event(bytes),
{
}

}
