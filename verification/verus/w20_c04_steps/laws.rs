//! Composition laws for the decisions used by the five production callers.

use crate::{batch_step, expression_step as step, lease_step, line_point, loss_step, lowering_step, member_step};
use vstd::prelude::*;

verus! {

fn a_failed_decode_cannot_erase_the_last_named_put<T, E>(known: Option<T>, latest: T, error: E) {
    let updated = batch_step::retain_id::<T, E>(known, Some(Ok(latest)));
    let invalid = batch_step::retain_id(updated, Some(Err(error)));
    let missing = batch_step::retain_id::<T, E>(invalid, None);
    assert(missing == Some(latest));
}

fn a_missing_current_cut_keeps_its_refusal<C, E, F: FnOnce(u64) -> Result<C, E>>(
    position: u64, refusal: E, read: F,
) {
    let pair = batch_step::cut_pair(position, Err(refusal), read);
    assert(pair == Err(refusal));
}

/// A batch read through the captured head follows its before image even at the last possible position.
fn a_batch_lies_after_the_position_before_it(cursor: u64, requested: u64, head: u64, tx: Option<i64>) {
    if let Some(position) = line_point::retained_upper(cursor, requested, head) {
        let written = line_point::recorded_version(Some(position), tx);
        let prior = batch_step::position_before(position);
        let read = batch_step::reads_batch_time(position, head);
        let birth = batch_step::starts_at_birth(position);
        assert(written == Some(position));
        assert(cursor <= prior < position && position <= head);
        assert(!birth && prior + 1 == position);
        assert(read == (position < head));
        assert(read == (requested < head));
    }
}

fn a_larger_document_is_charged_no_less(small: usize, large: usize, key: usize)
    requires small <= large,
{
    let less = batch_step::event_charge(small, key);
    let more = batch_step::event_charge(large, key);
    assert(128 <= less <= more);
}

/// A reachable NULLIF value or FORMAT operand restores the projection suspended by COALESCE.
fn a_passed_projection_comes_back(usage: step::ArgumentUse, index: usize) {
    let outer = step::argument_rule(step::ArgumentUse::Coalesce, 0, true);
    let passed = step::argument_demand(step::EffectDemand::Projection, outer);
    let rule = step::argument_rule(usage, index, true);
    let restored = step::argument_demand(passed, rule);
    let answer = step::sleep_answer(restored, false, true);
    assert(answer is Attach <==> ((usage is Nullif && index == 0) || (usage is Format && index > 0)));
}

/// Skipped branches, bound-only array elements and forwarded null demands cannot attach a sleep.
fn a_null_demand_reaches_no_effect(guard: Option<bool>, usage: step::ArgumentUse, index: usize) {
    let closed = step::still_reaches(true, true);
    let branch = step::result_demand(closed, guard);
    let skipped = step::sleep_answer(branch, false, true);
    let element = step::element_demand(step::EffectDemand::ArrayShape);
    let bound = step::sleep_answer(element, false, true);
    let rule = step::argument_rule(usage, index, true);
    let demand = step::argument_demand(branch, rule);
    let answer = step::sleep_answer(demand, false, true);
    assert(skipped is Null && bound is Null);
    assert(!(answer is Attach));
    assert((rule is Forward || rule is Coalesce || rule is NullOnly) ==> answer is Null);
}

/// The same promoted decimal produces the same cast in either order of the input kinds.
fn a_sum_ignores_the_order_of_types(a: step::SumInputs, b: step::SumInputs, decimal: Option<(i32, i32)>) {
    let ab = step::sum_widens(a, b);
    let ba = step::sum_widens(b, a);
    let one = lowering_step::mixes_exact(ab, decimal);
    let other = lowering_step::mixes_exact(ba, decimal);
    assert(one == other);
    assert(a != b ==> one == decimal);
}

/// Once a leg has supplied a numeric kind, subsequent legs cannot remove that kind.
fn a_met_type_stays_met(seen: step::SumInputs, next: step::SumInputs) {
    let both = step::sum_widens(seen, next);
    assert(!(seen is Integers) ==> !(both is Integers));
    assert(!(seen is Decimals) ==> !(both is Decimals));
    assert(seen is Mixed ==> both is Mixed);
}

/// Only PG_ADVISORY_UNLOCK_ALL resolves with an empty argument list.
fn a_bare_name_is_no_empty_call(name: step::CatalogName) {
    let bare = step::constant_written(name, false, 1, None, false, false);
    let empty = step::constant_written(name, false, 1, Some(0), false, false);
    assert(bare is Null <==> (name is GetExpr || name is ExpandArray));
    assert(empty is Null <==> name is UnlockAll);
    assert(!(bare is Null && empty is Null));
}

/// Neither qualification nor quoting can make a hidden scalar visible.
fn a_plain_name_is_hidden_least(visibility: step::Visibility, quoted: bool, parts: usize, catalog: bool) {
    let plain = step::name_allowed(visibility, false, 1);
    let spelled = step::name_allowed(visibility, quoted, parts);
    let bare = step::bare_name_ok(quoted, parts, catalog);
    assert(spelled ==> plain);
    assert(plain <==> !(visibility is Hidden));
    assert(bare ==> !quoted);
}

/// A custodian reading back a decision gets the original basis, never an omitted one.
fn a_written_basis_is_read_back(basis: loss_step::Basis) {
    let tag = loss_step::basis_number(basis);
    let read = loss_step::basis_read(tag);
    assert(read == Some(basis));
}

/// Neither a reason nor the decision and time that stand can be mistaken for another.
fn a_told_refusal_is_never_mistaken<T>(left: loss_step::Refusal<T>, right: loss_step::Refusal<T>) {
    let first = loss_step::refusal_number(left);
    let second = loss_step::refusal_number(right);
    assert(first == second <==> left == right);
    assert(first.1 is Some <==> first.0 == 4);
}

/// Joined deadlines leave what the shorter of the two leaves, at every reading of their clock.
proof fn a_joined_deadline_leaves_the_shorter_time(one: i64, other: i64, now: i64)
    ensures
        lease_step::left(lease_step::sooner(one, other), now) <= lease_step::left(one, now),
        lease_step::left(lease_step::sooner(one, other), now) <= lease_step::left(other, now),
{
}

/// A clock that goes on never gives a lease time back.
proof fn a_later_clock_leaves_no_more(deadline: i64, now: i64, later: i64)
    requires now <= later,
    ensures lease_step::left(deadline, later) <= lease_step::left(deadline, now),
{
}

/// A longer window never ends before a shorter one that opens with it.
proof fn a_longer_window_ends_no_earlier(from: u128, short: u128, long: u128)
    requires short <= long,
    ensures lease_step::end(from, short) <= lease_step::end(from, long),
{
}



/// The key of a member starts with the prefix of its reaction, so a scan of the prefix finds it.
proof fn a_member_key_keeps_every_prefix(space: Seq<u8>, reaction: Seq<u8>, member: Seq<u8>)
    requires member_step::starts_with(reaction, space), member_step::starts_with(member, reaction),
    ensures member_step::starts_with(member, space),
{
    assert forall|j: int| 0 <= j < space.len() implies #[trigger] member[j] == space[j] by {
        assert(member[j] == reaction[j]);
        assert(reaction[j] == space[j]);
    }
}

/// An enrollment by keys has lanes, so no consume without a lane takes a place of it.
proof fn a_keyed_enrollment_takes_no_bare_consume(admitted: Option<bool>)
    ensures !member_step::member(true, admitted),
{
}

}
