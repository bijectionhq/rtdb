//! Composition laws for the decisions used by the production callers.

use crate::{admission_step, charges, join_step, review_step};
use vstd::prelude::*;

verus! {

/// A version that has ended by one left row has ended by each later one, so the cursor of a join never has to go back.
proof fn an_ended_version_stays_behind(end: Option<i64>, at: i64, later: i64)
    requires at <= later, join_step::over(end, at),
    ensures join_step::over(end, later),
{
}

/// A slice that goes on in another one never starts where that one is over: joined windows are windows.
proof fn joined_windows_hold_an_instant(from: i64, middle: i64, end: Option<i64>)
    requires !join_step::over(Some(middle), from), !join_step::over(end, middle),
    ensures !join_step::over(end, from),
{
}

/// What a refusal gives back depends only on how much was charged, not on the slices that it was charged for.
proof fn charges_add_up(charged: int, one: int, other: int)
    requires 0 <= charged, 0 <= one, 0 <= other,
    ensures join_step::capped(join_step::capped(charged + one) + other) == join_step::capped(charged + one + other),
{
}

fn a_reserved_part_is_never_free(held: usize, key: usize, child: usize) {
    let total = match charges::with_key(held, key) {
        Some(keyed) => charges::with_child(keyed, child),
        None => None,
    };
    assert(charges::exact(total, held + key + 256 + child));
}

/// An empty message with no allocation costs the same as an absent one.
fn an_empty_message_is_charged_like_none(diagnostics: usize) {
    let absent = charges::header(None, diagnostics);
    let empty = charges::header(Some(0), diagnostics);
    assert(absent == empty);
}

fn reserved_message_capacity_reaches_the_owner(capacity: usize, diagnostics: usize) {
    let retained = match charges::header(Some(capacity), diagnostics) {
        Some(parsed) => charges::retained(parsed, None),
        None => None,
    };
    assert(charges::exact(retained, capacity + diagnostics + 384));
}

fn array_slots_are_counted_before_their_children(capacity: usize, slot: usize, child: usize) {
    let total = match charges::node(charges::Storage::Array { capacity, slot }) {
        Some(bytes) => charges::with_child(bytes, child),
        None => None,
    };
    assert(charges::exact(total, capacity * slot + child));
}

/// Every entry before a passed one is passed, so what a frontier leaves of an ordered ledger is its tail.
proof fn a_frontier_passes_a_prefix(earlier: u64, position: u64, through: Option<u64>)
    requires earlier <= position, review_step::passed(position, through),
    ensures review_step::passed(earlier, through),
{
}

/// A frontier that moves on gives up nothing that it had passed.
proof fn a_later_frontier_passes_as_much(position: u64, through: u64, later: u64)
    requires through <= later, review_step::passed(position, Some(through)),
    ensures review_step::passed(position, Some(later)),
{
}

/// A review that failed never tells that a ledger is settled.
proof fn a_failed_review_never_settles<T>(held: Option<T>)
    ensures !(review_step::told(held, false) is Settled),
{
}

/// The record of a Permit never turns an admitted request into a refused one.
proof fn a_recorded_permit_only_admits(tagged: bool)
    ensures
        admission_step::vouched(true, tagged),
        admission_step::vouched(false, tagged) ==> !tagged,
{
}

}
