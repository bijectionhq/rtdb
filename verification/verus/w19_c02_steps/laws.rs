//! Composition laws for the decisions used by the six production callers.

use crate::{admission_step, clock_step, directory_step, metadata_step, port_step, register_step, walk_step};
use crate::metadata_step::LikeToken;
use vstd::prelude::*;

verus! {

/// For the same database, freshness and adjacency claims, lowering the cut preserves both ceilings.
fn a_lower_cut_reaches_the_same_target(low: u64, high: u64, after: u64, window: u64, target: Option<u64>)
    requires low <= high,
{
    let upper = directory_step::replacement_fits(true, true, true, high, after, window, target);
    let lower = directory_step::replacement_fits(true, true, true, low, after, window, target);
    assert(upper ==> lower);
}

/// Two retirements in one accepted answer descend on both axes, even when their coordinates differ.
fn two_retirements_descend(
    first: u64, second: u64, first_version: u64, second_version: u64, live: u64, cap: u64, floor: u64,
) {
    let current = admission_step::Newer { opened: Some(first), retired_at: None };
    if let Some(prior) = admission_step::step_back(current, Some(second), first, Some(first_version), cap, floor, live) {
        let birth = admission_step::step_back(prior, None, second, Some(second_version), cap, floor, live);
        assert(birth is Some ==> second < first && second_version < first_version && floor <= cap && cap < second_version);
    }
}

fn a_floor_holds_every_earlier_collection(before: u64, later: u64, floor: u64)
    requires before <= later,
{
    let recent = admission_step::collected_below(later, floor);
    let earlier = admission_step::collected_below(before, floor);
    assert(recent ==> earlier);
}

fn a_proof_stays_in_view(position: u64, at: u64, later: u64, same_segment: bool)
    requires at <= later,
{
    let now = directory_step::opening_reaches(position, at, same_segment);
    let next = directory_step::opening_reaches(position, later, same_segment);
    assert(now ==> next);
}

fn another_log_shows_only_what_reaches_its_cut(position: u64, at: u64) {
    let visible = directory_step::opening_reaches(position, at, false);
    assert(visible == (position <= at));
}

fn a_retired_collection_is_bounded_by_both_cuts(live: u64, cap: u64, floor: u64, before: u64, version: u64) {
    let retired = admission_step::retired_floor(None, version, floor, live, cap);
    let collected = admission_step::collected_below(before, floor);
    assert(retired && collected ==> before <= live && before <= cap);
}

/// `_` takes every character that a literal takes, and a star or the end of a pattern takes none by itself.
proof fn one_takes_what_any_literal_takes(asked: char, character: char)
    ensures
        metadata_step::takes(LikeToken::Literal(asked), character) ==> metadata_step::takes(LikeToken::One, character),
        !metadata_step::takes(LikeToken::Star, character),
        !metadata_step::takes(LikeToken::End, character),
{
}

/// No string of the union is read as a bitmask.
proof fn strings_and_bitmasks_have_their_own_child()
    ensures metadata_step::slot(true) != metadata_step::slot(false),
{
}

/// Rounding never makes the shorter of two leases the longer one.
proof fn rounding_keeps_the_order_of_spans(one: (u64, u32), other: (u64, u32))
    requires clock_step::span(one) <= clock_step::span(other),
    ensures
        clock_step::at_most_range(clock_step::span(one) / 1_000)
            <= clock_step::at_most_range(clock_step::span(other) / 1_000),
{
}

/// Of two witnesses at most one reaches further, and a third that reaches further than the second passes the first.
proof fn witnesses_have_one_order(first: Option<i64>, second: Option<i64>, third: Option<i64>)
    ensures
        !(register_step::further(first, second) && register_step::further(second, first)),
        register_step::further(first, second) && register_step::further(second, third)
            ==> register_step::further(first, third),
{
}

/// The oldest pin does not depend on the order in which the pins are read.
proof fn the_oldest_pin_ignores_the_order_of_pins(held: Option<i64>, one: i64, other: i64)
    ensures
        register_step::earliest(Some(register_step::earliest(held, one)), other)
            == register_step::earliest(Some(register_step::earliest(held, other)), one),
{
}

/// A restore that has no recorded time pins at the least one, so its pin is the oldest whatever else is held.
proof fn a_restore_without_a_time_holds_the_oldest_pin(held: Option<i64>)
    ensures register_step::earliest(held, port_step::least_or(None)) == port_step::least_or(None),
{
}

/// A walk missing a pass can neither replace this audit nor stand without a new record outside its reach.
fn walks_need_the_same_evidence(knew: bool, answered: bool, reached: bool) {
    let sufficient = walk_step::covers_audit(knew, answered);
    let repeat = walk_step::stands_again(reached, answered);
    assert(sufficient ==> !repeat && knew && answered);
    assert(!answered ==> !sufficient && (repeat == !reached));
    assert(reached && !knew ==> !sufficient && !repeat);
}

/// Masks that hold an erase hold every erase before it, and no mask holds none.
proof fn masks_hold_every_earlier_erase(masked: Option<u64>, position: u64, earlier: u64)
    requires earlier <= position,
    ensures
        walk_step::masks(masked, position) ==> walk_step::masks(masked, earlier),
        !walk_step::masks(None, position),
{
}

}
