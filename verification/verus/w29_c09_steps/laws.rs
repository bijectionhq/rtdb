//! What the order of coordinates and the count of contributors promise beyond their single steps.

use crate::contributions::Contributions;
use crate::standardize_w29_step::{first_of_least, lengths};
use crate::union_cost_step::{ComponentChange, stage_component};
use crate::union_w29_step::{LeafStage, Retraction, leaf_stage, retraction};
use std::cmp::Ordering;
use vstd::prelude::*;

verus! {

/// Two runs that agree as far as both go compare the same whichever is asked about first, and tie only at one length.
proof fn a_length_order_turns_with_its_sides(left: int, right: int)
    ensures
        lengths(left, right) == Ordering::Less <==> lengths(right, left) == Ordering::Greater,
        lengths(left, right) == Ordering::Equal <==> left == right,
{
}

/// Lengths order runs one way through a third.
proof fn a_length_order_carries_over(one: int, other: int, third: int)
    requires lengths(one, other) != Ordering::Greater, lengths(other, third) != Ordering::Greater,
    ensures lengths(one, third) != Ordering::Greater,
{
}

/// A ring has one canonical start, so two normalizations of one ring cannot begin at different places.
proof fn a_ring_has_one_start<T>(rank: spec_fn(T) -> int, items: Seq<T>, one: int, other: int)
    requires
        0 <= one < items.len(),
        0 <= other < items.len(),
        first_of_least(rank, items, items.len() as int, one),
        first_of_least(rank, items, items.len() as int, other),
    ensures one == other,
{
    assert(rank(items[one]) <= rank(items[other]));
    assert(rank(items[other]) <= rank(items[one]));
}

/// A leaf that one row brings goes when that row takes it back.
fn a_lone_row_takes_its_leaf_away() -> (out: Retraction)
    ensures out is Last,
{
    let mut growth: usize = 0;
    match stage_component(None, Contributions::one(), &mut growth) {
        ComponentChange::Insert(total) => retraction(Some(total)),
        ComponentChange::Increment(_) | ComponentChange::Overflow => retraction(None),
    }
}

/// A row that brings a leaf another row holds cannot take the leaf away with it.
fn a_shared_leaf_outlives_one_row(held: Contributions) -> (out: Retraction)
    ensures !(out is Last),
{
    let mut growth: usize = 0;
    match stage_component(Some(held), Contributions::one(), &mut growth) {
        ComponentChange::Increment(total) => retraction(Some(total)),
        ComponentChange::Insert(_) | ComponentChange::Overflow => retraction(None),
    }
}

/// A repeated leaf is never refused for want of room.
fn a_repeated_leaf_is_never_refused(retained: usize, limit: usize) -> (out: LeafStage)
    ensures out is Held,
{
    leaf_stage(true, retained, limit)
}

}
