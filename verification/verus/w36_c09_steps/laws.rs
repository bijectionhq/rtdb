//! Composition laws for the bounds of a wait and the counts of an owner's partial.

use crate::{partials_step, wall_gap_step};
use vstd::prelude::*;

verus! {

/// Bounds in order stay in order where either of them is missing.
proof fn a_wait_lies_between_its_bounds(least: Option<u64>, most: Option<u64>)
    requires (least is Some && most is Some) ==> least->Some_0 <= most->Some_0,
    ensures wall_gap_step::at_least(least) <= wall_gap_step::at_most(most),
{
}

/// A missing bound excludes no wait, so it neither vouches for a time nor refuses one.
proof fn a_missing_bound_excludes_nothing(waited: u64)
    ensures wall_gap_step::at_least(None) <= waited <= wall_gap_step::at_most(None),
{
}

/// A longer count never reads as a shorter wait.
proof fn a_capped_count_keeps_its_order(one: int, other: int)
    requires one <= other,
    ensures wall_gap_step::capped(one) <= wall_gap_step::capped(other),
{
}

/// A change and its opposite leave a count as it was, and pass through no count that the owner cannot hold.
proof fn an_opposite_change_restores_a_count(count: int, change: int)
    requires partials_step::holds(count), partials_step::holds(count + change),
    ensures (count + change) + (-change) == count, partials_step::holds((count + change) + (-change)),
{
}

/// A sum that is published is the sum itself and never negative.
proof fn a_published_count_is_whole(sum: Option<i128>)
    ensures partials_step::corpus_count(sum) matches Some(count) ==> count >= 0 && sum == Some(count),
{
}

/// A partial within a cut is within every later one.
proof fn a_later_cut_holds_the_partial(through: u64, cut: u64, later: u64)
    requires partials_step::within(through, cut), cut <= later,
    ensures partials_step::within(through, later),
{
}

}
