//! Composition laws for the decisions used by the six production callers.

use crate::{encode_step, firing_step, join_key_step};
use vstd::prelude::*;

verus! {

/// The sealed position of the same cut settles every query that goes on.
proof fn a_position_of_the_same_cut_seals(goes_on: bool)
    ensures !encode_step::unsealed(goes_on, true, true), !encode_step::unsealed(false, false, false),
{
}

proof fn the_highest_id_ignores_the_order(left: Option<u32>, right: Option<u32>)
    ensures join_key_step::highest(left, right) == join_key_step::highest(right, left),
{
}

proof fn a_layout_costs_the_same_either_way(left: usize, right: usize, held: usize)
    ensures join_key_step::layout(left as int, right as int, held as int)
        == join_key_step::layout(right as int, left as int, held as int),
{
}

/// A compressed failure row owns exactly its own key positions.
proof fn rows_share_no_cell(i: int, j: int, key: int, other: int, width: int)
    requires 0 <= i < j, 0 <= key < width, 0 <= other < width,
    ensures i * width + key < j * width + other,
{
    assert(i * width + width <= j * width) by (nonlinear_arith)
        requires i + 1 <= j, width > 0;
}

/// A time has one number of whole minutes, and a longer time never has fewer.
proof fn minutes_follow_the_time(millis: int, longer: int, one: int, other: int)
    requires millis <= longer, firing_step::minutes_in(millis, one), firing_step::minutes_in(longer, other),
    ensures one <= other, millis == longer ==> one == other,
{
}

}
