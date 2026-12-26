//! What the shares of a sweep, the arrays of a time of day, a publication and a checksum promise beyond their single steps.

use crate::durable_w29_step::divided;
use crate::feed_coverage_step::slot;
use crate::purge_w29_step::climbs;
use crate::scalar_list_w29_step::{TimeArray, layout};
use vstd::prelude::*;

verus! {

/// Two steps of one share never ask about the same member, wherever the share starts.
proof fn no_share_asks_a_member_twice(passed: usize, one: usize, other: usize, count: usize)
    requires passed <= count, one < count, other < count, one != other,
    ensures slot(passed, one, count) != slot(passed, other, count),
{
}

/// A share as large as the set leaves no member out, wherever it starts.
proof fn a_whole_turn_reaches_every_member(passed: usize, member: usize, count: usize)
    requires passed <= count, member < count,
    ensures exists|step: usize| step < count && #[trigger] slot(passed, step, count) == member,
{
    let step = (if passed <= member { member - passed } else { member + count - passed }) as usize;
    assert(step < count && slot(passed, step, count) == member);
}

/// The width and the unit of a type name one array, so no time is read through the array of another type.
proof fn no_two_time_arrays_share_a_layout(one: TimeArray, other: TimeArray)
    requires layout(one) == layout(other),
    ensures one == other,
{
}

/// Positions that climb step by step are all different, so no erase gets two receipts from one publication.
proof fn a_publication_names_no_position_twice(positions: Seq<u64>, one: int, other: int)
    requires climbs(positions), 0 <= one < other < positions.len(),
    ensures positions[one] < positions[other],
    decreases other - one,
{
    assert(positions[other - 1] < positions[other]);
    if one < other - 1 {
        a_publication_names_no_position_twice(positions, one, other - 1);
    }
}

/// Without a remainder a zero bit adds none, so the table entry of the zero byte is zero.
proof fn zero_bits_leave_no_remainder()
    ensures divided(0) == 0,
{
    assert((0u32 & 1u32) == 0u32) by (bit_vector);
    assert((0u32 >> 1u32) == 0u32) by (bit_vector);
}

}
