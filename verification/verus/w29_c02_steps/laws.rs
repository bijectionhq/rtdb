//! Feed route probes, times of day in lists and PostgreSQL output cells.

use crate::feed_coverage_step::slot;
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

}
