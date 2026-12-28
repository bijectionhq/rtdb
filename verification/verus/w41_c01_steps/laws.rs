//! Composition laws for the decisions of admissions, wire refusals and cursor pins.

use crate::{backup_w41_step, submit_refusal_w41_step};
use vstd::prelude::*;

verus! {

/// Two refusals that are read alike named the same guard and the same floor.
proof fn a_retired_basis_is_read_as_it_was_told(one: (Option<u32>, Option<u64>), other: (Option<u32>, Option<u64>))
    requires
        submit_refusal_w41_step::retired(one.0, one.1) is Some,
        submit_refusal_w41_step::retired(one.0, one.1) == submit_refusal_w41_step::retired(other.0, other.1),
    ensures one == other,
{
}

/// The cursor before the first commit holds at least as much history as the cursor of any commit.
proof fn the_first_cursor_holds_the_most(time: Option<i64>)
    ensures backup_w41_step::standing_at(None) <= backup_w41_step::standing_at(time),
{
}

}
