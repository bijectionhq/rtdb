//! Composition laws for the decisions that the production callers use.

use crate::lawful_step::Act;
use crate::{matching_step, next_step};
use vstd::prelude::*;

verus! {

/// Each member has a place among those that are left at the start, and it is a place of the list.
proof fn every_member_has_a_place(many: int, member: int)
    requires 0 <= member < many,
    ensures
        0 <= matching_step::place_at(many, member) < many,
        matching_step::place_at(many, matching_step::place_at(many, member)) == member,
{
}

/// No two entries of the list name one place, so no member is taken twice.
proof fn no_place_stands_twice(many: int, one: int, other: int)
    requires matching_step::place_at(many, one) == matching_step::place_at(many, other),
    ensures one == other,
{
}

/// A selected Resume lets no act through that ends the database, lifts the suspension another way or refuses its move.
proof fn a_selected_resume_is_not_passed_over(act: Act)
    requires next_step::passes(act),
    ensures !(act is End), !(act is Restore), !(act is BeginResume), !(act is RetireMove), !(act is TakeBack), !(act is ClearQuarantine),
{
}

/// What was verified once stays verified.
proof fn a_verified_bound_never_goes_back(held: u64, through: u64)
    ensures next_step::verified(Some(held), through) >= held, next_step::verified(Some(held), through) >= through,
{
}

/// Two answers about a quarantined log may come in either order.
proof fn verified_bounds_ignore_their_order(held: Option<u64>, one: u64, other: u64)
    ensures
        next_step::verified(Some(next_step::verified(held, one)), other)
            == next_step::verified(Some(next_step::verified(held, other)), one),
{
}

}
