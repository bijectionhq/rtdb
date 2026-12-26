//! Composition laws for the decisions used by the six production callers.

use vstd::prelude::*;

verus! {



/// The sealed position of the same cut settles every query that goes on.
proof fn a_position_of_the_same_cut_seals(goes_on: bool)
    ensures !encode_step::unsealed(goes_on, true, true), !encode_step::unsealed(false, false, false),
{
}






/// A time has one number of whole minutes, and a longer time never has fewer.
proof fn minutes_follow_the_time(millis: int, longer: int, one: int, other: int)
    requires millis <= longer, firing_step::minutes_in(millis, one), firing_step::minutes_in(longer, other),
    ensures one <= other, millis == longer ==> one == other,
{
}

}
