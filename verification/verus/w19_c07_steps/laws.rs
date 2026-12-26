//! Composition laws for the decisions used by the six production callers.

use vstd::prelude::*;

verus! {



/// A clock that goes on leaves no due tried for a shorter time.
proof fn a_later_clock_waits_no_shorter(one: i64, other: i64, wait: i64)
    requires one <= other,
    ensures ranges_step::moved(one, wait) <= ranges_step::moved(other, wait),
{
}

/// A desk whose clock goes on and whose dues stand near looks for no wrong one.
proof fn a_steady_clock_looks_for_nothing(now: i64, read_at: i64)
    requires read_at <= now,
    ensures !ranges_step::looks(false, now, read_at),
{
}






}
