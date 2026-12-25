//! When a lease ends that was joined from two.

use super::join::*;
use vstd::prelude::*;

verus! {

/// LEASE-JOIN-1: once one of the two leases has ended, the one that stays alone has ended too, whatever the host slept since.
fn no_request_starts_under_a_lease_that_ended(held: &Ends, other: &Ends, Ghost(ticks): Ghost<nat>, Ghost(counted): Ghost<Option<nat>>)
    requires
        held.left(ticks, counted) == 0 || other.left(ticks, counted) == 0,
{
    let joined = join(held, other);
    proof {
        if joined is Keep {
            assert(held.left(ticks, counted) <= other.left(ticks, counted));
        }
        if joined is Take {
            assert(other.left(ticks, counted) <= held.left(ticks, counted));
        }
    }
    assert(joined is Keep ==> held.left(ticks, counted) == 0);
    assert(joined is Take ==> other.left(ticks, counted) == 0);
}

/// LEASE-JOIN-2: what is left now does not say which lease ends first. This one has less left and still outlasts the other
/// when the host sleeps, so `join` keeps both.
proof fn less_time_left_is_not_an_earlier_end(first: Ends, second: Ends)
    requires
        first == (Ends { ticks: 10, counted: Some(30) }),
        second == (Ends { ticks: 20, counted: Some(25) }),
    ensures
        first.left(0, Some(0)) < second.left(0, Some(0)),
        first.left(0, Some(25)) > second.left(0, Some(25)),
{
}

}
