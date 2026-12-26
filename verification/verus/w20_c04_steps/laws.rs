//! Composition laws for the decisions used by the five production callers.

use vstd::prelude::*;

verus! {









/// Joined deadlines leave what the shorter of the two leaves, at every reading of their clock.
proof fn a_joined_deadline_leaves_the_shorter_time(one: i64, other: i64, now: i64)
    ensures
        lease_step::left(lease_step::sooner(one, other), now) <= lease_step::left(one, now),
        lease_step::left(lease_step::sooner(one, other), now) <= lease_step::left(other, now),
{
}

/// A clock that goes on never gives a lease time back.
proof fn a_later_clock_leaves_no_more(deadline: i64, now: i64, later: i64)
    requires now <= later,
    ensures lease_step::left(deadline, later) <= lease_step::left(deadline, now),
{
}

/// A longer window never ends before a shorter one that opens with it.
proof fn a_longer_window_ends_no_earlier(from: u128, short: u128, long: u128)
    requires short <= long,
    ensures lease_step::end(from, short) <= lease_step::end(from, long),
{
}



/// The key of a member starts with the prefix of its reaction, so a scan of the prefix finds it.
proof fn a_member_key_keeps_every_prefix(space: Seq<u8>, reaction: Seq<u8>, member: Seq<u8>)
    requires member_step::starts_with(reaction, space), member_step::starts_with(member, reaction),
    ensures member_step::starts_with(member, space),
{
    assert forall|j: int| 0 <= j < space.len() implies #[trigger] member[j] == space[j] by {
        assert(member[j] == reaction[j]);
        assert(reaction[j] == space[j]);
    }
}

/// An enrollment by keys has lanes, so no consume without a lane takes a place of it.
proof fn a_keyed_enrollment_takes_no_bare_consume(admitted: Option<bool>)
    ensures !member_step::member(true, admitted),
{
}

}
