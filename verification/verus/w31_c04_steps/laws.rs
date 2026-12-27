//! Composition laws for archives, reaction edits and decision waves.

use crate::{archive_step, decision_w31_step, decisions_w31_step};
use vstd::prelude::*;

verus! {

/// Two commits that both follow a point have one place, so a chain does not fork there.
proof fn two_successors_share_a_place(next: u64, one: u64, other: u64, prior: u64, early: u64, late: u64)
    requires archive_step::follows(next, one, prior, early), archive_step::follows(next, other, prior, late),
    ensures one == other,
{
}

/// The times of a chain of commits never go back, however many follow.
proof fn times_never_go_back(first: u64, second: u64, start: u64, middle: u64, end: u64)
    requires archive_step::follows(first, first, start, middle), archive_step::follows(second, second, middle, end),
    ensures start <= end,
{
}

/// Each body with a prefix leaves less room than there was, so a segment comes to an end.
proof fn each_body_takes_room(room: int, body: int, prefix: int)
    requires 0 <= body, 0 < prefix,
    ensures archive_step::left_after(room, body, prefix) < room,
{
}

/// Two bodies take the same room in either order.
proof fn bodies_take_room_in_either_order(room: int, one: int, other: int, prefix: int)
    ensures
        archive_step::left_after(archive_step::left_after(room, one, prefix), other, prefix)
            == archive_step::left_after(archive_step::left_after(room, other, prefix), one, prefix),
{
}

/// A lane is asked only of an enrollment that has lanes to edit.
proof fn a_lane_that_is_asked_for_can_be_edited(whole: bool, keyed: bool)
    requires decision_w31_step::asks_lane(whole, keyed),
    ensures decision_w31_step::inside(keyed, None), decision_w31_step::inside(keyed, Some(true)),
{
}

/// Once a table has a range, no later interest takes it away, and the order of two interests does not matter.
proof fn a_range_stays(before: bool, one: bool, other: bool)
    ensures
        before ==> decision_w31_step::ranged_after(decision_w31_step::ranged_after(before, one), other),
        decision_w31_step::ranged_after(decision_w31_step::ranged_after(before, one), other)
            == decision_w31_step::ranged_after(decision_w31_step::ranged_after(before, other), one),
{
}

/// A member with a witness of its own goes into no wave, whatever else holds of it.
proof fn a_stamped_member_stays_out(same: bool, prepared: bool)
    ensures !decisions_w31_step::joins(same, true, prepared),
{
}

}
