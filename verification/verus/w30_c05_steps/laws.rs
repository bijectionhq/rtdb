//! Composition laws for the decisions of the family directory.

use crate::family_w30_step;
use vstd::prelude::*;

verus! {

/// A directory hides a member exactly while the attach of its fork is open.
proof fn a_member_is_hidden_only_until_its_attach(attachment: Option<bool>)
    ensures family_w30_step::standing_of(attachment) is Reserved <==> attachment == Some(false),
{
}

/// The position of a cut settles whether it has a time, so two whole cuts at one position agree on it.
proof fn a_position_settles_whether_its_cut_is_timed(position: u64, one: bool, other: bool)
    requires
        family_w30_step::whole(position, one),
        family_w30_step::whole(position, other),
    ensures one == other,
{
}

/// A preparation can begin in exactly the milliseconds of which a stamp can state some microsecond.
proof fn a_stampable_start_holds_a_microsecond(millis: int)
    ensures
        family_w30_step::stampable(millis) <==>
            (i64::MIN <= millis * 1_000 + 999 && millis * 1_000 <= i64::MAX),
{
}

/// A parent that bore a retired birth is an ancestor that the directory can account for, after it retired as well.
proof fn a_parent_that_bore_is_a_known_ancestor(own: bool, same_root: bool, reserved: bool, closed: bool, live: bool)
    requires family_w30_step::bears(own, same_root, reserved, closed),
    ensures family_w30_step::known(live, same_root, closed),
{
}

}
