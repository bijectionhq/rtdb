//! Page release requires both an exact read permit and a live observation.
use crate::authorization_w46_step::{bound, fresh};
use crate::birth_w46_step::separate_histories;
use vstd::prelude::*;

verus! {

proof fn release_at_a_later_sample_covers_an_earlier_one(
    read: bool, same_token: bool, before_root_deadline: bool, earlier: i64, wall: i64, expiry: i64,
)
    requires
        bound(read, same_token) && fresh(before_root_deadline, wall, expiry),
        earlier <= wall,
    ensures
        read && same_token,
        fresh(before_root_deadline, earlier, expiry),
        !bound(read, false),
{
}

proof fn the_permit_cannot_extend_either_deadline(
    read: bool, same_token: bool, before_root_deadline: bool, wall: i64, expiry: i64, later: i64,
)
    requires
        bound(read, same_token),
        !before_root_deadline || wall >= expiry,
        later >= wall,
    ensures !(bound(read, same_token) && fresh(before_root_deadline, later, expiry)),
{
}

proof fn a_fork_cannot_reuse_its_parent(parent: u128, child: u128)
    ensures
        !separate_histories(parent, parent),
        separate_histories(parent, child) <==> separate_histories(child, parent),
{
}

}
