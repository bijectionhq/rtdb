// The stated end of a member.
use crate::member_end_step::{HeldMember, ending};
use vstd::prelude::*;

verus! {

/// MEMBER-END-1: a member whose lease runs, or another instance of the node, is not ended.
fn a_running_member_is_never_ended(member: HeldMember, now_millis: i64)
    requires member.expires_at_millis > now_millis || !member.named_instance,
{
    let out = ending(Some(member), now_millis);
    assert(!(out is Write));
}

/// MEMBER-END-2: a second statement about the same instance writes nothing, at any time.
fn the_first_statement_stays(expires_at_millis: i64, now_millis: i64) {
    let out = ending(Some(HeldMember { named_instance: true, ended: true, expires_at_millis }), now_millis);
    assert(out is Keep);
}

}
