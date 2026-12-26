//! What a raise of the restorable floor leaves in place.

use crate::raise::*;
use vstd::prelude::*;

verus! {

/// A raise that goes on lifts the floor, over an image that reaches the floor's frame, with every reserved group above it.
fn a_raise_keeps_what_a_recovery_reads(found: Found, target: u64, at: u64, reserved: Option<u64>) -> (rises: bool)
    ensures
        rises == (may_raise(found, target, at) && !(reserved is Some && reserved->Some_0 <= at)),
        rises ==> found.floor < target && !found.ended,
        rises ==> (found.image_through matches Some(through) ==> at <= through),
        rises ==> (reserved matches Some(group) ==> at < group),
        rises ==> found.same_authority || found.directly_parked,
{
    matches!(judge(found, target, at), Raise::Open) && !held_by(reserved, at)
}

/// A head that was sealed over once more is not the observed one, so its holds are read again.
fn a_second_seal_is_no_direct_park(observed: u64)
    requires
        observed < u64::MAX - 1,
{
    let twice = sealed_over(observed, observed + 2);
    assert(!twice);
}

/// Without a trim, a serving writer and the general raise path agree on both
/// success and refusal, including a group reserved exactly at the floor.
fn hot_and_general_agree(floor: u64, target: u64, at: u64, reserved: Option<u64>) {
    let found = Found {
        floor, ended: false, same_authority: true, directly_parked: false, image_through: None,
    };
    let rises = a_raise_keeps_what_a_recovery_reads(found, target, at, reserved);
    let edit = judge_hot(floor, target, reserved, at, None);
    assert((edit is Write) == rises);
    assert((edit is Nothing) == (target <= floor));
    assert((edit is Held) == (floor < target && !rises));
}

}
