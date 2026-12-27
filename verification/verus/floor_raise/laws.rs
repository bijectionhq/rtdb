//! What a raise of the restorable floor leaves in place.

use crate::raise::*;
use vstd::prelude::*;

verus! {

/// A raise that goes on lifts the floor, over an image that reaches the floor's frame.
fn a_raise_keeps_what_a_recovery_reads(found: Found, target: u64, at: u64) -> (rises: bool)
    ensures
        rises == may_raise(found, target, at),
        rises ==> found.floor < target && !found.ended,
        rises ==> (found.image_through matches Some(through) ==> at <= through),
        rises ==> found.same_authority || found.directly_parked,
{
    matches!(judge(found, target, at), Raise::Open)
}

/// A retry across a writer change can open only over the original head's direct park.
/// The coverage check uses its physical position even when the version already diverged from that position.
fn retry_after_a_writer_change(
    checked: u64, writer: u64, was_hot: bool, image_through: Option<u64>, observed: u64, last_seal: u64,
    floor: u64, target: u64, at: u64,
) {
    let same = same_authority(Authority::Scoped { checked_epoch: checked, writer_epoch: writer });
    let parked = direct_park(was_hot, image_through, observed, last_seal);
    let found = Found { floor, ended: false, same_authority: same, directly_parked: parked, image_through };
    let verdict = judge(found, target, at);
    let satisfied = reached(floor, target);
    assert(verdict is Reached <==> satisfied);
    assert(checked != writer && verdict is Open ==> was_hot && observed + 1 == last_seal
        && (image_through matches Some(through) && at <= through));
}

/// A head that was sealed over once more is not the observed one, so its holds are read again.
fn a_second_seal_is_no_direct_park(observed: u64)
    requires
        observed < u64::MAX - 1,
{
    let twice = sealed_over(observed, observed + 2);
    assert(!twice);
}

/// An open head with the checked authority needs a write exactly when its readback falls short.
fn hot_and_general_agree(floor: u64, target: u64, at: u64) {
    let found = Found {
        floor, ended: false, same_authority: true, directly_parked: false, image_through: None,
    };
    let rises = a_raise_keeps_what_a_recovery_reads(found, target, at);
    let satisfied = reached(floor, target);
    assert(rises == !satisfied);
}

}
