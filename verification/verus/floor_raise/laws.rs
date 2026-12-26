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

/// A trim can land at a stationary floor but never over another annex or a pending append.
fn trim_needs_its_idle_annex(
    floor: u64, target: u64, at: u64, reserved: Option<u64>, version: u64, prepared: u64, pending: bool,
) {
    let ready = trim_ready(version, prepared, pending);
    let edit = judge_hot(floor, target, reserved, at, Some(ready));
    assert(edit is Write <==> version == prepared && !pending
        && (target <= floor || (reserved matches Some(group) ==> at < group)));
    assert(edit matches HotEdit::Write { raises } ==> raises == (floor < target));
}

/// A prepared trim that removes the directory can stand alone or accompany a raise.
/// Only a raise moves the physical boundary.
fn removal_preserves_a_stationary_cut(
    floor: u64, old_at: Option<u64>, target: u64, at: u64, slots: Option<u64>, version: u64,
) {
    let ready = trim_ready(version, version, false);
    let edit = judge_hot(floor, target, None, at, Some(ready));
    match edit {
        HotEdit::Write { raises } => {
            let changed = hot_fields(raises, (floor, old_at), (target, at), slots, Some(None));
            assert(changed.2 is None);
            assert(changed.0 == if target <= floor { floor } else { target });
            assert(changed.1 == if target <= floor { old_at } else { Some(at) });
        }
        HotEdit::Nothing | HotEdit::Held | HotEdit::Moved => assert(false),
    }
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
