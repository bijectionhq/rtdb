// What a Suspend makes of a pending Resume, and a late copy of that Resume.
use crate::pending_resume::{Withdrawal, withdrawal};
use vstd::prelude::*;

verus! {

/// **A Resume that a Suspend withdrew lifts nothing when it comes again.** A Resume lifts only the suspension whose epoch and
/// key it names, and the one that the Suspend leaves has another name. A copy of the Suspend before the Resume leaves the
/// Resume alone, so nobody is told by it that the database stays suspended.
fn a_withdrawn_resume_does_not_name_the_later_suspension(
    held_epoch: u64, held_key: u64, epoch: u64, key: u64, same_party: bool, head_epoch: u64,
)
    requires held_epoch <= head_epoch,
{
    let same_key = key == held_key;
    let repeats = same_party && same_key && epoch == held_epoch;
    let left_by = withdrawal(repeats, false, same_key, epoch, held_epoch, head_epoch);
    assert(!(left_by is GivenBack));
    assert(left_by is TakenOver ==> !(epoch == held_epoch && key == held_key));
    assert(epoch == held_epoch && key != held_key ==> left_by is TakenOver);
}

}
