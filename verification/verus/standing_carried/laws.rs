// What a chain of steps keeps.

use vstd::prelude::*;

use crate::carried_step::*;
use crate::lawful_step::*;

verus! {

/// STANDING-CARRIED-1: while a database stays suspended, no act forgets that somebody goes on from the suspension.
fn who_relies_is_kept(before: Stand, act: Act, after: Stand, both: Carried)
    requires before.place is Suspended, after.place is Suspended, both.relied_before, !(act is End),
{
    if may_follow(before, act, after) && carries(Place::Suspended, act, Place::Suspended, both) {
        assert(both.relied_after && both.same_order && both.same_fence);
    }
}

/// STANDING-CARRIED-2: a Resume that is selected and withdrawn gives back the same fence, whoever withdraws it.
fn a_withdrawn_resume_gives_the_fence_back(selected: Carried, withdrawn: Carried) {
    if carries(Place::Suspended, Act::BeginResume, Place::Resuming, selected)
        && carries(Place::Resuming, Act::WithdrawResume, Place::Suspended, withdrawn)
    {
        assert(selected.same_fence && withdrawn.same_fence);
        assert(withdrawn.rebuild ==> withdrawn.relied_after);
    }
}

/// STANDING-CARRIED-3: no act but its clearance and the end of the database changes what a quarantine rests on.
fn evidence_is_kept(from: Place, act: Act, to: Place, both: Carried)
    requires !(act is ClearQuarantine), !(act is End), !both.same_evidence,
{
    let written = carries(from, act, to, both);
    assert(!written);
}

}
