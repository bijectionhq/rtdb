// What a burst may send, and what it may send again after a failure.
use crate::burst_stage::BurstStage;
use crate::burst_step::{Ended, SendGate, every_absent, none_held, write_state};
use vstd::prelude::*;

verus! {

/// A group that is sent again is one of a row of groups that no member holds, so no write is applied twice by it.
proof fn a_row_that_goes_again_is_held_nowhere(ends: Seq<Ended>)
    requires every_absent(ends),
    ensures none_held(ends),
{
    assert forall|i: int| 0 <= i < ends.len() implies !((#[trigger] ends[i]) is MayHold) by {
        assert(ends[i] is Absent);
    }
}

/// A write is told that nothing of it was written only if no member of the log holds its group.
fn a_group_told_as_unwritten_is_held_nowhere(end: Ended) {
    let effect = write_state(end).effect();
    assert(effect is NotApplied <==> none_held(seq![end])) by { assert(seq![end][0] == end); }
}

/// A burst with nothing in flight can send, unless it prepares a group or has stopped. So it never waits for a landing that
/// cannot come.
proof fn a_burst_with_nothing_in_flight_can_go_on<A, P, W, E>(stage: BurstStage<A, P, W, E>, unclaimed: usize, depth: usize)
    requires stage.fits(0, unclaimed),
    ensures stage.sends(0, depth, false) || stage is Preparing || stage is Stopped,
{
}

/// A landing leaves a stage that fits what is still in flight.
fn a_landing_keeps_the_stage_right<A, P, W, E>(stage: &mut BurstStage<A, P, W, E>, remaining: usize, unclaimed: usize)
    requires !(*old(stage) is Idle),
    ensures final(stage).fits(remaining, unclaimed),
{
    stage.on_landing(remaining);
}

/// One group that may be held keeps the whole row from going again.
proof fn one_group_that_may_be_held_ends_the_burst(ends: Seq<Ended>, at: int)
    requires 0 <= at < ends.len(), ends[at] is MayHold,
    ensures !every_absent(ends),
{
    assert(!(ends[at] is Absent));
}

}
