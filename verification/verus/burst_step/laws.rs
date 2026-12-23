// What a burst may send, and what it may send again after a failure.
use crate::burst_step::{Ended, SendGate, every_absent, none_held};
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

/// If no group of a row is told as unknown, no member holds any of them.
proof fn a_row_told_as_unwritten_is_held_nowhere(ends: Seq<Ended>, told: Seq<bool>)
    requires
        told.len() == ends.len(),
        forall|i: int| 0 <= i < ends.len() ==> (#[trigger] told[i]) == (ends[i] is MayHold),
        forall|i: int| 0 <= i < told.len() ==> !(#[trigger] told[i]),
    ensures none_held(ends),
{
    assert forall|i: int| 0 <= i < ends.len() implies !((#[trigger] ends[i]) is MayHold) by {
        assert(!told[i]);
    }
}

/// One group that may be held keeps the whole row from going again.
proof fn one_group_that_may_be_held_ends_the_burst(ends: Seq<Ended>, at: int)
    requires 0 <= at < ends.len(), ends[at] is MayHold,
    ensures !every_absent(ends),
{
    assert(!(ends[at] is Absent));
}

}
