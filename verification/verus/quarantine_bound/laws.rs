// What a Clear may read of the log of a quarantined writer, and what that writer reports.
// The withdrawn writer reports the held seal only when the end that it acknowledged before withdrawing lies at or before the
// sent batch's predecessor end (`writer/src/pipeline/quarantine/bound.rs` `bounds`, called by `quarantine_writer`). The premise
// that every end the writer acknowledged is at most the end it held at withdrawal is `Final` in Lean
// (`RTDB.System.SuccessorCut`): the writer's acknowledged end only advances, and a withdrawn writer forms no publish `OwnedNow`
// token (`stages/publish_order.rs`).
// The cell reads the end of the log only once no writer appends to it (`cell/src/lifecycle/seats/quarantine_step.rs` `bound`).
use crate::quarantine_step::{Bound, bound};
use crate::writer_bound::bounds;
use vstd::prelude::*;

verus! {

/// `WriterBound`: a writer that reports its held seal acknowledged nothing past the sent batch's predecessor end.
pub fn a_reported_held_seal_reaches_every_acknowledged_end(acknowledged: Option<u64>, acked: u64, sent_previous_last: u64)
    requires match acknowledged { Some(end) => acked <= end, None => true },
{
    let reported = bounds(acknowledged, sent_previous_last);
    if reported {
        assert(acked <= sent_previous_last);
    }
}

/// A writer with no acknowledged end, or one past the sent batch's predecessor end, reports no held seal.
pub fn a_writer_past_the_sent_predecessor_reports_no_held_seal(acknowledged: Option<u64>, sent_previous_last: u64)
    requires match acknowledged { Some(end) => sent_previous_last < end, None => true },
{
    let reported = bounds(acknowledged, sent_previous_last);
    assert(!reported);
}

/// The order of another incident takes no log from its writer and reads none.
fn another_incident_touches_no_log(named: bool, marked: bool, parked: bool, open: bool) -> (out: Bound)
    requires !named || !marked,
    ensures out is Refused,
{
    bound(named, marked, parked, open)
}

/// A log that a writer may still append to is taken from it first, and is read once it is parked.
fn a_log_is_read_only_after_it_was_taken(open: bool) {
    let first = bound(true, true, false, true);
    assert(first is Take);
    let next = bound(true, true, true, open);
    assert(next is Read);
}

}
