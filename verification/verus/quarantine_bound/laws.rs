// Quarantine recovery bound (RTDB `System.SuccessorCut`, Logkeeper `SuccessorCut.RtdbContract.heldBound`).
// The withdrawn writer reports the keeper's held seal only when the end it acknowledged before withdrawing lies at or
// before the sent batch's predecessor end (`writer/src/pipeline/quarantine/bound.rs` `bounds`, called by
// `quarantine_writer`), and the cell admits the held seal only when it reaches that predecessor end
// (`cell/src/lifecycle/quarantine_bound.rs` `reaches_acknowledged`, called by `Seats::quarantined`). The premise that
// every end the writer acknowledged is at most the end it held at withdrawal is `Final` in Lean: the writer's
// acknowledged end only advances, and a withdrawn writer forms no publish `Owned` token (`stages/publish_order.rs`).
use crate::cell_bound::reaches_acknowledged;
use crate::writer_bound::bounds;
use vstd::prelude::*;

verus! {

/// `WriterBound`: a writer that reports its held seal acknowledged nothing past the sent batch's predecessor end, and
/// `heldBound`: a held seal the cell admits ends at or after every end that writer acknowledged.
pub fn a_reported_held_seal_reaches_every_acknowledged_end(
    acknowledged: Option<u64>, acked: u64, sent_previous_last: u64, held_last: u64,
)
    requires match acknowledged { Some(end) => acked <= end, None => true },
{
    let reported = bounds(acknowledged, sent_previous_last);
    if reported {
        assert(acked <= sent_previous_last);
        let admitted = reaches_acknowledged(held_last, sent_previous_last);
        if admitted {
            assert(acked <= held_last);
        }
    }
}

/// A writer with no acknowledged end, or one past the sent batch's predecessor end, reports no held seal.
pub fn a_writer_past_the_sent_predecessor_reports_no_held_seal(acknowledged: Option<u64>, sent_previous_last: u64)
    requires match acknowledged { Some(end) => sent_previous_last < end, None => true },
{
    let reported = bounds(acknowledged, sent_previous_last);
    assert(!reported);
}

/// The cell refuses a held seal ending before the sent batch's predecessor end.
pub fn a_held_seal_before_the_sent_predecessor_is_refused(held_last: u64, sent_previous_last: u64)
    requires held_last < sent_previous_last,
{
    let admitted = reaches_acknowledged(held_last, sent_previous_last);
    assert(!admitted);
}

}
