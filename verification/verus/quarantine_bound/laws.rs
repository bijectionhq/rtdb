// Quarantine recovery bound (RTDB `System.SuccessorCut`, Logkeeper `SuccessorCut.RtdbContract.heldBound`).
// The withdrawn writer reports the keeper's held seal only when the end it acknowledged before withdrawing lies at or
// before the sent batch's predecessor end (`writer/src/pipeline/quarantine/bound.rs` `bounds`, called by
// `quarantine_writer`), and the cell admits the held seal only when it reaches that predecessor end
// (`cell/src/lifecycle/quarantine_bound.rs` `reaches_acknowledged`, called by `Seats::quarantined`). The premise that
// every end the writer acknowledged is at most the end it held at withdrawal is `Final` in Lean: the writer's
// acknowledged end only advances, and a withdrawn writer forms no publish `OwnedNow` token (`stages/publish_order.rs`).
use crate::cell_bound::reaches_acknowledged;
use crate::dispute::{Batch, Dispute, HistoryEnd, excludes, own_spec, same_spec};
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

/// The history that left the segment at `left`, as the chain digest at each of its positions, holds `batch`.
pub open spec fn holds(chain_at: spec_fn(u64) -> Seq<u8>, left: HistoryEnd, batch: Batch) -> bool {
    batch.end.last <= left.last && chain_at(batch.end.last) == batch.end.chain@
}

/// A head left unmarked holds no batch of the disputed held history. `claim` is the keeper's equivocation answer: the
/// history the reporting writer produced, through its sent batch, does not hold the other one.
pub fn an_excluded_history_does_not_hold_the_disputed_batch(
    left: HistoryEnd, dispute: Dispute, held: Batch, Ghost(chain_at): Ghost<spec_fn(u64) -> Seq<u8>>,
)
    requires
        dispute.held == Some(held),
        held.previous.last < held.end.last,
        chain_at(left.last) == left.chain@,
        own_spec(left, dispute) ==> !holds(chain_at, left, held),
{
    let excluded = excludes(&left, &dispute);
    if excluded {
        assert(!holds(chain_at, left, held));
    }
}

/// A history that ends exactly at the held batch is never left unmarked, so a head that continues it is quarantined.
pub fn a_history_at_the_held_batch_is_marked(dispute: Dispute, held: Batch)
    requires dispute.held == Some(held),
{
    let excluded = excludes(&held.end, &dispute);
    assert(same_spec(held.end, held.end));
    assert(!excluded);
}

}
