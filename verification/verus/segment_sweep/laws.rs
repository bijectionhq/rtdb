//! What a finished pass over a writer's older segments says.

use crate::{contract::Law, drop_scope::{drop_end, needed_by_no_one}, segment_sweep::*};
use vstd::prelude::*;

verus! {

/// A pass that calls itself whole left no segment behind that the journal showed, still owed and nobody needs.
proof fn a_whole_pass_leaves_nothing_owed<E>(limit: u64)
    requires <SegmentSweep as Law<Ask, Told<E>, Result<Pass, Refusal<E>>>>::meets(limit, Ok(Pass::Over { whole: true })),
    ensures exists|rows: Seq<Row>| #[trigger] listed(rows)
        && forall|i: int| 0 <= i < rows.len() && owes(#[trigger] rows[i], limit) ==> gone(rows[i].span.segment),
{
    let rows = choose|rows: Seq<Row>| #[trigger] listed(rows) && went(rows, rows.len() as int, limit);
    assert forall|i: int| 0 <= i < rows.len() && owes(#[trigger] rows[i], limit) implies gone(rows[i].span.segment) by {
        assert(went(rows, rows.len() as int, limit));
    }
}

/// Every drop that a pass sends takes only records that the published root holds and a suspension has read.
fn a_pass_sends_no_drop_of_a_needed_record(covered: u64, read: u64, sent: Ghost<SegmentSweep>, span: Ghost<Span>)
{
    let limit = drop_end(covered, read);
    proof {
        if sent@.asks(Ask::Send(span@)) && sent@.drops_through() == limit {
            an_older_segment_goes_first(sent@, span@);
            assert(needed_by_no_one(span@.end, covered, read));
        }
    }
    assert(sent@.asks(Ask::Send(span@)) && sent@.drops_through() == limit ==> needed_by_no_one(span@.end, covered, read));
}

/// Without a root that the register calls published, and without the seal of a park that it selects, nothing goes.
fn an_unregistered_root_lets_nothing_go(sealed: Option<bool>)
{
    let unpublished = rests_on(Some(false), sealed);
    assert(unpublished is Nothing);
    let unsealed = rests_on(None, Some(false));
    assert(unsealed is Nothing);
}

}
