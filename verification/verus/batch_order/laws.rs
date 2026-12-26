// Which write of a batch reports an instant (RTDB `Read.BatchOrder`).
use crate::batch_order::{Span, covers, superseded};
use vstd::prelude::*;

verus! {

/// Refusing an image can neither expose its content nor suppress the close.
fn a_withheld_image_still_clears_the_mirror(previous: u64, current: bool) {
    let plan = crate::batch_order::close_plan(Some(previous), current, false);
    assert(plan is Clear);
}

/// A clear without a previous row occurs only for a removal.
fn an_absent_predecessor_cannot_be_disclosed(current: bool, requested: bool) {
    let plan = crate::batch_order::close_plan(None::<u64>, current, requested);
    assert(!(plan is CheckExpiry));
    assert(plan is Clear <==> !current);
}

/// A write another write of the batch covers later leaves the instant to it.
fn a_covered_write_does_not_report(later: &[Span], i: usize, at: i64)
    requires i < later@.len(), covers(later@[i as int].from, later@[i as int].to, at),
{
    let answer = superseded(later, at);
    assert(answer);
}

/// A write no later one covers reports the instant.
fn the_last_covering_write_reports(later: &[Span], at: i64)
    requires forall|k: int| 0 <= k < later@.len() ==> !covers((#[trigger] later@[k]).from, later@[k].to, at),
{
    let answer = superseded(later, at);
    assert(!answer);
}

}
