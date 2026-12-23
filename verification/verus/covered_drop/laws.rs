//! What a pass of drops leaves, wherever it stops.

use crate::drop_step::*;
use vstd::prelude::*;

verus! {

/// `bases` are where the segments of the log begin, the oldest first and the active one last. A pass may stop after any
/// `stop` drops, for any reason. The log then begins with segment `kept`, right after the end of the last dropped segment.
/// Every record that the checkpoint does not cover or that the writer still needs is in the segments that stay, and the
/// active segment always stays.
fn a_pass_may_stop_after_any_drop(bases: &[u64], covered: u64, through: u64, stop: usize) -> (kept: usize)
    requires
        bases@.len() > 0,
        forall|i: int| 0 <= i < bases@.len() ==> #[trigger] bases@[i] > 0,
    ensures
        kept <= stop,
        kept < bases@.len(),
        kept > 0 ==> may_go(last_before(bases@[kept as int]), covered, through),
        forall|needed: u64| kept > 0 && !#[trigger] may_go(needed, covered, through) ==> bases@[kept as int] <= needed,
{
    let mut kept: usize = 0;
    while kept < stop && kept < bases.len() - 1
        invariant
            bases@.len() > 0,
            forall|i: int| 0 <= i < bases@.len() ==> #[trigger] bases@[i] > 0,
            kept <= stop,
            kept < bases@.len(),
            kept > 0 ==> may_go(last_before(bases@[kept as int]), covered, through),
        decreases bases@.len() - kept,
    {
        if droppable(bases[kept + 1], covered, through).is_none() {
            break;
        }
        kept += 1;
    }
    kept
}

/// A segment stays while it holds one record that is still needed.
fn a_needed_record_keeps_its_segment(next_base: u64, covered: u64, through: u64, needed: u64)
    requires
        needed < next_base,
        needed > covered || needed > through,
{
    let end = droppable(next_base, covered, through);
    assert(end is None);
}

}
