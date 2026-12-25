//! What a pass of drops leaves, wherever it stops.

use crate::drop_step::*;
use vstd::prelude::*;

verus! {

/// `nexts` are where the segments after each segment of the tail begin, the oldest first and the active one last. A pass may stop
/// after any `stop` confirmed drops, for any reason. The log then begins right after the end of the last dropped segment. Every
/// record that the checkpoint does not cover or that the writer still needs is at or past that place.
fn a_pass_may_stop_after_any_drop(nexts: Vec<u64>, covered: u64, through: u64, stop: usize) -> (out: DropPass)
    ensures
        out.gone <= stop, out.gone <= nexts@.len(),
        forall|needed: u64, at: int| !#[trigger] may_go(needed, covered, through) && 0 <= at < out.gone ==> #[trigger] nexts@[at] <= needed,
{
    let mut pass = DropPass::begin(nexts, covered, through);
    let mut confirmed: usize = 0;
    while confirmed < stop
        invariant
            pass.sound(), pass.nexts == nexts, pass.covered == covered, pass.through == through,
            confirmed <= stop, pass.gone <= confirmed,
        decreases stop - confirmed,
    {
        if pass.asks().is_none() { break; }
        pass.went();
        confirmed += 1;
    }
    proof {
        assert forall|needed: u64, at: int| !#[trigger] may_go(needed, covered, through) && 0 <= at < pass.gone
            implies #[trigger] nexts@[at] <= needed by {
            assert(may_go(last_before(pass.nexts@[at]), covered, through));
        }
    }
    pass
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
