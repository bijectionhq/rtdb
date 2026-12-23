//! What an admitted restore does to the batches of its line.

use crate::interval::{covers, UndoneSpan};
use crate::restore_cut::{Folded, RestoreCut};
use vstd::prelude::*;

verus! {

/// RESTORE-CUT-1: of the batches that the line holds, each a version and its commit time, an admitted restore undoes exactly
/// those above the batch it goes back to. Its record commits after all of them and is not undone.
fn a_restore_undoes_exactly_what_came_after_its_batch(
    restore: RestoreCut, head: Folded, Ghost(line): Ghost<Seq<(u64, i64)>>,
)
    requires forall|i: int| 0 <= i < line.len() ==> (#[trigger] line[i]).0 <= head.position && line[i].1 <= head.time.0,
{
    if restore.goes_back(head) {
        let span = UndoneSpan { cap: restore.position, marker: restore.at };
        assert(forall|i: int| 0 <= i < line.len() ==>
            (covers(span, (#[trigger] line[i]).0) <==> restore.position < line[i].0));
        assert(!covers(span, restore.at) && !covers(span, restore.position));
        assert(restore.commit is Some ==> forall|i: int| 0 <= i < line.len() ==>
            (#[trigger] line[i]).1 < restore.commit->Some_0.0);
    }
}

}
