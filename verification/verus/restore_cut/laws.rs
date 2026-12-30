//! What an admitted restore does to the batches of its line.

use crate::interval::{covers, UndoneSpan};
use crate::restore_cut::{Folded, RestoreCut};
use vstd::prelude::*;

verus! {

/// A synthetic birth has no commit to order.
/// A real marker must clear both the folded head and the last restore, even when their times differ.
fn admission_checks_both_clocks(restore: RestoreCut, head: Folded) {
    let admitted = restore.goes_back(head);
    assert(admitted <==> (
        restore.position < restore.at && head.position < restore.at && restore.cap.0 <= head.time.0
        && (restore.commit matches Some(commit) ==> (
            head.time.0 < commit.0 && (head.last_restore matches Some(last) ==> last.0 < commit.0)
        ))
    ));
}

/// A reader can encounter the restore at the cap, but skips only positions strictly inside the span.
fn an_admitted_cut_preserves_both_endpoints(restore: RestoreCut, head: Folded, position: u64) {
    if restore.goes_back(head) {
        let span = UndoneSpan { cap: restore.position, marker: restore.at };
        let valid = span.valid();
        let reached = span.reaches(position);
        let undone = span.contains(position);
        let next = span.advance(position);
        assert(valid);
        assert(reached <==> restore.position <= position);
        assert(undone <==> restore.position < position < restore.at);
        assert(next == if restore.position < position < restore.at { restore.at } else { position });
    }
}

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
