use crate::interval::{clear, covers, UndoneSpan};
use crate::undone::{reached, reaching, UndoneVersions};
use vstd::prelude::*;

verus! {

/// Spans entered in any order answer as the history does: a version is undone where it is not `clear`.
pub fn every_span_counts(history: &[UndoneSpan], version: u64) -> (out: bool)
    ensures out == !clear(history@, version, 0),
{
    let mut undone = UndoneVersions::default();
    let mut at = 0;
    while at < history.len()
        invariant
            at <= history.len(),
            undone.wf(),
            reached(undone.view(), version, version) == exists|i: int| 0 <= i < at && covers(#[trigger] history@[i], version),
        decreases history.len() - at,
    {
        let ghost prior = reached(undone.view(), version, version);
        undone.enter(history[at]);
        proof {
            assert(reaching(history@[at as int], version, version) == covers(history@[at as int], version));
            if prior {
                let i = choose|i: int| 0 <= i < at && covers(#[trigger] history@[i], version);
                assert(0 <= i < at + 1 && covers(history@[i], version));
            }
        }
        at += 1;
    }
    undone.undid(version)
}

}
