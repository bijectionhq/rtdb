// The later seals that a frame carries to show its commit (`rtdb_writer` `commit_shown`).
use crate::link_step::{Link, Shown, shown_by};
use vstd::prelude::*;

verus! {

/// Every link of an answer follows the one before it, and only the last one reaches the position.
pub(crate) fn an_answer_is_an_unbroken_run(links: &[Link], at: u64) {
    if let Shown::By(count) = shown_by(links, at) {
        assert(forall|i: int| 0 <= i < count ==> (#[trigger] links@[i]).follows);
        assert(forall|i: int| 0 <= i < count ==> ((#[trigger] links@[i]).commit >= at <==> i == count - 1));
    }
}

/// A break behind the link that reaches the position takes nothing away.
pub(crate) fn a_later_break_is_not_read(links: &[Link], at: u64)
    requires links@.len() > 0, links@[0].follows, links@[0].commit >= at,
{
    let shown = shown_by(links, at);
    assert(links@[0].commit >= at);
    assert(shown matches Shown::By(count) && count == 1);
}

}
