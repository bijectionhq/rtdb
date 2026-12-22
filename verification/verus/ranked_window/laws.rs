//! A maintained ranked window over a run of changes. `MaintainedTopK` retracts the old rank of each changed key, then
//! offers the new ones.

use crate::production::{answers, before, certified, compares, counted, holds, place, placed, Offer, Place, Window};
use vstd::prelude::*;

verus! {

/// RANKED-WINDOW-1: a rank that leaves the source leaves the window too, whether or not the window kept it.
pub proof fn a_retraction_keeps_the_window(window: Window, source: Set<int>, old: int, count: int)
    requires holds(window, source),
    ensures
        holds(Window { kept: window.kept.remove(old), count, cut: window.cut }, source.remove(old)),
        !window.kept.contains(old) ==> holds(window, source.remove(old)),
{
    let next = Window { kept: window.kept.remove(old), count, cut: window.cut };
    assert forall|rank: int| #[trigger] next.kept.contains(rank)
        <==> source.remove(old).contains(rank) && before(next.cut, rank) by {
        assert(window.kept.contains(rank) <==> source.contains(rank) && before(window.cut, rank));
    }
}

/// RANKED-WINDOW-2: an offered entry keeps the window, and a window that is then certified answers as its source does.
pub fn an_offer_then_an_answer(offer: Ghost<Offer>, below: bool, full: bool, before_last: bool, complete: bool, kept: usize, limit: usize)
    -> (out: (Place, bool))
    requires
        compares(offer@, below, full, before_last),
    ensures
        holds(placed(offer@, out.0), offer@.source.insert(offer@.new)),
        out.1 && complete == (placed(offer@, out.0).cut is None) && kept == placed(offer@, out.0).count
            ==> answers(placed(offer@, out.0), offer@.source.insert(offer@.new), limit as int),
{
    let at = place(below, full, before_last);
    let ready = certified(complete, kept, limit);
    proof {
        let next = placed(offer@, at);
        let source = offer@.source.insert(offer@.new);
        if ready && complete == (next.cut is None) && kept == next.count { assert(counted(next, source, complete, kept)); }
    }
    (at, ready)
}

}
