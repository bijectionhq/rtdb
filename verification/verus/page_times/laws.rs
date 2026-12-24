//! A page that a read passes over holds nothing that the read looks for, however many leaves route to it.

use crate::page_times::{Held, PageTimes};
use crate::timestamp::Timestamp;
use vstd::prelude::*;

verus! {

/// PAGE-TIMES-1: the bounds of a page joined from its leaves in turn enclose every version of every leaf. So a read of
/// `[from, to)` that passes the page over misses no version that is valid there, and one that looks for the time `than` or a
/// later one misses none either. A read at `cut` misses none that the cut may admit: whatever it passed over begins later.
fn a_passed_page_holds_nothing_that_was_looked_for(leaves: &[PageTimes], from: i64, to: i64, than: Timestamp, cut: Timestamp) -> (out: (bool, bool, bool))
    requires leaves@.len() > 0, from < to,
    ensures
        !out.0 ==> forall|k: int, held: Held| 0 <= k < leaves@.len() && #[trigger] leaves@[k].encloses(held)
            ==> !held.meets(from, to),
        !out.1 ==> forall|k: int, held: Held| 0 <= k < leaves@.len() && #[trigger] leaves@[k].encloses(held)
            ==> held.system_from < than.0,
        !out.2 ==> forall|k: int, held: Held| 0 <= k < leaves@.len() && #[trigger] leaves@[k].encloses(held)
            ==> cut.0 < held.system_from,
{
    let mut page = leaves[0];
    let mut next = 1;
    while next < leaves.len()
        invariant
            1 <= next <= leaves@.len(),
            forall|k: int, held: Held| 0 <= k < next && #[trigger] leaves@[k].encloses(held) ==> page.encloses(held),
        decreases leaves@.len() - next,
    {
        let ghost before = page;
        page = page.joined(leaves[next]);
        assert forall|k: int, held: Held| 0 <= k < next + 1 && #[trigger] leaves@[k].encloses(held)
            implies page.encloses(held) by {
            if k < next { assert(before.encloses(held)); }
        }
        next += 1;
    }
    (page.may_meet(from, to), page.may_reach(than), page.may_show_at(cut))
}

}
