use crate::page_rows::{cancels, entries, rows, PageRows};
use vstd::prelude::*;

verus! {

// LAW SECTION-PAGE-ROWS-1. A front that stops holds exactly as many rows as its page asked for: it stops neither before the
// page is full nor one row after it.
pub(crate) fn a_front_stops_with_a_full_page(page: PageRows, kept: usize, Ghost(keys): Ghost<Seq<nat>>) -> (out: Option<PageRows>)
    requires page.left(keys), entries(keys) <= kept,
    ensures out is None ==> rows(keys.push((kept - entries(keys)) as nat)) == page.asks(),
{
    proof {
        reveal(rows);
        page.is_short(keys);
        assert(keys.push((kept - entries(keys)) as nat).drop_last() =~= keys);
    }
    page.leaves(kept)
}

#[verifier::opaque]
pub(crate) open spec fn signs(asserts: Seq<bool>) -> int
    decreases asserts.len(),
{
    if asserts.len() == 0 { 0 } else { signs(asserts.drop_last()) + if asserts.last() { 1int } else { -1 } }
}

// LAW SECTION-PAGE-ROWS-2. What the front keeps of a version counts as much as all that it met: a pair that it drops adds
// nothing.
pub(crate) fn a_front_counts_what_it_met(kept: &mut Vec<bool>, next: bool)
    ensures signs(final(kept)@) == signs(old(kept)@) + if next { 1int } else { -1 },
{
    proof { reveal(signs); }
    let ends = kept.len() > 0 && cancels(true, kept[kept.len() - 1], next);
    if ends {
        kept.pop();
    } else {
        kept.push(next);
        proof { assert(kept@.drop_last() =~= old(kept)@); }
    }
}

}
