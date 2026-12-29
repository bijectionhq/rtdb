//! A read of a table's first rows finds them, however many pages it leaves out.

use crate::first_ids::{beyond, least_of, passed_ids_change_nothing, FirstIds};
use vstd::prelude::*;

verus! {

/// What a walk knows of a page before it reads it, and the ids of its rows.
pub struct Page {
    /// No row of the page is below it.
    pub first: u128,
    /// The one row that every version on the page is of, if that is known.
    pub only: Option<u128>,
    pub rows: Vec<u128>,
}

pub open spec fn tells_the_truth(page: Page) -> bool {
    forall|r: int| 0 <= r < page.rows@.len() ==> page.first <= #[trigger] page.rows@[r]
        && (page.only matches Some(only) ==> page.rows@[r] == only)
}

/// The rows of the pages in turn.
#[verifier::opaque]
pub open spec fn rows_of(pages: Seq<Page>) -> Seq<u128>
    decreases pages.len(),
{
    if pages.len() == 0 { Seq::empty() } else { rows_of(pages.drop_last()) + pages.last().rows@ }
}

/// FIRST-IDS-1. The walk reads its pages by their first id. It ends at the first page that begins above all it holds, and
/// passes over a page of one row that it holds. Its answer is that of a walk that reads every page.
fn the_first_rows_are_found_without_the_pages_left_out(wanted: usize, pages: &Vec<Page>) -> (out: Vec<u128>)
    requires
        forall|p: int| 0 <= p < pages@.len() ==> tells_the_truth(#[trigger] pages@[p]),
        forall|p: int, q: int| 0 <= p <= q < pages@.len() ==> (#[trigger] pages@[p]).first <= (#[trigger] pages@[q]).first,
    ensures least_of(out@, wanted as nat, rows_of(pages@)),
{
    let mut found = FirstIds::new(wanted);
    let mut next = 0;
    let mut ended = false;
    assert(pages@.take(0) =~= Seq::<Page>::empty());
    assert(rows_of(pages@.take(0)) == Seq::<u128>::empty()) by { reveal(rows_of); }
    while next < pages.len()
        invariant
            next <= pages@.len(), found.most() == wanted,
            forall|p: int| 0 <= p < pages@.len() ==> tells_the_truth(#[trigger] pages@[p]),
            forall|p: int, q: int| 0 <= p <= q < pages@.len() ==> (#[trigger] pages@[p]).first <= (#[trigger] pages@[q]).first,
            found.stands_for(rows_of(pages@.take(next as int))),
            ended ==> forall|p: int| next <= p < pages@.len()
                ==> beyond(found.ids(), found.most(), (#[trigger] pages@[p]).first),
        decreases pages@.len() - next,
    {
        let page = &pages[next];
        let ghost met = rows_of(pages@.take(next as int));
        proof {
            assert(pages@.take(next + 1).drop_last() =~= pages@.take(next as int));
            assert(pages@.take(next + 1).last() == pages@[next as int]);
            assert(rows_of(pages@.take(next + 1)) == met + page.rows@) by { reveal(rows_of); }
            assert(tells_the_truth(pages@[next as int]));
        }
        if !ended && found.passes(page.first) {
            ended = true;
            proof {
                assert forall|p: int| next <= p < pages@.len()
                    implies beyond(found.ids(), found.most(), (#[trigger] pages@[p]).first) by {
                    assert(pages@[next as int].first <= pages@[p].first);
                }
            }
        }
        let held = match page.only { Some(only) => found.holds(only), None => false };
        if ended || held {
            proof {
                assert forall|r: int| 0 <= r < page.rows@.len()
                    implies found.ids().contains(#[trigger] page.rows@[r]) || beyond(found.ids(), found.most(), page.rows@[r]) by {
                    assert(page.first <= page.rows@[r]);
                    if ended { assert(beyond(found.ids(), found.most(), pages@[next as int].first)); }
                }
                passed_ids_change_nothing(found.ids(), found.most(), met, page.rows@);
            }
        } else {
            let mut row = 0;
            assert(met + page.rows@.take(0) =~= met);
            while row < page.rows.len()
                invariant
                    row <= page.rows@.len(), found.most() == wanted,
                    found.stands_for(met + page.rows@.take(row as int)),
                decreases page.rows@.len() - row,
            {
                found.take(page.rows[row]);
                proof {
                    assert((met + page.rows@.take(row as int)).push(page.rows@[row as int]) =~= met + page.rows@.take(row + 1));
                }
                row += 1;
            }
            assert(page.rows@.take(row as int) =~= page.rows@);
        }
        next += 1;
    }
    assert(pages@.take(next as int) =~= pages@);
    found.into_ids()
}

}
