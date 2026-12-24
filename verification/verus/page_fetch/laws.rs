//! A read takes its pages in one order and loses none of them between sending and reading.

use crate::id::Iid;
use crate::iid_block::selected;
use crate::page_fetch::{any_takes, Arrival, SentPages};
use crate::page_ids;
use vstd::prelude::*;

verus! {

/// PAGE-FETCH-1. The oldest page on the way lands, and the walk has passed it or reads it now. Each page that is left is
/// still on the way or names nothing new.
proof fn a_page_that_lands_leaves_the_rest_covered(sent: SentPages, unread: int, flight: Seq<int>, named: spec_fn(int) -> bool)
    requires sent.covers(unread, flight, named), flight.len() > 0, flight[0] <= unread,
    ensures sent.covers(if flight[0] == unread { unread + 1 } else { unread }, flight.drop_first(), named),
{
    let rest = flight.drop_first();
    let after = if flight[0] == unread { unread + 1 } else { unread };
    assert forall|i: int, j: int| 0 <= i < j < rest.len() implies #[trigger] rest[i] < #[trigger] rest[j] by {
        assert(flight[i + 1] < flight[j + 1]);
    }
    assert forall|i: int| 0 <= i < rest.len() implies #[trigger] rest[i] < sent.place() by {
        assert(flight[i + 1] < sent.place());
    }
    assert forall|page: int| after <= page < sent.place() implies #[trigger] named(page) || rest.contains(page) by {
        if !named(page) {
            assert(flight.contains(page));
            let k = choose|k: int| 0 <= k < flight.len() && flight[k] == page;
            assert(k > 0);
            assert(rest[k - 1] == page);
        }
    }
}

/// PAGE-FETCH-2. A row that is named while pages are on the way takes no page from the walk.
proof fn a_row_named_since_keeps_the_walk_covered(
    sent: SentPages, unread: int, flight: Seq<int>, before: spec_fn(int) -> bool, after: spec_fn(int) -> bool,
)
    requires
        sent.covers(unread, flight, before),
        forall|page: int| #[trigger] before(page) ==> after(page),
    ensures sent.covers(unread, flight, after),
{
    assert forall|page: int| unread <= page < sent.place() implies #[trigger] after(page) || flight.contains(page) by {
        assert(before(page) || flight.contains(page));
    }
}

/// PAGE-FETCH-3. With nothing on the way, the page that a walk sends for is its first unread page, unless that one names
/// nothing new. So the walk waits for no page that nobody asked for.
proof fn a_walk_with_nothing_on_the_way_stands_at_its_unread_page(sent: SentPages, unread: int, named: spec_fn(int) -> bool)
    requires sent.covers(unread, Seq::empty(), named), !named(unread),
    ensures sent.place() == unread,
{
    if unread < sent.place() {
        assert(named(unread) || Seq::<int>::empty().contains(unread));
    }
}

/// PAGE-FETCH-4. The oldest page on the way is the first unread one, or one that the walk passed.
fn no_page_lands_astray(sent: &SentPages, at: usize, unread: usize, flight: Ghost<Seq<int>>, named: Ghost<spec_fn(int) -> bool>) -> (out: Arrival)
    requires sent.covers(unread as int, flight@, named@), flight@.len() > 0, flight@[0] == at, !named@(unread as int),
    ensures at == unread ==> out is Read, at != unread ==> out is Passed && at < unread,
{
    sent.arrived(at, unread)
}

/// PAGE-FETCH-5. A page of a history is left out only where no selected row that its bounds admit still takes a version of it.
fn a_history_page_left_out_adds_nothing(iids: &[Iid], bounds: Option<(Iid, Iid)>, takes: &[bool]) -> (out: bool)
    requires selected(iids@), takes@.len() == iids@.len(),
    ensures !out ==> forall|i: int| 0 <= i < iids@.len() && page_ids::admits(bounds, (#[trigger] iids@[i]).0@) ==> !takes@[i],
{
    let judged = |row: &bool| -> (held: bool)
        ensures held == *row
    { *row };
    let span = page_ids::selected_on(iids, bounds);
    let out = any_takes(takes, span, judged);
    proof {
        if !out {
            assert forall|i: int| 0 <= i < iids@.len() && page_ids::admits(bounds, (#[trigger] iids@[i]).0@) implies !takes@[i] by {
                assert(judged.ensures((&takes@[i],), false));
            }
        }
    }
    out
}

}
