use crate::page_round::{Turn, placed};
use crate::row_stop::{Stand, counts, newer};
use vstd::prelude::*;

verus! {

/// One stored version of a row.
pub struct Held {
    pub stand: Stand,
    /// The cut shows it: its transaction is not above the cut, or it is an erase.
    pub shown: bool,
    /// A read that comes to it stops there: it holds the valid time asked for, or it is an erase.
    pub ends: bool,
}

/// A read of the whole history of a row stops at `at`.
pub open spec fn answers(history: Seq<Held>, at: int) -> bool {
    &&& 0 <= at < history.len() && history[at].shown && history[at].ends
    &&& forall|other: int| 0 <= other < history.len() && (#[trigger] history[other]).shown && history[other].ends
        ==> !newer(history[other].stand, history[at].stand)
}

/// A read that already knows the version `stop` needs the version `at`.
pub open spec fn needed(history: Seq<Held>, stop: int, at: int) -> bool {
    history[at].shown && !newer(history[stop].stand, history[at].stand)
}

/// LAW ROW-STOP-1. A point read stops at the version at which a read of the whole history stops, also where versions of
/// several transactions share a system time. `stop` is any version found so far that the cut shows and that ends a read.
proof fn a_point_read_answers_as_a_whole_read(history: Seq<Held>, stop: int, at: int)
    requires
        0 <= stop < history.len(),
        history[stop].shown,
        history[stop].ends,
        0 <= at < history.len(),
    ensures
        answers(history, at) <==> {
            &&& needed(history, stop, at) && history[at].ends
            &&& forall|other: int| 0 <= other < history.len() && #[trigger] needed(history, stop, other) && history[other].ends
                ==> !newer(history[other].stand, history[at].stand)
        },
{
    if needed(history, stop, at) && history[at].ends
        && (forall|other: int| 0 <= other < history.len() && #[trigger] needed(history, stop, other) && history[other].ends
            ==> !newer(history[other].stand, history[at].stand))
    {
        assert forall|other: int| 0 <= other < history.len() && (#[trigger] history[other]).shown && history[other].ends
            implies !newer(history[other].stand, history[at].stand) by {
            assert(needed(history, stop, other) || newer(history[stop].stand, history[other].stand));
        }
    }
}

/// LAW ROW-STOP-2. The function that production asks keeps exactly the versions that such a read needs, and none that the cut
/// hides, whatever its system time is.
fn production_keeps_what_is_needed(version: Held, stop: Held) -> (out: bool)
    ensures
        out == needed(seq![stop, version], 0, 1),
        !version.shown ==> !out,
{
    let out = counts(version.shown, version.stand, Some(stop.stand));
    proof {
        assert(seq![stop, version][0] == stop);
        assert(seq![stop, version][1] == version);
    }
    out
}

/// LAW ROW-STOP-3. Of versions that the cut shows, newest first, the first one that ends a read is the one at which a read
/// of the whole history stops.
proof fn the_first_that_ends_is_the_newest(history: Seq<Held>, at: int)
    requires
        forall|i: int, j: int| 0 <= i < j < history.len() ==> !newer((#[trigger] history[j]).stand, (#[trigger] history[i]).stand),
        forall|i: int| 0 <= i < history.len() ==> (#[trigger] history[i]).shown,
        0 <= at < history.len(),
        history[at].ends,
        forall|i: int| 0 <= i < at ==> !(#[trigger] history[i]).ends,
    ensures answers(history, at),
{
    assert forall|other: int| 0 <= other < history.len() && (#[trigger] history[other]).shown && history[other].ends
        implies !newer(history[other].stand, history[at].stand) by {
        if other == at { } else { assert(at < other); }
    }
}

/// One of the rows still read may be on the page.
pub open spec fn some(open: Seq<int>) -> bool { exists|row: int| #[trigger] open.contains(row) }

/// A page before `upto` may hold `row`.
pub open spec fn asked(open: Seq<Seq<int>>, upto: int, row: int) -> bool {
    exists|page: int| 0 <= page < upto && #[trigger] open[page].contains(row)
}

/// A page before `at` is asked for a row that `at` may hold.
pub open spec fn overlaps(open: Seq<Seq<int>>, at: int) -> bool {
    exists|row: int| #[trigger] open[at].contains(row) && asked(open, at, row)
}

/// The turns that `next_round` gives to the pages whose open rows are `open`.
pub open spec fn round(open: Seq<Seq<int>>, turns: Seq<Turn>) -> bool {
    turns.len() == open.len() && forall|at: int| 0 <= at < open.len()
        ==> placed(#[trigger] turns[at], some(open[at]), overlaps(open, at))
}

proof fn the_first_open_page(open: Seq<Seq<int>>, at: int) -> (first: int)
    requires 0 <= at < open.len(), some(open[at]),
    ensures 0 <= first <= at, some(open[first]), forall|page: int| 0 <= page < first ==> !some(#[trigger] open[page]),
    decreases at,
{
    if exists|page: int| 0 <= page < at && some(#[trigger] open[page]) {
        let page = choose|page: int| 0 <= page < at && some(#[trigger] open[page]);
        the_first_open_page(open, page)
    } else {
        at
    }
}

/// LAW ROW-STOP-4. While a page may hold a row that is still read, a round is not empty, so a read that ends at an empty
/// round leaves no such page unread.
proof fn an_empty_round_leaves_nothing_unread(open: Seq<Seq<int>>, turns: Seq<Turn>, at: int) -> (first: int)
    requires round(open, turns), 0 <= at < open.len(), some(open[at]),
    ensures 0 <= first < open.len(), turns[first] is Now,
{
    let first = the_first_open_page(open, at);
    if overlaps(open, first) {
        let row = choose|row: int| #[trigger] open[first].contains(row) && asked(open, first, row);
        let page = choose|page: int| 0 <= page < first && #[trigger] open[page].contains(row);
        assert(some(open[page]));
    }
    assert(placed(turns[first], some(open[first]), overlaps(open, first)));
    first
}

/// LAW ROW-STOP-5. No two pages of a round may hold one row that is still read.
proof fn a_round_asks_one_page_for_a_row(open: Seq<Seq<int>>, turns: Seq<Turn>, one: int, other: int, row: int)
    requires
        round(open, turns), 0 <= one < other < open.len(),
        turns[one] is Now, turns[other] is Now, open[one].contains(row),
    ensures !open[other].contains(row),
{
    assert(placed(turns[other], some(open[other]), overlaps(open, other)));
    if open[other].contains(row) {
        assert(asked(open, other, row));
        assert(overlaps(open, other));
    }
}

}
