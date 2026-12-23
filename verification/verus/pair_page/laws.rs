//! Pages that follow each other's positions give every pair of the join once and in order.

use vstd::prelude::*;

use crate::{join_mode::{Mode, alone_here, stands_alone}, pair_page::{emitted, end_of}};

verus! {

/// The pairs that one left slot gives from its `first` on, each named by the left slot and its number there.
pub open spec fn of_slot(left: int, first: int, end: int) -> Seq<(int, int)> {
    Seq::new((end - first) as nat, |i: int| (left, first + i))
}

/// Every pair of the join from a position on. `counts` tells what each left slot gives.
pub open spec fn from_on(counts: Seq<int>, left: int, first: int) -> Seq<(int, int)>
    decreases counts.len() - left,
{
    if left < 0 || left >= counts.len() {
        Seq::empty()
    } else {
        of_slot(left, first, counts[left]) + from_on(counts, left + 1, 0)
    }
}

/// What `PairPage::take` makes of the left slots from a position on: the pairs of the page and the next position.
pub open spec fn page(counts: Seq<int>, left: int, first: int, room: int) -> (Seq<(int, int)>, Option<(int, int)>)
    decreases counts.len() - left,
{
    if left < 0 || left >= counts.len() {
        (Seq::empty(), None)
    } else {
        let end = end_of(first, counts[left], room);
        if end == counts[left] {
            let rest = page(counts, left + 1, 0, room - (end - first));
            (of_slot(left, first, end) + rest.0, rest.1)
        } else {
            (of_slot(left, first, end), Some((left, end)))
        }
    }
}

/// A page and the pairs from its next position on are all the pairs from its own position on.
pub proof fn a_page_loses_no_pair(counts: Seq<int>, left: int, first: int, room: int)
    requires
        0 <= left <= counts.len(),
        room >= 0,
        first >= 0,
        left < counts.len() ==> first <= counts[left],
        forall|i: int| 0 <= i < counts.len() ==> #[trigger] counts[i] >= 0,
    ensures
        ({
            let (pairs, next) = page(counts, left, first, room);
            &&& pairs.len() <= room
            &&& from_on(counts, left, first) == pairs + match next {
                Some((slot, at)) => from_on(counts, slot, at),
                None => Seq::empty(),
            }
            &&& next matches Some((slot, at)) ==> pairs.len() == room && left <= slot < counts.len() && 0 <= at < counts[slot]
        }),
    decreases counts.len() - left,
{
    let (pairs, next) = page(counts, left, first, room);
    if left < counts.len() {
        let end = end_of(first, counts[left], room);
        if end == counts[left] {
            a_page_loses_no_pair(counts, left + 1, 0, room - (end - first));
            let rest = page(counts, left + 1, 0, room - (end - first));
            let after = match rest.1 { Some((slot, at)) => from_on(counts, slot, at), None => Seq::empty() };
            assert(of_slot(left, first, end) + (rest.0 + after) =~= (of_slot(left, first, end) + rest.0) + after);
        } else {
            assert(of_slot(left, first, counts[left]) =~= of_slot(left, first, end) + of_slot(left, end, counts[left]));
            assert(from_on(counts, left, first) =~= pairs + from_on(counts, left, end));
        }
    } else {
        assert(from_on(counts, left, first) =~= pairs + Seq::empty());
    }
}

/// A left slot is in the semi join or in the anti join, and a left join gives what the inner and the anti join give.
pub proof fn the_modes_share_the_left_slots(matches: int)
    requires matches >= 0,
    ensures
        emitted(Mode::Semi, matches) + emitted(Mode::Anti, matches) == 1,
        emitted(Mode::Left, matches) == emitted(Mode::Inner, matches) + emitted(Mode::Anti, matches),
{
}

/// How many pages of one run give its left row alone. `before` matches lie on the pages before these.
pub open spec fn alone_pages(mode: Mode, before: nat, pages: Seq<nat>) -> nat
    decreases pages.len(),
{
    if pages.len() == 0 {
        0
    } else {
        alone_pages(mode, before + pages[0], pages.drop_first())
            + if alone_here(mode, before as int, pages[0] as int, pages.len() == 1) { 1nat } else { 0 }
    }
}

pub open spec fn matches_of(pages: Seq<nat>) -> nat
    decreases pages.len(),
{
    if pages.len() == 0 { 0 } else { pages[0] + matches_of(pages.drop_first()) }
}

/// However a run is cut into pages, they give its left row alone once where the mode does, and never where it does not.
pub proof fn a_run_stands_alone_once(mode: Mode, before: nat, pages: Seq<nat>)
    requires pages.len() > 0,
    ensures alone_pages(mode, before, pages) == if before == 0 && stands_alone(mode, matches_of(pages) > 0) { 1nat } else { 0 },
    decreases pages.len(),
{
    let rest = pages.drop_first();
    if rest.len() > 0 {
        a_run_stands_alone_once(mode, before + pages[0], rest);
    } else {
        assert(alone_pages(mode, before + pages[0], rest) == 0);
        assert(matches_of(rest) == 0);
    }
}

}
