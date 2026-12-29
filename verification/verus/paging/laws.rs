//! What a reader learns who follows a listing page by page.

use crate::{page::*, page_merge::*};
use vstd::{prelude::*, std_specs::cmp::PartialEqSpec};

verus! {

pub open spec fn up() -> First<u64> { |a: u64, b: u64| a < b }

pub open spec fn down() -> First<u64> { |a: u64, b: u64| a > b }

/// A listing without repetition, in its order. `run[at..]` is what a reader still has to hear.
pub open spec fn ascends(run: Seq<u64>) -> bool {
    forall|i: int, j: int| #![trigger run[i], run[j]] 0 <= i < j < run.len() ==> run[i] < run[j]
}

/// What a listing answers from place `at` on.
pub open spec fn found_at(run: Seq<u64>, at: int, size: PageSize) -> Seq<u64> {
    run.subrange(at, if run.len() - at < size.holds() + 1 { run.len() as int } else { at + size.holds() + 1 })
}

/// How many items the page at `at` tells.
pub open spec fn told_at(run: Seq<u64>, at: int, size: PageSize) -> int {
    if run.len() - at > size.holds() { size.holds() } else { run.len() - at }
}

/// Everything that the pages from place `at` on tell, one after another.
#[verifier::opaque]
pub open spec fn all_pages(run: Seq<u64>, at: int, size: PageSize) -> Seq<u64>
    decreases run.len() - at,
{
    if 0 <= at < run.len() {
        run.subrange(at, at + told_at(run, at, size)) + all_pages(run, at + told_at(run, at, size), size)
    } else {
        Seq::empty()
    }
}

/// All pages together are the listing: every item once and in its order, whatever the limit.
proof fn all_pages_are_the_listing(run: Seq<u64>, at: int, size: PageSize)
    requires 0 <= at <= run.len(),
    ensures all_pages(run, at, size) == run.skip(at),
    decreases run.len() - at,
{
    reveal_with_fuel(all_pages, 1);
    if at < run.len() {
        let next = at + told_at(run, at, size);
        all_pages_are_the_listing(run, next, size);
        assert(run.subrange(at, next) + run.skip(next) =~= run.skip(at));
    } else {
        assert(run.skip(at) =~= Seq::empty());
    }
}

/// The page of what a listing answered is its part of [`all_pages`]. A page before the end gets further, and its last item
/// is a position at which exactly the rest of the listing follows.
proof fn a_page_is_its_part_of_the_listing(run: Seq<u64>, at: int, size: PageSize, page: Page<u64>)
    requires 0 <= at <= run.len(), ascends(run), page.starts(found_at(run, at, size), size),
    ensures
        page.items() == run.subrange(at, at + told_at(run, at, size)),
        page.more() <==> at + told_at(run, at, size) < run.len(),
        page.more() ==> page.items().len() > 0 && forall|i: int| 0 <= i < run.len()
            ==> (page.items().last() < #[trigger] run[i] <==> at + told_at(run, at, size) <= i),
{
    let next = at + told_at(run, at, size);
    assert(page.items() =~= run.subrange(at, next));
    if page.more() {
        assert(page.items().last() == run[next - 1]);
    }
}

/// A reader whose pages all moved on is never again at a position where it was, so it doesn't go round.
proof fn a_reader_never_returns<K>(stops: Seq<K>, earlier: int, later: int, first: First<K>)
    requires
        orders(first), 0 <= earlier < later < stops.len(),
        forall|i: int, j: int| #![trigger stops[i], stops[j]] 0 <= i && j == i + 1 && j < stops.len()
            ==> less(first, stops[i], stops[j]),
    ensures less(first, stops[earlier], stops[later]), !less(first, stops[later], stops[earlier]),
    decreases later - earlier,
{
    if earlier < later - 1 {
        a_reader_never_returns(stops, earlier, later - 1, first);
        assert(less(first, stops[later - 1], stops[later]));
        assert(!less(first, stops[later], stops[later - 1]));
    }
}

/// What a page tells of a part, it tells of the whole listing that the part was read from. The rest follows its stop.
proof fn a_merged_page_leaves_no_gap<K, R>(
    listing: Seq<(K, R)>, count: int, part: Part<K, R>, told: int, page: Part<K, R>, first: First<K>,
)
    requires
        orders(first), splits(listing, count, part.stop, first), part.rows@ == listing.take(count),
        page.no_further(part, first), splits(part.rows@, told, page.stop, first),
    ensures splits(listing, told, page.stop, first), listing.take(told) == part.rows@.take(told),
{
    assert forall|i: int| 0 <= i < listing.len() implies (within((#[trigger] listing[i]).0, page.stop, first) <==> i < told) by {
        if i < count {
            assert(part.rows@[i] == listing[i]);
        } else {
            assert(!within(listing[i].0, part.stop, first));
            let (held, stop) = (part.stop->0, page.stop->0);
            if !less(first, stop, listing[i].0) {
                assert(less(first, held, listing[i].0));
                assert(less(first, held, stop));
            }
        }
    }
    assert(listing.take(told) =~= part.rows@.take(told));
}

/// Cursor questions (`(&str, &str)` in route feeds and byte strings in deadline cursors) obey `PartialEqSpec`.
proof fn cursor_questions_obey_eq()
    ensures
        <(&str, &str) as PartialEqSpec<(&str, &str)>>::obeys_eq_spec(),
        <&[u8] as PartialEqSpec<&[u8]>>::obeys_eq_spec(),
        <Vec<u8> as PartialEqSpec<Vec<u8>>>::obeys_eq_spec(),
{
    assert(<str as PartialEqSpec<str>>::obeys_eq_spec());
    assert(<&str as PartialEqSpec<&str>>::obeys_eq_spec());
    assert(<[u8] as PartialEqSpec<[u8]>>::obeys_eq_spec());
    assert(<&[u8] as PartialEqSpec<&[u8]>>::obeys_eq_spec());
    assert(<Vec<u8> as PartialEqSpec<Vec<u8>>>::obeys_eq_spec());
}

}

/// A cursor opens for the question and the reader that it was issued for, and for no other.
#[verus_spec(out =>
    ensures
        out is Some <==> question == asked && reader == caller,
        out matches Some(at) ==> at == after,
)]
fn a_cursor_of_another_question_or_reader_is_refused(
    question: u64, reader: u64, after: u64, asked: u64, caller: u64,
) -> Option<u64> {
    let same_question = Cursor { question, after }.open(&asked);
    let same_reader = Cursor { question: reader, after }.open(&caller);
    match (same_question, same_reader) {
        (Some(at), Some(_)) => Some(at),
        _ => None,
    }
}

/// One listing that stands holds the merged page at its position, and the reader refuses it.
#[verus_spec(out =>
    requires
        in_order(left.rows@, up()), in_order(right.rows@, up()),
        left.stop is Some && left.stop->0 <= after,
    ensures out is Err,
)]
fn a_listing_that_stands_is_refused(
    left: Part<u64, u8>, right: Part<u64, u8>, size: PageSize, after: u64,
) -> Result<Part<u64, u8>, Stands> {
    let page = two_listings_that_go_up(left, right, size);
    let before = {
        #[verus_spec(yes => ensures yes == (*a < *b))]
        |a: &u64, b: &u64| -> bool { *a < *b }
    };
    proof! { assert(tells(before, up())); }
    let out = page.moved_on(Some(&after), before);
    out
}

/// The premise of the merge holds for a listing that goes up.
#[verus_spec(out =>
    requires in_order(left.rows@, up()), in_order(right.rows@, up()),
    ensures out.merges(left, right, up()),
)]
fn two_listings_that_go_up(left: Part<u64, u8>, right: Part<u64, u8>, size: PageSize) -> Part<u64, u8> {
    let before = {
        #[verus_spec(yes => ensures yes == (*a < *b))]
        |a: &u64, b: &u64| -> bool { *a < *b }
    };
    proof! { assert(merge_order(left.rows@, right.rows@, before, up())); }
    let out = left.merge(right, size, before);
    out
}

/// The same for one that goes down, newest first.
#[verus_spec(out =>
    requires in_order(left.rows@, down()), in_order(right.rows@, down()),
    ensures out.merges(left, right, down()),
)]
fn two_listings_that_go_down(left: Part<u64, u8>, right: Part<u64, u8>, size: PageSize) -> Part<u64, u8> {
    let before = {
        #[verus_spec(yes => ensures yes == (*a > *b))]
        |a: &u64, b: &u64| -> bool { *a > *b }
    };
    proof! { assert(merge_order(left.rows@, right.rows@, before, down())); }
    let out = left.merge(right, size, before);
    out
}
