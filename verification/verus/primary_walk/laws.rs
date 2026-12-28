use crate::key_bound::{a_key_in_range_keeps_its_page, cut, encloses, overlaps, trailing_page_holds_later_keys, trails};
use crate::bound::extends;
use crate::key_span::{after_row, apart};
use crate::key_walk::{holds, leads, owed, KeyIs, WindowEnd};
use crate::lex;
use crate::page_statement::{reports_every, reports_only};
use crate::primary_order::{Coordinate, precedes_in};
use crate::near_list;
use crate::live_runs::LiveKey;
use crate::waiting::{ahead, body_of, comes, waits, Named};
use crate::walk::{gave, keyed, RangeWalk, Stored};
use vstd::prelude::*;

verus! {

pub type Range = (Seq<u8>, Seq<u8>);

// LAW PRIMARY-WALK-1. The walk meets every key of a range before any key of a range apart from it.
pub proof fn ranges_apart_order_their_keys(reverse: bool, first: Range, second: Range, a: Seq<u8>, b: Seq<u8>)
    requires apart(reverse, first, second), holds(first, a), holds(second, b),
    ensures leads(reverse, a, b),
{
    if reverse {
        lex::leads(b, second.1, first.0);
        lex::leads(b, first.0, a);
    } else {
        lex::leads(a, first.1, second.0);
        lex::leads(a, second.0, b);
    }
}

pub open spec fn next_apart(reverse: bool, ranges: Seq<Range>, i: int) -> bool { apart(reverse, ranges[i], ranges[i + 1]) }

pub open spec fn nonempty(range: Range) -> bool { range.1.len() == 0 || lex::before(range.0, range.1) }

// LAW PRIMARY-WALK-2. Checking neighbours is enough: every two ranges of the walk are apart.
pub proof fn neighbours_apart_are_all_apart(reverse: bool, ranges: Seq<Range>, i: int, j: int)
    requires
        0 <= i < j < ranges.len(),
        forall|n: int| 0 <= n < ranges.len() - 1 ==> #[trigger] next_apart(reverse, ranges, n),
        forall|n: int| 0 <= n < ranges.len() ==> nonempty(#[trigger] ranges[n]),
    ensures apart(reverse, ranges[i], ranges[j]),
    decreases j - i,
{
    assert(next_apart(reverse, ranges, j - 1));
    if i < j - 1 {
        neighbours_apart_are_all_apart(reverse, ranges, i, j - 1);
        let middle = ranges[j - 1];
        assert(nonempty(middle));
        let (low, high) = if reverse { (ranges[j].1, ranges[i].0) } else { (ranges[i].1, ranges[j].0) };
        assert(lex::before(middle.0, middle.1));
        lex::trails(low, middle.0, middle.1);
        lex::leads(low, middle.1, high);
        lex::order(low, high);
    }
}

// LAW PRIMARY-WALK-3. Nothing is missing. A source observes every stored key of a range it drains, and every stored key
// of the range it stands in up to its last observation. Then the walk has observed every stored key of its selection
// that it calls settled, and every stored key of its selection once no range is left.
pub proof fn a_walk_misses_nothing(
    reverse: bool, ranges: Seq<Range>, stored: spec_fn(Seq<u8>) -> bool, observed: spec_fn(Seq<u8>) -> bool,
    done: int, at: int, frontier: Seq<u8>,
)
    requires
        forall|n: int| 0 <= n < ranges.len() - 1 ==> #[trigger] next_apart(reverse, ranges, n),
        forall|n: int| 0 <= n < ranges.len() ==> nonempty(#[trigger] ranges[n]),
        0 <= at <= done <= ranges.len(), at < ranges.len(), holds(ranges[at], frontier),
        forall|n: int, key: Seq<u8>| 0 <= n < done && stored(key) && #[trigger] holds(ranges[n], key) ==> observed(key),
        done < ranges.len() ==> forall|key: Seq<u8>|
            stored(key) && #[trigger] holds(ranges[done], key) && !leads(reverse, frontier, key) ==> observed(key),
    ensures
        forall|n: int, key: Seq<u8>| 0 <= n < ranges.len() && stored(key) && #[trigger] holds(ranges[n], key)
            && (done == ranges.len() || !leads(reverse, frontier, key)) ==> observed(key),
{
    assert forall|n: int, key: Seq<u8>| 0 <= n < ranges.len() && stored(key) && #[trigger] holds(ranges[n], key)
        && (done == ranges.len() || !leads(reverse, frontier, key)) implies observed(key) by {
        if n > done {
            neighbours_apart_are_all_apart(reverse, ranges, at, n);
            ranges_apart_order_their_keys(reverse, ranges[at], ranges[n], frontier, key);
        }
    }
}

/// What the page sort leaves: the first unread page is no later than any other.
pub open spec fn no_later(reverse: bool, first: Option<Range>, other: Option<Range>) -> bool {
    first matches Some(l) ==> (other matches Some(r)
        && if reverse { !lex::before(l.1, r.1) } else { !lex::before(r.0, l.0) })
}

pub open spec fn may_hold(page: Option<Range>, key: Seq<u8>) -> bool { page matches Some(bounds) ==> encloses(bounds, key) }

/// The verdict of `key_bound::settles` for the first unread page and the least live key.
pub open spec fn settles(reverse: bool, key: Seq<u8>, pages: Seq<Option<Range>>, live: Seq<Seq<u8>>) -> bool {
    (pages.len() > 0 ==> (pages[0] matches Some(bounds) && trails(reverse, key, bounds)))
        && (live.len() > 0 ==> leads(reverse, key, live[0]))
}

// LAW PRIMARY-WALK-4. A settled key is the last word of both layers: every key an unread page may hold and every live key
// not yet taken comes strictly after it.
pub proof fn a_settled_key_precedes_both_layers(
    reverse: bool, key: Seq<u8>, pages: Seq<Option<Range>>, live: Seq<Seq<u8>>,
)
    requires
        settles(reverse, key, pages, live),
        forall|i: int| 0 <= i < pages.len() ==> no_later(reverse, pages[0], #[trigger] pages[i]),
        forall|i: int| 0 <= i < live.len() ==> !leads(reverse, #[trigger] live[i], live[0]),
    ensures
        forall|i: int, held: Seq<u8>| 0 <= i < pages.len() && #[trigger] may_hold(pages[i], held) ==> leads(reverse, key, held),
        forall|i: int| 0 <= i < live.len() ==> leads(reverse, key, #[trigger] live[i]),
{
    assert forall|i: int, held: Seq<u8>| 0 <= i < pages.len() && #[trigger] may_hold(pages[i], held)
        implies leads(reverse, key, held) by {
        assert(no_later(reverse, pages[0], pages[i]));
        let first = pages[0]->Some_0;
        let page = pages[i]->Some_0;
        if reverse {
            lex::trails(page.1, first.1, cut(key));
        } else {
            lex::leads(cut(key), first.0, page.0);
        }
        trailing_page_holds_later_keys(reverse, key, page, held);
    }
    assert forall|i: int| 0 <= i < live.len() implies leads(reverse, key, #[trigger] live[i]) by {
        if reverse { lex::trails(live[i], live[0], key); } else { lex::leads(key, live[0], live[i]); }
    }
}

// LAW PRIMARY-WALK-5. A point read is the range that holds its key alone.
pub fn a_point_range_holds_its_key_alone(key: &[u8]) -> (end: Vec<u8>)
    ensures forall|held: Seq<u8>| #[trigger] holds((key@, end@), held) == (held == key@),
{
    let end = after_row(key);
    proof { lex::order(key@, key@); }
    end
}

proof fn slices_transitive(reverse: bool, a: Coordinate, b: Coordinate, c: Coordinate)
    requires precedes_in(reverse, a, b), precedes_in(reverse, b, c),
    ensures precedes_in(reverse, a, c),
{
    if reverse {
        if lex::before(b.0, a.0) && lex::before(c.0, b.0) { lex::transitive(c.0, b.0, a.0); }
    } else {
        if lex::before(a.0, b.0) && lex::before(b.0, c.0) { lex::transitive(a.0, b.0, c.0); }
    }
}

// LAW PRIMARY-WALK-6. The key ranges of a continuation hold the key of every slice after its cursor.
pub proof fn a_later_slice_is_in_an_owed_key(reverse: bool, cursor: Coordinate, slice: Coordinate)
    requires precedes_in(reverse, cursor, slice),
    ensures owed(reverse, cursor.0, true, slice.0),
{}

/// Page `n` of a chain delivers the slices after the stop before it, through its own stop. The last page has none.
pub open spec fn delivers(reverse: bool, stops: Seq<Coordinate>, n: int, slice: Coordinate) -> bool {
    0 <= n <= stops.len()
        && (n > 0 ==> precedes_in(reverse, stops[n - 1], slice))
        && (n < stops.len() ==> !precedes_in(reverse, stops[n], slice))
}

// LAW PRIMARY-WALK-7. A finished chain of pages delivers every slice.
pub proof fn some_page_delivers_each_slice(reverse: bool, stops: Seq<Coordinate>, slice: Coordinate) -> (n: int)
    ensures delivers(reverse, stops, n, slice),
    decreases stops.len(),
{
    if stops.len() == 0 {
        0
    } else if precedes_in(reverse, stops.last(), slice) {
        stops.len() as int
    } else {
        let front = stops.drop_last();
        let n = some_page_delivers_each_slice(reverse, front, slice);
        assert(n > 0 ==> front[n - 1] == stops[n - 1]);
        assert(n < front.len() ==> front[n] == stops[n]);
        n
    }
}

// LAW PRIMARY-WALK-8. And delivers it once, because every page stops after the one before it.
pub proof fn no_two_pages_deliver_a_slice(reverse: bool, stops: Seq<Coordinate>, m: int, n: int, slice: Coordinate)
    requires
        forall|i: int, j: int| 0 <= i < j < stops.len() ==> precedes_in(reverse, #[trigger] stops[i], #[trigger] stops[j]),
        m < n, delivers(reverse, stops, m, slice), delivers(reverse, stops, n, slice),
    ensures false,
{
    if m < n - 1 {
        assert(precedes_in(reverse, stops[m], stops[n - 1]));
        slices_transitive(reverse, stops[m], stops[n - 1], slice);
    }
}

/// One range of a seek between two steps. `pages` are the unread pages in reading order, with the keys each would
/// nominate. `live` are the live keys not yet taken, in the walk's direction. `waiting` are the candidates, and `seen`
/// the keys the seek has resolved and reported.
pub ghost struct Page { pub bounds: Option<Range>, pub keys: Set<Seq<u8>> }

pub ghost struct Seek { pub pages: Seq<Page>, pub live: Seq<Seq<u8>>, pub waiting: Set<Seq<u8>>, pub seen: Set<Seq<u8>> }

pub open spec fn bounds(pages: Seq<Page>) -> Seq<Option<Range>> { Seq::new(pages.len(), |i: int| pages[i].bounds) }

pub open spec fn on_page(pages: Seq<Page>, key: Seq<u8>) -> bool {
    exists|i: int| 0 <= i < pages.len() && (#[trigger] pages[i]).keys.contains(key)
}

/// Whether the seek has still to report `key`.
pub open spec fn left(seek: Seek, key: Seq<u8>) -> bool {
    on_page(seek.pages, key) || seek.live.contains(key) || seek.waiting.contains(key)
}

pub open spec fn pages_sorted(reverse: bool, pages: Seq<Page>) -> bool {
    forall|i: int, j: int| 0 <= i < j < pages.len() ==> no_later(reverse, (#[trigger] pages[i]).bounds, (#[trigger] pages[j]).bounds)
}

pub open spec fn pages_bounded(pages: Seq<Page>) -> bool {
    forall|i: int, key: Seq<u8>| 0 <= i < pages.len() && (#[trigger] pages[i]).keys.contains(key)
        ==> #[trigger] may_hold(pages[i].bounds, key)
}

pub open spec fn live_sorted(reverse: bool, live: Seq<Seq<u8>>) -> bool {
    forall|i: int, j: int| 0 <= i < j < live.len() ==> !leads(reverse, #[trigger] live[j], #[trigger] live[i])
}

/// No stored key is lost, and the seek reported no key past one it has still to report.
pub open spec fn sound(reverse: bool, stored: spec_fn(Seq<u8>) -> bool, seek: Seek) -> bool {
    &&& pages_sorted(reverse, seek.pages)
    &&& pages_bounded(seek.pages)
    &&& live_sorted(reverse, seek.live)
    &&& forall|key: Seq<u8>| #[trigger] stored(key) ==> seek.seen.contains(key) || left(seek, key)
    &&& forall|a: Seq<u8>, b: Seq<u8>| #[trigger] seek.seen.contains(a) && #[trigger] left(seek, b) ==> leads(reverse, a, b)
}

/// The candidates one step resolves: settled, and before every candidate it leaves.
pub open spec fn resolves(reverse: bool, seek: Seek, batch: Set<Seq<u8>>) -> bool {
    &&& forall|key: Seq<u8>| #[trigger] batch.contains(key) ==>
        seek.waiting.contains(key) && settles(reverse, key, bounds(seek.pages), seek.live)
    &&& forall|key: Seq<u8>, other: Seq<u8>| #[trigger] batch.contains(key) && #[trigger] seek.waiting.contains(other)
        && !batch.contains(other) ==> leads(reverse, key, other)
}

pub open spec fn takes_live(before: Seek, after: Seek) -> bool {
    before.live.len() > 0
        && after == (Seek { live: before.live.drop_first(), waiting: before.waiting.insert(before.live[0]), ..before })
}

pub open spec fn reads_page(before: Seek, after: Seek) -> bool {
    before.pages.len() > 0
        && after == (Seek { pages: before.pages.drop_first(), waiting: before.waiting.union(before.pages[0].keys), ..before })
}

/// A page whose keys all wait can leave without being read. That is the move of a page that was read. All versions of one
/// row have one key, so this holds for a page of one row whose key waits.
pub proof fn a_page_of_a_named_row_is_read_unopened(before: Seek, after: Seek)
    requires
        before.pages.len() > 0, before.pages[0].keys.subset_of(before.waiting),
        after == (Seek { pages: before.pages.drop_first(), ..before }),
    ensures reads_page(before, after),
{
    assert(before.waiting.union(before.pages[0].keys) =~= before.waiting);
}

pub open spec fn resolves_into(reverse: bool, before: Seek, batch: Set<Seq<u8>>, after: Seek) -> bool {
    resolves(reverse, before, batch)
        && after == (Seek { waiting: before.waiting.difference(batch), seen: before.seen.union(batch), ..before })
}

pub open spec fn steps(reverse: bool, before: Seek, after: Seek) -> bool {
    ||| takes_live(before, after)
    ||| reads_page(before, after)
    ||| exists|batch: Set<Seq<u8>>| #[trigger] resolves_into(reverse, before, batch, after)
}

/// Where the first page or live key goes, every other keeps its place.
proof fn only_the_first_moves(before: Seek, after: Seek, key: Seq<u8>)
    requires takes_live(before, after) || reads_page(before, after),
    ensures left(before, key) == left(after, key),
{
    if takes_live(before, after) {
        if before.live.contains(key) {
            let i = choose|i: int| 0 <= i < before.live.len() && before.live[i] == key;
            if i > 0 { assert(after.live[i - 1] == key); }
        }
        if after.live.contains(key) {
            let i = choose|i: int| 0 <= i < after.live.len() && after.live[i] == key;
            assert(before.live[i + 1] == key);
        }
    } else {
        if on_page(before.pages, key) {
            let i = choose|i: int| 0 <= i < before.pages.len() && (#[trigger] before.pages[i]).keys.contains(key);
            if i > 0 { assert(after.pages[i - 1].keys.contains(key)); }
        }
        if on_page(after.pages, key) {
            let i = choose|i: int| 0 <= i < after.pages.len() && (#[trigger] after.pages[i]).keys.contains(key);
            assert(before.pages[i + 1].keys.contains(key));
        }
        if before.pages[0].keys.contains(key) { assert(on_page(before.pages, key)); }
    }
}

proof fn a_settled_candidate_leads(
    reverse: bool, stored: spec_fn(Seq<u8>) -> bool, seek: Seek, a: Seq<u8>, b: Seq<u8>,
)
    requires
        sound(reverse, stored, seek), settles(reverse, a, bounds(seek.pages), seek.live),
        on_page(seek.pages, b) || seek.live.contains(b),
    ensures leads(reverse, a, b),
{
    let pages = bounds(seek.pages);
    assert forall|i: int| 0 <= i < pages.len() implies no_later(reverse, pages[0], #[trigger] pages[i]) by {
        if i > 0 {
            assert(no_later(reverse, seek.pages[0].bounds, seek.pages[i].bounds));
        } else if pages[0] is Some {
            let own = pages[0]->Some_0;
            lex::order(own.0, own.0);
            lex::order(own.1, own.1);
        }
    }
    assert forall|i: int| 0 <= i < seek.live.len() implies !leads(reverse, #[trigger] seek.live[i], seek.live[0]) by {
        if i == 0 { lex::order(seek.live[0], seek.live[0]); }
    }
    a_settled_key_precedes_both_layers(reverse, a, pages, seek.live);
    if on_page(seek.pages, b) {
        let i = choose|i: int| 0 <= i < seek.pages.len() && (#[trigger] seek.pages[i]).keys.contains(b);
        assert(may_hold(seek.pages[i].bounds, b));
        assert(may_hold(pages[i], b));
    } else {
        let i = choose|i: int| 0 <= i < seek.live.len() && seek.live[i] == b;
        assert(leads(reverse, a, seek.live[i]));
    }
}

// LAW PRIMARY-WALK-9. No step of a seek loses a stored key or reports one out of turn.
pub proof fn a_step_keeps_every_key(reverse: bool, stored: spec_fn(Seq<u8>) -> bool, before: Seek, after: Seek)
    requires sound(reverse, stored, before), steps(reverse, before, after),
    ensures sound(reverse, stored, after),
{
    if takes_live(before, after) || reads_page(before, after) {
        assert forall|key: Seq<u8>| left(before, key) == #[trigger] left(after, key) by {
            only_the_first_moves(before, after, key);
        }
        assert forall|key: Seq<u8>| #[trigger] stored(key) implies after.seen.contains(key) || left(after, key) by {
            only_the_first_moves(before, after, key);
        }
        if takes_live(before, after) {
            assert forall|i: int, j: int| 0 <= i < j < after.live.len()
                implies !leads(reverse, #[trigger] after.live[j], #[trigger] after.live[i]) by {
                assert(after.live[i] == before.live[i + 1] && after.live[j] == before.live[j + 1]);
            }
        } else {
            assert forall|i: int, j: int| 0 <= i < j < after.pages.len()
                implies no_later(reverse, (#[trigger] after.pages[i]).bounds, (#[trigger] after.pages[j]).bounds) by {
                assert(after.pages[i] == before.pages[i + 1] && after.pages[j] == before.pages[j + 1]);
            }
            assert forall|i: int, key: Seq<u8>| 0 <= i < after.pages.len() && (#[trigger] after.pages[i]).keys.contains(key)
                implies #[trigger] may_hold(after.pages[i].bounds, key) by {
                assert(after.pages[i] == before.pages[i + 1]);
                assert(may_hold(before.pages[i + 1].bounds, key));
            }
        }
    } else {
        let batch = choose|batch: Set<Seq<u8>>| #[trigger] resolves_into(reverse, before, batch, after);
        assert forall|key: Seq<u8>| #[trigger] stored(key) implies after.seen.contains(key) || left(after, key) by {
            assert(before.seen.contains(key) || left(before, key));
        }
        assert forall|a: Seq<u8>, b: Seq<u8>| #[trigger] after.seen.contains(a) && #[trigger] left(after, b)
            implies leads(reverse, a, b) by {
            assert(left(before, b));
            if !before.seen.contains(a) {
                assert(batch.contains(a));
                if on_page(before.pages, b) || before.live.contains(b) {
                    a_settled_candidate_leads(reverse, stored, before, a, b);
                }
            }
        }
    }
}

// LAW PRIMARY-WALK-10. Nor does any number of steps.
pub proof fn every_step_keeps_every_key(reverse: bool, stored: spec_fn(Seq<u8>) -> bool, states: Seq<Seek>, n: int)
    requires
        0 <= n < states.len(), sound(reverse, stored, states[0]),
        forall|i: int, j: int| 0 <= i < states.len() - 1 && j == i + 1 ==>
            steps(reverse, #[trigger] states[i], #[trigger] states[j]),
    ensures sound(reverse, stored, states[n]),
    decreases n,
{
    if n > 0 {
        every_step_keeps_every_key(reverse, stored, states, n - 1);
        assert(steps(reverse, states[n - 1], states[n]));
        a_step_keeps_every_key(reverse, stored, states[n - 1], states[n]);
    }
}

// LAW PRIMARY-WALK-11. A seek that stops has reported every stored key up to its last one. This is the report
// `a_walk_misses_nothing` takes of the range the walk stands in.
pub proof fn a_stopped_seek_reports_its_prefix(
    reverse: bool, stored: spec_fn(Seq<u8>) -> bool, seek: Seek, frontier: Seq<u8>, key: Seq<u8>,
)
    requires sound(reverse, stored, seek), seek.seen.contains(frontier), stored(key), !leads(reverse, frontier, key),
    ensures seek.seen.contains(key),
{}

/// The stored keys that come before `end`.
pub open spec fn stored_before(reverse: bool, stored: spec_fn(Seq<u8>) -> bool, end: Seq<u8>) -> spec_fn(Seq<u8>) -> bool {
    |key: Seq<u8>| stored(key) && leads(reverse, key, end)
}

// LAW PRIMARY-WALK-23. A walk may give up waiting keys. Up to the first of them it loses no stored key, and reports none out
// of turn. With law 9 that holds for each later step, so a report that ends before `end` is that of a stopped seek.
pub proof fn a_walk_that_gives_keys_up_is_sound_before_them(
    reverse: bool, stored: spec_fn(Seq<u8>) -> bool, before: Seek, after: Seek, end: Seq<u8>,
)
    requires
        sound(reverse, stored, before),
        after == (Seek { waiting: after.waiting, ..before }),
        after.waiting.subset_of(before.waiting),
        forall|key: Seq<u8>| #[trigger] before.waiting.contains(key) && leads(reverse, key, end) ==> after.waiting.contains(key),
    ensures sound(reverse, stored_before(reverse, stored, end), after),
{
    let near = stored_before(reverse, stored, end);
    assert forall|key: Seq<u8>| #[trigger] near(key) implies after.seen.contains(key) || left(after, key) by {
        assert(stored(key));
        assert(before.seen.contains(key) || left(before, key));
    }
    assert forall|a: Seq<u8>, b: Seq<u8>| #[trigger] after.seen.contains(a) && #[trigger] left(after, b)
        implies leads(reverse, a, b) by {
        assert(left(before, b));
    }
}

// LAW PRIMARY-WALK-24. A key whose row shows nothing ends a page where no unread page, live key or waiting key can come
// before it: `stored` are the keys whose rows show, and the seek has reported each one up to it.
pub proof fn a_key_that_shows_nothing_ends_a_page(
    reverse: bool, stored: spec_fn(Seq<u8>) -> bool, seek: Seek, end: Seq<u8>, key: Seq<u8>,
)
    requires
        sound(reverse, stored, seek), settles(reverse, end, bounds(seek.pages), seek.live),
        forall|waits: Seq<u8>| #[trigger] seek.waiting.contains(waits) ==> leads(reverse, end, waits),
        stored(key), !leads(reverse, end, key),
    ensures seek.seen.contains(key),
{
    if on_page(seek.pages, key) || seek.live.contains(key) {
        a_settled_candidate_leads(reverse, stored, seek, end, key);
    }
}

// LAW PRIMARY-WALK-25. The settled keys that stand next in the list of waiting keys resolve together: each is settled, and each
// comes before every key that is left. `Waiting::settled` counts them and `Waiting::take` takes them. No later step
// takes one back, since a settled key comes before all that an unread page or a live run holds (law 4).
pub proof fn the_next_settled_keys_resolve(
    reverse: bool, seek: Seek, waiting: Seq<Named>, count: int, tag: u8, batch: Set<Seq<u8>>,
)
    requires
        near_list::is_near(waiting, ahead(reverse)), 0 <= count <= waiting.len(),
        forall|i: int| 0 <= i < waiting.len() ==> (#[trigger] waiting[i]).0@ == seq![tag] + body_of(waiting[i].0@),
        forall|key: Seq<u8>| #[trigger] seek.waiting.contains(key) <==>
            exists|i: int| 0 <= i < waiting.len() && body_of((#[trigger] waiting[i]).0@) == key,
        forall|key: Seq<u8>| #[trigger] batch.contains(key) <==>
            exists|i: int| waiting.len() - count <= i < waiting.len() && body_of((#[trigger] waiting[i]).0@) == key,
        forall|i: int| waiting.len() - count <= i < waiting.len()
            ==> settles(reverse, body_of((#[trigger] waiting[i]).0@), bounds(seek.pages), seek.live),
    ensures resolves(reverse, seek, batch),
{
    assert forall|key: Seq<u8>, other: Seq<u8>| #[trigger] batch.contains(key) && #[trigger] seek.waiting.contains(other)
        && !batch.contains(other) implies leads(reverse, key, other) by {
        let i = choose|i: int| waiting.len() - count <= i < waiting.len() && body_of((#[trigger] waiting[i]).0@) == key;
        let j = choose|j: int| 0 <= j < waiting.len() && body_of((#[trigger] waiting[j]).0@) == other;
        assert(j < waiting.len() - count);
        assert(near_list::leads(ahead(reverse), waiting[i], waiting[j]));
        lex::shifted(seq![tag], key, other);
        lex::shifted(seq![tag], other, key);
        assert(key != other);
        if waiting[i].0@ == waiting[j].0@ { assert(body_of(waiting[i].0@) == body_of(waiting[j].0@)); }
    }
    assert forall|key: Seq<u8>| #[trigger] batch.contains(key)
        implies seek.waiting.contains(key) && settles(reverse, key, bounds(seek.pages), seek.live) by {
        let i = choose|i: int| waiting.len() - count <= i < waiting.len() && body_of((#[trigger] waiting[i]).0@) == key;
        assert(body_of(waiting[i].0@) == key);
    }
}

// LAW PRIMARY-WALK-26. The walk that production runs leaves no row out at a stop: a stored row that comes no later than one it
// gave was given too. `stands` holds after `RangeWalk::new` and is kept by every method.
pub proof fn a_stopped_walk_left_no_row_out<'k, I: Iterator<Item = LiveKey<'k>>>(
    walk: RangeWalk<'k, I>, t: Stored, last: [u8; 16], iid: [u8; 16],
)
    requires
        walk.stands(t), walk.given().contains(last), (t.stored)(iid),
        !comes(walk.reverse(), (t.key)(last), (t.key)(iid)),
    ensures walk.given().contains(iid),
{
    walk.a_stop_leaves_nothing_out(t, last, iid);
}

/// `out` are all rows that a walk gave, in the order in which it gave them: that of the walk, and each once.
pub open spec fn gave_in_all(t: Stored, reverse: bool, given: Set<[u8; 16]>, out: Seq<Named>) -> bool {
    &&& keyed(t, out)
    &&& forall|iid: [u8; 16]| #[trigger] given.contains(iid) <==> waits(out, iid)
    &&& forall|j: int, k: int| 0 <= j < k < out.len()
        ==> comes(reverse, (#[trigger] out[j]).0@, (#[trigger] out[k]).0@) && out[j].1 != out[k].1
}

// LAW PRIMARY-WALK-27. The batches of a walk, one after the other, are its rows in order, each once. Every method that gives
// rows out says `gave` of them, and the others leave `given` as it was.
pub proof fn the_batches_of_a_walk_are_one_answer(
    t: Stored, reverse: bool, before: Set<[u8; 16]>, after: Set<[u8; 16]>, out: Seq<Named>, more: Seq<Named>,
)
    requires gave_in_all(t, reverse, before, out), gave(t, reverse, before, after, more),
    ensures gave_in_all(t, reverse, after, out + more),
{
    let all = out + more;
    let n = out.len() as int;
    assert forall|i: int| 0 <= i < all.len() implies (t.key)((#[trigger] all[i]).1) == all[i].0@ by {
        if i < n { assert(all[i] == out[i]); } else { assert(all[i] == more[i - n]); }
    }
    assert forall|iid: [u8; 16]| #[trigger] after.contains(iid) <==> waits(all, iid) by {
        if waits(out, iid) {
            let i = choose|i: int| 0 <= i < out.len() && (#[trigger] out[i]).1 == iid;
            assert(all[i].1 == iid);
        }
        if waits(more, iid) {
            let i = choose|i: int| 0 <= i < more.len() && (#[trigger] more[i]).1 == iid;
            assert(all[n + i].1 == iid);
        }
        if waits(all, iid) {
            let i = choose|i: int| 0 <= i < all.len() && (#[trigger] all[i]).1 == iid;
            if i < n { assert(out[i].1 == iid); } else { assert(more[i - n].1 == iid); }
        }
    }
    assert forall|j: int, k: int| 0 <= j < k < all.len()
        implies comes(reverse, (#[trigger] all[j]).0@, (#[trigger] all[k]).0@) && all[j].1 != all[k].1 by {
        if k < n {
            assert(all[j] == out[j] && all[k] == out[k]);
        } else {
            assert(all[k] == more[k - n]);
            if j < n {
                assert(all[j] == out[j]);
                assert(waits(out, out[j].1));
                assert(before.contains(out[j].1));
            } else {
                assert(all[j] == more[j - n]);
            }
        }
        lex::order(all[j].0@, all[j].0@);
        assert((t.key)(all[j].1) == all[j].0@ && (t.key)(all[k].1) == all[k].0@);
    }
}

/// What the shell knows when `walk_step` answers `Drained`: no page is unread, the least live key was not taken though
/// there was room for it, and no candidate is settled.
pub open spec fn stands_drained(reverse: bool, seek: Seek) -> bool {
    &&& seek.pages.len() == 0
    &&& seek.live.len() > 0 ==> !settles(reverse, seek.live[0], bounds(seek.pages), Seq::empty())
    &&& forall|key: Seq<u8>| #[trigger] seek.waiting.contains(key) ==>
        exists|least: Seq<u8>| seek.waiting.contains(least) && !#[trigger] settles(reverse, least, bounds(seek.pages), seek.live)
}

// LAW PRIMARY-WALK-12. A drained seek has reported every stored key. This is the report `a_walk_misses_nothing` takes of
// each range the walk has left.
pub proof fn a_drained_seek_reports_its_range(
    reverse: bool, stored: spec_fn(Seq<u8>) -> bool, seek: Seek, key: Seq<u8>,
)
    requires sound(reverse, stored, seek), stands_drained(reverse, seek), stored(key),
    ensures seek.seen.contains(key),
{
    assert(bounds(seek.pages).len() == 0);
    if seek.live.len() > 0 {
        assert(settles(reverse, seek.live[0], bounds(seek.pages), Seq::empty()));
    }
    if seek.waiting.contains(key) {
        let least = choose|least: Seq<u8>| seek.waiting.contains(least)
            && !#[trigger] settles(reverse, least, bounds(seek.pages), seek.live);
        assert(settles(reverse, least, bounds(seek.pages), seek.live));
    }
}

/// A page the exact point route meets, with the row identities on it and the keys it holds.
pub ghost struct PointPage { pub bounds: Option<Range>, pub iids: Option<Range>, pub keys: Set<Seq<u8>> }

/// The page is passed over: its keys or its ids leave no room for the row. `page_choice::Looks::opens` passes over no other
/// one (PAGE-CHOICE-6).
pub open spec fn passed_over(page: PointPage, key: Seq<u8>, end: Seq<u8>, iid: Seq<u8>) -> bool {
    ||| (page.bounds matches Some(b) && !overlaps(b, key, end))
    ||| (page.iids matches Some(b) && (lex::before(iid, b.0) || lex::before(b.1, iid)))
}

// LAW PRIMARY-WALK-13. The exact point route gives the same report. `resolved` says that the history of `iid`, the one
// row identity of `key`, was read: the shell reads it when a live run names the key or a page is not passed over.
pub proof fn a_point_misses_nothing(
    key: Seq<u8>, end: Seq<u8>, iid: Seq<u8>, live: Set<Seq<u8>>, pages: Seq<PointPage>,
    stored: spec_fn(Seq<u8>) -> bool, resolved: bool, held: Seq<u8>,
)
    requires
        end == key.push(0u8),
        forall|k: Seq<u8>| #[trigger] stored(k) ==>
            live.contains(k) || exists|i: int| 0 <= i < pages.len() && (#[trigger] pages[i]).keys.contains(k),
        forall|i: int| 0 <= i < pages.len() && (#[trigger] pages[i]).keys.contains(key) ==>
            may_hold(pages[i].bounds, key)
            && (pages[i].iids matches Some(b) ==> !lex::before(iid, b.0) && !lex::before(b.1, iid)),
        live.contains(key) ==> resolved,
        forall|i: int| 0 <= i < pages.len() && (#[trigger] pages[i]).keys.contains(key)
            && !passed_over(pages[i], key, end, iid) ==> resolved,
        stored(held), holds((key, end), held),
    ensures held == key, resolved,
{
    crate::key_span::below_next(key, held);
    crate::key_span::below_next(key, key);
    lex::order(held, key);
    lex::order(key, key);
    if !live.contains(key) {
        let i = choose|i: int| 0 <= i < pages.len() && (#[trigger] pages[i]).keys.contains(key);
        if pages[i].bounds is Some {
            a_key_in_range_keeps_its_page(pages[i].bounds->Some_0, key, key, end);
        }
        assert(!passed_over(pages[i], key, end, iid));
    }
}

// LAW PRIMARY-WALK-14. Each comparison of an id with a constant is the key range production narrows to: `=` from the key
// to its end, `>` from its end, `>=` from the key, `<` below the key and `<=` below its end.
pub proof fn a_comparison_is_its_key_range(key: Seq<u8>, held: Seq<u8>)
    ensures
        (!lex::before(held, key) && lex::before(held, key.push(0u8))) == (held == key),
        !lex::before(held, key.push(0u8)) == lex::before(key, held),
        lex::before(held, key.push(0u8)) == !lex::before(key, held),
{
    crate::key_span::below_next(key, held);
    lex::order(held, key);
}

// LAW PRIMARY-WALK-15. The storage keys of one place order as its ids do. `front` is the place's part of the key.
pub proof fn keys_of_a_place_order_as_its_ids(front: Seq<u8>, a: Seq<u8>, b: Seq<u8>)
    ensures lex::before(front + a, front + b) == lex::before(a, b),
{
    lex::shifted(front, a, b);
}

// LAW PRIMARY-WALK-19. A condition on the id is the same condition on the storage key, for every row of the place. So the
// ranges `compared` and `begun` answer hold the key of each row whose id meets the condition, and of no other.
pub(crate) proof fn an_id_condition_is_its_key_condition(front: Seq<u8>, held: Seq<u8>, id: Seq<u8>, side: KeyIs)
    ensures
        side.meets(front + held, front + id) == side.meets(held, id),
        extends(front + held, front + id) == extends(held, id),
{
    keys_of_a_place_order_as_its_ids(front, held, id);
    keys_of_a_place_order_as_its_ids(front, id, held);
    let n = front.len() as int;
    let (p, q) = (front + held, front + id);
    if p == q {
        assert(held =~= p.skip(n));
        assert(id =~= q.skip(n));
    }
    if extends(p, q) {
        assert forall|k: int| 0 <= k < id.len() implies held[k] == id[k] by { assert(p[n + k] == q[n + k]); }
        assert(lex::shared(held, id, id.len() as int));
    }
    if extends(held, id) {
        assert forall|k: int| 0 <= k < q.len() implies p[k] == q[k] by {
            if k >= n { assert(held[k - n] == id[k - n]); }
        }
        assert(lex::shared(p, q, q.len() as int));
    }
}

/// One window of a unit's walk: the entries it reported, and the last of them unless the window came short.
pub ghost struct UnitWindow { pub seen: Set<Seq<u8>>, pub last: Option<Seq<u8>> }

pub open spec fn since(cursor: Option<Seq<u8>>, key: Seq<u8>) -> bool { cursor matches Some(at) ==> lex::before(at, key) }

pub open spec fn until(last: Option<Seq<u8>>, key: Seq<u8>) -> bool { last matches Some(at) ==> !lex::before(at, key) }

/// A window reports the stored entries of the range after its cursor and up to its last one, and no other.
pub open spec fn reports_window(
    range: Range, stored: spec_fn(Seq<u8>) -> bool, cursor: Option<Seq<u8>>, window: UnitWindow,
) -> bool {
    &&& forall|key: Seq<u8>| #[trigger] window.seen.contains(key)
        == (stored(key) && holds(range, key) && since(cursor, key) && until(window.last, key))
    &&& window.last matches Some(at) ==> window.seen.contains(at)
}

pub open spec fn cursor_of(start: Option<Seq<u8>>, windows: Seq<UnitWindow>, n: int) -> Option<Seq<u8>> {
    if n <= 0 { start } else { windows[n - 1].last }
}

/// The windows of a finished walk: each starts after the last entry of the one before, and only the final one has none.
pub open spec fn finished_walk(
    range: Range, stored: spec_fn(Seq<u8>) -> bool, start: Option<Seq<u8>>, windows: Seq<UnitWindow>,
) -> bool {
    &&& windows.len() > 0
    &&& forall|n: int| 0 <= n < windows.len() ==> reports_window(range, stored, cursor_of(start, windows, n), #[trigger] windows[n])
    &&& forall|n: int| 0 <= n < windows.len() ==> ((#[trigger] windows[n]).last is None) == (n == windows.len() - 1)
}

proof fn a_later_window_reports(
    range: Range, stored: spec_fn(Seq<u8>) -> bool, start: Option<Seq<u8>>, windows: Seq<UnitWindow>, from: int, key: Seq<u8>,
) -> (n: int)
    requires
        finished_walk(range, stored, start, windows), 0 <= from < windows.len(),
        stored(key), holds(range, key), since(cursor_of(start, windows, from), key),
    ensures from <= n < windows.len(), windows[n].seen.contains(key),
    decreases windows.len() - from,
{
    let window = windows[from];
    assert(reports_window(range, stored, cursor_of(start, windows, from), window));
    if until(window.last, key) {
        assert(window.seen.contains(key));
        from
    } else {
        assert(window.last is Some);
        assert(cursor_of(start, windows, from + 1) == window.last);
        a_later_window_reports(range, stored, start, windows, from + 1, key)
    }
}

// LAW PRIMARY-WALK-20. The walk of a unit's entries misses none: some window reports each stored entry after its cursor.
pub proof fn a_unit_walk_reports_every_entry(
    range: Range, stored: spec_fn(Seq<u8>) -> bool, start: Option<Seq<u8>>, windows: Seq<UnitWindow>, key: Seq<u8>,
) -> (n: int)
    requires finished_walk(range, stored, start, windows), stored(key), holds(range, key), since(start, key),
    ensures 0 <= n < windows.len(), windows[n].seen.contains(key),
{
    a_later_window_reports(range, stored, start, windows, 0, key)
}

proof fn last_entries_ascend(
    range: Range, stored: spec_fn(Seq<u8>) -> bool, start: Option<Seq<u8>>, windows: Seq<UnitWindow>, m: int, n: int,
)
    requires finished_walk(range, stored, start, windows), 0 <= m <= n < windows.len() - 1,
    ensures windows[m].last is Some, windows[n].last is Some, !lex::before(windows[n].last->Some_0, windows[m].last->Some_0),
    decreases n - m,
{
    assert(windows[m].last is Some && windows[n].last is Some);
    let (low, high) = (windows[m].last->Some_0, windows[n].last->Some_0);
    lex::order(low, high);
    if m < n {
        last_entries_ascend(range, stored, start, windows, m, n - 1);
        let mid = windows[n - 1].last->Some_0;
        assert(reports_window(range, stored, cursor_of(start, windows, n), windows[n]));
        assert(windows[n].seen.contains(high));
        assert(lex::before(mid, high));
        lex::trails(low, mid, high);
        lex::order(high, low);
    }
}

// LAW PRIMARY-WALK-21. And reports it once.
pub proof fn no_two_windows_report_an_entry(
    range: Range, stored: spec_fn(Seq<u8>) -> bool, start: Option<Seq<u8>>, windows: Seq<UnitWindow>, m: int, n: int, key: Seq<u8>,
)
    requires
        finished_walk(range, stored, start, windows), 0 <= m < n < windows.len(),
        windows[m].seen.contains(key), windows[n].seen.contains(key),
    ensures false,
{
    assert(reports_window(range, stored, cursor_of(start, windows, m), windows[m]));
    assert(reports_window(range, stored, cursor_of(start, windows, n), windows[n]));
    last_entries_ascend(range, stored, start, windows, m, n - 1);
    lex::trails(windows[m].last->Some_0, windows[n - 1].last->Some_0, key);
}

// LAW PRIMARY-WALK-22. An entry of the unit is in the unit's range and names its own row, and no entry is of two units.
pub proof fn an_entry_names_one_unit_and_its_row(digest: Seq<u8>, other: Seq<u8>, key: Seq<u8>)
    requires digest.len() == 32, other.len() == 32,
    ensures
        extends(digest + key, digest),
        (digest + key).skip(32) == key,
        extends(digest + key, other) ==> other == digest,
{
    let entry = digest + key;
    assert forall|i: int| 0 <= i < 32 implies entry[i] == digest[i] by {}
    assert(lex::shared(entry, digest, 32));
    assert(entry.skip(32) =~= key);
    if extends(entry, other) {
        assert forall|i: int| 0 <= i < 32 implies other[i] == digest[i] by { assert(entry[i] == other[i]); }
        assert(other =~= digest);
    }
}

// LAW PRIMARY-WALK-16. A page without a continuation is the last: its walk observed every stored key of its selection.
// `end` and `keys_left` are the verdicts of `key_walk::window_end` and `key_walk::leaves_keys`.
pub(crate) proof fn a_page_without_a_continuation_is_the_last(
    ranges: Seq<Range>, stored: spec_fn(Seq<u8>) -> bool, observed: spec_fn(Seq<u8>) -> bool,
    next: int, end: WindowEnd, keys_left: bool,
)
    requires
        0 <= next <= ranges.len(), keys_left == (next < ranges.len()),
        end is Exhausted ==> !keys_left,
        end is Exhausted,
        forall|n: int, key: Seq<u8>| 0 <= n < next && stored(key) && #[trigger] holds(ranges[n], key) ==> observed(key),
    ensures
        forall|n: int, key: Seq<u8>| 0 <= n < ranges.len() && stored(key) && #[trigger] holds(ranges[n], key) ==> observed(key),
{}

/// The keys a page answers for: those of its ranges, up to the last key it reported unless the walk finished.
pub open spec fn answers_for(reverse: bool, ranges: Seq<Range>, done: int, frontier: Seq<u8>, key: Seq<u8>) -> bool {
    &&& exists|n: int| 0 <= n < ranges.len() && #[trigger] holds(ranges[n], key)
    &&& done == ranges.len() || !leads(reverse, frontier, key)
}

// LAW PRIMARY-WALK-17. `a_walk_misses_nothing` as the page says it: the keys reported are the stored keys the page answers
// for. A source reports only keys of the range it seeks, and the last key reported is no later than the frontier.
pub proof fn a_page_reports_its_keys(
    reverse: bool, ranges: Seq<Range>, stored: spec_fn(Seq<u8>) -> bool, observed: spec_fn(Seq<u8>) -> bool,
    done: int, at: int, frontier: Seq<u8>,
)
    requires
        forall|n: int| 0 <= n < ranges.len() - 1 ==> #[trigger] next_apart(reverse, ranges, n),
        forall|n: int| 0 <= n < ranges.len() ==> nonempty(#[trigger] ranges[n]),
        0 <= at <= done <= ranges.len(), at < ranges.len(), holds(ranges[at], frontier),
        forall|n: int, key: Seq<u8>| 0 <= n < done && stored(key) && #[trigger] holds(ranges[n], key) ==> observed(key),
        done < ranges.len() ==> forall|key: Seq<u8>|
            stored(key) && #[trigger] holds(ranges[done], key) && !leads(reverse, frontier, key) ==> observed(key),
        forall|key: Seq<u8>| #[trigger] observed(key) ==> answers_for(reverse, ranges, done, frontier, key),
    ensures
        reports_only(|key: Seq<u8>| answers_for(reverse, ranges, done, frontier, key), observed),
        reports_every(|key: Seq<u8>| answers_for(reverse, ranges, done, frontier, key), stored, observed),
{
    a_walk_misses_nothing(reverse, ranges, stored, observed, done, at, frontier);
    assert forall|key: Seq<u8>| answers_for(reverse, ranges, done, frontier, key) && #[trigger] stored(key) implies observed(key) by {
        let n = choose|n: int| 0 <= n < ranges.len() && #[trigger] holds(ranges[n], key);
        assert(holds(ranges[n], key));
    }
}

// LAW PRIMARY-WALK-18. `a_point_misses_nothing` as the page says it, for the page of one key.
pub proof fn a_point_page_reports_its_key(
    key: Seq<u8>, end: Seq<u8>, iid: Seq<u8>, live: Set<Seq<u8>>, pages: Seq<PointPage>,
    stored: spec_fn(Seq<u8>) -> bool, resolved: bool,
)
    requires
        end == key.push(0u8), holds((key, end), key),
        forall|k: Seq<u8>| #[trigger] stored(k) ==>
            live.contains(k) || exists|i: int| 0 <= i < pages.len() && (#[trigger] pages[i]).keys.contains(k),
        forall|i: int| 0 <= i < pages.len() && (#[trigger] pages[i]).keys.contains(key) ==>
            may_hold(pages[i].bounds, key)
            && (pages[i].iids matches Some(b) ==> !lex::before(iid, b.0) && !lex::before(b.1, iid)),
        live.contains(key) ==> resolved,
        forall|i: int| 0 <= i < pages.len() && (#[trigger] pages[i]).keys.contains(key)
            && !passed_over(pages[i], key, end, iid) ==> resolved,
    ensures
        reports_only(|held: Seq<u8>| holds((key, end), held), |held: Seq<u8>| held == key && resolved),
        reports_every(|held: Seq<u8>| holds((key, end), held), stored, |held: Seq<u8>| held == key && resolved),
{
    assert forall|held: Seq<u8>| holds((key, end), held) && #[trigger] stored(held) implies held == key && resolved by {
        a_point_misses_nothing(key, end, iid, live, pages, stored, resolved, held);
    }
}

}
