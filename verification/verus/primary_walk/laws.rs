use crate::key_bound::{encloses, trailing_page_holds_later_keys, trails};
use crate::key_walk::{after_row, apart, holds, leads, owed};
use crate::lex;
use crate::primary_order::{Coordinate, precedes_in};
use vstd::prelude::*;

verus! {

pub type Range = (Seq<u8>, Seq<u8>);

/// `low < mid <= high`.
proof fn past(low: Seq<u8>, mid: Seq<u8>, high: Seq<u8>)
    requires lex::before(low, mid), !lex::before(high, mid),
    ensures lex::before(low, high),
{
    lex::order(high, mid);
    if high != mid { lex::transitive(low, mid, high); }
}

/// `low <= mid < high`.
proof fn under(low: Seq<u8>, mid: Seq<u8>, high: Seq<u8>)
    requires !lex::before(mid, low), lex::before(mid, high),
    ensures lex::before(low, high),
{
    lex::order(low, mid);
    if low != mid { lex::transitive(low, mid, high); }
}

// LAW PRIMARY-WALK-1. The walk meets every key of a range before any key of a range apart from it.
pub proof fn ranges_apart_order_their_keys(reverse: bool, first: Range, second: Range, a: Seq<u8>, b: Seq<u8>)
    requires apart(reverse, first, second), holds(first, a), holds(second, b),
    ensures leads(reverse, a, b),
{
    if reverse {
        past(b, second.1, first.0);
        past(b, first.0, a);
    } else {
        past(a, first.1, second.0);
        past(a, second.0, b);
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
        under(low, middle.0, middle.1);
        past(low, middle.1, high);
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
            under(page.1, first.1, crate::key_bound::cut(key));
        } else {
            past(crate::key_bound::cut(key), first.0, page.0);
        }
        trailing_page_holds_later_keys(reverse, key, page, held);
    }
    assert forall|i: int| 0 <= i < live.len() implies leads(reverse, key, #[trigger] live[i]) by {
        if reverse { under(live[i], live[0], key); } else { past(key, live[0], live[i]); }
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

}
