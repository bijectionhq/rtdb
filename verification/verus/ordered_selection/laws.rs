use crate::lex;
use crate::field::{Key, row_code};
use crate::keys::suffixes_are_one_or_apart;
use crate::bound::within;
use crate::observed::{OrderedRun, fixed, held, observed};
use crate::page::{after, entry, resumes, row_follows, stops_at_allowance, stops_short, through};
use crate::production::{Head, Position, Rank, advance, least, no_later, ordered_from, ordered_position, page_order, page_order_is_lawful, position_before,
    position_order, rank, rank_before, rank_no_later, rank_order, succeeded};
use crate::algebra::heap;
use vstd::prelude::*;

verus! {

pub open spec fn sorted(reverse: bool, ranks: Seq<Rank>) -> bool {
    forall|i: int, j: int| 0 <= i <= j < ranks.len() ==> rank_no_later(reverse, #[trigger] ranks[i], #[trigger] ranks[j])
}

// LAW READ-ORDER-1-COMPARATOR-DECIDES. Two ranges never tie, so the heap's shape decides nothing.
pub proof fn distinct_ranges_are_strictly_ordered(reverse: bool, a: Head<'_>, b: Head<'_>)
    requires a.2 != b.2,
    ensures rank_before(reverse, rank(a), rank(b)) != rank_before(reverse, rank(b), rank(a)),
{
    rank_order(reverse, rank(a), rank(b));
    position_order(reverse, rank(a).0, rank(b).0);
    lex::order(a.0@, b.0@);
    lex::order(a.1@, b.1@);
}

// LAW READ-ORDER-2-ARRIVAL. The same heads in any two arrangements emit the same rank next.
pub proof fn arrival_order_changes_no_selection<'a>(reverse: bool, a: Seq<Head<'a>>, b: Seq<Head<'a>>)
    requires
        a.len() > 0, b.len() > 0, a.to_multiset() =~= b.to_multiset(),
        ordered_from(reverse, a, 0), ordered_from(reverse, b, 0),
    ensures rank(a[0]) == rank(b[0]),
{
    let order = page_order(reverse);
    page_order_is_lawful(reverse);
    heap::root_is_least(order, a);
    heap::root_is_least(order, b);
    heap::least_survives(order, a[0], a, b);
    heap::least_survives(order, b[0], b, a);
    assert(heap::no_later(order, a[0], b[0]) && heap::no_later(order, b[0], a[0]));
    assert(no_later(reverse, a[0], b[0]) && no_later(reverse, b[0], a[0]));
    rank_order(reverse, rank(a[0]), rank(b[0]));
}

// LAW READ-ORDER-3-CANONICAL. One admitted input has one ordered output.
pub proof fn one_input_has_one_order(reverse: bool, a: Seq<Rank>, b: Seq<Rank>)
    requires sorted(reverse, a), sorted(reverse, b), a.to_multiset() =~= b.to_multiset(),
    ensures a == b,
    decreases a.len(),
{
    a.to_multiset_ensures();
    b.to_multiset_ensures();
    assert(a.len() == b.len());
    if a.len() == 0 {
        assert(a =~= b);
    } else {
        assert(a.contains(a[0]) && b.contains(b[0]));
        assert(b.to_multiset().count(a[0]) > 0 && a.to_multiset().count(b[0]) > 0);
        assert(b.contains(a[0]) && a.contains(b[0]));
        let in_b = choose|i: int| 0 <= i < b.len() && b[i] == a[0];
        let in_a = choose|i: int| 0 <= i < a.len() && a[i] == b[0];
        assert(rank_no_later(reverse, b[0], b[in_b]) && rank_no_later(reverse, a[0], a[in_a]));
        rank_order(reverse, a[0], b[0]);
        assert(a.remove(0).to_multiset() =~= b.remove(0).to_multiset());
        assert forall|i: int, j: int| 0 <= i <= j < a.remove(0).len()
            implies rank_no_later(reverse, #[trigger] a.remove(0)[i], #[trigger] a.remove(0)[j]) by {
            assert(rank_no_later(reverse, a[i + 1], a[j + 1]));
        }
        assert forall|i: int, j: int| 0 <= i <= j < b.remove(0).len()
            implies rank_no_later(reverse, #[trigger] b.remove(0)[i], #[trigger] b.remove(0)[j]) by {
            assert(rank_no_later(reverse, b[i + 1], b[j + 1]));
        }
        one_input_has_one_order(reverse, a.remove(0), b.remove(0));
        assert(a =~= seq![a[0]] + a.remove(0));
        assert(b =~= seq![b[0]] + b.remove(0));
    }
}

// LAW READ-ORDER-4-EMISSION. Each step emits one admitted head and never one that precedes the last.
pub fn consecutive_emissions_are_ordered<'a>(
    reverse: bool, heads: &mut Vec<Head<'a>>, next: Option<&'a [u8]>, after: Option<&'a [u8]>,
)
    requires old(heads)@.len() > 0, ordered_from(reverse, old(heads)@, 0),
{
    let ghost original = heads@;
    let first = advance(reverse, heads, next);
    if let Some(first) = first {
        assert(first == original[0]);
        assert(heads@.to_multiset() =~= succeeded(original, next));
        if heads.len() > 0 {
            let ghost middle = heads@;
            let second = advance(reverse, heads, after);
            if let Some(second) = second {
                assert(second == middle[0]);
                assert(least(reverse, first, middle));
                assert(no_later(reverse, first, second));
            }
        }
    }
}

// LAW READ-ORDER-5-DIRECTION. Reversing a page reverses its suffixes and keeps its places ascending.
pub fn places_ascend_in_both_directions(reverse: bool, suffix: &[u8], place: &[u8], later: &[u8])
    requires lex::before(place@, later@),
{
    let order = ordered_position(reverse, suffix, place, suffix, later);
    assert(order == std::cmp::Ordering::Less);
}

pub fn suffixes_follow_the_direction(low: &[u8], high: &[u8], place: &[u8], other: &[u8])
    requires lex::before(low@, high@),
{
    proof { lex::order(low@, high@); lex::order(high@, low@); }
    let forward = ordered_position(false, low, place, high, other);
    let reverse = ordered_position(true, low, place, high, other);
    assert(forward == std::cmp::Ordering::Less && reverse == std::cmp::Ordering::Greater);
}

// LAW READ-ORDER-6-TIES. Slices of one row at one suffix tie, whichever section holds them.
// The shell drains a tie into one candidate, so a limit cannot fall inside it.
pub fn one_row_in_two_ranges_ties(reverse: bool, suffix: &[u8], place: &[u8])
{
    proof { lex::order(suffix@, suffix@); lex::order(place@, place@); }
    let order = ordered_position(reverse, suffix, place, suffix, place);
    assert(order == std::cmp::Ordering::Equal);
}


/// One delivered row: the position of its candidate and its valid start.
pub type Slice = (Position, int);

/// Where a page stopped: after one delivered slice, or after a whole examined candidate.
pub enum Cursor {
    Row(Slice),
    Candidate(Position),
}

pub open spec fn slice_before(reverse: bool, a: Slice, b: Slice) -> bool {
    position_before(reverse, a.0, b.0) || (a.0 == b.0 && a.1 < b.1)
}

/// Whether the resumed page still delivers a slice: the row test beside the range test.
pub open spec fn delivers(reverse: bool, cursor: Cursor, slice: Slice) -> bool {
    match cursor {
        Cursor::Row(last) => slice_before(reverse, last, slice),
        Cursor::Candidate(last) => position_before(reverse, last, slice.0),
    }
}

/// Whether the resumed ranges still hold a candidate. A row cursor keeps its own row.
pub open spec fn holds(reverse: bool, cursor: Cursor, at: Position) -> bool {
    match cursor {
        Cursor::Row(last) => resumes(reverse, (last.0.0, Some(last.0.1)), true, at.0, at.1),
        Cursor::Candidate(last) => resumes(reverse, (last.0, Some(last.1)), false, at.0, at.1),
    }
}

pub open spec fn candidates_after(reverse: bool, candidates: Seq<Position>, cursor: Cursor) -> Seq<Position>
    decreases candidates.len(),
{
    if candidates.len() == 0 {
        candidates
    } else {
        let rest = candidates_after(reverse, candidates.drop_first(), cursor);
        if holds(reverse, cursor, candidates[0]) { seq![candidates[0]] + rest } else { rest }
    }
}

pub open spec fn slices_after(reverse: bool, slices: Seq<Slice>, cursor: Cursor) -> Seq<Slice>
    decreases slices.len(),
{
    if slices.len() == 0 {
        slices
    } else {
        let rest = slices_after(reverse, slices.drop_first(), cursor);
        if delivers(reverse, cursor, slices[0]) { seq![slices[0]] + rest } else { rest }
    }
}

pub open spec fn tagged(at: Position, starts: Seq<int>) -> Seq<Slice> { Seq::new(starts.len(), |i: int| (at, starts[i])) }

/// The rows of a read: each candidate hydrated in page order. `hydrate` is what a point read at the cut returns
/// for a candidate, after visibility, expiry, masks and the row filter. It may be empty.
pub open spec fn hydrated(candidates: Seq<Position>, hydrate: spec_fn(Position) -> Seq<int>) -> Seq<Slice>
    decreases candidates.len(),
{
    if candidates.len() == 0 {
        Seq::empty()
    } else {
        tagged(candidates[0], hydrate(candidates[0])) + hydrated(candidates.drop_first(), hydrate)
    }
}

/// What the page after `cursor` would read unbounded: it hydrates only the candidates its ranges hold.
pub open spec fn resumed(
    reverse: bool, candidates: Seq<Position>, hydrate: spec_fn(Position) -> Seq<int>, from: Option<Cursor>,
) -> Seq<Slice> {
    match from {
        None => hydrated(candidates, hydrate),
        Some(cursor) => slices_after(reverse, hydrated(candidates_after(reverse, candidates, cursor), hydrate), cursor),
    }
}

pub open spec fn strict_slices(reverse: bool, slices: Seq<Slice>) -> bool {
    forall|i: int, j: int| 0 <= i < j < slices.len() ==> slice_before(reverse, #[trigger] slices[i], #[trigger] slices[j])
}

pub open spec fn strict_positions(reverse: bool, candidates: Seq<Position>) -> bool {
    forall|i: int, j: int| 0 <= i < j < candidates.len() ==> position_before(reverse, #[trigger] candidates[i], #[trigger] candidates[j])
}

pub open spec fn ascending(starts: Seq<int>) -> bool {
    forall|i: int, j: int| 0 <= i < j < starts.len() ==> #[trigger] starts[i] < #[trigger] starts[j]
}

/// `cursor` separates the first `k` rows from the others.
pub open spec fn separates(reverse: bool, whole: Seq<Slice>, k: int, from: Option<Cursor>) -> bool {
    match from {
        None => k == 0,
        Some(cursor) => 0 <= k <= whole.len()
            && forall|i: int| 0 <= i < whole.len() ==> delivers(reverse, cursor, #[trigger] whole[i]) == (k <= i),
    }
}

/// The rows of a chain of pages. Each stop is the number of rows its page delivers and the cursor it returns.
/// The last page returns no cursor and delivers what remains.
pub open spec fn pages(
    reverse: bool, candidates: Seq<Position>, hydrate: spec_fn(Position) -> Seq<int>, from: Option<Cursor>, stops: Seq<(int, Cursor)>,
) -> Seq<Slice>
    decreases stops.len(),
{
    let rest = resumed(reverse, candidates, hydrate, from);
    if stops.len() == 0 {
        rest
    } else {
        rest.take(stops[0].0) + pages(reverse, candidates, hydrate, Some(stops[0].1), stops.drop_first())
    }
}

pub open spec fn honest(reverse: bool, whole: Seq<Slice>, k: int, stops: Seq<(int, Cursor)>) -> bool
    decreases stops.len(),
{
    stops.len() == 0 || (stops[0].0 >= 0 && k + stops[0].0 <= whole.len()
        && separates(reverse, whole, k + stops[0].0, Some(stops[0].1))
        && honest(reverse, whole, k + stops[0].0, stops.drop_first()))
}

proof fn slices_after_joins(reverse: bool, a: Seq<Slice>, b: Seq<Slice>, cursor: Cursor)
    ensures slices_after(reverse, a + b, cursor) == slices_after(reverse, a, cursor) + slices_after(reverse, b, cursor),
    decreases a.len(),
{
    let joined = slices_after(reverse, a, cursor) + slices_after(reverse, b, cursor);
    if a.len() == 0 {
        assert(a + b =~= b);
        assert(joined =~= slices_after(reverse, b, cursor));
    } else {
        assert((a + b)[0] == a[0]);
        assert((a + b).drop_first() =~= a.drop_first() + b);
        slices_after_joins(reverse, a.drop_first(), b, cursor);
        assert(slices_after(reverse, a + b, cursor) =~= joined);
    }
}

proof fn undelivered_slices_vanish(reverse: bool, slices: Seq<Slice>, cursor: Cursor)
    requires forall|i: int| 0 <= i < slices.len() ==> !delivers(reverse, cursor, #[trigger] slices[i]),
    ensures slices_after(reverse, slices, cursor).len() == 0,
    decreases slices.len(),
{
    if slices.len() > 0 {
        assert(!delivers(reverse, cursor, slices[0]));
        assert forall|i: int| 0 <= i < slices.drop_first().len()
            implies !delivers(reverse, cursor, #[trigger] slices.drop_first()[i]) by {
            assert(slices.drop_first()[i] == slices[i + 1]);
        }
        undelivered_slices_vanish(reverse, slices.drop_first(), cursor);
    }
}

proof fn separation_skips(reverse: bool, slices: Seq<Slice>, k: int, cursor: Cursor)
    requires separates(reverse, slices, k, Some(cursor)),
    ensures slices_after(reverse, slices, cursor) == slices.skip(k),
    decreases slices.len(),
{
    if slices.len() == 0 {
        assert(slices_after(reverse, slices, cursor) =~= slices.skip(k));
    } else {
        let rest = slices.drop_first();
        let next = if k == 0 { 0 } else { k - 1 };
        assert(delivers(reverse, cursor, slices[0]) == (k <= 0));
        assert forall|i: int| 0 <= i < rest.len() implies delivers(reverse, cursor, #[trigger] rest[i]) == (next <= i) by {
            assert(rest[i] == slices[i + 1]);
        }
        separation_skips(reverse, rest, next, cursor);
        if k == 0 {
            assert(seq![slices[0]] + rest.skip(0) =~= slices.skip(0));
        } else {
            assert(rest.skip(k - 1) =~= slices.skip(k));
        }
    }
}

proof fn later_candidates_hydrate_later(
    reverse: bool, first: Position, candidates: Seq<Position>, hydrate: spec_fn(Position) -> Seq<int>,
)
    requires forall|i: int| 0 <= i < candidates.len() ==> position_before(reverse, first, #[trigger] candidates[i]),
    ensures forall|i: int| 0 <= i < hydrated(candidates, hydrate).len()
        ==> position_before(reverse, first, (#[trigger] hydrated(candidates, hydrate)[i]).0),
    decreases candidates.len(),
{
    if candidates.len() > 0 {
        let own = tagged(candidates[0], hydrate(candidates[0]));
        let rest = candidates.drop_first();
        assert forall|i: int| 0 <= i < rest.len() implies position_before(reverse, first, #[trigger] rest[i]) by {
            assert(rest[i] == candidates[i + 1]);
        }
        later_candidates_hydrate_later(reverse, first, rest, hydrate);
        assert forall|i: int| 0 <= i < hydrated(candidates, hydrate).len()
            implies position_before(reverse, first, (#[trigger] hydrated(candidates, hydrate)[i]).0) by {
            if i < own.len() {
                assert(hydrated(candidates, hydrate)[i] == own[i]);
                assert(position_before(reverse, first, candidates[0]));
            } else {
                assert(hydrated(candidates, hydrate)[i] == hydrated(rest, hydrate)[i - own.len()]);
            }
        }
    }
}

// LAW READ-PAGE-1-ONCE. Distinct candidates with distinct ascending slices give every row one place in the read.
pub proof fn rows_have_one_order(reverse: bool, candidates: Seq<Position>, hydrate: spec_fn(Position) -> Seq<int>)
    requires
        strict_positions(reverse, candidates),
        forall|at: Position| ascending(#[trigger] hydrate(at)),
    ensures
        strict_slices(reverse, hydrated(candidates, hydrate)),
        hydrated(candidates, hydrate).no_duplicates(),
    decreases candidates.len(),
{
    let whole = hydrated(candidates, hydrate);
    if candidates.len() > 0 {
        let first = candidates[0];
        let own = tagged(first, hydrate(first));
        let rest = candidates.drop_first();
        let others = hydrated(rest, hydrate);
        assert forall|i: int, j: int| 0 <= i < j < rest.len()
            implies position_before(reverse, #[trigger] rest[i], #[trigger] rest[j]) by {
            assert(rest[i] == candidates[i + 1] && rest[j] == candidates[j + 1]);
        }
        rows_have_one_order(reverse, rest, hydrate);
        assert forall|i: int| 0 <= i < rest.len() implies position_before(reverse, first, #[trigger] rest[i]) by {
            assert(rest[i] == candidates[i + 1]);
        }
        later_candidates_hydrate_later(reverse, first, rest, hydrate);
        assert(ascending(hydrate(first)));
        assert forall|i: int, j: int| 0 <= i < j < whole.len()
            implies slice_before(reverse, #[trigger] whole[i], #[trigger] whole[j]) by {
            if j < own.len() {
                assert(whole[i] == own[i] && whole[j] == own[j]);
                assert(hydrate(first)[i] < hydrate(first)[j]);
            } else if i < own.len() {
                assert(whole[i] == own[i] && whole[j] == others[j - own.len()]);
            } else {
                assert(whole[i] == others[i - own.len()] && whole[j] == others[j - own.len()]);
            }
        }
    }
    assert forall|i: int, j: int| 0 <= i < whole.len() && 0 <= j < whole.len() && i != j implies whole[i] != whole[j] by {
        let (a, b) = if i < j { (i, j) } else { (j, i) };
        assert(slice_before(reverse, whole[a], whole[b]));
        position_order(reverse, whole[a].0, whole[b].0);
    }
}

// LAW READ-PAGE-2-HYDRATION. Hydrating only the candidates a continuation's ranges hold loses no row after its cursor.
pub proof fn clipped_hydration_keeps_every_later_row(
    reverse: bool, candidates: Seq<Position>, hydrate: spec_fn(Position) -> Seq<int>, cursor: Cursor,
)
    ensures
        slices_after(reverse, hydrated(candidates_after(reverse, candidates, cursor), hydrate), cursor)
            == slices_after(reverse, hydrated(candidates, hydrate), cursor),
    decreases candidates.len(),
{
    if candidates.len() > 0 {
        let first = candidates[0];
        let own = tagged(first, hydrate(first));
        let rest = candidates.drop_first();
        let kept = candidates_after(reverse, rest, cursor);
        clipped_hydration_keeps_every_later_row(reverse, rest, hydrate, cursor);
        slices_after_joins(reverse, own, hydrated(rest, hydrate), cursor);
        if holds(reverse, cursor, first) {
            assert((seq![first] + kept).drop_first() =~= kept);
            slices_after_joins(reverse, own, hydrated(kept, hydrate), cursor);
        } else {
            assert forall|i: int| 0 <= i < own.len() implies !delivers(reverse, cursor, #[trigger] own[i]) by {}
            undelivered_slices_vanish(reverse, own, cursor);
            assert(slices_after(reverse, own, cursor) + slices_after(reverse, hydrated(rest, hydrate), cursor)
                =~= slices_after(reverse, hydrated(rest, hydrate), cursor));
        }
    }
}

/// The cursor of the last delivered row separates what was delivered from what remains, even inside one row's slices.
pub proof fn last_row_separates(reverse: bool, whole: Seq<Slice>, k: int)
    requires strict_slices(reverse, whole), 0 < k <= whole.len(),
    ensures separates(reverse, whole, k, Some(Cursor::Row(whole[k - 1]))),
{
    let last = whole[k - 1];
    assert forall|i: int| 0 <= i < whole.len()
        implies delivers(reverse, Cursor::Row(last), #[trigger] whole[i]) == (k <= i) by {
        position_order(reverse, last.0, whole[i].0);
        if i < k - 1 { assert(slice_before(reverse, whole[i], last)); }
        if i > k - 1 { assert(slice_before(reverse, last, whole[i])); }
    }
}

/// The last examined candidate separates the rows of the candidates up to it from the others, though it may have none.
pub proof fn last_candidate_separates(
    reverse: bool, candidates: Seq<Position>, hydrate: spec_fn(Position) -> Seq<int>, m: int,
)
    requires strict_positions(reverse, candidates), 0 < m <= candidates.len(),
    ensures separates(reverse, hydrated(candidates, hydrate), hydrated(candidates.take(m), hydrate).len() as int,
        Some(Cursor::Candidate(candidates[m - 1]))),
    decreases m,
{
    let last = candidates[m - 1];
    let first = candidates[0];
    let own = tagged(first, hydrate(first));
    let rest = candidates.drop_first();
    let whole = hydrated(candidates, hydrate);
    let k = hydrated(candidates.take(m), hydrate).len() as int;
    assert(candidates.take(m).drop_first() =~= rest.take(m - 1));
    assert forall|i: int, j: int| 0 <= i < j < rest.len()
        implies position_before(reverse, #[trigger] rest[i], #[trigger] rest[j]) by {
        assert(rest[i] == candidates[i + 1] && rest[j] == candidates[j + 1]);
    }
    position_order(reverse, first, last);
    if m == 1 {
        assert(hydrated(rest.take(0), hydrate).len() == 0);
        assert forall|i: int| 0 <= i < rest.len() implies position_before(reverse, last, #[trigger] rest[i]) by {
            assert(rest[i] == candidates[i + 1]);
        }
        later_candidates_hydrate_later(reverse, last, rest, hydrate);
    } else {
        assert(rest[m - 2] == last);
        assert(position_before(reverse, first, last));
        last_candidate_separates(reverse, rest, hydrate, m - 1);
    }
    assert forall|i: int| 0 <= i < whole.len()
        implies delivers(reverse, Cursor::Candidate(last), #[trigger] whole[i]) == (k <= i) by {
        if i < own.len() {
            assert(whole[i] == own[i]);
        } else {
            assert(whole[i] == hydrated(rest, hydrate)[i - own.len()]);
        }
    }
}

// LAW READ-PAGE-3-CONTINUATION. A page followed by its continuation is one unbounded read at the cut.
pub proof fn a_page_and_its_continuation_are_one_read(
    reverse: bool, candidates: Seq<Position>, hydrate: spec_fn(Position) -> Seq<int>, k: int, from: Option<Cursor>,
)
    requires separates(reverse, hydrated(candidates, hydrate), k, from),
    ensures
        resumed(reverse, candidates, hydrate, from) == hydrated(candidates, hydrate).skip(k),
        hydrated(candidates, hydrate).take(k) + resumed(reverse, candidates, hydrate, from) == hydrated(candidates, hydrate),
{
    let whole = hydrated(candidates, hydrate);
    if let Some(cursor) = from {
        clipped_hydration_keeps_every_later_row(reverse, candidates, hydrate, cursor);
        separation_skips(reverse, whole, k, cursor);
    } else {
        assert(whole.skip(0) =~= whole);
    }
    assert(whole.take(k) + whole.skip(k) =~= whole);
}

// LAW READ-PAGE-4-CHAIN. Any chain of row and candidate stops delivers the unbounded read.
// With READ-PAGE-1 it delivers each row once.
pub proof fn every_chain_of_pages_is_one_read(
    reverse: bool, candidates: Seq<Position>, hydrate: spec_fn(Position) -> Seq<int>, k: int, from: Option<Cursor>,
    stops: Seq<(int, Cursor)>,
)
    requires
        separates(reverse, hydrated(candidates, hydrate), k, from),
        honest(reverse, hydrated(candidates, hydrate), k, stops),
    ensures pages(reverse, candidates, hydrate, from, stops) == hydrated(candidates, hydrate).skip(k),
    decreases stops.len(),
{
    let whole = hydrated(candidates, hydrate);
    a_page_and_its_continuation_are_one_read(reverse, candidates, hydrate, k, from);
    if stops.len() > 0 {
        let n = stops[0].0;
        every_chain_of_pages_is_one_read(reverse, candidates, hydrate, k + n, Some(stops[0].1), stops.drop_first());
        assert(whole.skip(k).take(n) + whole.skip(k + n) =~= whole.skip(k));
    }
}

// LAW READ-PAGE-5-PRODUCTION-RANGES. The ranges production clips for a continuation hold the candidates the law keeps.
pub fn production_resumes_the_candidates_the_law_keeps(
    range: (Vec<u8>, Vec<u8>), prefix: &[u8], place: &[u8], reverse: bool, last: (&[u8], &[u8]), within_row: bool,
    Ghost(row): Ghost<(Seq<Key>, Seq<u8>)>, Ghost(stop): Ghost<(Seq<Key>, Seq<u8>)>, Ghost(tail): Ghost<Seq<u8>>, Ghost(start): Ghost<int>,
)
    requires row.0.len() == stop.0.len(), last.0@ == row_code(stop.0, stop.1),
{
    let ghost suffix = row_code(row.0, row.1);
    proof { suffixes_are_one_or_apart(row.0, row.1, stop.0, stop.1); }
    let ghost planned = range;
    let ghost at = (last.0@, last.1@);
    let ghost cursor = if within_row { Cursor::Row((at, start)) } else { Cursor::Candidate(at) };
    let kept = after(range, prefix, place, reverse, (last.0, Some(last.1)), within_row);
    assert(within(kept, entry(prefix@, suffix, tail))
        == (within(planned, entry(prefix@, suffix, tail)) && holds(reverse, cursor, (suffix, place@))));
}

// LAW READ-PAGE-6-PARTITION. A page's footprint and its exclusive continuation split each range with no gap or overlap.
pub fn observed_and_remaining_ranges_partition(
    range: (Vec<u8>, Vec<u8>), again: (Vec<u8>, Vec<u8>), prefix: &[u8], place: &[u8], reverse: bool, last: (&[u8], &[u8]),
    Ghost(row): Ghost<(Seq<Key>, Seq<u8>)>, Ghost(stop): Ghost<(Seq<Key>, Seq<u8>)>, Ghost(tail): Ghost<Seq<u8>>,
)
    requires
        range.0@ == again.0@, range.1@ == again.1@,
        row.0.len() == stop.0.len(), last.0@ == row_code(stop.0, stop.1),
{
    let ghost suffix = row_code(row.0, row.1);
    proof { suffixes_are_one_or_apart(row.0, row.1, stop.0, stop.1); }
    let ghost planned = range;
    let observed = through(range, prefix, place, reverse, last);
    let remaining = after(again, prefix, place, reverse, (last.0, Some(last.1)), false);
    let ghost key = entry(prefix@, suffix, tail);
    assert(within(planned, key) == (within(observed, key) || within(remaining, key)));
    assert(!(within(observed, key) && within(remaining, key)));
}

// LAW READ-PAGE-7-END. A page that spends its allowance without a continuation leaves nothing pending.
pub fn an_exact_allowance_ends_only_a_drained_read(work: usize, pending: usize) {
    let short = stops_short(work, work, pending);
    assert(!short ==> pending == 0);
}

// LAW READ-PAGE-8-SLICE. The row test delivers exactly the slices after the cursor's, inside its row and beyond it.
// `keys::keyset_values_follow_the_suffix` discharges what is required of `values`.
pub fn the_row_test_resumes_at_the_next_slice(
    reverse: bool, values: std::cmp::Ordering, last: (&[u8], &[u8], i64), row: (&[u8], &[u8], i64),
)
    requires
        (values == std::cmp::Ordering::Greater)
            == (if reverse { lex::before(row.0@, last.0@) } else { lex::before(last.0@, row.0@) }),
        (values == std::cmp::Ordering::Equal) == (row.0@ == last.0@),
{
    let follows = row_follows(values, (row.1, Some(last.1)), (row.2, Some(last.2)));
    proof {
        lex::order(row.0@, last.0@);
        lex::order(row.1@, last.1@);
    }
    let ghost cursor = Cursor::Row(((last.0@, last.1@), last.2 as int));
    assert(follows == delivers(reverse, cursor, ((row.0@, row.1@), row.2 as int)));
}

// LAW READ-PAGE-9-REPLAY. Replay holds the pending candidate in its hand, so its stop is serving's stop.
pub fn replay_and_serving_stop_together(examined: usize, work: usize, pending: usize)
    requires pending > 0,
{
    let replayed = stops_short(examined, work, 1);
    let served = stops_short(examined, work, pending);
    assert(replayed == served);
}

// LAW READ-PAGE-10-STRICT. A strict read goes on only inside its allowance, and stops wherever an ordinary page would.
pub fn a_strict_read_stops_at_its_allowance(examined: usize, work: usize, rows: usize, limit: usize, pending: usize)
    requires examined <= work, rows <= limit,
{
    let strict = stops_at_allowance(examined, work, rows, limit);
    let short = stops_short(examined, work, pending);
    assert(short ==> strict);
    assert(!strict ==> examined < work && rows < limit);
}

// Entries of one key in two sections, or two slices of one key, are equal successors and must be admitted.
pub fn an_equal_successor_is_admitted<'a>(reverse: bool, heads: &mut Vec<Head<'a>>)
    requires old(heads)@.len() > 0, ordered_from(reverse, old(heads)@, 0),
{
    let head = heads[0];
    proof { position_order(reverse, rank(head).0, rank(head).0); }
    let emitted = advance(reverse, heads, Some(head.0));
    assert(emitted.is_some());
}

// LAW READ-PAGE-11-FOOTPRINT. A stored row of a planned range that the footprint of a page does not hold comes after the end
// of that page. So a commit of such a row changes nothing that the page answered.
pub fn a_row_outside_the_footprint_comes_after_the_page(
    runs: &[OrderedRun<'_>], reverse: bool, end: (&[u8], &[u8]),
    Ghost(i): Ghost<int>, Ghost(row): Ghost<(Seq<Key>, Seq<u8>)>, Ghost(stop): Ghost<(Seq<Key>, Seq<u8>)>, Ghost(tail): Ghost<Seq<u8>>,
)
    requires
        0 <= i < runs@.len(), row.0.len() == stop.0.len(), end.0@ == row_code(stop.0, stop.1),
        within(runs@[i].range, entry(fixed(runs@[i]), row_code(row.0, row.1), tail)),
{
    let ghost suffix = row_code(row.0, row.1);
    proof { suffixes_are_one_or_apart(row.0, row.1, stop.0, stop.1); }
    let ranges = observed(runs, reverse, Some(end));
    assert(held(ranges@, entry(fixed(runs@[i]), suffix, tail))
        || position_before(reverse, (end.0@, end.1@), (suffix, runs@[i].place@)));
}

// LAW READ-PAGE-12-WHOLE. The footprint of a page that read its ranges to their ends, or paused, holds each row of them.
pub fn a_page_without_an_end_depends_on_its_whole_ranges(
    runs: &[OrderedRun<'_>], reverse: bool, Ghost(i): Ghost<int>, Ghost(suffix): Ghost<Seq<u8>>, Ghost(tail): Ghost<Seq<u8>>,
)
    requires 0 <= i < runs@.len(), within(runs@[i].range, entry(fixed(runs@[i]), suffix, tail)),
{
    let ranges = observed(runs, reverse, None);
    assert(held(ranges@, entry(fixed(runs@[i]), suffix, tail)));
}

}
