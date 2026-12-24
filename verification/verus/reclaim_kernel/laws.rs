use crate::frontier::{
    Link, SegmentCopy, after_chain, blocks, clear_through, copies, distinct, ends_at, exact, expected_at,
    collection, first_in, follows, gap_stops, indexed_link, last_end, linked_indices, malformed, matched, max_deadline,
    observed_barrier, observed_frontier, parent_at, predecessor_settled, projects, proposed, row_holds, row_links, sound_index, stopped, supported,
    terminal_result, tight, tiled_deadline, walked,
};
use crate::production::{below_history_floor, certified_history_version, replacement_version};
use crate::retirement::{
    Edit, Live, Row, SegmentExtent, SegmentRetirementState, SegmentRetirementState::*,
    decide, evidence, extent_matches, next, phase, refines, result, sound, valid,
};
use vstd::prelude::*;

verus! {

fn a_cap_below_the_floor_refuses_at_the_floor_cut(floor: u64, cap: i64, floor_time: i64)
    requires cap < floor_time,
{
    let refused = below_history_floor(floor, floor, Some(cap), floor_time);
    assert(refused);
}

/// Every logical cut through both the request and the committed floor is
/// covered by an admitted replacement version. The installed checkpoint
/// must itself reach that version and the raised time independently.
fn replacement_covers_exactly_the_common_prefix(
    raised: u64, at: i64, placed: bool, committed: u64, annex: Option<i64>,
    pin: Option<i64>, hold: Option<i64>, writer: u64, lease: i64, cut: u64,
) {
    let required = replacement_version(raised, at, placed, committed, annex, pin, hold);
    if let Some(position) = required {
        assert(!placed);
        assert(annex matches Some(t) && at <= t);
        assert(pin matches Some(t) ==> at <= t);
        assert(hold matches Some(t) ==> at <= t);
        assert((cut <= position) == (cut <= raised && cut <= committed));
        let refused = below_history_floor(writer, position, Some(lease), at);
        assert(!refused == ((raised <= writer || committed <= writer) && at <= lease));
        assert(!refused && cut <= raised && cut <= committed ==> cut <= writer);
    } else {
        assert(placed || annex is None || (annex matches Some(t) && t < at)
            || (pin matches Some(t) && t < at) || (hold matches Some(t) && t < at));
    }
}

/// A later physical observation cannot invalidate a settled receipt. A
/// retry at the published version cannot advance it again.
fn certification_is_monotone_and_idempotent(
    candidate: u64, previous: u64, settled: u64, bound: u64, later: u64,
) {
    let result = certified_history_version(candidate, previous, settled, bound);
    if let Some(version) = result {
        assert(previous < version && version == candidate && bound <= settled);
        if settled <= later {
            let extended = certified_history_version(candidate, previous, later, bound);
            let retry = certified_history_version(candidate, version, later, bound);
            assert(extended == result && retry is None);
        }
    } else {
        assert(candidate <= previous || settled < bound);
    }
}

/// A tight bound is the greatest safe one. A rival that is wholly
/// before the local beginning blocks nothing, even when it is unsettled.
proof fn maximal_frontier(rows: Seq<SegmentCopy>, start: u64, limit: u64, cut: u64, asked: u64)
    requires tight(rows, rows.len() as int, start, limit, cut),
    ensures supported(rows, rows.len() as int, start, limit, asked) <==> asked <= cut,
{
    if cut != limit {
        let i = choose|i: int| 0 <= i < rows.len() && blocks(#[trigger] rows[i], start) && cut == rows[i].base;
        assert(blocks(rows[i], start));
    }
}

/// Prefix lengths count linked segments. Empty segments contribute no
/// positions but their keys still participate in the all-copy bound.
spec fn boundary(chain: Seq<SegmentCopy>, start: u64, n: int) -> u64 {
    if n == 0 { start } else { after_chain(start, Some(chain[n - 1].end)) }
}

/// These are the geometric obligations on the authenticated link walk.
/// A chain may omit rival copies, but cannot invent an observed row.
spec fn tiles(rows: Seq<SegmentCopy>, chain: Seq<SegmentCopy>, start: u64) -> bool {
    forall|i: int| 0 <= i < chain.len() ==> {
        &&& rows.contains(#[trigger] chain[i])
        &&& chain[i].base == boundary(chain, start, i)
        &&& chain[i].base <= chain[i].end + 1
        &&& chain[i].end < u64::MAX
    }
}

proof fn boundary_order(
    rows: Seq<SegmentCopy>, chain: Seq<SegmentCopy>, start: u64, lo: int, hi: int,
)
    requires tiles(rows, chain, start), 0 <= lo <= hi <= chain.len(),
    ensures boundary(chain, start, lo) <= boundary(chain, start, hi),
    decreases hi - lo,
{
    if lo < hi {
        boundary_order(rows, chain, start, lo, hi - 1);
        assert(chain[hi - 1].base <= chain[hi - 1].end + 1);
    }
}

/// A second pass stopping at the first unexpired *linked* key is redundant.
/// Even stopping at any unsettled chain entry gives the same set of safe
/// cuts once every observed copy has been checked.
proof fn chain_lease_rescan_is_redundant(
    rows: Seq<SegmentCopy>, chain: Seq<SegmentCopy>, start: u64, stop: int, asked: u64,
)
    requires
        tiles(rows, chain, start),
        0 <= stop <= chain.len(),
        stop < chain.len() ==> chain[stop].unsettled,
    ensures
        supported(rows, rows.len() as int, start, boundary(chain, start, chain.len() as int), asked)
            <==> supported(rows, rows.len() as int, start, boundary(chain, start, stop), asked),
{
    boundary_order(rows, chain, start, stop, chain.len() as int);
    if stop < chain.len() {
        boundary_order(rows, chain, start, 0, stop);
        assert(start <= chain[stop].base);
        let i = choose|i: int| 0 <= i < rows.len() && rows[i] == chain[stop];
        assert(blocks(rows[i], start));
    }
}

/// Every claimed local position lies in a linked segment with a settled,
/// expired key. An overlapping non-chain copy of that position also blocks.
proof fn settled_coverage(
    rows: Seq<SegmentCopy>, chain: Seq<SegmentCopy>, start: u64, n: int, cut: u64, position: u64,
)
    requires
        tiles(rows, chain, start),
        0 <= n <= chain.len(),
        supported(rows, rows.len() as int, start, boundary(chain, start, n), cut),
        start <= position < cut,
    ensures
        exists|i: int| 0 <= i < n && #[trigger] chain[i].base <= position <= chain[i].end && !chain[i].unsettled,
        forall|j: int| 0 <= j < rows.len() && #[trigger] rows[j].base <= position
            && start <= rows[j].end ==> !rows[j].unsettled,
    decreases n,
{
    if n > 0 {
        if position < boundary(chain, start, n - 1) {
            let shorter = if cut < boundary(chain, start, n - 1) { cut } else { boundary(chain, start, n - 1) };
            settled_coverage(rows, chain, start, n - 1, shorter, position);
        } else {
            assert(chain[n - 1].base <= position <= chain[n - 1].end);
            let j = choose|j: int| 0 <= j < rows.len() && rows[j] == chain[n - 1];
            assert(!rows[j].unsettled);
        }
    }
}

spec fn selected_rows(rows: Seq<SegmentCopy>, order: Seq<usize>) -> Seq<SegmentCopy> {
    Seq::new(order.len(), |i: int| rows[order[i] as int])
}

/// Geometry is a consequence of the checked link walk, even when a
/// missing successor truncates the order.
proof fn linked_rows_tile(
    links: Seq<Link>, unsettled: Seq<bool>, order: Seq<usize>, expected: Option<u64>, start: u64,
)
    requires
        links.len() == unsettled.len(), follows(links, expected, order),
        expected matches Some(b) ==> b == start,
        expected is None && order.len() > 0 ==> links[order[0] as int].base == start,
    ensures
        tiles(copies(links, unsettled), selected_rows(copies(links, unsettled), order), start),
        boundary(selected_rows(copies(links, unsettled), order), start, order.len() as int) == after_chain(start, last_end(links, order)),
{
    reveal(follows);
    let rows = copies(links, unsettled);
    let chain = selected_rows(rows, order);
    assert forall|i: int| 0 <= i < chain.len() implies {
        &&& rows.contains(#[trigger] chain[i])
        &&& chain[i].base == boundary(chain, start, i)
        &&& chain[i].base <= chain[i].end + 1
        &&& chain[i].end < u64::MAX
    } by {
        let j = order[i] as int;
        assert(rows[j] == chain[i]);
        assert(links[j].base == rows[j].base);
        if i > 0 {
            let k = order[i - 1] as int;
            assert(rows[k] == chain[i - 1]);
            assert(links[k].base == rows[k].base);
        }
    }
    if order.len() > 0 {
        assert(links[order.last() as int].base == rows[order.last() as int].base);
    }
}

pub(crate) open spec fn released<D>(row: Row<D>, past: spec_fn(D) -> bool) -> bool {
    row.state matches Settled(deadline) && past(deadline)
}

proof fn row_release_iff<I, D>(
    entries: Seq<(I, Row<D>)>, past: spec_fn(D) -> bool, i: int,
)
    requires 0 <= i < entries.len(),
    ensures !row_holds(entries, past)[i] <==> released(entries[i].1, past),
{
}

pub(crate) open spec fn released_position<I, D>(
    entries: Seq<(I, Row<D>)>, past: spec_fn(D) -> bool, position: u64,
) -> bool {
    exists|i: int| 0 <= i < entries.len()
        && #[trigger] entries[i].1.extent.base <= position <= entries[i].1.extent.end
        && released(entries[i].1, past)
}

/// Every position has an expired settlement, and every competing copy
/// in range has one too. The latter includes empty and unlinked copies.
pub(crate) open spec fn released_range<I, D>(
    entries: Seq<(I, Row<D>)>, past: spec_fn(D) -> bool, base: u64, cut: u64,
) -> bool {
    &&& forall|j: int| 0 <= j < entries.len() && #[trigger] entries[j].1.extent.base < cut
        && (base <= entries[j].1.extent.end || base <= entries[j].1.extent.base)
        ==> released(entries[j].1, past)
    &&& forall|position: u64| base <= position < cut ==>
        #[trigger] released_position(entries, past, position)
}

proof fn release_covers_rows<I, D>(
    entries: Seq<(I, Row<D>)>, identity: spec_fn(I) -> u128, past: spec_fn(D) -> bool,
    base: u64, cut: u64, order: Seq<usize>,
)
    requires ({
        let links = row_links(entries, identity);
        let rows = copies(links, row_holds(entries, past));
        &&& follows(links, Some(base), order)
        &&& supported(rows, rows.len() as int, base, after_chain(base, last_end(links, order)), cut)
    }),
    ensures released_range(entries, past, base, cut),
{
    reveal(follows);
    let links = row_links(entries, identity);
    let unsettled = row_holds(entries, past);
    let rows = copies(links, unsettled);
    linked_rows_tile(links, unsettled, order, Some(base), base);
    let chain = selected_rows(rows, order);
    assert forall|j: int| 0 <= j < entries.len() && #[trigger] entries[j].1.extent.base < cut
        && (base <= entries[j].1.extent.end || base <= entries[j].1.extent.base)
        implies released(entries[j].1, past) by {
        assert(!blocks(rows[j], base));
        row_release_iff(entries, past, j);
    }
    assert forall|position: u64| base <= position < cut implies
        #[trigger] released_position(entries, past, position) by {
        settled_coverage(rows, chain, base, chain.len() as int, cut, position);
        let j = choose|j: int| 0 <= j < chain.len() && #[trigger] chain[j].base <= position <= chain[j].end
            && !chain[j].unsettled;
        let i = order[j] as int;
        assert(0 <= i < entries.len());
        assert(entries[i].1.extent.base <= position <= entries[i].1.extent.end);
        row_release_iff(entries, past, i);
        assert(released(entries[i].1, past));
    }
}

/// An admissible physical cut has both a connected local prefix and a
/// released covering copy at every local position. Every other observed
/// copy in range must be released, including empty and unlinked copies.
pub(crate) open spec fn admissible_cut<I, D>(
    entries: Seq<(I, Row<D>)>, identity: spec_fn(I) -> u128, past: spec_fn(D) -> bool, cut: u64,
) -> bool {
    let links = row_links(entries, identity);
    ||| first_in(links, links.len() as int, None) && cut <= 1
    ||| exists|base: u64, order: Seq<usize>| {
        &&& first_in(links, links.len() as int, Some(base))
        &&& #[trigger] follows(links, Some(base), order)
        &&& walked(links, base, order)
        &&& cut <= after_chain(base, last_end(links, order))
        &&& released_range(entries, past, base, cut)
    }
}

/// A valid stopping point and a rejected proposal cannot coexist.
/// This also rules out choosing a shorter valid prefix to change an answer.
proof fn unique_walk(links: Seq<Link>, base: u64, left: Seq<usize>, right: Seq<usize>)
    requires
        follows(links, Some(base), left), walked(links, base, left),
        follows(links, Some(base), right), walked(links, base, right),
    ensures left == right,
{
    reveal(follows);
    if malformed(links, Some(base)) {
        if left.len() > 0 { complete_trace_recovered(links, Some(base), left); }
        if right.len() > 0 { complete_trace_recovered(links, Some(base), right); }
        assert(left =~= right);
    } else {
        complete_trace_recovered(links, Some(base), left);
    }
}

proof fn same_beginning(links: Seq<Link>, a: u64, b: u64)
    requires first_in(links, links.len() as int, Some(a)), first_in(links, links.len() as int, Some(b)),
    ensures a == b,
{
    let i = choose|i: int| 0 <= i < links.len() && #[trigger] links[i].begins_log && links[i].base == a;
    let j = choose|j: int| 0 <= j < links.len() && #[trigger] links[j].begins_log && links[j].base == b;
}

proof fn released_rows_suffice<I, D>(
    entries: Seq<(I, Row<D>)>, identity: spec_fn(I) -> u128, past: spec_fn(D) -> bool,
    base: u64, cut: u64, limit: u64,
)
    requires released_range(entries, past, base, cut), cut <= limit,
    ensures ({
        let rows = copies(row_links(entries, identity), row_holds(entries, past));
        supported(rows, rows.len() as int, base, limit, cut)
    }),
{
    let rows = copies(row_links(entries, identity), row_holds(entries, past));
    assert forall|i: int| 0 <= i < rows.len() && blocks(#[trigger] rows[i], base)
        implies cut <= rows[i].base by {
        if rows[i].base < cut {
            assert(entries[i].1.extent.base < cut);
            assert(released(entries[i].1, past));
            row_release_iff(entries, past, i);
        }
    }
}

proof fn exact_release<I, D>(
    entries: Seq<(I, Row<D>)>, identity: spec_fn(I) -> u128, past: spec_fn(D) -> bool,
    frontier: u64, cut: u64,
)
    requires ({
        let links = row_links(entries, identity);
        observed_frontier(links, copies(links, row_holds(entries, past)), frontier)
    }),
    ensures (cut <= frontier) == admissible_cut(entries, identity, past, cut),
{
    reveal(follows);
    let links = row_links(entries, identity);
    let rows = copies(links, row_holds(entries, past));
    if first_in(links, links.len() as int, None) {
        assert(forall|b: u64| !#[trigger] first_in(links, links.len() as int, Some(b)));
    } else {
        let (base, order) = choose|b: u64, o: Seq<usize>| {
            &&& first_in(links, links.len() as int, Some(b))
            &&& #[trigger] follows(links, Some(b), o)
            &&& walked(links, b, o)
            &&& tight(rows, rows.len() as int, b, after_chain(b, last_end(links, o)), frontier)
        };
        let limit = after_chain(base, last_end(links, order));
        maximal_frontier(rows, base, limit, frontier, cut);
        if cut <= frontier {
            release_covers_rows(entries, identity, past, base, cut, order);
        } else if admissible_cut(entries, identity, past, cut) {
            let (other, trace) = choose|b: u64, o: Seq<usize>| {
                &&& first_in(links, links.len() as int, Some(b))
                &&& #[trigger] follows(links, Some(b), o)
                &&& walked(links, b, o)
                &&& cut <= after_chain(b, last_end(links, o))
                &&& released_range(entries, past, b, cut)
            };
            same_beginning(links, base, other);
            unique_walk(links, base, order, trace);
            released_rows_suffice(entries, identity, past, base, cut, limit);
        }
    }
}

/// Compose the installed rows and history admission. The archive bound
/// is exclusive. The receipt is a logical version.
pub(crate) fn collection_receipt_matches_journal<I: Copy, D: Copy, K: Fn(I) -> u128 + Copy, P: Fn(D) -> bool>(
    entries: &[(I, Row<D>)], key: K, expired: P,
    candidate: u64, previous: u64, archive_bound: u64, stop: usize,
    Ghost(identity): Ghost<spec_fn(I) -> u128>, Ghost(past): Ghost<spec_fn(D) -> bool>,
) -> (receipt: Option<u64>)
    requires projects(key, identity), projects(expired, past),
    ensures
        (receipt is Some) == (previous < candidate && admissible_cut(entries@, identity, past, archive_bound)),
        receipt matches Some(version) ==> version == candidate,
{
    let frontier = collection(entries, key, expired, Ghost(identity), Ghost(past));
    let receipt = certified_history_version(candidate, previous, frontier, archive_bound);
    proof {
        exact_release(entries@, identity, past, frontier, archive_bound);
        let links = row_links(entries@, identity);
        let unsettled = row_holds(entries@, past);
        let rows = copies(links, unsettled);
        if first_in(links, links.len() as int, None) {
            assert(forall|i: int| 0 <= i < rows.len() ==> !(#[trigger] links[i].begins_log));
            assert((receipt is Some) == (previous < candidate && archive_bound <= 1));
        } else {
            let (base, order) = choose|base: u64, order: Seq<usize>| {
                &&& first_in(links, links.len() as int, Some(base))
                &&& #[trigger] follows(links, Some(base), order)
                &&& walked(links, base, order)
                &&& tight(rows, rows.len() as int, base, after_chain(base, last_end(links, order)), frontier)
            };
            let last = last_end(links, order);
            maximal_frontier(rows, base, after_chain(base, last), frontier, archive_bound);
            assert((receipt is Some) == (previous < candidate
                && supported(rows, rows.len() as int, base, after_chain(base, last), archive_bound)));
            linked_rows_tile(links, unsettled, order, Some(base), base);
            let chain = selected_rows(rows, order);
            let n = chain.len() as int;
            if stop <= n && (stop < n ==> chain[stop as int].unsettled) {
                chain_lease_rescan_is_redundant(rows, chain, base, stop as int, archive_bound);
                assert((receipt is Some) == (previous < candidate && supported(
                    rows, rows.len() as int, base, boundary(chain, base, stop as int), archive_bound,
                )));
            }
        }
    }
    receipt
}

/// The checked index rules out two positions with the same identity.
proof fn same_id(links: Seq<Link>, i: int, j: int)
    requires
        distinct(links, links.len() as int), 0 <= i < links.len(), 0 <= j < links.len(),
        links[i].id == links[j].id,
    ensures i == j,
{
}

/// A repeated position would have equal parents all the way back to
/// the first occurrence, where only one link could name a predecessor.
proof fn distinct_links(links: Seq<Link>, order: Seq<usize>, a: int, b: int)
    requires
        distinct(links, links.len() as int), follows(links, None, order),
        0 <= a < b < order.len(),
    ensures order[a] != order[b],
    decreases a,
{
    reveal(follows);
    if order[a] == order[b] {
        assert(parent_at(links, order, a) == parent_at(links, order, b));
        if a > 0 {
            distinct_links(links, order, a - 1, b - 1);
            same_id(links, order[a - 1] as int, order[b - 1] as int);
        }
    }
}

/// A full injective listing of finite ordinals omits none. Remove the last
/// row, moving its value into the position previously naming the largest
/// ordinal, if any. An omitted ordinal gives a smaller omission.
proof fn full_listing_contains(order: Seq<usize>, target: usize)
    requires
        target < order.len() <= usize::MAX,
        order.no_duplicates(),
        forall|i: int| 0 <= i < order.len() ==> #[trigger] order[i] < order.len(),
    ensures order.contains(target),
    decreases order.len(),
{
    if !order.contains(target) {
        let n = (order.len() - 1) as nat;
        let last = order[n as int];
        assert(last != target);
        let shorter = Seq::new(n, |i: int| if order[i] == n { last } else { order[i] });
        let missing = if target == n { last } else { target };
        assert forall|i: int| 0 <= i < n implies #[trigger] shorter[i] < n && shorter[i] != missing by {
            assert(order[i] != last);
            assert(order[i] != target);
        }
        assert(shorter.no_duplicates()) by {
            assert forall|i: int, j: int| 0 <= i < n && 0 <= j < n && i != j
                implies #[trigger] shorter[i] != #[trigger] shorter[j] by {
                assert(order[i] != last && order[j] != last && order[i] != order[j]);
            }
        }
        full_listing_contains(shorter, missing);
    }
}

proof fn full_order_covers_journal(links: Seq<Link>, order: Seq<usize>)
    requires
        links.len() <= usize::MAX, distinct(links, links.len() as int),
        follows(links, None, order), order.len() == links.len(),
    ensures
        order.no_duplicates(),
        forall|i: usize| i < links.len() ==> #[trigger] order.contains(i),
{
    reveal(follows);
    assert forall|i: int, j: int| 0 <= i < order.len() && 0 <= j < order.len() && i != j
        implies #[trigger] order[i] != #[trigger] order[j] by {
        if i < j { distinct_links(links, order, i, j); } else { distinct_links(links, order, j, i); }
    }
    assert forall|i: usize| i < links.len() implies #[trigger] order.contains(i) by {
        full_listing_contains(order, i);
    }
}

/// Two observations which both extend a given parent must name the same
/// journal ordinal, including the first link whose parent is absent.
proof fn same_successor(links: Seq<Link>, parent: Option<u128>, i: usize, j: usize)
    requires
        distinct(links, links.len() as int),
        proposed(links, parent, i), proposed(links, parent, j),
    ensures i == j,
{
}

proof fn same_request(links: Seq<Link>, start: Option<u64>, expected: Seq<usize>, order: Seq<usize>, n: int)
    requires
        0 <= n <= order.len() <= expected.len(),
        distinct(links, links.len() as int), follows(links, start, expected), follows(links, start, order),
    ensures
        n > 0 ==> order[n - 1] == expected[n - 1],
        parent_at(links, order, n) == parent_at(links, expected, n),
        expected_at(links, start, order, n) == expected_at(links, start, expected, n),
    decreases n,
{
    reveal(follows);
    if n > 0 {
        same_request(links, start, expected, order, n - 1);
        same_successor(links, parent_at(links, expected, n - 1), order[n - 1], expected[n - 1]);
    }
}

/// A prefix ending at a missing successor or a valid gap cannot be
/// extended by any other walk from the same starting position.
proof fn stopped_prefix(links: Seq<Link>, start: Option<u64>, stop: Seq<usize>, other: Seq<usize>)
    requires
        distinct(links, links.len() as int),
        follows(links, start, stop), stopped(links, start, stop), follows(links, start, other),
    ensures
        other.len() <= stop.len(),
        parent_at(links, other, other.len() as int) == parent_at(links, stop, other.len() as int),
        expected_at(links, start, other, other.len() as int) == expected_at(links, start, stop, other.len() as int),
{
    reveal(follows);
    if stop.len() < other.len() {
        let n = stop.len() as int;
        let parent = parent_at(links, stop, n);
        same_request(links, start, other, stop, n);
        assert(proposed(links, parent, other[n]));
        let index = choose|i: usize| #[trigger] proposed(links, parent, i)
            && gap_stops(links, start, stop, i);
        same_successor(links, parent, index, other[n]);
    }
    same_request(links, start, stop, other, other.len() as int);
}

/// Every proposal at an observed prefix is either a valid next link
/// or the gap ending the validated walk.
proof fn proposal_at_prefix(
    links: Seq<Link>, start: Option<u64>, stop: Seq<usize>, prefix: Seq<usize>, index: usize,
)
    requires
        distinct(links, links.len() as int),
        follows(links, start, stop), stopped(links, start, stop),
        prefix.len() < links.len(), follows(links, start, prefix),
        proposed(links, parent_at(links, prefix, prefix.len() as int), index),
    ensures
        sound_index(links, parent_at(links, prefix, prefix.len() as int), index)
            || gap_stops(links, start, prefix, index),
{
    reveal(follows);
    let n = prefix.len() as int;
    stopped_prefix(links, start, stop, prefix);
    let parent = parent_at(links, stop, n);
    assert(proposed(links, parent, index));
    if n < stop.len() {
        assert(sound_index(links, parent, stop[n]));
        same_successor(links, parent, index, stop[n]);
    } else {
        assert(n == stop.len());
        let gap = choose|i: usize| #[trigger] proposed(links, parent, i) && gap_stops(links, start, stop, i);
        same_successor(links, parent, index, gap);
        assert(gap_stops(links, start, stop, index));
        assert(gap_stops(links, start, prefix, index));
    }
}

/// Recover the unique completed walk, including a walk that stops
/// before consuming the whole listing. No successor oracle is needed.
proof fn complete_trace_recovered(links: Seq<Link>, start: Option<u64>, expected: Seq<usize>)
    requires
        follows(links, start, expected), stopped(links, start, expected),
        distinct(links, links.len() as int),
    ensures
        !malformed(links, start),
        forall|order: Seq<usize>| #[trigger] follows(links, start, order)
            && stopped(links, start, order) ==> order == expected,
{
    reveal(follows);
    if malformed(links, start) {
        let (prefix, index) = choose|o: Seq<usize>, i: usize| {
            &&& o.len() < links.len()
            &&& #[trigger] follows(links, start, o)
            &&& #[trigger] proposed(links, parent_at(links, o, o.len() as int), i)
            &&& !sound_index(links, parent_at(links, o, o.len() as int), i)
            &&& !gap_stops(links, start, o, i)
        };
        proposal_at_prefix(links, start, expected, prefix, index);
    }
    assert forall|o: Seq<usize>| #[trigger] follows(links, start, o)
        && stopped(links, start, o) implies o == expected by {
        stopped_prefix(links, start, expected, o);
        stopped_prefix(links, start, o, expected);
        assert(o =~= expected) by {
            assert forall|i: int| 0 <= i < o.len() implies o[i] == expected[i] by {
                same_request(links, start, expected, o, i + 1);
            }
        }
    }
}

/// The first unrepresentable next position still lies beyond a gap.
/// No arithmetic on that position is needed to preserve the prefix.
proof fn gap_excludes_overflow(origin: Link, tail: Link)
    requires
        origin.end == 2, !tail.begins_log, tail.predecessor == Some(origin.id),
        tail.base > 3, tail.end == u64::MAX,
    ensures gap_stops(seq![origin, tail], Some(1), seq![0usize], 1),
{
}

/// A segment ending at the largest position has no representable
/// successor. This invalidates an adjacent extension. Across a gap the
/// very same end leaves the already covered prefix intact.
#[verifier::spinoff_prover]
fn gap_before_overflow(base: u64)
    requires base == 3 || base == 4,
{
    let links = [
        Link { id: 1, predecessor: None, begins_log: true, base: 1, end: 2 },
        Link { id: 2, predecessor: Some(1), begins_log: false, base, end: u64::MAX },
    ];
    let read = |i: usize| -> (answer: Link)
        requires i < links@.len(),
        ensures answer == links@[i as int],
    { links[i] };
    let result = linked_indices(2, Some(1), read, Ghost(links@));
    proof {
        let prefix = seq![0usize];
        assert(follows(links@, Some(1), prefix)) by { reveal(follows); }
        assert(distinct(links@, 2)) by {
            assert forall|i: int, j: int| 0 <= i < j < 2 implies {
                &&& (#[trigger] links@[i]).id != (#[trigger] links@[j]).id
                &&& indexed_link(links@[i]) && indexed_link(links@[j])
                    ==> links@[i].predecessor != links@[j].predecessor
            } by {
                assert(i == 0 && j == 1);
            }
        }
        assert(proposed(links@, parent_at(links@, prefix, 1), 1));
        assert(!sound_index(links@, parent_at(links@, prefix, 1), 1));
        if base == 4 {
            gap_excludes_overflow(links@[0], links@[1]);
            assert(links@ =~= seq![links@[0], links@[1]]);
            assert(gap_stops(links@, Some(1), prefix, 1));
            assert(stopped(links@, Some(1), prefix));
            complete_trace_recovered(links@, Some(1), prefix);
            assert(result matches Some(o) && o@ == prefix);
        } else {
            assert(!gap_stops(links@, Some(1), prefix, 1));
            assert(malformed(links@, Some(1)));
            if result is Some { complete_trace_recovered(links@, Some(1), result.unwrap()@); }
            assert(result is None);
        }
    }
}

/// A successful decision binds the named final identity and actual end,
/// covers every journal row exactly once and gives the latest observed
/// lease. Conversely every unambiguous complete trace is decided.
pub(crate) proof fn terminal_trace(
    links: Seq<Link>, deadlines: Seq<Option<i64>>, terminal: u128, end: u64, result: Option<i64>,
)
    requires
        links.len() == deadlines.len() <= usize::MAX,
        terminal_result(links, deadlines, terminal, end, result),
    ensures
        result matches Some(t) ==> {
            &&& distinct(links, links.len() as int)
            &&& forall|i: int| 0 <= i < deadlines.len() ==>
                (#[trigger] deadlines[i] matches Some(d) && d <= t)
            &&& deadlines.contains(Some(t))
            &&& exists|o: Seq<usize>| {
                &&& #[trigger] follows(links, None, o)
                &&& ends_at(links, o, terminal, end)
                &&& o.no_duplicates()
                &&& forall|i: usize| i < links.len() ==> #[trigger] o.contains(i)
            }
        },
        forall|o: Seq<usize>| #[trigger] follows(links, None, o) && o.len() == links.len()
            && distinct(links, links.len() as int) ==> if ends_at(links, o, terminal, end) {
                max_deadline(deadlines, deadlines.len() as int, result)
            } else {
                result is None
            },
{
    reveal(follows);
    if result is Some {
        let walked = choose|o: Seq<usize>| {
            &&& #[trigger] follows(links, None, o)
            &&& distinct(links, links.len() as int)
            &&& stopped(links, None, o)
            &&& if ends_at(links, o, terminal, end) {
                max_deadline(deadlines, deadlines.len() as int, result)
            } else {
                result is None
            }
        };
        full_order_covers_journal(links, walked);
    }
    assert forall|o: Seq<usize>| #[trigger] follows(links, None, o) && o.len() == links.len()
        && distinct(links, links.len() as int) implies if ends_at(links, o, terminal, end) {
            max_deadline(deadlines, deadlines.len() as int, result)
        } else {
            result is None
        } by {
        complete_trace_recovered(links, None, o);
    }
}

fn checked_terminal_deadline(
    links: &[Link], deadlines: &[Option<i64>], terminal: u128, end: u64,
) -> (result: Option<i64>)
    requires links@.len() == deadlines@.len(),
    ensures
        forall|o: Seq<usize>| #[trigger] follows(links@, None, o) && o.len() == links@.len()
            && distinct(links@, links@.len() as int) ==> if ends_at(links@, o, terminal, end) {
                max_deadline(deadlines@, deadlines@.len() as int, result)
            } else {
                result is None
            },
{
    let link_at = |i: usize| -> (answer: Link)
        requires i < links@.len(),
        ensures answer == links@[i as int],
    {
        links[i]
    };
    let deadline_at = |i: usize| -> (answer: Option<i64>)
        requires i < deadlines@.len(),
        ensures answer == deadlines@[i as int],
    {
        deadlines[i]
    };
    let result = tiled_deadline(
        terminal, end, links.len(), link_at, deadline_at, Ghost(links@), Ghost(deadlines@),
    );
    proof { terminal_trace(links@, deadlines@, terminal, end, result); }
    result
}

/// A sealed prefix and an empty lost segment end at ten in both queries.
/// A presence check accepts either identity, but the verified decision
/// distinguishes the last one and includes its later lease.
#[verifier::spinoff_prover]
fn empty_terminal_requires_its_own_identity() {
    let sealed = Link { id: 1, predecessor: None, begins_log: true, base: 1, end: 10 };
    let lost = Link { id: 2, predecessor: Some(1), begins_log: false, base: 11, end: 10 };
    let links = [lost, sealed];
    let deadlines = [Some(9i64), Some(5i64)];
    let ghost order = seq![1usize, 0usize];
    assert(!ends_at(links@, order, 1, 10));
    assert(ends_at(links@, order, 2, 10));
    assert(follows(links@, None, order)) by {
        reveal(follows);
        assert forall|i: int| 0 <= i < order.len() implies {
            let j = #[trigger] order[i];
            &&& sound_index(links@, parent_at(links@, order, i), j)
            &&& expected_at(links@, None, order, i) matches Some(b) ==> b == links@[j as int].base
        } by {
            assert(i == 0 || i == 1);
        }
    }
    assert(distinct(links@, 2)) by {
        assert forall|i: int, j: int| 0 <= i < j < 2 implies {
            &&& (#[trigger] links@[i]).id != (#[trigger] links@[j]).id
            &&& indexed_link(links@[i]) && indexed_link(links@[j])
                ==> links@[i].predecessor != links@[j].predecessor
        } by {
            assert(i == 0 && j == 1);
        }
    }
    let wrong = checked_terminal_deadline(&links, &deadlines, 1, 10);
    let exact = checked_terminal_deadline(&links, &deadlines, 2, 10);
    assert(wrong is None);
    proof {
        assert(max_deadline(deadlines@, 2, exact));
        if exact is None {
            let missing = choose|i: int| 0 <= i < 2 && #[trigger] deadlines@[i] is None;
            assert(missing == 0 || missing == 1);
        } else {
            assert(deadlines@[0] == Some(9i64));
            let maximum = choose|i: int| 0 <= i < 2 && #[trigger] deadlines@[i] == exact;
            assert(maximum == 0 || maximum == 1);
        }
        assert(exact == Some(9i64));
    }
    let held = [None, Some(5i64)];
    let pending = checked_terminal_deadline(&links, &held, 2, 10);
    assert(pending is None);
}

/// No segment preceding the barrier can end at or after its base.
/// Consecutive empty segments are allowed to start at that same base.
#[verifier::spinoff_prover]
proof fn earlier_links_end_before(
    links: Seq<Link>, order: Seq<usize>, earlier: int, barrier: int,
)
    requires follows(links, None, order), 0 <= earlier < barrier < order.len(),
    ensures
        links[order[earlier] as int].end < links[order[barrier] as int].base,
        links[order[earlier] as int].base <= links[order[barrier] as int].base,
{
    reveal(follows);
    let start = links[order[0] as int].base;
    let clear = Seq::new(links.len(), |_i: int| false);
    let rows = copies(links, clear);
    let chain = selected_rows(rows, order);
    linked_rows_tile(links, clear, order, None, start);
    boundary_order(rows, chain, start, earlier + 1, barrier);
    assert(chain[earlier].end < chain[barrier].base);
    assert(chain[earlier].base <= chain[earlier].end + 1);
}

/// A separate take-while-settled filter cannot change the decision.
/// When the barrier is empty, the only predecessors whose base is above
/// its end are empty too, and the same-span guard checks those rows.
proof fn prefix_settlements_implied(
    links: Seq<Link>, settled: Seq<bool>, order: Seq<usize>, hit: int,
)
    requires
        follows(links, None, order), settled.len() == links.len(), 0 <= hit < order.len(),
        clear_through(links, settled, links.len() as int,
            links[order[hit] as int].id, links[order[hit] as int].base, links[order[hit] as int].end),
    ensures forall|i: int| 0 <= i <= hit ==> #[trigger] settled[order[i] as int],
{
    reveal(follows);
    let barrier = links[order[hit] as int];
    assert forall|i: int| 0 <= i <= hit implies #[trigger] settled[order[i] as int] by {
        if i < hit {
            earlier_links_end_before(links, order, i, hit);
            let row = links[order[i] as int];
            if barrier.end < row.base {
                assert(row.base == barrier.base);
                assert(row.end == barrier.end);
            }
        }
    }
}

fn checked_predecessor(
    links: &[Link], settled: &[bool], id: u128, base: u64, end: u64,
) -> (admitted: bool)
    requires
        links@.len() == settled@.len(),
    ensures
        admitted ==> {
            &&& distinct(links@, links@.len() as int)
            &&& 1 <= base <= end + 1
            &&& clear_through(links@, settled@, links@.len() as int, id, base, end)
            &&& exists|order: Seq<usize>, hit: int| {
                &&& #[trigger] follows(links@, None, order)
                &&& 0 <= hit < order.len()
                &&& links@[(#[trigger] order[hit]) as int].id == id
                &&& links@[order[hit] as int].base == base
                &&& links@[order[hit] as int].end == end
                &&& forall|i: int| 0 <= i <= hit ==> #[trigger] settled@[order[i] as int]
            }
        },
        forall|o: Seq<usize>| #[trigger] follows(links@, None, o) && o.len() == links@.len()
            && distinct(links@, links@.len() as int) ==> admitted == (
                1 <= base <= end + 1
                && clear_through(links@, settled@, links@.len() as int, id, base, end)
                && observed_barrier(links@, links@.len() as int, id, base, end)
            ),
{
    let link_at = |i: usize| -> (answer: Link)
        requires i < links@.len(),
        ensures answer == links@[i as int],
    {
        links[i]
    };
    let is_settled = |i: usize| -> (answer: bool)
        requires i < settled@.len(),
        ensures answer == settled@[i as int],
    {
        settled[i]
    };
    let admitted = predecessor_settled(
        id, base, end, links.len(), link_at, is_settled, Ghost(links@), Ghost(settled@),
    );
    proof {
        assert forall|o: Seq<usize>| #[trigger] follows(links@, None, o) && o.len() == links@.len()
            && distinct(links@, links@.len() as int) implies admitted == (
                1 <= base <= end + 1
                && clear_through(links@, settled@, links@.len() as int, id, base, end)
                && observed_barrier(links@, links@.len() as int, id, base, end)
            ) by {
            full_order_covers_journal(links@, o);
            complete_trace_recovered(links@, None, o);
        }
        if admitted {
            let order = choose|o: Seq<usize>| {
                &&& #[trigger] follows(links@, None, o)
                &&& distinct(links@, links@.len() as int)
                &&& stopped(links@, None, o)
                &&& matched(links@, o, id, base, end, true)
            };
            let position = choose|i: usize| i < links@.len()
                && exact(#[trigger] links@[i as int], id, base, end) && order.contains(i);
            let hit = choose|i: int| 0 <= i < order.len() && order[i] == position;
            prefix_settlements_implied(links@, settled@, order, hit);
        }
    }
    admitted
}

/// The first two segments are empty. A pending predecessor sharing the
/// empty barrier's span blocks it. A later nonempty successor does not.
#[verifier::spinoff_prover]
fn empty_barrier_distinguishes_prior_and_later_keys() {
    let links = [
        Link { id: 1, predecessor: None, begins_log: true, base: 1, end: 0 },
        Link { id: 2, predecessor: Some(1), begins_log: false, base: 1, end: 0 },
        Link { id: 3, predecessor: Some(2), begins_log: false, base: 1, end: 5 },
    ];
    let ghost order = seq![0usize, 1usize, 2usize];
    assert(follows(links@, None, order)) by {
        reveal(follows);
        assert forall|i: int| 0 <= i < order.len() implies {
            let j = #[trigger] order[i];
            &&& sound_index(links@, parent_at(links@, order, i), j)
            &&& expected_at(links@, None, order, i) matches Some(b) ==> b == links@[j as int].base
        } by {
            assert(i == 0 || i == 1 || i == 2);
        }
    }
    assert(distinct(links@, 3)) by {
        assert forall|i: int, j: int| 0 <= i < j < 3 implies {
            &&& (#[trigger] links@[i]).id != (#[trigger] links@[j]).id
            &&& indexed_link(links@[i]) && indexed_link(links@[j])
                ==> links@[i].predecessor != links@[j].predecessor
        } by {
            assert(i == 0 || i == 1);
            assert(j == 1 || j == 2);
        }
    }
    let before = [false, true, true];
    let after = [true, true, false];
    assert(!clear_through(links@, before@, 3, 2, 1, 0));
    assert(clear_through(links@, after@, 3, 2, 1, 0));
    assert(observed_barrier(links@, 3, 2, 1, 0)) by { assert(exact(links@[1], 2, 1, 0)); }
    let held = checked_predecessor(&links, &before, 2, 1, 0);
    let allowed = checked_predecessor(&links, &after, 2, 1, 0);
    assert(!held && allowed);
}


spec fn authorized<D>(state: Option<SegmentRetirementState<D>>) -> bool {
    state matches Some(s) && (s is First || s is Shared)
}

/// A sender must supply the entire known extent in addition to the phase
/// authority. Terminal and settled rows remain closed to live sends.
fn live_send_requires_preparation<D: Copy>(
    old: Option<Row<D>>, span: SegmentExtent, request: Live,
) -> (send: bool)
    ensures send == (valid(span)
        && (old matches Some(row) ==> sound(row) && refines(span, row.extent))
        && match request {
            Live::Prepared => phase(old) != Some(Terminal) && !(phase(old) matches Some(Settled(_)))
                && phase(old) != Some(Withdrawn(u128::MAX)),
            Live::Retry => authorized(phase(old)),
        }),
{
    match decide(old, Edit::Send(span, request)) {
        Ok(Some(row)) => {
            assert(row.extent == span);
            if row.state.deadline().is_some() { return false; }
            row.state.prepared()
        },
        _ => false,
    }
}

/// A terminal action can invalidate an outstanding withdrawal, even before
/// the key acknowledgement, without becoming a prepared live sender.
fn terminal_never_grants_live_retry<D: Copy>(
    old: Option<Row<D>>, span: SegmentExtent, offer: SegmentExtent, owner: u128,
) {
    if let Ok(Some(row)) = decide(old, Edit::End(span)) {
        let refused = decide(Some(row), Edit::Withdraw(owner));
        assert(refused == Ok(Some(row)));
        let send = live_send_requires_preparation(Some(row), offer, Live::Retry);
        let fresh = live_send_requires_preparation(Some(row), offer, Live::Prepared);
        assert(!send && !fresh);
    }
}

/// Only the matching live admission may withdraw. Losing that race to a
/// retry conservatively keeps both senders pending.
fn competing_registration_orders_withdrawal(span: SegmentExtent, until: i64)
    requires valid(span),
{
    let owner = 0u128;
    let later = 1u128;
    let first = decide::<i64>(None, Edit::Send(span, Live::Prepared));
    assert(first matches Ok(Some(row)) && row.state == First(owner));
    if let Ok(Some(first)) = first {
        let shared = decide(Some(first), Edit::Send(span, Live::Retry));
        assert(shared matches Ok(Some(row)) && row.state == Shared);
        if let Ok(Some(shared)) = shared {
            let keep = decide(Some(shared), Edit::Withdraw(owner));
            assert(keep == Ok(Some(shared)));
        }
        let refused = decide(Some(first), Edit::Withdraw(owner));
        assert(refused matches Ok(Some(row)) && row.state == Withdrawn(owner));
        if let Ok(Some(refused)) = refused {
            let unconfirmed = decide(Some(refused), Edit::Settle(span, until));
            assert(unconfirmed == Ok(None));
            let delayed = live_send_requires_preparation(Some(refused), span, Live::Retry);
            assert(!delayed);
            let reopened = decide(Some(refused), Edit::Send(span, Live::Prepared));
            assert(reopened matches Ok(Some(row)) && row.state == First(later));
            if let Ok(Some(reopened)) = reopened {
                let stale = decide(Some(reopened), Edit::Withdraw(owner));
                assert(stale == Ok(Some(reopened)));
            }
        }
    }
}

/// One entry per linearized row decision. Refusals and malformed offers
/// leave the row unchanged. A lost CAS is recomputed before taking effect.
spec fn replay<D>(edits: Seq<Edit<D>>, n: int) -> Option<Row<D>>
    recommends 0 <= n <= edits.len(),
    decreases n,
{
    if n <= 0 { None } else {
        let before = replay(edits, n - 1);
        match result(before, edits[n - 1]) {
            Ok(Some(row)) => Some(row),
            _ => before,
        }
    }
}

/// Within one row lifetime, evidence can only strengthen. The terminal
/// phase can only settle, and the first settlement deadline is permanent.
proof fn terminal_and_settlement_persist<D>(edits: Seq<Edit<D>>, n: int, m: int)
    requires 0 <= n <= m <= edits.len(),
    ensures
        replay(edits, m) matches Some(row) ==> sound(row),
        replay(edits, n) matches Some(before) ==> (
            replay(edits, m) matches Some(after) && refines(after.extent, before.extent)),
        phase(replay(edits, n)) matches Some(Settled(_)) ==> phase(replay(edits, m)) == phase(replay(edits, n)),
        phase(replay(edits, n)) == Some(Terminal) ==> (
            phase(replay(edits, m)) == Some(Terminal) || (phase(replay(edits, m)) matches Some(Settled(_)))
        ),
    decreases m,
{
    if m > 0 {
        terminal_and_settlement_persist(edits, if n == m { m - 1 } else { n }, m - 1);
        let before = replay(edits, m - 1);
        if let Ok(Some(row)) = result(before, edits[m - 1]) {
            row_preserves_evidence(before, edits[m - 1], row);
        }
    }
}

/// The source of a live retry is the successful preparation that began
/// this continuous interval of authority on this very span.
proof fn preparation_source<D>(edits: Seq<Edit<D>>, n: int, row: Row<D>) -> (i: int)
    requires 0 <= n <= edits.len(), replay(edits, n) == Some(row), authorized(Some(row.state)),
    ensures
        0 <= i < n,
        !authorized(phase(replay(edits, i))),
        edits[i] matches Edit::Send(span, Live::Prepared) && valid(span) && refines(row.extent, span)
            && (replay(edits, i + 1) matches Some(first) && first.extent == span && first.state is First),
        forall|j: int| i < j <= n ==> authorized(phase(#[trigger] replay(edits, j))),
    decreases n,
{
    assert(n > 0);
    let before = replay(edits, n - 1);
    if authorized(phase(before)) {
        terminal_and_settlement_persist(edits, n - 1, n);
        let i = preparation_source(edits, n - 1, before.unwrap());
        assert forall|j: int| i < j <= n implies authorized(phase(#[trigger] replay(edits, j))) by {
            if j < n { assert(j <= n - 1); }
        }
        i
    } else {
        row_preserves_evidence(before, edits[n - 1], row);
        assert(edits[n - 1] matches Edit::Send(_, Live::Prepared));
        n - 1
    }
}

/// The first accepted acknowledgement fixes a deadline for this precise
/// recovery span even when later edits supply stronger ancestry.
proof fn settlement_source<D>(edits: Seq<Edit<D>>, n: int, row: Row<D>, deadline: D) -> (i: int)
    requires 0 <= n <= edits.len(), replay(edits, n) == Some(row), row.state == Settled(deadline),
    ensures
        0 <= i < n,
        edits[i] matches Edit::Settle(span, until) && until == deadline && valid(span) && refines(row.extent, span),
        replay(edits, i) is Some,
        !(phase(replay(edits, i)) matches Some(Withdrawn(_))),
        forall|j: int| 0 <= j <= i ==> !(phase(#[trigger] replay(edits, j)) matches Some(Settled(_))),
        forall|j: int| i < j <= n ==> phase(#[trigger] replay(edits, j)) == Some(Settled(deadline)),
    decreases n,
{
    assert(n > 0);
    let before = replay(edits, n - 1);
    if phase(before) matches Some(Settled(_)) {
        terminal_and_settlement_persist(edits, n - 1, n);
        let i = settlement_source(edits, n - 1, before.unwrap(), deadline);
        assert forall|j: int| i < j <= n implies phase(#[trigger] replay(edits, j)) == Some(Settled(deadline)) by {
            if j < n { assert(j <= n - 1); }
        }
        i
    } else {
        row_preserves_evidence(before, edits[n - 1], row);
        assert forall|j: int| 0 <= j <= n - 1 implies
            !(phase(#[trigger] replay(edits, j)) matches Some(Settled(_))) by {
            terminal_and_settlement_persist(edits, j, n - 1);
        }
        n - 1
    }
}

spec fn pending_work<D>(state: Option<SegmentRetirementState<D>>) -> bool {
    state matches Some(s) && !(s is Withdrawn) && !(s is Settled)
}

spec fn lease<D>(state: Option<SegmentRetirementState<D>>) -> Option<D> {
    match state {
        Some(Settled(until)) => Some(until),
        _ => None,
    }
}

spec fn after_reentry<D>(state: Option<SegmentRetirementState<D>>, span: SegmentExtent, id: u128) -> bool {
    let next_sender = next(state, Edit::Send(span, Live::Prepared));
    pending_work(next(next_sender, Edit::Withdraw(id)))
}

/// For a fixed extent, distinguish phases using only presence, pending
/// work, lease readback, retry, fresh preparation and a delayed withdrawal
/// carrying a generation, before or after a fresh request.
proof fn phase_observations_separate<D>(
    span: SegmentExtent, left: Option<SegmentRetirementState<D>>, right: Option<SegmentRetirementState<D>>,
)
    requires
        (left is Some) == (right is Some),
        pending_work(left) == pending_work(right),
        lease(left) == lease(right),
        authorized(next(left, Edit::Send(span, Live::Retry))) == authorized(next(right, Edit::Send(span, Live::Retry))),
        authorized(next(left, Edit::Send(span, Live::Prepared))) == authorized(next(right, Edit::Send(span, Live::Prepared))),
        forall|id: u128| pending_work(#[trigger] next(left, Edit::<D>::Withdraw(id)))
            == pending_work(next(right, Edit::<D>::Withdraw(id))),
        forall|id: u128| #[trigger] after_reentry(left, span, id) == after_reentry(right, span, id),
    ensures left == right,
{
    if let Some(Withdrawn(a)) = left {
        if a < u128::MAX {
            let id = (a + 1) as u128;
            assert(after_reentry(left, span, id) == after_reentry(right, span, id));
        }
    }
    if let Some(First(a)) = left {
        assert(!pending_work(next(left, Edit::<D>::Withdraw(a))));
    }
    if let Some(First(b)) = right {
        assert(pending_work(next(left, Edit::<D>::Withdraw(b)))
            == pending_work(next(right, Edit::<D>::Withdraw(b))));
    }
}


/// A complete description is either the local beginning or a segment
/// naming its local parent. Unknown observations constrain only the span.
spec fn describes(observed: SegmentExtent, actual: SegmentExtent) -> bool {
    &&& actual.begins_log != (actual.predecessor is Some)
    &&& 1 <= actual.base <= actual.end + 1
    &&& observed == actual || (
        !observed.begins_log && observed.predecessor is None
        && observed.base == actual.base && observed.end == actual.end)
}

spec fn completes(old: SegmentExtent, new: SegmentExtent) -> bool {
    forall|actual: SegmentExtent| #[trigger] describes(new, actual) ==> describes(old, actual)
}

/// The order used by the executable check is exactly reverse inclusion
/// of the complete descriptions that remain possible. A single concrete
/// completion distinguishes any rejected refinement.
proof fn extent_refinement_is_observational(old: SegmentExtent, new: SegmentExtent)
    requires valid(old), valid(new),
    ensures refines(new, old) == completes(old, new),
{
    if refines(new, old) {
        assert forall|actual: SegmentExtent| #[trigger] describes(new, actual)
            implies describes(old, actual) by {}
    } else {
        let probe = if new.begins_log || new.predecessor is Some {
            new
        } else if old.begins_log {
            SegmentExtent { predecessor: Some(0), ..new }
        } else {
            SegmentExtent { begins_log: true, ..new }
        };
        assert(describes(new, probe));
        assert(!describes(old, probe));
    }
}

/// A successful CAS excludes exactly the descriptions inconsistent with
/// either source of evidence, including settlement on an earlier reading.
proof fn row_preserves_evidence<D>(old: Option<Row<D>>, edit: Edit<D>, after: Row<D>)
    requires result(old, edit) == Ok(Some(after)),
    ensures
        sound(after),
        Some(after.state) == next(phase(old), edit),
        old matches Some(before) ==> sound(before) && refines(after.extent, before.extent),
        evidence(edit) matches Some(span) ==> valid(span) && refines(after.extent, span),
        edit matches Edit::Send(span, _) ==> after.extent == span,
        forall|actual: SegmentExtent| #[trigger] describes(after.extent, actual) == (
            (old matches Some(before) ==> describes(before.extent, actual))
            && (evidence(edit) matches Some(span) ==> describes(span, actual))),
{
    assert forall|actual: SegmentExtent| #[trigger] describes(after.extent, actual) == (
        (old matches Some(before) ==> describes(before.extent, actual))
        && (evidence(edit) matches Some(span) ==> describes(span, actual))) by {}
}

/// Settlement must refer to the recovery span just acknowledged. It can
/// strengthen an unknown link or retain stronger evidence in the journal.
fn settlement_requires_matching_span<D: Copy>(
    old: Row<D>, span: SegmentExtent, until: D,
) -> (installed: bool)
    ensures installed == (
        sound(old) && valid(span) && !(old.state is Withdrawn)
        && old.extent.base == span.base && old.extent.end == span.end
        && (old.extent.begins_log ==> span.predecessor is None)
        && (span.begins_log ==> old.extent.predecessor is None)
        && (old.extent.predecessor is Some && span.predecessor is Some
            ==> old.extent.predecessor == span.predecessor)),
{
    match decide(Some(old), Edit::Settle(span, until)) {
        Ok(Some(row)) => {
            assert(row.state is Settled);
            assert(old.state is Settled ==> row.state == old.state);
            assert(!(old.state is Settled) ==> row.state == Settled(until));
            true
        },
        _ => false,
    }
}


spec fn readable<D>(row: Row<D>, span: SegmentExtent) -> bool {
    valid(span) && (span.begins_log || span.predecessor is Some) && refines(span, row.extent)
}

/// The exact read in the production caller realizes the description
/// probes. A claimed beginning with a named predecessor is never a probe.
fn complete_read<D: Copy>(row: Row<D>, span: SegmentExtent) -> (out: bool)
    requires sound(row), span.begins_log || span.predecessor is Some,
    ensures out == describes(row.extent, span), out == readable(row, span),
{
    extent_matches(row.extent, span)
}

spec fn permits<D>(row: Row<D>, span: SegmentExtent, live: Live) -> bool {
    result(Some(row), Edit::Send(span, live)) matches Ok(Some(after)) && authorized(Some(after.state))
}

spec fn work_after_withdrawal<D>(row: Row<D>, owner: u128) -> bool {
    result(Some(row), Edit::Withdraw(owner)) matches Ok(Some(after)) && pending_work(Some(after.state))
}

spec fn reentered_work<D>(row: Row<D>, span: SegmentExtent, owner: u128) -> bool {
    result(Some(row), Edit::Send(span, Live::Prepared)) matches Ok(Some(after))
        && work_after_withdrawal(after, owner)
}

/// Presence distinguishes a missing row. Among present rows these probes
/// suffice without directly observing the phase, span, or owner token.
/// The caller may present any complete authenticated segment description
/// and any delayed first sender withdrawal in this one-key language.
proof fn row_observations_separate<D>(left: Row<D>, right: Row<D>)
    requires
        sound(left), sound(right),
        pending_work(Some(left.state)) == pending_work(Some(right.state)),
        lease(Some(left.state)) == lease(Some(right.state)),
        forall|span: SegmentExtent| #[trigger] readable(left, span) == readable(right, span),
        forall|span: SegmentExtent| #[trigger] permits(left, span, Live::Retry) == permits(right, span, Live::Retry),
        forall|span: SegmentExtent| #[trigger] permits(left, span, Live::Prepared) == permits(right, span, Live::Prepared),
        forall|id: u128| #[trigger] work_after_withdrawal(left, id) == work_after_withdrawal(right, id),
        forall|span: SegmentExtent, id: u128| #[trigger] reentered_work(left, span, id) == reentered_work(right, span, id),
    ensures left == right,
{
    assert forall|span: SegmentExtent| #[trigger] describes(left.extent, span) == describes(right.extent, span) by {
        assert(readable(left, span) == readable(right, span));
    }
    extent_refinement_is_observational(left.extent, right.extent);
    extent_refinement_is_observational(right.extent, left.extent);
    assert(left.extent == right.extent);
    let span = left.extent;
    assert(permits(left, span, Live::Retry) == permits(right, span, Live::Retry));
    assert(permits(left, span, Live::Prepared) == permits(right, span, Live::Prepared));
    assert forall|id: u128| pending_work(#[trigger] next(Some(left.state), Edit::<D>::Withdraw(id)))
        == pending_work(next(Some(right.state), Edit::<D>::Withdraw(id))) by {
        assert(work_after_withdrawal(left, id) == work_after_withdrawal(right, id));
    }
    assert forall|id: u128| #[trigger] after_reentry(Some(left.state), span, id)
        == after_reentry(Some(right.state), span, id) by {
        assert(reentered_work(left, span, id) == reentered_work(right, span, id));
    }
    phase_observations_separate(span, Some(left.state), Some(right.state));
}

/// A checked successor can still name an exact span after its predecessor
/// stopped answering. The tagged row alone retains any earlier ancestry.
/// Substituting an older range would admit an inconsistent history.
fn named_terminal_requires_checked_span<D: Copy>(
    old: Option<Row<D>>, base: u64, end: u64,
) -> (out: Option<Row<D>>)
    ensures
        (out is Some) == (1 <= base <= end + 1
            && (old matches Some(row) ==> sound(row) && row.extent.base == base && row.extent.end == end)),
        out matches Some(after) ==> {
            &&& after.extent.base == base && after.extent.end == end
            &&& old matches Some(before) ==> after.extent == before.extent
            &&& old is None ==> !after.extent.begins_log && after.extent.predecessor is None
            &&& after.state is Terminal || after.state is Settled
            &&& lease(phase(old)) == lease(Some(after.state))
        },
{
    let span = SegmentExtent { base, end, begins_log: false, predecessor: None };
    match decide(old, Edit::End(span)) {
        Ok(row) => row,
        Err(_) => None,
    }
}



/// This order is mathematical only. No extra version field is stored.
/// A withdrawal consumes the odd position following the matching send.
/// Shared, Terminal and Settled close the generation counter forever.
spec fn rank<D>(state: Option<SegmentRetirementState<D>>) -> int {
    match state {
        None => 0,
        Some(Pending) => 1,
        Some(First(generation)) => 2 * generation + 2,
        Some(Withdrawn(generation)) => 2 * generation + 3,
        Some(Shared) => 2 * (u128::MAX as int) + 4,
        Some(Terminal) => 2 * (u128::MAX as int) + 5,
        Some(Settled(_)) => 2 * (u128::MAX as int) + 6,
    }
}

/// A changed phase strictly advances even at the last generation.
/// Equality of the order alone would not distinguish two deadlines.
proof fn phase_advances<D>(before: Option<SegmentRetirementState<D>>, edit: Edit<D>, after: SegmentRetirementState<D>)
    requires next(before, edit) == Some(after),
    ensures before == Some(after) || rank(before) < rank(Some(after)),
{
}

proof fn rank_is_monotone<D>(edits: Seq<Edit<D>>, start: int, n: int)
    requires 0 <= start <= n <= edits.len(),
    ensures
        phase(replay(edits, start)) == phase(replay(edits, n))
            || rank(phase(replay(edits, start))) < rank(phase(replay(edits, n))),
    decreases n - start,
{
    if start < n {
        rank_is_monotone(edits, start, n - 1);
        let before = replay(edits, n - 1);
        if let Ok(Some(row)) = result(before, edits[n - 1]) {
            row_preserves_evidence(before, edits[n - 1], row);
            phase_advances(phase(before), edits[n - 1], row.state);
        }
    }
}

/// A changed row never regains its earlier value. Conditional storage
/// delivery can therefore use a value comparison even when an identical
/// value would have reused its tag.
proof fn no_row_aba<D>(edits: Seq<Edit<D>>, start: int, mid: int, end: int)
    requires
        0 <= start <= mid <= end <= edits.len(),
        replay(edits, start) == replay(edits, end),
    ensures replay(edits, mid) == replay(edits, start),
{
    rank_is_monotone(edits, start, mid);
    rank_is_monotone(edits, mid, end);
    terminal_and_settlement_persist(edits, start, mid);
    terminal_and_settlement_persist(edits, mid, end);
}

/// After a successful withdrawal, a fresh execution of that refusal
/// cannot affect a later registration. This handles a caller that
/// reconstructs a new compare from a stale generation after a crash.
proof fn stale_withdrawal_is_inert<D>(edits: Seq<Edit<D>>, start: int, n: int, generation: u128)
    requires
        0 <= start <= n <= edits.len(),
        phase(replay(edits, start)) == Some(Withdrawn(generation)),
    ensures
        result(replay(edits, n), Edit::Withdraw(generation)) == Ok(replay(edits, n)),
        phase(replay(edits, n)) matches Some(First(later)) ==> later > generation,
{
    rank_is_monotone(edits, start, n);
    terminal_and_settlement_persist(edits, start, n);
}



/// Count successful starts of a new interval of live authority. Duplicate
/// deliveries, failed proposals and competing sends consume no generation.
spec fn starts<D>(edits: Seq<Edit<D>>, n: int) -> int
    recommends 0 <= n <= edits.len(),
    decreases n,
{
    if n <= 0 { 0 } else {
        let earlier = starts(edits, n - 1);
        if !authorized(phase(replay(edits, n - 1))) && authorized(phase(replay(edits, n))) {
            earlier + 1
        } else {
            earlier
        }
    }
}

proof fn generation_counts_starts<D>(edits: Seq<Edit<D>>, n: int)
    requires 0 <= n <= edits.len(),
    ensures
        0 <= starts(edits, n) <= u128::MAX + 1,
        match phase(replay(edits, n)) {
            None | Some(Pending) => starts(edits, n) == 0,
            Some(First(id)) | Some(Withdrawn(id)) => starts(edits, n) == id + 1,
            _ => true,
        },
    decreases n,
{
    if n > 0 {
        generation_counts_starts(edits, n - 1);
        let before = replay(edits, n - 1);
        if let Ok(Some(row)) = result(before, edits[n - 1]) {
            row_preserves_evidence(before, edits[n - 1], row);
        }
    }
}

spec fn refusal_run(span: SegmentExtent) -> Seq<Edit<i64>> {
    Seq::new(2 * (u128::MAX as nat + 1), |i: int|
        if i % 2 == 0 { Edit::Send(span, Live::Prepared) }
        else { Edit::Withdraw((i / 2) as u128) })
}

spec fn fixed_span(span: SegmentExtent, state: SegmentRetirementState<i64>) -> Row<i64> {
    Row { format: crate::retirement::SEGMENT_RETIREMENT_FORMAT, extent: span, state }
}

/// Repeated definite refusals reach every generation for one fixed range.
proof fn refusal_run_reaches(span: SegmentExtent, id: u128)
    requires valid(span),
    ensures
        replay(refusal_run(span), 2 * id + 1) == Some(fixed_span(span, First(id))),
        replay(refusal_run(span), 2 * id + 2) == Some(fixed_span(span, Withdrawn(id))),
    decreases id,
{
    let edits = refusal_run(span);
    let at = 2 * id;
    if id > 0 {
        refusal_run_reaches(span, (id - 1) as u128);
        assert(replay(edits, at) == Some(fixed_span(span, Withdrawn((id - 1) as u128))));
    } else {
        assert(replay(edits, at) is None);
    }
    assert(edits[at] == Edit::Send(span, Live::Prepared));
    assert(edits[at + 1] == Edit::Withdraw(id));
    assert(replay(edits, at + 1) == Some(fixed_span(span, First(id))));
}

/// Exhaustion is tight and leaves the terminal path available. There is
/// no wraparound or assumption that an old RPC has been cancelled.
proof fn exhausted_live_generation(span: SegmentExtent)
    requires valid(span),
    ensures
        starts(refusal_run(span), refusal_run(span).len() as int) == u128::MAX + 1,
        result(replay(refusal_run(span), refusal_run(span).len() as int),
            Edit::Send(span, Live::Prepared)) == Ok(None),
        result(replay(refusal_run(span), refusal_run(span).len() as int),
            Edit::End(span)) == Ok(Some(fixed_span(span, Terminal))),
{
    refusal_run_reaches(span, u128::MAX);
    generation_counts_starts(refusal_run(span), refusal_run(span).len() as int);
}

/// Any representation that answers delayed withdrawal observations on
/// these reachable prefixes needs at least 2^128 distinguishable values.
proof fn generations_require_distinct_states<K>(
    span: SegmentExtent, encode: spec_fn(Row<i64>) -> K, probe: spec_fn(K, u128) -> bool, a: u128, b: u128,
)
    requires
        valid(span), a != b,
        forall|g: u128, id: u128| #[trigger] probe(encode(fixed_span(span, First(g))), id)
            == work_after_withdrawal(fixed_span(span, First(g)), id),
    ensures
        encode(fixed_span(span, First(a))) != encode(fixed_span(span, First(b))),
        replay(refusal_run(span), 2 * a + 1) == Some(fixed_span(span, First(a))),
        replay(refusal_run(span), 2 * b + 1) == Some(fixed_span(span, First(b))),
{
    refusal_run_reaches(span, a);
    refusal_run_reaches(span, b);
    assert(!probe(encode(fixed_span(span, First(a))), a));
    assert(probe(encode(fixed_span(span, First(b))), a));
}

/// A serialized proposal computed against an earlier tagged read. It can
/// be delayed, duplicated or delivered after its originating process died.
/// The wire codec and provider comparison must preserve the decoded row.
struct Proposal<D> {
    expected: Option<Row<D>>,
    edit: Edit<D>,
    proposed: Row<D>,
}

spec fn issued<D>(request: Proposal<D>) -> bool {
    &&& result(request.expected, request.edit) == Ok(Some(request.proposed))
    &&& request.expected != Some(request.proposed)
}

spec fn issued_history<D>(deliveries: Seq<Option<Proposal<D>>>) -> bool {
    forall|i: int| 0 <= i < deliveries.len() ==> (
        #[trigger] deliveries[i] matches Some(request) ==> issued(request))
}

spec fn install<D>(prior: Option<Row<D>>, delivery: Option<Proposal<D>>) -> Option<Row<D>> {
    match delivery {
        Some(request) if request.expected == prior => Some(request.proposed),
        _ => prior,
    }
}

/// None covers a crash, an unexecuted request, or an extra conflict due
/// to a stronger provider comparison. A committed request is included
/// regardless of whether its reply survived cancellation or timeout.
spec fn stored<D>(deliveries: Seq<Option<Proposal<D>>>, n: int) -> Option<Row<D>>
    recommends 0 <= n <= deliveries.len(),
    decreases n,
{
    if n <= 0 { None } else {
        install(stored(deliveries, n - 1), deliveries[n - 1])
    }
}

/// Project precisely the effective edits, excluding unexecuted deliveries
/// and failed comparisons. There are no synthetic send or receipt events.
spec fn committed<D>(deliveries: Seq<Option<Proposal<D>>>, n: int) -> Seq<Edit<D>>
    recommends 0 <= n <= deliveries.len(),
    decreases n,
{
    if n <= 0 { Seq::empty() } else {
        let prefix = committed(deliveries, n - 1);
        match deliveries[n - 1] {
            Some(request) if request.expected == stored(deliveries, n - 1) => prefix.push(request.edit),
            _ => prefix,
        }
    }
}

proof fn replay_ignores_later_edits<D>(edits: Seq<Edit<D>>, edit: Edit<D>, n: int)
    requires 0 <= n <= edits.len(),
    ensures replay(edits.push(edit), n) == replay(edits, n),
    decreases n,
{
    if n > 0 {
        replay_ignores_later_edits(edits, edit, n - 1);
        assert(edits.push(edit)[n - 1] == edits[n - 1]);
    }
}

/// All physical prefixes of one delivery trace are observations of a
/// single logical history. A changed proposal arrived at the very row
/// against which its permission and evidence were previously computed.
proof fn delivery_refines_replay<D>(deliveries: Seq<Option<Proposal<D>>>, i: int, n: int)
    requires issued_history(deliveries), 0 <= i <= n <= deliveries.len(),
    ensures
        committed(deliveries, i).len() <= committed(deliveries, n).len() <= n,
        stored(deliveries, i) == replay(committed(deliveries, n), committed(deliveries, i).len() as int),
    decreases n,
{
    if n > 0 {
        let prior = n - 1;
        let prefix = committed(deliveries, prior);
        delivery_refines_replay(deliveries, if i < n { i } else { prior }, prior);
        if let Some(request) = deliveries[prior] {
            assert(issued(request));
            if request.expected == stored(deliveries, prior) {
                if i < n {
                    replay_ignores_later_edits(prefix, request.edit, committed(deliveries, i).len() as int);
                } else {
                    replay_ignores_later_edits(prefix, request.edit, prefix.len() as int);
                    assert(prefix.push(request.edit)[prefix.len() as int] == request.edit);
                    assert(stored(deliveries, n) == Some(request.proposed));
                }
            }
        }
    }
}

/// Recover the actual delivered proposal at a logical ordinal. Conflicts,
/// dropped requests and other stutters occupy physical slots only.
proof fn committed_source<D>(deliveries: Seq<Option<Proposal<D>>>, n: int, ordinal: int) -> (i: int)
    requires 0 <= n <= deliveries.len(), 0 <= ordinal < committed(deliveries, n).len(),
    ensures
        0 <= i < n,
        deliveries[i] matches Some(request)
            && request.expected == stored(deliveries, i)
            && request.edit == committed(deliveries, n)[ordinal],
        committed(deliveries, i).len() == ordinal,
        committed(deliveries, i + 1).len() == ordinal + 1,
    decreases n,
{
    assert(n > 0);
    let prefix = committed(deliveries, n - 1);
    if ordinal < prefix.len() {
        let i = committed_source(deliveries, n - 1, ordinal);
        if let Some(request) = deliveries[n - 1] {
            assert(prefix.push(request.edit)[ordinal] == prefix[ordinal]);
        }
        i
    } else {
        n - 1
    }
}

/// No delayed duplicate of a mutating write can match after its earlier
/// success. This includes first registration, readmission and withdrawal.
/// No uniqueness of caller tokens or of tags on equal bytes is assumed.
proof fn duplicate_delivery_is_inert<D>(
    deliveries: Seq<Option<Proposal<D>>>, i: int, j: int, request: Proposal<D>,
)
    requires
        issued_history(deliveries), 0 <= i < j < deliveries.len(),
        deliveries[i] == Some(request), deliveries[j] == Some(request),
        stored(deliveries, i) == request.expected,
    ensures
        stored(deliveries, i + 1) == Some(request.proposed),
        stored(deliveries, j) != request.expected,
        stored(deliveries, j + 1) == stored(deliveries, j),
{
    assert(issued(request));
    assert(stored(deliveries, i + 1) == Some(request.proposed));
    delivery_refines_replay(deliveries, i, i + 1);
    delivery_refines_replay(deliveries, i, j);
    delivery_refines_replay(deliveries, i + 1, j);
    delivery_refines_replay(deliveries, j, j);
    if stored(deliveries, j) == request.expected {
        no_row_aba(committed(deliveries, j),
            committed(deliveries, i).len() as int, committed(deliveries, i + 1).len() as int,
            committed(deliveries, j).len() as int);
        assert(false);
    }
}

/// Project the database lease register to the facts needed for live
/// registration. The transition records storage effects at delivery,
/// even if a future was cancelled or its caller never learned the reply.
enum LeaseState { Missing, Open, Sealed }

enum LeaseEvent {
    /// An actual positive read, independent of later response delivery.
    Read,
    /// A reported miss may be ambiguous. It never suffices by itself.
    Miss,
    /// A conditional creation after a miss.
    CreateOpen,
    /// An open-to-open replacement, including delayed comparisons.
    ReplaceOpen,
    /// A successful permanent disposal seal.
    Seal,
    Sweep,
    /// Registration, crash, timeout, conflict, or other local work.
    Other,
}

spec fn lease_effect(state: LeaseState, event: LeaseEvent) -> LeaseState {
    match event {
        LeaseEvent::Seal => LeaseState::Sealed,
        LeaseEvent::CreateOpen if state is Missing => LeaseState::Open,
        LeaseEvent::ReplaceOpen if state is Open => LeaseState::Open,
        _ => state,
    }
}

spec fn lease_before(events: Seq<LeaseEvent>, n: int) -> LeaseState
    recommends 0 <= n <= events.len(),
    decreases n,
{
    if n <= 0 { LeaseState::Missing }
    else { lease_effect(lease_before(events, n - 1), events[n - 1]) }
}

spec fn proves_open(state: LeaseState, event: LeaseEvent) -> bool {
    match event {
        LeaseEvent::Read => state is Open,
        LeaseEvent::CreateOpen => state is Missing,
        _ => false,
    }
}

spec fn swept(events: Seq<LeaseEvent>, i: int) -> bool
    recommends 0 <= i < events.len(),
{
    events[i] is Sweep && lease_before(events, i) is Sealed
}

proof fn sealed_lease_cannot_reopen(events: Seq<LeaseEvent>, start: int, n: int)
    requires 0 <= start <= n <= events.len(), lease_before(events, start) is Sealed,
    ensures lease_before(events, n) is Sealed,
    decreases n - start,
{
    if start < n { sealed_lease_cannot_reopen(events, start, n - 1); }
}

/// Every genuine open witness after the row decision puts registration
/// in the original unswept lifetime. This concerns the decision point.
/// The RPC itself may remain in flight past the seal.
proof fn registration_before_sweep(events: Seq<LeaseEvent>, registration: int, witness: int)
    requires
        0 <= registration < witness < events.len(),
        proves_open(lease_before(events, witness), events[witness]),
    ensures
        lease_effect(lease_before(events, witness), events[witness]) is Open,
        forall|i: int| 0 <= i <= registration ==> !#[trigger] swept(events, i),
        forall|i: int| 0 <= i <= witness ==> !(#[trigger] lease_before(events, i) is Sealed),
{
    assert forall|i: int| 0 <= i <= witness implies !(#[trigger] lease_before(events, i) is Sealed) by {
        if lease_before(events, i) is Sealed { sealed_lease_cannot_reopen(events, i, witness); }
    }
}

/// Checking at the start of a call admits a stale registration after
/// the sweep. The same schedule cannot pass a fresh post-registration
/// check, even when the provider reports a miss followed by a late create.
proof fn early_open_cannot_guard_a_late_registration() {
    let events = seq![LeaseEvent::CreateOpen, LeaseEvent::Read, LeaseEvent::Seal, LeaseEvent::Sweep,
        LeaseEvent::Other, LeaseEvent::Miss, LeaseEvent::CreateOpen, LeaseEvent::Read];
    reveal_with_fuel(lease_before, 9);
    assert(proves_open(lease_before(events, 1), events[1]));
    assert(swept(events, 3));
    assert(!proves_open(lease_before(events, 5), events[5]));
    assert(!proves_open(lease_before(events, 6), events[6]));
    assert(!proves_open(lease_before(events, 7), events[7]));
}


/// Both streams share physical delivery positions. A journal sweep
/// can remove a row. A late creation can then put a row back.
spec fn journal<D>(leases: Seq<LeaseEvent>, deliveries: Seq<Option<Proposal<D>>>, n: int) -> Option<Row<D>>
    recommends 0 <= n <= deliveries.len() == leases.len(),
    decreases n,
{
    if n <= 0 { None }
    else if swept(leases, n - 1) { None }
    else { install(journal(leases, deliveries, n - 1), deliveries[n - 1]) }
}

proof fn before_sweep<D>(leases: Seq<LeaseEvent>, deliveries: Seq<Option<Proposal<D>>>, n: int)
    requires
        0 <= n <= deliveries.len() == leases.len(),
        forall|i: int| 0 <= i < n ==> !#[trigger] swept(leases, i),
    ensures journal(leases, deliveries, n) == stored(deliveries, n),
    decreases n,
{
    if n > 0 { before_sweep(leases, deliveries, n - 1); }
}

/// The async caller can avoid a write when the exact row is unchanged.
/// Otherwise a matching delivery must have installed its proposal.
spec fn registration<D>(
    prior: Option<Row<D>>, delivery: Option<Proposal<D>>, span: SegmentExtent, live: Live, row: Row<D>,
) -> bool {
    &&& result(prior, Edit::Send(span, live)) == Ok(Some(row))
    &&& authorized(Some(row.state))
    &&& if prior == Some(row) { delivery is None }
        else { delivery == Some(Proposal { expected: prior, edit: Edit::Send(span, live), proposed: row }) }
}

/// An authorized live RPC traces back to an effective prepared proposal
/// on this very range, continuously live since that physical delivery.
/// The sweep and subsequent late creations may occur anywhere else.
proof fn prepared_delivery_before_send<D>(
    leases: Seq<LeaseEvent>, deliveries: Seq<Option<Proposal<D>>>, send: int, witness: int,
    span: SegmentExtent, live: Live, row: Row<D>,
) -> (source: int)
    requires
        0 <= send < witness < leases.len() == deliveries.len(),
        issued_history(deliveries),
        registration(journal(leases, deliveries, send), deliveries[send], span, live, row),
        proves_open(lease_before(leases, witness), leases[witness]),
    ensures
        0 <= source <= send,
        live is Retry ==> source < send,
        row.extent == span,
        journal(leases, deliveries, send + 1) == Some(row),
        forall|i: int| 0 <= i <= send ==> !#[trigger] swept(leases, i),
        deliveries[source] matches Some(request)
            && request.expected == journal(leases, deliveries, source)
            && (request.edit matches Edit::Send(prepared, Live::Prepared) && refines(span, prepared))
            && (request.proposed.state is First)
            && journal(leases, deliveries, source + 1) == Some(request.proposed),
        !authorized(phase(journal(leases, deliveries, source))),
        forall|k: int| source < k <= send + 1 ==> authorized(phase(#[trigger] journal(leases, deliveries, k))),
{
    let n = send + 1;
    registration_before_sweep(leases, send, witness);
    before_sweep(leases, deliveries, send);
    before_sweep(leases, deliveries, n);
    row_preserves_evidence(stored(deliveries, send), Edit::Send(span, live), row);
    assert(stored(deliveries, n) == Some(row));
    let edits = committed(deliveries, n);
    delivery_refines_replay(deliveries, n, n);
    let ordinal = preparation_source(edits, edits.len() as int, row);
    let i = committed_source(deliveries, n, ordinal);
    before_sweep(leases, deliveries, i);
    before_sweep(leases, deliveries, i + 1);
    delivery_refines_replay(deliveries, i, n);
    delivery_refines_replay(deliveries, i + 1, n);
    if let Some(request) = deliveries[i] {
        assert(stored(deliveries, i + 1) == Some(request.proposed));
    }
    assert forall|k: int| i < k <= n implies authorized(phase(#[trigger] journal(leases, deliveries, k))) by {
        before_sweep(leases, deliveries, k);
        delivery_refines_replay(deliveries, i + 1, k);
        delivery_refines_replay(deliveries, k, n);
    }
    i
}


/// Before the first physical sweep, every deadline read from the journal
/// comes from the first actually installed settlement for that span.
/// No later observation, delayed write or failed request changes it.
proof fn settlement_from_delivery<D>(
    leases: Seq<LeaseEvent>, deliveries: Seq<Option<Proposal<D>>>, n: int, row: Row<D>, deadline: D,
) -> (source: int)
    requires
        0 <= n <= deliveries.len() == leases.len(),
        issued_history(deliveries),
        forall|i: int| 0 <= i < n ==> !#[trigger] swept(leases, i),
        journal(leases, deliveries, n) == Some(row),
        row.state == Settled(deadline),
    ensures
        0 <= source < n,
        deliveries[source] matches Some(request)
            && request.expected == journal(leases, deliveries, source)
            && (request.edit matches Edit::Settle(span, until)
                && until == deadline && valid(span) && refines(row.extent, span))
            && request.proposed.state == Settled(deadline)
            && journal(leases, deliveries, source + 1) == Some(request.proposed),
        journal(leases, deliveries, source) matches Some(before) && !(before.state is Withdrawn),
        forall|k: int| 0 <= k <= source ==>
            !(phase(#[trigger] journal(leases, deliveries, k)) matches Some(Settled(_))),
        forall|k: int| source < k <= n ==>
            phase(#[trigger] journal(leases, deliveries, k)) == Some(Settled(deadline)),
{
    before_sweep(leases, deliveries, n);
    delivery_refines_replay(deliveries, n, n);
    let edits = committed(deliveries, n);
    let ordinal = settlement_source(edits, edits.len() as int, row, deadline);
    let i = committed_source(deliveries, n, ordinal);
    before_sweep(leases, deliveries, i);
    before_sweep(leases, deliveries, i + 1);
    delivery_refines_replay(deliveries, i, n);
    delivery_refines_replay(deliveries, i + 1, n);
    if let Some(request) = deliveries[i] {
        assert(stored(deliveries, i + 1) == Some(request.proposed));
    }
    assert forall|k: int| 0 <= k <= i implies
        !(phase(#[trigger] journal(leases, deliveries, k)) matches Some(Settled(_))) by {
        before_sweep(leases, deliveries, k);
        delivery_refines_replay(deliveries, k, i);
        delivery_refines_replay(deliveries, k, n);
    }
    assert forall|k: int| i < k <= n implies
        phase(#[trigger] journal(leases, deliveries, k)) == Some(Settled(deadline)) by {
        before_sweep(leases, deliveries, k);
        delivery_refines_replay(deliveries, i + 1, k);
        delivery_refines_replay(deliveries, k, n);
    }
    i
}

/// A read and a later check may be separated by any number of further
/// comparisons, refinements, lost replies and duplicate deliveries.
proof fn settlement_through_readback<D>(
    leases: Seq<LeaseEvent>, deliveries: Seq<Option<Proposal<D>>>,
    at: int, n: int, row: Row<D>, deadline: D,
)
    requires
        0 <= at <= n <= deliveries.len() == leases.len(),
        issued_history(deliveries),
        forall|i: int| 0 <= i < n ==> !#[trigger] swept(leases, i),
        journal(leases, deliveries, at) == Some(row),
        row.state == Settled(deadline),
    ensures
        journal(leases, deliveries, n) matches Some(after)
            && after.state == Settled(deadline) && refines(after.extent, row.extent),
{
    before_sweep(leases, deliveries, at);
    before_sweep(leases, deliveries, n);
    delivery_refines_replay(deliveries, at, n);
    delivery_refines_replay(deliveries, n, n);
    let edits = committed(deliveries, n);
    terminal_and_settlement_persist(edits, committed(deliveries, at).len() as int, edits.len() as int);
}

/// An asynchronous listing supplies keys. Each fresh object read can
/// observe a different prefix of the same delivery history for that key.
#[verifier::reject_recursive_types(I)]
pub(crate) struct Scan<I, D> {
    leases: Seq<LeaseEvent>,
    deliveries: spec_fn(I) -> Seq<Option<Proposal<D>>>,
    reads: Seq<int>,
    through: int,
}

spec fn observed<I, D>(scan: Scan<I, D>, item: (I, Row<D>), i: int) -> bool {
    let calls = (scan.deliveries)(item.0);
    &&& calls.len() == scan.leases.len()
    &&& issued_history(calls)
    &&& 0 <= scan.reads[i] <= scan.through
    &&& journal(scan.leases, calls, scan.reads[i]) == Some(item.1)
}

/// Only read provenance is assumed. The lease may already have sealed,
/// but the evidence must be used before the first physical sweep.
pub(crate) closed spec fn sampled<I, D>(scan: Scan<I, D>, entries: Seq<(I, Row<D>)>) -> bool {
    &&& 0 <= scan.through <= scan.leases.len()
    &&& forall|k: int| 0 <= k < scan.through ==> !#[trigger] swept(scan.leases, k)
    &&& scan.reads.len() == entries.len()
    &&& forall|i: int| 0 <= i < entries.len() ==> observed(scan, #[trigger] entries[i], i)
}

/// The matching CAS delivered a settlement on this span before the
/// read. Its deadline remains installed through the stated endpoint,
/// even if an observation has since supplied more ancestry.
spec fn installed<I, D>(
    scan: Scan<I, D>, item: (I, Row<D>), i: int, past: spec_fn(D) -> bool, source: int,
) -> bool {
    let calls = (scan.deliveries)(item.0);
    &&& 0 <= source < scan.reads[i]
    &&& calls[source] matches Some(request)
        && request.expected == journal(scan.leases, calls, source)
        && journal(scan.leases, calls, source + 1) == Some(request.proposed)
        && (request.edit matches Edit::Settle(span, d)
            && valid(span) && refines(item.1.extent, span)
            && item.1.state == Settled(d) && request.proposed.state == Settled(d) && past(d))
    &&& forall|k: int| 0 <= k <= source ==>
        !(phase(#[trigger] journal(scan.leases, calls, k)) matches Some(Settled(_)))
    &&& forall|k: int| source < k <= scan.through ==>
        phase(#[trigger] journal(scan.leases, calls, k)) == Some(item.1.state)
    &&& journal(scan.leases, calls, scan.through) matches Some(after)
        && after.state == item.1.state && refines(after.extent, item.1.extent)
}

proof fn observed_settlement<I, D>(
    scan: Scan<I, D>, entries: Seq<(I, Row<D>)>, i: int, past: spec_fn(D) -> bool,
) -> (source: int)
    requires
        sampled(scan, entries), 0 <= i < entries.len(), released(entries[i].1, past),
    ensures installed(scan, entries[i], i, past, source),
{
    let item = entries[i];
    let row = item.1;
    let calls = (scan.deliveries)(item.0);
    let read = scan.reads[i];
    let d = match row.state { Settled(value) => value, _ => arbitrary() };
    assert(observed(scan, item, i));
    let source = settlement_from_delivery(scan.leases, calls, read, row, d);
    settlement_through_readback(scan.leases, calls, read, scan.through, row, d);
    assert forall|k: int| source < k <= scan.through implies
        phase(#[trigger] journal(scan.leases, calls, k)) == Some(row.state) by {
        if read < k { settlement_through_readback(scan.leases, calls, read, k, row, d); }
    }
    source
}

/// The source index belongs to the key at that same journal position.
pub(crate) closed spec fn backed<I, D>(
    scan: Scan<I, D>, item: (I, Row<D>), i: int, past: spec_fn(D) -> bool,
) -> bool {
    exists|s: int| #[trigger] installed(scan, item, i, past, s)
}

spec fn backed_position<I, D>(
    scan: Scan<I, D>, entries: Seq<(I, Row<D>)>, past: spec_fn(D) -> bool, p: u64,
) -> bool {
    exists|i: int| 0 <= i < entries.len()
        && #[trigger] entries[i].1.extent.base <= p <= entries[i].1.extent.end
        && backed(scan, entries[i], i, past)
}

pub(crate) closed spec fn backed_range<I, D>(
    scan: Scan<I, D>, entries: Seq<(I, Row<D>)>, past: spec_fn(D) -> bool, base: u64, cut: u64,
) -> bool {
    &&& forall|j: int| 0 <= j < entries.len() && #[trigger] entries[j].1.extent.base < cut
        && (base <= entries[j].1.extent.end || base <= entries[j].1.extent.base)
        ==> backed(scan, entries[j], j, past)
    &&& forall|p: u64| base <= p < cut ==> #[trigger] backed_position(scan, entries, past, p)
}

/// Listing the keys is separate from looking them up. Every observed
/// row has its own read time. No atomic snapshot is required.
pub(crate) proof fn sampled_range<I, D>(
    scan: Scan<I, D>, entries: Seq<(I, Row<D>)>, past: spec_fn(D) -> bool, base: u64, cut: u64,
)
    requires sampled(scan, entries), released_range(entries, past, base, cut),
    ensures backed_range(scan, entries, past, base, cut),
{
    assert forall|j: int| 0 <= j < entries.len() && #[trigger] entries[j].1.extent.base < cut
        && (base <= entries[j].1.extent.end || base <= entries[j].1.extent.base)
        implies backed(scan, entries[j], j, past) by {
        observed_settlement(scan, entries, j, past);
    }
    assert forall|p: u64| base <= p < cut implies
        #[trigger] backed_position(scan, entries, past, p) by {
        assert(released_position(entries, past, p));
        let i = choose|i: int| 0 <= i < entries.len()
            && #[trigger] entries[i].1.extent.base <= p <= entries[i].1.extent.end
            && released(entries[i].1, past);
        assert(backed(scan, entries[i], i, past));
    }
}

/// The listing sees both keys before either settles. The first gains
/// a predecessor between reads and the second settles afterwards.
/// Both reads support the range although the observed rows never coexist.
/// A seal preserves evidence, and a later sweep can remove it.
#[verifier::spinoff_prover]
proof fn staggered_reads_cover_a_frame() {
    let a = SegmentExtent { base: 1, end: 2, begins_log: false, predecessor: None };
    let stronger = SegmentExtent { base: 1, end: 2, begins_log: false, predecessor: Some(23) };
    let b = SegmentExtent { base: 1, end: 2, begins_log: true, predecessor: None };
    let old_a = fixed_span(a, Terminal);
    let old_b = fixed_span(b, Terminal);
    let row_a = fixed_span(a, Settled(5));
    let row_b = fixed_span(b, Settled(9));
    let new_a = fixed_span(stronger, Settled(5));
    let create_a = Proposal { expected: None, edit: Edit::End(a), proposed: old_a };
    let settle_a = Proposal { expected: Some(old_a), edit: Edit::Settle(a, 5), proposed: row_a };
    let observe_a = Proposal { expected: Some(row_a), edit: Edit::Observe(stronger), proposed: new_a };
    let create_b = Proposal { expected: None, edit: Edit::End(b), proposed: old_b };
    let settle_b = Proposal { expected: Some(old_b), edit: Edit::Settle(b, 9), proposed: row_b };
    let calls_a = seq![None, Some(create_a), None, Some(settle_a), Some(observe_a), None, None, None];
    let calls_b = seq![None, None, Some(create_b), None, None, Some(settle_b), None, None];
    let leases = seq![
        LeaseEvent::CreateOpen, LeaseEvent::Other, LeaseEvent::Other, LeaseEvent::Other,
        LeaseEvent::Other, LeaseEvent::Other, LeaseEvent::Seal, LeaseEvent::Sweep,
    ];
    let scan = Scan {
        leases, deliveries: |id: u128| if id == 7 { calls_a } else { calls_b },
        reads: seq![4int, 6int], through: 7,
    };
    let entries = seq![(7u128, row_a), (8u128, row_b)];
    let past = |d: i64| d <= 9;
    assert(issued(create_a) && issued(settle_a) && issued(observe_a));
    assert(issued(create_b) && issued(settle_b));
    assert forall|i: int| 0 <= i < 8 implies (
        #[trigger] calls_a[i] matches Some(request) ==> issued(request)) by {
        assert(calls_a[i] == Some(create_a) || calls_a[i] == Some(settle_a)
            || calls_a[i] == Some(observe_a) || calls_a[i] is None);
    }
    assert forall|i: int| 0 <= i < 8 implies (
        #[trigger] calls_b[i] matches Some(request) ==> issued(request)) by {
        assert(calls_b[i] == Some(create_b) || calls_b[i] == Some(settle_b) || calls_b[i] is None);
    }
    reveal_with_fuel(lease_before, 9);
    reveal_with_fuel(journal, 9);
    assert forall|k: int| 0 <= k < 7 implies !#[trigger] swept(leases, k) by {
        assert(!(leases[k] is Sweep));
    }
    assert(journal(leases, calls_a, 3) == Some(old_a) && journal(leases, calls_b, 3) == Some(old_b));
    assert(journal(leases, calls_a, 4) == Some(row_a));
    assert(journal(leases, calls_b, 6) == Some(row_b));
    assert forall|i: int| 0 <= i < entries.len() implies observed(scan, #[trigger] entries[i], i) by {
        assert(i == 0 || i == 1);
    }
    assert(sampled(scan, entries));
    assert forall|k: int| 0 <= k <= 7 implies
        !(#[trigger] journal(leases, calls_a, k) == Some(row_a)
            && journal(leases, calls_b, k) == Some(row_b)) by {
        if k <= 4 { assert(k == 0 || k == 1 || k == 2 || k == 3 || k == 4); }
        else { assert(k == 5 || k == 6 || k == 7); }
    }
    assert forall|i: int| 0 <= i < entries.len() implies released(#[trigger] entries[i].1, past) by {
        assert(i == 0 || i == 1);
    }
    assert forall|p: u64| 1 <= p < 3 implies #[trigger] released_position(entries, past, p) by {
        assert(entries[1].1.extent.base <= p <= entries[1].1.extent.end);
    }
    sampled_range(scan, entries, past, 1, 3);
    assert(backed(scan, entries[0], 0, past) && backed(scan, entries[1], 1, past));
    assert(lease_before(leases, 7) is Sealed);
    assert(journal(leases, calls_a, 7) == Some(new_a));
    assert(journal(leases, calls_b, 7) == Some(row_b));
    assert(journal(leases, calls_a, 8) is None && journal(leases, calls_b, 8) is None);
}

/// The source theorem applies both to a retry that changes the row and
/// to the next retry that reuses it. The same schedule can recreate a
/// superficially prepared row after disposal without a live permit.
#[verifier::spinoff_prover]
proof fn registration_survives_lost_reply_but_not_sweep(span: SegmentExtent)
    requires valid(span),
{
    let first = fixed_span(span, First(0));
    let shared = fixed_span(span, Shared);
    let create = Proposal { expected: None, edit: Edit::Send(span, Live::Prepared), proposed: first };
    let compete = Proposal { expected: Some(first), edit: Edit::Send(span, Live::Retry), proposed: shared };
    let deliveries = seq![
        Some(create), None, Some(compete), None, None, None, None, None, Some(create), None,
    ];
    let leases = seq![
        LeaseEvent::Other, LeaseEvent::CreateOpen, LeaseEvent::Other, LeaseEvent::Read, LeaseEvent::Other,
        LeaseEvent::Read, LeaseEvent::Seal, LeaseEvent::Sweep, LeaseEvent::Other, LeaseEvent::Read,
    ];
    assert(issued(create) && issued(compete));
    assert forall|i: int| 0 <= i < deliveries.len() implies (
        #[trigger] deliveries[i] matches Some(request) ==> issued(request)) by {
        assert(deliveries[i] == Some(create) || deliveries[i] == Some(compete) || deliveries[i] is None);
    }
    reveal_with_fuel(lease_before, 11);
    reveal_with_fuel(journal, 11);
    assert(registration(journal(leases, deliveries, 2), deliveries[2], span, Live::Retry, shared));
    assert(proves_open(lease_before(leases, 3), leases[3]));
    let i = prepared_delivery_before_send(leases, deliveries, 2, 3, span, Live::Retry, shared);
    assert(i == 0);
    assert(registration(journal(leases, deliveries, 4), deliveries[4], span, Live::Retry, shared));
    assert(proves_open(lease_before(leases, 5), leases[5]));
    let j = prepared_delivery_before_send(leases, deliveries, 4, 5, span, Live::Retry, shared);
    assert(j == 0);
    assert(journal(leases, deliveries, 8) is None);
    assert(journal(leases, deliveries, 9) == Some(first));
    assert(!proves_open(lease_before(leases, 9), leases[9]));
}

}
