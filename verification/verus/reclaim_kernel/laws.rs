use crate::frontier::{
    Link, SegmentCopy, after_chain, blocks, clear_through, copies, distinct, ends_at, exact, expected_at,
    first_in, follows, from_journal, indexed_link, last_end, malformed, matched, max_deadline,
    observed_barrier, parent_at, predecessor_settled, proposed, sound_index, stopped, supported,
    terminal_result, tight, tiled_deadline, walked,
};
use crate::production::{below_history_floor, certified_history_version, replacement_version};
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

/// Compose the two production crates. The archive bound is a physical
/// exclusive frontier, so equality suffices. The resulting receipt remains
/// a logical version.
fn collection_receipt_matches_journal(
    links: &[Link], unsettled: &[bool],
    candidate: u64, previous: u64, archive_bound: u64, stop: usize, position: u64,
)
    requires
        links@.len() == unsettled@.len(),
{
    let link_at = |i: usize| -> (answer: Link)
        requires i < links@.len(),
        ensures answer == links@[i as int],
    {
        links[i]
    };
    let held = |i: usize| -> (answer: bool)
        requires i < unsettled@.len(),
        ensures answer == unsettled@[i as int],
    {
        unsettled[i]
    };
    let frontier = from_journal(
        links.len(), link_at, held, Ghost(links@), Ghost(unsettled@),
    );
    let receipt = certified_history_version(candidate, previous, frontier, archive_bound);
    proof {
        let rows = copies(links@, unsettled@);
        if first_in(links@, links@.len() as int, None) {
            assert(forall|i: int| 0 <= i < rows.len() ==> !(#[trigger] links@[i].begins_log));
            assert((receipt is Some) == (previous < candidate && archive_bound <= 1));
        } else {
            let (base, order) = choose|base: u64, order: Seq<usize>| {
                &&& first_in(links@, links@.len() as int, Some(base))
                &&& #[trigger] follows(links@, Some(base), order)
                &&& walked(links@, base, order)
                &&& tight(rows, rows.len() as int, base, after_chain(base, last_end(links@, order)), frontier)
            };
            let last = last_end(links@, order);
            maximal_frontier(rows, base, after_chain(base, last), frontier, archive_bound);
            assert((receipt is Some) == (previous < candidate
                && supported(rows, rows.len() as int, base, after_chain(base, last), archive_bound)));
            linked_rows_tile(links@, unsettled@, order, Some(base), base);
            let chain = selected_rows(rows, order);
            let n = chain.len() as int;
            if (receipt is Some) && base <= position < archive_bound {
                settled_coverage(rows, chain, base, n, archive_bound, position);
                assert(exists|i: int| 0 <= i < n && #[trigger] chain[i].base <= position <= chain[i].end
                    && !chain[i].unsettled);
            }
            if stop <= n && (stop < n ==> chain[stop as int].unsettled) {
                chain_lease_rescan_is_redundant(rows, chain, base, stop as int, archive_bound);
                assert((receipt is Some) == (previous < candidate && supported(
                    rows, rows.len() as int, base, boundary(chain, base, stop as int), archive_bound,
                )));
            }
        }
    }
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

proof fn same_request(links: Seq<Link>, expected: Seq<usize>, order: Seq<usize>, n: int)
    requires
        0 <= n <= order.len() <= expected.len(),
        distinct(links, links.len() as int), follows(links, None, expected), follows(links, None, order),
    ensures
        n > 0 ==> order[n - 1] == expected[n - 1],
        parent_at(links, order, n) == parent_at(links, expected, n),
        expected_at(links, None, order, n) == expected_at(links, None, expected, n),
    decreases n,
{
    if n > 0 {
        same_request(links, expected, order, n - 1);
        same_successor(links, parent_at(links, expected, n - 1), order[n - 1], expected[n - 1]);
    }
}

/// Completeness follows from the observed rows. No external lookup
/// contract or oracle supplies the successor answers.
proof fn complete_trace_recovered(links: Seq<Link>, expected: Seq<usize>)
    requires
        follows(links, None, expected), expected.len() == links.len(),
        distinct(links, links.len() as int),
    ensures
        !malformed(links, None),
        forall|order: Seq<usize>| #[trigger] follows(links, None, order)
            && stopped(links, None, order) ==> order == expected,
{
    if malformed(links, None) {
        let (prefix, index) = choose|o: Seq<usize>, i: usize| {
            &&& o.len() < links.len()
            &&& #[trigger] follows(links, None, o)
            &&& #[trigger] proposed(links, parent_at(links, o, o.len() as int), i)
            &&& !sound_index(links, parent_at(links, o, o.len() as int), i)
        };
        let n = prefix.len() as int;
        same_request(links, expected, prefix, n);
        same_successor(links, parent_at(links, expected, n), index, expected[n]);
    }
    assert forall|o: Seq<usize>| #[trigger] follows(links, None, o)
        && stopped(links, None, o) implies o == expected by {
        let n = o.len() as int;
        same_request(links, expected, o, n);
        if n < expected.len() {
            let parent = parent_at(links, expected, n);
            assert(proposed(links, parent, expected[n]));
            let index = choose|i: usize| #[trigger] proposed(links, parent, i)
                && (expected_at(links, None, o, n) matches Some(b) && b != links[i as int].base);
            same_successor(links, parent, index, expected[n]);
        }
        assert(o =~= expected) by {
            assert forall|i: int| 0 <= i < n implies o[i] == expected[i] by {
                same_request(links, expected, o, i + 1);
            }
        }
    }
}

/// A successful decision binds the named final identity and actual end,
/// covers every journal row exactly once and gives the latest observed
/// lease. Conversely every unambiguous complete trace is decided.
fn checked_terminal_deadline(
    links: &[Link], deadlines: &[Option<i64>], terminal: u128, end: u64,
) -> (result: Option<i64>)
    requires links@.len() == deadlines@.len(),
    ensures
        result matches Some(t) ==> {
            &&& distinct(links@, links@.len() as int)
            &&& forall|i: int| 0 <= i < deadlines@.len() ==>
                (#[trigger] deadlines@[i] matches Some(d) && d <= t)
            &&& deadlines@.contains(Some(t))
            &&& exists|o: Seq<usize>| {
                &&& #[trigger] follows(links@, None, o)
                &&& ends_at(links@, o, terminal, end)
                &&& o.no_duplicates()
                &&& forall|i: usize| i < links@.len() ==> #[trigger] o.contains(i)
            }
        },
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
    proof {
        assert(terminal_result(links@, deadlines@, terminal, end, result));
        if result is Some {
            let walked = choose|o: Seq<usize>| {
                &&& #[trigger] follows(links@, None, o)
                &&& distinct(links@, links@.len() as int)
                &&& stopped(links@, None, o)
                &&& if ends_at(links@, o, terminal, end) {
                    max_deadline(deadlines@, deadlines@.len() as int, result)
                } else {
                    result is None
                }
            };
            full_order_covers_journal(links@, walked);
        }
        assert forall|o: Seq<usize>| #[trigger] follows(links@, None, o) && o.len() == links@.len()
            && distinct(links@, links@.len() as int) implies if ends_at(links@, o, terminal, end) {
                max_deadline(deadlines@, deadlines@.len() as int, result)
            } else {
                result is None
            } by {
            complete_trace_recovered(links@, o);
        }
    }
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
            complete_trace_recovered(links@, o);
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

}
