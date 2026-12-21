use crate::frontier::{
    Link, SegmentCopy, after_chain, blocks, copies, first_in, follows, from_journal, last_end, supported, tight, walked,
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

/// Geometry is a consequence of the checked link walk, including when a
/// missing successor truncates the order or the index is untrustworthy.
proof fn linked_rows_tile(
    links: Seq<Link>, unsettled: Seq<bool>, order: Seq<usize>, start: u64,
)
    requires links.len() == unsettled.len(), follows(links, Some(start), order),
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
fn collection_receipt_matches_journal<I: FnOnce() -> Option<S>, S: Fn(Option<u128>) -> Option<usize>>(
    links: &[Link], unsettled: &[bool], index: I,
    candidate: u64, previous: u64, archive_bound: u64, stop: usize, position: u64,
)
    requires
        links@.len() == unsettled@.len(),
        call_requires(index, ()),
        forall|next: S| #[trigger] call_ensures(index, (), Some(next)) ==>
            forall|p: Option<u128>| #[trigger] call_requires(next, (p,)),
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
        links.len(), link_at, held, index, Ghost(links@), Ghost(unsettled@),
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
                &&& walked(links@, base, index, order)
                &&& tight(rows, rows.len() as int, base, after_chain(base, last_end(links@, order)), frontier)
            };
            let last = last_end(links@, order);
            maximal_frontier(rows, base, after_chain(base, last), frontier, archive_bound);
            assert((receipt is Some) == (previous < candidate
                && supported(rows, rows.len() as int, base, after_chain(base, last), archive_bound)));
            linked_rows_tile(links@, unsettled@, order, base);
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

}
