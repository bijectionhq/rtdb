//! Physical collection decisions over an observed journal. The caller
//! authenticates segment links and judges key leases at one keeper witness.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The authenticated fields needed to follow a journal link. An extent
/// with unknown ancestry has neither a beginning nor a predecessor.
#[derive(Clone, Copy)]
pub(super) struct Link {
    pub id: u128,
    pub predecessor: Option<u128>,
    pub begins_log: bool,
    pub base: u64,
    pub end: u64,
}

#[derive(Clone, Copy)]
pub(super) struct SegmentCopy {
    pub base: u64,
    pub end: u64,
    pub unsettled: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn observes<T, R: Fn(usize) -> T>(read: R, entries: Seq<T>) -> bool {
    &&& forall|i: usize| i < entries.len() ==> #[trigger] call_requires(read, (i,))
    &&& forall|i: usize, answer: T| i < entries.len() && #[trigger] call_ensures(read, (i,), answer)
        ==> answer == entries[i as int]
}

pub(super) open spec fn first_in(
    links: Seq<Link>, count: int, start: Option<u64>,
) -> bool {
    match start {
        None => forall|i: int| 0 <= i < count ==> !(#[trigger] links[i].begins_log),
        Some(base) => {
            &&& exists|i: int| 0 <= i < count && #[trigger] links[i].begins_log && links[i].base == base
            &&& forall|i: int| 0 <= i < count && #[trigger] links[i].begins_log ==> base <= links[i].base
        }
    }
}

pub(super) open spec fn copies(links: Seq<Link>, unsettled: Seq<bool>) -> Seq<SegmentCopy> {
    Seq::new(links.len(), |i: int| SegmentCopy {
        base: links[i].base, end: links[i].end, unsettled: unsettled[i],
    })
}

pub(super) open spec fn blocks(row: SegmentCopy, start: u64) -> bool {
    row.unsettled && (start <= row.end || (row.end < row.base && start <= row.base))
}

pub(super) open spec fn supported(
    rows: Seq<SegmentCopy>, count: int, start: u64, limit: u64, cut: u64,
) -> bool {
    &&& cut <= limit
    &&& forall|i: int| 0 <= i < count && blocks(#[trigger] rows[i], start) ==> cut <= rows[i].base
}

/// A tight bound is attained by the chain end or by a particular blocking copy.
pub(super) open spec fn tight(
    rows: Seq<SegmentCopy>, count: int, start: u64, limit: u64, cut: u64,
) -> bool {
    &&& supported(rows, count, start, limit, cut)
    &&& cut == limit || exists|i: int| 0 <= i < count && blocks(#[trigger] rows[i], start) && cut == rows[i].base
}

pub(super) open spec fn after_chain(start: u64, last: Option<u64>) -> u64 {
    match last {
        None => start,
        Some(end) => if end == u64::MAX { u64::MAX } else { (end + 1) as u64 },
    }
}

}

/// An absent beginning remains absent even if a row has base one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count == links@.len(), observes(link_at, links@),
    ensures first_in(links@, count as int, out),
))]
pub(super) fn first_base<R: Fn(usize) -> Link>(
    count: usize, link_at: R, #[cfg(verus_keep_ghost)] links: Ghost<Seq<Link>>,
) -> Option<u64> {
    let mut first: Option<u64> = None;
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= count == links@.len(), observes(link_at, links@),
            first_in(links@, i as int, first),
        decreases count - i,
    ))]
    while i < count {
        let link = link_at(i);
        if link.begins_log {
            let base = link.base;
            first = Some(match first {
                Some(previous) => previous.min(base),
                None => base,
            });
        }
        i += 1;
    }
    first
}

/// The authenticated chain sets the upper limit. Every copy, linked or
/// otherwise, can lower it. An empty segment can still hold a key for
/// a rival frame at its base, so either endpoint can put it in scope.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        count == links@.len() == unsettled@.len(),
        observes(link_at, links@), observes(held, unsettled@),
    ensures tight(copies(links@, unsettled@), count as int, start, after_chain(start, last), out),
))]
pub(super) fn capped_frontier<B: Fn(usize) -> Link, R: Fn(usize) -> bool>(
    start: u64, last: Option<u64>, count: usize, link_at: B, held: R,
    #[cfg(verus_keep_ghost)] links: Ghost<Seq<Link>>,
    #[cfg(verus_keep_ghost)] unsettled: Ghost<Seq<bool>>,
) -> u64 {
    let mut through = match last {
        None => start,
        Some(end) => end.saturating_add(1),
    };
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= count == links@.len() == unsettled@.len(),
            observes(link_at, links@), observes(held, unsettled@),
            tight(copies(links@, unsettled@), i as int, start, after_chain(start, last), through),
        decreases count - i,
    ))]
    while i < count {
        let link = link_at(i);
        let row = SegmentCopy { base: link.base, end: link.end, unsettled: held(i) };
        #[cfg(verus_keep_ghost)]
        proof! { assert(copies(links@, unsettled@)[i as int] == row); }
        if row.unsettled && (row.base >= start || row.end >= start) {
            through = through.min(row.base);
        }
        i += 1;
    }
    through
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn parent_at(links: Seq<Link>, order: Seq<usize>, n: int) -> Option<u128> {
    if n == 0 { None } else { Some(links[order[n - 1] as int].id) }
}

pub(super) open spec fn expected_at(
    links: Seq<Link>, start: Option<u64>, order: Seq<usize>, n: int,
) -> Option<u64> {
    if n == 0 { start } else { Some((links[order[n - 1] as int].end + 1) as u64) }
}

pub(super) open spec fn sound_index(
    links: Seq<Link>, parent: Option<u128>, index: usize,
) -> bool {
    let row = links[index as int];
    &&& index < links.len()
    &&& 1 <= row.base <= row.end + 1
    &&& row.end < u64::MAX
    &&& row.begins_log == (parent is None)
    &&& row.predecessor == parent
}

pub(super) open spec fn follows(
    links: Seq<Link>, start: Option<u64>, order: Seq<usize>,
) -> bool {
    &&& order.len() <= links.len()
    &&& forall|i: int| 0 <= i < order.len() ==> {
        let index = #[trigger] order[i];
        &&& sound_index(links, parent_at(links, order, i), index)
        &&& expected_at(links, start, order, i) matches Some(b) ==> b == links[index as int].base
    }
}

pub(super) open spec fn fetched<S: Fn(Option<u128>) -> Option<usize>>(
    links: Seq<Link>, successor: S, order: Seq<usize>,
) -> bool {
    forall|i: int| 0 <= i < order.len() ==>
        call_ensures(successor, (parent_at(links, order, i),), Some(#[trigger] order[i]))
}

pub(super) open spec fn stopped<S: Fn(Option<u128>) -> Option<usize>>(
    links: Seq<Link>, start: Option<u64>, successor: S, order: Seq<usize>,
) -> bool {
    let parent = parent_at(links, order, order.len() as int);
    let expected = expected_at(links, start, order, order.len() as int);
    ||| order.len() == links.len()
    ||| call_ensures(successor, (parent,), None)
    ||| exists|index: usize| {
        &&& #[trigger] call_ensures(successor, (parent,), Some(index))
        &&& index < links.len()
        &&& expected matches Some(b) && b != links[index as int].base
    }
}

pub(super) open spec fn malformed<S: Fn(Option<u128>) -> Option<usize>>(
    links: Seq<Link>, start: Option<u64>, successor: S,
) -> bool {
    exists|order: Seq<usize>, index: usize| {
        let parent = parent_at(links, order, order.len() as int);
        &&& order.len() < links.len()
        &&& #[trigger] follows(links, start, order)
        &&& fetched(links, successor, order)
        &&& #[trigger] call_ensures(successor, (parent_at(links, order, order.len() as int),), Some(index))
        &&& !sound_index(links, parent, index)
    }
}

}

/// Verify every proposed ordinal against the immutable journal. The search
/// index can shorten this walk, but cannot splice a gap or substitute an
/// unrelated segment. The length bound also terminates a corrupt index.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        count == links@.len(), observes(link_at, links@),
        forall|parent: Option<u128>| #[trigger] call_requires(successor, (parent,)),
    ensures
        out is None ==> malformed(links@, start, successor),
        out matches Some(order) ==> {
            &&& follows(links@, start, order@)
            &&& fetched(links@, successor, order@)
            &&& stopped(links@, start, successor, order@)
        },
))]
pub(super) fn linked_indices<R, S>(
    count: usize, start: Option<u64>, link_at: R, successor: S,
    #[cfg(verus_keep_ghost)] links: Ghost<Seq<Link>>,
) -> Option<Vec<usize>>
where
    R: Fn(usize) -> Link,
    S: Fn(Option<u128>) -> Option<usize>,
{
    let mut order = Vec::new();
    let mut parent = None;
    let mut expected = start;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            count == links@.len(), observes(link_at, links@),
            forall|p: Option<u128>| #[trigger] call_requires(successor, (p,)),
            follows(links@, start, order@), fetched(links@, successor, order@),
            parent == parent_at(links@, order@, order@.len() as int),
            expected == expected_at(links@, start, order@, order@.len() as int),
        decreases count - order@.len(),
    ))]
    while order.len() < count {
        let Some(index) = successor(parent) else { return Some(order) };
        if index >= count { return None; }
        let row = link_at(index);
        let matches_parent = match (parent, row.predecessor) {
            (None, None) => row.begins_log,
            (Some(id), Some(prior)) => !row.begins_log && id == prior,
            _ => false,
        };
        if !matches_parent || row.base == 0 || row.end < row.base - 1 { return None; }
        if matches!(expected, Some(base) if base != row.base) { return Some(order); }
        expected = Some(row.end.checked_add(1)?);
        parent = Some(row.id);
        order.push(index);
    }
    Some(order)
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn last_end(links: Seq<Link>, order: Seq<usize>) -> Option<u64> {
    if order.len() == 0 { None } else { Some(links[order.last() as int].end) }
}

pub(super) open spec fn walked<I: FnOnce() -> Option<S>, S: Fn(Option<u128>) -> Option<usize>>(
    links: Seq<Link>, start: u64, index: I, order: Seq<usize>,
) -> bool {
    ||| order.len() == 0 && call_ensures(index, (), None)
    ||| exists|next: S| #[trigger] call_ensures(index, (), Some(next)) && (
        (order.len() == 0 && malformed(links, Some(start), next))
        || (fetched(links, next, order) && stopped(links, Some(start), next, order))
    )
}

pub(super) open spec fn observed_frontier<I: FnOnce() -> Option<S>, S: Fn(Option<u128>) -> Option<usize>>(
    links: Seq<Link>, rows: Seq<SegmentCopy>, index: I, cut: u64,
) -> bool {
    ||| first_in(links, links.len() as int, None) && cut == 1
    ||| exists|start: u64, order: Seq<usize>| {
        &&& first_in(links, links.len() as int, Some(start))
        &&& #[trigger] follows(links, Some(start), order)
        &&& walked(links, start, index, order)
        &&& tight(rows, rows.len() as int, start, after_chain(start, last_end(links, order)), cut)
    }
}

}

/// Compute the physical frontier from the journal alone. Link construction
/// stays lazy when the journal has no authenticated beginning. An ambiguous
/// index or invalid proposal gives no coverage beyond the local beginning.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        count == links@.len() == unsettled@.len(),
        observes(link_at, links@), observes(held, unsettled@),
        call_requires(index, ()),
        forall|next: S| #[trigger] call_ensures(index, (), Some(next)) ==>
            forall|p: Option<u128>| #[trigger] call_requires(next, (p,)),
    ensures observed_frontier(links@, copies(links@, unsettled@), index, out),
))]
pub(super) fn from_journal<B, R, I, S>(
    count: usize, link_at: B, held: R, index: I,
    #[cfg(verus_keep_ghost)] links: Ghost<Seq<Link>>,
    #[cfg(verus_keep_ghost)] unsettled: Ghost<Seq<bool>>,
) -> u64
where
    B: Fn(usize) -> Link + Copy,
    R: Fn(usize) -> bool,
    I: FnOnce() -> Option<S>,
    S: Fn(Option<u128>) -> Option<usize>,
{
    match first_base(count, link_at, #[cfg(verus_keep_ghost)] links) {
        None => 1,
        Some(base) => {
            let chain = match index() {
                None => None,
                Some(next) => linked_indices(count, Some(base), link_at, next, #[cfg(verus_keep_ghost)] links),
            };
            let order = match chain { Some(o) => o, None => Vec::new() };
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(follows(links@, Some(base), order@));
                assert(walked(links@, base, index, order@));
            }
            let last = if order.is_empty() { None } else { Some(link_at(order[order.len() - 1]).end) };
            capped_frontier(
                base, last, count, link_at, held,
                #[cfg(verus_keep_ghost)] links, #[cfg(verus_keep_ghost)] unsettled,
            )
        }
    }
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn max_deadline(
    deadlines: Seq<Option<i64>>, n: int, result: Option<i64>,
) -> bool {
    match result {
        None => exists|i: int| 0 <= i < n && #[trigger] deadlines[i] is None,
        Some(t) => {
            &&& forall|i: int| 0 <= i < n ==> (#[trigger] deadlines[i] matches Some(d) && d <= t)
            &&& if n == 0 { t == i64::MIN } else {
                exists|i: int| 0 <= i < n && #[trigger] deadlines[i] == Some(t)
            }
        }
    }
}

pub(super) open spec fn ends_at(
    links: Seq<Link>, order: Seq<usize>, terminal: u128, end: u64,
) -> bool {
    &&& order.len() == links.len()
    &&& order.len() > 0
    &&& links[order.last() as int].id == terminal
    &&& links[order.last() as int].end == end
}

pub(super) open spec fn terminal_result<S: Fn(Option<u128>) -> Option<usize>>(
    links: Seq<Link>, deadlines: Seq<Option<i64>>, successor: S, terminal: u128, end: u64, result: Option<i64>,
) -> bool {
    ||| result is None && malformed(links, None, successor)
    ||| exists|order: Seq<usize>| {
        &&& #[trigger] follows(links, None, order)
        &&& fetched(links, successor, order)
        &&& stopped(links, None, successor, order)
        &&& if ends_at(links, order, terminal, end) {
            max_deadline(deadlines, deadlines.len() as int, result)
        } else {
            result is None
        }
    }
}

}

/// Every observed key must have settled. Scanning the original journal
/// includes even empty extents, independent of how the index was built.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count == deadlines@.len(), observes(settlement, deadlines@),
    ensures max_deadline(deadlines@, count as int, out),
))]
fn settled_deadline<D: Fn(usize) -> Option<i64>>(
    count: usize, settlement: D, #[cfg(verus_keep_ghost)] deadlines: Ghost<Seq<Option<i64>>>,
) -> Option<i64> {
    let mut latest = i64::MIN;
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= count == deadlines@.len(), observes(settlement, deadlines@),
            max_deadline(deadlines@, i as int, Some(latest)),
        decreases count - i,
    ))]
    while i < count {
        let until = settlement(i)?;
        latest = latest.max(until);
        i += 1;
    }
    Some(latest)
}

/// A numeric end can occur on successive empty segments. The terminal
/// identity comes from the checked head and must match the final link.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        count == links@.len() == deadlines@.len(),
        observes(link_at, links@), observes(settlement, deadlines@),
        forall|p: Option<u128>| #[trigger] call_requires(successor, (p,)),
    ensures terminal_result(links@, deadlines@, successor, terminal, end, out),
))]
pub(super) fn tiled_deadline<B, D, S>(
    terminal: u128, end: u64, count: usize, link_at: B, settlement: D, successor: S,
    #[cfg(verus_keep_ghost)] links: Ghost<Seq<Link>>,
    #[cfg(verus_keep_ghost)] deadlines: Ghost<Seq<Option<i64>>>,
) -> Option<i64>
where
    B: Fn(usize) -> Link + Copy,
    D: Fn(usize) -> Option<i64>,
    S: Fn(Option<u128>) -> Option<usize>,
{
    let order = linked_indices(count, None, link_at, successor, #[cfg(verus_keep_ghost)] links)?;
    if order.is_empty() || order.len() != count { return None; }
    #[cfg(verus_keep_ghost)]
    proof! { assert(order@.len() == links@.len()); }
    let last = link_at(order[order.len() - 1]);
    if last.id != terminal || last.end != end { return None; }
    settled_deadline(count, settlement, #[cfg(verus_keep_ghost)] deadlines)
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn clear_through(
    links: Seq<Link>, settled: Seq<bool>, n: int, id: u128, base: u64, end: u64,
) -> bool {
    forall|i: int| 0 <= i < n && !(#[trigger] settled[i]) ==> {
        &&& links[i].id != id
        &&& end < links[i].base
        &&& links[i].base != base || links[i].end != end
    }
}

pub(super) open spec fn exact(row: Link, id: u128, base: u64, end: u64) -> bool {
    row.id == id && row.base == base && row.end == end
}

pub(super) open spec fn observed_barrier(
    links: Seq<Link>, n: int, id: u128, base: u64, end: u64,
) -> bool {
    exists|i: int| 0 <= i < n && exact(#[trigger] links[i], id, base, end)
}

pub(super) open spec fn found(
    links: Seq<Link>, n: int, id: u128, base: u64, end: u64, position: Option<usize>,
) -> bool {
    match position {
        None => !observed_barrier(links, n, id, base, end),
        Some(i) => i < n && exact(links[i as int], id, base, end),
    }
}

pub(super) open spec fn matched(
    links: Seq<Link>, order: Seq<usize>, id: u128, base: u64, end: u64, admitted: bool,
) -> bool {
    exists|i: usize| i < links.len() && exact(#[trigger] links[i as int], id, base, end)
        && admitted == order.contains(i)
}

pub(super) open spec fn admission<I: FnOnce() -> Option<S>, S: Fn(Option<u128>) -> Option<usize>>(
    links: Seq<Link>, settled: Seq<bool>, index: I, id: u128, base: u64, end: u64, admitted: bool,
) -> bool {
    if !(1 <= base <= end + 1) || !clear_through(links, settled, links.len() as int, id, base, end)
        || !observed_barrier(links, links.len() as int, id, base, end) {
        !admitted
    } else {
        ||| !admitted && call_ensures(index, (), None)
        ||| exists|next: S| #[trigger] call_ensures(index, (), Some(next)) && {
            ||| !admitted && malformed(links, None, next)
            ||| exists|order: Seq<usize>| {
                &&& #[trigger] follows(links, None, order)
                &&& fetched(links, next, order)
                &&& stopped(links, None, next, order)
                &&& matched(links, order, id, base, end, admitted)
            }
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == exact(row, id, base, end),
))]
fn exact_barrier(row: Link, id: u128, base: u64, end: u64) -> bool {
    row.id == id && row.base == base && row.end == end
}

/// Find the precise journal ordinal during the all-copy scan. A missing
/// or unsettled barrier can refuse before allocating the successor index.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        count == links@.len() == settled@.len(),
        observes(link_at, links@), observes(is_settled, settled@),
    ensures
        (out is Some) == (clear_through(links@, settled@, count as int, id, base, end)
            && observed_barrier(links@, count as int, id, base, end)),
        out matches Some(i) ==> i < count && exact(links@[i as int], id, base, end),
))]
fn clear_barrier<B: Fn(usize) -> Link, R: Fn(usize) -> bool>(
    id: u128, base: u64, end: u64, count: usize, link_at: B, is_settled: R,
    #[cfg(verus_keep_ghost)] links: Ghost<Seq<Link>>,
    #[cfg(verus_keep_ghost)] settled: Ghost<Seq<bool>>,
) -> Option<usize> {
    let mut i = 0;
    let mut position = None;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= count == links@.len() == settled@.len(),
            observes(link_at, links@), observes(is_settled, settled@),
            clear_through(links@, settled@, i as int, id, base, end),
            found(links@, i as int, id, base, end, position),
        decreases count - i,
    ))]
    while i < count {
        let row = link_at(i);
        if !is_settled(i) && (row.id == id || row.base <= end || (row.base == base && row.end == end)) {
            return None;
        }
        if exact_barrier(row, id, base, end) { position = Some(i); }
        i += 1;
    }
    position
}

/// The all-copy check includes each predecessor in the chain, even an
/// empty segment sharing the barrier's span. No second settlement scan
/// is needed. The barrier itself must occur at the exact named extent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        count == links@.len() == settled@.len(),
        observes(link_at, links@), observes(is_settled, settled@),
        call_requires(index, ()),
        forall|next: S| #[trigger] call_ensures(index, (), Some(next)) ==>
            forall|p: Option<u128>| #[trigger] call_requires(next, (p,)),
    ensures admission(links@, settled@, index, id, base, end, out),
))]
pub(super) fn predecessor_settled<B, R, I, S>(
    id: u128, base: u64, end: u64, count: usize, link_at: B, is_settled: R, index: I,
    #[cfg(verus_keep_ghost)] links: Ghost<Seq<Link>>,
    #[cfg(verus_keep_ghost)] settled: Ghost<Seq<bool>>,
) -> bool
where
    B: Fn(usize) -> Link + Copy,
    R: Fn(usize) -> bool,
    I: FnOnce() -> Option<S>,
    S: Fn(Option<u128>) -> Option<usize>,
{
    if base == 0 || end < base - 1 { return false; }
    let Some(position) = clear_barrier(
        id, base, end, count, link_at, is_settled,
        #[cfg(verus_keep_ghost)] links, #[cfg(verus_keep_ghost)] settled,
    ) else { return false };
    let Some(next) = index() else { return false };
    let Some(order) = linked_indices(count, None, link_at, next, #[cfg(verus_keep_ghost)] links) else {
        return false;
    };
    order.contains(&position)
}
