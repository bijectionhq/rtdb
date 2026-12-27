//! Physical collection decisions over an observed journal. The caller
//! authenticates segment links and judges key leases at one keeper witness.
#![allow(unexpected_cfgs)]

use std::collections::{BTreeMap, BTreeSet};
use super::retirement::Row;
#[cfg(verus_keep_ghost)]
use super::retirement::SegmentRetirementState;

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

use vstd::std_specs::btree::{btree_map_inv, btree_set_inv};
use vstd::laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq};

proof fn key_order()
    ensures obeys_cmp::<Option<u128>>(), obeys_cmp_concrete_eq::<Option<u128>>(),
{
    broadcast use vstd::laws_cmp::group_laws_cmp;
}

pub(super) open spec fn indexed_link(row: Link) -> bool {
    row.begins_log || row.predecessor is Some
}

pub(super) open spec fn distinct(links: Seq<Link>, n: int) -> bool {
    forall|i: int, j: int| 0 <= i < j < n ==> {
        &&& (#[trigger] links[i]).id != (#[trigger] links[j]).id
        &&& indexed_link(links[i]) && indexed_link(links[j])
            ==> links[i].predecessor != links[j].predecessor
    }
}

pub(super) open spec fn accurate_index(
    links: Seq<Link>, n: int, next: Map<Option<u128>, usize>,
) -> bool {
    &&& forall|i: int| 0 <= i < n && indexed_link(#[trigger] links[i]) ==> {
        &&& next.contains_key(links[i].predecessor)
        &&& next[links[i].predecessor] == i
    }
    &&& forall|p: Option<u128>| #[trigger] next.contains_key(p) ==> {
        let i = next[p] as int;
        &&& i < n
        &&& indexed_link(links[i])
        &&& links[i].predecessor == p
    }
}

spec fn indexed_ids(links: Seq<Link>, n: int, ids: Set<u128>) -> bool {
    &&& forall|i: int| 0 <= i < n ==> ids.contains(#[trigger] links[i].id)
    &&& forall|k: u128| #[trigger] ids.contains(k) ==> (exists|i: int| 0 <= i < n && #[trigger] links[i].id == k)
}

}

/// Only an authenticated beginning or a named parent supplies a lookup.
/// Reject duplicate identities and competing successors even off the walk.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count == links@.len(), observes(link_at, links@),
    ensures
        (out is Some) == distinct(links@, count as int),
        out matches Some(m) ==> accurate_index(links@, count as int, m@) && btree_map_inv(&m),
))]
fn successor_index<R: Fn(usize) -> Link>(
    count: usize, link_at: R, #[cfg(verus_keep_ghost)] links: Ghost<Seq<Link>>,
) -> Option<BTreeMap<Option<u128>, usize>> {
    let mut next = BTreeMap::new();
    let mut ids = BTreeSet::new();
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= count == links@.len(), observes(link_at, links@),
            distinct(links@, i as int), indexed_ids(links@, i as int, ids@),
            accurate_index(links@, i as int, next@),
            btree_map_inv(&next), btree_set_inv(&ids),
        decreases count - i,
    ))]
    while i < count {
        #[cfg(verus_keep_ghost)]
        proof! { key_order(); }
        let row = link_at(i);
        if !ids.insert(row.id) { return None; }
        if (row.begins_log || row.predecessor.is_some()) && next.insert(row.predecessor, i).is_some() {
            return None;
        }
        i += 1;
    }
    Some(next)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires btree_map_inv(next),
    ensures
        (out is Some) == next@.contains_key(parent),
        out matches Some(i) ==> i == next@[parent],
))]
fn lookup(next: &BTreeMap<Option<u128>, usize>, parent: Option<u128>) -> Option<usize> {
    #[cfg(verus_keep_ghost)]
    proof! { key_order(); }
    next.get(&parent).copied()
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn proposed(links: Seq<Link>, parent: Option<u128>, i: usize) -> bool {
    &&& i < links.len()
    &&& indexed_link(links[i as int])
    &&& links[i as int].predecessor == parent
}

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

#[verifier::opaque]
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

/// The walker validates the header before testing adjacency. A gap
/// stops the walk before the next end needs a representable successor.
pub(super) open spec fn gap_stops(
    links: Seq<Link>, start: Option<u64>, order: Seq<usize>, index: usize,
) -> bool {
    let n = order.len() as int;
    let row = links[index as int];
    &&& row.begins_log == (parent_at(links, order, n) is None)
    &&& 1 <= row.base <= row.end + 1
    &&& expected_at(links, start, order, n) matches Some(b) && b != row.base
}

pub(super) open spec fn stopped(links: Seq<Link>, start: Option<u64>, order: Seq<usize>) -> bool {
    let parent = parent_at(links, order, order.len() as int);
    ||| order.len() == links.len()
    ||| forall|i: usize| !(#[trigger] proposed(links, parent, i))
    ||| exists|i: usize| #[trigger] proposed(links, parent, i)
        && gap_stops(links, start, order, i)
}

pub(super) open spec fn malformed(links: Seq<Link>, start: Option<u64>) -> bool {
    ||| !distinct(links, links.len() as int)
    ||| exists|order: Seq<usize>, index: usize| {
        let parent = parent_at(links, order, order.len() as int);
        &&& order.len() < links.len()
        &&& #[trigger] follows(links, start, order)
        &&& #[trigger] proposed(links, parent_at(links, order, order.len() as int), index)
        &&& !sound_index(links, parent, index)
        &&& !gap_stops(links, start, order, index)
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (expected matches Some(b) && b != base),
))]
fn gap(expected: Option<u64>, base: u64) -> bool {
    matches!(expected, Some(b) if b != base)
}

/// Every returned ordinal names the requested predecessor in the same
/// immutable journal. Check the origin and span before extending the chain.
#[cfg_attr(verus_keep_ghost, verifier::spinoff_prover)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count == links@.len(), observes(link_at, links@),
    ensures
        out is None ==> malformed(links@, start),
        out matches Some(order) ==> {
            &&& distinct(links@, count as int)
            &&& follows(links@, start, order@)
            &&& stopped(links@, start, order@)
        },
))]
pub(super) fn linked_indices<R: Fn(usize) -> Link + Copy>(
    count: usize, start: Option<u64>, link_at: R,
    #[cfg(verus_keep_ghost)] links: Ghost<Seq<Link>>,
) -> Option<Vec<usize>> {
    let next = successor_index(count, link_at, #[cfg(verus_keep_ghost)] links)?;
    #[cfg(verus_keep_ghost)]
    proof! { reveal(follows); }
    let mut order = Vec::new();
    let mut parent = None;
    let mut expected = start;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            count == links@.len(), observes(link_at, links@),
            distinct(links@, count as int), accurate_index(links@, count as int, next@),
            btree_map_inv(&next), follows(links@, start, order@),
            parent == parent_at(links@, order@, order@.len() as int),
            expected == expected_at(links@, start, order@, order@.len() as int),
        decreases count - order@.len(),
    ))]
    while order.len() < count {
        #[cfg(verus_keep_ghost)]
        proof! { reveal(follows); }
        let Some(index) = lookup(&next, parent) else {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|i: usize| !(#[trigger] proposed(links@, parent, i)) by {
                    if proposed(links@, parent, i) {
                        assert(next@.contains_key(links@[i as int].predecessor));
                    }
                }
            }
            return Some(order);
        };
        #[cfg(verus_keep_ghost)]
        proof! { assert(proposed(links@, parent, index)); }
        let row = link_at(index);
        if row.begins_log != parent.is_none() || row.base == 0 || row.end < row.base - 1 {
            return None;
        }
        if gap(expected, row.base) { return Some(order); }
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

pub(super) open spec fn walked(links: Seq<Link>, start: u64, order: Seq<usize>) -> bool {
    ||| order.len() == 0 && malformed(links, Some(start))
    ||| distinct(links, links.len() as int) && stopped(links, Some(start), order)
}

pub(super) open spec fn observed_frontier(
    links: Seq<Link>, rows: Seq<SegmentCopy>, cut: u64,
) -> bool {
    ||| first_in(links, links.len() as int, None) && cut == 1
    ||| exists|start: u64, order: Seq<usize>| {
        &&& first_in(links, links.len() as int, Some(start))
        &&& #[trigger] follows(links, Some(start), order)
        &&& walked(links, start, order)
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
    ensures observed_frontier(links@, copies(links@, unsettled@), out),
))]
pub(super) fn from_journal<B, R>(
    count: usize, link_at: B, held: R,
    #[cfg(verus_keep_ghost)] links: Ghost<Seq<Link>>,
    #[cfg(verus_keep_ghost)] unsettled: Ghost<Seq<bool>>,
) -> u64
where
    B: Fn(usize) -> Link + Copy,
    R: Fn(usize) -> bool,
{
    match first_base(count, link_at, #[cfg(verus_keep_ghost)] links) {
        None => 1,
        Some(base) => {
            let chain = linked_indices(count, Some(base), link_at, #[cfg(verus_keep_ghost)] links);
            let order = match chain { Some(o) => o, None => Vec::new() };
            #[cfg(verus_keep_ghost)]
            proof! {
                reveal(follows);
                assert(follows(links@, Some(base), order@));
                assert(walked(links@, base, order@));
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

pub(super) open spec fn terminal_tail(n: int, count: int, last: Link, terminal: u128, end: u64) -> bool {
    n == count && last.id == terminal && last.end == end
}

pub(super) open spec fn ends_at(
    links: Seq<Link>, order: Seq<usize>, terminal: u128, end: u64,
) -> bool {
    &&& order.len() > 0
    &&& terminal_tail(order.len() as int, links.len() as int, links[order.last() as int], terminal, end)
}

pub(super) open spec fn terminal_result(
    links: Seq<Link>, deadlines: Seq<Option<i64>>, terminal: u128, end: u64, result: Option<i64>,
) -> bool {
    ||| result is None && malformed(links, None)
    ||| exists|order: Seq<usize>| {
        &&& #[trigger] follows(links, None, order)
        &&& distinct(links, links.len() as int)
        &&& stopped(links, None, order)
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

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == terminal_tail(n as int, count as int, last, terminal, end),
))]
fn complete_tail(n: usize, count: usize, last: Link, terminal: u128, end: u64) -> bool {
    n == count && last.end == end && last.id == terminal
}

/// A numeric end can occur on successive empty segments. The terminal
/// identity comes from the checked head and must match the final link.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        count == links@.len() == deadlines@.len(),
        observes(link_at, links@), observes(settlement, deadlines@),
    ensures terminal_result(links@, deadlines@, terminal, end, out),
))]
pub(super) fn tiled_deadline<B, D>(
    terminal: u128, end: u64, count: usize, link_at: B, settlement: D,
    #[cfg(verus_keep_ghost)] links: Ghost<Seq<Link>>,
    #[cfg(verus_keep_ghost)] deadlines: Ghost<Seq<Option<i64>>>,
) -> Option<i64>
where
    B: Fn(usize) -> Link + Copy,
    D: Fn(usize) -> Option<i64>,
{
    let order = linked_indices(count, None, link_at, #[cfg(verus_keep_ghost)] links)?;
    if order.is_empty() { return None; }
    #[cfg(verus_keep_ghost)]
    proof! { assert(order@[order@.len() - 1] < links@.len()) by { reveal(follows); } }
    let last = link_at(order[order.len() - 1]);
    if !complete_tail(order.len(), count, last, terminal, end) { return None; }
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

pub(super) open spec fn admission(
    links: Seq<Link>, settled: Seq<bool>, id: u128, base: u64, end: u64, admitted: bool,
) -> bool {
    if !(1 <= base <= end + 1) || !clear_through(links, settled, links.len() as int, id, base, end)
        || !observed_barrier(links, links.len() as int, id, base, end) {
        !admitted
    } else {
        ||| !admitted && malformed(links, None)
        ||| exists|order: Seq<usize>| {
            &&& #[trigger] follows(links, None, order)
            &&& distinct(links, links.len() as int)
            &&& stopped(links, None, order)
            &&& matched(links, order, id, base, end, admitted)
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

/// Both the in-memory frontier and a paged retirement proof inspect every
/// overlapping copy, including an equal empty extent at the barrier.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!settled && (row.id == id || row.base <= end || (row.base == base && row.end == end))),
))]
pub(super) fn holds_barrier(row: Link, settled: bool, id: u128, base: u64, end: u64) -> bool {
    !settled && (row.id == id || row.base <= end || (row.base == base && row.end == end))
}

/// A tail probe checks continuity alone. The barrier walk must also be settled,
/// start on the named base and leave room for a successor at each link.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (end == expected && match barrier {
        None => true,
        Some(tip) => settled && end < u64::MAX && (!first || base == tip),
    }),
))]
pub(super) fn path_step(expected: u64, base: u64, end: u64, barrier: Option<u64>, settled: bool, first: bool) -> bool {
    if end != expected { return false; }
    match barrier {
        None => true,
        Some(tip) => settled && end != u64::MAX && (!first || base == tip),
    }
}

/// A listing can supply the barrier exactly once and only with the checked span.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (settled || (row.id != id && row.base > end && (row.base != base || row.end != end)))
        && (row.id != id || (!seen && exact(row, id, base, end))),
    out matches Some(next) ==> next == (seen || row.id == id),
))]
pub(super) fn copy_step(row: Link, settled: bool, id: u128, base: u64, end: u64, seen: bool) -> Option<bool> {
    if holds_barrier(row, settled, id, base, end) { return None; }
    if row.id != id { return Some(seen); }
    if seen || !exact_barrier(row, id, base, end) { return None; }
    Some(true)
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum WindowStep { Read, Wait, Complete, Restart }

/// Settled links remain present throughout the listing (X-24).
/// Equality leaves no room for a duplicate or rival successor, even for equal empty spans.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Read <==> more || tails,
    out is Wait <==> !more && !tails && (!exact || rows < links),
    out is Complete <==> !more && !tails && exact && rows >= links && (rows == links || !overflow),
    out is Restart <==> !more && !tails && exact && rows > links && overflow,
))]
pub(super) fn window_step(more: bool, tails: bool, exact: bool, rows: usize, links: usize, overflow: bool) -> WindowStep {
    if more || tails { return WindowStep::Read; }
    if !exact || rows < links { return WindowStep::Wait; }
    if rows == links || !overflow { return WindowStep::Complete; }
    WindowStep::Restart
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
        if holds_barrier(row, is_settled(i), id, base, end) {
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
    ensures admission(links@, settled@, id, base, end, out),
))]
pub(super) fn predecessor_settled<B, R>(
    id: u128, base: u64, end: u64, count: usize, link_at: B, is_settled: R,
    #[cfg(verus_keep_ghost)] links: Ghost<Seq<Link>>,
    #[cfg(verus_keep_ghost)] settled: Ghost<Seq<bool>>,
) -> bool
where
    B: Fn(usize) -> Link + Copy,
    R: Fn(usize) -> bool,
{
    if base == 0 || end < base - 1 { return false; }
    let Some(position) = clear_barrier(
        id, base, end, count, link_at, is_settled,
        #[cfg(verus_keep_ghost)] links, #[cfg(verus_keep_ghost)] settled,
    ) else { return false };
    let Some(order) = linked_indices(count, None, link_at, #[cfg(verus_keep_ghost)] links) else {
        return false;
    };
    order.contains(&position)
}

// All three decisions use the same observed rows. Identity conversion
// and interpretation of a deadline remain at the typed boundary.
#[cfg(verus_keep_ghost)]
verus! {

pub(super) type Projection<I, O> = spec_fn(I) -> O;

pub(super) open spec fn projects<I, O, F: Fn(I) -> O>(f: F, view: Projection<I, O>) -> bool {
    &&& forall|x: I| #[trigger] call_requires(f, (x,))
    &&& forall|x: I, y: O| #[trigger] call_ensures(f, (x,), y) ==> y == view(x)
}

pub(super) open spec fn total<I, O, F: Fn(I) -> O>(f: F) -> bool {
    &&& forall|x: I| #[trigger] call_requires(f, (x,))
    &&& forall|x: I, a: O, b: O| #[trigger] call_ensures(f, (x,), a) && #[trigger] call_ensures(f, (x,), b) ==> a == b
}

pub(super) open spec fn result_of<I, O, F: Fn(I) -> O>(f: F) -> Projection<I, O> {
    |x: I| choose|y: O| call_ensures(f, (x,), y)
}

pub(super) proof fn total_projects<I, O, F: Fn(I) -> O>(f: F)
    requires total(f),
    ensures projects(f, result_of(f)),
{
    assert forall|x: I, y: O| #[trigger] call_ensures(f, (x,), y) implies y == result_of(f)(x) by {
        assert(exists|z: O| call_ensures(f, (x,), z));
        let c = choose|z: O| call_ensures(f, (x,), z);
        assert(call_ensures(f, (x,), c));
        assert(result_of(f)(x) == c);
    }
}

pub(super) proof fn result_matches<I, O, F: Fn(I) -> O>(f: F, view: Projection<I, O>)
    requires
        total(f),
        forall|x: I| #[trigger] call_ensures(f, (x,), view(x)),
    ensures
        forall|x: I| #[trigger] result_of(f)(x) == view(x),
{
    assert forall|x: I| #[trigger] result_of(f)(x) == view(x) by {
        assert(call_ensures(f, (x,), view(x)));
        assert(exists|z: O| call_ensures(f, (x,), z));
        let c = choose|z: O| call_ensures(f, (x,), z);
        assert(call_ensures(f, (x,), c));
        assert(result_of(f)(x) == c);
    }
}

pub(super) open spec fn row_links<I, D>(
    rows: Seq<(I, Row<D>)>, identity: Projection<I, u128>,
) -> Seq<Link> {
    Seq::new(rows.len(), |i: int| {
        let span = rows[i].1.extent;
        Link { id: identity(rows[i].0), predecessor: span.predecessor, begins_log: span.begins_log,
            base: span.base, end: span.end }
    })
}

pub(super) open spec fn row_holds<I, D>(
    rows: Seq<(I, Row<D>)>, past: Projection<D, bool>,
) -> Seq<bool> {
    Seq::new(rows.len(), |i: int| match rows[i].1.state {
        SegmentRetirementState::Settled(deadline) => !past(deadline),
        _ => true,
    })
}

pub(super) open spec fn row_settled<I, D>(rows: Seq<(I, Row<D>)>) -> Seq<bool> {
    Seq::new(rows.len(), |i: int| rows[i].1.state is Settled)
}

pub(super) open spec fn row_deadlines<I, D>(
    rows: Seq<(I, Row<D>)>, view: Projection<D, i64>,
) -> Seq<Option<i64>> {
    Seq::new(rows.len(), |i: int| match rows[i].1.state {
        SegmentRetirementState::Settled(deadline) => Some(view(deadline)),
        _ => None,
    })
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires projects(key, identity@),
    ensures observes(out, row_links(rows@, identity@)),
))]
pub(super) fn link_reader<'a, I: Copy, D: Copy, K: Fn(I) -> u128 + Copy + 'a>(
    rows: &'a [(I, Row<D>)], key: K,
    #[cfg(verus_keep_ghost)] identity: Ghost<Projection<I, u128>>,
) -> impl Fn(usize) -> Link + Copy + 'a {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires i < rows@.len(),
        ensures out == row_links(rows@, identity@)[i as int],
    ))]
    move |i: usize| -> Link {
        let (id, row) = rows[i];
        let span = row.extent;
        Link { id: key(id), predecessor: span.predecessor, begins_log: span.begins_log,
            base: span.base, end: span.end }
    }
}

/// Only settlement followed by positive expiry releases a copy.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires total(key), total(expired),
    ensures observed_frontier(row_links(rows@, result_of(key)),
        copies(row_links(rows@, result_of(key)), row_holds(rows@, result_of(expired))), out),
))]
pub(super) fn collection<I: Copy, D: Copy, K: Fn(I) -> u128 + Copy, P: Fn(D) -> bool>(
    rows: &[(I, Row<D>)], key: K, expired: P,
) -> u64 {
    #[cfg(verus_keep_ghost)]
    let identity: Ghost<Projection<I, u128>> = verus_exec_expr! { Ghost(result_of(key)) };
    #[cfg(verus_keep_ghost)]
    let past: Ghost<Projection<D, bool>> = verus_exec_expr! { Ghost(result_of(expired)) };
    #[cfg(verus_keep_ghost)]
    proof! {
        total_projects(key);
        total_projects(expired);
    }
    let link_at = link_reader(rows, key, #[cfg(verus_keep_ghost)] identity);
    let held = {
        #[cfg_attr(verus_keep_ghost, verus_spec(out =>
            requires i < rows@.len(),
            ensures out == row_holds(rows@, past@)[i as int],
        ))]
        |i: usize| -> bool {
            match rows[i].1.state.deadline() {
                Some(until) => !expired(until),
                None => true,
            }
        }
    };
    from_journal(
        rows.len(), link_at, held,
        #[cfg(verus_keep_ghost)] verus_exec_expr! { Ghost(row_links(rows@, identity@)) },
        #[cfg(verus_keep_ghost)] verus_exec_expr! { Ghost(row_holds(rows@, past@)) },
    )
}

/// Live admission requires settlement alone, including unexpired leases.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires total(key),
    ensures admission(row_links(rows@, result_of(key)), row_settled(rows@), id, base, end, out),
))]
pub(super) fn predecessor<I: Copy, D: Copy, K: Fn(I) -> u128 + Copy>(
    id: u128, base: u64, end: u64, rows: &[(I, Row<D>)], key: K,
) -> bool {
    #[cfg(verus_keep_ghost)]
    let identity: Ghost<Projection<I, u128>> = verus_exec_expr! { Ghost(result_of(key)) };
    #[cfg(verus_keep_ghost)]
    proof! { total_projects(key); }
    let link_at = link_reader(rows, key, #[cfg(verus_keep_ghost)] identity);
    let is_settled = {
        #[cfg_attr(verus_keep_ghost, verus_spec(out =>
            requires i < rows@.len(),
            ensures out == row_settled(rows@)[i as int],
        ))]
        |i: usize| -> bool { rows[i].1.state.deadline().is_some() }
    };
    predecessor_settled(
        id, base, end, rows.len(), link_at, is_settled,
        #[cfg(verus_keep_ghost)] verus_exec_expr! { Ghost(row_links(rows@, identity@)) },
        #[cfg(verus_keep_ghost)] verus_exec_expr! { Ghost(row_settled(rows@)) },
    )
}

/// The terminal receipt needs the greatest deadline on the exact chain.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires total(key), total(micros),
    ensures terminal_result(row_links(rows@, result_of(key)), row_deadlines(rows@, result_of(micros)), last, end, out),
))]
pub(super) fn terminal<I: Copy, D: Copy, K: Fn(I) -> u128 + Copy, M: Fn(D) -> i64>(
    last: u128, end: u64, rows: &[(I, Row<D>)], key: K, micros: M,
) -> Option<i64> {
    #[cfg(verus_keep_ghost)]
    let identity: Ghost<Projection<I, u128>> = verus_exec_expr! { Ghost(result_of(key)) };
    #[cfg(verus_keep_ghost)]
    let view: Ghost<Projection<D, i64>> = verus_exec_expr! { Ghost(result_of(micros)) };
    #[cfg(verus_keep_ghost)]
    proof! {
        total_projects(key);
        total_projects(micros);
    }
    let link_at = link_reader(rows, key, #[cfg(verus_keep_ghost)] identity);
    let read_deadline = {
        #[cfg_attr(verus_keep_ghost, verus_spec(out =>
            requires i < rows@.len(),
            ensures out == row_deadlines(rows@, view@)[i as int],
        ))]
        |i: usize| -> Option<i64> {
            match rows[i].1.state.deadline() {
                Some(until) => Some(micros(until)),
                None => None,
            }
        }
    };
    tiled_deadline(
        last, end, rows.len(), link_at, read_deadline,
        #[cfg(verus_keep_ghost)] verus_exec_expr! { Ghost(row_links(rows@, identity@)) },
        #[cfg(verus_keep_ghost)] verus_exec_expr! { Ghost(row_deadlines(rows@, view@)) },
    )
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod parked_tests {
    use super::{Link, WindowStep, copy_step, path_step, window_step};

    #[test]
    fn only_a_tail_probe_may_visit_an_unsettled_or_overflowing_link() {
        assert!(path_step(u64::MAX, 1, u64::MAX, None, false, true));
        assert!(!path_step(u64::MAX, 1, u64::MAX, Some(1), true, true));
        assert!(!path_step(3, 1, 3, Some(1), false, true));
        assert!(!path_step(3, 1, 3, Some(2), true, true));
        assert!(path_step(3, 1, 3, Some(2), true, false));
        assert!(!path_step(2, 1, 3, None, true, false));
    }

    #[test]
    fn an_exact_empty_barrier_must_be_unique_and_settled() {
        let row = Link { id: 8, predecessor: Some(7), begins_log: false, base: 6, end: 5 };
        assert_eq!(copy_step(row, true, 8, 6, 5, false), Some(true));
        assert_eq!(copy_step(row, true, 8, 6, 5, true), None);
        assert_eq!(copy_step(row, true, 8, 4, 5, false), None);
        assert_eq!(copy_step(row, false, 9, 6, 5, false), None);
    }

    #[test]
    fn a_window_finishes_only_after_all_pages_and_tails() {
        assert_eq!(window_step(false, true, true, 3, 3, true), WindowStep::Read);
        assert_eq!(window_step(true, false, false, 0, 3, false), WindowStep::Read);
        assert_eq!(window_step(false, false, false, 3, 3, false), WindowStep::Wait);
        assert_eq!(window_step(false, false, true, 2, 3, false), WindowStep::Wait);
        assert_eq!(window_step(false, false, true, 3, 3, true), WindowStep::Complete);
        assert_eq!(window_step(false, false, true, 4, 3, true), WindowStep::Restart);
    }
}
