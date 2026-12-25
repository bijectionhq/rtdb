//! The nodes of a packed tree of boxes, how they are built, and what a search opens.
//!
//! The box of a node is around the boxes of its children. So a node whose box doesn't meet the one that is sought holds
//! nothing that does, and `searched` and `paired` miss no item that nobody refused.
//! `verification/verus/box_tree` mounts this file.

#![allow(unexpected_cfgs)]

use crate::boxes::{Bounds, boxes_meet, joined, wider};

#[cfg(verus_keep_ghost)]
use crate::{boxes::{around, around_through, meet, the_outer_box_meets}, float::ieee};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Children of one node, at most.
const FANOUT: usize = 16;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Node {
    bbox: Bounds,
    item: Option<usize>,
    children: Vec<usize>,
}

/// The items stand first, in their order, and each node stands after its children.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Nodes {
    list: Vec<Node>,
}

#[cfg(not(verus_keep_ghost))]
pub trait Members: Sized {}
#[cfg(not(verus_keep_ghost))]
impl<T> Members for T {}

#[cfg(verus_keep_ghost)]
verus! {

/// Node `leaf` is node `id` or stands below it.
pub closed spec fn leads(nodes: Seq<Node>, id: int, leaf: int) -> bool
    decreases id,
{
    0 <= id < nodes.len() && (id == leaf || exists|k: int| 0 <= k < nodes[id].children@.len()
        && ((#[trigger] nodes[id].children@[k]) as int) < id && leads(nodes, nodes[id].children@[k] as int, leaf))
}

/// Each node's box is around its children, which stand before it. An item has none, and every other node has one.
closed spec fn laid(nodes: Seq<Node>) -> bool {
    &&& forall|id: int, k: int| 0 <= id < nodes.len() && 0 <= k < nodes[id].children@.len() ==>
        (#[trigger] nodes[id].children@[k]) < id && around(nodes[id].bbox, nodes[nodes[id].children@[k] as int].bbox)
    &&& forall|id: int| 0 <= id < nodes.len() ==> ((#[trigger] nodes[id]).item is Some <==> nodes[id].children@.len() == 0)
}

/// The span of time `outer` holds `inner`.
pub open spec fn spans(outer: [i64; 2], inner: [i64; 2]) -> bool { outer@[0] <= inner@[0] && inner@[1] <= outer@[1] }

pub open spec fn grown(before: Seq<Node>, after: Seq<Node>) -> bool {
    before.len() <= after.len() && forall|id: int| 0 <= id < before.len() ==> #[trigger] after[id] == before[id]
}

pub open spec fn present(nodes: Seq<Node>, ids: Seq<usize>) -> bool {
    forall|id: usize| #[trigger] ids.contains(id) ==> id < nodes.len()
}

/// One of `ids` leads to the node `leaf`.
pub open spec fn reached(nodes: Seq<Node>, ids: Seq<usize>, leaf: int) -> bool {
    exists|id: usize| #[trigger] ids.contains(id) && leads(nodes, id as int, leaf)
}

/// The two nodes of a pair lead to these two, in this order.
pub open spec fn both(a: Seq<Node>, b: Seq<Node>, pair: (usize, usize), m: int, n: int) -> bool {
    leads(a, pair.0 as int, m) && leads(b, pair.1 as int, n)
}

pub open spec fn parted(a: Seq<Node>, b: Seq<Node>, pairs: Seq<(usize, usize)>, m: int, n: int) -> bool {
    exists|pair: (usize, usize)| #[trigger] pairs.contains(pair) && both(a, b, pair, m, n)
}

pub open spec fn pairs_present(a: Seq<Node>, b: Seq<Node>, pairs: Seq<(usize, usize)>) -> bool {
    forall|pair: (usize, usize)| #[trigger] pairs.contains(pair) ==> pair.0 < a.len() && pair.1 < b.len()
}

impl Nodes {
    pub closed spec fn nodes(self) -> Seq<Node> { self.list@ }

    pub closed spec fn sound(self) -> bool { laid(self.list@) }

    pub closed spec fn item(self, id: int) -> Option<usize> { self.list@[id].item }

    pub closed spec fn bounds(self, id: int) -> Bounds { self.list@[id].bbox }

    /// Node `leaf` holds this item, stands below `root`, and its box meets `sought`.
    pub open spec fn matches(self, root: usize, sought: Bounds, leaf: int, item: usize) -> bool {
        leads(self.nodes(), root as int, leaf) && self.item(leaf) == Some(item) && meet(self.bounds(leaf), sought)
    }

    /// Two nodes below `root` hold these two items, which differ, and their boxes meet.
    pub open spec fn pair_matches(self, root: usize, m: int, n: int, a: usize, b: usize) -> bool {
        &&& leads(self.nodes(), root as int, m) && leads(self.nodes(), root as int, n)
        &&& self.item(m) == Some(a) && self.item(n) == Some(b) && a != b
        &&& meet(self.bounds(m), self.bounds(n))
    }

    /// The nodes hold these boxes, each as the item of its position, and no other item.
    pub open spec fn holds(self, boxes: Seq<Bounds>) -> bool {
        &&& boxes.len() <= self.nodes().len()
        &&& forall|i: int| 0 <= i < boxes.len() ==> #[trigger] self.item(i) == Some(i as usize) && self.bounds(i) == boxes[i]
        &&& forall|i: int| boxes.len() <= i < self.nodes().len() ==> #[trigger] self.item(i) is None
    }
}

pub(crate) proof fn pushed_members<T>(before: Seq<T>, last: T)
    ensures
        before.push(last).contains(last),
        forall|x: T| #[trigger] before.push(last).contains(x) <==> before.contains(x) || x == last,
{
    assert(before.push(last)[before.len() as int] == last);
    assert forall|x: T| #[trigger] before.push(last).contains(x) <==> before.contains(x) || x == last by {
        if before.contains(x) {
            let k = choose|k: int| 0 <= k < before.len() && before[k] == x;
            assert(before.push(last)[k] == x);
        }
        if before.push(last).contains(x) {
            let k = choose|k: int| 0 <= k < before.push(last).len() && before.push(last)[k] == x;
            if k < before.len() { assert(before[k] == x); }
        }
    }
}

pub(crate) proof fn popped_members<T>(before: Seq<T>)
    requires before.len() > 0,
    ensures
        before.contains(before.last()),
        forall|x: T| #![trigger before.contains(x)] #![trigger before.drop_last().contains(x)]
            before.contains(x) <==> before.drop_last().contains(x) || x == before.last(),
{
    pushed_members(before.drop_last(), before.last());
    assert(before.drop_last().push(before.last()) =~= before);
}

/// Nodes that are added change nothing below the ones that were there.
proof fn still_leads(before: Seq<Node>, after: Seq<Node>, id: int, leaf: int)
    requires grown(before, after), leads(before, id, leaf),
    ensures leads(after, id, leaf),
    decreases id,
{
    if id != leaf {
        let k = choose|k: int| 0 <= k < before[id].children@.len() && ((#[trigger] before[id].children@[k]) as int) < id
            && leads(before, before[id].children@[k] as int, leaf);
        still_leads(before, after, before[id].children@[k] as int, leaf);
        assert(after[id] == before[id]);
        assert(after[id].children@[k] == before[id].children@[k]);
        assert(leads(after, after[id].children@[k] as int, leaf));
    }
}

proof fn still_reached(before: Seq<Node>, after: Seq<Node>, ids: Seq<usize>, leaf: int)
    requires grown(before, after), reached(before, ids, leaf),
    ensures reached(after, ids, leaf),
{
    let id = choose|id: usize| #[trigger] ids.contains(id) && leads(before, id as int, leaf);
    still_leads(before, after, id as int, leaf);
}

/// The box of a node is around that of every node below it.
proof fn around_all_below(nodes: Seq<Node>, id: int, leaf: int)
    requires laid(nodes), leads(nodes, id, leaf),
    ensures 0 <= leaf <= id, around(nodes[id].bbox, nodes[leaf].bbox),
    decreases id,
{
    if id != leaf {
        let k = choose|k: int| 0 <= k < nodes[id].children@.len() && ((#[trigger] nodes[id].children@[k]) as int) < id
            && leads(nodes, nodes[id].children@[k] as int, leaf);
        let child = nodes[id].children@[k] as int;
        around_all_below(nodes, child, leaf);
        around_through(nodes[id].bbox, nodes[child].bbox, nodes[leaf].bbox);
    }
}

/// What meets a node below meets the node.
proof fn meets_from_below(nodes: Seq<Node>, id: int, leaf: int, sought: Bounds)
    requires laid(nodes), leads(nodes, id, leaf), meet(nodes[leaf].bbox, sought),
    ensures meet(nodes[id].bbox, sought),
{
    around_all_below(nodes, id, leaf);
    the_outer_box_meets(nodes[id].bbox, nodes[leaf].bbox, sought);
}

/// An item leads to no node but its own.
proof fn an_item_leads_nowhere(nodes: Seq<Node>, id: int, leaf: int)
    requires laid(nodes), leads(nodes, id, leaf), nodes[id].item is Some,
    ensures leaf == id,
{
    if id != leaf { let k = a_child_leads(nodes, id, leaf); }
}

/// Nodes above two boxes that meet have boxes that meet.
proof fn pair_meets_from_below(nodes: Seq<Node>, pair: (usize, usize), m: int, n: int)
    requires laid(nodes), both(nodes, nodes, pair, m, n), meet(nodes[m].bbox, nodes[n].bbox),
    ensures meet(nodes[pair.0 as int].bbox, nodes[pair.1 as int].bbox),
{
    meets_from_below(nodes, pair.0 as int, m, nodes[n].bbox);
    meets_from_below(nodes, pair.1 as int, n, nodes[pair.0 as int].bbox);
}

/// A child of `id` leads to every node below `id`.
proof fn a_child_leads(nodes: Seq<Node>, id: int, leaf: int) -> (k: int)
    requires leads(nodes, id, leaf), id != leaf,
    ensures 0 <= k < nodes[id].children@.len(), leads(nodes, nodes[id].children@[k] as int, leaf),
{
    choose|k: int| 0 <= k < nodes[id].children@.len() && ((#[trigger] nodes[id].children@[k]) as int) < id
        && leads(nodes, nodes[id].children@[k] as int, leaf)
}

/// What a walk has given out, and what it was told to pass over.
pub trait Members: Sized {
    spec fn seen(&self, item: usize) -> bool;
    spec fn refused(&self, id: usize) -> bool;
    spec fn seen_pair(&self, a: usize, b: usize) -> bool;
    spec fn refused_pair(&self, left: usize, right: usize) -> bool;
}

pub open spec fn passed_over<V: Members>(walk: V, nodes: Seq<Node>, leaf: int) -> bool {
    exists|id: usize| #[trigger] walk.refused(id) && leads(nodes, id as int, leaf)
}

/// The item waits below a pending node, was given out, or stands below a node that was passed over.
pub open spec fn settled<V: Members>(walk: V, nodes: Seq<Node>, pending: Seq<usize>, leaf: int, item: usize) -> bool {
    reached(nodes, pending, leaf) || walk.seen(item) || passed_over(walk, nodes, leaf)
}

pub open spec fn pair_passed_over<V: Members>(walk: V, nodes: Seq<Node>, m: int, n: int) -> bool {
    exists|pair: (usize, usize)| #[trigger] walk.refused_pair(pair.0, pair.1) && both(nodes, nodes, pair, m, n)
}

pub open spec fn pair_seen<V: Members>(walk: V, a: usize, b: usize) -> bool {
    if a <= b { walk.seen_pair(a, b) } else { walk.seen_pair(b, a) }
}

/// So for a pair, in either order.
pub open spec fn pair_settled<V: Members>(
    walk: V, nodes: Seq<Node>, pending: Seq<(usize, usize)>, m: int, n: int, a: usize, b: usize,
) -> bool {
    ||| parted(nodes, nodes, pending, m, n) || parted(nodes, nodes, pending, n, m)
    ||| pair_seen(walk, a, b)
    ||| pair_passed_over(walk, nodes, m, n) || pair_passed_over(walk, nodes, n, m)
}

pub open spec fn keeps<V: Members>(before: V, after: V) -> bool {
    &&& forall|item: usize| #[trigger] before.seen(item) ==> after.seen(item)
    &&& forall|id: usize| #[trigger] before.refused(id) ==> after.refused(id)
}

pub open spec fn keeps_pairs<V: Members>(before: V, after: V) -> bool {
    &&& forall|a: usize, b: usize| #[trigger] before.seen_pair(a, b) ==> after.seen_pair(a, b)
    &&& forall|a: usize, b: usize| #[trigger] before.refused_pair(a, b) ==> after.refused_pair(a, b)
}

/// What was settled before node `id` was taken stays settled, but for what stands below `id`.
proof fn stays_settled<V: Members>(
    walk: V, later: V, nodes: Seq<Node>, before: Seq<usize>, after: Seq<usize>, id: usize, leaf: int, item: usize,
)
    requires
        settled(walk, nodes, before, leaf, item), keeps(walk, later),
        forall|x: usize| #[trigger] before.contains(x) ==> x == id || after.contains(x),
    ensures settled(later, nodes, after, leaf, item) || leads(nodes, id as int, leaf),
{
    if reached(nodes, before, leaf) {
        let x = choose|x: usize| #[trigger] before.contains(x) && leads(nodes, x as int, leaf);
        assert(x == id || after.contains(x));
    } else if passed_over(walk, nodes, leaf) {
        let x = choose|x: usize| #[trigger] walk.refused(x) && leads(nodes, x as int, leaf);
        assert(later.refused(x));
    }
}

proof fn a_pair_waits_or_was_taken(
    nodes: Seq<Node>, before: Seq<(usize, usize)>, after: Seq<(usize, usize)>, taken: (usize, usize), m: int, n: int,
)
    requires
        parted(nodes, nodes, before, m, n),
        forall|x: (usize, usize)| #[trigger] before.contains(x) ==> x == taken || after.contains(x),
    ensures parted(nodes, nodes, after, m, n) || both(nodes, nodes, taken, m, n),
{
    let x = choose|x: (usize, usize)| #[trigger] before.contains(x) && both(nodes, nodes, x, m, n);
    assert(x == taken || after.contains(x));
}

proof fn a_pair_stays_passed_over<V: Members>(walk: V, later: V, nodes: Seq<Node>, m: int, n: int)
    requires pair_passed_over(walk, nodes, m, n), keeps_pairs(walk, later),
    ensures pair_passed_over(later, nodes, m, n),
{
    let x = choose|x: (usize, usize)| #[trigger] walk.refused_pair(x.0, x.1) && both(nodes, nodes, x, m, n);
    assert(later.refused_pair(x.0, x.1));
}

/// As `stays_settled`, for the pair of nodes that was taken.
proof fn a_pair_stays_settled<V: Members>(
    walk: V, later: V, nodes: Seq<Node>, before: Seq<(usize, usize)>, after: Seq<(usize, usize)>, taken: (usize, usize),
    m: int, n: int, a: usize, b: usize,
)
    requires
        pair_settled(walk, nodes, before, m, n, a, b), keeps_pairs(walk, later),
        forall|x: (usize, usize)| #[trigger] before.contains(x) ==> x == taken || after.contains(x),
    ensures
        pair_settled(later, nodes, after, m, n, a, b) || both(nodes, nodes, taken, m, n) || both(nodes, nodes, taken, n, m),
{
    if parted(nodes, nodes, before, m, n) {
        a_pair_waits_or_was_taken(nodes, before, after, taken, m, n);
    } else if parted(nodes, nodes, before, n, m) {
        a_pair_waits_or_was_taken(nodes, before, after, taken, n, m);
    } else if pair_passed_over(walk, nodes, m, n) {
        a_pair_stays_passed_over(walk, later, nodes, m, n);
    } else if pair_passed_over(walk, nodes, n, m) {
        a_pair_stays_passed_over(walk, later, nodes, n, m);
    }
}

/// The same nodes in another order lead to the same ones.
proof fn rearranged(nodes: Seq<Node>, before: Seq<usize>, after: Seq<usize>)
    requires forall|id: usize| #[trigger] after.contains(id) == before.contains(id),
    ensures
        present(nodes, before) ==> present(nodes, after),
        forall|leaf: int| #[trigger] reached(nodes, before, leaf) ==> reached(nodes, after, leaf),
{
    assert forall|leaf: int| #[trigger] reached(nodes, before, leaf) implies reached(nodes, after, leaf) by {
        let id = choose|id: usize| #[trigger] before.contains(id) && leads(nodes, id as int, leaf);
        assert(after.contains(id));
    }
}

}

/// Puts nodes in an order before they are packed, and accounts for it.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) trait Arranges<E> {
    /// How many nodes of a level of this length are arranged together, a multiple of the fan-out.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out > 0))]
    fn tile(&self, length: usize) -> usize;

    /// Orders `ids[from..to]`, by their middles from west to east where `across`, and else from south to north. The order
    /// changes what a search costs and not what it finds, so nothing is promised of it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires ieee(), from <= to <= old(ids)@.len(), present(nodes.nodes(), old(ids)@),
        ensures
            final(ids)@.len() == old(ids)@.len(),
            forall|id: usize| #[trigger] final(ids)@.contains(id) == old(ids)@.contains(id),
    ))]
    fn arrange(&mut self, nodes: &Nodes, ids: &mut Vec<usize>, from: usize, to: usize, across: bool) -> Result<(), E>;
}

/// Whoever searches the tree. `Ok(false)` of `enter` passes over a node with all below it, `Ok(true)` of `visit` ends the walk.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) trait Visits<E>: Members {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures keeps(*old(self), *final(self)), out matches Ok(false) ==> final(self).refused(id),
    ))]
    fn enter(&mut self, id: usize) -> Result<bool, E>;

    #[cfg_attr(verus_keep_ghost, verus_spec(ensures keeps(*old(self), *final(self)), final(self).seen(item)))]
    fn visit(&mut self, item: usize) -> Result<bool, E>;
}

/// Whoever wants the pairs of items that meet. A pair is given with its lower item first.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) trait VisitsPairs<E>: Members {
    /// Accounts for a pair of nodes.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures keeps_pairs(*old(self), *final(self))))]
    fn charge(&mut self) -> Result<(), E>;

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures keeps_pairs(*old(self), *final(self)), !out ==> final(self).refused_pair(left, right),
    ))]
    fn allow(&mut self, left: usize, right: usize) -> bool;

    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires a < b,
        ensures keeps_pairs(*old(self), *final(self)), final(self).seen_pair(a, b),
    ))]
    fn visit(&mut self, a: usize, b: usize) -> Result<bool, E>;
}

/// Packs boxes into a tree. It gives the nodes and the root, or no root where there are no boxes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures
        out matches Ok(tree) ==> {
            &&& tree.0.sound() && tree.0.holds(boxes@)
            &&& tree.1 is None ==> boxes@.len() == 0
            &&& tree.1 matches Some(root) ==> {
                &&& root < tree.0.nodes().len()
                &&& forall|leaf: int| 0 <= leaf < boxes@.len() ==> #[trigger] leads(tree.0.nodes(), root as int, leaf)
            }
        },
))]
#[cfg_attr(verus_keep_ghost, verifier::exec_allows_no_decreases_clause)]
pub(crate) fn packed<E, A: Arranges<E>>(boxes: &[Bounds], room: usize, by: &mut A) -> Result<(Nodes, Option<usize>), E> {
    let mut nodes = Nodes { list: Vec::with_capacity(room) };
    let mut level: Vec<usize> = Vec::with_capacity(boxes.len());
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            ieee(),
            at <= boxes@.len(), nodes.list@.len() == at, level@.len() == at, laid(nodes.list@),
            forall|i: int| 0 <= i < at ==> (#[trigger] nodes.list@[i]).item == Some(i as usize) && nodes.list@[i].bbox == boxes@[i],
            forall|i: int| 0 <= i < at ==> #[trigger] level@[i] == i,
        decreases boxes@.len() - at,
    ))]
    while at < boxes.len() {
        nodes.list.push(Node { bbox: boxes[at], item: Some(at), children: Vec::new() });
        level.push(at);
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|leaf: int| 0 <= leaf < boxes@.len() implies #[trigger] reached(nodes.list@, level@, leaf) by {
            assert(level@[leaf] == leaf);
            assert(level@.contains(leaf as usize));
            assert(leads(nodes.list@, leaf, leaf));
        }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            ieee(),
            laid(nodes.list@), nodes.holds(boxes@), present(nodes.list@, level@), boxes@.len() > 0 ==> level@.len() > 0,
            forall|leaf: int| 0 <= leaf < boxes@.len() ==> #[trigger] reached(nodes.list@, level@, leaf),
        ensures level@.len() <= 1,
    ))]
    while level.len() > 1 {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = level@; }
        let length = level.len();
        match by.arrange(&nodes, &mut level, 0, length, true) { Ok(()) => {}, Err(error) => return Err(error) }
        #[cfg(verus_keep_ghost)]
        proof! {
            rearranged(nodes.list@, before, level@);
            assert forall|leaf: int| 0 <= leaf < boxes@.len() implies #[trigger] reached(nodes.list@, level@, leaf) by {
                assert(reached(nodes.list@, before, leaf));
            }
        }
        let tile = by.tile(level.len());
        let mut from: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                ieee(),
                tile > 0, from <= level@.len(), level@.len() > 1, present(nodes.list@, level@),
                forall|leaf: int| 0 <= leaf < boxes@.len() ==> #[trigger] reached(nodes.list@, level@, leaf),
            decreases level@.len() - from,
        ))]
        while from < level.len() {
            let to = if level.len() - from > tile { from + tile } else { level.len() };
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost before = level@; }
            match by.arrange(&nodes, &mut level, from, to, false) { Ok(()) => {}, Err(error) => return Err(error) }
            #[cfg(verus_keep_ghost)]
            proof! {
                rearranged(nodes.list@, before, level@);
                assert forall|leaf: int| 0 <= leaf < boxes@.len() implies #[trigger] reached(nodes.list@, level@, leaf) by {
                    assert(reached(nodes.list@, before, leaf));
                }
            }
            from = to;
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = nodes; }
        let next = nodes.add_level(level.as_slice());
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|leaf: int| 0 <= leaf < boxes@.len() implies #[trigger] reached(nodes.list@, next@, leaf) by {
                assert(reached(before.list@, level@, leaf));
            }
            assert forall|i: int| 0 <= i < boxes@.len() implies #[trigger] nodes.item(i) == Some(i as usize) && nodes.bounds(i) == boxes@[i] by {
                assert(before.item(i) == Some(i as usize));
                assert(nodes.list@[i] == before.list@[i]);
            }
            assert forall|i: int| boxes@.len() <= i < nodes.list@.len() implies #[trigger] nodes.item(i) is None by {
                if i < before.list@.len() {
                    assert(before.item(i) is None);
                    assert(nodes.list@[i] == before.list@[i]);
                }
            }
        }
        level = next;
    }
    if level.len() == 0 { return Ok((nodes, None)); }
    let root = level[0];
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(level@.contains(root));
        assert forall|leaf: int| 0 <= leaf < boxes@.len() implies #[trigger] leads(nodes.list@, root as int, leaf) by {
            assert(reached(nodes.list@, level@, leaf));
            let id = choose|id: usize| #[trigger] level@.contains(id) && leads(nodes.list@, id as int, leaf);
            assert(id == level@[0]);
        }
    }
    Ok((nodes, Some(root)))
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Nodes {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.nodes().len()))]
    pub(crate) fn len(&self) -> usize { self.list.len() }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires id < self.nodes().len(), ensures *out == self.bounds(id as int)))]
    pub(crate) fn bbox(&self, id: usize) -> &Bounds { &self.list[id].bbox }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires id < self.nodes().len(), ensures out == self.item(id as int)))]
    pub(crate) fn item_of(&self, id: usize) -> Option<usize> { self.list[id].item }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.sound(), id < self.nodes().len(),
        ensures
            present(self.nodes(), out@),
            forall|leaf: int| leaf != id && #[trigger] leads(self.nodes(), id as int, leaf) ==> reached(self.nodes(), out@, leaf),
    ))]
    pub(crate) fn children_of(&self, id: usize) -> &[usize] {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|x: usize| #[trigger] self.list@[id as int].children@.contains(x) implies x < self.list@.len() by {
                let k = choose|k: int| 0 <= k < self.list@[id as int].children@.len() && self.list@[id as int].children@[k] == x;
                assert(self.list@[id as int].children@[k] < id);
            }
            assert forall|leaf: int| leaf != id && #[trigger] leads(self.nodes(), id as int, leaf)
                implies reached(self.nodes(), self.list@[id as int].children@, leaf) by {
                let k = a_child_leads(self.list@, id as int, leaf);
                assert(self.list@[id as int].children@.contains(self.list@[id as int].children@[k]));
            }
        }
        self.list[id].children.as_slice()
    }

    /// The span of time of each node: that of an item, and else one that holds those of the children. So a node whose span
    /// is apart from the one that is sought holds no item that is in it. None where an item has no span.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.sound(),
        ensures
            out matches Some(hulls) ==> hulls@.len() == self.nodes().len()
                && forall|id: int, leaf: int| #[trigger] leads(self.nodes(), id, leaf) && self.item(leaf) is Some
                    ==> self.item(leaf)->Some_0 < times@.len() && spans(hulls@[id], times@[self.item(leaf)->Some_0 as int]),
    ))]
    pub(crate) fn hulls(&self, times: &[[i64; 2]]) -> Option<Vec<[i64; 2]>> {
        let mut hulls: Vec<[i64; 2]> = Vec::with_capacity(self.list.len());
        let mut id: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                id <= self.list@.len(), hulls@.len() == id, laid(self.list@),
                forall|n: int, leaf: int| n < id && #[trigger] leads(self.list@, n, leaf) && self.item(leaf) is Some
                    ==> self.item(leaf)->Some_0 < times@.len() && spans(hulls@[n], times@[self.item(leaf)->Some_0 as int]),
            decreases self.list@.len() - id,
        ))]
        while id < self.list.len() {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost known = hulls@; }
            let hull = match self.list[id].item {
                Some(item) => {
                    if item >= times.len() { return None; }
                    times[item]
                }
                None => {
                    let children = &self.list[id].children;
                    #[cfg(verus_keep_ghost)]
                    proof! { assert(children@.len() > 0); assert(self.list@[id as int].children@[0] < id); }
                    let mut hull = hulls[children[0]];
                    let mut at: usize = 1;
                    #[cfg_attr(verus_keep_ghost, verus_spec(
                        invariant
                            1 <= at <= children@.len(), id < self.list@.len(), hulls@.len() == id, laid(self.list@),
                            children@ == self.list@[id as int].children@,
                            forall|k: int| 0 <= k < at ==> spans(hull, hulls@[#[trigger] children@[k] as int]),
                        decreases children@.len() - at,
                    ))]
                    while at < children.len() {
                        #[cfg(verus_keep_ghost)]
                        proof! { assert(self.list@[id as int].children@[at as int] < id); }
                        let other = hulls[children[at]];
                        let from = if other[0] < hull[0] { other[0] } else { hull[0] };
                        let to = if other[1] > hull[1] { other[1] } else { hull[1] };
                        hull = [from, to];
                        at += 1;
                    }
                    hull
                }
            };
            hulls.push(hull);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|n: int, leaf: int| n < id + 1 && #[trigger] leads(self.list@, n, leaf) && self.item(leaf) is Some implies
                    self.item(leaf)->Some_0 < times@.len() && spans(hulls@[n], times@[self.item(leaf)->Some_0 as int]) by {
                    if n < id {
                        assert(hulls@[n] == known[n]);
                    } else if self.list@[n].item is Some {
                        an_item_leads_nowhere(self.list@, n, leaf);
                    } else {
                        let k = a_child_leads(self.list@, n, leaf);
                        let child = self.list@[n].children@[k] as int;
                        assert(leads(self.list@, child, leaf));
                        assert(spans(hulls@[n], known[child]));
                    }
                }
            }
            id += 1;
        }
        Some(hulls)
    }

    /// Adds the parents of `level`, one for each `FANOUT` of its nodes, and gives them in the same order.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires ieee(), old(self).sound(), present(old(self).nodes(), level@),
        ensures
            final(self).sound(), grown(old(self).nodes(), final(self).nodes()), present(final(self).nodes(), out@),
            level@.len() > 0 ==> out@.len() > 0,
            forall|id: int| old(self).nodes().len() <= id < final(self).nodes().len() ==> #[trigger] final(self).item(id) is None,
            forall|leaf: int| #[trigger] reached(old(self).nodes(), level@, leaf) ==> reached(final(self).nodes(), out@, leaf),
    ))]
    fn add_level(&mut self, level: &[usize]) -> Vec<usize> {
        let mut parents: Vec<usize> = Vec::with_capacity(level.len() / FANOUT + 1);
        let mut from: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                ieee(),
                from <= level@.len(), laid(self.list@), grown(old(self).list@, self.list@),
                present(old(self).list@, level@), present(self.list@, parents@), from > 0 ==> parents@.len() > 0,
                forall|id: int| old(self).list@.len() <= id < self.list@.len() ==> (#[trigger] self.list@[id]).item is None,
                forall|j: int, leaf: int| 0 <= j < from && #[trigger] leads(old(self).list@, level@[j] as int, leaf)
                    ==> reached(self.list@, parents@, leaf),
            decreases level@.len() - from,
        ))]
        while from < level.len() {
            let to = if level.len() - from > FANOUT { from + FANOUT } else { level.len() };
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost before = self.list@; let ghost known = parents@; }
            let parent = self.add_parent(level, from, to);
            parents.push(parent);
            #[cfg(verus_keep_ghost)]
            proof! {
                pushed_members(known, parent);
                assert forall|j: int, leaf: int| 0 <= j < to && #[trigger] leads(old(self).list@, level@[j] as int, leaf)
                    implies reached(self.list@, parents@, leaf) by {
                    if j < from {
                        still_reached(before, self.list@, known, leaf);
                        let id = choose|id: usize| #[trigger] known.contains(id) && leads(self.list@, id as int, leaf);
                        assert(parents@.contains(id));
                    } else {
                        still_leads(old(self).list@, before, level@[j] as int, leaf);
                        assert(leads(self.list@, parent as int, leaf));
                        assert(parents@.contains(parent));
                    }
                }
            }
            from = to;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|leaf: int| #[trigger] reached(old(self).list@, level@, leaf) implies reached(self.list@, parents@, leaf) by {
                let id = choose|id: usize| #[trigger] level@.contains(id) && leads(old(self).list@, id as int, leaf);
                let j = choose|j: int| 0 <= j < level@.len() && level@[j] == id;
                assert(leads(old(self).list@, level@[j] as int, leaf));
            }
        }
        parents
    }

    /// Adds the parent of `level[from..to]`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires ieee(), laid(old(self).list@), present(old(self).list@, level@), from < to <= level@.len(),
        ensures
            laid(final(self).list@), grown(old(self).list@, final(self).list@), final(self).list@.len() == old(self).list@.len() + 1,
            out == old(self).list@.len(), final(self).list@[out as int].item is None,
            forall|j: int, leaf: int| from <= j < to && #[trigger] leads(old(self).list@, level@[j] as int, leaf)
                ==> leads(final(self).list@, out as int, leaf),
    ))]
    fn add_parent(&mut self, level: &[usize], from: usize, to: usize) -> usize {
        let id = self.list.len();
        #[cfg(verus_keep_ghost)]
        proof! { assert(level@.contains(level@[from as int])); }
        let first = level[from];
        let mut children: Vec<usize> = Vec::with_capacity(to - from);
        children.push(first);
        let mut bbox = self.list[first].bbox;
        let mut at = from + 1;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                ieee(),
                from < at <= to <= level@.len(), self.list@ == old(self).list@, present(self.list@, level@),
                id == self.list@.len(), children@.len() == at - from,
                forall|k: int| 0 <= k < children@.len() ==> #[trigger] children@[k] == level@[from + k],
                forall|k: int| 0 <= k < children@.len() ==>
                    (#[trigger] children@[k]) < id && around(bbox, self.list@[children@[k] as int].bbox),
            decreases to - at,
        ))]
        while at < to {
            let child = level[at];
            #[cfg(verus_keep_ghost)]
            proof! { assert(level@.contains(level@[at as int])); }
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost narrower = bbox; let ghost known = children@; }
            bbox = joined(&bbox, &self.list[child].bbox);
            children.push(child);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|k: int| 0 <= k < children@.len()
                    implies (#[trigger] children@[k]) < id && around(bbox, self.list@[children@[k] as int].bbox) by {
                    if k < known.len() {
                        assert(children@[k] == known[k]);
                        around_through(bbox, narrower, self.list@[known[k] as int].bbox);
                    }
                }
            }
            at += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost kids = children@; }
        self.list.push(Node { bbox, item: None, children });
        #[cfg(verus_keep_ghost)]
        proof! {
            let before = old(self).list@;
            reveal_with_fuel(leads, 2);
            assert forall|j: int, leaf: int| from <= j < to && #[trigger] leads(before, level@[j] as int, leaf)
                implies leads(self.list@, id as int, leaf) by {
                assert(kids[j - from] == level@[j]);
                still_leads(before, self.list@, level@[j] as int, leaf);
                assert(leads(self.list@, self.list@[id as int].children@[j - from] as int, leaf));
            }
            assert forall|n: int, k: int| 0 <= n < self.list@.len() && 0 <= k < self.list@[n].children@.len() implies
                (#[trigger] self.list@[n].children@[k]) < n
                    && around(self.list@[n].bbox, self.list@[self.list@[n].children@[k] as int].bbox) by {
                if n < id { assert(self.list@[n] == before[n]); }
            }
        }
        id
    }

    /// Gives `by` each item below `root` whose box meets `sought`, in their packed order, until it wants no more. Nothing
    /// that meets is left out but what stands below a node that `by` passed over.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires ieee(), self.sound(), root < self.nodes().len(),
        ensures
            out matches Ok(false) ==> forall|leaf: int, item: usize| #[trigger] self.matches(root, *sought, leaf, item)
                ==> final(by).seen(item) || passed_over(*final(by), self.nodes(), leaf),
    ))]
    #[cfg_attr(verus_keep_ghost, verifier::exec_allows_no_decreases_clause)]
    pub(crate) fn searched<E, V: Visits<E>>(&self, root: usize, sought: &Bounds, by: &mut V) -> Result<bool, E> {
        let mut pending: Vec<usize> = Vec::new();
        pending.push(root);
        #[cfg(verus_keep_ghost)]
        proof! { pushed_members(Seq::<usize>::empty(), root); assert(pending@ =~= Seq::<usize>::empty().push(root)); }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                ieee(),
                self.sound(), present(self.nodes(), pending@),
                forall|leaf: int, item: usize| #[trigger] self.matches(root, *sought, leaf, item)
                    ==> settled(*by, self.nodes(), pending@, leaf, item),
            ensures pending@.len() == 0,
        ))]
        loop {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost before = pending@; let ghost walk = *by; }
            let Some(id) = pending.pop() else { break };
            #[cfg(verus_keep_ghost)]
            proof! { popped_members(before); assert(pending@ =~= before.drop_last()); assert(before.contains(id)); }
            let entered = match by.enter(id) { Ok(entered) => entered, Err(error) => return Err(error) };
            let met = entered && boxes_meet(&self.list[id].bbox, sought);
            if met {
                match self.list[id].item {
                    Some(item) => match by.visit(item) {
                        Ok(true) => return Ok(true),
                        Ok(false) => {}
                        Err(error) => return Err(error),
                    },
                    None => self.await_children(id, &mut pending),
                }
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|leaf: int, item: usize| #[trigger] self.matches(root, *sought, leaf, item)
                    implies settled(*by, self.nodes(), pending@, leaf, item) by {
                    stays_settled(walk, *by, self.nodes(), before, pending@, id, leaf, item);
                    if leads(self.nodes(), id as int, leaf) {
                        if !entered {
                            assert(by.refused(id));
                        } else if !met {
                            meets_from_below(self.list@, id as int, leaf, *sought);
                        } else if self.list@[id as int].item is Some {
                            an_item_leads_nowhere(self.list@, id as int, leaf);
                        } else {
                            assert(leaf != id);
                            assert(reached(self.nodes(), pending@, leaf));
                        }
                    }
                }
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|leaf: int, item: usize| #[trigger] self.matches(root, *sought, leaf, item)
                implies by.seen(item) || passed_over(*by, self.nodes(), leaf) by {
                assert(settled(*by, self.nodes(), pending@, leaf, item));
                assert(forall|x: usize| !pending@.contains(x));
            }
        }
        Ok(false)
    }

    /// Puts the children of `id` on the stack, the first one on top.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires self.sound(), id < self.nodes().len(), present(self.nodes(), old(pending)@),
        ensures
            present(self.nodes(), final(pending)@),
            forall|x: usize| #[trigger] old(pending)@.contains(x) ==> final(pending)@.contains(x),
            forall|leaf: int| leaf != id && #[trigger] leads(self.nodes(), id as int, leaf) ==> reached(self.nodes(), final(pending)@, leaf),
    ))]
    fn await_children(&self, id: usize, pending: &mut Vec<usize>) {
        let children = self.children_of(id);
        let mut at = children.len();
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at <= children@.len(), present(self.nodes(), children@), present(self.nodes(), pending@),
                forall|x: usize| #[trigger] old(pending)@.contains(x) ==> pending@.contains(x),
                forall|k: int| at <= k < children@.len() ==> pending@.contains(#[trigger] children@[k]),
            decreases at,
        ))]
        while at > 0 {
            at -= 1;
            #[cfg(verus_keep_ghost)]
            proof! { pushed_members(pending@, children@[at as int]); assert(children@.contains(children@[at as int])); }
            pending.push(children[at]);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|leaf: int| leaf != id && #[trigger] leads(self.nodes(), id as int, leaf)
                implies reached(self.nodes(), pending@, leaf) by {
                assert(reached(self.nodes(), children@, leaf));
                let x = choose|x: usize| #[trigger] children@.contains(x) && leads(self.nodes(), x as int, leaf);
                let k = choose|k: int| 0 <= k < children@.len() && children@[k] == x;
                assert(pending@.contains(children@[k]));
            }
        }
    }

    /// Gives `by` each pair of different items below `root` whose boxes meet, until it wants no more. No pair is left out
    /// but those below a pair of nodes that `by` doesn't allow.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires ieee(), self.sound(), root < self.nodes().len(),
        ensures
            out matches Ok(false) ==> forall|m: int, n: int, a: usize, b: usize| #[trigger] self.pair_matches(root, m, n, a, b)
                ==> pair_seen(*final(by), a, b) || pair_passed_over(*final(by), self.nodes(), m, n)
                    || pair_passed_over(*final(by), self.nodes(), n, m),
    ))]
    #[cfg_attr(verus_keep_ghost, verifier::exec_allows_no_decreases_clause)]
    pub(crate) fn paired<E, V: VisitsPairs<E>>(&self, root: usize, by: &mut V) -> Result<bool, E> {
        let mut pending: Vec<(usize, usize)> = Vec::new();
        pending.push((root, root));
        #[cfg(verus_keep_ghost)]
        proof! {
            pushed_members(Seq::<(usize, usize)>::empty(), (root, root));
            assert(pending@ =~= Seq::<(usize, usize)>::empty().push((root, root)));
            assert forall|m: int, n: int, a: usize, b: usize| #[trigger] self.pair_matches(root, m, n, a, b)
                implies pair_settled(*by, self.nodes(), pending@, m, n, a, b) by {
                assert(both(self.nodes(), self.nodes(), (root, root), m, n));
            }
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                ieee(),
                self.sound(), pairs_present(self.nodes(), self.nodes(), pending@),
                forall|m: int, n: int, a: usize, b: usize| #[trigger] self.pair_matches(root, m, n, a, b)
                    ==> pair_settled(*by, self.nodes(), pending@, m, n, a, b),
            ensures pending@.len() == 0,
        ))]
        loop {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost before = pending@; let ghost walk = *by; }
            let Some((left, right)) = pending.pop() else { break };
            #[cfg(verus_keep_ghost)]
            proof! { popped_members(before); assert(pending@ =~= before.drop_last()); assert(before.contains((left, right))); }
            match by.charge() { Ok(()) => {}, Err(error) => return Err(error) }
            let met = boxes_meet(&self.list[left].bbox, &self.list[right].bbox);
            let allowed = met && by.allow(left, right);
            if allowed {
                match (self.list[left].item, self.list[right].item) {
                    (Some(a), Some(b)) => {
                        if a != b {
                            let answer = if a < b { by.visit(a, b) } else { by.visit(b, a) };
                            match answer {
                                Ok(true) => return Ok(true),
                                Ok(false) => {}
                                Err(error) => return Err(error),
                            }
                        }
                    }
                    (_, _) => {
                        if left == right { self.await_own_pairs(left, &mut pending); } else { self.split(left, self, right, &mut pending); }
                    }
                }
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|m: int, n: int, a: usize, b: usize| #[trigger] self.pair_matches(root, m, n, a, b)
                    implies pair_settled(*by, self.nodes(), pending@, m, n, a, b) by {
                    a_pair_stays_settled(walk, *by, self.nodes(), before, pending@, (left, right), m, n, a, b);
                    if both(self.nodes(), self.nodes(), (left, right), m, n) {
                        self.a_taken_pair_is_settled(*by, pending@, (left, right), m, n, a, b, met, allowed);
                    } else if both(self.nodes(), self.nodes(), (left, right), n, m) {
                        self.a_taken_pair_is_settled(*by, pending@, (left, right), n, m, b, a, met, allowed);
                    }
                }
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|m: int, n: int, a: usize, b: usize| #[trigger] self.pair_matches(root, m, n, a, b)
                implies pair_seen(*by, a, b) || pair_passed_over(*by, self.nodes(), m, n) || pair_passed_over(*by, self.nodes(), n, m) by {
                assert(pair_settled(*by, self.nodes(), pending@, m, n, a, b));
                assert(forall|x: (usize, usize)| !pending@.contains(x));
            }
        }
        Ok(false)
    }

    /// Puts each pair of children of `id` on the stack, a child with itself too, the first pair on top.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires self.sound(), id < self.nodes().len(), pairs_present(self.nodes(), self.nodes(), old(pending)@),
        ensures
            pairs_present(self.nodes(), self.nodes(), final(pending)@),
            forall|x: (usize, usize)| #[trigger] old(pending)@.contains(x) ==> final(pending)@.contains(x),
            forall|m: int, n: int| m != id && n != id && #[trigger] both(self.nodes(), self.nodes(), (id, id), m, n)
                ==> parted(self.nodes(), self.nodes(), final(pending)@, m, n) || parted(self.nodes(), self.nodes(), final(pending)@, n, m),
    ))]
    fn await_own_pairs(&self, id: usize, pending: &mut Vec<(usize, usize)>) {
        let children = self.children_of(id);
        let mut first = children.len();
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                first <= children@.len(), present(self.nodes(), children@), pairs_present(self.nodes(), self.nodes(), pending@),
                forall|x: (usize, usize)| #[trigger] old(pending)@.contains(x) ==> pending@.contains(x),
                forall|i: int, k: int| first <= i <= k < children@.len()
                    ==> pending@.contains((#[trigger] children@[i], #[trigger] children@[k])),
            decreases first,
        ))]
        while first > 0 {
            first -= 1;
            let mut second = children.len();
            #[cfg_attr(verus_keep_ghost, verus_spec(
                invariant
                    first < children@.len(), first <= second <= children@.len(),
                    present(self.nodes(), children@), pairs_present(self.nodes(), self.nodes(), pending@),
                    forall|x: (usize, usize)| #[trigger] old(pending)@.contains(x) ==> pending@.contains(x),
                    forall|i: int, k: int| first < i <= k < children@.len()
                        ==> pending@.contains((#[trigger] children@[i], #[trigger] children@[k])),
                    forall|k: int| second <= k < children@.len()
                        ==> pending@.contains((children@[first as int], #[trigger] children@[k])),
                decreases second,
            ))]
            while second > first {
                second -= 1;
                #[cfg(verus_keep_ghost)]
                proof! {
                    pushed_members(pending@, (children@[first as int], children@[second as int]));
                    assert(children@.contains(children@[first as int]));
                    assert(children@.contains(children@[second as int]));
                }
                pending.push((children[first], children[second]));
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let nodes = self.nodes();
            assert forall|m: int, n: int| m != id && n != id && #[trigger] both(nodes, nodes, (id, id), m, n)
                implies parted(nodes, nodes, pending@, m, n) || parted(nodes, nodes, pending@, n, m) by {
                assert(reached(nodes, children@, m) && reached(nodes, children@, n));
                let x = choose|x: usize| #[trigger] children@.contains(x) && leads(nodes, x as int, m);
                let y = choose|y: usize| #[trigger] children@.contains(y) && leads(nodes, y as int, n);
                let i = choose|i: int| 0 <= i < children@.len() && children@[i] == x;
                let k = choose|k: int| 0 <= k < children@.len() && children@[k] == y;
                if i <= k {
                    assert(pending@.contains((children@[i], children@[k])));
                    assert(both(nodes, nodes, (x, y), m, n));
                } else {
                    assert(pending@.contains((children@[k], children@[i])));
                    assert(both(nodes, nodes, (y, x), n, m));
                }
            }
        }
    }

    /// Opens one node of a pair and puts each of its children with the other node on the stack, the first one on top. The
    /// wider node is opened, the left one where they are equal, and an item never. A child stays on its side, also where
    /// both trees have the same node ids.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            ieee(),
            self.sound(), other.sound(), left < self.nodes().len(), right < other.nodes().len(),
            self.item(left as int) is None || other.item(right as int) is None,
            pairs_present(self.nodes(), other.nodes(), old(pending)@),
        ensures
            pairs_present(self.nodes(), other.nodes(), final(pending)@),
            forall|x: (usize, usize)| #[trigger] old(pending)@.contains(x) ==> final(pending)@.contains(x),
            forall|m: int, n: int| self.item(m) is Some && other.item(n) is Some
                && #[trigger] both(self.nodes(), other.nodes(), (left, right), m, n)
                ==> parted(self.nodes(), other.nodes(), final(pending)@, m, n),
    ))]
    pub(crate) fn split(&self, left: usize, other: &Self, right: usize, pending: &mut Vec<(usize, usize)>) {
        let (a, b) = (&self.list[left], &other.list[right]);
        let left_opens = a.item.is_none() && (b.item.is_some() || wider(&a.bbox, &b.bbox));
        let children = if left_opens { self.children_of(left) } else { other.children_of(right) };
        let mut at = children.len();
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                ieee(),
                at <= children@.len(), left < self.nodes().len(), right < other.nodes().len(),
                left_opens ==> present(self.nodes(), children@), !left_opens ==> present(other.nodes(), children@),
                pairs_present(self.nodes(), other.nodes(), pending@),
                forall|x: (usize, usize)| #[trigger] old(pending)@.contains(x) ==> pending@.contains(x),
                forall|k: int| at <= k < children@.len()
                    ==> pending@.contains(if left_opens { (#[trigger] children@[k], right) } else { (left, children@[k]) }),
            decreases at,
        ))]
        while at > 0 {
            at -= 1;
            let pair = if left_opens { (children[at], right) } else { (left, children[at]) };
            #[cfg(verus_keep_ghost)]
            proof! { pushed_members(pending@, pair); assert(children@.contains(children@[at as int])); }
            pending.push(pair);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|m: int, n: int| self.item(m) is Some && other.item(n) is Some
                && #[trigger] both(self.nodes(), other.nodes(), (left, right), m, n)
                implies parted(self.nodes(), other.nodes(), pending@, m, n) by {
                let (nodes, below) = if left_opens { (self.nodes(), m) } else { (other.nodes(), n) };
                assert(reached(nodes, children@, below));
                let x = choose|x: usize| #[trigger] children@.contains(x) && leads(nodes, x as int, below);
                let k = choose|k: int| 0 <= k < children@.len() && children@[k] == x;
                let pair = if left_opens { (children@[k], right) } else { (left, children@[k]) };
                assert(pending@.contains(pair));
                assert(both(self.nodes(), other.nodes(), pair, m, n));
            }
        }
    }
}

#[cfg(verus_keep_ghost)]
verus! {

impl Nodes {
    /// Nothing but an item itself stands below it.
    pub(crate) proof fn an_item_stands_alone(self, id: int, leaf: int)
        requires self.sound(), leads(self.nodes(), id, leaf), self.item(id) is Some,
        ensures leaf == id,
    {
        an_item_leads_nowhere(self.list@, id, leaf);
    }

    /// What a walk over pairs has done with the pair of nodes that it took settles every pair of items below it.
    proof fn a_taken_pair_is_settled<V: Members>(
        self, walk: V, pending: Seq<(usize, usize)>, taken: (usize, usize), m: int, n: int, a: usize, b: usize,
        met: bool, allowed: bool,
    )
        requires
            self.sound(), both(self.nodes(), self.nodes(), taken, m, n),
            self.item(m) == Some(a), self.item(n) == Some(b), a != b,
            meet(self.bounds(m), self.bounds(n)) || meet(self.bounds(n), self.bounds(m)),
            met == meet(self.bounds(taken.0 as int), self.bounds(taken.1 as int)), allowed ==> met,
            met && !allowed ==> walk.refused_pair(taken.0, taken.1),
            allowed ==> match (self.item(taken.0 as int), self.item(taken.1 as int)) {
                (Some(i), Some(k)) => i != k ==> pair_seen(walk, i, k),
                _ => forall|x: int, y: int| self.item(x) is Some && self.item(y) is Some
                    && #[trigger] both(self.nodes(), self.nodes(), taken, x, y)
                    ==> parted(self.nodes(), self.nodes(), pending, x, y) || parted(self.nodes(), self.nodes(), pending, y, x),
            },
        ensures pair_settled(walk, self.nodes(), pending, m, n, a, b), pair_settled(walk, self.nodes(), pending, n, m, b, a),
    {
        let nodes = self.list@;
        pair_meets_from_below(nodes, taken, m, n);
        if !allowed {
            assert(walk.refused_pair(taken.0, taken.1));
            assert(pair_passed_over(walk, nodes, m, n));
        } else if self.item(taken.0 as int) is Some && self.item(taken.1 as int) is Some {
            an_item_leads_nowhere(nodes, taken.0 as int, m);
            an_item_leads_nowhere(nodes, taken.1 as int, n);
        }
    }
}

}
