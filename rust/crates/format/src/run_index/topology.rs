//! The nodes of a run index, read from bytes that are not trusted yet.
//!
//! [`read`] takes the whole topology or nothing. What it takes is one tree: each child stands before its parent and has no
//! other, every node but the last has a parent, and every page of the file has one leaf. So a walk from the root ends, and
//! it reaches the rows of every page. The blocks of a file that has them lie one behind the other in the order of the
//! leaves. `verification/verus/run_topology` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::{one_parent::OneParent, page_leaves::PageLeaves, prefix};
use rtdb_storage_encoding::field;

/// What a branch stores in the place of a child that it does not have.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const ABSENT_CHILD: u32 = 4294967295;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PointNode {
    Nil,
    IidBranch([Option<usize>; 4]),
    RecencyBranch(Vec<(Timestamp, usize)>),
    Leaf { page: usize, rows: usize },
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PointNode {
    /// Storage beyond the metadata node itself, using the caller's native layout.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match *self {
            PointNode::Nil => out == Some(0),
            PointNode::IidBranch(_) => out == Some(slots),
            PointNode::RecencyBranch(edges) => match out {
                Some(bytes) => bytes as int == edges@.len() * edge as int,
                None => edges@.len() * edge as int > usize::MAX,
            },
            PointNode::Leaf { .. } => out == Some(256),
        },
    ))]
    pub(crate) fn inventory_extra(&self, slots: usize, edge: usize) -> Option<usize> {
        match self {
            Self::Nil => Some(0),
            Self::IidBranch(_) => Some(slots),
            Self::RecencyBranch(edges) => edges.len().checked_mul(edge),
            Self::Leaf { .. } => Some(256),
        }
    }
}

/// Where the ids of a page's rows lie, and their digest.
pub(super) struct BlockPlace {
    pub page: usize,
    pub start: u64,
    pub end: u64,
    pub digest: [u8; 32],
}

pub(super) struct Topology {
    pub nodes: Vec<PointNode>,
    /// One for each leaf in the order of the leaves, or none where the file keeps no blocks.
    pub blocks: Vec<BlockPlace>,
    /// Where the last block ends.
    pub end: u64,
}

/// Why bytes are no topology.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Misread {
    Nodes,
    Truncated,
    Kind,
    Parent,
    Leaf,
    Edges,
    /// The ceilings of a recency branch descend.
    Order,
    Extent,
    Cover,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `node` has the child `child`.
pub(super) open spec fn names(node: PointNode, child: int) -> bool {
    match node {
        PointNode::IidBranch(children) => slotted(children@, 4, child),
        PointNode::RecencyBranch(edges) => edged(edges@, child),
        _ => false,
    }
}

/// One of the first `upto` slots holds `child`.
pub(super) open spec fn slotted(slots: Seq<Option<usize>>, upto: int, child: int) -> bool {
    exists|i: int| 0 <= i < upto && #[trigger] slots[i] == Some(child as usize)
}

pub(super) open spec fn edged(edges: Seq<(Timestamp, usize)>, child: int) -> bool {
    exists|i: int| 0 <= i < edges.len() && (#[trigger] edges[i]).1 == child
}

/// The ceilings of a recency branch never descend.
pub(super) open spec fn ascends(edges: Seq<(Timestamp, usize)>) -> bool {
    forall|i: int, j: int| 0 <= i <= j < edges.len() ==> (#[trigger] edges[i]).0.0 <= (#[trigger] edges[j]).0.0
}

pub(super) open spec fn ordered(node: PointNode) -> bool {
    match node { PointNode::RecencyBranch(edges) => ascends(edges@), _ => true }
}

pub(super) open spec fn leads_to(node: PointNode, page: int) -> bool {
    node matches PointNode::Leaf { page: own, .. } && own == page
}

/// The nodes read so far, the children that have a parent among them and the pages that have a leaf among them.
pub(super) open spec fn grown(nodes: Seq<PointNode>, held: Seq<bool>, named: Seq<bool>) -> bool {
    &&& forall|i: int| 0 <= i < nodes.len() ==> ordered(#[trigger] nodes[i])
    &&& forall|i: int, child: int| 0 <= i < nodes.len() && 0 <= child <= usize::MAX && #[trigger] names(nodes[i], child)
        ==> child < i && child < held.len() && held[child]
    &&& forall|i: int, page: int| 0 <= i < nodes.len() && #[trigger] leads_to(nodes[i], page)
        ==> 0 <= page < named.len() && named[page]
    &&& forall|i: int, j: int, child: int| 0 <= i < j < nodes.len() && 0 <= child <= usize::MAX
        ==> !(#[trigger] names(nodes[i], child) && #[trigger] names(nodes[j], child))
    &&& forall|i: int, j: int, page: int| 0 <= i < j < nodes.len()
        ==> !(#[trigger] leads_to(nodes[i], page) && #[trigger] leads_to(nodes[j], page))
    &&& forall|child: int| 0 <= child < held.len() && #[trigger] held[child] ==> has_parent(nodes, child)
    &&& forall|page: int| 0 <= page < named.len() && #[trigger] named[page] ==> has_leaf(nodes, page)
}

pub(super) open spec fn has_parent(nodes: Seq<PointNode>, child: int) -> bool {
    exists|i: int| 0 <= i < nodes.len() && names(#[trigger] nodes[i], child)
}

pub(super) open spec fn has_leaf(nodes: Seq<PointNode>, page: int) -> bool {
    exists|i: int| 0 <= i < nodes.len() && leads_to(#[trigger] nodes[i], page)
}

/// The nodes are one tree over `pages` pages, its root last.
pub(super) open spec fn tree(nodes: Seq<PointNode>, pages: int) -> bool {
    &&& forall|i: int| 0 <= i < nodes.len() ==> ordered(#[trigger] nodes[i])
    &&& forall|i: int, child: int| 0 <= i < nodes.len() && 0 <= child <= usize::MAX && #[trigger] names(nodes[i], child)
        ==> child < i
    &&& forall|i: int, page: int| 0 <= i < nodes.len() && #[trigger] leads_to(nodes[i], page) ==> 0 <= page < pages
    &&& forall|i: int, j: int, child: int| 0 <= i < j < nodes.len() && 0 <= child <= usize::MAX
        ==> !(#[trigger] names(nodes[i], child) && #[trigger] names(nodes[j], child))
    &&& forall|i: int, j: int, page: int| 0 <= i < j < nodes.len()
        ==> !(#[trigger] leads_to(nodes[i], page) && #[trigger] leads_to(nodes[j], page))
    &&& forall|child: int| 0 <= child < nodes.len() - 1 ==> #[trigger] has_parent(nodes, child)
    &&& forall|page: int| 0 <= page < pages ==> #[trigger] has_leaf(nodes, page)
}

/// The blocks lie one behind the other from `start` to `end`.
#[verifier::opaque]
pub(super) open spec fn abut(blocks: Seq<BlockPlace>, start: int, end: int) -> bool
    decreases blocks.len(),
{
    if blocks.len() == 0 {
        start == end
    } else {
        blocks.last().end == end && blocks.last().start <= end && abut(blocks.drop_last(), start, blocks.last().start as int)
    }
}

proof fn one_more_slot(slots: Seq<Option<usize>>, next: Option<usize>, upto: int, child: int)
    requires 0 <= upto < slots.len(), 0 <= child <= usize::MAX,
    ensures slotted(slots.update(upto, next), upto + 1, child) == (slotted(slots, upto, child) || next == Some(child as usize)),
{
    let after = slots.update(upto, next);
    assert(after[upto] == next);
    if slotted(slots, upto, child) {
        let i = choose|i: int| 0 <= i < upto && #[trigger] slots[i] == Some(child as usize);
        assert(after[i] == slots[i]);
    }
    if slotted(after, upto + 1, child) {
        let i = choose|i: int| 0 <= i < upto + 1 && #[trigger] after[i] == Some(child as usize);
        if i < upto { assert(slots[i] == after[i]); }
    }
}

proof fn one_more_edge(edges: Seq<(Timestamp, usize)>, next: (Timestamp, usize), child: int)
    ensures edged(edges.push(next), child) == (edged(edges, child) || next.1 == child),
{
    let after = edges.push(next);
    assert(after[edges.len() as int] == next);
    if edged(edges, child) {
        let i = choose|i: int| 0 <= i < edges.len() && (#[trigger] edges[i]).1 == child;
        assert(after[i] == edges[i]);
    }
    if edged(after, child) {
        let i = choose|i: int| 0 <= i < after.len() && (#[trigger] after[i]).1 == child;
        if i < edges.len() { assert(edges[i] == after[i]); }
    }
}

/// A node whose children had no parent, and whose page had no leaf, joins those before it.
proof fn one_more_node(
    nodes: Seq<PointNode>, next: PointNode, held: Seq<bool>, named: Seq<bool>, held_after: Seq<bool>, named_after: Seq<bool>,
)
    requires
        grown(nodes, held, named), ordered(next),
        held_after.len() == held.len(), named_after.len() == named.len(),
        forall|child: int| 0 <= child <= usize::MAX && #[trigger] names(next, child)
            ==> child < nodes.len() && child < held.len() && !held[child],
        forall|child: int| 0 <= child < held.len() ==> #[trigger] held_after[child] == (held[child] || names(next, child)),
        forall|page: int| #[trigger] leads_to(next, page) ==> 0 <= page < named.len() && !named[page],
        forall|page: int| 0 <= page < named.len() ==> #[trigger] named_after[page] == (named[page] || leads_to(next, page)),
        held.len() <= usize::MAX,
    ensures grown(nodes.push(next), held_after, named_after),
{
    let all = nodes.push(next);
    let last = nodes.len() as int;
    assert(all[last] == next);
    assert forall|i: int| 0 <= i < last implies #[trigger] all[i] == nodes[i] by {}
    assert forall|child: int| 0 <= child < held.len() && #[trigger] held_after[child] implies has_parent(all, child) by {
        if held[child] {
            assert(has_parent(nodes, child));
            let i = choose|i: int| 0 <= i < nodes.len() && names(#[trigger] nodes[i], child);
            assert(names(all[i], child));
        } else {
            assert(names(all[last], child));
        }
    }
    assert forall|page: int| 0 <= page < named.len() && #[trigger] named_after[page] implies has_leaf(all, page) by {
        if named[page] {
            assert(has_leaf(nodes, page));
            let i = choose|i: int| 0 <= i < nodes.len() && leads_to(#[trigger] nodes[i], page);
            assert(leads_to(all[i], page));
        } else {
            assert(leads_to(all[last], page));
        }
    }
}

}

/// The child that a stored reference names. It must stand before `parent` and have no other parent.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    final(parents)@.len() == old(parents)@.len(),
    out matches Ok(child) ==> child < parent && child < old(parents)@.len() && !old(parents)@[child as int]
        && final(parents)@ == old(parents)@.update(child as int, true),
))]
fn adopt(parents: &mut OneParent, stored: u32, parent: usize) -> Result<usize, Misread> {
    let child = stored as usize;
    if parents.adopt(child, parent) { Ok(child) } else { Err(Misread::Parent) }
}

/// The four places of a branch by id.
#[cfg_attr(verus_keep_ghost, verus_spec(out => requires old(parents)@.len() <= usize::MAX, ensures
    final(parents)@.len() == old(parents)@.len(),
    out matches Ok(children) ==> {
        &&& forall|child: int| 0 <= child <= usize::MAX && #[trigger] slotted(children@, 4, child)
            ==> child < parent && child < old(parents)@.len() && !old(parents)@[child]
        &&& forall|child: int| 0 <= child < old(parents)@.len()
            ==> #[trigger] final(parents)@[child] == (old(parents)@[child] || slotted(children@, 4, child))
    },
))]
fn read_slots(input: &mut &[u8], parents: &mut OneParent, parent: usize) -> Result<[Option<usize>; 4], Misread> {
    let mut children: [Option<usize>; 4] = [None, None, None, None];
    let mut slot = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            slot <= 4, parents@.len() == old(parents)@.len(), old(parents)@.len() <= usize::MAX,
            forall|child: int| 0 <= child <= usize::MAX && #[trigger] slotted(children@, slot as int, child)
                ==> child < parent && child < old(parents)@.len() && !old(parents)@[child],
            forall|child: int| 0 <= child < old(parents)@.len()
                ==> #[trigger] parents@[child] == (old(parents)@[child] || slotted(children@, slot as int, child)),
        decreases 4 - slot,
    ))]
    while slot < 4 {
        let stored = match field::u32_le(input) { Some(stored) => stored, None => return Err(Misread::Truncated) };
        let next = if stored == ABSENT_CHILD { None } else { Some(adopt(parents, stored, parent)?) };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|child: int| 0 <= child <= usize::MAX implies
                #[trigger] slotted(children@.update(slot as int, next), slot + 1, child)
                    == (slotted(children@, slot as int, child) || next == Some(child as usize)) by {
                one_more_slot(children@, next, slot as int, child);
            }
        }
        children[slot] = next;
        slot += 1;
    }
    Ok(children)
}

/// The edges of a branch by recency.
#[cfg_attr(verus_keep_ghost, verus_spec(out => requires old(parents)@.len() <= usize::MAX, ensures
    final(parents)@.len() == old(parents)@.len(),
    out matches Ok(edges) ==> {
        &&& ascends(edges@)
        &&& forall|child: int| #[trigger] edged(edges@, child)
            ==> 0 <= child < parent && child < old(parents)@.len() && !old(parents)@[child]
        &&& forall|child: int| 0 <= child < old(parents)@.len()
            ==> #[trigger] final(parents)@[child] == (old(parents)@[child] || edged(edges@, child))
    },
))]
fn read_edges(input: &mut &[u8], parents: &mut OneParent, parent: usize) -> Result<Vec<(Timestamp, usize)>, Misread> {
    let count = match field::u32_le(input) { Some(count) => count as usize, None => return Err(Misread::Truncated) };
    // An edge has twelve bytes. The bytes that are left bound what is allocated.
    if count > (*input).len() / 12 { return Err(Misread::Edges); }
    let mut edges: Vec<(Timestamp, usize)> = Vec::with_capacity(count);
    let mut earlier = i64::MIN;
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= count, parents@.len() == old(parents)@.len(), old(parents)@.len() <= usize::MAX, ascends(edges@),
            forall|i: int| 0 <= i < edges@.len() ==> (#[trigger] edges@[i]).0.0 <= earlier,
            forall|child: int| #[trigger] edged(edges@, child)
                ==> 0 <= child < parent && child < old(parents)@.len() && !old(parents)@[child],
            forall|child: int| 0 <= child < old(parents)@.len()
                ==> #[trigger] parents@[child] == (old(parents)@[child] || edged(edges@, child)),
        decreases count - at,
    ))]
    while at < count {
        let ceiling = match field::u64_le(input) { Some(bits) => bits as i64, None => return Err(Misread::Truncated) };
        if earlier > ceiling { return Err(Misread::Order); }
        let stored = match field::u32_le(input) { Some(stored) => stored, None => return Err(Misread::Truncated) };
        let edge = (Timestamp(ceiling), adopt(parents, stored, parent)?);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|child: int| #[trigger] edged(edges@.push(edge), child) == (edged(edges@, child) || edge.1 == child) by {
                one_more_edge(edges@, edge, child);
            }
        }
        edges.push(edge);
        earlier = ceiling;
        at += 1;
    }
    Ok(edges)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (forall|i: int| 0 <= i < bytes@.len() ==> #[trigger] bytes@[i] == 0)))]
fn is_zero(bytes: &[u8]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= bytes@.len(), forall|i: int| 0 <= i < at ==> #[trigger] bytes@[i] == 0,
        decreases bytes@.len() - at,
    ))]
    while at < bytes.len() {
        if bytes[at] != 0 { return false; }
        at += 1;
    }
    true
}

/// The `count` nodes over `pages` pages that `input` is. Where the file has blocks, the first begins at `start`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(read) ==> {
        &&& read.nodes@.len() == count && tree(read.nodes@, pages as int)
        &&& read.end >= start && abut(read.blocks@, start as int, read.end as int)
        &&& !blocked ==> read.blocks@.len() == 0
    },
))]
pub(super) fn read(input: &[u8], count: usize, pages: usize, blocked: bool, start: u64) -> Result<Topology, Misread> {
    // Every node has a tag and every node but the root a reference of four bytes, so the input bounds what is allocated.
    if count > input.len() || (count > 1 && count - 1 > (input.len() - count) / 4) { return Err(Misread::Nodes); }
    let mut rest = input;
    let mut nodes: Vec<PointNode> = Vec::with_capacity(count);
    let mut blocks: Vec<BlockPlace> = Vec::with_capacity(if blocked { pages } else { 0 });
    let mut end = start;
    let mut leaves = PageLeaves::of(pages);
    let mut parents = OneParent::of(count);
    let mut parent = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(abut(blocks@, start as int, end as int)) by { reveal(abut); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            parent <= count, nodes@.len() == parent, parents@.len() == count, leaves@.len() == pages,
            grown(nodes@, parents@, leaves@), end >= start, abut(blocks@, start as int, end as int),
            !blocked ==> blocks@.len() == 0,
        decreases count - parent,
    ))]
    while parent < count {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = nodes@;
            let ghost held = parents@;
            let ghost named = leaves@;
        }
        let tag = match field::array::<1>(&mut rest) { Some(tag) => tag[0], None => return Err(Misread::Truncated) };
        let node = if tag == 0 {
            PointNode::Nil
        } else if tag == 1 {
            PointNode::IidBranch(read_slots(&mut rest, &mut parents, parent)?)
        } else if tag == 2 {
            PointNode::RecencyBranch(read_edges(&mut rest, &mut parents, parent)?)
        } else if tag == 3 {
            let page = match field::u32_le(&mut rest) { Some(page) => page as usize, None => return Err(Misread::Truncated) };
            let rows = match field::u32_le(&mut rest) { Some(rows) => rows, None => return Err(Misread::Truncated) };
            if !leaves.take(page) { return Err(Misread::Leaf); }
            if blocked {
                let from = end;
                end = match prefix::block_end(from, rows) { Some(end) => end, None => return Err(Misread::Extent) };
                let digest = match field::array::<32>(&mut rest) { Some(digest) => digest, None => return Err(Misread::Truncated) };
                #[cfg(verus_keep_ghost)]
                proof_decl! { let ghost placed = blocks@; }
                blocks.push(BlockPlace { page, start: from, end, digest });
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(blocks@.drop_last() =~= placed);
                    assert(blocks@.last().end == end && blocks@.last().start == from);
                    assert(abut(blocks@, start as int, end as int)) by { reveal(abut); }
                }
            }
            PointNode::Leaf { page, rows: rows as usize }
        } else {
            return Err(Misread::Kind);
        };
        #[cfg(verus_keep_ghost)]
        proof! { one_more_node(before, node, held, named, parents@, leaves@); }
        nodes.push(node);
        parent += 1;
    }
    if rest.len() >= prefix::ALIGNMENT as usize || !is_zero(rest) || leaves.missing().is_some() || parents.orphan().is_some() {
        return Err(Misread::Cover);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|child: int| 0 <= child < nodes@.len() - 1 implies #[trigger] has_parent(nodes@, child) by {
            assert(parents@[child]);
        }
        assert forall|page: int| 0 <= page < pages implies #[trigger] has_leaf(nodes@, page) by {
            assert(leaves@[page]);
        }
    }
    Ok(Topology { nodes, blocks, end })
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Misread {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == match self {
        Self::Nodes => "Run index node count exceeds the topology"@,
        Self::Truncated => "Run index topology is truncated"@,
        Self::Kind => "Unknown run index node"@,
        Self::Parent => "Run index child must precede its parent and have one parent"@,
        Self::Leaf => "Run index leaf must name a page of the file that has no other leaf"@,
        Self::Edges => "Run index recency count exceeds the topology"@,
        Self::Order => "Run index recency ceilings must be nondecreasing"@,
        Self::Extent => "Physical IID extent overflow"@,
        Self::Cover => "Run index does not cover its topology and pages"@,
    }))]
    pub(super) fn reason(self) -> &'static str {
        match self {
            Self::Nodes => "Run index node count exceeds the topology",
            Self::Truncated => "Run index topology is truncated",
            Self::Kind => "Unknown run index node",
            Self::Parent => "Run index child must precede its parent and have one parent",
            Self::Leaf => "Run index leaf must name a page of the file that has no other leaf",
            Self::Edges => "Run index recency count exceeds the topology",
            Self::Order => "Run index recency ceilings must be nondecreasing",
            Self::Extent => "Physical IID extent overflow",
            Self::Cover => "Run index does not cover its topology and pages",
        }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn inventory_charges_slots_once_and_each_recency_edge() {
        let edges = PointNode::RecencyBranch(vec![(Timestamp(1), 0), (Timestamp(2), 1)]);
        assert_eq!(edges.inventory_extra(64, 16), Some(32));
        assert_eq!(edges.inventory_extra(64, usize::MAX), None);
        assert_eq!(PointNode::IidBranch([None; 4]).inventory_extra(64, 16), Some(64));
        assert_eq!(PointNode::Nil.inventory_extra(64, 16), Some(0));
        assert_eq!(PointNode::Leaf { page: 0, rows: 3 }.inventory_extra(64, 16), Some(256));
    }

    fn leaf(page: u32, rows: u32) -> Vec<u8> {
        [&[3][..], &page.to_le_bytes(), &rows.to_le_bytes(), &[7; 32]].concat()
    }

    fn branch(children: [u32; 4]) -> Vec<u8> {
        [&[1][..], &children.map(u32::to_le_bytes).concat()].concat()
    }

    fn recency(edges: &[(i64, u32)]) -> Vec<u8> {
        let edges: Vec<u8> = edges.iter().flat_map(|(ceiling, child)| [&ceiling.to_le_bytes()[..], &child.to_le_bytes()].concat()).collect();
        [&[2][..], &(edges.len() as u32 / 12).to_le_bytes(), &edges].concat()
    }

    #[test]
    fn one_tree_over_every_page_is_read() {
        let input = [leaf(1, 2), leaf(0, 3), branch([1, ABSENT_CHILD, 0, ABSENT_CHILD]), vec![0; 7]].concat();
        let read = read(&input, 3, 2, true, 64).unwrap();
        assert!(matches!(read.nodes[2], PointNode::IidBranch([Some(1), None, Some(0), None])));
        assert_eq!(read.blocks.iter().map(|block| (block.page, block.start, block.end)).collect::<Vec<_>>(), [(1, 64, 96), (0, 96, 144)]);
        assert_eq!(read.end, 144);
    }

    #[test]
    fn nodes_that_are_no_tree_are_refused() {
        let refused = |nodes: &[Vec<u8>], count, pages| read(&nodes.concat(), count, pages, true, 0).err();
        let two = [leaf(0, 1), leaf(1, 1)].concat();
        assert_eq!(refused(&[two.clone(), recency(&[(1, 0), (2, 1)])], 3, 2), None);
        assert_eq!(refused(&[two.clone(), recency(&[(2, 0), (1, 1)])], 3, 2), Some(Misread::Order));
        assert_eq!(refused(&[two.clone(), recency(&[(1, 0), (2, 0)])], 3, 2), Some(Misread::Parent));
        assert_eq!(refused(&[two.clone(), recency(&[(1, 2)])], 3, 2), Some(Misread::Parent));
        assert_eq!(refused(&[two.clone(), recency(&[(1, 0)])], 3, 2), Some(Misread::Cover));
        assert_eq!(refused(&[leaf(0, 1), leaf(0, 1)], 2, 2), Some(Misread::Leaf));
        assert_eq!(refused(&[leaf(0, 1)], 1, 2), Some(Misread::Cover));
        assert_eq!(refused(&[leaf(0, 1), vec![1]], 1, 1), Some(Misread::Cover));
        assert_eq!(refused(&[vec![9]], 1, 0), Some(Misread::Kind));
        assert_eq!(refused(&[vec![0; 4]], 5, 0), Some(Misread::Nodes));
    }
}
