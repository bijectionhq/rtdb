// What a reader that walks from the root relies on: the edges that the rule accepts are one tree under the last node.

use crate::one_parent::OneParent;
use vstd::prelude::*;

verus! {

/// Each edge is a child and its parent.
pub open spec fn one_tree(edges: Seq<(usize, usize)>, nodes: int) -> bool {
    &&& forall|k: int| 0 <= k < edges.len() ==> (#[trigger] edges[k]).0 < edges[k].1 < nodes
    &&& forall|k: int, l: int| 0 <= k < l < edges.len() ==> (#[trigger] edges[k]).0 != (#[trigger] edges[l]).0
    &&& forall|i: int| 0 <= i < nodes - 1 ==> has_parent(edges, edges.len() as int, i)
}

pub open spec fn has_parent(edges: Seq<(usize, usize)>, n: int, i: int) -> bool {
    exists|k: int| 0 <= k < n && (#[trigger] edges[k]).0 == i
}

/// A path of edges leads from the node up to `root`.
#[verifier::opaque]
pub open spec fn under(edges: Seq<(usize, usize)>, node: int, root: int, steps: nat) -> bool
    decreases steps,
{
    node == root || (steps > 0 && exists|k: int| 0 <= k < edges.len() && (#[trigger] edges[k]).0 == node
        && under(edges, edges[k].1 as int, root, (steps - 1) as nat))
}

/// The rule, over the edges in the order that a file lists them.
fn accepts(nodes: usize, edges: &Vec<(usize, usize)>) -> (out: bool)
    requires forall|k: int| 0 <= k < edges@.len() ==> (#[trigger] edges@[k]).1 < nodes,
    ensures out ==> one_tree(edges@, nodes as int),
{
    let mut parents = OneParent::of(nodes);
    let mut at = 0;
    while at < edges.len()
        invariant
            at <= edges.len(), parents@.len() == nodes,
            forall|k: int| 0 <= k < edges@.len() ==> (#[trigger] edges@[k]).1 < nodes,
            forall|k: int| 0 <= k < at ==> (#[trigger] edges@[k]).0 < edges@[k].1,
            forall|k: int, l: int| 0 <= k < l < at ==> (#[trigger] edges@[k]).0 != (#[trigger] edges@[l]).0,
            forall|i: int| 0 <= i < nodes ==> #[trigger] parents@[i] == has_parent(edges@, at as int, i),
        decreases edges.len() - at,
    {
        let ghost before = parents@;
        let (child, parent) = edges[at];
        if !parents.adopt(child, parent) { return false; }
        proof {
            assert(edges@[at as int].0 == child);
            assert(!has_parent(edges@, at as int, child as int));
            assert forall|i: int| 0 <= i < nodes implies #[trigger] parents@[i] == has_parent(edges@, at + 1, i) by {
                assert(before[i] == has_parent(edges@, at as int, i));
                if has_parent(edges@, at + 1, i) {
                    let k = choose|k: int| 0 <= k < at + 1 && (#[trigger] edges@[k]).0 == i;
                    if k < at { assert(has_parent(edges@, at as int, i)); }
                }
                if has_parent(edges@, at as int, i) {
                    let k = choose|k: int| 0 <= k < at && (#[trigger] edges@[k]).0 == i;
                    assert(0 <= k < at + 1 && edges@[k].0 == i);
                }
            }
        }
        at += 1;
    }
    let whole = match parents.orphan() { Some(_) => false, None => true };
    proof {
        if whole {
            assert forall|i: int| 0 <= i < nodes - 1 implies has_parent(edges@, edges@.len() as int, i) by {
                assert(parents@[i]);
            }
        }
    }
    whole
}

/// Every node is under the root, so a walk from the root reaches each node, and each by its one parent.
pub proof fn every_node_is_under_the_root(edges: Seq<(usize, usize)>, nodes: int, node: int)
    requires one_tree(edges, nodes), 0 <= node < nodes,
    ensures under(edges, node, nodes - 1, (nodes - 1 - node) as nat),
    decreases nodes - node,
{
    reveal_with_fuel(under, 1);
    if node < nodes - 1 {
        assert(has_parent(edges, edges.len() as int, node));
        let k = choose|k: int| 0 <= k < edges.len() && (#[trigger] edges[k]).0 == node;
        let parent = edges[k].1 as int;
        every_node_is_under_the_root(edges, nodes, parent);
        more_steps(edges, parent, nodes - 1, (nodes - 1 - parent) as nat, (nodes - 2 - node) as nat);
        assert(edges[k].0 == node && under(edges, edges[k].1 as int, nodes - 1, (nodes - 2 - node) as nat));
    }
}

proof fn more_steps(edges: Seq<(usize, usize)>, node: int, root: int, steps: nat, more: nat)
    requires under(edges, node, root, steps), steps <= more,
    ensures under(edges, node, root, more),
    decreases steps,
{
    reveal_with_fuel(under, 1);
    if node != root {
        let k = choose|k: int| 0 <= k < edges.len() && (#[trigger] edges[k]).0 == node
            && under(edges, edges[k].1 as int, root, (steps - 1) as nat);
        more_steps(edges, edges[k].1 as int, root, (steps - 1) as nat, (more - 1) as nat);
        assert(edges[k].0 == node && under(edges, edges[k].1 as int, root, (more - 1) as nat));
    }
}

}
