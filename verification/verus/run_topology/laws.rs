// What a reader that walks a run index from its root relies on.

use crate::topology::{abut, has_leaf, has_parent, leads_to, names, read, tree, BlockPlace, PointNode};
use vstd::prelude::*;

verus! {

/// `node` stands under the root: `path` leads down to it, each step from a parent to its child.
spec fn descends(nodes: Seq<PointNode>, path: Seq<int>, node: int) -> bool {
    &&& path.len() > 0 && path[0] == nodes.len() - 1 && path.last() == node
    &&& forall|i: int| 0 <= i < path.len() ==> 0 <= #[trigger] path[i] < nodes.len()
    &&& forall|i: int| 0 < i < path.len() ==> names(nodes[path[i - 1]], #[trigger] path[i])
}

/// The root reaches every node.
proof fn a_walk_reaches_every_node(nodes: Seq<PointNode>, pages: int, node: int) -> (path: Seq<int>)
    requires tree(nodes, pages), 0 <= node < nodes.len(), nodes.len() <= usize::MAX,
    ensures descends(nodes, path, node),
    decreases nodes.len() - node,
{
    if node == nodes.len() - 1 {
        seq![node]
    } else {
        assert(has_parent(nodes, node));
        let parent = choose|i: int| 0 <= i < nodes.len() && names(#[trigger] nodes[i], node);
        let above = a_walk_reaches_every_node(nodes, pages, parent);
        let path = above.push(node);
        assert forall|i: int| 0 < i < path.len() implies names(nodes[path[i - 1]], #[trigger] path[i]) by {
            if i < above.len() { assert(path[i] == above[i]); }
            assert(path[i - 1] == above[i - 1]);
        }
        path
    }
}

/// So a walk finds the leaf of every page.
proof fn a_walk_reaches_every_page(nodes: Seq<PointNode>, pages: int, page: int) -> (found: (Seq<int>, int))
    requires tree(nodes, pages), 0 <= page < pages, nodes.len() <= usize::MAX,
    ensures 0 <= found.1 < nodes.len(), descends(nodes, found.0, found.1), leads_to(nodes[found.1], page),
{
    assert(has_leaf(nodes, page));
    let leaf = choose|i: int| 0 <= i < nodes.len() && leads_to(#[trigger] nodes[i], page);
    (a_walk_reaches_every_node(nodes, pages, leaf), leaf)
}

/// No block shares a byte with a later one.
proof fn blocks_are_apart(blocks: Seq<BlockPlace>, start: int, end: int, i: int)
    requires abut(blocks, start, end), 0 <= i < blocks.len(),
    ensures blocks[i].start <= blocks[i].end <= end,
    decreases blocks.len(),
{
    reveal(abut);
    if i < blocks.len() - 1 {
        assert(blocks.drop_last()[i] == blocks[i]);
        blocks_are_apart(blocks.drop_last(), start, blocks.last().start as int, i);
    }
}

/// A file whose index is read has no page that a walk misses.
fn a_read_index_hides_no_page(input: &[u8], count: usize, pages: usize, start: u64, page: usize)
    requires page < pages,
{
    if let Ok(found) = read(input, count, pages, true, start) {
        assert(found.nodes@.len() == count);
        proof { let _ = a_walk_reaches_every_page(found.nodes@, pages as int, page as int); }
        assert(has_leaf(found.nodes@, page as int));
    }
}

}
