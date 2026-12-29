//! From a bottom-up node table to the equality tested by a set of value identities.

use crate::{
    canonical::is_encoding, held::shown, identity::{Identity, codes, fits}, pairs,
    same_value::{ValueNode, bytes_name_a_value, counted, heads, identify, same, tree_at, well_formed, whole},
};
use vstd::prelude::*;

verus! {

/// Every member reference descends to an earlier node, so the tree has exactly the arities its heads state.
pub proof fn each_node_names_a_whole_tree(nodes: Seq<ValueNode<'_>>, at: int)
    requires well_formed(nodes), 0 <= at < nodes.len(),
    ensures whole(tree_at(nodes, at)),
    decreases at,
{
    reveal(whole);
    reveal(tree_at);
    let node = nodes[at];
    let tree = tree_at(nodes, at);
    assert(fits(shown(node.head)));
    assert(node.members@.len() == counted(shown(node.head)));
    assert(tree.head == shown(node.head));
    assert(tree.members.len() == node.members@.len());
    assert forall|i: int| 0 <= i < tree.members.len() implies whole(#[trigger] tree.members[i]) by {
        let child = node.members@[i] as int;
        assert(0 <= child < at);
        assert(tree.members[i] == tree_at(nodes, child));
        each_node_names_a_whole_tree(nodes, child);
    }
}

/// The comparison used by `Value::is_same` and the bytes used by `Value::set` give the same answer.
pub fn identical_bytes_iff_same(
    left: &[ValueNode<'_>], l: usize, right: &[ValueNode<'_>], r: usize,
)
    requires well_formed(left@), well_formed(right@), l < left@.len(), r < right@.len(),
{
    let equal = same(left, l, right, r);
    let mut a = Identity::new();
    let mut b = Identity::new();
    identify(left, l, &mut a);
    identify(right, r, &mut b);
    let x = a.into_bytes();
    let y = b.into_bytes();
    let identical = is_encoding(x.as_slice(), y.as_slice());
    proof {
        let first = tree_at(left@, l as int);
        let second = tree_at(right@, r as int);
        each_node_names_a_whole_tree(left@, l as int);
        each_node_names_a_whole_tree(right@, r as int);
        bytes_name_a_value(first, second);
        assert(x@ =~= codes(heads(first)));
        assert(y@ =~= codes(heads(second)));
    }
    assert(equal == identical);
}

/// The two members counted by each map entry are its key followed by its value.
pub fn map_entry_keeps_both_halves<T>(entries: &[(T, T)], index: usize)
    requires 2 * entries@.len() <= usize::MAX, index < entries@.len(),
{
    let count = pairs::members(entries.len());
    let at = 2 * index;
    assert(at + 1 < count);
    let key = pairs::member(entries, at);
    let value = pairs::member(entries, at + 1);
    assert(key matches Some(k) && *k == entries@[index as int].0);
    assert(value matches Some(v) && *v == entries@[index as int].1);
}

}
