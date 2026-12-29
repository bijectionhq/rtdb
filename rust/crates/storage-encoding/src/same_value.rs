//! Whole values that are the same, and the bytes that identify one: [`crate::identity`] for a value with its members.
//!
//! [`same`] and [`identify`] read one bottom-up node table ([`ValueNode`]), so two values are the same exactly where
//! their bytes are (`bytes_name_a_value`). A hash of these bytes is therefore the same for the same values.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::{held::Held, identity::{self, Identity}};
#[cfg(verus_keep_ghost)]
use crate::{held::{Shown, shown}, identity::{code, codes, fits, heads_bind}, tree::Tree};

/// One node of a flattened value tree, referring to its members by strictly earlier indices in the node slice.
pub struct ValueNode<'a> {
    pub head: Held<'a>,
    pub members: Vec<usize>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// How many members a head counts. An entry of a map and a field of a record are two of them.
pub open spec fn counted(head: Shown) -> int {
    match head {
        Shown::List(length) => length as int,
        Shown::FixedSizeList(length) => length as int,
        Shown::Set(length) => length as int,
        Shown::Map(_, entries) => 2 * entries,
        Shown::Struct(fields) => 2 * fields,
        _ => 0,
    }
}

/// Every head of the tree counts its members.
#[verifier::opaque]
pub open spec fn whole(tree: Tree<Shown>) -> bool
    decreases tree,
{
    &&& fits(tree.head)
    &&& tree.members.len() == counted(tree.head)
    &&& forall|i: int| 0 <= i < tree.members.len() ==> whole(#[trigger] tree.members[i])
}

/// Every node refers only to strictly earlier nodes and has the member count its head states.
pub open spec fn well_formed(nodes: Seq<ValueNode<'_>>) -> bool {
    forall|at: int| 0 <= at < nodes.len() ==> {
        let node = #[trigger] nodes[at];
        &&& fits(shown(node.head))
        &&& node.members@.len() == counted(shown(node.head))
        &&& forall|i: int| 0 <= i < node.members@.len() ==> (node.members@[i] as int) < at
    }
}

/// The tree rooted at `at` in a bottom-up node slice.
#[verifier::opaque]
pub open spec fn tree_at(nodes: Seq<ValueNode<'_>>, at: int) -> Tree<Shown>
    decreases at,
{
    if 0 <= at < nodes.len() {
        let node = nodes[at];
        Tree {
            head: shown(node.head),
            members: Seq::new(node.members@.len(), |i: int|
                if 0 <= i < node.members@.len() && (node.members@[i] as int) < at {
                    tree_at(nodes, node.members@[i] as int)
                } else {
                    arbitrary()
                }
            ),
        }
    } else {
        arbitrary()
    }
}

/// The heads of a tree: a head, then those of each member.
pub open spec fn heads(tree: Tree<Shown>) -> Seq<Shown>
    decreases tree, 0int,
{
    seq![tree.head] + heads_from(tree.members, 0)
}

#[verifier::opaque]
pub open spec fn heads_from(members: Seq<Tree<Shown>>, at: int) -> Seq<Shown>
    decreases members, members.len() - at,
{
    if 0 <= at < members.len() { heads(members[at]) + heads_from(members, at + 1) } else { Seq::empty() }
}

/// Whatever heads follow, those of a tree name it, and where they end is known.
proof fn heads_name_a_tree(a: Tree<Shown>, b: Tree<Shown>, x: Seq<Shown>, y: Seq<Shown>)
    requires whole(a), whole(b), heads(a) + x == heads(b) + y,
    ensures a == b, x == y,
    decreases a, 0int,
{
    reveal(whole);
    reveal(heads_from);
    let (p, q) = (heads_from(a.members, 0) + x, heads_from(b.members, 0) + y);
    assert(heads(a) + x =~= seq![a.head] + p);
    assert(heads(b) + y =~= seq![b.head] + q);
    assert((seq![a.head] + p)[0] == (seq![b.head] + q)[0]);
    assert(p =~= (seq![a.head] + p).skip(1));
    assert(q =~= (seq![b.head] + q).skip(1));
    heads_name_members(a.members, b.members, 0, x, y);
    assert(a.members =~= b.members);
}

proof fn heads_name_members(a: Seq<Tree<Shown>>, b: Seq<Tree<Shown>>, at: int, x: Seq<Shown>, y: Seq<Shown>)
    requires
        0 <= at <= a.len(), a.len() == b.len(),
        forall|i: int| 0 <= i < a.len() ==> whole(#[trigger] a[i]),
        forall|i: int| 0 <= i < b.len() ==> whole(#[trigger] b[i]),
        heads_from(a, at) + x == heads_from(b, at) + y,
    ensures
        forall|i: int| at <= i < a.len() ==> #[trigger] a[i] == b[i],
        x == y,
    decreases a, a.len() - at,
{
    reveal(heads_from);
    if at < a.len() {
        let (p, q) = (heads_from(a, at + 1) + x, heads_from(b, at + 1) + y);
        assert(heads_from(a, at) + x =~= heads(a[at]) + p);
        assert(heads_from(b, at) + y =~= heads(b[at]) + q);
        heads_name_a_tree(a[at], b[at], p, q);
        heads_name_members(a, b, at + 1, x, y);
    } else {
        assert(heads_from(a, at) + x =~= x);
        assert(heads_from(b, at) + y =~= y);
    }
}

proof fn all_heads_fit(tree: Tree<Shown>)
    requires whole(tree),
    ensures forall|i: int| 0 <= i < heads(tree).len() ==> fits(#[trigger] heads(tree)[i]),
    decreases tree, 0int,
{
    reveal(whole);
    reveal(heads_from);
    member_heads_fit(tree.members, 0);
    let rest = heads_from(tree.members, 0);
    assert forall|i: int| 0 <= i < heads(tree).len() implies fits(#[trigger] heads(tree)[i]) by {
        if i > 0 { assert(heads(tree)[i] == rest[i - 1]); }
    }
}

proof fn member_heads_fit(members: Seq<Tree<Shown>>, at: int)
    requires 0 <= at, forall|i: int| 0 <= i < members.len() ==> whole(#[trigger] members[i]),
    ensures forall|i: int| 0 <= i < heads_from(members, at).len() ==> fits(#[trigger] heads_from(members, at)[i]),
    decreases members, members.len() - at,
{
    reveal(heads_from);
    if at < members.len() {
        all_heads_fit(members[at]);
        member_heads_fit(members, at + 1);
        let (first, rest) = (heads(members[at]), heads_from(members, at + 1));
        assert forall|i: int| 0 <= i < heads_from(members, at).len() implies fits(#[trigger] heads_from(members, at)[i]) by {
            if i < first.len() { assert(heads_from(members, at)[i] == first[i]); }
            else { assert(heads_from(members, at)[i] == rest[i - first.len()]); }
        }
    }
}

// LAW: values share their bytes only where they are the same.
pub proof fn bytes_name_a_value(a: Tree<Shown>, b: Tree<Shown>)
    requires whole(a), whole(b),
    ensures (codes(heads(a)) == codes(heads(b))) == (a == b),
{
    if codes(heads(a)) == codes(heads(b)) {
        all_heads_fit(a);
        all_heads_fit(b);
        heads_bind(heads(a), heads(b));
        heads_name_a_tree(a, b, Seq::empty(), Seq::empty());
    }
}

proof fn codes_join(a: Seq<Shown>, b: Seq<Shown>)
    ensures codes(a + b) == codes(a) + codes(b),
    decreases a.len(),
{
    reveal(codes);
    if a.len() == 0 {
        assert(a + b =~= b);
        assert(codes(a) + codes(b) =~= codes(b));
    } else {
        assert((a + b).drop_first() =~= a.drop_first() + b);
        codes_join(a.drop_first(), b);
        assert(codes(a + b) =~= codes(a) + codes(b));
    }
}

} // verus!

/// Whether two values are the same, members included.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        well_formed(left@), well_formed(right@),
        left_at < left@.len(), right_at < right@.len(),
    ensures out == (tree_at(left@, left_at as int) == tree_at(right@, right_at as int)),
    decreases left_at,
))]
pub fn same(left: &[ValueNode<'_>], left_at: usize, right: &[ValueNode<'_>], right_at: usize) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! { reveal(tree_at); }
    let a = &left[left_at];
    let b = &right[right_at];
    if !identity::same(a.head, b.head) { return false; }
    // The same head counts the same members, so no walk ends before the other one.
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(left@[left_at as int] == *a);
        assert(right@[right_at as int] == *b);
    }
    let many = a.members.len();
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            well_formed(left@), well_formed(right@),
            left_at < left@.len(), right_at < right@.len(),
            *a == left@[left_at as int], *b == right@[right_at as int],
            many == a.members@.len(), many == b.members@.len(),
            tree_at(left@, left_at as int).head == tree_at(right@, right_at as int).head,
            tree_at(left@, left_at as int).members.len() == many,
            tree_at(right@, right_at as int).members.len() == many,
            at <= many,
            forall|i: int| 0 <= i < at ==>
                #[trigger] tree_at(left@, left_at as int).members[i] == tree_at(right@, right_at as int).members[i],
        decreases many - at,
    ))]
    while at < many {
        let one = a.members[at];
        let other = b.members[at];
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal(tree_at);
            assert((one as int) < (left_at as int));
            assert((other as int) < (right_at as int));
            assert(tree_at(left@, left_at as int).members[at as int] == tree_at(left@, one as int));
            assert(tree_at(right@, right_at as int).members[at as int] == tree_at(right@, other as int));
        }
        if !same(left, one, right, other) { return false; }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(tree_at(left@, left_at as int).members =~= tree_at(right@, right_at as int).members);
        assert(tree_at(left@, left_at as int) == tree_at(right@, right_at as int));
    }
    true
}

/// Appends the bytes that identify a value: its head, then its members in their order.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires well_formed(nodes@), at < nodes@.len(),
    ensures final(out)@ == old(out)@ + codes(heads(tree_at(nodes@, at as int))),
    decreases at,
))]
pub fn identify(nodes: &[ValueNode<'_>], at: usize, out: &mut Identity) {
    let node = &nodes[at];
    out.head(node.head);
    let many = node.members.len();
    let mut i = 0;
    #[cfg(verus_keep_ghost)]
    proof! {
        reveal(tree_at);
        reveal(heads_from);
        assert(nodes@[at as int] == *node);
        let tree = tree_at(nodes@, at as int);
        let (head, rest) = (tree.head, heads_from(tree.members, 0));
        codes_join(seq![head], rest);
        assert(seq![head].drop_first() =~= Seq::<Shown>::empty());
        assert(codes(Seq::<Shown>::empty()) == Seq::<u8>::empty()) by { reveal(codes); }
        assert(codes(seq![head]) =~= code(head)) by { reveal(codes); }
        assert(out@ + codes(rest) =~= old(out)@ + codes(heads(tree)));
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            well_formed(nodes@), at < nodes@.len(),
            *node == nodes@[at as int],
            many == node.members@.len(),
            many == tree_at(nodes@, at as int).members.len(),
            i <= many,
            out@ + codes(heads_from(tree_at(nodes@, at as int).members, i as int))
                == old(out)@ + codes(heads(tree_at(nodes@, at as int))),
        decreases many - i,
    ))]
    while i < many {
        let one = node.members[i];
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = out@; }
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal(tree_at);
            assert((one as int) < (at as int));
            assert(tree_at(nodes@, at as int).members[i as int] == tree_at(nodes@, one as int));
        }
        identify(nodes, one, out);
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal(heads_from);
            let tree = tree_at(nodes@, at as int);
            let (first, rest) = (heads(tree_at(nodes@, one as int)), heads_from(tree.members, i + 1));
            codes_join(first, rest);
            assert(heads_from(tree.members, i as int) =~= first + rest);
            assert(before + (codes(first) + codes(rest)) =~= out@ + codes(rest));
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        reveal(heads_from);
        assert(out@ + codes(Seq::<Shown>::empty()) =~= out@) by { reveal(codes); }
    }
}
