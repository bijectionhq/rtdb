//! Whole values that are the same, and the bytes that identify one: [`crate::identity`] for a value with its members.
//!
//! [`same`] and [`identify`] read one tree ([`crate::tree`]), so two values are the same exactly where their bytes are
//! (`bytes_name_a_value`). A hash of these bytes is therefore the same for the same values.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::{held::Held, identity::{self, Identity}, tree::Node};
#[cfg(verus_keep_ghost)]
use crate::{held::{Shown, shown}, identity::{code, codes, fits, heads_bind}, tree::{Shape, Tree}};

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
pub open spec fn whole(tree: Tree<Shown>) -> bool
    decreases tree,
{
    &&& fits(tree.head)
    &&& tree.members.len() == counted(tree.head)
    &&& forall|i: int| 0 <= i < tree.members.len() ==> whole(#[trigger] tree.members[i])
}

/// The heads of a tree: a head, then those of each member.
pub open spec fn heads(tree: Tree<Shown>) -> Seq<Shown>
    decreases tree, 0int,
{
    seq![tree.head] + heads_from(tree.members, 0)
}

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

/// A node that shows its head as [`Held`], and counts its members there.
// `in_place.json` leaves this form out: it stands in the plain build for the one below, whose bound is ghost, and hides no
// body and no contract.
#[cfg(not(verus_keep_ghost))]
pub trait HeldNode: Node {
    fn held(&self) -> Held<'_>;
}

#[cfg(verus_keep_ghost)]
#[verus_verify]
pub trait HeldNode: Node + Shape<Head = Shown> {
    #[verus_spec(out => ensures shown(out) == self.tree().head, whole(self.tree()))]
    fn held(&self) -> Held<'_>;
}

/// Whether two values are the same, members included.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (left.tree() == right.tree()),
    decreases left.tree(),
))]
pub fn same<T: HeldNode>(left: &T, right: &T) -> bool {
    if !identity::same(left.held(), right.held()) { return false; }
    // The same head counts the same members, so no walk ends before the other one.
    let many = left.count();
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            many == left.tree().members.len() == right.tree().members.len(),
            left.tree().head == right.tree().head,
            at <= many,
            forall|i: int| 0 <= i < at ==> #[trigger] left.tree().members[i] == right.tree().members[i],
        decreases many - at,
    ))]
    while at < many {
        let (one, other) = (left.member(at), right.member(at));
        #[cfg(verus_keep_ghost)]
        proof! { assert(decreases_to!(left.tree() => left.tree().members[at as int])); }
        if !same(&one, &other) { return false; }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(left.tree().members =~= right.tree().members); }
    true
}

/// Appends the bytes that identify a value: its head, then its members in their order.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures final(out)@ == old(out)@ + codes(heads(value.tree())),
    decreases value.tree(),
))]
pub fn identify<T: HeldNode>(value: &T, out: &mut Identity) {
    out.head(value.held());
    let many = value.count();
    let mut at = 0;
    #[cfg(verus_keep_ghost)]
    proof! {
        let (head, rest) = (value.tree().head, heads_from(value.tree().members, 0));
        codes_join(seq![head], rest);
        assert(seq![head].drop_first() =~= Seq::<Shown>::empty());
        assert(codes(seq![head]) =~= code(head));
        assert(out@ + codes(rest) =~= old(out)@ + codes(heads(value.tree())));
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            many == value.tree().members.len(), at <= many,
            out@ + codes(heads_from(value.tree().members, at as int)) == old(out)@ + codes(heads(value.tree())),
        decreases many - at,
    ))]
    while at < many {
        let one = value.member(at);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = out@; }
        #[cfg(verus_keep_ghost)]
        proof! { assert(decreases_to!(value.tree() => value.tree().members[at as int])); }
        identify(&one, out);
        #[cfg(verus_keep_ghost)]
        proof! {
            let (first, rest) = (heads(one.tree()), heads_from(value.tree().members, at + 1));
            codes_join(first, rest);
            assert(before + (codes(first) + codes(rest)) =~= out@ + codes(rest));
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ + codes(Seq::<Shown>::empty()) =~= out@); }
}
