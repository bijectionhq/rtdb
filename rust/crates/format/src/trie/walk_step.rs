//! The nodes of the IID trie in the order a file stores them: each child before its branch, and the root last.
//! [`nodes_of`] lists every leaf once, in the order of the buckets, and a branch names its children by their places.

#![allow(unexpected_cfgs)]

use super::insert_step::{Node, Opened};

#[cfg(verus_keep_ghost)]
use super::{
    insert_step::{below, grown, holds, layer_runs, path_of, runs_of, times, times_add, well, Layer, Shape},
    leaf_merge_step::IidAt,
    leaf_split_step::{count_rows, StoredRun},
};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A node of the list. A branch holds the place of each child.
pub(crate) enum Listed<'a, N> {
    Leaf(&'a N),
    Branch([Option<usize>; 4]),
}

#[cfg(verus_keep_ghost)]
verus! {
    broadcast use {vstd::seq_lib::group_seq_properties, vstd::multiset::group_multiset_properties};

    /// The leaves of a list with their rows, in its order.
    #[verifier::opaque]
    pub(crate) open spec fn runs_listed<'a, N: Layer>(listed: Seq<Listed<'a, N>>) -> Seq<StoredRun>
        decreases listed.len(),
    {
        if listed.len() == 0 { Seq::empty() } else {
            runs_listed(listed.drop_last()) + match listed.last() {
                Listed::Leaf(leaf) => runs_of(*leaf),
                Listed::Branch(_) => Seq::empty(),
            }
        }
    }

    /// The list from `place` down is the tree `node`.
    pub(crate) open spec fn stands<'a, N: Layer>(listed: Seq<Listed<'a, N>>, place: int, node: N) -> bool
        decreases place, 1nat,
    {
        0 <= place < listed.len() && match listed[place] {
            Listed::Leaf(leaf) => *leaf == node && node.shape() is Leaf,
            Listed::Branch(places) => node.shape() is Branch
                && child_stands(listed, place, places@[0], node.shape()->Branch_children[0])
                && child_stands(listed, place, places@[1], node.shape()->Branch_children[1])
                && child_stands(listed, place, places@[2], node.shape()->Branch_children[2])
                && child_stands(listed, place, places@[3], node.shape()->Branch_children[3]),
        }
    }

    /// A child stands below `limit` exactly when there is one.
    pub(crate) open spec fn child_stands<'a, N: Layer>(
        listed: Seq<Listed<'a, N>>, limit: int, at: Option<usize>, child: Option<N>,
    ) -> bool
        decreases limit, 0nat,
    {
        match at {
            Some(place) => (place as int) < limit && child is Some && stands(listed, place as int, child->Some_0),
            None => child is None,
        }
    }

    pub(crate) open spec fn extends<'a, N>(listed: Seq<Listed<'a, N>>, more: Seq<Listed<'a, N>>) -> bool {
        listed.len() <= more.len() && forall |i: int| 0 <= i < listed.len() ==> #[trigger] more[i] == listed[i]
    }

    proof fn stands_in_more<'a, N: Layer>(
        listed: Seq<Listed<'a, N>>, more: Seq<Listed<'a, N>>, place: int, node: N,
    )
        requires stands(listed, place, node), extends(listed, more),
        ensures stands(more, place, node),
        decreases place, 1nat,
    {
        assert(more[place] == listed[place]);
        if let Listed::Branch(places) = listed[place] {
            let children = node.shape()->Branch_children;
            child_stands_in_more(listed, place, more, place, places@[0], children[0]);
            child_stands_in_more(listed, place, more, place, places@[1], children[1]);
            child_stands_in_more(listed, place, more, place, places@[2], children[2]);
            child_stands_in_more(listed, place, more, place, places@[3], children[3]);
        }
    }

    proof fn child_stands_in_more<'a, N: Layer>(
        listed: Seq<Listed<'a, N>>, limit: int, more: Seq<Listed<'a, N>>, above: int, at: Option<usize>, child: Option<N>,
    )
        requires child_stands(listed, limit, at, child), extends(listed, more), limit <= above,
        ensures child_stands(more, above, at, child),
        decreases limit, 0nat,
    {
        if let Some(place) = at { stands_in_more(listed, more, place as int, child->Some_0); }
    }

    // ---- What the leaves hold ----

    pub(crate) open spec fn leaf_rows(runs: Seq<StoredRun>) -> Seq<Seq<u32>> { Seq::new(runs.len(), |i: int| runs[i].rows) }

    /// The runs hold exactly the rows.
    // lean-link: trie_insert = RTDB.Read.PageBuilder.Cuts
    pub(crate) open spec fn cuts(runs: Seq<Seq<u32>>, rows: Seq<u32>) -> bool {
        forall |row: u32| #[trigger] rows.contains(row)
            <==> (exists |i: int| 0 <= i < runs.len() && #[trigger] runs[i].contains(row))
    }

    proof fn counted_in_a_run(runs: Seq<StoredRun>, row: u32)
        ensures count_rows(runs, row) > 0
            <==> exists |i: int| 0 <= i < leaf_rows(runs).len() && #[trigger] leaf_rows(runs)[i].contains(row),
        decreases runs.len(),
    {
        if runs.len() > 0 {
            let before = runs.drop_last();
            let last = runs.len() - 1;
            counted_in_a_run(before, row);
            assert(leaf_rows(runs)[last] == runs.last().rows);
            assert(runs.last().rows.to_multiset().count(row) > 0 <==> runs.last().rows.contains(row));
            assert forall |i: int| 0 <= i < last implies #[trigger] leaf_rows(runs)[i] == leaf_rows(before)[i] by {}
            if count_rows(before, row) > 0 {
                let i = choose |i: int| 0 <= i < leaf_rows(before).len() && #[trigger] leaf_rows(before)[i].contains(row);
                assert(leaf_rows(runs)[i].contains(row));
            }
            if exists |i: int| 0 <= i < last && #[trigger] leaf_rows(runs)[i].contains(row) {
                let i = choose |i: int| 0 <= i < last && #[trigger] leaf_rows(runs)[i].contains(row);
                assert(leaf_rows(before)[i].contains(row));
            }
        }
    }

    /// A tree that holds `held` holds `held + rows` after `rows` are added.
    pub(crate) proof fn a_grown_tree_holds_both<N: Layer>(node: N, held: Seq<u32>, rows: Seq<u32>, out: N, iid_at: IidAt)
        requires grown(node, rows, out, iid_at), forall |row: u32| #[trigger] holds(node, row) == times(held, row),
        ensures forall |row: u32| #[trigger] holds(out, row) == times(held + rows, row),
    {
        assert forall |row: u32| #[trigger] holds(out, row) == times(held + rows, row) by {
            assert(holds(node, row) == times(held, row));
            times_add(held, rows, row);
        }
    }

    /// The leaves that [`nodes_of`] lists of a tree that holds `rows` cut `rows` into runs.
    pub(crate) proof fn the_listed_leaves_cut_the_rows<'a, N: Layer>(listed: Seq<Listed<'a, N>>, node: N, rows: Seq<u32>)
        requires
            runs_listed(listed) == runs_of(node), forall |row: u32| #[trigger] holds(node, row) == times(rows, row),
        ensures cuts(leaf_rows(runs_listed(listed)), rows),
    {
        assert forall |row: u32| #[trigger] rows.contains(row) <==> (exists |i: int|
            0 <= i < leaf_rows(runs_of(node)).len() && #[trigger] leaf_rows(runs_of(node))[i].contains(row)) by {
            counted_in_a_run(runs_of(node), row);
            assert(holds(node, row) == times(rows, row));
            assert(rows.to_multiset().count(row) > 0 <==> rows.contains(row));
        }
    }
}

#[cfg(verus_keep_ghost)]
verus! {

    /// The leaves with their rows that a walk has still to visit. The last node of `nodes` comes first.
    #[verifier::opaque]
    pub(crate) open spec fn unread<'a, N: Layer>(nodes: Seq<&'a N>) -> Seq<StoredRun>
        decreases nodes.len(),
    {
        if nodes.len() == 0 { Seq::empty() } else { runs_of(*nodes.last()) + unread(nodes.drop_last()) }
    }

    pub(crate) open spec fn all_well<'a, N: Layer>(nodes: Seq<&'a N>, iid_at: IidAt) -> bool {
        forall |i: int| 0 <= i < nodes.len() ==> well(*#[trigger] nodes[i], iid_at)
    }

    /// How many nodes a tree has.
    spec fn nodes_in<N: Layer>(node: N) -> nat
        decreases 64 - path_of(node).len(), 1nat,
    {
        match node.shape() {
            Shape::Leaf { .. } => 1,
            Shape::Branch { path, children } => 1 + nodes_below(children[0], path.len()) + nodes_below(children[1], path.len())
                + nodes_below(children[2], path.len()) + nodes_below(children[3], path.len()),
        }
    }

    spec fn nodes_below<N: Layer>(child: Option<N>, depth: nat) -> nat
        decreases 64 - depth, 0nat,
    {
        match child {
            Some(node) => if depth < path_of(node).len() <= 64 { nodes_in(node) } else { 0 },
            None => 0,
        }
    }

    #[verifier::opaque]
    spec fn nodes_left<'a, N: Layer>(nodes: Seq<&'a N>) -> nat
        decreases nodes.len(),
    {
        if nodes.len() == 0 { 0 } else { nodes_in(*nodes.last()) + nodes_left(nodes.drop_last()) }
    }

    /// The leaves under `a` come before those under `b`: the two paths part at a digit that is less in `a`. So every IID
    /// that leads to `a` is less than every one that leads to `b`.
    pub(crate) open spec fn parts(a: Seq<u8>, b: Seq<u8>) -> bool {
        exists |d: int| #[trigger] parts_at(a, b, d)
    }

    pub(crate) open spec fn parts_at(a: Seq<u8>, b: Seq<u8>, d: int) -> bool {
        0 <= d < a.len() && d < b.len() && a[d] < b[d] && forall |i: int| 0 <= i < d ==> a[i] == b[i]
    }

    pub(crate) open spec fn ascend(runs: Seq<StoredRun>) -> bool {
        forall |i: int, j: int| 0 <= i < j < runs.len() ==> parts((#[trigger] runs[i]).path, (#[trigger] runs[j]).path)
    }

    pub(crate) open spec fn starts(path: Seq<u8>, front: Seq<u8>) -> bool {
        front.len() <= path.len() && forall |i: int| 0 <= i < front.len() ==> path[i] == front[i]
    }

    pub(crate) open spec fn all_under(runs: Seq<StoredRun>, front: Seq<u8>) -> bool {
        forall |i: int| 0 <= i < runs.len() ==> starts((#[trigger] runs[i]).path, front)
    }

    /// The paths lie under `front`, with a digit below `bucket` next.
    spec fn led(runs: Seq<StoredRun>, front: Seq<u8>, bucket: int) -> bool {
        forall |i: int| 0 <= i < runs.len() ==> starts((#[trigger] runs[i]).path, front)
            && front.len() < runs[i].path.len() && runs[i].path[front.len() as int] < bucket
    }

    proof fn the_next_child_ascends(done: Seq<StoredRun>, next: Seq<StoredRun>, front: Seq<u8>, bucket: int)
        requires
            0 <= bucket < 4, led(done, front, bucket), ascend(done), all_under(next, front.push(bucket as u8)), ascend(next),
        ensures led(done + next, front, bucket + 1), ascend(done + next),
    {
        let all = done + next;
        let depth = front.len() as int;
        assert forall |i: int| 0 <= i < next.len() implies starts((#[trigger] next[i]).path, front)
            && front.len() < next[i].path.len() && next[i].path[depth] == bucket by {
            let own = front.push(bucket as u8);
            assert(own[depth] == bucket);
            assert forall |k: int| 0 <= k < front.len() implies next[i].path[k] == front[k] by { assert(own[k] == front[k]); }
        }
        assert forall |i: int| 0 <= i < all.len() implies starts((#[trigger] all[i]).path, front)
            && front.len() < all[i].path.len() && all[i].path[depth] < bucket + 1 by {
            if i < done.len() { assert(all[i] == done[i]); } else { assert(all[i] == next[i - done.len()]); }
        }
        assert forall |i: int, j: int| 0 <= i < j < all.len()
            implies parts((#[trigger] all[i]).path, (#[trigger] all[j]).path) by {
            if j < done.len() {
                assert(all[i] == done[i] && all[j] == done[j]);
            } else if i >= done.len() {
                assert(all[i] == next[i - done.len()] && all[j] == next[j - done.len()]);
            } else {
                assert(all[i] == done[i] && all[j] == next[j - done.len()]);
                assert(parts_at(all[i].path, all[j].path, depth));
            }
        }
    }

    /// The leaves of a tree stand in the order of the IIDs that lead to them.
    pub(crate) proof fn the_leaves_ascend<N: Layer>(node: N, iid_at: IidAt)
        requires well(node, iid_at),
        ensures all_under(runs_of(node), path_of(node)), ascend(runs_of(node)),
        decreases 64 - path_of(node).len(),
    {
        if let Shape::Branch { path, children } = node.shape() {
            layer_runs(node, path, children, iid_at);
            if let Some(child) = children[0] { the_leaves_ascend(child, iid_at); }
            if let Some(child) = children[1] { the_leaves_ascend(child, iid_at); }
            if let Some(child) = children[2] { the_leaves_ascend(child, iid_at); }
            if let Some(child) = children[3] { the_leaves_ascend(child, iid_at); }
            let none = Seq::<StoredRun>::empty();
            let one = none + below(children[0]);
            let two = one + below(children[1]);
            let three = two + below(children[2]);
            the_next_child_ascends(none, below(children[0]), path, 0);
            the_next_child_ascends(one, below(children[1]), path, 1);
            the_next_child_ascends(two, below(children[2]), path, 2);
            the_next_child_ascends(three, below(children[3]), path, 3);
            assert(runs_of(node) =~= three + below(children[3]));
        }
    }
}

/// Takes the next leaf of a walk over a tree, which starts with the root alone in `nodes`. A walk that is left early has
/// opened no node behind the leaf that it stands at.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires exists|iid_at: IidAt| #[trigger] all_well(old(nodes)@, iid_at),
    ensures
        forall|iid_at: IidAt| #[trigger] all_well(old(nodes)@, iid_at) ==> {
            &&& all_well(final(nodes)@, iid_at)
            &&& match out {
                Some(leaf) => leaf.shape() is Leaf && well(*leaf, iid_at)
                    && unread(old(nodes)@) == runs_of(*leaf) + unread(final(nodes)@),
                None => unread(old(nodes)@).len() == 0 && final(nodes)@.len() == 0,
            }
        },
))]
#[cfg_attr(verus_keep_ghost, verifier::spinoff_prover)]
pub(crate) fn next_leaf<'a, N: Node>(nodes: &mut Vec<&'a N>) -> Option<&'a N> {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = nodes@;
        let ghost witness = choose|iid_at: IidAt| #[trigger] all_well(all, iid_at);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            all == old(nodes)@,
            all_well(all, witness),
            all_well(nodes@, witness),
            forall|iid_at: IidAt| #[trigger] all_well(all, iid_at) ==> all_well(nodes@, iid_at),
            unread(nodes@) == unread(all),
        decreases nodes_left(nodes@),
    ))]
    loop {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = nodes@; }
        let node: &'a N = match nodes.pop() {
            Some(node) => node,
            None => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(unread(nodes@).len() == 0) by { reveal(unread); }
                    assert(unread(old(nodes)@) == unread(nodes@));
                }
                return None;
            }
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(before.last() == node && nodes@ == before.drop_last());
            assert(nodes_left(before) == nodes_in(*node) + nodes_left(nodes@)) by { reveal(nodes_left); }
            assert(well(*before[before.len() - 1], witness));
            assert forall|iid_at: IidAt| #[trigger] all_well(all, iid_at) implies
                all_well(nodes@, iid_at) && well(*node, iid_at) by {
                assert(all_well(before, iid_at));
                assert(well(*before[before.len() - 1], iid_at));
            }
            assert(unread(before) == runs_of(*node) + unread(nodes@)) by { reveal(unread); }
            assert(unread(old(nodes)@) == runs_of(*node) + unread(nodes@));
        }
        let Opened::Branch(children) = node.open() else { return Some(node); };
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost path = path_of(*node);
            let ghost rest = nodes@;
        }
        #[cfg(verus_keep_ghost)]
        proof_with! { Ghost(path.len()) }
        push_child(nodes, &children[3]);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost after3 = nodes@; }
        #[cfg(verus_keep_ghost)]
        proof_with! { Ghost(path.len()) }
        push_child(nodes, &children[2]);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost after2 = nodes@; }
        #[cfg(verus_keep_ghost)]
        proof_with! { Ghost(path.len()) }
        push_child(nodes, &children[1]);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost after1 = nodes@; }
        #[cfg(verus_keep_ghost)]
        proof_with! { Ghost(path.len()) }
        push_child(nodes, &children[0]);
        #[cfg(verus_keep_ghost)]
        proof! {
            layer_runs(*node, path, children@, witness);
            assert(unread(nodes@) =~= runs_of(*node) + unread(rest));
            assert forall|iid_at: IidAt| #[trigger] all_well(all, iid_at) implies all_well(nodes@, iid_at) by {
                assert(all_well(rest, iid_at));
                assert(well(*node, iid_at));
                assert(all_well(after3, iid_at));
                assert(all_well(after2, iid_at));
                assert(all_well(after1, iid_at));
                assert(all_well(nodes@, iid_at));
            }
            assert(all_well(nodes@, witness));
        }
    }
}

/// Puts `child` before the nodes that wait, where there is one.
#[cfg_attr(verus_keep_ghost, verus_spec(
    with Ghost(depth): Ghost<nat>
    requires
        depth < 64,
        *child matches Some(node) ==> path_of(node).len() == depth + 1,
    ensures
        forall|iid_at: IidAt| #[trigger] all_well(old(nodes)@, iid_at)
            && (*child matches Some(node) ==> well(node, iid_at)) ==> all_well(final(nodes)@, iid_at),
        unread(final(nodes)@) == below(*child) + unread(old(nodes)@),
        nodes_left(final(nodes)@) == nodes_below(*child, depth) + nodes_left(old(nodes)@),
))]
fn push_child<'a, N: Node>(nodes: &mut Vec<&'a N>, child: &'a Option<N>) {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost before = nodes@; }
    match child {
        Some(node) => {
            nodes.push(node);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(nodes@.last() == node && nodes@.drop_last() =~= before);
                assert(unread(nodes@) == runs_of(*node) + unread(before)) by { reveal(unread); }
                assert(nodes_left(nodes@) == nodes_in(*node) + nodes_left(before)) by { reveal(nodes_left); }
                assert forall |iid_at: IidAt| #[trigger] all_well(before, iid_at) && well(*node, iid_at)
                    implies all_well(nodes@, iid_at) by {
                    assert forall |i: int| 0 <= i < nodes@.len() implies well(*#[trigger] nodes@[i], iid_at) by {
                        if i < before.len() { assert(nodes@[i] == before[i]); }
                    }
                }
            }
        }
        None => {
            #[cfg(verus_keep_ghost)]
            proof! { assert(below(*child) + unread(before) =~= unread(before)); }
        }
    }
}

/// Every node of the tree at `root`, children first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires exists|iid_at: IidAt| #[trigger] well(*root, iid_at),
    ensures
        out@.len() > 0,
        stands(out@, out@.len() - 1, *root),
        runs_listed(out@) == runs_of(*root),
))]
pub(crate) fn nodes_of<'a, N: Node>(root: &'a N) -> Vec<Listed<'a, N>> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost iid_at = choose|iid_at: IidAt| #[trigger] well(*root, iid_at); }
    let mut listed = Vec::new();
    #[cfg(verus_keep_ghost)]
    proof! { assert(runs_listed(listed@) == Seq::<StoredRun>::empty()) by { reveal(runs_listed); } }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(iid_at) }
    let _ = list_node(root, &mut listed);
    #[cfg(verus_keep_ghost)]
    proof! { assert(Seq::<StoredRun>::empty() + runs_of(*root) =~= runs_of(*root)); }
    listed
}

/// Lists the tree at `node` and gives the place of `node`, which is the last.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(iid_at): Ghost<IidAt>
    requires well(*node, iid_at),
    ensures
        out == final(listed)@.len() - 1,
        extends(old(listed)@, final(listed)@),
        stands(final(listed)@, out as int, *node),
        runs_listed(final(listed)@) == runs_listed(old(listed)@) + runs_of(*node),
    decreases 64 - path_of(*node).len(), 1nat,
))]
fn list_node<'a, N: Node>(node: &'a N, listed: &mut Vec<Listed<'a, N>>) -> usize {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost start = listed@; }
    let Opened::Branch(children) = node.open() else {
        listed.push(Listed::Leaf(node));
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(listed@.drop_last() =~= start);
            assert(runs_listed(listed@) == runs_listed(start) + runs_of(*node)) by { reveal(runs_listed); }
        }
        return listed.len() - 1;
    };
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost path = path_of(*node);
        let ghost depth = path.len();
    }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(iid_at), Ghost(depth) }
    let first = list_child(&children[0], listed);
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost one = listed@; }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(iid_at), Ghost(depth) }
    let second = list_child(&children[1], listed);
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost two = listed@; }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(iid_at), Ghost(depth) }
    let third = list_child(&children[2], listed);
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost three = listed@; }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(iid_at), Ghost(depth) }
    let fourth = list_child(&children[3], listed);
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost four = listed@; }
    let places = [first, second, third, fourth];
    listed.push(Listed::Branch(places));
    #[cfg(verus_keep_ghost)]
    proof! {
        let all = listed@;
        assert(all.drop_last() =~= four);
        assert(runs_listed(all) =~= runs_listed(four)) by { reveal(runs_listed); }
        assert(extends(four, all));
        assert(extends(three, all));
        assert(extends(two, all));
        assert(extends(one, all));
        let above = all.len() - 1;
        child_stands_in_more(one, one.len() as int, all, above, first, children@[0]);
        child_stands_in_more(two, two.len() as int, all, above, second, children@[1]);
        child_stands_in_more(three, three.len() as int, all, above, third, children@[2]);
        child_stands_in_more(four, four.len() as int, all, above, fourth, children@[3]);
        layer_runs(*node, path, children@, iid_at);
        assert(runs_listed(all) =~= runs_listed(start)
            + (below(children@[0]) + below(children@[1]) + below(children@[2]) + below(children@[3])));
    }
    listed.len() - 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(iid_at): Ghost<IidAt>, Ghost(depth): Ghost<nat>
    requires
        depth < 64,
        *child matches Some(node) ==> path_of(node).len() == depth + 1 && well(node, iid_at),
    ensures
        extends(old(listed)@, final(listed)@),
        child_stands(final(listed)@, final(listed)@.len() as int, out, *child),
        runs_listed(final(listed)@) == runs_listed(old(listed)@) + below(*child),
    decreases 64 - depth, 0nat,
))]
fn list_child<'a, N: Node>(child: &'a Option<N>, listed: &mut Vec<Listed<'a, N>>) -> Option<usize> {
    match child {
        Some(node) => {
            #[cfg(verus_keep_ghost)]
            proof_with! { Ghost(iid_at) }
            let place = list_node(node, listed);
            Some(place)
        }
        None => {
            #[cfg(verus_keep_ghost)]
            proof! { assert(runs_listed(listed@) + Seq::<StoredRun>::empty() =~= runs_listed(listed@)); }
            None
        }
    }
}
