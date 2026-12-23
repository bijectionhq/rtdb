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

/// Every node of the tree at `root`, children first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(iid_at): Ghost<IidAt>
    requires well(*root, iid_at),
    ensures
        out@.len() > 0,
        stands(out@, out@.len() - 1, *root),
        runs_listed(out@) == runs_of(*root),
))]
pub(crate) fn nodes_of<'a, N: Node>(root: &'a N) -> Vec<Listed<'a, N>> {
    let mut listed = Vec::new();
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
        proof! { assert(listed@.drop_last() =~= start); }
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
