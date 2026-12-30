//! The insertion of rows into the persistent IID trie. [`insert_rows`] and [`insert_row`] walk the tree that a snapshot
//! shares and give a new one that holds every old row and every new row, each once and each in the leaf that its IID leads
//! to. Nothing else is in it, and an error gives no tree.
//!
//! A tree is a [`Node`]: one layer of it is a leaf or four children, and the constructors store the layer they are given.
//! That is all the proof asks of a tree, and [`super::node`] proves it for `Arc<TrieNode>`.

#![allow(unexpected_cfgs)]

use super::leaf_split_step::SplitContents;
use super::partition_step::base4_bucket;

#[cfg(verus_keep_ghost)]
use super::{
    leaf_merge_step::{iid_rank, reads_iid, IidAt},
    leaf_split_step::{
        bucket_output_preserves_the_run, callback_matches, child_follows, child_runs, count_rows, counts_add,
        factory_matches, in_bucket, row_in_path, storable, stored_runs, sum_bucket_counts, valid_path, valid_run,
        SplitModel, StoredRun,
    },
    partition_step::{iid_digit, GroupingInput},
};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
#[cfg(verus_keep_ghost)]
use vstd::std_specs::iter::{ExactSizeIteratorSpec, IteratorSpec};

/// One layer of a tree.
pub(crate) enum Opened<'a, N> {
    /// Rows in leaf order, and the rows added since in the order they came.
    Leaf { data: &'a [u32], log: &'a [u32] },
    Branch(&'a [Option<N>; 4]),
}

#[cfg(not(verus_keep_ghost))]
pub(crate) trait Layer: Sized {}
#[cfg(not(verus_keep_ghost))]
impl<S> Layer for std::sync::Arc<super::node::TrieNode<S>> {}

#[cfg(verus_keep_ghost)]
verus! {
    broadcast use {vstd::seq_lib::group_seq_properties, vstd::multiset::group_multiset_properties};

    pub(crate) enum Shape<N> {
        Leaf { path: Seq<u8>, data: Seq<u32>, log: Seq<u32> },
        Branch { path: Seq<u8>, children: Seq<Option<N>> },
    }

    pub(crate) trait Layer: Sized {
        spec fn shape(&self) -> Shape<Self>;
    }

    pub(crate) open spec fn path_of<N: Layer>(node: N) -> Seq<u8> {
        match node.shape() { Shape::Leaf { path, .. } => path, Shape::Branch { path, .. } => path }
    }
}

/// A shared tree.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) trait Node: Layer + Sized {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == path_of(*self)))]
    fn buckets(&self) -> &[u8];

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match out {
            Opened::Leaf { data, log } => self.shape() == (Shape::Leaf { path: path_of(*self), data: data@, log: log@ }),
            Opened::Branch(children) => self.shape() == (Shape::Branch { path: path_of(*self), children: children@ }),
        },
    ))]
    fn open(&self) -> Opened<'_, Self>;

    /// This leaf with another log. It shares the ordered rows.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.shape() is Leaf,
        ensures out.shape() == (Shape::<Self>::Leaf { path: path_of(*self), data: self.shape()->Leaf_data, log: log@ }),
    ))]
    fn logged(&self, log: Vec<u32>) -> Self;

    /// This branch with the children of `next` in place of its own. It shares a child that `next` does not name.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.shape() is Branch,
        ensures out.shape() == (Shape::<Self>::Branch {
            path: path_of(*self), children: replaced(self.shape()->Branch_children, next@),
        }),
    ))]
    fn regrown(&self, next: [Option<Self>; 4]) -> Self;
}

/// How an insertion reads IIDs, makes nodes and words its errors, and when a leaf is ordered or split.
#[derive(Clone, Copy)]
pub(crate) struct Insert<F, D, G, C> {
    pub read_iid: F,
    pub depth_error: D,
    pub size_error: G,
    /// Makes a node out of the ordered rows or the children of a split leaf.
    pub store: C,
    pub log_limit: usize,
    pub page_limit: usize,
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(crate) open spec fn replaced<N>(children: Seq<Option<N>>, next: Seq<Option<N>>) -> Seq<Option<N>> {
        Seq::new(4, |i: int| if next[i] is Some { next[i] } else { children[i] })
    }

    /// The leaves of a tree with their rows. A child that does not stand below its parent counts as absent, which
    /// [`well`] excludes.
    pub(crate) open spec fn runs_of<N: Layer>(node: N) -> Seq<StoredRun>
        decreases 64 - path_of(node).len(), 1nat,
    {
        match node.shape() {
            Shape::Leaf { path, data, log } => seq![StoredRun { path, rows: data + log }],
            Shape::Branch { path, children } => runs_below(children[0], path.len()) + runs_below(children[1], path.len())
                + runs_below(children[2], path.len()) + runs_below(children[3], path.len()),
        }
    }

    pub(crate) open spec fn runs_below<N: Layer>(child: Option<N>, depth: nat) -> Seq<StoredRun>
        decreases 64 - depth, 0nat,
    {
        match child {
            Some(node) => if depth < path_of(node).len() <= 64 { runs_of(node) } else { Seq::empty() },
            None => Seq::empty(),
        }
    }

    pub(crate) open spec fn in_order(rows: Seq<u32>, iid_at: IidAt) -> bool {
        super::leaf_merge_step::ordered(rows, iid_rank(iid_at))
    }

    pub(crate) open spec fn all_in_path(rows: Seq<u32>, path: Seq<u8>, iid_at: IidAt) -> bool {
        forall |i: int| 0 <= i < rows.len() ==> row_in_path(#[trigger] rows[i], path, iid_at)
    }

    /// Every row stands in the leaf that its IID leads to, and the ordered rows of a leaf are ordered.
    pub(crate) open spec fn well<N: Layer>(node: N, iid_at: IidAt) -> bool
        decreases 64 - path_of(node).len(),
    {
        match node.shape() {
            Shape::Leaf { path, data, log } =>
                valid_path(path) && in_order(data, iid_at) && all_in_path(data + log, path, iid_at),
            Shape::Branch { path, children } => path.len() < 64 && valid_path(path) && children.len() == 4
                && forall |i: int| 0 <= i < 4 ==> match #[trigger] children[i] {
                    Some(child) => path_of(child) == path.push(i as u8) && well(child, iid_at),
                    None => true,
                },
        }
    }

    /// How often a tree holds a row.
    pub(crate) open spec fn holds<N: Layer>(node: N, row: u32) -> nat { count_rows(runs_of(node), row) }

    pub(crate) open spec fn child_holds<N: Layer>(child: Option<N>, row: u32) -> nat {
        match child { Some(node) => holds(node, row), None => 0 }
    }

    pub(crate) open spec fn times(rows: Seq<u32>, row: u32) -> nat { rows.to_multiset().count(row) }

    /// The rows of the one leaf that `iid` leads to.
    #[verifier::opaque]
    pub(crate) open spec fn reached<N: Layer>(node: N, iid: Seq<u8>) -> Seq<u32>
        decreases 64 - path_of(node).len(),
    {
        match node.shape() {
            Shape::Leaf { data, log, .. } => data + log,
            Shape::Branch { path, children } => match children[iid_digit(iid, path.len() as int)] {
                Some(child) => if path.len() < path_of(child).len() <= 64 { reached(child, iid) } else { Seq::empty() },
                None => Seq::empty(),
            },
        }
    }

    pub(crate) type ReadIid<E> = spec_fn(u32) -> Result<[u8; 16], E>;

    pub(crate) open spec fn model_of<E, N: Layer>(
        read: spec_fn(u32) -> Result<[u8; 16], E>, iid_at: IidAt,
    ) -> SplitModel<E, N> {
        SplitModel {
            read, iid_at, rank: iid_rank(iid_at), node_path: |node: N| path_of(node), runs: |node: N| runs_of(node),
            well: |node: N| well(node, iid_at),
        }
    }

    /// The same model for rows that come in any order.
    pub(crate) open spec fn unordered<E, N>(model: SplitModel<E, N>) -> SplitModel<E, N> {
        SplitModel { rank: |row: u32| 0int, ..model }
    }

    /// `store` makes the node that it is told to make.
    pub(crate) open spec fn stores<N: Layer, C: Fn(Vec<u8>, SplitContents<N>) -> N>(store: C) -> bool {
        &&& forall |path: Vec<u8>, contents: SplitContents<N>| #[trigger] store.requires((path, contents))
        &&& forall |path: Vec<u8>, contents: SplitContents<N>, node: N| #[trigger] store.ensures((path, contents), node)
            ==> node.shape() == match contents {
                SplitContents::Leaf(rows) => Shape::Leaf { path: path@, data: rows@, log: Seq::empty() },
                SplitContents::Branch(children) => Shape::Branch { path: path@, children: children@ },
            }
    }

    pub(crate) open spec fn usable<E, N: Layer, F, D, G, C>(
        insert: Insert<F, D, G, C>, read: spec_fn(u32) -> Result<[u8; 16], E>, iid_at: IidAt,
    ) -> bool
    where
        F: Fn(u32) -> Result<[u8; 16], E>, G: FnOnce() -> E, C: Fn(Vec<u8>, SplitContents<N>) -> N,
    {
        &&& callback_matches(insert.read_iid, model_of::<E, N>(read, iid_at))
        &&& stores::<N, C>(insert.store)
        &&& call_requires(insert.size_error, ())
    }

    /// `out` is `node` with `rows` added: nothing lost, nothing twice, nothing else, and each row where its IID leads.
    pub(crate) open spec fn grown<N: Layer>(node: N, rows: Seq<u32>, out: N, iid_at: IidAt) -> bool {
        &&& path_of(out) == path_of(node)
        &&& well(out, iid_at)
        &&& forall |row: u32| #[trigger] holds(out, row) == holds(node, row) + times(rows, row)
    }

    proof fn stores_what_a_split_makes<E, N: Layer, C: Fn(Vec<u8>, SplitContents<N>) -> N>(
        store: C, read: spec_fn(u32) -> Result<[u8; 16], E>, iid_at: IidAt,
    )
        requires stores::<N, C>(store),
        ensures factory_matches(store, model_of::<E, N>(read, iid_at)),
    {
        let model = model_of::<E, N>(read, iid_at);
        assert forall |path: Vec<u8>, contents: SplitContents<N>, node: N|
            #[trigger] store.ensures((path, contents), node) && storable(path@, contents, model) implies
            (model.node_path)(node) == path@ && (model.runs)(node) == stored_runs(path@, contents, model.runs)
                && (model.well)(node) by {
            match contents {
                SplitContents::Leaf(rows) => {
                    assert(rows@ + Seq::<u32>::empty() =~= rows@);
                },
                SplitContents::Branch(children) => {
                    assert forall |i: int| 0 <= i < 4 implies match #[trigger] children@[i] {
                        Some(child) => path_of(child) == path@.push(i as u8) && well(child, iid_at),
                        None => true,
                    } by {
                        assert(child_follows(children@[i], path@, i, model));
                    }
                    layer_runs(node, path@, children@, iid_at);
                    assert(runs_of(node) == child_runs(children@[0], model.runs) + child_runs(children@[1], model.runs)
                        + child_runs(children@[2], model.runs) + child_runs(children@[3], model.runs));
                },
            }
        }
    }

    pub(crate) open spec fn below<N: Layer>(child: Option<N>) -> Seq<StoredRun> {
        match child { Some(node) => runs_of(node), None => Seq::empty() }
    }

    /// The leaves of a branch are those of its children.
    pub(crate) proof fn layer_runs<N: Layer>(node: N, path: Seq<u8>, children: Seq<Option<N>>, iid_at: IidAt)
        requires
            node.shape() == (Shape::Branch { path, children }), path.len() < 64,
            forall |i: int| 0 <= i < 4 ==> match #[trigger] children[i] {
                Some(child) => path_of(child) == path.push(i as u8),
                None => true,
            },
        ensures
            runs_of(node) == below(children[0]) + below(children[1]) + below(children[2]) + below(children[3]),
            forall |row: u32| #[trigger] holds(node, row) == child_holds(children[0], row) + child_holds(children[1], row)
                + child_holds(children[2], row) + child_holds(children[3], row),
    {
        let first = below(children[0]);
        let second = below(children[1]);
        let third = below(children[2]);
        let fourth = below(children[3]);
        assert(runs_of(node) == first + second + third + fourth);
        assert forall |row: u32| #[trigger] holds(node, row) == child_holds(children[0], row)
            + child_holds(children[1], row) + child_holds(children[2], row) + child_holds(children[3], row) by {
            counts_add(first, second, row);
            counts_add(first + second, third, row);
            counts_add(first + second + third, fourth, row);
        }
    }

    proof fn leaf_holds<N: Layer>(node: N, row: u32)
        requires node.shape() is Leaf,
        ensures holds(node, row) == times(node.shape()->Leaf_data + node.shape()->Leaf_log, row),
    {
        assert(runs_of(node).drop_last() =~= Seq::<StoredRun>::empty());
        reveal_with_fuel(count_rows, 2);
    }

    /// The leaves of a tree that grew from an empty leaf cut its rows into runs: each row stands in them as often as it
    /// was added, and nothing else does (Lean `Read.PageBuilder.Cuts`).
    pub(crate) proof fn a_new_tree_cuts_its_rows<N: Layer>(node: N, rows: Seq<u32>, out: N, iid_at: IidAt)
        requires
            node.shape() == (Shape::<N>::Leaf { path: path_of(node), data: Seq::empty(), log: Seq::empty() }),
            grown(node, rows, out, iid_at),
        ensures forall |row: u32| #[trigger] count_rows(runs_of(out), row) == times(rows, row),
    {
        assert forall |row: u32| #[trigger] count_rows(runs_of(out), row) == times(rows, row) by {
            leaf_holds(node, row);
            assert(Seq::<u32>::empty() + Seq::<u32>::empty() =~= Seq::<u32>::empty());
            assert(times(Seq::<u32>::empty(), row) == 0);
            assert(holds(out, row) == holds(node, row) + times(rows, row));
        }
    }

    pub(crate) proof fn times_add(left: Seq<u32>, right: Seq<u32>, row: u32)
        ensures times(left + right, row) == times(left, row) + times(right, row),
    {
        vstd::seq_lib::lemma_multiset_commutative(left, right);
    }

    /// Rows with the same count are the same rows in another order, so they stand on the same path.
    proof fn reordered_in_path(rows: Seq<u32>, source: Seq<u32>, path: Seq<u8>, iid_at: IidAt)
        requires rows.to_multiset() == source.to_multiset(), all_in_path(source, path, iid_at),
        ensures all_in_path(rows, path, iid_at),
    {
        assert forall |i: int| 0 <= i < rows.len() implies row_in_path(#[trigger] rows[i], path, iid_at) by {
            assert(rows.contains(rows[i]));
            assert(source.to_multiset().count(rows[i]) > 0);
            assert(source.contains(rows[i]));
            let origin = choose |k: int| 0 <= k < source.len() && #[trigger] source[k] == rows[i];
            assert(row_in_path(source[origin], path, iid_at));
        }
    }

    /// A tree holds only rows that its path leads to.
    pub(crate) proof fn a_held_row_follows_the_path<N: Layer>(node: N, row: u32, iid_at: IidAt)
        requires well(node, iid_at), holds(node, row) > 0,
        ensures row_in_path(row, path_of(node), iid_at),
        decreases 64 - path_of(node).len(),
    {
        reveal(well);
        match node.shape() {
            Shape::Leaf { path, data, log } => {
                leaf_holds(node, row);
                assert((data + log).contains(row));
                let origin = choose |k: int| 0 <= k < (data + log).len() && #[trigger] (data + log)[k] == row;
                assert(row_in_path((data + log)[origin], path, iid_at));
            },
            Shape::Branch { path, children } => {
                layer_runs(node, path, children, iid_at);
                let i = if child_holds(children[0], row) > 0 { 0int } else if child_holds(children[1], row) > 0 { 1int }
                    else if child_holds(children[2], row) > 0 { 2int } else { 3int };
                assert(child_holds(children[i], row) > 0);
                let child = children[i]->Some_0;
                a_held_row_follows_the_path(child, row, iid_at);
                assert forall |level: int| 0 <= level < path.len() implies
                    #[trigger] iid_digit(iid_at(row), level) == path[level] by {
                    assert(path.push(i as u8)[level] == path[level]);
                }
            },
        }
    }

    /// A search that follows a row's IID ends at a leaf that holds the row exactly when the tree holds it.
    pub(crate) proof fn a_held_row_is_reached<N: Layer>(node: N, row: u32, iid_at: IidAt)
        requires well(node, iid_at),
        ensures times(reached(node, iid_at(row)), row) == holds(node, row),
        decreases 64 - path_of(node).len(),
    {
        reveal(well);
        reveal(reached);
        match node.shape() {
            Shape::Leaf { .. } => { leaf_holds(node, row); },
            Shape::Branch { path, children } => {
                layer_runs(node, path, children, iid_at);
                let digit = iid_digit(iid_at(row), path.len() as int);
                assert forall |i: int| 0 <= i < 4 && i != digit implies
                    #[trigger] child_holds(children[i], row) == 0 by {
                    if child_holds(children[i], row) > 0 {
                        a_held_row_follows_the_path(children[i]->Some_0, row, iid_at);
                        assert(path.push(i as u8)[path.len() as int] == i as u8);
                        assert(iid_digit(iid_at(row), path.len() as int) == path.push(i as u8)[path.len() as int]);
                    }
                }
                assert(0 <= digit < 4);
                if let Some(child) = children[digit] {
                    assert(path.len() < path_of(child).len() <= 64);
                    assert(reached(node, iid_at(row)) == reached(child, iid_at(row)));
                    a_held_row_is_reached(child, row, iid_at);
                } else {
                    assert(times(Seq::<u32>::empty(), row) == 0);
                }
                assert(child_holds(children[0], row) + child_holds(children[1], row) + child_holds(children[2], row)
                    + child_holds(children[3], row) == child_holds(children[digit], row));
            },
        }
    }

    /// What one child becomes when the rows of its bucket are added.
    pub(crate) open spec fn child_grown<N: Layer>(
        before: Option<N>, path: Seq<u8>, bucket: int, rows: Seq<u32>, next: Option<N>, iid_at: IidAt,
    ) -> bool {
        match next {
            Some(node) => path_of(node) == path.push(bucket as u8) && well(node, iid_at)
                && forall |row: u32| #[trigger] holds(node, row) == child_holds(before, row) + times(rows, row),
            None => rows.len() == 0,
        }
    }

    /// A branch whose children took their buckets holds its old rows and all the buckets.
    proof fn branch_grown<N: Layer>(
        node: N, next: Seq<Option<N>>, out: N, first: Seq<u32>, second: Seq<u32>, third: Seq<u32>, fourth: Seq<u32>,
        rows: Seq<u32>, iid_at: IidAt,
    )
        requires
            well(node, iid_at), node.shape() is Branch, next.len() == 4,
            out.shape() == (Shape::Branch {
                path: path_of(node), children: replaced(node.shape()->Branch_children, next),
            }),
            child_grown(node.shape()->Branch_children[0], path_of(node), 0, first, next[0], iid_at),
            child_grown(node.shape()->Branch_children[1], path_of(node), 1, second, next[1], iid_at),
            child_grown(node.shape()->Branch_children[2], path_of(node), 2, third, next[2], iid_at),
            child_grown(node.shape()->Branch_children[3], path_of(node), 3, fourth, next[3], iid_at),
            forall |row: u32| #[trigger] times(rows, row)
                == times(first, row) + times(second, row) + times(third, row) + times(fourth, row),
        ensures grown(node, rows, out, iid_at),
    {
        let path = path_of(node);
        let children = node.shape()->Branch_children;
        let after = replaced(children, next);
        assert forall |i: int| 0 <= i < 4 implies match #[trigger] after[i] {
            Some(child) => path_of(child) == path.push(i as u8) && well(child, iid_at),
            None => true,
        } by {
            assert(i == 0 || i == 1 || i == 2 || i == 3);
            assert(children[i] is Some ==> well(children[i]->Some_0, iid_at));
        }
        layer_runs(node, path, children, iid_at);
        layer_runs(out, path, after, iid_at);
        assert forall |row: u32| #[trigger] holds(out, row) == holds(node, row) + times(rows, row) by {
            assert(times(Seq::<u32>::empty(), row) == 0);
            assert(first.len() == 0 ==> first =~= Seq::<u32>::empty());
            assert(second.len() == 0 ==> second =~= Seq::<u32>::empty());
            assert(third.len() == 0 ==> third =~= Seq::<u32>::empty());
            assert(fourth.len() == 0 ==> fourth =~= Seq::<u32>::empty());
            assert(child_holds(after[0], row) == child_holds(children[0], row) + times(first, row));
            assert(child_holds(after[1], row) == child_holds(children[1], row) + times(second, row));
            assert(child_holds(after[2], row) == child_holds(children[2], row) + times(third, row));
            assert(child_holds(after[3], row) == child_holds(children[3], row) + times(fourth, row));
        }
    }
}

/// `node` with `rows` added.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(read): Ghost<ReadIid<E>>, Ghost(iid_at): Ghost<IidAt>
    requires
        well(*node, iid_at), usable::<E, N, F, D, G, C>(insert, read, iid_at),
        all_in_path(rows@, path_of(*node), iid_at),
    ensures out matches Ok(next) ==> grown(*node, rows@, next, iid_at),
    decreases 64 - path_of(*node).len(), 1nat,
))]
pub(crate) fn insert_rows<N, E, F, D, G, C>(node: &N, rows: Vec<u32>, insert: Insert<F, D, G, C>) -> Result<N, E>
where
    N: Node,
    F: Copy + Fn(u32) -> Result<[u8; 16], E>,
    D: Copy + FnOnce() -> E,
    G: Copy + FnOnce() -> E,
    C: Copy + Fn(Vec<u8>, SplitContents<N>) -> N,
{
    let Opened::Branch(children) = node.open() else {
        #[cfg(verus_keep_ghost)]
        proof_with! { Ghost(read), Ghost(iid_at) }
        let out = insert_leaf(node, rows, insert);
        return out;
    };
    let path = node.buckets();
    let Insert { read_iid, depth_error, .. } = insert;
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost root = path_of(*node);
        let ghost source = rows@;
        let ghost input = GroupingInput { rows: source, read };
        let ghost loose = unordered(model_of::<E, N>(read, iid_at));
    }
    let iter = rows.into_iter();
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(input) }
    let [first, second, third, fourth] = super::partition_step::group_base4_rows(iter, path.len(), read_iid, depth_error)?;
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost first_rows = first@;
        let ghost second_rows = second@;
        let ghost third_rows = third@;
        let ghost fourth_rows = fourth@;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(valid_run(source, root, loose));
        bucket_output_preserves_the_run(input, loose, root, 0, first_rows);
        bucket_output_preserves_the_run(input, loose, root, 1, second_rows);
        bucket_output_preserves_the_run(input, loose, root, 2, third_rows);
        bucket_output_preserves_the_run(input, loose, root, 3, fourth_rows);
        sum_bucket_counts(input, root.len() as int, first_rows, second_rows, third_rows, fourth_rows);
        assert forall |row: u32| #[trigger] times(source, row)
            == times(first_rows, row) + times(second_rows, row) + times(third_rows, row) + times(fourth_rows, row) by {
            assert(input.rows.to_multiset().count(row) == times(source, row));
        }
    }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(read), Ghost(iid_at) }
    let first_child = insert_child(&children[0], path, 0, first, insert)?;
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(read), Ghost(iid_at) }
    let second_child = insert_child(&children[1], path, 1, second, insert)?;
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(read), Ghost(iid_at) }
    let third_child = insert_child(&children[2], path, 2, third, insert)?;
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(read), Ghost(iid_at) }
    let fourth_child = insert_child(&children[3], path, 3, fourth, insert)?;
    let next = [first_child, second_child, third_child, fourth_child];
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost taken = next@; }
    let out = node.regrown(next);
    #[cfg(verus_keep_ghost)]
    proof! {
        branch_grown(*node, taken, out, first_rows, second_rows, third_rows, fourth_rows, source, iid_at);
    }
    Ok(out)
}

/// The child in `bucket` with the rows of that bucket added, or nothing when no row goes there.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(read): Ghost<ReadIid<E>>, Ghost(iid_at): Ghost<IidAt>
    requires
        path@.len() < 64, valid_path(path@), bucket < 4, usable::<E, N, F, D, G, C>(insert, read, iid_at),
        *child matches Some(node) ==> path_of(node) == path@.push(bucket) && well(node, iid_at),
        all_in_path(rows@, path@.push(bucket), iid_at),
    ensures out matches Ok(next) ==> child_grown(*child, path@, bucket as int, rows@, next, iid_at),
    decreases 64 - path@.len(), 0nat,
))]
fn insert_child<N, E, F, D, G, C>(
    child: &Option<N>, path: &[u8], bucket: u8, rows: Vec<u32>, insert: Insert<F, D, G, C>,
) -> Result<Option<N>, E>
where
    N: Node,
    F: Copy + Fn(u32) -> Result<[u8; 16], E>,
    D: Copy + FnOnce() -> E,
    G: Copy + FnOnce() -> E,
    C: Copy + Fn(Vec<u8>, SplitContents<N>) -> N,
{
    if rows.is_empty() { return Ok(None); }
    if let Some(node) = child {
        #[cfg(verus_keep_ghost)]
        proof_with! { Ghost(read), Ghost(iid_at) }
        let out = insert_rows(node, rows, insert)?;
        return Ok(Some(out));
    }
    let store = insert.store;
    let mut child_path = Vec::with_capacity(path.len() + 1);
    child_path.extend_from_slice(path);
    child_path.push(bucket);
    #[cfg(verus_keep_ghost)]
    proof! { assert(child_path@ =~= path@.push(bucket)); }
    let empty = store(child_path, SplitContents::Leaf(Vec::new()));
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall |row: u32| #[trigger] holds(empty, row) == 0 by {
            leaf_holds(empty, row);
            assert(empty.shape()->Leaf_data + empty.shape()->Leaf_log =~= Seq::<u32>::empty());
        }
    }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(read), Ghost(iid_at) }
    let out = insert_leaf(&empty, rows, insert)?;
    Ok(Some(out))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == seq![row]))]
fn single(row: u32) -> Vec<u32> {
    let mut rows = Vec::with_capacity(1);
    rows.push(row);
    #[cfg(verus_keep_ghost)]
    proof! { assert(rows@ =~= seq![row]); }
    rows
}

/// `node` with one row added, whose IID the caller has read. It reads no IID on the way down.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(read): Ghost<ReadIid<E>>, Ghost(iid_at): Ghost<IidAt>
    requires
        well(*node, iid_at), usable::<E, N, F, D, G, C>(insert, read, iid_at),
        iid@ == iid_at(row), row_in_path(row, path_of(*node), iid_at),
    ensures out matches Ok(next) ==> grown(*node, seq![row], next, iid_at),
    decreases 64 - path_of(*node).len(),
))]
pub(crate) fn insert_row<N, E, F, D, G, C>(
    node: &N, row: u32, iid: &[u8; 16], insert: Insert<F, D, G, C>,
) -> Result<N, E>
where
    N: Node,
    F: Copy + Fn(u32) -> Result<[u8; 16], E>,
    D: Copy + FnOnce() -> E,
    G: Copy + FnOnce() -> E,
    C: Copy + Fn(Vec<u8>, SplitContents<N>) -> N,
{
    let Opened::Branch(children) = node.open() else {
        #[cfg(verus_keep_ghost)]
        proof_with! { Ghost(read), Ghost(iid_at) }
        let out = insert_leaf(node, single(row), insert);
        return out;
    };
    let path = node.buckets();
    let bucket = base4_bucket(iid, path.len()).unwrap();
    #[cfg(verus_keep_ghost)]
    proof! {
        let root = path_of(*node);
        assert(bucket as int == iid_digit(iid@, root.len() as int));
        assert forall |level: int| 0 <= level < root.push(bucket).len() implies
            #[trigger] iid_digit(iid_at(row), level) == root.push(bucket)[level] by {
            if level < root.len() { assert(root.push(bucket)[level] == root[level]); }
        }
    }
    let index = usize::from(bucket);
    let made = match &children[index] {
        Some(child) => {
            #[cfg(verus_keep_ghost)]
            proof_with! { Ghost(read), Ghost(iid_at) }
            let out = insert_row(child, row, iid, insert)?;
            Some(out)
        }
        None => {
            #[cfg(verus_keep_ghost)]
            proof_with! { Ghost(read), Ghost(iid_at) }
            let out = insert_child(&children[index], path, bucket, single(row), insert)?;
            out
        }
    };
    let mut next = [None, None, None, None];
    next[index] = made;
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost taken = next@; }
    let out = node.regrown(next);
    #[cfg(verus_keep_ghost)]
    proof! {
        let none = Seq::<u32>::empty();
        let to = |i: int| if i == bucket as int { seq![row] } else { none };
        let root = path_of(*node);
        assert(bucket == 0 || bucket == 1 || bucket == 2 || bucket == 3);
        assert forall |i: int| 0 <= i < 4 implies
            #[trigger] child_grown(children@[i], root, i, to(i), taken[i], iid_at) by {
            if i != bucket as int { assert(taken[i] is None); }
        }
        assert(child_grown(children@[0], root, 0, to(0), taken[0], iid_at));
        assert(child_grown(children@[1], root, 1, to(1), taken[1], iid_at));
        assert(child_grown(children@[2], root, 2, to(2), taken[2], iid_at));
        assert(child_grown(children@[3], root, 3, to(3), taken[3], iid_at));
        assert forall |other: u32| #[trigger] times(seq![row], other)
            == times(to(0), other) + times(to(1), other) + times(to(2), other) + times(to(3), other) by {
            assert(times(none, other) == 0);
        }
        branch_grown(*node, taken, out, to(0), to(1), to(2), to(3), seq![row], iid_at);
    }
    Ok(out)
}

/// The leaf `node` with `rows` added: to its log, or in order when the log is full, split when it is too large.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(read): Ghost<ReadIid<E>>, Ghost(iid_at): Ghost<IidAt>
    requires
        well(*node, iid_at), node.shape() is Leaf, usable::<E, N, F, D, G, C>(insert, read, iid_at),
        all_in_path(rows@, path_of(*node), iid_at),
    ensures out matches Ok(next) ==> grown(*node, rows@, next, iid_at),
))]
fn insert_leaf<N, E, F, D, G, C>(node: &N, rows: Vec<u32>, insert: Insert<F, D, G, C>) -> Result<N, E>
where
    N: Node,
    F: Copy + Fn(u32) -> Result<[u8; 16], E>,
    D: Copy + FnOnce() -> E,
    G: Copy + FnOnce() -> E,
    C: Copy + Fn(Vec<u8>, SplitContents<N>) -> N,
{
    let Insert { read_iid, depth_error, size_error, store, log_limit, page_limit } = insert;
    let Opened::Leaf { data, log } = node.open() else { return Err(size_error()); };
    let Some(count) = log.len().checked_add(rows.len()) else { return Err(size_error()); };
    if data.len().checked_add(count).is_none() { return Err(size_error()); }
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost path = path_of(*node);
        let ghost held = data@ + log@;
        let ghost added = rows@;
        let ghost all = data@ + (log@ + added);
        let ghost model = model_of::<E, N>(read, iid_at);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(all =~= held + added);
        assert forall |i: int| 0 <= i < all.len() implies row_in_path(#[trigger] all[i], path, iid_at) by {
            if i < held.len() { assert(all[i] == held[i]); } else { assert(all[i] == added[i - held.len()]); }
        }
        assert forall |row: u32| #[trigger] times(all, row) == holds(*node, row) + times(added, row) by {
            leaf_holds(*node, row);
            times_add(held, added, row);
        }
    }
    let overflows = count > log_limit;
    let mut pending = Vec::with_capacity(if overflows { log.len() } else { count });
    pending.extend_from_slice(log);
    #[cfg(verus_keep_ghost)]
    proof! { assert(pending@ =~= log@); }
    let merged = if overflows {
        let waiting = pending.into_iter();
        let arriving = rows.into_iter();
        #[cfg(verus_keep_ghost)]
        proof_with! { Ghost(log@), Ghost(added), Ghost(iid_at) }
        let merged = super::leaf_sort_step::merge_overflow_rows(data, waiting, arriving, read_iid)?;
        merged
    } else {
        pending.extend_from_slice(rows.as_slice());
        #[cfg(verus_keep_ghost)]
        proof! { assert(pending@ =~= log@ + added); }
        if count < log_limit {
            let out = node.logged(pending);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall |row: u32| #[trigger] holds(out, row) == holds(*node, row) + times(added, row) by {
                    leaf_holds(out, row);
                    assert(times(all, row) == holds(*node, row) + times(added, row));
                }
            }
            return Ok(out);
        }
        let waiting = pending.into_iter();
        let merged = super::leaf_sort_step::merge_pending_rows(data, waiting, read_iid)?;
        #[cfg(verus_keep_ghost)]
        proof! { assert(reads_iid(read_iid, iid_at)); }
        merged
    };
    let buckets = node.buckets();
    let mut path = Vec::with_capacity(buckets.len());
    path.extend_from_slice(buckets);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(path@ =~= path_of(*node));
        reordered_in_path(merged@, all, path_of(*node), iid_at);
        assert(valid_run(merged@, path@, model));
        stores_what_a_split_makes::<E, N, C>(store, read, iid_at);
        assert(merged@.to_multiset() == all.to_multiset());
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost settled = merged@; }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(model) }
    let out = super::leaf_split_step::split_subtree(path, merged, read_iid, depth_error, store, page_limit, overflows)?;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall |row: u32| #[trigger] holds(out, row) == holds(*node, row) + times(added, row) by {
            assert(count_rows((model.runs)(out), row) == settled.to_multiset().count(row));
            assert(times(all, row) == holds(*node, row) + times(added, row));
        }
    }
    Ok(out)
}
