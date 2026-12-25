//! The nodes of the IID trie in memory, and the insertion over them.
//!
//! A node opens to the rows or the children that it was made with: [`stored`], [`logged`] and [`regrown`] make every node,
//! and [`opened`] shows it. So `Arc<TrieNode>` keeps the promise of [`Node`], which [`super::insert_step`] and
//! [`super::walk_step`] rest on. `verification/verus/trie_node` mounts this file.

#![allow(unexpected_cfgs)]

use std::sync::Arc;

use super::insert_step::{self, Insert, Node, Opened};
use super::leaf_split_step::SplitContents;

#[cfg(verus_keep_ghost)]
use super::{
    insert_step::{all_in_path, grown, model_of, path_of, replaced, well, Layer, Shape},
    leaf_merge_step::{iid_at_of, read_of, total_read, total_read_projects},
    leaf_split_step::{callback_matches, row_in_path},
};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a leaf may remember of its rows once it was read. Nothing is proved about it: a new leaf remembers nothing, and
/// no rule here reads it.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub trait Memo: Sized {
    fn nothing() -> Self;
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Leaf<S> {
    pub(super) path: Vec<u8>,
    /// Rows in leaf order.
    pub(super) data: Arc<Vec<u32>>,
    /// The rows added since, in the order they came.
    pub(super) log: Vec<u32>,
    pub(super) sorted: S,
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum TrieNode<S> {
    Branch { path: Vec<u8>, children: [Option<Arc<TrieNode<S>>>; 4] },
    Leaf(Leaf<S>),
}

#[cfg(verus_keep_ghost)]
verus! {

broadcast use vstd::seq_lib::group_seq_properties;

impl<S> Layer for Arc<TrieNode<S>> {
    closed spec fn shape(&self) -> Shape<Self> {
        match **self {
            TrieNode::Leaf(leaf) => Shape::Leaf { path: leaf.path@, data: (*leaf.data)@, log: leaf.log@ },
            TrieNode::Branch { path, children } => Shape::Branch { path: path@, children: children@ },
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == path@))]
fn same_path(path: &[u8]) -> Vec<u8> {
    let mut copy = Vec::with_capacity(path.len());
    copy.extend_from_slice(path);
    #[cfg(verus_keep_ghost)]
    proof! { assert(copy@ =~= path@); }
    copy
}

/// `rows` without room for more.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == rows@))]
fn same_rows(rows: &[u32]) -> Vec<u32> {
    let mut copy = Vec::with_capacity(rows.len());
    copy.extend_from_slice(rows);
    #[cfg(verus_keep_ghost)]
    proof! { assert(copy@ =~= rows@); }
    copy
}

/// The node at `path` with these ordered rows, or these children.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.shape() == match contents {
        SplitContents::Leaf(rows) => Shape::Leaf { path: path@, data: rows@, log: Seq::empty() },
        SplitContents::Branch(children) => Shape::Branch { path: path@, children: children@ },
    },
))]
pub(super) fn stored<S: Memo>(path: Vec<u8>, contents: SplitContents<Arc<TrieNode<S>>>) -> Arc<TrieNode<S>> {
    match contents {
        SplitContents::Leaf(rows) => {
            let data = Arc::new(same_rows(rows.as_slice()));
            let log = Vec::new();
            #[cfg(verus_keep_ghost)]
            proof! { assert(log@ =~= Seq::<u32>::empty()); }
            Arc::new(TrieNode::Leaf(Leaf { path, data, log, sorted: S::nothing() }))
        }
        SplitContents::Branch(children) => Arc::new(TrieNode::Branch { path, children }),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == path_of(*node)))]
pub(super) fn path_held<S>(node: &Arc<TrieNode<S>>) -> &[u8] {
    match &**node {
        TrieNode::Branch { path, .. } => path.as_slice(),
        TrieNode::Leaf(leaf) => leaf.path.as_slice(),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Opened::Leaf { data, log } => node.shape() == (Shape::Leaf { path: path_of(*node), data: data@, log: log@ }),
        Opened::Branch(children) => node.shape() == (Shape::Branch { path: path_of(*node), children: children@ }),
    },
))]
fn opened<S>(node: &Arc<TrieNode<S>>) -> Opened<'_, Arc<TrieNode<S>>> {
    match &**node {
        TrieNode::Leaf(leaf) => Opened::Leaf { data: leaf.data.as_slice(), log: leaf.log.as_slice() },
        TrieNode::Branch { children, .. } => Opened::Branch(children),
    }
}

/// The leaf `node` with another log. What the old leaf remembers of its rows stays with the old one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires node.shape() is Leaf,
    ensures out.shape() == (Shape::<Arc<TrieNode<S>>>::Leaf {
        path: path_of(*node), data: node.shape()->Leaf_data, log: log@,
    }),
))]
#[allow(clippy::panic, reason = "`insert_step` logs a row only in a node that opened as a leaf.")]
fn logged<S: Memo>(node: &Arc<TrieNode<S>>, log: Vec<u32>) -> Arc<TrieNode<S>> {
    match &**node {
        TrieNode::Leaf(leaf) => Arc::new(TrieNode::Leaf(Leaf {
            path: same_path(leaf.path.as_slice()), data: Arc::clone(&leaf.data), log, sorted: S::nothing(),
        })),
        TrieNode::Branch { .. } => panic!(),
    }
}

/// The child of `next`, or the one that `held` shares where `next` names none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if *next is Some { *next } else { *held }))]
fn child_of<S>(next: &Option<Arc<TrieNode<S>>>, held: &Option<Arc<TrieNode<S>>>) -> Option<Arc<TrieNode<S>>> {
    let child = match next { Some(_) => next, None => held };
    match child { Some(node) => Some(Arc::clone(node)), None => None }
}

/// The branch `node` with the children of `next` in place of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires node.shape() is Branch,
    ensures out.shape() == (Shape::<Arc<TrieNode<S>>>::Branch {
        path: path_of(*node), children: replaced(node.shape()->Branch_children, next@),
    }),
))]
#[allow(clippy::panic, reason = "`insert_step` regrows only a node that opened as a branch.")]
fn regrown<S>(node: &Arc<TrieNode<S>>, next: [Option<Arc<TrieNode<S>>>; 4]) -> Arc<TrieNode<S>> {
    match &**node {
        TrieNode::Branch { path, children: held } => {
            let children = [
                child_of(&next[0], &held[0]), child_of(&next[1], &held[1]), child_of(&next[2], &held[2]), child_of(&next[3], &held[3]),
            ];
            #[cfg(verus_keep_ghost)]
            proof! { assert(children@ =~= replaced(held@, next@)); }
            Arc::new(TrieNode::Branch { path: same_path(path.as_slice()), children })
        }
        TrieNode::Leaf(_) => panic!(),
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<S: Memo> Node for Arc<TrieNode<S>> {
    fn buckets(&self) -> &[u8] { path_held(self) }
    fn open(&self) -> Opened<'_, Self> { opened(self) }
    fn logged(&self, log: Vec<u32>) -> Self { logged(self, log) }
    fn regrown(&self, next: [Option<Self>; 4]) -> Self { regrown(self, next) }
}

/// The tree at `root` with `rows` added ([`insert_step::insert_rows`]). Its new nodes are made by [`stored`].
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        insert.size_error.requires(()),
        total_read(insert.read_iid),
        well(*root, iid_at_of(insert.read_iid)),
        all_in_path(rows@, path_of(*root), iid_at_of(insert.read_iid)),
    ensures out matches Ok(next) ==> grown(*root, rows@, next, iid_at_of(insert.read_iid)),
))]
pub(super) fn insert_rows<S, E, F, D, G>(
    root: &Arc<TrieNode<S>>, rows: Vec<u32>, insert: Insert<F, D, G, ()>,
) -> Result<Arc<TrieNode<S>>, E>
where
    S: Memo,
    F: Copy + Fn(u32) -> Result<[u8; 16], E>,
    D: Copy + FnOnce() -> E,
    G: Copy + FnOnce() -> E,
{
    #[cfg(verus_keep_ghost)]
    proof! {
        total_read_projects(insert.read_iid);
        assert(callback_matches(insert.read_iid, model_of::<E, Arc<TrieNode<S>>>(read_of(insert.read_iid), iid_at_of(insert.read_iid))));
    }
    let Insert { read_iid, depth_error, size_error, log_limit, page_limit, .. } = insert;
    let insert = Insert { read_iid, depth_error, size_error, store: stored::<S>, log_limit, page_limit };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(read_of(read_iid)), Ghost(iid_at_of(read_iid)) }
    let out = insert_step::insert_rows(root, rows, insert);
    out
}

/// The tree at `root` with one row added, whose IID the caller has read ([`insert_step::insert_row`]).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        insert.size_error.requires(()),
        total_read(insert.read_iid),
        well(*root, iid_at_of(insert.read_iid)),
        iid@ == iid_at_of(insert.read_iid)(row),
        row_in_path(row, path_of(*root), iid_at_of(insert.read_iid)),
    ensures out matches Ok(next) ==> grown(*root, seq![row], next, iid_at_of(insert.read_iid)),
))]
pub(super) fn insert_row<S, E, F, D, G>(
    root: &Arc<TrieNode<S>>, row: u32, iid: &[u8; 16], insert: Insert<F, D, G, ()>,
) -> Result<Arc<TrieNode<S>>, E>
where
    S: Memo,
    F: Copy + Fn(u32) -> Result<[u8; 16], E>,
    D: Copy + FnOnce() -> E,
    G: Copy + FnOnce() -> E,
{
    #[cfg(verus_keep_ghost)]
    proof! {
        total_read_projects(insert.read_iid);
        assert(callback_matches(insert.read_iid, model_of::<E, Arc<TrieNode<S>>>(read_of(insert.read_iid), iid_at_of(insert.read_iid))));
    }
    let Insert { read_iid, depth_error, size_error, log_limit, page_limit, .. } = insert;
    let insert = Insert { read_iid, depth_error, size_error, store: stored::<S>, log_limit, page_limit };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(read_of(read_iid)), Ghost(iid_at_of(read_iid)) }
    let out = insert_step::insert_row(root, row, iid, insert);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, PartialEq)]
    struct Counted;
    impl Memo for Counted { fn nothing() -> Self { Self } }

    fn leaf(path: &[u8], rows: &[u32]) -> Arc<TrieNode<Counted>> { stored(path.to_vec(), SplitContents::Leaf(rows.to_vec())) }
    fn rows(node: &Arc<TrieNode<Counted>>) -> (Vec<u32>, Vec<u32>) {
        match node.open() { Opened::Leaf { data, log } => (data.to_vec(), log.to_vec()), Opened::Branch(_) => panic!("a branch") }
    }

    #[test]
    fn a_node_opens_to_what_it_was_made_with() {
        let made = leaf(&[1, 2], &[7, 5]);
        let more = Node::logged(&made, vec![9]);
        assert_eq!((made.buckets(), rows(&made)), (&[1, 2][..], (vec![7, 5], vec![])));
        assert_eq!((more.buckets(), rows(&more)), (&[1, 2][..], (vec![7, 5], vec![9])));

        let first = leaf(&[0], &[1]);
        let third = leaf(&[2], &[3]);
        let branch = stored(Vec::new(), SplitContents::Branch([Some(Arc::clone(&first)), None, Some(third), None]));
        let next = [None, Some(leaf(&[1], &[2])), Some(leaf(&[2], &[4, 3])), None];
        let grown = Node::regrown(&branch, next);
        let Opened::Branch(children) = grown.open() else { panic!("a leaf") };
        assert!(Arc::ptr_eq(children[0].as_ref().unwrap(), &first), "a child that nothing replaces is shared");
        assert_eq!(rows(children[1].as_ref().unwrap()).0, [2]);
        assert_eq!(rows(children[2].as_ref().unwrap()).0, [4, 3]);
        assert!(children[3].is_none() && grown.buckets().is_empty());
        let Opened::Branch(before) = branch.open() else { panic!("a leaf") };
        assert_eq!(rows(before[2].as_ref().unwrap()).0, [3], "the old tree stands");
    }
}
