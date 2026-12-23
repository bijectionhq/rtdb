//! The nodes of a run index are one tree: each child precedes its one parent, and only the last node, the root, has none.
//!
//! The writer and the reader judge a file with this one rule, so no file is written that every read would refuse.
//! `verification/verus/one_parent` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The nodes that have a parent so far.
pub struct OneParent {
    held: Vec<bool>,
}

#[cfg(verus_keep_ghost)]
verus! {

impl OneParent {
    pub closed spec fn view(self) -> Seq<bool> { self.held@ }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl OneParent {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out@.len() == nodes, forall|i: int| 0 <= i < nodes ==> !#[trigger] out@[i],
    ))]
    pub fn of(nodes: usize) -> OneParent { OneParent { held: vec![false; nodes] } }

    /// Gives `child` its parent. False, and nothing changes, where it does not precede the parent or has one already.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == (child < parent && child < old(self)@.len() && !old(self)@[child as int]),
            final(self)@ == if out { old(self)@.update(child as int, true) } else { old(self)@ },
    ))]
    pub fn adopt(&mut self, child: usize, parent: usize) -> bool {
        if child >= parent || child >= self.held.len() || self.held[child] { return false; }
        self.held[child] = true;
        true
    }

    /// Whether every node before the last has a parent.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (forall|i: int| 0 <= i < self@.len() - 1 ==> #[trigger] self@[i]),
    ))]
    pub fn is_whole(&self) -> bool {
        let mut at = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant at <= self.held.len(), forall|i: int| 0 <= i < at ==> #[trigger] self.held@[i],
            decreases self.held.len() - at,
        ))]
        while at < self.held.len() && at + 1 < self.held.len() {
            if !self.held[at] { return false; }
            at += 1;
        }
        true
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::OneParent;

    #[test]
    fn only_one_tree_whose_children_come_first_is_whole() {
        let judge = |nodes, edges: &[(usize, usize)]| {
            let mut parents = OneParent::of(nodes);
            edges.iter().all(|(child, parent)| parents.adopt(*child, *parent)) && parents.is_whole()
        };
        assert!(judge(0, &[]) && judge(1, &[]) && judge(4, &[(0, 1), (1, 3), (2, 3)]));
        assert!(!judge(2, &[]), "a node without a parent");
        assert!(!judge(3, &[(0, 2), (0, 2)]), "a node under two parents");
        assert!(!judge(2, &[(1, 1)]) && !judge(2, &[(1, 0)]), "a child at or after its parent");
    }
}
