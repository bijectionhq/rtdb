//! The height that `TreeHeight` counts is the height of the tree.

use vstd::prelude::*;

use crate::tree_size::{MOST_LEVELS, TreeHeight, beside, grown};

verus! {

/// A tree as a loop builds it: each level stands over the chain so far and over a tree beside it.
pub enum Tree {
    Leaf,
    Level(Box<Tree>, Box<Tree>),
}

pub open spec fn height(tree: Tree) -> nat
    decreases tree,
{
    match tree {
        Tree::Leaf => 0,
        Tree::Level(chain, side) => 1 + if height(*chain) < height(*side) { height(*side) } else { height(*chain) },
    }
}

/// Builds `tree` as the readers of text do. It says whether every level was admitted.
pub fn build(tree: &Tree, counted: &mut TreeHeight) -> (admitted: bool)
    requires old(counted).levels() == 0,
    ensures
        admitted ==> final(counted).levels() == height(*tree) && height(*tree) <= MOST_LEVELS,
        height(*tree) <= MOST_LEVELS ==> admitted,
    decreases tree,
{
    match tree {
        Tree::Leaf => true,
        Tree::Level(chain, side) => {
            if !build(chain, counted) { return false; }
            let enclosing = counted.open();
            if !build(side, counted) { return false; }
            counted.close(enclosing);
            assert(counted.levels() == beside(height(**chain), height(**side)));
            assert(grown(counted.levels()) == height(*tree));
            counted.grow()
        }
    }
}

}
