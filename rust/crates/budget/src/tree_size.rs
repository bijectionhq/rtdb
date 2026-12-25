//! How tall and how large a tree may grow that is built from the text of a client.
//!
//! A chain of operators, joins or steps is read in a loop, so no depth of recursion bounds it, but the tree that it leaves is
//! as tall as the chain is long. Dropping, cloning or comparing a tree calls itself once a level on whatever stack the
//! caller has, and a stack that ends aborts the process. [`TreeHeight`] refuses the level before it is built.
//!
//! A tree can also be large beyond its text: a named query that reads the one before it twice doubles with each name.
//! [`TreeSize`] counts what the tree holds with every such reading written out.
//!
//! The Verus area `tree_size` proves that the height it counts is the height of the tree.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The most levels of one tree.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MOST_LEVELS: usize = 2048;

/// The most columns that the relations of one statement have together.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MOST_COLUMNS: usize = 1_048_576;

/// The height of the tallest tree completed so far inside the one being built.
pub struct TreeHeight { levels: usize }

/// How many columns the relations of a statement have together.
pub struct TreeSize { columns: usize }

#[cfg(verus_keep_ghost)]
verus! {

/// The height with one more level over everything.
pub open spec fn grown(levels: nat) -> nat { levels + 1 }

/// The height of two trees that stand side by side.
pub open spec fn beside(left: nat, right: nat) -> nat { if left < right { right } else { left } }

impl TreeHeight {
    pub closed spec fn levels(&self) -> nat { self.levels as nat }
}

impl TreeSize {
    pub closed spec fn columns(&self) -> nat { self.columns as nat }

    #[verifier::type_invariant]
    closed spec fn within(&self) -> bool { self.columns <= MOST_COLUMNS }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TreeHeight {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.levels() == 0))]
    #[allow(clippy::new_without_default, reason = "A default would be a second way to start, without a contract.")]
    pub fn new() -> Self { Self { levels: 0 } }

    /// Puts one more level over everything that the tree holds, or refuses it.
    #[must_use]
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == (old(self).levels() < MOST_LEVELS),
            final(self).levels() == if out { grown(old(self).levels()) } else { old(self).levels() },
    ))]
    pub fn grow(&mut self) -> bool {
        if self.levels >= MOST_LEVELS { return false; }
        self.levels += 1;
        true
    }

    /// Starts a tree of its own beside what is built so far, and gives back what [`Self::close`] needs to end it.
    #[must_use]
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == old(self).levels(), final(self).levels() == 0,
    ))]
    pub fn open(&mut self) -> usize {
        let enclosing = self.levels;
        self.levels = 0;
        enclosing
    }

    /// Ends the tree that `open` started. The one around it is at least as tall.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures final(self).levels() == beside(enclosing as nat, old(self).levels()),
    ))]
    pub fn close(&mut self, enclosing: usize) {
        if self.levels < enclosing { self.levels = enclosing; }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TreeSize {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.columns() == 0))]
    #[allow(clippy::new_without_default, reason = "A default would be a second way to start, without a contract.")]
    pub fn new() -> Self { Self { columns: 0 } }

    /// The columns so far.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.columns()))]
    pub fn columns_so_far(&self) -> usize { self.columns }

    /// Counts `columns` more, or refuses all of them.
    #[must_use]
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == (old(self).columns() + columns <= MOST_COLUMNS),
            final(self).columns() == old(self).columns() + if out { columns as int } else { 0int },
    ))]
    pub fn add(&mut self, columns: usize) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(&*self); }
        if columns > MOST_COLUMNS - self.columns { return false; }
        self.columns += columns;
        true
    }
}
