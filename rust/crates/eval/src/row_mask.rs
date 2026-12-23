//! Which rows of a batch a short-circuiting expression still has to decide. A branch without a row is not evaluated. The Verus
//! area is `row_mask`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Active row mask passed through short-circuiting selection nodes.
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Debug))]
pub enum RowMask {
    /// All `0..len` rows are active.
    All(usize),
    /// One active row.
    One(usize),
    /// Only the listed sorted row indices are active.
    Indices(Vec<usize>),
}

#[cfg(verus_keep_ghost)]
verus! {

impl RowMask {
    /// The active rows in order.
    pub open spec fn rows(self) -> Seq<int> {
        match self {
            Self::All(len) => Seq::new(len as nat, |row: int| row),
            Self::One(row) => seq![row as int],
            Self::Indices(rows) => rows@.map_values(|row: usize| row as int),
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RowMask {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.rows().len()))]
    pub fn len(&self) -> usize {
        match self {
            Self::All(n) => *n,
            Self::One(_) => 1,
            Self::Indices(v) => v.len(),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.rows().len() == 0)))]
    pub fn is_empty(&self) -> bool { self.len() == 0 }
}
