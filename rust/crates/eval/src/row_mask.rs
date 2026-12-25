//! Which rows of a batch a short-circuiting expression still has to decide. A branch without a row is not evaluated. The Verus
//! area is `row_mask`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Active row mask passed through short-circuiting selection nodes.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

    /// The active rows at `places`, each a place among the active rows of this mask.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires forall|k: int| 0 <= k < places@.len() ==> (#[trigger] places@[k]) < self.rows().len(),
        ensures out.rows() =~= Seq::new(places@.len(), |k: int| self.rows()[places@[k] as int]),
    ))]
    #[allow(clippy::indexing_slicing, reason = "Each place is one of this mask.")]
    pub fn at(&self, places: Vec<usize>) -> Self {
        let mut rows = places;
        let mut k = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                k <= rows@.len(),
                rows@.len() == places@.len(),
                forall|i: int| 0 <= i < places@.len() ==> (#[trigger] places@[i]) < self.rows().len(),
                forall|i: int| 0 <= i < k ==> #[trigger] rows@[i] == self.rows()[places@[i] as int],
                forall|i: int| k <= i < rows@.len() ==> #[trigger] rows@[i] == places@[i],
            decreases rows@.len() - k,
        ))]
        while k < rows.len() {
            let place = rows[k];
            #[cfg(verus_keep_ghost)]
            proof! { assert(place == places@[k as int]); }
            rows[k] = match self {
                Self::All(_) => place,
                Self::One(row) => *row,
                Self::Indices(active) => active[place],
            };
            k += 1;
        }
        Self::Indices(rows)
    }
}
