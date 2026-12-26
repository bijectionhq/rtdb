//! Which index counts the holders of a unique tuple, and how it is read.
//!
//! An index that lacks rows counts too few holders, and a second row with the tuple would be let in. So only an ordered index
//! counts them, and one that isn't active yet counts only once it covers the table (`rtdb_index::lifecycle`).
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// An index that has the name of the condition.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Named<'a, I> {
    pub(super) index: &'a I,
    /// It holds a row for each tuple, in order.
    pub(super) ordered: bool,
}

/// The index that counts.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Counts<'a, A, S> {
    Active(&'a A),
    /// Prepared by the predecessor. It has to cover the table.
    Staged(&'a S),
}

/// The active index of the name, where the table has one. Else a prepared one, unless the batch itself defines the table: what was
/// prepared then was prepared for another definition. `None` refuses the condition.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match active {
    Some(active) => if active.ordered { out matches Some(Counts::Active(index)) && *index == *active.index } else { out is None },
    None => match staged {
        Some(staged) => if staged.ordered && !redefined { out matches Some(Counts::Staged(index)) && *index == *staged.index } else { out is None },
        None => out is None,
    },
}))]
pub(super) fn counts<'a, A, S>(active: Option<Named<'a, A>>, redefined: bool, staged: Option<Named<'a, S>>) -> Option<Counts<'a, A, S>> {
    match active {
        Some(active) => if active.ordered { Some(Counts::Active(active.index)) } else { None },
        None => match staged {
            Some(staged) => if staged.ordered && !redefined { Some(Counts::Staged(staged.index)) } else { None },
            None => None,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Unrun.
    #[test]
    fn an_active_index_counts_before_a_prepared_one() {
        let ordered = Some(Named { index: &1, ordered: true });
        let other = Some(Named { index: &1, ordered: false });
        assert_eq!(counts(ordered, true, ordered), Some(Counts::Active(&1)));
        assert_eq!(counts(None::<Named<'_, i32>>, false, ordered), Some(Counts::Staged(&1)));
        assert_eq!((counts(other, false, ordered), counts(None::<Named<'_, i32>>, true, ordered)), (None, None));
        assert_eq!(counts(None::<Named<'_, i32>>, false, other), None);
        assert_eq!(counts(ordered, false, Some(Named { index: &2, ordered: true })), Some(Counts::Active(&1)));
    }
}
