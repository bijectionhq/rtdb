//! The last row at or below a position, over rows that are met in any order.
//!
//! The row of a batch says when a version was written. The rows stand in live segments and in files whose pages may overlap,
//! so no search by halves finds the last one. A search meets the rows as they come and leaves out a file or a page whose
//! rows cannot beat the one it holds. The Verus area `last_below` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The last row met so far whose key is at or below `target`, as its key and what the caller keeps of it. The key is an IID
/// as a big-endian number, which orders as the IID does.
#[cfg_attr(verus_keep_ghost, verifier::reject_recursive_types(T))]
pub(crate) struct LastBelow<T> {
    pub(crate) target: u128,
    pub(crate) best: Option<(u128, T)>,
}

#[cfg(verus_keep_ghost)]
verus! {

impl<T> LastBelow<T> {
    /// `key` lies above the row that is held, if one is.
    pub(crate) open spec fn beats(self, key: u128) -> bool {
        match self.best { Some((held, _)) => held < key, None => true }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> LastBelow<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.target == target, out.best is None))]
    pub(crate) fn new(target: u128) -> Self { Self { target, best: None } }

    /// Whether the row of `key` is to be taken: it lies at or below the target and above the row that is held.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (key <= self.target && self.beats(key))))]
    pub(crate) fn wants(&self, key: u128) -> bool {
        key <= self.target && match &self.best { Some((held, _)) => *held < key, None => true }
    }

    /// Whether no row at or below `upper` can be wanted any more.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.best is Some && !self.beats(upper)),
    ))]
    pub(crate) fn settles(&self, upper: u128) -> bool {
        match &self.best { Some((held, _)) => upper <= *held, None => false }
    }

    /// Holds the row of `key`, which the search wants.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires key <= old(self).target, old(self).beats(key),
        ensures final(self).target == old(self).target, final(self).best == Some((key, row)),
    ))]
    pub(crate) fn take(&mut self, key: u128, row: T) { self.best = Some((key, row)); }

    /// The last row, or nothing where every key is still wanted.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(row) ==> (self.best matches Some(held) && held.1 == row),
        out is None ==> forall|key: u128| #[trigger] self.beats(key),
    ))]
    pub(crate) fn into_row(self) -> Option<T> {
        match self.best { Some((_, row)) => Some(row), None => None }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rows_in_any_order_leave_the_last_one_at_or_below_the_target() {
        let mut last = LastBelow::new(10);
        assert!(!last.settles(0));
        for (key, row) in [(4, 'a'), (11, 'b'), (9, 'c'), (7, 'd'), (9, 'e')] {
            if last.wants(key) { last.take(key, row); }
        }
        assert!(last.settles(9) && !last.settles(10));
        assert_eq!(last.into_row(), Some('c'));
        assert_eq!(LastBelow::<()>::new(3).into_row(), None);
    }
}
