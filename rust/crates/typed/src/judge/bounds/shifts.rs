//! One operation's changes of a group's quantity over valid time, by the instants where it moves.
#![allow(unexpected_cfgs)]

use std::collections::BTreeMap;

#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq}, prelude::*, std_specs::btree::*};

/// The changes that are judged under the maximum `max`.
pub(super) struct Shifts<K> {
    pub(super) max: u64,
    pub(super) changes: BTreeMap<K, i128>,
}

#[cfg(verus_keep_ghost)]
verus! {

broadcast use {
    lemma_btree_map_get_ensures_if_obeys_cmp_concrete_eq,
    lemma_btree_map_insert_ensures_if_obeys_cmp_concrete_eq,
};

/// Keys that are equal exactly where they compare equal.
pub(super) open spec fn ordered<K: Ord>() -> bool { obeys_cmp::<K>() && obeys_cmp_concrete_eq::<K>() }

/// What the one change adds at `k`.
pub(super) open spec fn one<K>(change: (K, i128), k: K) -> int { if change.0 == k { change.1 as int } else { 0 } }

// lean-link: submit_order = RTDB.Transaction.Submission.shiftFits
pub(super) open spec fn shift_fits(held: int, delta: int, lower: int, upper: int) -> bool {
    lower <= held + delta && held + delta <= upper
}

impl<K: Ord> Shifts<K> {
    pub(super) open spec fn stands(self) -> bool { btree_map_inv(&self.changes) }

    /// How far the quantity moves at `k`.
    pub(super) open spec fn by(self, k: K) -> int { if self.changes@.contains_key(k) { self.changes@[k] as int } else { 0 } }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<K: Ord + Copy> Shifts<K> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.stands(), out.max == max, forall|k: K| #[trigger] out.by(k) == 0))]
    pub(super) fn new(max: u64) -> Self { Self { max, changes: BTreeMap::new() } }

    /// Adds a row's change where it starts and the opposite one where it ends. `None` for a sum past its type: the operation is
    /// then refused whole.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires ordered::<K>(), old(self).stands(),
        ensures
            final(self).stands(),
            final(self).max == old(self).max,
            out is Some == (shift_fits(old(self).by(start.0), start.1 as int, i128::MIN as int, i128::MAX as int)
                && match end {
                    Some(last) => shift_fits(old(self).by(last.0) + one(start, last.0), last.1 as int, i128::MIN as int, i128::MAX as int),
                    None => true,
                }),
            out is Some ==> forall|k: K| #[trigger] final(self).by(k)
                == old(self).by(k) + one(start, k) + match end { Some(end) => one(end, k), None => 0 },
    ))]
    pub(super) fn over(&mut self, start: (K, i128), end: Option<(K, i128)>) -> Option<()> {
        self.add(start.0, start.1)?;
        match end {
            Some(end) => self.add(end.0, end.1),
            None => Some(()),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires ordered::<K>(), old(self).stands(),
        ensures
            final(self).stands(),
            final(self).max == old(self).max,
            out is Some == shift_fits(old(self).by(at), change as int, i128::MIN as int, i128::MAX as int),
            out is None ==> final(self).changes@ == old(self).changes@,
            out is Some ==> forall|k: K| #[trigger] final(self).by(k) == old(self).by(k) + one((at, change), k),
    ))]
    fn add(&mut self, at: K, change: i128) -> Option<()> {
        let held = match self.changes.get(&at) {
            Some(held) => *held,
            None => 0,
        };
        let sum = held.checked_add(change)?;
        self.changes.insert(at, sum);
        Some(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Unrun.
    #[test]
    fn a_row_that_follows_another_moves_nothing_where_they_meet() {
        let mut shifts = Shifts::new(9);
        assert!(shifts.over((3, 2), Some((5, -2))).is_some());
        assert!(shifts.over((5, 2), None).is_some());
        assert_eq!(shifts.changes, BTreeMap::from([(3, 2), (5, 0)]));
        assert!(shifts.over((3, i128::MAX), None).is_none());
        assert_eq!(shifts.changes.get(&3), Some(&2));
        assert!(shifts.over((7, i128::MIN), Some((7, -1))).is_none());
        assert!(shifts.over((8, i128::MAX), Some((8, -i128::MAX))).is_some());
        assert_eq!(shifts.changes.get(&8), Some(&0));
    }
}
