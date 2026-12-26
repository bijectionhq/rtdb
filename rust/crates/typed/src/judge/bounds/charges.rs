//! The groups that a batch charges: which group a row lies in, and that the plan and the history of a group stand at its number.
#![allow(unexpected_cfgs)]

use super::{debits::Histories, rows::Groups};
#[cfg(verus_keep_ghost)]
use super::debits::Op;
#[cfg(verus_keep_ghost)]
use rtdb_value::comparison::{comparison, same};
#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::obeys_cmp, prelude::*};

/// Every group that the batch opened, with its plan and its history. Callers change a plan in place, and never the list.
pub(super) struct Charges<K, P, S> {
    pub(super) groups: Vec<P>,
    pub(super) histories: Histories<S>,
    /// The groups that no definition of the batch ended.
    pub(super) active: Groups<K>,
}

#[cfg(verus_keep_ghost)]
verus! {

impl<K: Ord, P, S> Charges<K, P, S> {
    /// Each group has one plan and one history, and an active key names a group that is there.
    pub(super) open spec fn stands(self) -> bool {
        self.histories.count() == self.groups@.len() && self.active.within(self.groups@.len() as int)
    }

    /// A row of `key` is charged to `group`.
    pub(super) open spec fn charges(self, key: K, group: int) -> bool { self.active.opens(key, group) }

    /// Two rows are charged to one group exactly where they lie in one bound, and the group is there.
    pub(super) proof fn one_group_for_a_bound(self, a: K, b: K, g: int, h: int)
        requires obeys_cmp::<K>(), self.stands(), self.charges(a, g), self.charges(b, h),
        ensures 0 <= g < self.groups@.len(), (g == h) == same(a, b),
    {
        self.active.one_group(self.groups@.len() as int, a, b, g, h);
    }
}

// lean-link: submit_order = RTDB.Transaction.Submission.editWidth
pub(super) open spec fn edit_width(removed: nat, put: bool) -> nat {
    if put { removed + 1 } else { removed }
}

/// What a write to rows moves: each row that it takes away goes down, and the one that it leaves goes up.
pub(super) open spec fn takes_and_leaves<R>(moved: Seq<(&R, i128)>, removed: Seq<R>, put: Option<&R>) -> bool {
    &&& moved.len() == edit_width(removed.len(), put is Some)
    &&& forall|i: int| 0 <= i < removed.len() ==> *(#[trigger] moved[i]).0 == removed[i] && moved[i].1 == -1
    &&& put matches Some(row) ==> *moved[removed.len() as int].0 == *row && moved[removed.len() as int].1 == 1
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<K: Ord, P, S: Copy> Charges<K, P, S> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires obeys_cmp::<K>(),
        ensures
            out.stands(), out.groups@.len() == 0, out.histories.follows(Seq::empty()),
            forall|key: K, group: int| !#[trigger] out.charges(key, group),
    ))]
    pub(super) fn new() -> Self { Self { groups: Vec::new(), histories: Histories::new(), active: Groups::new() } }

    /// The group that a row of `key` is charged to, if one is open.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires obeys_cmp::<K>(), self.stands(),
        ensures match out {
            Some(group) => self.charges(*key, group as int) && group < self.groups@.len(),
            None => forall|group: int| !#[trigger] self.charges(*key, group),
        },
    ))]
    pub(super) fn find(&self, key: &K) -> Option<usize> {
        let found = self.active.find(key);
        #[cfg(verus_keep_ghost)]
        proof! {
            comparison::<K>();
            if let Some(group) = found { self.one_group_for_a_bound(*key, *key, group as int, group as int); }
        }
        found
    }

    /// Opens a group for a key without one. `plan` is told the group's number.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            obeys_cmp::<K>(), old(self).stands(), forall|group: int| !#[trigger] old(self).charges(key, group),
            forall|number: usize| #[trigger] call_requires(plan, (number,)),
        ensures
            final(self).stands(),
            out == old(self).groups@.len(), final(self).groups@.len() == out + 1,
            call_ensures(plan, (out,), final(self).groups@[out as int]),
            forall|i: int| 0 <= i < out ==> #[trigger] final(self).groups@[i] == old(self).groups@[i],
            forall|k: K, group: int| #[trigger] final(self).charges(k, group)
                == if same(key, k) { group == out } else { old(self).charges(k, group) },
            forall|ops: Seq<Op<S>>| #[trigger] old(self).histories.follows(ops) ==> final(self).histories.follows(ops),
    ))]
    pub(super) fn open<F: FnOnce(usize) -> P>(&mut self, key: K, plan: F) -> usize {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|group: int| !#[trigger] self.active.opens(key, group) by { assert(!self.charges(key, group)); }
        }
        let group = self.histories.open();
        self.active.enter(key, group);
        self.groups.push(plan(group));
        group
    }
}

/// The rows that a write moves, each with the sign of its quantity.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures takes_and_leaves(out@, removed@, put)))]
pub(super) fn signed_rows<'a, R>(removed: &'a [R], put: Option<&'a R>) -> Vec<(&'a R, i128)> {
    let mut out: Vec<(&'a R, i128)> = Vec::new();
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= removed@.len(), out@.len() == next,
            forall|i: int| 0 <= i < next ==> *(#[trigger] out@[i]).0 == removed@[i] && out@[i].1 == -1,
        decreases removed@.len() - next,
    ))]
    while next < removed.len() {
        out.push((&removed[next], -1));
        next += 1;
    }
    if let Some(row) = put { out.push((row, 1)); }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Unrun.
    #[test]
    fn a_group_has_the_plan_that_was_told_its_number() {
        let mut charges: Charges<&str, (usize, &str), u8> = Charges::new();
        assert_eq!((charges.open("a", |number| (number, "a")), charges.open("b", |number| (number, "b"))), (0, 1));
        assert_eq!((charges.find(&"b"), charges.find(&"c")), (Some(1), None));
        charges.active.end(&"a");
        assert_eq!(charges.open("a", |number| (number, "again")), 2);
        assert_eq!(charges.groups, [(0, "a"), (1, "b"), (2, "again")]);
        assert_eq!(charges.histories.settled(2), Some(0));
    }

    /// Unrun.
    #[test]
    fn a_write_takes_its_removed_rows_away_and_leaves_its_put() {
        assert_eq!(signed_rows(&['a', 'b'], Some(&'c')), [(&'a', -1), (&'b', -1), (&'c', 1)]);
        assert_eq!(signed_rows::<char>(&[], None), []);
        assert_eq!(signed_rows(&['a', 'a'], None), [(&'a', -1), (&'a', -1)]);
        assert_eq!(signed_rows(&[], Some(&'a')), [(&'a', 1)]);
    }
}
