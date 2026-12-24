//! The stored row a bound counts at the commit's instant, what it adds, and which group it lies in.
#![allow(unexpected_cfgs)]

use std::collections::BTreeMap;

use crate::model::Value;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::fit::holds;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_value::comparison::{comparison, same};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::{laws_cmp::obeys_cmp, prelude::*, std_specs::btree::*};

/// The one row `active` admits, if any. `None` refuses two: a row's versions never overlap in valid time.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires forall|i: int| 0 <= i < rows@.len() ==> #[trigger] call_requires(active, (&rows@[i],)),
    ensures
        out is None ==> exists|i: int, j: int| 0 <= i < j < rows@.len()
            && #[trigger] call_ensures(active, (&rows@[i],), true) && #[trigger] call_ensures(active, (&rows@[j],), true),
        out == Some(None::<&R>) ==> forall|i: int| 0 <= i < rows@.len() ==> #[trigger] call_ensures(active, (&rows@[i],), false),
        out matches Some(Some(row)) ==> exists|i: int| 0 <= i < rows@.len() && *row == rows@[i]
            && #[trigger] call_ensures(active, (&rows@[i],), true)
            && forall|j: int| 0 <= j < rows@.len() && j != i ==> #[trigger] call_ensures(active, (&rows@[j],), false),
))]
pub(super) fn sole<'a, R, F: Fn(&R) -> bool>(rows: &'a [R], active: &F) -> Option<Option<&'a R>> {
    let mut found: Option<usize> = None;
    let mut i = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            i <= rows.len(),
            forall|i: int| 0 <= i < rows@.len() ==> #[trigger] call_requires(active, (&rows@[i],)),
            found matches Some(at) ==> at < i && call_ensures(active, (&rows@[at as int],), true),
            forall|j: int| 0 <= j < i && found != Some(j as usize) ==> #[trigger] call_ensures(active, (&rows@[j],), false),
        decreases rows.len() - i,
    ))]
    while i < rows.len() {
        if active(&rows[i]) {
            if found.is_some() { return None; }
            found = Some(i);
        }
        i += 1;
    }
    match found {
        Some(at) => Some(Some(&rows[at])),
        None => Some(None),
    }
}

/// What a row adds to a bounded quantity: one where the bound counts rows, or the value of its sum column.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out == if counts { 1int } else { match cell { Some(Value::Int64(value)) => *value as int, _ => 0 } },
))]
pub(super) fn amount(counts: bool, cell: Option<&Value>) -> i128 {
    if counts { return 1; }
    match cell {
        Some(Value::Int64(value)) => i128::from(*value),
        _ => 0,
    }
}

/// The open group of each key.
pub(super) struct Groups<K>(BTreeMap<K, usize>);

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
    impl<K: Ord> Groups<K> {
        /// Every group is below `count` and has one key.
        pub(super) closed spec fn within(self, count: int) -> bool {
            &&& btree_map_inv(&self.0)
            &&& forall|k: K| #[trigger] self.0@.contains_key(k) ==> self.0@[k] < count
            &&& forall|a: K, b: K| #[trigger] self.0@.contains_key(a) && #[trigger] self.0@.contains_key(b)
                && (self.0@[a] == self.0@[b] || same(a, b)) ==> a == b
        }

        pub(super) closed spec fn opens(self, key: K, group: int) -> bool { holds(self.0@, key, group) }

        pub(super) proof fn respects(self, a: K, b: K, group: int)
            requires obeys_cmp::<K>(), self.opens(a, group), same(a, b),
            ensures self.opens(b, group),
        {
            comparison::<K>();
            let stored = choose|k: K| #[trigger] self.0@.contains_key(k) && same(k, a) && self.0@[k] == group;
            assert(same(stored, b));
        }

        /// Rows share a group exactly when their keys compare equal.
        pub(super) proof fn one_group(self, count: int, a: K, b: K, g: int, h: int)
            requires obeys_cmp::<K>(), self.within(count), self.opens(a, g), self.opens(b, h),
            ensures 0 <= g < count, (g == h) == same(a, b),
        {
            comparison::<K>();
            let x = choose|k: K| #[trigger] self.0@.contains_key(k) && same(k, a) && self.0@[k] == g;
            let y = choose|k: K| #[trigger] self.0@.contains_key(k) && same(k, b) && self.0@[k] == h;
            if g == h { assert(same(a, x) && same(x, b)); }
            if same(a, b) { assert(same(x, a) && same(a, b) && same(b, y)); assert(same(x, b)); assert(same(x, y)); }
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<K: Ord> Groups<K> {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires obeys_cmp::<K>(),
        ensures out.within(0), forall|key: K, g: int| !#[trigger] out.opens(key, g),
    ))]
    pub(super) fn new() -> Self { Self(BTreeMap::new()) }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires obeys_cmp::<K>(), exists|count: int| #[trigger] self.within(count),
        ensures
            out matches Some(group) ==> self.opens(*key, group as int),
            out is None ==> forall|g: int| !#[trigger] self.opens(*key, g),
    ))]
    pub(super) fn find(&self, key: &K) -> Option<usize> {
        let found = self.0.get(key);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            comparison::<K>();
            if let Some(group) = found {
                let stored = choose|k: K| #[trigger] self.0@.contains_key(k) && same(*key, k) && self.0@[k] == *group;
                assert(self.0@.contains_key(stored) && same(stored, *key) && self.0@[stored] == *group);
                assert(self.opens(*key, *group as int));
            }
        }
        found.copied()
    }

    /// Opens `group`, newer than any other, for a key without one.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        requires
            obeys_cmp::<K>(), old(self).within(group as int), forall|g: int| !#[trigger] old(self).opens(key, g),
        ensures
            final(self).within(group + 1),
            forall|k: K, g: int| #[trigger] final(self).opens(k, g) == if same(key, k) { g == group } else { old(self).opens(k, g) },
    ))]
    pub(super) fn enter(&mut self, key: K, group: usize) {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost before = *self; let ghost entered = key; }
        self.0.insert(key, group);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            comparison::<K>();
            assert forall|k: K| #[trigger] before.0@.contains_key(k) implies !same(entered, k) by {
                if same(entered, k) { assert(same(k, entered)); assert(before.opens(entered, before.0@[k] as int)); }
            }
            assert(self.0@ == before.0@.insert(entered, group));
            assert(self.within(group + 1)) by {
                assert forall|a: K, b: K| #[trigger] self.0@.contains_key(a) && #[trigger] self.0@.contains_key(b)
                    && (self.0@[a] == self.0@[b] || same(a, b)) implies a == b by {
                    if a != entered { assert(before.0@.contains_key(a)); }
                    if b != entered { assert(before.0@.contains_key(b)); }
                    if same(a, b) { assert(same(b, a)); }
                }
            }
            assert forall|k: K, g: int| #[trigger] self.opens(k, g) == if same(entered, k) { g == group } else { before.opens(k, g) } by {
                if same(entered, k) {
                    assert(self.0@.contains_key(entered) && self.0@[entered] == group);
                    assert forall|stored: K| #[trigger] self.0@.contains_key(stored) && same(stored, k) implies stored == entered by {
                        assert(same(k, entered) || same(entered, k));
                        assert(same(k, stored));
                        assert(same(entered, stored));
                    }
                } else {
                    if before.opens(k, g) {
                        let stored = choose|x: K| #[trigger] before.0@.contains_key(x) && same(x, k) && before.0@[x] == g;
                        assert(self.0@.contains_key(stored) && self.0@[stored] == g);
                    }
                    if self.opens(k, g) {
                        let stored = choose|x: K| #[trigger] self.0@.contains_key(x) && same(x, k) && self.0@[x] == g;
                        assert(stored != entered);
                        assert(before.0@.contains_key(stored) && before.0@[stored] == g);
                    }
                }
            }
        }
    }

    /// Ends the key's group. A later row of the key opens another.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        requires obeys_cmp::<K>(), exists|count: int| #[trigger] old(self).within(count),
        ensures
            forall|count: int| #[trigger] old(self).within(count) ==> final(self).within(count),
            forall|k: K, g: int| #[trigger] final(self).opens(k, g) == (!same(*key, k) && old(self).opens(k, g)),
    ))]
    pub(super) fn end(&mut self, key: &K) {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost before = *self; }
        self.0.remove(key);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            comparison::<K>();
            assert forall|k: K| #[trigger] self.0@.contains_key(k) == (before.0@.contains_key(k) && !same(*key, k)) by {
                if self.0@.contains_key(k) && same(*key, k) {
                    assert(before.0@.contains_key(k));
                    let gone = choose|x: K| #[trigger] before.0@.contains_key(x) && same(*key, x) && self.0@ == before.0@.remove(x);
                    assert(same(k, *key) && same(k, gone));
                }
            }
            assert forall|k: K, g: int| #[trigger] self.opens(k, g) == (!same(*key, k) && before.opens(k, g)) by {
                if self.opens(k, g) {
                    let stored = choose|x: K| #[trigger] self.0@.contains_key(x) && same(x, k) && self.0@[x] == g;
                    assert(before.0@.contains_key(stored) && before.0@[stored] == g);
                    if same(*key, k) { assert(same(k, stored)); assert(same(*key, stored)); }
                }
                if !same(*key, k) && before.opens(k, g) {
                    let stored = choose|x: K| #[trigger] before.0@.contains_key(x) && same(x, k) && before.0@[x] == g;
                    if same(*key, stored) { assert(same(*key, k)); }
                    assert(self.0@.contains_key(stored) && self.0@[stored] == g);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn two_rows_at_one_instant_are_no_evidence() {
        let at = |rows: &[u8]| sole(rows, &|row: &u8| *row > 4).map(|row| row.copied());
        assert_eq!(at(&[]), Some(None));
        assert_eq!(at(&[1, 2]), Some(None));
        assert_eq!(at(&[1, 7, 2]), Some(Some(7)));
        assert_eq!(at(&[7, 1, 8]), None);
    }

    #[test]
    fn a_row_adds_one_or_its_integer_sum() {
        assert_eq!(amount(true, Some(&Value::Int64(9))), 1);
        assert_eq!(amount(false, Some(&Value::Int64(-9))), -9);
        assert_eq!(amount(false, Some(&Value::Null)), 0);
        assert_eq!(amount(false, None), 0);
    }

    #[test]
    fn an_ended_key_opens_another_group() {
        let mut groups = Groups::new();
        groups.enter("a", 0);
        groups.enter("b", 1);
        groups.end(&"a");
        assert_eq!((groups.find(&"a"), groups.find(&"b")), (None, Some(1)));
        groups.enter("a", 2);
        assert_eq!(groups.find(&"a"), Some(2));
    }
}
