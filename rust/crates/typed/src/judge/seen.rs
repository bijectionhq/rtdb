//! The keys that a batch has met, each once.
#![allow(unexpected_cfgs)]

use std::collections::BTreeSet;

#[cfg(verus_keep_ghost)]
use rtdb_value::comparison::{comparison, same};
#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::obeys_cmp, prelude::*, std_specs::btree::*};

pub(super) struct Seen<K>(BTreeSet<K>);

#[cfg(verus_keep_ghost)]
verus! {

impl<K: Ord> Seen<K> {
    /// The set was built under the order of its keys.
    pub(super) closed spec fn stands(self) -> bool { btree_set_inv(&self.0) }

    /// A key that compares equal to `key` was met.
    pub(super) closed spec fn has(self, key: K) -> bool { exists|k: K| #[trigger] self.0@.contains(k) && same(k, key) }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<K: Ord> Seen<K> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.stands(), forall|key: K| !#[trigger] out.has(key)))]
    pub(super) fn new() -> Self { Self(BTreeSet::new()) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires obeys_cmp::<K>(), self.stands(),
        ensures out == self.has(*key),
    ))]
    pub(super) fn holds(&self, key: &K) -> bool {
        let found = self.0.contains(key);
        #[cfg(verus_keep_ghost)]
        proof! {
            broadcast use vstd::laws_cmp::lemma_ref_obeys_cmp_spec;
            comparison::<K>();
            assert(btree_set_contains_ensures(&self.0, key, found));
            if found {
                let stored = choose|k: K| #[trigger] self.0@.contains(k) && same(*key, k);
                assert(same(stored, *key));
            } else {
                assert forall|k: K| #[trigger] self.0@.contains(k) implies !same(k, *key) by {
                    if same(k, *key) { assert(same(*key, k)); }
                }
            }
        }
        found
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires obeys_cmp::<K>(), old(self).stands(),
        ensures final(self).stands(), forall|k: K| #[trigger] final(self).has(k) == (old(self).has(k) || same(key, k)),
    ))]
    pub(super) fn enter(&mut self, key: K) {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = *self; let ghost entered = key; }
        self.0.insert(key);
        #[cfg(verus_keep_ghost)]
        proof! {
            comparison::<K>();
            assert forall|k: K| #[trigger] self.has(k) == (before.has(k) || same(entered, k)) by {
                if self.has(k) {
                    let stored = choose|x: K| #[trigger] self.0@.contains(x) && same(x, k);
                    assert(before.0@.contains(stored) || stored == entered);
                }
                if before.has(k) {
                    let stored = choose|x: K| #[trigger] before.0@.contains(x) && same(x, k);
                    assert(self.0@.contains(stored));
                }
                if same(entered, k) {
                    if self.0@ == before.0@ && !self.0@.contains(entered) {
                        let stored = choose|x: K| #[trigger] before.0@.contains(x) && same(entered, x);
                        assert(same(stored, entered));
                        assert(self.0@.contains(stored) && same(stored, k));
                    } else {
                        assert(self.0@.contains(entered));
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Unrun.
    #[test]
    fn a_key_is_held_from_its_first_entry_on() {
        let mut seen = Seen::new();
        assert!(!seen.holds(&"a"));
        seen.enter("a");
        seen.enter("a");
        assert!(seen.holds(&"a") && !seen.holds(&"b"));
    }
}
