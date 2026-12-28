//! The position of each key of a list whose keys are distinct.
#![allow(unexpected_cfgs)]

use std::collections::BTreeMap;
#[cfg(verus_keep_ghost)]
use rtdb_scalar::comparison::{comparison, same};
#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::obeys_cmp, prelude::*, std_specs::btree::*};

#[cfg(verus_keep_ghost)]
verus! {
    pub(crate) open spec fn distinct<K: Ord>(keys: Seq<K>) -> bool {
        forall|i: int, j: int| 0 <= i < j < keys.len() ==> !same(#[trigger] keys[i], #[trigger] keys[j])
    }

    pub(crate) open spec fn holds<K: Ord>(index: Map<K, usize>, key: K, at: int) -> bool {
        exists|k: K| #[trigger] index.contains_key(k) && same(k, key) && index[k] == at
    }

    /// The map is the inverse of the list, so it holds no other key.
    pub(crate) open spec fn indexes<K: Ord>(keys: Seq<K>, index: Map<K, usize>) -> bool {
        &&& forall|k: K| #[trigger] index.contains_key(k) ==> index[k] < keys.len() && same(k, keys[index[k] as int])
        &&& forall|i: int| 0 <= i < keys.len() ==> holds(index, #[trigger] keys[i], i)
    }
}

/// Locate each key. A repeated key has no single position, so the list is refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires obeys_cmp::<K>(),
    ensures
        out.is_some() == distinct(keys@),
        out matches Some(index) ==> btree_map_inv(&index) && indexes(keys@, index@),
))]
pub(crate) fn index<K: Ord>(keys: Vec<K>) -> Option<BTreeMap<K, usize>> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost all = keys@; }
    #[cfg(verus_keep_ghost)]
    proof! { comparison::<K>(); }
    let mut rest = keys;
    let mut index = BTreeMap::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            obeys_cmp::<K>(), btree_map_inv(&index),
            all == keys@, rest@.len() <= all.len(), rest@ == all.take(rest@.len() as int),
            forall|k: K| #[trigger] index@.contains_key(k) ==>
                rest@.len() <= index@[k] < all.len() && same(k, all[index@[k] as int]),
            forall|i: int| rest@.len() <= i < all.len() ==> holds(index@, #[trigger] all[i], i),
            forall|i: int, j: int| rest@.len() <= i < j < all.len() ==> !same(#[trigger] all[i], #[trigger] all[j]),
        ensures rest@.len() == 0,
        decreases rest@.len(),
    ))]
    loop {
        let Some(key) = rest.pop() else { break };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost k = key; let ghost before = index@; let ghost at = rest@.len() as int; }
        #[cfg(verus_keep_ghost)]
        proof! { assert(all[at] == k); comparison::<K>(); }
        if index.insert(key, rest.len()).is_some() {
            #[cfg(verus_keep_ghost)]
            proof! {
                let stored = choose|stored: K| #[trigger] before.contains_key(stored) && same(k, stored);
                assert(same(all[at], all[before[stored] as int]));
            }
            return None;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(!before.contains_key(k)) by { assert(same(k, k)); }
            assert forall|i: int| at <= i < all.len() implies holds(index@, #[trigger] all[i], i) by {
                if i == at { assert(index@.contains_key(k) && same(k, all[at])); }
                else {
                    assert(holds(before, all[i], i));
                    let stored = choose|stored: K| #[trigger] before.contains_key(stored) && same(stored, all[i]) && before[stored] == i;
                    assert(index@.contains_key(stored) && index@[stored] == i);
                }
            }
            assert forall|j: int| at < j < all.len() implies !same(all[at], #[trigger] all[j]) by {
                assert(holds(before, all[j], j));
                let stored = choose|stored: K| #[trigger] before.contains_key(stored) && same(stored, all[j]) && before[stored] == j;
                if same(all[at], all[j]) { assert(same(all[j], stored)); assert(same(k, stored)); }
            }
        }
    }
    Some(index)
}
