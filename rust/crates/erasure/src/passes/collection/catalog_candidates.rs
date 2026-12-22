//! Candidate subtraction for a catalog sweep. Keep only listed,
//! unaccounted keys that the walk has not protected.

#![allow(unexpected_cfgs)]

use std::collections::BTreeSet;
#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::obeys_cmp, prelude::*, std_specs::{btree::*, cmp::*}};

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn same<K: Ord>(x: K, y: K) -> bool { x.cmp_spec(&y) is Equal }

    pub(super) open spec fn member<K: Ord>(s: Set<K>, key: K) -> bool {
        exists|k: K| #[trigger] s.contains(k) && same(key, k)
    }

    proof fn order<K: Ord>()
        requires obeys_cmp::<K>(),
        ensures
            forall|a: K| #[trigger] same(a, a),
            forall|a: K, b: K| #[trigger] same(a, b) ==> same(b, a),
            forall|a: K, b: K, c: K| #[trigger] same(a, b) && #[trigger] same(b, c) ==> same(a, c),
    {
        reveal(vstd::laws_cmp::obeys_cmp_partial_ord);
        reveal(vstd::laws_cmp::obeys_cmp_ord);
        reveal(vstd::laws_cmp::obeys_partial_cmp_spec_properties);
        reveal(vstd::laws_eq::obeys_eq_spec_properties);
        assert forall|a: K| #[trigger] same(a, a) by {
            assert(a.partial_cmp_spec(&a) == Some(a.cmp_spec(&a)));
        }
    }

    proof fn congruent<K: Ord>(s: Set<K>, a: K, b: K)
        requires obeys_cmp::<K>(), same(a, b),
        ensures member(s, a) == member(s, b),
    {
        order::<K>();
        if member(s, a) {
            let k = choose|k: K| #[trigger] s.contains(k) && same(a, k);
            assert(same(b, k));
        }
        if member(s, b) {
            let k = choose|k: K| #[trigger] s.contains(k) && same(b, k);
            assert(same(a, k));
        }
    }

    proof fn more<K: Ord>(s: Set<K>, key: K, q: K)
        ensures member(s.insert(key), q) == (member(s, q) || same(q, key)),
    {
        assert(s.insert(key).contains(key));
        if member(s.insert(key), q) {
            let k = choose|k: K| #[trigger] s.insert(key).contains(k) && same(q, k);
            if k != key { assert(s.contains(k)); }
        }
        if member(s, q) {
            let k = choose|k: K| #[trigger] s.contains(k) && same(q, k);
            assert(s.insert(key).contains(k));
        }
    }

    proof fn checked<K: Ord>(keys: &BTreeSet<K>, key: &K, result: bool)
        requires obeys_cmp::<K>(), btree_set_inv(keys), btree_set_contains_ensures(keys, key, result),
        ensures result == member(keys@, *key),
    {
        broadcast use vstd::laws_cmp::lemma_ref_obeys_cmp_spec;
        reveal(vstd::laws_cmp::obeys_cmp_ord);
    }

    proof fn include<K: Ord>(before: &BTreeSet<K>, after: &BTreeSet<K>, key: K, result: bool)
        requires
            obeys_cmp::<K>(), btree_set_inv(before),
            btree_set_insert_ensures(before, after, key, result),
        ensures
            btree_set_inv(after), after@.len() <= before@.len() + 1,
            forall|q: K| #[trigger] member(after@, q) == (member(before@, q) || same(q, key)),
    {
        assert forall|q: K| #[trigger] member(after@, q) == (member(before@, q) || same(q, key)) by {
            if result { more(before@, key, q); }
            else if same(q, key) { congruent(before@, q, key); }
        }
    }

    proof fn exclude<K: Ord>(before: &BTreeSet<K>, after: &BTreeSet<K>, key: &K, result: bool)
        requires
            obeys_cmp::<K>(), btree_set_inv(before),
            btree_set_remove_ensures(before, after, key, result),
        ensures
            btree_set_inv(after), after@.len() <= before@.len(),
            forall|q: K| #[trigger] member(after@, q) == (member(before@, q) && !same(q, *key)),
    {
        broadcast use vstd::laws_cmp::lemma_ref_obeys_cmp_spec;
        reveal(vstd::laws_cmp::obeys_cmp_ord);
        order::<K>();
        if result {
            let k = choose|k: K| #[trigger] before@.contains(k) && same(*key, k) && after@ == before@.remove(k);
            assert forall|q: K| #[trigger] member(after@, q) == (member(before@, q) && !same(q, *key)) by {
                if member(after@, q) {
                    let x = choose|x: K| #[trigger] after@.contains(x) && same(q, x);
                    if same(q, *key) { assert(same(x, *key)); assert(same(x, k)); }
                }
                if member(before@, q) && !same(q, *key) {
                    let x = choose|x: K| #[trigger] before@.contains(x) && same(q, x);
                    assert(x != k);
                    assert(after@.contains(x));
                }
            }
        } else {
            assert forall|q: K| #[trigger] member(before@, q) implies !same(q, *key) by {
                if same(q, *key) { congruent(before@, q, *key); }
            }
        }
    }
}

/// A key can be listed repeatedly. Only one representative can survive.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires obeys_cmp::<K>(), btree_set_inv(accounted),
    ensures
        btree_set_inv(&out), out@.len() <= listed@.len(),
        forall|q: K| #[trigger] member(out@, q) == (member(listed@.to_set(), q) && !member(accounted@, q)),
))]
pub(super) fn unaccounted<K: Ord>(mut listed: Vec<K>, accounted: &BTreeSet<K>) -> BTreeSet<K> {
    let mut keys = BTreeSet::new();
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost all = listed@; }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            obeys_cmp::<K>(), btree_set_inv(accounted),
            btree_set_inv(&keys), keys@.len() + listed@.len() <= all.len(),
            forall|q: K| (#[trigger] member(keys@, q) || (member(listed@.to_set(), q) && !member(accounted@, q)))
                == (member(all.to_set(), q) && !member(accounted@, q)),
        decreases listed.len(),
    ))]
    while !listed.is_empty() {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = keys; let ghost old_keys = listed@; }
        let key = listed.pop().unwrap();
        let held = accounted.contains(&key);
        #[cfg(verus_keep_ghost)]
        proof! { checked(accounted, &key, held); }
        if !held {
            let _added = keys.insert(key);
            #[cfg(verus_keep_ghost)]
            proof! { include(&before, &keys, key, _added); }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(old_keys =~= listed@.push(key));
            assert(old_keys.to_set() =~= listed@.to_set().insert(key));
            assert forall|q: K| (#[trigger] member(keys@, q) || (member(listed@.to_set(), q) && !member(accounted@, q)))
                == (member(all.to_set(), q) && !member(accounted@, q)) by {
                assert(member(before@, q) || (member(old_keys.to_set(), q) && !member(accounted@, q))
                    <==> (member(all.to_set(), q) && !member(accounted@, q)));
                more(listed@.to_set(), key, q);
                if same(q, key) { congruent(accounted@, q, key); }
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(listed@.to_set() =~= Set::<K>::empty()); }
    keys
}

/// A failed page walk admits no further probes. False means that even
/// a successful continuation cannot leave a candidate.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires obeys_cmp::<K>(), btree_set_inv(old(keys)),
    ensures
        btree_set_inv(final(keys)), final(keys)@.len() <= old(keys)@.len(),
        match page {
            Err(error) => out == Err(error) && final(keys)@ == Set::<K>::empty(),
            Ok(key) => out == Ok(!final(keys)@.is_empty()) &&
                forall|q: K| #[trigger] member(final(keys)@, q) == (member(old(keys)@, q) && !same(q, *key)),
        },
))]
pub(super) fn protect<K: Ord, E>(keys: &mut BTreeSet<K>, page: Result<&K, E>) -> Result<bool, E> {
    let key = match page {
        Ok(key) => key,
        Err(error) => {
            keys.clear();
            return Err(error);
        }
    };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost before = *keys; }
    let _removed = keys.remove(key);
    #[cfg(verus_keep_ghost)]
    proof! { exclude(&before, keys, key, _removed); }
    Ok(!keys.is_empty())
}
