//! Validate an unordered register with one position per covered root
//! and one exact identity per pending root. Position uniqueness already
//! excludes duplicate covered identities.

#![allow(unexpected_cfgs)]

use super::register::{RegisteredRoot, RootRegister};
use std::collections::BTreeSet;
#[cfg(not(verus_keep_ghost))]
use rtdb_value::big_endian as word;
#[cfg(verus_keep_ghost)]
use crate::head_word as word;
#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_deep_eq}, prelude::*, std_specs::btree::*, view::DeepView};

// Position and all four words of the catalog, without a second digest.
type Identity = (u64, u64, u64, u64, u64);

#[cfg(verus_keep_ghost)]
verus! {
spec fn key(root: RegisteredRoot) -> Identity {
    let d = root.1@;
    (root.0, word::value(d), word::value(d.skip(8)), word::value(d.skip(16)), word::value(d.skip(24)))
}

proof fn reconstruct(root: RegisteredRoot)
    ensures
        key(root).0 == root.0,
        word::bytes(key(root).1) + word::bytes(key(root).2)
            + word::bytes(key(root).3) + word::bytes(key(root).4) == root.1@,
{
    let d = root.1@;
    word::bytes_value(d);
    word::bytes_value(d.skip(8));
    word::bytes_value(d.skip(16));
    word::bytes_value(d.skip(24));
    assert(d.take(8) + d.skip(8).take(8) + d.skip(16).take(8) + d.skip(24).take(8) =~= d);
}

proof fn identity(a: RegisteredRoot, b: RegisteredRoot)
    ensures (key(a) == key(b)) == (a == b),
{
    if key(a) == key(b) {
        reconstruct(a);
        reconstruct(b);
        assert(a.1 =~= b.1);
    }
}

proof fn comparison()
    ensures
        obeys_cmp::<Identity>(), obeys_cmp_deep_eq::<Identity>(),
        obeys_cmp::<u64>(), obeys_cmp_deep_eq::<u64>(),
{
    reveal(obeys_cmp);
    reveal(vstd::laws_cmp::obeys_cmp_partial_ord);
    reveal(vstd::laws_cmp::obeys_cmp_ord);
    reveal(obeys_cmp_deep_eq);
}

spec fn distinct(entries: Seq<RegisteredRoot>, n: int) -> bool {
    forall|i: int, j: int| 0 <= i < j < n ==> entries[i] != entries[j]
}

spec fn indexes(seen: Set<Identity>, entries: Seq<RegisteredRoot>, n: int) -> bool {
    forall|r: RegisteredRoot| #[trigger] seen.contains(key(r)) ==
        (exists|i: int| 0 <= i < n && entries[i] == r)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == key(root)))]
fn words(root: RegisteredRoot) -> Identity {
    let (a, rest) = word::split(&root.1).unwrap();
    let (b, rest) = word::split(rest).unwrap();
    let (c, rest) = word::split(rest).unwrap();
    let (d, _) = word::split(rest).unwrap();
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(root.1@.skip(8).skip(8) =~= root.1@.skip(16));
        assert(root.1@.skip(16).skip(8) =~= root.1@.skip(24));
    }
    (root.0, a, b, c, d)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == distinct(entries@, entries@.len() as int),
        out matches Some(seen) ==> btree_set_inv(&seen)
            && indexes(seen.deep_view(), entries@, entries@.len() as int)
            && seen.deep_view().len() == entries@.len(),
))]
fn pending(entries: &[RegisteredRoot]) -> Option<BTreeSet<Identity>> {
    let mut seen: BTreeSet<Identity> = BTreeSet::new();
    #[cfg(verus_keep_ghost)]
    proof! {
        comparison();
        assert(seen.deep_view() =~= Set::<Identity>::empty());
    }
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= entries@.len(),
            distinct(entries@, i as int),
            btree_set_inv(&seen), obeys_cmp::<Identity>(), obeys_cmp_deep_eq::<Identity>(),
            indexes(seen.deep_view(), entries@, i as int),
            seen.deep_view().len() == i,
        decreases entries@.len() - i,
    ))]
    while i < entries.len() {
        let root = entries[i];
        let packed = words(root);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = seen; }
        let added = seen.insert(packed);
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_btree_set_insert_ensures_if_obeys_cmp_deep_eq(&before, &seen, packed, added);
            assert(packed.deep_view() == key(root));
            assert(before.deep_view().contains(key(root)) ==
                (exists|j: int| 0 <= j < i && entries@[j] == root));
        }
        if !added { return None; }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|r: RegisteredRoot| #[trigger] seen.deep_view().contains(key(r)) ==
                (exists|j: int| 0 <= j <= i && entries@[j] == r) by {
                identity(root, r);
                assert(before.deep_view().contains(key(r)) ==
                    (exists|j: int| 0 <= j < i && entries@[j] == r));
                if r == root { assert(entries@[i as int] == r); }
            }
        }
        i += 1;
    }
    Some(seen)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RootRegister {
    /// A valid covered position can occur only once. Exact catalog
    /// comparisons are necessary only against the pending set.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.consistent(),
        out ==> final(payload)@ == 8 * self.covered@.len() + 40 * self.pending@.len(),
    ))]
    pub(super) fn valid_entries(
        &self,
        #[cfg(verus_keep_ghost)] payload: &mut Ghost<nat>,
    ) -> bool {
        let Some(held) = pending(&self.pending) else { return false; };
        let mut positions = BTreeSet::new();
        #[cfg(verus_keep_ghost)]
        proof! {
            comparison();
            assert(positions.deep_view() =~= Set::<u64>::empty());
        }
        let mut i = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= self.covered@.len(),
                distinct(self.pending@, self.pending@.len() as int),
                indexes(held.deep_view(), self.pending@, self.pending@.len() as int),
                held.deep_view().len() == self.pending@.len(),
                btree_set_inv(&held), obeys_cmp::<Identity>(), obeys_cmp_deep_eq::<Identity>(),
                btree_set_inv(&positions), obeys_cmp::<u64>(), obeys_cmp_deep_eq::<u64>(),
                positions.deep_view().len() == i,
                forall|at: u64| #[trigger] positions.deep_view().contains(at) ==
                    (exists|j: int| 0 <= j < i && self.covered@[j].root.0 == at),
                forall|j: int| 0 <= j < i ==> #[trigger] self.covered@[j].admissible(),
                forall|j: int, k: int| 0 <= j < k < i ==>
                    #[trigger] self.covered@[j].root.0 != #[trigger] self.covered@[k].root.0,
                forall|j: int, k: int| 0 <= j < self.pending@.len() && 0 <= k < i ==>
                    self.pending@[j] != self.covered@[k].root,
            decreases self.covered@.len() - i,
        ))]
        while i < self.covered.len() {
            let record = self.covered[i];
            if !record.valid_entry() { return false; }
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost before = positions; }
            let at = record.root.0;
            let added = positions.insert(at);
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_btree_set_insert_ensures_if_obeys_cmp_deep_eq(&before, &positions, at, added);
                assert(before.deep_view().contains(at) ==
                    (exists|j: int| 0 <= j < i && self.covered@[j].root.0 == at));
            }
            if !added { return false; }
            if !self.pending.is_empty() {
                let packed = words(record.root);
                let duplicate = held.contains(&packed);
                #[cfg(verus_keep_ghost)]
                proof! {
                    lemma_btree_set_contains_ensures_if_obeys_cmp_deep_eq(&held, &packed, duplicate);
                    assert(packed.deep_view() == key(record.root));
                    assert(held.deep_view().contains(key(record.root)) ==
                        (exists|j: int| 0 <= j < self.pending@.len() && self.pending@[j] == record.root));
                }
                if duplicate { return false; }
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|k: u64| #[trigger] positions.deep_view().contains(k) ==
                    (exists|j: int| 0 <= j <= i && self.covered@[j].root.0 == k) by {
                    assert(before.deep_view().contains(k) ==
                        (exists|j: int| 0 <= j < i && self.covered@[j].root.0 == k));
                    if k == at { assert(self.covered@[i as int].root.0 == k); }
                }
            }
            i += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            *payload = Ghost(8 * positions.deep_view().len() + 40 * held.deep_view().len());
        }
        true
    }
}
