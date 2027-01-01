//! Which recorded seal answers for a name whose header is missing: the last one in ledger order.
//!
//! The premise of the contract is that the names have a lawful order.

#![allow(unexpected_cfgs)]

use std::collections::BTreeMap;
#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq}, prelude::*, std_specs::btree::*};

#[cfg(verus_keep_ghost)]
verus! {

broadcast use {
    lemma_btree_map_get_ensures_if_obeys_cmp_concrete_eq,
    lemma_btree_map_insert_ensures_if_obeys_cmp_concrete_eq,
};

/// Names that compare equal are one name, and the index was built under a lawful order.
pub(super) open spec fn sound<K: Ord, V>(index: &BTreeMap<K, V>) -> bool {
    obeys_cmp::<K>() && obeys_cmp_concrete_eq::<K>() && btree_map_inv(index)
}

}

/// The seal that comes later replaces the earlier one of its name and leaves every other name as it was.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures sound(old(index)) ==> sound(final(index)) && final(index)@ == old(index)@.insert(name, seal),
))]
pub(super) fn record_seal<K: Ord, V>(index: &mut BTreeMap<K, V>, name: K, seal: V) {
    index.insert(name, seal);
}
