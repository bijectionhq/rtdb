//! Which receipts are shown again once the erases of a table are known.

use std::collections::BTreeMap;

use vstd::{prelude::*, std_specs::btree::*};

use crate::{
    byte_order_keys::arrays_are_ordered, closed_bounds::{ClosedDependencies, called, closed_below, given, given_to, steady, told},
    dependency_step::{Dependency, closes}, join_step::{at, sound},
};

verus! {

broadcast use lemma_btree_map_get_ensures_if_obeys_cmp_concrete_eq;

/// Whether a receipt recorded at `version` that names `row` is closed.
fn is_closed(closed: &ClosedDependencies, row: [u8; 32], version: u64) -> (out: bool)
    requires sound(&closed.named),
    ensures out == (at(closed.named@, row) matches Some(below) && version < below),
{
    let below = match closed.named.get(&row) { Some(below) => Some(*below), None => None };
    closes(Dependency::Named, false, version, below, false)
}

/// CLOSED-BOUNDS-1: whichever erase of the table it is, a receipt that is older than it and names its row or the table is closed.
fn no_receipt_outlives_an_erase<K: Ord, V, D: Fn(&K) -> [u8; 32], F: Fn(&K, &V) -> Option<u64>>(
    closed: &mut ClosedDependencies, table: [u8; 32], erases: &BTreeMap<K, V>, digest: D, bound: F, row: [u8; 32], version: u64,
    Ghost(erased): Ghost<K>, Ghost(below): Ghost<u64>,
) -> (out: bool)
    requires
        steady(digest, bound), btree_map_inv(&old(closed).named), sound(erases),
        erases@.contains_key(erased), told(bound, erased, erases@[erased]) == Some(below), version < below,
        row == called(digest, erased) || row == table,
    ensures out,
{
    proof { arrays_are_ordered::<32>(); }
    closed.close(table, erases, digest, bound);
    proof {
        let _ = closed_below(closed.named@, table, below);
        assert(closed_below(closed.named@, row, below));
    }
    is_closed(closed, row, version)
}

/// CLOSED-BOUNDS-2: a receipt that names neither an erased row nor the table is shown as before.
fn an_answer_that_no_erase_reached_stands<K: Ord, V, D: Fn(&K) -> [u8; 32], F: Fn(&K, &V) -> Option<u64>>(
    closed: &mut ClosedDependencies, table: [u8; 32], erases: &BTreeMap<K, V>, digest: D, bound: F, row: [u8; 32], version: u64,
) -> (out: bool)
    requires
        steady(digest, bound), btree_map_inv(&old(closed).named), sound(erases),
        at(old(closed).named@, row) is None, row != table,
        forall|below: u64| !#[trigger] given_to(erases@, digest, bound, row, below),
    ensures !out,
{
    proof { arrays_are_ordered::<32>(); }
    closed.close(table, erases, digest, bound);
    proof { let _ = at(closed.named@, row); }
    is_closed(closed, row, version)
}

/// CLOSED-BOUNDS-3: the bound of a table is that of one of its erases, so a receipt after the last of them stands.
fn a_receipt_after_the_last_erase_stands<K: Ord, V, D: Fn(&K) -> [u8; 32], F: Fn(&K, &V) -> Option<u64>>(
    closed: &mut ClosedDependencies, table: [u8; 32], erases: &BTreeMap<K, V>, digest: D, bound: F, version: u64,
) -> (out: bool)
    requires
        steady(digest, bound), btree_map_inv(&old(closed).named), sound(erases), at(old(closed).named@, table) is None,
        forall|below: u64| #[trigger] given(erases@, bound, below) ==> below <= version,
        forall|below: u64| !#[trigger] given_to(erases@, digest, bound, table, below),
    ensures !out,
{
    proof { arrays_are_ordered::<32>(); }
    closed.close(table, erases, digest, bound);
    proof { let _ = at(closed.named@, table); }
    is_closed(closed, table, version)
}

}
