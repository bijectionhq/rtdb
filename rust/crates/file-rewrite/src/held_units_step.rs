//! Fold missed units into a bounded sample and count each affected row once.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use std::collections::BTreeSet;

#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq}, prelude::*, std_specs::btree::*};

/// All the findings of one read attempt.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Misses<K> {
    pub(super) rows: u64,
    pub(super) closed: BTreeSet<K>,
    pub(super) sample: BTreeSet<K>,
}

#[cfg(verus_keep_ghost)]
verus! {
broadcast use lemma_btree_set_insert_ensures_if_obeys_cmp_concrete_eq;

pub(super) open spec fn empty_attempt<K: Ord>(misses: &Misses<K>) -> bool {
    &&& misses.rows == 0
    &&& btree_set_inv(&misses.closed)
    &&& misses.closed@ == Set::empty()
    &&& btree_set_inv(&misses.sample)
    &&& misses.sample@ == Set::empty()
}

pub open spec fn sampled(count: usize, limit: usize) -> bool { count < limit }

pub open spec fn destination(closes: bool, count: usize, limit: usize) -> Option<bool> {
    if closes { Some(true) } else if sampled(count, limit) { Some(false) } else { None }
}

pub open spec fn affected(previous: bool, missing: bool) -> bool { previous || missing }

pub open spec fn counted(rows: u64, missed: bool) -> int {
    if missed { rows + 1 } else { rows as int }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires obeys_cmp::<K>(),
    ensures empty_attempt(&out),
))]
pub(super) fn fresh<K: Ord>() -> Misses<K> {
    Misses { rows: 0, closed: BTreeSet::new(), sample: BTreeSet::new() }
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    requires obeys_cmp::<K>(),
    ensures empty_attempt(final(misses)),
))]
pub(super) fn reset_misses<K: Ord>(misses: &mut Misses<K>) {
    *misses = fresh();
}

/// The sample limit never excludes a closed unit.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        obeys_cmp::<K>(), obeys_cmp_concrete_eq::<K>(),
        btree_set_inv(&old(misses).closed), btree_set_inv(&old(misses).sample),
    ensures
        btree_set_inv(&final(misses).closed), btree_set_inv(&final(misses).sample),
        final(misses).rows == old(misses).rows,
        final(misses).closed@ == if closes { old(misses).closed@.insert(unit) } else { old(misses).closed@ },
        final(misses).sample@ == if !closes && old(misses).sample@.len() < limit {
            old(misses).sample@.insert(unit)
        } else { old(misses).sample@ },
))]
pub(super) fn record_miss<K: Ord>(misses: &mut Misses<K>, unit: K, closes: bool, limit: usize) {
    match keep_closed(closes, misses.sample.len(), limit) {
        Some(true) => { misses.closed.insert(unit); }
        Some(false) => { misses.sample.insert(unit); }
        None => {}
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !empty,
))]
pub(crate) fn has_evidence(empty: bool) -> bool {
    !empty
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> sampled(count, limit),
))]
pub(crate) fn sample_open(count: usize, limit: usize) -> bool {
    count < limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == destination(closes, count, limit),
))]
pub(crate) fn keep_closed(closes: bool, count: usize, limit: usize) -> Option<bool> {
    if closes { Some(true) }
    else if sample_open(count, limit) { Some(false) }
    else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> affected(previous, missing),
))]
pub(crate) fn row_missed(previous: bool, missing: bool) -> bool {
    previous || missing
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if missed { 1u64 } else { 0u64 },
))]
pub(crate) fn row_charge(missed: bool) -> u64 {
    if missed { 1 } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires counted(rows, missed) <= u64::MAX,
    ensures out == counted(rows, missed),
))]
pub(crate) fn finish_row(rows: u64, missed: bool) -> u64 {
    rows + row_charge(missed)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match answer { Ok(units) => Some(units), Err(_) => None },
))]
pub(crate) fn readable_units<T, E>(answer: Result<T, E>) -> Option<T> {
    match answer { Ok(units) => Some(units), Err(_) => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (rows > 0),
))]
pub(crate) fn has_misses(rows: u64) -> bool {
    rows != 0
}
