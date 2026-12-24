//! The two ordered maps of a ranked window, as `window.rs` uses them.
//!
//! The Verus area `ranked_window` replaces this file with a specification of the same functions. So the proof takes from
//! production that these maps insert, remove and find as an ordered map does, that scores and keys have a strict total
//! order, and that a clone equals its original. The entries of one window rank in one direction.

use std::collections::BTreeMap;

pub(super) use super::ranked_plan::RefillReason;
pub(super) use super::top_k::{RankedKey, TopKOrder};

/// A row beside the bytes that it was admitted with.
pub(super) type Entries<S, K, R> = BTreeMap<RankedKey<S, K>, (R, u64)>;
/// The score of each key that has an entry.
pub(super) type Places<S, K> = BTreeMap<K, S>;

pub(super) fn no_entries<S: Ord, K: Ord, R>() -> Entries<S, K, R> { BTreeMap::new() }

pub(super) fn no_places<S, K: Ord>() -> Places<S, K> { BTreeMap::new() }

pub(super) fn precedes<S: Ord, K: Ord>(left: &RankedKey<S, K>, right: &RankedKey<S, K>) -> bool { left < right }

pub(super) fn len<S: Ord, K: Ord, R>(entries: &Entries<S, K, R>) -> usize { entries.len() }

pub(super) fn last<S: Ord, K: Ord, R>(entries: &Entries<S, K, R>) -> Option<&RankedKey<S, K>> {
    entries.last_key_value().map(|(rank, _)| rank)
}

pub(super) fn put<S: Ord, K: Ord, R>(entries: &mut Entries<S, K, R>, rank: RankedKey<S, K>, row: R, bytes: u64) {
    entries.insert(rank, (row, bytes));
}

/// The bytes of the entry that left.
pub(super) fn take<S: Ord, K: Ord, R>(entries: &mut Entries<S, K, R>, rank: &RankedKey<S, K>) -> Option<u64> {
    entries.remove(rank).map(|(_, bytes)| bytes)
}

pub(super) fn take_last<S: Ord, K: Ord, R>(entries: &mut Entries<S, K, R>) -> Option<(RankedKey<S, K>, u64)> {
    entries.pop_last().map(|(rank, (_, bytes))| (rank, bytes))
}

/// The score of `key`, where it has an entry.
pub(super) fn score<'a, S, K: Ord>(places: &'a Places<S, K>, key: &K) -> Option<&'a S> { places.get(key) }

pub(super) fn note<S: Clone, K: Ord + Clone>(places: &mut Places<S, K>, rank: &RankedKey<S, K>) {
    places.insert(rank.key.clone(), rank.score.clone());
}

pub(super) fn forget<S, K: Ord>(places: &mut Places<S, K>, rank: &RankedKey<S, K>) { places.remove(&rank.key); }

/// Forgets the place of `key`, and says what it was.
pub(super) fn recall<S, K: Ord + Clone>(places: &mut Places<S, K>, order: TopKOrder, key: &K) -> Option<RankedKey<S, K>> {
    places.remove(key).map(|score| RankedKey::new(order, score, key.clone()))
}
