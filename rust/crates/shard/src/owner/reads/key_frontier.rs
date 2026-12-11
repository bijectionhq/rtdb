//! The bounded merge of owner key frontiers that a primary-key page of a placed table reads at one pinned cut (SHARD-v2 R57 §3,
//! ix-paging).
//!
//! A storage-key range of a placed table can lie at several owners: a place split into cells, or a range naming no one place.
//! Each owner seeks its own bounded window of the range at its root under the read's [`PinnedCut`](crate::PinnedCut): at most
//! `wanted` keys in the range's direction, and whether the range ended before that ([`OwnerKeys::exhausted`]).
//!
//! - **A merge never outruns an owner.** An owner that stopped early vouches only for the keys up to the last one it returned,
//!   its frontier. The merged prefix ends at the least frontier of the owners that stopped early (the greatest in a reverse
//!   range), so no key of a trailing owner can sort before a key the page already returned.
//! - **Progress.** The owner whose frontier bounds the merge returned `wanted` distinct keys at or before it, so the certified
//!   prefix holds at least `wanted` keys whenever any owner stopped early, and the page always advances.
//! - **One key, every holder.** A key several owners hold (copies an adoption made, or versions on both sides of a move) is one
//!   key of the page, read from each owner that returned it; the caller keeps the versions each owner owned at the cut.
//! - **Bounded.** The work is the owners of the range times one page's window, never a walk of an owner's range.

use std::{cmp::Ordering, collections::{BTreeMap, BTreeSet}, num::NonZeroUsize};

use rtdb_format::log_record::shard::ShardId;
use rtdb_value::error::{Anomaly, Result};

/// One owner's bounded window of a storage-key range at the pinned cut: its keys in the range's direction.
pub struct OwnerKeys {
    pub shard: ShardId,
    pub keys: Vec<Vec<u8>>,
    /// Whether the owner holds no key of the range after its last one at the cut.
    pub exhausted: bool,
}

/// The certified prefix of the owners' merged windows, in the range's direction, at most `wanted` keys.
#[derive(Debug, PartialEq, Eq)]
pub struct MergedKeys {
    /// Each key, with every owner whose window returned it.
    pub keys: Vec<(Vec<u8>, BTreeSet<ShardId>)>,
    /// Whether every owner's range ended and the prefix holds all of their keys.
    pub exhausted: bool,
}

/// Merges `windows`, one per owner of a range, read at one pinned cut, into the prefix every owner vouches for: the keys at or
/// before the least frontier of the owners that stopped early, in the range's direction, cut at `wanted`. An owner that stopped
/// early with no key vouches for nothing, and is refused `rtdb.read/row-page-unbounded`.
pub fn merge_key_frontiers(windows: Vec<OwnerKeys>, reverse: bool, wanted: NonZeroUsize) -> Result<MergedKeys> {
    let order = |left: &[u8], right: &[u8]| if reverse { right.cmp(left) } else { left.cmp(right) };
    let mut bound: Option<Vec<u8>> = None;
    for window in windows.iter().filter(|window| !window.exhausted) {
        let frontier = window.keys.last().ok_or_else(blind_owner)?;
        if bound.as_deref().is_none_or(|bound| order(frontier.as_slice(), bound) == Ordering::Less) {
            bound = Some(frontier.clone());
        }
    }
    let mut merged: BTreeMap<Vec<u8>, BTreeSet<ShardId>> = BTreeMap::new();
    for window in windows {
        for key in window.keys {
            if bound.as_deref().is_none_or(|bound| order(key.as_slice(), bound) != Ordering::Greater) {
                merged.entry(key).or_default().insert(window.shard);
            }
        }
    }
    let total = merged.len();
    let mut keys: Vec<_> = merged.into_iter().collect();
    if reverse { keys.reverse(); }
    keys.truncate(wanted.get());
    Ok(MergedKeys { exhausted: bound.is_none() && keys.len() == total, keys })
}

fn blind_owner() -> Anomaly {
    Anomaly::from_code(rtdb_value::errors::ROW_PAGE_UNBOUNDED, "An owner's primary key window stopped before it returned a key")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn owner(shard: u32, keys: &[&[u8]], exhausted: bool) -> OwnerKeys {
        OwnerKeys { shard: ShardId(shard), keys: keys.iter().map(|key| key.to_vec()).collect(), exhausted }
    }

    fn keys_of(merged: &MergedKeys) -> Vec<Vec<u8>> { merged.keys.iter().map(|(key, _)| key.clone()).collect() }

    fn wanted(count: usize) -> NonZeroUsize { NonZeroUsize::new(count).unwrap() }

    #[test]
    fn the_merge_ends_at_the_least_frontier_of_an_owner_that_stopped_early() {
        let merged = merge_key_frontiers(vec![
            owner(0, &[b"a", b"c", b"e"], false),
            owner(1, &[b"b", b"d"], true),
            owner(2, &[b"b2", b"f", b"g"], false),
        ], false, wanted(3)).unwrap();
        assert_eq!(keys_of(&merged), vec![b"a".to_vec(), b"b".to_vec(), b"b2".to_vec()]);
        assert!(!merged.exhausted);
        let bounded = merge_key_frontiers(vec![owner(0, &[b"a", b"c", b"e"], false), owner(1, &[b"b", b"f"], true)], false, wanted(5)).unwrap();
        assert_eq!(keys_of(&bounded), vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec(), b"e".to_vec()], "f lies past owner 0's frontier");
        assert!(!bounded.exhausted);
    }

    #[test]
    fn a_reverse_range_bounds_at_the_greatest_frontier() {
        let merged = merge_key_frontiers(vec![owner(0, &[b"z", b"x"], false), owner(1, &[b"y", b"w"], false)], true, wanted(4)).unwrap();
        assert_eq!(keys_of(&merged), vec![b"z".to_vec(), b"y".to_vec(), b"x".to_vec()], "w lies past owner 0's frontier x");
    }

    #[test]
    fn a_key_two_owners_hold_is_one_key_read_from_both() {
        let merged = merge_key_frontiers(vec![owner(0, &[b"a", b"b"], true), owner(3, &[b"b"], true)], false, wanted(2)).unwrap();
        assert_eq!(merged.keys, vec![
            (b"a".to_vec(), BTreeSet::from([ShardId(0)])),
            (b"b".to_vec(), BTreeSet::from([ShardId(0), ShardId(3)])),
        ]);
        assert!(merged.exhausted);
    }

    #[test]
    fn exhausted_owners_merge_completely_up_to_the_window() {
        let merged = merge_key_frontiers(vec![owner(0, &[b"a", b"c"], true), owner(1, &[b"b"], true)], false, wanted(2)).unwrap();
        assert_eq!(keys_of(&merged), vec![b"a".to_vec(), b"b".to_vec()]);
        assert!(!merged.exhausted, "c remains for the next page");
        let single = merge_key_frontiers(vec![owner(0, &[b"a", b"b"], false)], false, wanted(2)).unwrap();
        assert_eq!(keys_of(&single), vec![b"a".to_vec(), b"b".to_vec()], "one owner's window is its own page");
    }

    #[test]
    fn an_owner_that_stopped_early_with_no_key_vouches_for_nothing() {
        let refused = merge_key_frontiers(vec![owner(0, &[], false), owner(1, &[b"a"], true)], false, wanted(1)).unwrap_err();
        assert_eq!(refused.code, rtdb_value::errors::ROW_PAGE_UNBOUNDED);
    }
}
