// SPDX-License-Identifier: LicenseRef-FSL-1.1-Apache-2.0
//! Generic rendezvous hashing with caller-owned domain separators.

#[allow(clippy::indexing_slicing, reason = "The shared prefix bounds both byte slices.")]
#[path = "rendezvous_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod rendezvous_step;

use std::cmp::Ordering;

use rendezvous_step::Relation;
use sha2::{Digest, Sha256};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod prefix;
use prefix::length_prefix;

/// Rendezvous score of `worker` for `key` under a caller-owned `domain`; higher is preferred.
///
/// `SHA-256(be32(len domain) || domain || be32(len key) || key || be32(len worker) || worker)`,
/// over UTF-8 key/worker bytes. Length prefixes keep `("ab", "c")` and `("a", "bc")` distinct,
/// and caller-owned domains isolate unrelated rings without embedding application names.
pub fn score(domain: &[u8], key: &str, worker: &str) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(length_prefix(domain.len()));
    hasher.update(domain);
    hasher.update(length_prefix(key.len()));
    hasher.update(key.as_bytes());
    hasher.update(length_prefix(worker.len()));
    hasher.update(worker.as_bytes());
    hasher.finalize().into()
}

#[derive(Eq, PartialEq)]
struct Preference {
    score: [u8; 32],
    worker: String,
}

impl Ord for Preference {
    fn cmp(&self, other: &Self) -> Ordering {
        match rendezvous_step::preference(&self.score, &other.score, self.worker.as_bytes(), other.worker.as_bytes()) {
            Relation::Before => Ordering::Less,
            Relation::Equal => Ordering::Equal,
            Relation::After => Ordering::Greater,
        }
    }
}

impl PartialOrd for Preference {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Every worker, most preferred first. Ties break on the worker identity so the order is total
/// and deterministic regardless of input order.
pub fn rank<'a, W>(domain: &[u8], key: &str, workers: &'a [W], id: impl Fn(&W) -> &str) -> Vec<&'a W> {
    let mut ranked: Vec<_> = workers.iter().collect();
    ranked.sort_by_cached_key(|worker| Preference {
        score: score(domain, key, id(worker)),
        worker: id(worker).to_owned(),
    });
    ranked
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEST_DOMAIN: &[u8] = b"rtdb.test.rendezvous.v1\0";

    #[test]
    fn length_words_saturate_without_wrapping_and_count_utf8_bytes() {
        assert_eq!(length_prefix(0), [0; 4]);
        assert_eq!(length_prefix(0x1234_5678), [0x12, 0x34, 0x56, 0x78]);
        assert_eq!(length_prefix(u32::MAX as usize - 1), [255, 255, 255, 254]);
        assert_eq!(length_prefix(u32::MAX as usize), [255; 4]);
        if let Some(too_long) = (u32::MAX as usize).checked_add(1) {
            assert_eq!(length_prefix(too_long), [255; 4]);
        }
        let expected: [u8; 32] = Sha256::digest(b"\0\0\0\x01d\0\0\0\x02\xc3\xa9\0\0\0\x03abc").into();
        assert_eq!(score(b"d", "é", "abc"), expected);
    }

    #[test]
    fn domains_and_lengths_keep_scores_distinct() {
        assert_ne!(score(b"rtdb.ring.a\0", "k", "w"), score(b"rtdb.ring.b\0", "k", "w"));
        assert_ne!(score(TEST_DOMAIN, "ab", "c"), score(TEST_DOMAIN, "a", "bc"));
        assert_eq!(score(TEST_DOMAIN, "tenant", "worker-a"), score(TEST_DOMAIN, "tenant", "worker-a"));
    }

    #[test]
    fn cached_preferences_reverse_only_the_score() {
        let key = |score, worker: &str| Preference { score: [score; 32], worker: worker.to_owned() };
        assert!(key(9, "z") < key(8, "a"));
        assert!(key(8, "a") < key(8, "ab"));
        assert!(key(8, "ab") < key(8, "é"));
        assert!(key(8, "a") == key(8, "a"));
        let keys = [key(8, ""), key(8, "a"), key(8, "a\0"), key(8, "é"), key(9, "a"), key(8, "a")];
        for a in &keys {
            for b in &keys {
                assert_eq!(a.cmp(b) == Ordering::Equal, a == b);
                assert_eq!(a.partial_cmp(b), Some(b.cmp(a).reverse()));
            }
        }
    }

    #[test]
    fn membership_changes_preserve_existing_order() {
        fn ids<'a>(workers: &[&'a str]) -> Vec<&'a str> {
            rank(TEST_DOMAIN, "tenant", workers, |id| *id)
                .into_iter()
                .copied()
                .collect()
        }
        let original = ids(&["a", "b", "c"]);
        assert_eq!(original, ids(&["c", "a", "b"]));
        let expanded = ids(&["d", "c", "b", "a"]);
        assert_eq!(
            original,
            expanded
                .into_iter()
                .filter(|id| *id != "d")
                .collect::<Vec<_>>()
        );
        assert_eq!(
            ids(&["a", "c"]),
            original
                .into_iter()
                .filter(|id| *id != "b")
                .collect::<Vec<_>>()
        );
    }
}
