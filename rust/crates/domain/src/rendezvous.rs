// SPDX-License-Identifier: LicenseRef-FSL-1.1-Apache-2.0
//! Generic rendezvous hashing with caller-owned domain separators.

use sha2::{Digest, Sha256};

/// Rendezvous score of `worker` for `key` under a caller-owned `domain`; higher is preferred.
///
/// `SHA-256(be32(len domain) || domain || be32(len key) || key || be32(len worker) || worker)`,
/// over UTF-8 key/worker bytes. Length prefixes keep `("ab", "c")` and `("a", "bc")` distinct,
/// and caller-owned domains isolate unrelated rings without embedding application names.
pub fn score(domain: &[u8], key: &str, worker: &str) -> [u8; 32] {
    let mut hasher = Sha256::new();
    let domain_len = length_prefix(domain);
    hasher.update(domain_len);
    hasher.update(domain);
    for identity in [key, worker] {
        hasher.update(length_prefix(identity.as_bytes()));
        hasher.update(identity.as_bytes());
    }
    hasher.finalize().into()
}

/// Total: every length from 4 GiB up shares one prefix, so a score never fails.
fn length_prefix(bytes: &[u8]) -> [u8; 4] { u32::try_from(bytes.len()).unwrap_or(u32::MAX).to_be_bytes() }

/// Every worker, most preferred first. Ties break on the worker identity so the order is total
/// and deterministic regardless of input order.
pub fn rank<'a, W>(domain: &[u8], key: &str, workers: &'a [W], id: impl Fn(&W) -> &str) -> Vec<&'a W> {
    let mut ranked: Vec<_> = workers.iter().collect();
    ranked.sort_by_cached_key(|worker| {
        (
            std::cmp::Reverse(score(domain, key, id(worker))),
            id(worker).to_owned(),
        )
    });
    ranked
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEST_DOMAIN: &[u8] = b"rtdb.test.rendezvous.v1\0";

    #[test]
    fn domains_and_lengths_keep_scores_distinct() {
        assert_ne!(score(b"rtdb.ring.a\0", "k", "w"), score(b"rtdb.ring.b\0", "k", "w"));
        assert_ne!(score(TEST_DOMAIN, "ab", "c"), score(TEST_DOMAIN, "a", "bc"));
        assert_eq!(score(TEST_DOMAIN, "tenant", "worker-a"), score(TEST_DOMAIN, "tenant", "worker-a"));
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
