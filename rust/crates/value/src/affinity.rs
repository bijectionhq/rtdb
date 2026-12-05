// SPDX-License-Identifier: LicenseRef-FSL-1.1-Apache-2.0
//! Rendezvous scores and ordering shared by the cell and peer cache.

use sha2::{Digest, Sha256};

/// Domain separator of the score. The historical `funrun` name is part of the
/// specified bytes; renaming it means regenerating every vector.
const DOMAIN: &[u8] = b"bijection.funrun.affinity.v1\0";

/// Rendezvous score of `worker` for `key`; higher is preferred.
///
/// `SHA-256(DOMAIN || be32(len key) || key || be32(len worker) || worker)`,
/// over UTF-8 bytes. Length prefixes keep `("ab", "c")` and `("a", "bc")`
/// distinct; the result is independent of Rust's `Hash`, request inputs and
/// candidate order.
pub fn score(key: &str, worker: &str) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(DOMAIN);
    for identity in [key, worker] {
        let length = u32::try_from(identity.len()).expect("bounded affinity identity");
        hasher.update(length.to_be_bytes());
        hasher.update(identity.as_bytes());
    }
    hasher.finalize().into()
}

/// Every worker, most preferred first. Ties (never expected) break on the
/// worker identity, so the order is total and deterministic.
pub fn rank<'a, W>(key: &str, workers: &'a [W], id: impl Fn(&W) -> &str) -> Vec<&'a W> {
    let mut ranked: Vec<_> = workers.iter().collect();
    ranked.sort_by_cached_key(|worker| {
        (
            std::cmp::Reverse(score(key, id(worker))),
            id(worker).to_owned(),
        )
    });
    ranked
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn score_matches_shared_vectors() {
        #[derive(serde::Deserialize)]
        struct Vector {
            deployment: String,
            worker: String,
            score: String,
        }
        let vectors: Vec<Vector> =
            serde_json::from_str(include_str!("../tests/fixtures/affinity-vectors.json")).unwrap();
        assert!(!vectors.is_empty());
        for vector in vectors {
            let hex: String = score(&vector.deployment, &vector.worker)
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect();
            assert_eq!(hex, vector.score);
        }
    }

    #[test]
    fn membership_changes_preserve_existing_order() {
        fn ids<'a>(workers: &[&'a str]) -> Vec<&'a str> {
            rank("tenant", workers, |id| *id)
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
