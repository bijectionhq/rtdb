//! Sealed-byte read tiers with a dedicated disk writer,
//! peer client port and concrete `ReadTiers` (Pass L §3.3).
//!
//! Dependency direction: `rtdb-unit-store -> rtdb-read-tiers -> rtdb-blob`.
//! Holds no keys, no plaintext and no `UnitOpener`. The feature `peer-server` adds the peer cache's two ends over the
//! member channels of `rtdb-identity`, which an embedded database never links.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod cache_step;
pub mod disk_cache;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod disk_cache_step;
pub mod peer_cache;
#[cfg(feature = "peer-server")]
pub mod peer_server;
pub mod read_tiers;

pub use disk_cache::{DiskCache, DiskCacheStats, DiskCacheTraffic, Geometry, Staged};
pub use peer_cache::{
    MAX_PEER_RANGE_BYTES, PeerBytes, PeerCacheConfig, PeerFetch, PeerTransport,
    ZonePeers,
};
pub use read_tiers::ReadTiers;

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, ops::Range, sync::Arc, time::Duration};

    use async_trait::async_trait;
    use bytes::Bytes;
    use rtdb_blob::{
        error::Result,
        io_region::{IoRegion, ReadContext},
        key::ObjectKey,
        memory::MemoryBlobStore,
        object::sha256,
        read_reservation::ReadReservation,
        store::BlobStore,
    };
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};

    use super::*;

    use rtdb_domain::names::NodeId;

    fn node_id(id: u8) -> NodeId {
        NodeId::new(
            format!("00000000-0000-0000-0000-{id:012x}")
                .parse()
                .unwrap(),
        )
        .unwrap()
    }

    struct StaticPeers(Vec<NodeId>);
    impl ZonePeers for StaticPeers {
        fn peers(&self) -> Vec<NodeId> {
            self.0.clone()
        }
    }

    struct MapTransport {
        objects: HashMap<ObjectKey, Bytes>,
    }
    #[async_trait]
    impl PeerTransport for MapTransport {
        async fn fetch(
            &self,
            _peer: NodeId,
            key: &ObjectKey,
            range: Range<u64>,
        ) -> Result<Option<Bytes>> {
            Ok(self.objects.get(key).and_then(|b| {
                let s = range.start as usize;
                let e = range.end as usize;
                (s <= e && e <= b.len()).then(|| b.slice(s..e))
            }))
        }
        async fn fetch_object(
            &self,
            _peer: NodeId,
            key: &ObjectKey,
            maximum_bytes: usize,
        ) -> Result<Option<Bytes>> {
            Ok(self
                .objects
                .get(key)
                .filter(|bytes| bytes.len() <= maximum_bytes)
                .cloned())
        }
    }

    #[test]
    fn read_tiers_fills_verified_peer_copy_and_rejects_corrupt_peer_copy() {
        let det = DeterministicEffects::new(Seed(2), FaultPlan::empty()).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let dir = tempfile::tempdir().unwrap();
            let memory = MemoryBudget::new(16 << 20);
            let cache =
                DiskCache::open(dir.path(), 4 << 20, Arc::clone(&memory), monotonic).unwrap();
            let ns = ObjectKey::new("ns").unwrap();
            let good_key = ObjectKey::new("unit/good").unwrap();
            let bad_key = ObjectKey::new("unit/bad").unwrap();
            let good_bytes = Bytes::from_static(b"sealed-good-payload");
            let bad_peer_bytes = Bytes::from_static(b"tampered-by-peer!!!");
            let bad_peer_length = bad_peer_bytes.len() as u64;
            let true_bad_bytes = Bytes::from_static(b"authentic sealed payload");

            let mut map = HashMap::new();
            map.insert(ns.join(&good_key).unwrap(), good_bytes.clone());
            map.insert(ns.join(&bad_key).unwrap(), bad_peer_bytes);

            let peer = PeerFetch::new(
                Arc::clone(cache.monotonic()),
                node_id(1),
                Arc::new(StaticPeers(vec![node_id(2)])),
                Arc::new(MapTransport { objects: map }),
                PeerCacheConfig {
                    timeout: Duration::from_secs(1),
                    ..PeerCacheConfig::default()
                },
                Arc::clone(&memory),
            );
            cache.consult_peers(Arc::new(peer)).unwrap();

            let provider = MemoryBlobStore::new("test-ns");
            provider
                .create(&good_key, good_bytes.clone())
                .await
                .unwrap();
            provider
                .create(&bad_key, true_bad_bytes.clone())
                .await
                .unwrap();

            let tiers = ReadTiers::new(Arc::clone(&cache), ns, provider, IoRegion::new(rtdb_effects::system::monotonic()));
            assert!(
                tiers
                    .fill_from_peer(&good_key, good_bytes.len() as u64, &sha256(&good_bytes))
                    .await
            );
            assert_eq!(tiers.local(&good_key).await, Some(good_bytes.clone()));

            assert!(
                !tiers
                    .fill_from_peer(&bad_key, bad_peer_length, &sha256(&true_bad_bytes))
                    .await
            );
            assert_eq!(tiers.local(&bad_key).await, None);

            let res = ReadReservation::funded(
                true_bad_bytes.len(),
                memory.reserve(true_bad_bytes.len()).unwrap(),
                None,
            );
            let fetched = tiers
                .read_reserved_object(&bad_key, res, &ReadContext::foreground())
                .await
                .unwrap();
            assert_eq!(fetched.as_slice(), &true_bad_bytes[..]);

            tiers.forget(&good_key).await;
            assert_eq!(tiers.local(&good_key).await, None);
            cache.close_and_wait().await;
        });
    }

    #[tokio::test]
    async fn reserved_object_consults_the_zone_peer_with_its_exact_byte_budget() {
        let directory = tempfile::tempdir().unwrap();
        let body = Bytes::from_static(b"peer-only sealed bytes");
        let length = body.len();
        let memory = MemoryBudget::new(length * 2);
        let cache = DiskCache::open(
            directory.path(),
            4 << 20,
            Arc::clone(&memory),
            rtdb_effects::system::monotonic(),
        )
        .unwrap();
        let namespace = ObjectKey::new("ns").unwrap();
        let key = ObjectKey::new("unit/peer-only").unwrap();
        cache
            .consult_peers(Arc::new(PeerFetch::new(
                Arc::clone(cache.monotonic()),
                node_id(1),
                Arc::new(StaticPeers(vec![node_id(2)])),
                Arc::new(MapTransport {
                    objects: HashMap::from([(namespace.join(&key).unwrap(), body.clone())]),
                }),
                PeerCacheConfig {
                    max_bytes: length,
                    ..PeerCacheConfig::default()
                },
                Arc::clone(&memory),
            )))
            .unwrap();
        let tiers = ReadTiers::new(
            Arc::clone(&cache),
            namespace,
            MemoryBlobStore::new("empty"),
            IoRegion::new(rtdb_effects::system::monotonic()),
        );
        assert!(tiers.local(&key).await.is_none());
        let reservation = ReadReservation::funded(length, memory.reserve(length).unwrap(), None);
        let read = tiers
            .read_reserved_object(&key, reservation, &ReadContext::foreground())
            .await
            .unwrap();
        assert_eq!(read.as_slice(), body.as_ref());
        assert_eq!(cache.traffic().misses, 0);
        cache.close_and_wait().await;
        assert_eq!(tiers.local(&key).await, Some(body));
        assert_eq!(memory.used_bytes(), length);
        drop(read);
        assert_eq!(memory.used_bytes(), 0);
    }
}
