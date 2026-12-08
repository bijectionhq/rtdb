//! Sealed-byte read tiers: unified admission budget Monitor, disk tier with Active Object writer,
//! peer client port and concrete `ReadTiers` (Pass L §3.3).
//!
//! Dependency direction: `rtdb-unit-store -> rtdb-read-tiers -> rtdb-blob`.
//! Holds no keys, no plaintext, no `UnitOpener`, and no peer TLS server.

pub mod cache;
pub mod disk_cache;
pub mod peer_cache;
pub mod read_tiers;

pub use cache::{CacheBudget, CacheLease, Cached, DecodedPageKey, Family, LiveSlot, ViewKey, live_overhead, view_overhead};
pub use disk_cache::{DiskCache, DiskCacheStats, DiskCacheTraffic, Geometry, Staged};
pub use peer_cache::{
    MAX_PEER_RANGE_BYTES, NodeId, PEER_CACHE_DOMAIN, PeerBytes, PeerCacheConfig, PeerFetch,
    PeerTransport, ZonePeers,
};
pub use read_tiers::ReadTiers;

#[cfg(test)]
mod tests {
    use std::{
        collections::HashMap,
        net::SocketAddr,
        ops::Range,
        sync::Arc,
        time::Duration,
    };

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

    struct DummyView(Arc<rtdb_budget::memory::MemoryReservation>);
    impl Cached for DummyView {}

    #[test]
    fn unified_cache_budget_evicts_idle_views_to_admit_plaintext_charge() {
        let det = DeterministicEffects::new(Seed(1), FaultPlan::empty()).unwrap();
        let budget = CacheBudget::new(1024, Arc::clone(det.effects().monotonic()));
        let key = ObjectKey::new("obj/1").unwrap();
        let charge = budget.reserve_in(budget.memory(), 700).unwrap();
        budget.insert_view(
            0,
            key.clone(),
            ViewKey::new(1, 0),
            Arc::new(DummyView(charge)),
            None,
        );
        assert!(budget.get_view::<DummyView>(0, &key, ViewKey::new(1, 0)).is_some());

        // Plaintext tier charges the exact same Monitor budget, evicting the idle view.
        let pt = budget.charge_plaintext(600).unwrap();
        assert!(budget.get_view::<DummyView>(0, &key, ViewKey::new(1, 0)).is_none());
        drop(pt);
    }

    struct StaticPeers(Vec<(NodeId, SocketAddr)>);
    impl ZonePeers for StaticPeers {
        fn peers(&self) -> Vec<(NodeId, SocketAddr)> {
            self.0.clone()
        }
    }

    struct MapTransport {
        objects: HashMap<ObjectKey, Bytes>,
    }
    #[async_trait]
    impl PeerTransport for MapTransport {
        async fn fetch(&self, _peer: SocketAddr, key: &ObjectKey, range: Range<u64>) -> Result<Option<Bytes>> {
            Ok(self.objects.get(key).and_then(|b| {
                let s = range.start as usize;
                let e = range.end as usize;
                (s <= e && e <= b.len()).then(|| b.slice(s..e))
            }))
        }
        async fn fetch_object(&self, _peer: SocketAddr, key: &ObjectKey) -> Result<Option<Bytes>> {
            Ok(self.objects.get(key).cloned())
        }
    }

    #[test]
    fn read_tiers_fills_verified_peer_copy_and_rejects_corrupt_peer_copy() {
        let det = DeterministicEffects::new(Seed(2), FaultPlan::empty()).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
        let dir = tempfile::tempdir().unwrap();
        let memory = MemoryBudget::new(16 << 20);
        let cache = DiskCache::open(dir.path(), 4 << 20, Arc::clone(&memory), monotonic).unwrap();
        let ns = ObjectKey::new("ns").unwrap();
        let good_key = ObjectKey::new("unit/good").unwrap();
        let bad_key = ObjectKey::new("unit/bad").unwrap();
        let good_bytes = Bytes::from_static(b"sealed-good-payload");
        let bad_peer_bytes = Bytes::from_static(b"tampered-by-peer!!!");
        let true_bad_bytes = Bytes::from_static(b"sealed-real-payload");

        let mut map = HashMap::new();
        map.insert(ns.join(&good_key).unwrap(), good_bytes.clone());
        map.insert(ns.join(&bad_key).unwrap(), bad_peer_bytes);

        let peer = PeerFetch::new(
            NodeId(1),
            Arc::new(StaticPeers(vec![(NodeId(2), "127.0.0.1:3003".parse().unwrap())])),
            Arc::new(MapTransport { objects: map }),
            PeerCacheConfig { timeout: Duration::from_secs(1), ..PeerCacheConfig::default() },
            Arc::clone(&memory),
        );
        cache.consult_peers(Arc::new(peer)).unwrap();

        let provider = MemoryBlobStore::new("test-ns");
        provider.create(&good_key, good_bytes.clone()).await.unwrap();
        provider.create(&bad_key, true_bad_bytes.clone()).await.unwrap();

        let tiers = ReadTiers::new(Arc::clone(&cache), ns, provider, IoRegion::new());
        assert!(tiers.fill_from_peer(&good_key, good_bytes.len() as u64, &sha256(&good_bytes)).await);
        assert_eq!(tiers.local(&good_key), Some(good_bytes.clone()));

        assert!(!tiers.fill_from_peer(&bad_key, true_bad_bytes.len() as u64, &sha256(&true_bad_bytes)).await);
        assert_eq!(tiers.local(&bad_key), None);

        let res = ReadReservation::funded(
            true_bad_bytes.len(),
            memory.reserve(true_bad_bytes.len()).unwrap(),
            None,
        );
        let fetched =
            tiers.read_reserved_object(&bad_key, res, &ReadContext::foreground()).await.unwrap();
        assert_eq!(fetched.as_slice(), &true_bad_bytes[..]);

        tiers.forget(&good_key);
        assert_eq!(tiers.local(&good_key), None);
        cache.close_and_wait().await;
        });
    }
}
