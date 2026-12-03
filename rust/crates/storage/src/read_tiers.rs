//! The read tiers of a storage domain's immutable objects: the node's disk cache, then the zone peer the object's rank
//! prefers, then the provider. Objects are kept as stored, sealed, so a copy opens only under a key generation that
//! still exists.

use std::sync::Arc;

use bytes::Bytes;

use crate::{ObjectKey, ObjectStore, Result, disk_cache::DiskCache};

/// Passive: reads of a provider's immutable objects through a disk cache and its zone's peers.
pub struct ReadTiers {
    cache: Arc<DiskCache>,
    namespace: ObjectKey,
    cached: Arc<dyn ObjectStore>,
}

impl ReadTiers {
    /// Reads of `provider` through `cache`. Every node and worker reading the same provider names the same
    /// `namespace`, since a peer finds a copy by its cache key.
    pub fn new(cache: Arc<DiskCache>, namespace: ObjectKey, provider: Arc<dyn ObjectStore>) -> Result<Self> {
        let cached = cache.scope(namespace.clone(), provider)?;
        Ok(Self { cache, namespace, cached })
    }

    /// The provider seen through the disk cache, which keeps what it reads.
    pub(crate) fn store(&self) -> &Arc<dyn ObjectStore> { &self.cached }

    fn cache_key(&self, key: &ObjectKey) -> Result<ObjectKey> { ObjectKey::new(format!("{}/{key}", self.namespace)) }

    /// The whole of `key` as this node's cache holds it, unverified.
    pub(crate) fn local(&self, key: &ObjectKey) -> Option<Bytes> {
        let bytes = self.cache.cached_object(&self.cache_key(key).ok()?)?;
        Some(Bytes::copy_from_slice(bytes.as_slice()))
    }

    /// The whole of `key` as stored, from the zone peer its rank prefers, unverified.
    pub(crate) async fn peer(&self, key: &ObjectKey) -> Option<Bytes> {
        self.cache.peer_object(&self.cache_key(key).ok()?).await
    }

    /// Keeps `bytes`, the whole of `key` as stored, once its caller has verified them.
    pub(crate) fn keep(&self, key: &ObjectKey, bytes: &Bytes) {
        if let Ok(cache_key) = self.cache_key(key) { self.cache.keep_object(&cache_key, bytes); }
    }

    /// Drops this node's copy of `key`, best-effort: a copy that outlives its object is only bytes no read names.
    pub(crate) fn forget(&self, key: &ObjectKey) {
        if let Err(error) = self.cache_key(key).and_then(|cache_key| self.cache.invalidate(&cache_key)) {
            tracing::debug!(%key, %error, "The disk cache kept its copy of a removed or mismatched object");
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{net::SocketAddr, ops::Range, path::Path, sync::atomic::{AtomicUsize, Ordering}, time::{Duration, Instant}};

    use async_trait::async_trait;
    use rtdb_crypt::{KeyService as _, LocalKeyService};
    use rtdb_types::{MemoryBudget, kernel::{Incarnation, KeyName}};

    use super::*;
    use crate::{
        Error, MemoryStore, StoredObject,
        disk_cache::Geometry,
        object_store::sha256,
        peer_cache::{NodeId, PeerCacheConfig, PeerConnector, PeerFetch, PeerStream, PeerTransport, StreamTransport, ZonePeers, serve_peer_connection},
        sealing::{unit_keys::{UNIT_KEY_LEASE, UnitKeys}, unit_store::UnitStore},
    };

    const GENERATION: KeyName = KeyName { domain: Incarnation([6; 32]), generation: 1 };

    /// A provider that counts its requests for objects other than unit keys, heads included.
    #[derive(Default)]
    struct Provider { inner: MemoryStore, reads: AtomicUsize }

    impl Provider {
        fn reads(&self) -> usize { self.reads.load(Ordering::SeqCst) }
    }

    #[async_trait]
    impl ObjectStore for Provider {
        fn permits_shared_read_cache(&self) -> bool { true }
        async fn head(&self, key: &ObjectKey) -> Result<StoredObject> {
            if !key.as_str().starts_with("unit-keys/") { self.reads.fetch_add(1, Ordering::SeqCst); }
            self.inner.head(key).await
        }
        async fn get(&self, key: &ObjectKey) -> Result<Bytes> {
            if !key.as_str().starts_with("unit-keys/") { self.reads.fetch_add(1, Ordering::SeqCst); }
            self.inner.get(key).await
        }
        async fn get_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<Bytes> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            self.inner.get_range(key, range).await
        }
        async fn put(&self, key: &ObjectKey, bytes: Bytes) -> Result<()> { self.inner.put(key, bytes).await }
        async fn put_file(&self, key: &ObjectKey, path: &Path) -> Result<()> { self.inner.put_file(key, path).await }
        async fn list(&self, directory: Option<&ObjectKey>) -> Result<Vec<StoredObject>> { self.inner.list(directory).await }
        async fn delete(&self, key: &ObjectKey) -> Result<()> { self.inner.delete(key).await }
    }

    struct Zone(Vec<(NodeId, SocketAddr)>);
    impl ZonePeers for Zone {
        fn peers(&self) -> Vec<(NodeId, SocketAddr)> { self.0.clone() }
    }

    /// Dials one in-process peer serving its disk cache over the wire protocol.
    struct InProcess(Arc<DiskCache>);
    #[async_trait]
    impl PeerConnector for InProcess {
        async fn connect(&self, _peer: SocketAddr) -> Result<Box<dyn PeerStream>> {
            let (client, mut server) = tokio::io::duplex(1 << 20);
            let cache = Arc::clone(&self.0);
            tokio::spawn(async move { serve_peer_connection(&mut server, &cache).await });
            Ok(Box::new(client))
        }
    }

    /// A peer that answers every range with flipped bytes of the stored object.
    struct Corrupting(Bytes);
    #[async_trait]
    impl PeerTransport for Corrupting {
        async fn fetch(&self, _peer: SocketAddr, _key: &ObjectKey, range: Range<u64>) -> Result<Option<Bytes>> {
            Ok(Some(self.0[range.start as usize..range.end as usize].iter().map(|byte| !byte).collect()))
        }
        async fn fetch_object(&self, _peer: SocketAddr, _key: &ObjectKey) -> Result<Option<Bytes>> {
            Ok(Some(self.0.iter().map(|byte| !byte).collect()))
        }
    }

    /// One node or worker of the zone: its disk cache, and the domain's units read through it.
    struct Node { _directory: tempfile::TempDir, cache: Arc<DiskCache>, tiers: Arc<ReadTiers>, units: UnitStore }

    struct Domain { provider: Arc<Provider>, service: Arc<LocalKeyService>, clock: Arc<parking_lot::Mutex<Duration>>, memory: Arc<MemoryBudget> }

    impl Domain {
        async fn new() -> Self {
            let service = Arc::new(LocalKeyService::default());
            service.create(GENERATION).await.unwrap();
            let domain = Self {
                provider: Arc::new(Provider::default()), service, clock: Arc::default(), memory: MemoryBudget::new(64 << 20),
            };
            domain.node().await.units.keys().create(GENERATION).await.unwrap();
            domain
        }

        async fn node(&self) -> Node {
            let directory = tempfile::tempdir().unwrap();
            let geometry = Geometry { block_bytes: 256, extent_bytes: 1024 };
            let cache = DiskCache::open_with(directory.path(), 8 << 20, Arc::clone(&self.memory), geometry).unwrap();
            let (start, clock) = (Instant::now(), Arc::clone(&self.clock));
            let keys = UnitKeys::new(self.provider.clone(), self.service.clone(), Arc::clone(&self.memory))
                .with_clock(Arc::new(move || start + *clock.lock()));
            let provider: Arc<dyn ObjectStore> = self.provider.clone();
            let tiers = Arc::new(ReadTiers::new(Arc::clone(&cache), ObjectKey::new("domain/test").unwrap(), Arc::clone(&provider)).unwrap());
            let units = UnitStore::new(provider, Arc::new(keys)).with_read_tiers(Arc::clone(&tiers));
            Node { _directory: directory, cache, tiers, units }
        }

        /// A catalog page written under the domain's generation, and the digest its parent records for it.
        async fn page(&self, node: &Node) -> (ObjectKey, Bytes, [u8; 32]) {
            let key = ObjectKey::new("catalog/aa/0000000000000001").unwrap();
            let body: Bytes = (0..3000u32).map(|byte| byte as u8).collect();
            node.units.sealing(GENERATION).put(&key, body.clone()).await.unwrap();
            let digest = sha256(&body);
            (key, body, digest)
        }

        fn consult(&self, node: &Node, transport: Arc<dyn PeerTransport>) {
            let zone = Zone(vec![(NodeId(1), "10.0.0.1:3003".parse().unwrap()), (NodeId(2), "10.0.0.2:3003".parse().unwrap())]);
            let config = PeerCacheConfig { timeout: Duration::from_millis(50), ..PeerCacheConfig::default() };
            node.cache.consult_peers(Arc::new(PeerFetch::new(NodeId(1), Arc::new(zone), transport, config, Arc::clone(&self.memory)))).unwrap();
        }
    }

    #[tokio::test]
    async fn a_second_read_of_a_data_file_is_served_by_the_local_cache_and_a_delete_drops_the_copy() {
        let domain = Domain::new().await;
        let node = domain.node().await;
        let key = ObjectKey::new("~objects/a/0").unwrap();
        let body: Bytes = (0..5000u32).map(|byte| byte as u8).collect();
        node.units.sealing(GENERATION).put(&key, body.clone()).await.unwrap();

        assert_eq!(node.units.get(&key).await.unwrap(), body);
        let first = domain.provider.reads();
        assert_eq!(node.units.get(&key).await.unwrap(), body);
        assert_eq!(&node.units.get_range(&key, 4000..4100).await.unwrap()[..], &body[4000..4100]);
        assert_eq!(domain.provider.reads(), first, "the cache serves the second read");
        assert!(node.tiers.local(&key).is_some_and(|sealed| sealed != body), "the copy is kept sealed");

        node.units.delete(&key).await.unwrap();
        assert!(node.tiers.local(&key).is_none(), "removing the object drops its copy");
    }

    #[tokio::test]
    async fn a_cold_node_reads_a_page_from_a_warm_peer() {
        let domain = Domain::new().await;
        let warm = domain.node().await;
        let (key, body, digest) = domain.page(&warm).await;
        assert_eq!(warm.units.get_expecting(&key, &digest).await.unwrap(), body);
        warm.cache.wait_for_writes().await;

        let cold = domain.node().await;
        domain.consult(&cold, Arc::new(StreamTransport::new(Arc::new(InProcess(Arc::clone(&warm.cache))))));
        let before = domain.provider.reads();
        assert_eq!(cold.units.get_expecting(&key, &digest).await.unwrap(), body);
        assert_eq!(domain.provider.reads(), before, "the peer served the object with no provider request, not even a head");
        assert!(cold.tiers.local(&key).is_some(), "the verified copy is kept");
    }

    /// A data file written under the domain's generation, its plaintext, and the digest its catalog entry records for
    /// its stored bytes.
    async fn data_file(domain: &Domain, node: &Node) -> (ObjectKey, Bytes, [u8; 32]) {
        let key = ObjectKey::new("~objects/aa/0000000000000002").unwrap();
        let body: Bytes = (0..6000u32).map(|byte| (byte * 7) as u8).collect();
        let stored = node.units.sealing(GENERATION).put_unit(&key, body.clone()).await.unwrap();
        assert_eq!(stored.sha256, sha256(&domain.provider.inner.get(&key).await.unwrap()));
        (key, body, stored.sha256)
    }

    #[tokio::test]
    async fn a_cold_node_reads_a_whole_data_file_from_a_warm_peer_with_no_provider_request() {
        let domain = Domain::new().await;
        let warm = domain.node().await;
        let (key, body, sealed) = data_file(&domain, &warm).await;
        assert_eq!(warm.units.get_expecting_sealed(&key, &sealed).await.unwrap(), body);
        warm.cache.wait_for_writes().await;

        let cold = domain.node().await;
        domain.consult(&cold, Arc::new(StreamTransport::new(Arc::new(InProcess(Arc::clone(&warm.cache))))));
        let before = domain.provider.reads();
        assert_eq!(cold.units.get_expecting_sealed(&key, &sealed).await.unwrap(), body);
        assert_eq!(domain.provider.reads(), before, "a peer hit makes no provider request");
        assert_eq!(cold.tiers.local(&key).map(|copy| sha256(&copy)), Some(sealed), "the verified copy is kept as stored");
    }

    #[tokio::test]
    async fn a_corrupt_peer_copy_of_a_data_file_is_discarded_and_the_file_read_from_the_provider() {
        let domain = Domain::new().await;
        let node = domain.node().await;
        let (key, body, sealed) = data_file(&domain, &node).await;
        let stored = domain.provider.inner.get(&key).await.unwrap();
        domain.consult(&node, Arc::new(Corrupting(stored.clone())));

        let before = domain.provider.reads();
        assert_eq!(node.units.get_expecting_sealed(&key, &sealed).await.unwrap(), body);
        assert!(domain.provider.reads() > before, "the provider served the file");
        assert_eq!(node.tiers.local(&key), Some(stored), "only the provider's copy is kept");

        let refused = node.units.get_expecting_sealed(&key, &[0; 32]).await.unwrap_err();
        assert!(matches!(refused, Error::CorruptUnit { .. }), "{refused:?}");
        assert_eq!(node.tiers.local(&key), None, "a copy that does not match the catalog digest is dropped");
    }

    #[tokio::test]
    async fn a_corrupt_peer_copy_is_discarded_and_the_page_read_from_the_provider() {
        let domain = Domain::new().await;
        let node = domain.node().await;
        let (key, body, digest) = domain.page(&node).await;
        let stored = domain.provider.inner.get(&key).await.unwrap();
        domain.consult(&node, Arc::new(Corrupting(stored.clone())));

        let before = domain.provider.reads();
        assert_eq!(node.units.get_expecting(&key, &digest).await.unwrap(), body);
        assert!(domain.provider.reads() > before, "the provider served the object");
        assert_eq!(node.tiers.local(&key), Some(stored), "only the provider's copy is kept");

        let refused = node.units.get_expecting(&key, &[0; 32]).await.unwrap_err();
        assert!(matches!(refused, Error::CorruptUnit { .. }), "{refused:?}");
    }

    #[tokio::test]
    async fn a_registry_read_never_touches_the_cache() {
        let domain = Domain::new().await;
        let node = domain.node().await;
        let key = ObjectKey::new("roots/aa/0000000000000001").unwrap();
        node.units.put(&key, Bytes::from_static(b"registered")).await.unwrap();

        let before = domain.provider.reads();
        for _ in 0..2 { assert_eq!(&node.units.get(&key).await.unwrap()[..], b"registered"); }
        assert_eq!(domain.provider.reads(), before + 2, "each read goes to the provider");
        assert!(node.tiers.local(&key).is_none());
        assert_eq!(node.cache.stats().used_bytes, 0);
    }

    #[tokio::test]
    async fn a_destroyed_generations_cached_copy_does_not_open() {
        let domain = Domain::new().await;
        let node = domain.node().await;
        let (key, body, digest) = domain.page(&node).await;
        assert_eq!(node.units.get_expecting(&key, &digest).await.unwrap(), body);
        assert!(node.tiers.local(&key).is_some());

        domain.service.destroy(&crate::reclaim::test_grants::condemn(GENERATION)).await.unwrap();
        *domain.clock.lock() = UNIT_KEY_LEASE;
        let erased = node.units.get_expecting(&key, &digest).await.unwrap_err();
        assert!(matches!(erased, Error::UnitErased { generation: 1, .. }), "{erased:?}");
        assert!(matches!(node.units.get(&key).await.unwrap_err(), Error::UnitErased { .. }));
    }
}
