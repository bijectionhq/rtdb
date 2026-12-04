//! The read tiers of a storage domain's immutable objects: the node's disk cache, then the zone peer the object's rank
//! prefers, then the provider. Objects are kept as stored, sealed, so a copy opens only under a key generation that
//! still exists.

use std::sync::Arc;

use bytes::Bytes;

use tokio::io::AsyncWriteExt;

use crate::{Error, ObjectKey, ObjectStore, Result, disk_cache::DiskCache, peer_cache::MAX_PEER_RANGE_BYTES};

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

    /// Whether this node's cache holds every byte of `key`.
    pub(crate) fn holds(&self, key: &ObjectKey) -> bool {
        self.cache_key(key).is_ok_and(|cache_key| self.cache.holds_object(&cache_key))
    }

    /// Fills this node's cache with the whole of `key`, `length` bytes as stored, from the zone peer its rank prefers.
    /// The ranges, at most [`MAX_PEER_RANGE_BYTES`] each and one in memory at a time, are hashed as they arrive and
    /// staged in the cache's directory, within its capacity; the object is kept only once all of it hashes to
    /// `sha256`. Any range the peer does not answer abandons the fill, leaving the whole object to the provider.
    /// Answers whether the object was kept.
    pub(crate) async fn fill_from_peer(&self, key: &ObjectKey, length: u64, sha256: &[u8; 32]) -> bool {
        match self.try_fill_from_peer(key, length, sha256).await {
            Ok(kept) => kept,
            Err(error) => {
                tracing::debug!(%key, %error, "A peer fill failed; reading the provider");
                false
            }
        }
    }

    async fn try_fill_from_peer(&self, key: &ObjectKey, length: u64, sha256: &[u8; 32]) -> Result<bool> {
        if !self.cache.consults_peers() { return Ok(false); }
        let cache_key = self.cache_key(key)?;
        let Some(staged) = self.cache.stage(length)? else { return Ok(false) };
        let mut file = tokio::fs::File::from_std(staged.reopen()?);
        let mut digest = ring::digest::Context::new(&ring::digest::SHA256);
        let mut at = 0;
        while at < length {
            let end = length.min(at + MAX_PEER_RANGE_BYTES as u64);
            let Some(chunk) = self.cache.peer_range(&cache_key, at..end).await else { return Ok(false) };
            digest.update(&chunk.bytes);
            file.write_all(&chunk.bytes).await.map_err(|error| Error::io(staged.path(), error))?;
            at = end;
        }
        file.flush().await.map_err(|error| Error::io(staged.path(), error))?;
        if digest.finish().as_ref() != sha256 {
            tracing::warn!(%key, "A zone peer's copy does not match its catalog digest; reading the provider");
            return Ok(false);
        }
        self.cache.warm(&cache_key, staged.path()).await?;
        Ok(true)
    }

    /// The first `length` bytes of `key` as stored, from the zone peer its rank prefers, unverified.
    pub(crate) async fn peer_prefix(&self, key: &ObjectKey, length: u64) -> Option<Bytes> {
        self.cache.peer_range(&self.cache_key(key).ok()?, 0..length).await.map(|chunk| chunk.bytes)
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
    use std::{net::SocketAddr, ops::Range, path::Path, sync::atomic::{AtomicUsize, Ordering}, time::Duration};

    use async_trait::async_trait;
    use rtdb_columnar::page_layout::ObjectForm;
    use rtdb_types::MemoryBudget;

    use super::*;
    use crate::ReservedReads;
    use crate::memory_store::MemoryStore;
    use crate::{Error, ObjectRead, StoredObject,
        disk_cache::Geometry,
        ExpectedObject,
        object_store::sha256,
        peer_cache::MAX_PEER_RANGE_BYTES,
        peer_cache::{NodeId, PeerCacheConfig, PeerConnector, PeerFetch, PeerStream, PeerTransport, StreamTransport, ZonePeers, serve_peer_connection},
        sealing::{keyrings::UnitKeyrings, unit::UnitHeader, unit_store::UnitStore},
        test_keyrings::ManualClock,
    };

    const LINEAGE: rtdb_types::kernel::LineageId = rtdb_types::kernel::LineageId([6; 16]);

    /// A provider that counts its requests, heads included.
    #[derive(Default)]
    struct Provider { inner: MemoryStore, reads: AtomicUsize }

    impl Provider {
        fn reads(&self) -> usize { self.reads.load(Ordering::SeqCst) }
    }

    #[async_trait]
    impl ObjectStore for Provider {
        fn reserved_reads(&self) -> &dyn ReservedReads { self }
        fn into_reserved_reads(self: std::sync::Arc<Self>) -> std::sync::Arc<dyn ReservedReads> { self }
        async fn head(&self, key: &ObjectKey) -> Result<StoredObject> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            self.inner.head(key).await
        }
        async fn prefetch_sealed(&self, key: &ObjectKey, expected: &ExpectedObject) -> Result<()> { self.inner.prefetch_sealed(key, expected).await }
        async fn read_object(&self, key: &ObjectKey, read: ObjectRead<'_>) -> Result<Bytes> {
            match read {
                ObjectRead::Fresh => self.read_object(key, ObjectRead::Whole).await,
                ObjectRead::FreshExact(length) => crate::object_store::read_fresh_exact(self, key, length).await,
                read => {
                    self.reads.fetch_add(1, Ordering::SeqCst);
                    self.inner.read_object(key, read).await
                }
            }
        }
        async fn write(&self, key: &ObjectKey, bytes: Bytes, precondition: crate::Precondition)
        -> Result<Option<rtdb_types::PhysicalObjectPublication>> { self.inner.write(key, bytes, precondition).await }
        async fn put_file(&self, key: &ObjectKey, path: &Path) -> Result<()> { self.inner.put_file(key, path).await }
        async fn put_unit(&self, name: &crate::UnitName, _form: rtdb_columnar::page_layout::ObjectForm, bytes: Bytes) -> crate::Result<crate::StoredUnit> { crate::raw_unit::put(self, name, bytes).await }
        async fn put_unit_file(&self, name: &crate::UnitName, _form: rtdb_columnar::page_layout::ObjectForm, source: &std::path::Path) -> crate::Result<crate::StoredUnit> { crate::raw_unit::put_file(self, name, source).await }
        async fn list(&self, directory: Option<&ObjectKey>) -> Result<Vec<StoredObject>> { self.inner.list(directory).await }
        async fn delete(&self, key: &ObjectKey) -> Result<()> { self.inner.delete(key).await }
    }

    impl ReservedReads for Provider {
        fn permits_shared_read_cache(&self) -> bool { true }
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

    struct Domain { provider: Arc<Provider>, keys: Arc<UnitKeyrings>, clock: Arc<ManualClock>, memory: Arc<MemoryBudget> }

    impl Domain {
        async fn new() -> Self {
            let clock = Arc::new(ManualClock::default());
            let keys = crate::test_keyrings::memory_keyrings(clock.clone()).await.unwrap();
            Self { provider: Arc::new(Provider::default()), keys, clock, memory: MemoryBudget::new(1 << 30) }
        }

        async fn node(&self) -> Node {
            let directory = tempfile::tempdir().unwrap();
            let cache = DiskCache::open_with(directory.path(), 256 << 20, Arc::clone(&self.memory), Geometry::default(), &rtdb_metrics::ProcessClock).unwrap();
            let provider: Arc<dyn ObjectStore> = self.provider.clone();
            let tiers = Arc::new(ReadTiers::new(Arc::clone(&cache), ObjectKey::new("domain/test").unwrap(), Arc::clone(&provider)).unwrap());
            let units = UnitStore::new(provider, Arc::clone(&self.keys)).with_read_tiers(Arc::clone(&tiers));
            Node { _directory: directory, cache, tiers, units }
        }

        /// A catalog page written under a publication keyring, and the digest its parent records for it.
        async fn page(&self, node: &Node) -> (ObjectKey, Bytes, [u8; 32]) {
            let key = ObjectKey::new("catalog/aa/0000000000000001").unwrap();
            let body: Bytes = (0..3000u32).map(|byte| byte as u8).collect();
            node.units.untagged_publication(LINEAGE).put_unit(&crate::UnitName::new(key.clone()).unwrap(), ObjectForm::Opaque, body.clone()).await.unwrap();
            let digest = sha256(&body);
            (key, body, digest)
        }

        fn consult(&self, node: &Node, transport: Arc<dyn PeerTransport>) {
            let config = PeerCacheConfig { timeout: Duration::from_secs(5), ..PeerCacheConfig::default() };
            self.consult_within(node, transport, config, Arc::clone(&self.memory));
        }

        /// Lets `node` ask its one zone peer through `transport`, charging what is in flight to `memory`.
        fn consult_within(&self, node: &Node, transport: Arc<dyn PeerTransport>, config: PeerCacheConfig, memory: Arc<MemoryBudget>) {
            let zone = Zone(vec![(NodeId(1), "10.0.0.1:3003".parse().unwrap()), (NodeId(2), "10.0.0.2:3003".parse().unwrap())]);
            node.cache.consult_peers(Arc::new(PeerFetch::new(NodeId(1), Arc::new(zone), transport, config, memory))).unwrap();
        }
    }

    #[tokio::test]
    async fn a_second_read_of_a_data_file_is_served_by_the_local_cache_and_a_delete_drops_the_copy() {
        let domain = Domain::new().await;
        let node = domain.node().await;
        let key = ObjectKey::new("~objects/a/0").unwrap();
        let body: Bytes = (0..5000u32).map(|byte| byte as u8).collect();
        node.units.untagged_publication(LINEAGE).put_unit(&crate::UnitName::new(key.clone()).unwrap(), ObjectForm::Opaque, body.clone()).await.unwrap();

        assert_eq!(node.units.read_object(&key, ObjectRead::Whole).await.unwrap(), body);
        let first = domain.provider.reads();
        assert_eq!(node.units.read_object(&key, ObjectRead::Whole).await.unwrap(), body);
        assert_eq!(&node.units.read_object(&key, ObjectRead::Range(4000..4100)).await.unwrap()[..], &body[4000..4100]);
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
        assert_eq!(warm.units.read_object(&key, ObjectRead::Expecting(&digest)).await.unwrap(), body);
        warm.cache.wait_for_writes().await;

        let cold = domain.node().await;
        domain.consult(&cold, Arc::new(StreamTransport::new(Arc::new(InProcess(Arc::clone(&warm.cache))))));
        let before = domain.provider.reads();
        assert_eq!(cold.units.read_object(&key, ObjectRead::Expecting(&digest)).await.unwrap(), body);
        assert_eq!(domain.provider.reads(), before, "the peer served the object with no provider request, not even a head");
        assert!(cold.tiers.local(&key).is_some(), "the verified copy is kept");
    }

    /// A data file of `length` bytes written under the domain's generation, its plaintext, and what its catalog entry
    /// records: the digest of its stored bytes and its length.
    async fn data_file(domain: &Domain, node: &Node, length: u32) -> (ObjectKey, Bytes, ExpectedObject) {
        let key = ObjectKey::new("~objects/aa/0000000000000002").unwrap();
        let body: Bytes = (0..length).map(|byte| (byte * 7) as u8).collect();
        let stored = node.units.untagged_publication(LINEAGE).put_unit(&crate::UnitName::new(key.clone()).unwrap(), ObjectForm::Opaque, body.clone()).await.unwrap();
        let at_rest = domain.provider.inner.read_object(&key, ObjectRead::Whole).await.unwrap();
        let header = UnitHeader::parse(&key, &at_rest).unwrap();
        assert_eq!((stored.sha256, header.sealed_length()), (sha256(&at_rest), at_rest.len() as u64));
        (key, body, ExpectedObject { sha256: stored.sha256, length: Some(stored.length) })
    }

    #[tokio::test]
    async fn a_cold_node_reads_a_whole_data_file_from_a_warm_peer_with_no_provider_request() {
        let domain = Domain::new().await;
        let warm = domain.node().await;
        let (key, body, sealed) = data_file(&domain, &warm, 6000).await;
        assert_eq!(warm.units.read_object(&key, ObjectRead::Sealed(&sealed)).await.unwrap(), body);
        warm.cache.wait_for_writes().await;

        let cold = domain.node().await;
        domain.consult(&cold, Arc::new(StreamTransport::new(Arc::new(InProcess(Arc::clone(&warm.cache))))));
        let before = domain.provider.reads();
        assert_eq!(cold.units.read_object(&key, ObjectRead::Sealed(&sealed)).await.unwrap(), body);
        assert_eq!(domain.provider.reads(), before, "a peer hit makes no provider request");
        assert_eq!(cold.tiers.local(&key).map(|copy| sha256(&copy)), Some(sealed.sha256), "the verified copy is kept as stored");
    }

    #[tokio::test]
    async fn a_corrupt_peer_copy_of_a_data_file_is_discarded_and_the_file_read_from_the_provider() {
        let domain = Domain::new().await;
        let node = domain.node().await;
        let (key, body, sealed) = data_file(&domain, &node, 6000).await;
        let stored = domain.provider.inner.read_object(&key, ObjectRead::Whole).await.unwrap();
        domain.consult(&node, Arc::new(Corrupting(stored.clone())));

        let before = domain.provider.reads();
        assert_eq!(node.units.read_object(&key, ObjectRead::Sealed(&sealed)).await.unwrap(), body);
        assert!(domain.provider.reads() > before, "the provider served the file");
        assert_eq!(node.tiers.local(&key), Some(stored), "only the provider's copy is kept");

        let refused = node.units.read_object(&key, ObjectRead::Sealed(&ExpectedObject { sha256: [0; 32], ..sealed })).await.unwrap_err();
        assert!(matches!(refused, Error::CorruptUnit { .. }), "{refused:?}");
        assert_eq!(node.tiers.local(&key), None, "a copy that does not match the catalog digest is dropped");
    }

    #[tokio::test]
    async fn a_twenty_mebibyte_data_file_comes_from_a_warm_peer_one_range_at_a_time_with_no_provider_request() {
        let domain = Domain::new().await;
        let warm = domain.node().await;
        let (key, body, sealed) = data_file(&domain, &warm, 20 << 20).await;
        assert!(body.len() > MAX_PEER_RANGE_BYTES * 2);
        assert_eq!(warm.units.read_object(&key, ObjectRead::Sealed(&sealed)).await.unwrap(), body);
        warm.cache.wait_for_writes().await;

        let cold = domain.node().await;
        // One range in flight, and a budget that holds one range and nothing more.
        let config = PeerCacheConfig { timeout: Duration::from_secs(5), max_requests: 1, max_bytes: MAX_PEER_RANGE_BYTES };
        let transport = Arc::new(StreamTransport::new(Arc::new(InProcess(Arc::clone(&warm.cache)))));
        domain.consult_within(&cold, transport, config, MemoryBudget::new(MAX_PEER_RANGE_BYTES + (1 << 20)));
        let before = domain.provider.reads();
        assert_eq!(cold.units.read_object(&key, ObjectRead::Sealed(&sealed)).await.unwrap(), body);
        assert_eq!(domain.provider.reads(), before, "every range came from the peer");
        assert!(cold.tiers.holds(&key), "the verified object is kept whole");
    }

    #[tokio::test]
    async fn a_derived_file_comes_from_a_warm_peer_and_its_ranges_are_read_with_no_provider_request() {
        let domain = Domain::new().await;
        let warm = domain.node().await;
        let (key, body, sealed) = data_file(&domain, &warm, 12 << 20).await;
        assert_eq!(warm.units.read_object(&key, ObjectRead::Sealed(&sealed)).await.unwrap(), body);
        warm.cache.wait_for_writes().await;

        let cold = domain.node().await;
        domain.consult(&cold, Arc::new(StreamTransport::new(Arc::new(InProcess(Arc::clone(&warm.cache))))));
        let before = domain.provider.reads();
        cold.units.prefetch_sealed(&key, &sealed).await.unwrap();
        assert_eq!(cold.units.read_object(&key, ObjectRead::Range(9 << 20..(9 << 20) + 4096)).await.unwrap(), body.slice(9 << 20..(9 << 20) + 4096));
        assert_eq!(domain.provider.reads(), before, "the derived file came whole from the peer");
    }

    #[tokio::test]
    async fn a_large_data_file_whose_peer_copy_is_corrupt_is_read_whole_from_the_provider() {
        let domain = Domain::new().await;
        let node = domain.node().await;
        let (key, body, sealed) = data_file(&domain, &node, 20 << 20).await;
        let stored = domain.provider.inner.read_object(&key, ObjectRead::Whole).await.unwrap();
        domain.consult(&node, Arc::new(Corrupting(stored.clone())));

        node.units.prefetch_sealed(&key, &sealed).await.unwrap();
        assert!(!node.tiers.holds(&key), "a fill that does not match is never kept");
        let before = domain.provider.reads();
        assert_eq!(node.units.read_object(&key, ObjectRead::Sealed(&sealed)).await.unwrap(), body);
        assert!(domain.provider.reads() > before);
        assert_eq!(node.tiers.local(&key), Some(stored));
    }

    #[tokio::test]
    async fn a_corrupt_peer_copy_is_discarded_and_the_page_read_from_the_provider() {
        let domain = Domain::new().await;
        let node = domain.node().await;
        let (key, body, digest) = domain.page(&node).await;
        let stored = domain.provider.inner.read_object(&key, ObjectRead::Whole).await.unwrap();
        domain.consult(&node, Arc::new(Corrupting(stored.clone())));

        let before = domain.provider.reads();
        assert_eq!(node.units.read_object(&key, ObjectRead::Expecting(&digest)).await.unwrap(), body);
        assert!(domain.provider.reads() > before, "the provider served the object");
        assert_eq!(node.tiers.local(&key), Some(stored), "only the provider's copy is kept");

        let refused = node.units.read_object(&key, ObjectRead::Expecting(&[0; 32])).await.unwrap_err();
        assert!(matches!(refused, Error::CorruptUnit { .. }), "{refused:?}");
    }

    #[tokio::test]
    async fn a_registry_read_never_touches_the_cache() {
        let domain = Domain::new().await;
        let node = domain.node().await;
        let key = ObjectKey::new("roots/aa/0000000000000001").unwrap();
        node.units.put(&key, Bytes::from_static(b"registered")).await.unwrap();

        let before = domain.provider.reads();
        for _ in 0..2 { assert_eq!(&node.units.read_object(&key, ObjectRead::Whole).await.unwrap()[..], b"registered"); }
        assert_eq!(domain.provider.reads(), before + 2, "each read goes to the provider");
        assert!(node.tiers.local(&key).is_none());
        assert_eq!(node.cache.stats().used_bytes, 0);
    }

    #[tokio::test]
    async fn a_punctured_objects_cached_copy_does_not_open() {
        let domain = Domain::new().await;
        let node = domain.node().await;
        let (key, body, digest) = domain.page(&node).await;
        assert_eq!(node.units.read_object(&key, ObjectRead::Expecting(&digest)).await.unwrap(), body);
        assert!(node.tiers.local(&key).is_some());

        let seal = UnitHeader::parse(&key, &domain.provider.inner.read_object(&key, ObjectRead::Whole).await.unwrap()).unwrap().seal;
        domain.keys.puncture_object(&key, seal).await.unwrap();
        domain.clock.advance(keyhome::L_KEY);
        let erased = node.units.read_object(&key, ObjectRead::Expecting(&digest)).await.unwrap_err();
        assert!(matches!(erased, Error::KeyPunctured { .. }), "{erased:?}");
        assert!(matches!(node.units.read_object(&key, ObjectRead::Whole).await.unwrap_err(), Error::KeyPunctured { .. }));
    }
}
