use std::{ops::Range, sync::atomic::{AtomicUsize, Ordering}, time::Duration};

use async_trait::async_trait;
use rtdb_storage_encoding::page_layout::FIXED;
use rtdb_budget::memory::MemoryBudget;

use std::sync::Arc;
use bytes::Bytes;
use rtdb_blob::{
    BlobMeta, BlobRetirement, BlobStore, CreateOutcome, ListContinuation, ListPage, NamespaceId, OpenedProvider,
    ReadContext, ReplaceOutcome, RetirementHandle, StagePayload, Tag, UploadToken, memory::MemoryBlobStore,
};
use rtdb_unit_contract::{StorageRoot, error::{Error, Result}, key::ObjectKey};
use rtdb_read_tiers::{DiskCache, Geometry};
use rtdb_domain::names::NodeId;
use rtdb_unit_store::retirement::ObjectRetirement;
use rtdb_store::{ObjectRead, ExpectedObject, sha256};
use rtdb_read_tiers::peer_cache::{MAX_PEER_RANGE_BYTES, PeerCacheConfig, PeerFetch, PeerTransport, ZonePeers};
use rtdb_keys::memory::ManualLeaseClock;
use rtdb_unit_store::unit_store::{PlaintextTier, UnitStore};
use rtdb_keys::keyrings::UnitKeyrings;
use rtdb_keys::unit::UnitHeader;

const LINEAGE: rtdb_keys::names::LineageId = rtdb_keys::names::LineageId([6; 16]);

/// The domain's disk-cache namespace on every node.
fn cache_namespace() -> ObjectKey { ObjectKey::new("domain/test").unwrap() }

/// A provider leaf that counts its reads, heads and tagged reads included.
struct Provider { inner: Arc<MemoryBlobStore>, reads: AtomicUsize }

impl Provider {
    fn new() -> Arc<Self> { Arc::new(Self { inner: MemoryBlobStore::new("ns-read-tiers"), reads: AtomicUsize::new(0) }) }

    fn reads(&self) -> usize { self.reads.load(Ordering::SeqCst) }

    fn count(&self) { self.reads.fetch_add(1, Ordering::SeqCst); }

    /// A unit's stored bytes, read past the count.
    async fn at_rest(&self, key: &ObjectKey) -> Bytes {
        let at = ObjectKey::new(rtdb_unit_contract::FamilySpace::Unit.prefix()).unwrap().join(key).unwrap();
        self.inner.read(&at, None, &ReadContext::foreground()).await.unwrap()
    }

    /// This leaf opened at the storage root, its spaces reading through the count.
    fn open(self: &Arc<Self>) -> OpenedProvider {
        let root = StorageRoot::root();
        let (probed, _) = self.inner.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &root).unwrap();
        OpenedProvider::from_probed(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), probed.profile, Arc::clone(self) as Arc<dyn BlobStore>, Arc::clone(self) as Arc<dyn BlobStore>, &root).unwrap()
    }

    /// The collector's retirement of this leaf's objects.
    fn retirement(&self) -> ObjectRetirement {
        let handle = RetirementHandle::new(Arc::clone(&self.inner) as Arc<dyn BlobRetirement>, &StorageRoot::root()).unwrap();
        ObjectRetirement::new(Arc::new(handle))
    }
}

#[async_trait]
impl BlobStore for Provider {
    fn namespace(&self) -> &NamespaceId { self.inner.namespace() }
    async fn create(&self, key: &ObjectKey, bytes: Bytes) -> Result<CreateOutcome> { self.inner.create(key, bytes).await }
    async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> Result<ReplaceOutcome> { self.inner.replace(key, tag, bytes).await }
    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<rtdb_blob::DeleteOutcome> { self.inner.delete_tagged(key, tag).await }
    async fn read(&self, key: &ObjectKey, range: Option<Range<u64>>, ctx: &ReadContext) -> Result<Bytes> {
        self.count();
        self.inner.read(key, range, ctx).await
    }
    async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<BlobMeta> {
        self.count();
        self.inner.head(key, ctx).await
    }
    async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<Option<(Bytes, Tag)>> {
        self.count();
        self.inner.get_tagged(key, ctx).await
    }
    async fn list_page(&self, prefix: Option<&ObjectKey>, continuation: Option<&ListContinuation>, limit: usize, ctx: &ReadContext) -> Result<ListPage> {
        self.inner.list_page(prefix, continuation, limit, ctx).await
    }
    async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> Result<UploadToken> { self.inner.stage(key, payload).await }
    async fn complete(&self, token: &UploadToken) -> Result<CreateOutcome> { self.inner.complete(token).await }
    async fn abort(&self, token: &UploadToken) -> Result<rtdb_blob::AbortOutcome> { self.inner.abort(token).await }
    async fn completed(&self, token: &UploadToken) -> Result<Option<BlobMeta>> { self.inner.completed(token).await }
    fn certifies_tagged_absence(&self) -> bool { true }
}

struct Zone(Vec<NodeId>);
impl ZonePeers for Zone {
    fn peers(&self) -> Vec<NodeId> { self.0.clone() }
}

/// Dials one in-process peer serving its disk cache over the wire protocol.
struct InProcess(Arc<DiskCache>);
#[async_trait]
impl PeerTransport for InProcess {
    async fn fetch(&self, _peer: NodeId, key: &ObjectKey, range: Range<u64>) -> Result<Option<Bytes>> {
        Ok(self.0.cached(key, range).await)
    }
    async fn fetch_object(&self, _peer: NodeId, key: &ObjectKey, maximum_bytes: usize) -> Result<Option<Bytes>> {
        Ok(self.0.cached_object_within(key, maximum_bytes as u64).await)
    }
}

/// A peer that answers every range with flipped bytes of the stored object.
struct Corrupting(Bytes);
#[async_trait]
impl PeerTransport for Corrupting {
    async fn fetch(&self, _peer: NodeId, _key: &ObjectKey, range: Range<u64>) -> Result<Option<Bytes>> {
        Ok(Some(self.0[range.start as usize..range.end as usize].iter().map(|byte| !byte).collect()))
    }
    async fn fetch_object(&self, _peer: NodeId, _key: &ObjectKey, maximum_bytes: usize) -> Result<Option<Bytes>> {
        Ok((self.0.len() <= maximum_bytes).then(|| self.0.iter().map(|byte| !byte).collect()))
    }
}

/// A peer whose copy names another keyring in its header, which nothing authenticates before a page opens.
struct Misnamed(Bytes);
impl Misnamed {
    fn new(stored: &Bytes) -> Arc<Self> {
        Arc::new(Self(stored.iter().enumerate().map(|(at, byte)| if (16..32).contains(&at) { !byte } else { *byte }).collect()))
    }
}
#[async_trait]
impl PeerTransport for Misnamed {
    async fn fetch(&self, _peer: NodeId, _key: &ObjectKey, range: Range<u64>) -> Result<Option<Bytes>> {
        Ok(Some(self.0.slice(range.start as usize..range.end as usize)))
    }
    async fn fetch_object(&self, _peer: NodeId, _key: &ObjectKey, maximum_bytes: usize) -> Result<Option<Bytes>> {
        Ok((self.0.len() <= maximum_bytes).then(|| self.0.clone()))
    }
}

/// One node or worker of the zone: its disk cache, and the domain's units read through it.
struct Node { _directory: tempfile::TempDir, cache: Arc<DiskCache>, units: UnitStore }

impl Node {
    /// This node's sealed copy of `key`.
    async fn local(&self, key: &ObjectKey) -> Option<Bytes> { self.cache.cached_object(&cache_namespace().join(key).unwrap()).await }

    fn holds(&self, key: &ObjectKey) -> bool { self.cache.holds_object(&cache_namespace().join(key).unwrap()) }
}

struct Domain { provider: Arc<Provider>, keys: Arc<UnitKeyrings>, clock: Arc<ManualLeaseClock>, memory: Arc<MemoryBudget> }

impl Domain {
    async fn new() -> Self {
        let clock = Arc::new(ManualLeaseClock::default());
        let keys = rtdb_keys::memory::memory_keyrings(clock.clone()).unwrap();
        Self { provider: Provider::new(), keys, clock, memory: MemoryBudget::new(1 << 30) }
    }

    async fn node(&self) -> Node {
        let directory = tempfile::tempdir().unwrap();
        let cache = DiskCache::open_with(directory.path(), 256 << 20, Arc::clone(&self.memory), Geometry::default(), rtdb_effects::system::monotonic()).unwrap();
        let (units, _) = UnitStore::open_provider(&std::env::temp_dir(), self.provider.open(), Arc::clone(&self.keys), PlaintextTier::Off).unwrap();
        let units = units.with_disk_cache(Arc::clone(&cache), cache_namespace());
        Node { _directory: directory, cache, units }
    }

    fn publish(units: &UnitStore) -> Arc<UnitStore> {
        let tag = rtdb_unit_store::publication::UploadTag::writer(
            Arc::new(units.clone()),
            uuid::Uuid::nil(),
            rtdb_storage_encoding::coord::WriterEpoch::GENESIS,
        );
        units.clone().confined_to(LINEAGE).publication(tag).1
    }

    /// A catalog page written under a publication keyring, and the digest its parent records for it.
    async fn page(&self, node: &Node) -> (ObjectKey, Bytes, [u8; 32]) {
        let key = ObjectKey::new("catalog/aa/0000000000000001").unwrap();
        let body: Bytes = (0..3000u32).map(|byte| byte as u8).collect();
        Self::publish(&node.units).put_unit(&rtdb_unit_contract::unit_name::UnitName::new(key.clone()).unwrap(), &FIXED, body.clone()).await.unwrap();
        let digest = sha256(&body);
        (key, body, digest)
    }

    fn consult(&self, node: &Node, transport: Arc<dyn PeerTransport>) {
        let config = PeerCacheConfig { timeout: Duration::from_secs(5), ..PeerCacheConfig::default() };
        self.consult_within(node, transport, config, Arc::clone(&self.memory));
    }

    /// Lets `node` ask its one zone peer through `transport`, charging what is in flight to `memory`.
    fn consult_within(&self, node: &Node, transport: Arc<dyn PeerTransport>, config: PeerCacheConfig, memory: Arc<MemoryBudget>) {
        let zone = Zone(vec![NodeId::new(uuid::Uuid::from_u128(1)).unwrap(), NodeId::new(uuid::Uuid::from_u128(2)).unwrap()]);
        node.cache.consult_peers(Arc::new(PeerFetch::new(Arc::clone(node.cache.monotonic()), NodeId::new(uuid::Uuid::from_u128(1)).unwrap(), Arc::new(zone), transport, config, memory))).unwrap();
    }
}

#[tokio::test]
async fn a_second_read_of_a_data_file_is_served_by_the_local_cache_and_a_delete_drops_the_copy() {
    let domain = Domain::new().await;
    let node = domain.node().await;
    let key = ObjectKey::new("~objects/a/0").unwrap();
    let body: Bytes = (0..5000u32).map(|byte| byte as u8).collect();
    Domain::publish(&node.units).put_unit(&rtdb_unit_contract::unit_name::UnitName::new(key.clone()).unwrap(), &FIXED, body.clone()).await.unwrap();

    assert_eq!(node.units.read_object(&key, ObjectRead::Whole).await.unwrap(), body);
    let first = domain.provider.reads();
    assert_eq!(node.units.read_object(&key, ObjectRead::Whole).await.unwrap(), body);
    assert_eq!(&node.units.read_object(&key, ObjectRead::Range(4000..4100)).await.unwrap()[..], &body[4000..4100]);
    assert_eq!(domain.provider.reads(), first, "the cache serves the second read");
    assert!(node.local(&key).await.is_some_and(|sealed| sealed != body), "the copy is kept sealed");

    assert!(rtdb_unit_store::retirement::RetirementProbe::begin(&node.units, &key).await.unwrap().close(&node.units).await.unwrap());
    domain.provider.retirement().retire(&node.units, &key).await.unwrap();
    assert!(node.local(&key).await.is_none(), "retiring the object drops its copy");
}

#[tokio::test]
async fn a_fresh_head_requires_the_provider_even_when_a_sealed_unit_is_cached() {
    let domain = Domain::new().await;
    let node = domain.node().await;
    let (key, body, digest) = domain.page(&node).await;
    assert_eq!(node.units.read_object(&key, ObjectRead::Expecting(&digest)).await.unwrap(), body);
    assert_eq!(node.units.head_fresh(&key).await.unwrap().size, body.len() as u64);

    assert!(matches!(node.units.delete(&key).await, Err(Error::Unsupported(_))));
    assert!(node.local(&key).await.is_some());
    let stored_key = rtdb_unit_contract::unit_name::stored_key(&key).unwrap();
    domain.provider.inner.erase(&stored_key).await.unwrap();

    assert_eq!(node.units.head(&key).await.unwrap().size, body.len() as u64);
    assert!(matches!(node.units.head_fresh(&key).await, Err(Error::MissingObject(_))));
}

#[tokio::test]
async fn a_cold_node_reads_a_page_from_a_warm_peer() {
    let domain = Domain::new().await;
    let warm = domain.node().await;
    let (key, body, digest) = domain.page(&warm).await;
    assert_eq!(warm.units.read_object(&key, ObjectRead::Expecting(&digest)).await.unwrap(), body);

    let cold = domain.node().await;
    domain.consult(&cold, Arc::new(InProcess(Arc::clone(&warm.cache))));
    let before = domain.provider.reads();
    assert_eq!(cold.units.read_object(&key, ObjectRead::Expecting(&digest)).await.unwrap(), body);
    assert_eq!(domain.provider.reads(), before, "the peer served the object with no provider request, not even a head");
    assert!(cold.local(&key).await.is_some(), "the verified copy is kept");
}

/// A data file of `length` bytes written under the domain's generation, its plaintext, and what its catalog entry
/// records: the digest of its stored bytes and its length.
async fn data_file(domain: &Domain, node: &Node, length: u32) -> (ObjectKey, Bytes, ExpectedObject) {
    let key = ObjectKey::new("~objects/aa/0000000000000002").unwrap();
    let body: Bytes = (0..length).map(|byte| (byte * 7) as u8).collect();
    let stored = Domain::publish(&node.units).put_unit(&rtdb_unit_contract::unit_name::UnitName::new(key.clone()).unwrap(), &FIXED, body.clone()).await.unwrap();
    let at_rest = domain.provider.at_rest(&key).await;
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

    let cold = domain.node().await;
    domain.consult(&cold, Arc::new(InProcess(Arc::clone(&warm.cache))));
    let before = domain.provider.reads();
    assert_eq!(cold.units.read_object(&key, ObjectRead::Sealed(&sealed)).await.unwrap(), body);
    assert_eq!(domain.provider.reads(), before, "a peer hit makes no provider request");
    assert_eq!(cold.local(&key).await.map(|copy| sha256(&copy)), Some(sealed.sha256), "the verified copy is kept as stored");
}

#[tokio::test]
async fn a_corrupt_peer_copy_of_a_data_file_is_discarded_and_the_file_read_from_the_provider() {
    let domain = Domain::new().await;
    let node = domain.node().await;
    let (key, body, sealed) = data_file(&domain, &node, 6000).await;
    let stored = domain.provider.at_rest(&key).await;
    domain.consult(&node, Arc::new(Corrupting(stored.clone())));

    let before = domain.provider.reads();
    assert_eq!(node.units.read_object(&key, ObjectRead::Sealed(&sealed)).await.unwrap(), body);
    assert!(domain.provider.reads() > before, "the provider served the file");
    assert_eq!(node.local(&key).await, Some(stored), "only the provider's copy is kept");

    let refused = node.units.read_object(&key, ObjectRead::Sealed(&ExpectedObject { sha256: [0; 32], ..sealed })).await.unwrap_err();
    assert!(matches!(refused, Error::CorruptUnit { .. }), "{refused:?}");
    assert_eq!(node.local(&key).await, None, "a copy that does not match the catalog digest is dropped");
}

#[tokio::test]
async fn a_copy_that_names_a_missing_keyring_is_forgotten_and_the_provider_answers() {
    let domain = Domain::new().await;
    let node = domain.node().await;
    let (key, body, _) = data_file(&domain, &node, 6000).await;
    domain.consult(&node, Misnamed::new(&domain.provider.at_rest(&key).await));

    assert_eq!(node.units.read_object(&key, ObjectRead::Whole).await.unwrap(), body);
    assert_eq!(node.local(&key).await, None, "the peer's copy, kept before it was opened, is dropped");
    assert_eq!(node.units.read_object(&key, ObjectRead::Range(4000..4100)).await.unwrap(), body.slice(4000..4100));
    assert_eq!(node.units.read_object(&key, ObjectRead::Expecting(&sha256(&body))).await.unwrap(), body);
}

#[tokio::test]
async fn a_twenty_mebibyte_data_file_comes_from_a_warm_peer_one_range_at_a_time_with_no_provider_request() {
    let domain = Domain::new().await;
    let warm = domain.node().await;
    let (key, body, sealed) = data_file(&domain, &warm, 20 << 20).await;
    assert!(body.len() > MAX_PEER_RANGE_BYTES * 2);
    assert_eq!(warm.units.read_object(&key, ObjectRead::Sealed(&sealed)).await.unwrap(), body);

    let cold = domain.node().await;
    // One range in flight, and a budget that holds one range and nothing more.
    let config = PeerCacheConfig { timeout: Duration::from_secs(5), max_requests: 1, max_bytes: MAX_PEER_RANGE_BYTES };
    let transport = Arc::new(InProcess(Arc::clone(&warm.cache)));
    domain.consult_within(&cold, transport, config, MemoryBudget::new(MAX_PEER_RANGE_BYTES + (1 << 20)));
    let before = domain.provider.reads();
    assert_eq!(cold.units.read_object(&key, ObjectRead::Sealed(&sealed)).await.unwrap(), body);
    assert_eq!(domain.provider.reads(), before, "every range came from the peer");
    assert!(cold.holds(&key), "the verified object is kept whole");
}

#[tokio::test]
async fn a_derived_file_comes_from_a_warm_peer_and_its_ranges_are_read_with_no_provider_request() {
    let domain = Domain::new().await;
    let warm = domain.node().await;
    let (key, body, sealed) = data_file(&domain, &warm, 12 << 20).await;
    assert_eq!(warm.units.read_object(&key, ObjectRead::Sealed(&sealed)).await.unwrap(), body);

    let cold = domain.node().await;
    domain.consult(&cold, Arc::new(InProcess(Arc::clone(&warm.cache))));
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
    let stored = domain.provider.at_rest(&key).await;
    domain.consult(&node, Arc::new(Corrupting(stored.clone())));

    node.units.prefetch_sealed(&key, &sealed).await.unwrap();
    assert!(!node.holds(&key), "a fill that does not match is never kept");
    let before = domain.provider.reads();
    assert_eq!(node.units.read_object(&key, ObjectRead::Sealed(&sealed)).await.unwrap(), body);
    assert!(domain.provider.reads() > before);
    assert_eq!(node.local(&key).await, Some(stored));
}

#[tokio::test]
async fn a_corrupt_peer_copy_is_discarded_and_the_page_read_from_the_provider() {
    let domain = Domain::new().await;
    let node = domain.node().await;
    let (key, body, digest) = domain.page(&node).await;
    let stored = domain.provider.at_rest(&key).await;
    domain.consult(&node, Arc::new(Corrupting(stored.clone())));

    let before = domain.provider.reads();
    assert_eq!(node.units.read_object(&key, ObjectRead::Expecting(&digest)).await.unwrap(), body);
    assert!(domain.provider.reads() > before, "the provider served the object");
    assert_eq!(node.local(&key).await, Some(stored), "only the provider's copy is kept");

    let refused = node.units.read_object(&key, ObjectRead::Expecting(&[0; 32])).await.unwrap_err();
    assert!(matches!(refused, Error::CorruptUnit { .. }), "{refused:?}");
}

#[tokio::test]
async fn a_registry_read_never_touches_the_cache() {
    let domain = Domain::new().await;
    let node = domain.node().await;
    let key = ObjectKey::new("collection/roots/aa").unwrap();
    node.units.put(&key, Bytes::from_static(b"registered")).await.unwrap();

    let before = domain.provider.reads();
    for _ in 0..2 { assert_eq!(&node.units.read_object(&key, ObjectRead::Whole).await.unwrap()[..], b"registered"); }
    assert_eq!(domain.provider.reads(), before + 2, "each read goes to the provider");
    assert!(node.local(&key).await.is_none());
    assert_eq!(node.cache.stats().used_bytes, 0);
}

#[tokio::test]
async fn a_punctured_objects_cached_copy_does_not_open() {
    let domain = Domain::new().await;
    let node = domain.node().await;
    let (key, body, digest) = domain.page(&node).await;
    assert_eq!(node.units.read_object(&key, ObjectRead::Expecting(&digest)).await.unwrap(), body);
    assert!(node.local(&key).await.is_some());

    let seal = UnitHeader::parse(&key, &domain.provider.at_rest(&key).await).unwrap().seal;
    domain.keys.puncture_object(&key, seal).await.unwrap();
    domain.clock.advance(rtdb_keys::keyrings::L_KEY);
    let erased = node.units.read_object(&key, ObjectRead::Expecting(&digest)).await.unwrap_err();
    assert!(matches!(erased, Error::KeyPunctured { .. }), "{erased:?}");
    assert!(matches!(node.units.read_object(&key, ObjectRead::Whole).await.unwrap_err(), Error::KeyPunctured { .. }));
}

#[tokio::test]
async fn a_unit_read_through_the_disk_cache_keeps_its_scan_ranges_and_one_read_from_the_provider_does_not() {
    let domain = Domain::new().await;
    let node = domain.node().await;
    let (key, _, _) = domain.page(&node).await;
    assert!(node.units.keeps_scan_ranges(&key));
    let (uncached, _) = UnitStore::open_provider(&std::env::temp_dir(), domain.provider.open(), Arc::clone(&domain.keys), PlaintextTier::Off).unwrap();
    assert!(!uncached.keeps_scan_ranges(&key));
    assert!(!node.units.keeps_scan_ranges(&ObjectKey::new("db/aa/roots/0").unwrap()), "a plain object is never cached");
}
