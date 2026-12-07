use rtdb_store::ObjectStore as _;
use std::{collections::HashMap, net::SocketAddr, ops::Range, path::Path, sync::{Arc, atomic::{AtomicUsize, Ordering}}, time::Duration};

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use parking_lot::Mutex;
use rtdb_budget::memory::MemoryBudget;
use rtdb_testkit::memory_store::MemoryStore;
use rtdb_store::{ExpectedObject, FrameRange, ObjectRead, StoredObject};
use rtdb_blob::{error::Error, key::ObjectKey, error::Result};
use rtdb_unit_store::ObjectStore;
use rtdb_unit_store::{cache::{BufferPool, CacheBudget}, disk_cache::{DiskCache, Geometry}};
use rtdb_unit_store::ReservedReads;
use rtdb_unit_store::object_store::{ScanFetch, ScanSink};
use rtdb_read_tiers::peer_cache::{NodeId, PeerCacheConfig, PeerFetch, PeerTransport, ZonePeers};

/// A provider that counts every read it answers.
#[derive(Default)]
struct CountingStore { inner: MemoryStore, reads: AtomicUsize }

#[async_trait]
impl rtdb_store::ObjectStore for CountingStore {
    async fn head(&self, key: &ObjectKey) -> Result<StoredObject> { self.inner.head(key).await }
    async fn read_object(&self, key: &ObjectKey, read: ObjectRead<'_>) -> Result<Bytes> {
        match read {
            ObjectRead::Fresh => self.read_object(key, ObjectRead::Whole).await,
            ObjectRead::FreshExact(length) => rtdb_store::read_fresh_exact(self, key, length).await,
            read => {
                self.reads.fetch_add(1, Ordering::SeqCst);
                self.inner.read_object(key, read).await
            }
        }
    }
    async fn get_tagged(&self, key: &ObjectKey) -> Result<Option<(bytes::Bytes, rtdb_store::Tag)>> {
        self.inner.get_tagged(key).await
    }
    async fn put_if(&self, key: &ObjectKey, bytes: Bytes, precondition: rtdb_store::Condition) -> Result<rtdb_store::PutOutcome> { self.inner.put_if(key, bytes, precondition).await }
    async fn put_file(&self, key: &ObjectKey, path: &Path) -> Result<()> { self.inner.put_file(key, path).await }
    async fn list(&self, directory: Option<&ObjectKey>) -> Result<Vec<StoredObject>> { self.inner.list(directory).await }
    async fn delete(&self, key: &ObjectKey) -> Result<()> { self.inner.delete(key).await }
}

#[async_trait]
impl ObjectStore for CountingStore {
    async fn put_unit(&self, name: &rtdb_unit_store::unit_name::UnitName, _form: rtdb_columnar::page_layout::ObjectForm, bytes: Bytes) -> rtdb_blob::error::Result<rtdb_unit_store::StoredUnit> { rtdb_unit_store::raw_unit::put(self, name, bytes).await }
    async fn put_unit_file(&self, name: &rtdb_unit_store::unit_name::UnitName, _form: rtdb_columnar::page_layout::ObjectForm, source: &std::path::Path) -> rtdb_blob::error::Result<rtdb_unit_store::StoredUnit> { rtdb_unit_store::raw_unit::put_file(self, name, source).await }
}

#[async_trait::async_trait]
impl ReservedReads for CountingStore {
    async fn prefetch_sealed(&self, key: &ObjectKey, expected: &ExpectedObject) -> Result<()> { self.inner.prefetch_sealed(key, expected).await }
    fn supports_scan_ranges(&self, _key: &ObjectKey) -> bool { true }
    fn permits_shared_read_cache(&self) -> bool { true }
    async fn get_reserved_scan_chunks(&self, fetch: ScanFetch, publish: ScanSink) -> Result<()> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.inner.get_reserved_scan_chunks(fetch, publish).await
    }
}

struct Zone(Vec<(NodeId, SocketAddr)>);
impl ZonePeers for Zone {
    fn peers(&self) -> Vec<(NodeId, SocketAddr)> { self.0.clone() }
}

/// Connects to in-process peers, each serving its own disk cache over the wire protocol; an address with no cache is dead.
#[derive(Default)]
struct InProcess { caches: HashMap<SocketAddr, Arc<DiskCache>>, dialled: Mutex<Vec<SocketAddr>> }

#[async_trait]
impl PeerTransport for InProcess {
    async fn fetch(&self, peer: SocketAddr, key: &ObjectKey, range: Range<u64>) -> Result<Option<Bytes>> {
        self.dialled.lock().push(peer);
        let cache = self.caches.get(&peer).cloned()
            .ok_or_else(|| Error::Task(format!("Connection to {peer} refused")))?;
        Ok(cache.cached(key, range).map(|b| Bytes::copy_from_slice(b.as_slice())))
    }
    async fn fetch_object(&self, peer: SocketAddr, key: &ObjectKey) -> Result<Option<Bytes>> {
        self.dialled.lock().push(peer);
        let cache = self.caches.get(&peer).cloned()
            .ok_or_else(|| Error::Task(format!("Connection to {peer} refused")))?;
        Ok(cache.cached_object(key).map(|b| Bytes::copy_from_slice(b.as_slice())))
    }
}

/// A peer that holds every byte, but flipped.
struct Corrupting(Vec<u8>);
#[async_trait]
impl PeerTransport for Corrupting {
    async fn fetch(&self, _peer: SocketAddr, _key: &ObjectKey, range: Range<u64>) -> Result<Option<Bytes>> {
        Ok(Some(self.0[range.start as usize..range.end as usize].iter().map(|byte| !byte).collect()))
    }
    async fn fetch_object(&self, _peer: SocketAddr, _key: &ObjectKey) -> Result<Option<Bytes>> {
        Ok(Some(self.0.iter().map(|byte| !byte).collect()))
    }
}

/// A peer that never answers.
struct Silent;
#[async_trait]
impl PeerTransport for Silent {
    async fn fetch(&self, _peer: SocketAddr, _key: &ObjectKey, _range: Range<u64>) -> Result<Option<Bytes>> {
        std::future::pending().await
    }
    async fn fetch_object(&self, _peer: SocketAddr, _key: &ObjectKey) -> Result<Option<Bytes>> {
        std::future::pending().await
    }
}

const THIS: NodeId = NodeId(1);
const GEOMETRY: Geometry = Geometry { block_bytes: 256, extent_bytes: 1024 };

fn address(port: u16) -> SocketAddr { SocketAddr::from(([10, 0, 0, 1], port)) }

fn fixture() -> (Vec<u8>, ObjectKey) {
    ((0..=255u8).cycle().take(4000).collect(), ObjectKey::new("tables/docs/data/file.arrow").unwrap())
}

fn frame(bytes: &[u8], range: Range<u64>) -> FrameRange {
    FrameRange { digest: rtdb_columnar::frame_digest::frame_digest([&bytes[range.start as usize..range.end as usize]]), range }
}

const FRAMES: [Range<u64>; 2] = [11..277, 277..530];

struct Node { _directory: tempfile::TempDir, cache: Arc<DiskCache>, remote: Arc<CountingStore>, pool: BufferPool }

impl Node {
    async fn open(memory: &Arc<MemoryBudget>, object: Option<(&ObjectKey, &[u8])>) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let cache = DiskCache::open_with(directory.path(), 8 << 20, Arc::clone(memory), GEOMETRY, &rtdb_testkit::TestHostClock).unwrap();
        let remote = Arc::new(CountingStore::default());
        if let Some((key, bytes)) = object { remote.put(key, Bytes::copy_from_slice(bytes)).await.unwrap(); }
        let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
        let pool = BufferPool::with_metadata_budget(store, CacheBudget::new(1 << 20, &rtdb_testkit::TestHostClock), Arc::clone(memory));
        Self { _directory: directory, cache, remote, pool }
    }

    async fn scan(&self, key: &ObjectKey, bytes: &[u8], memory: &Arc<MemoryBudget>) {
        let mut frames = self.pool.scan_frames(key, bytes.len() as u64, None, FRAMES.map(|range| frame(bytes, range)), memory).unwrap();
        for range in FRAMES {
            assert_eq!(frames.next().await.unwrap().unwrap().as_slice(), &bytes[range.start as usize..range.end as usize]);
        }
        assert!(frames.next().await.is_none());
    }

    fn consult(&self, zone: Vec<(NodeId, SocketAddr)>, transport: Arc<dyn PeerTransport>, memory: &Arc<MemoryBudget>) {
        let config = PeerCacheConfig { timeout: Duration::from_millis(50), ..PeerCacheConfig::default() };
        self.cache.consult_peers(Arc::new(PeerFetch::new(THIS, Arc::new(Zone(zone)), transport, config, Arc::clone(memory)))).unwrap();
    }
}

#[tokio::test]
async fn a_miss_is_served_by_the_ranked_peer_without_a_provider_read() {
    let memory = MemoryBudget::new(64 << 20);
    let (bytes, key) = fixture();
    let (second, third) = (Node::open(&memory, Some((&key, &bytes))).await, Node::open(&memory, Some((&key, &bytes))).await);
    second.scan(&key, &bytes, &memory).await;
    third.scan(&key, &bytes, &memory).await;
    let zone = vec![(THIS, address(1)), (NodeId(2), address(2)), (NodeId(3), address(3))];
    let candidates = [(NodeId(2).to_string(), address(2)), (NodeId(3).to_string(), address(3))];
    let preferred = rtdb_value::rendezvous::rank(rtdb_read_tiers::peer_cache::PEER_CACHE_DOMAIN, "db/tables/docs/data/file.arrow", &candidates, |(node, _)| node.as_str())[0].1;
    let connector = Arc::new(InProcess {
        caches: HashMap::from([(address(2), Arc::clone(&second.cache)), (address(3), Arc::clone(&third.cache))]),
        ..InProcess::default()
    });

    let first = Node::open(&memory, Some((&key, &bytes))).await;
    first.consult(zone, connector.clone(), &memory);
    first.scan(&key, &bytes, &memory).await;

    assert_eq!(first.remote.reads.load(Ordering::SeqCst), 0, "the peer answered the miss");
    let dialled = connector.dialled.lock().clone();
    assert!(!dialled.is_empty() && dialled.iter().all(|peer| *peer == preferred), "dialled {dialled:?}, preferring {preferred}");
}

#[tokio::test]
async fn a_dead_peer_falls_back_to_the_provider() {
    let memory = MemoryBudget::new(64 << 20);
    let (bytes, key) = fixture();
    let first = Node::open(&memory, Some((&key, &bytes))).await;
    first.consult(vec![(NodeId(2), address(2))], Arc::new(InProcess::default()), &memory);

    first.scan(&key, &bytes, &memory).await;

    assert_eq!(first.remote.reads.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_silent_peer_times_out_to_the_provider() {
    let memory = MemoryBudget::new(64 << 20);
    let (bytes, key) = fixture();
    let first = Node::open(&memory, Some((&key, &bytes))).await;
    first.consult(vec![(NodeId(2), address(2))], Arc::new(Silent), &memory);

    tokio::time::timeout(Duration::from_secs(2), first.scan(&key, &bytes, &memory)).await.unwrap();

    assert_eq!(first.remote.reads.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn corrupted_peer_bytes_are_refused_and_the_provider_answers() {
    let memory = MemoryBudget::new(64 << 20);
    let (bytes, key) = fixture();
    let first = Node::open(&memory, Some((&key, &bytes))).await;
    first.consult(vec![(NodeId(2), address(2))], Arc::new(Corrupting(bytes.clone())), &memory);

    first.scan(&key, &bytes, &memory).await;
    first.scan(&key, &bytes, &memory).await;

    assert_eq!(first.remote.reads.load(Ordering::SeqCst), 1, "the provider's bytes, not the peer's, were kept");
}

#[tokio::test]
async fn a_peer_never_reads_its_provider_for_a_remote_request() {
    let memory = MemoryBudget::new(64 << 20);
    let (bytes, key) = fixture();
    let second = Node::open(&memory, Some((&key, &bytes))).await;
    let connector = Arc::new(InProcess { caches: HashMap::from([(address(2), Arc::clone(&second.cache))]), ..InProcess::default() });
    let first = Node::open(&memory, Some((&key, &bytes))).await;
    first.consult(vec![(NodeId(2), address(2))], connector.clone(), &memory);

    first.scan(&key, &bytes, &memory).await;

    assert!(connector.dialled.lock().contains(&address(2)));
    assert_eq!(second.remote.reads.load(Ordering::SeqCst), 0);
    assert_eq!(first.remote.reads.load(Ordering::SeqCst), 1);
}
