use rtdb_store::ObjectStore as _;
use std::{future::{Future, poll_fn}, ops::Range, path::Path, pin::Pin, sync::{Arc, atomic::{AtomicBool, AtomicUsize, Ordering}}, task::Poll};
use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use rtdb_types::MemoryBudget;
use rtdb_testkit::memory_store::MemoryStore;
use rtdb_store::{FrameRange, ObjectRead, ObservedRead, StoredObject};
use rtdb_types::store::{Error, ObjectKey, Result};
use rtdb_keys::storage::{ObjectStore, ReadReservation};
use rtdb_keys::storage::{cache::{BufferPool, CacheBudget}, disk_cache::{DiskCache, Geometry}};
use rtdb_keys::storage::ReservedReads;
use rtdb_keys::storage::object_store::{ScanFetch, ScanSink};
use tokio::sync::Semaphore;

/// A provider that counts what it is asked: sizes, tails answered with one request, and every byte range.
struct ObservedStore {
    inner: MemoryStore,
    heads: AtomicUsize,
    fresh_heads: AtomicUsize,
    tails: AtomicUsize,
    reads: AtomicUsize,
    ranges: std::sync::Mutex<Vec<Range<u64>>>,
    ranged: bool,
    fail: AtomicBool,
    hold_first: bool,
    hold_all: bool,
    hold_range: Option<Range<u64>>,
    hold_second_chunk: bool,
    entered: Semaphore,
    release: Semaphore,
    version: std::sync::Mutex<Option<rtdb_types::PhysicalObjectVersion>>,
}
impl ObservedStore {
    fn new(hold_first: bool) -> Self {
        Self { inner: MemoryStore::default(), heads: AtomicUsize::new(0), fresh_heads: AtomicUsize::new(0), tails: AtomicUsize::new(0), reads: AtomicUsize::new(0),
            ranges: Default::default(), ranged: true, fail: AtomicBool::new(false), hold_first, hold_all: false, hold_range: None, hold_second_chunk: false,
            entered: Semaphore::new(0), release: Semaphore::new(0),
            version: Default::default() }
    }
    fn whole_objects_only() -> Self { Self { ranged: false, ..Self::new(false) } }
    fn requested(&self) -> Vec<Range<u64>> { self.ranges.lock().unwrap().clone() }
    async fn ranged(&self, key: &ObjectKey, range: Range<u64>) -> Result<Bytes> {
        self.ranges.lock().unwrap().push(range.clone());
        let read = self.reads.fetch_add(1, Ordering::SeqCst);
        let fetched = self.inner.read_object(key, ObjectRead::Range(range.clone())).await;
        if self.hold_all || (read == 0 && self.hold_first) || self.hold_range.as_ref() == Some(&range) {
            self.entered.add_permits(1);
            self.release.acquire().await.unwrap().forget();
        }
        if self.fail.swap(false, Ordering::SeqCst) { return Err(Error::Task("injected download failure".into())); }
        fetched
    }
    /// Every request the provider answered: sizes, tails and ranges.
    fn requests(&self) -> usize { self.heads.load(Ordering::SeqCst) + self.tails.load(Ordering::SeqCst) + self.ranges.lock().unwrap().len() }
}
#[async_trait]
impl rtdb_store::ObjectStore for ObservedStore {
    async fn head(&self, key: &ObjectKey) -> Result<StoredObject> {
        self.heads.fetch_add(1, Ordering::SeqCst);
        self.inner.head(key).await
    }
    async fn head_fresh(&self, key: &ObjectKey) -> Result<StoredObject> {
        self.fresh_heads.fetch_add(1, Ordering::SeqCst);
        self.inner.head_fresh(key).await
    }
    async fn get_tail(&self, key: &ObjectKey, length: u64) -> Result<(u64, Bytes)> {
        self.tails.fetch_add(1, Ordering::SeqCst);
        let size = self.inner.head(key).await?.size;
        Ok((size, self.inner.read_object(key, ObjectRead::Range(size.saturating_sub(length)..size)).await?))
    }
    async fn read_object(&self, key: &ObjectKey, read: ObjectRead<'_>) -> Result<Bytes> {
        match read {
            ObjectRead::Whole | ObjectRead::Sealed(_) | ObjectRead::Fresh => self.ranged(key, 0..self.head(key).await?.size).await,
            ObjectRead::Expecting(sha256) => rtdb_store::read_expecting(self, key, sha256).await,
            ObjectRead::FreshExact(length) => rtdb_store::read_fresh_exact(self, key, length).await,
            ObjectRead::Range(range) => self.ranged(key, range).await,
        }
    }
    async fn observe_object(&self, key: &ObjectKey, read: ObservedRead) -> Result<rtdb_store::ObjectObservation<Bytes>> {
        let ObservedRead::Range(range) = read else { return rtdb_store::unobserved(self, key, read).await };
        let value = self.ranged(key, range).await?;
        let version = self.version.lock().unwrap().clone();
        Ok(rtdb_store::ObjectObservation { value, version })
    }
    async fn get_tagged(&self, key: &ObjectKey) -> Result<Option<(bytes::Bytes, rtdb_store::Tag)>> {
        self.inner.get_tagged(key).await
    }
    async fn put_if(&self, key: &ObjectKey, bytes: Bytes, precondition: rtdb_store::Condition) -> Result<rtdb_store::PutOutcome> { self.inner.put_if(key, bytes, precondition).await }
    async fn put_file(&self, key: &ObjectKey, path: &Path) -> Result<()> {
        let bytes = std::fs::read(path).map_err(|source| Error::Io { path: path.to_owned(), source: source.into() })?;
        self.inner.put(key, bytes.into()).await
    }
    async fn list(&self, directory: Option<&ObjectKey>) -> Result<Vec<StoredObject>> { self.inner.list(directory).await }
    async fn delete(&self, key: &ObjectKey) -> Result<()> { self.inner.delete(key).await }
}

#[async_trait]
impl ObjectStore for ObservedStore {
    fn reserved_reads(&self) -> &dyn ReservedReads { self }
    fn into_reserved_reads(self: std::sync::Arc<Self>) -> std::sync::Arc<dyn ReservedReads> { self }
    async fn put_unit(&self, name: &rtdb_keys::UnitName, _form: rtdb_columnar::page_layout::ObjectForm, bytes: Bytes) -> rtdb_types::store::Result<rtdb_keys::storage::StoredUnit> { rtdb_keys::storage::raw_unit::put(self, name, bytes).await }
    async fn put_unit_file(&self, name: &rtdb_keys::UnitName, _form: rtdb_columnar::page_layout::ObjectForm, source: &std::path::Path) -> rtdb_types::store::Result<rtdb_keys::storage::StoredUnit> { rtdb_keys::storage::raw_unit::put_file(self, name, source).await }
}

#[async_trait::async_trait]
impl ReservedReads for ObservedStore {
    fn supports_scan_ranges(&self, _key: &ObjectKey) -> bool { self.ranged }
    fn permits_shared_read_cache(&self) -> bool { true }
    async fn get_reserved_scan_chunks(&self, fetch: ScanFetch, mut publish: ScanSink) -> Result<()> {
        fetch.validate()?;
        let observed = self.observe_object(&fetch.key, ObservedRead::Range(fetch.range.clone())).await?;
        if fetch.version.is_some() && observed.version != fetch.version {
            return Err(Error::Remote { key: fetch.key.to_string(), message: "Wrong object version".into() });
        }
        let mut start = fetch.range.start;
        for (index, end) in fetch.ends.into_iter().enumerate() {
            if self.hold_second_chunk && index == 1 {
                self.entered.add_permits(1);
                self.release.acquire().await.unwrap().forget();
                if self.fail.swap(false, Ordering::SeqCst) { return Err(Error::Task("injected body failure".into())); }
            }
            let range = (start - fetch.range.start) as usize..(end - fetch.range.start) as usize;
            publish(start..end, fetch.reservation.retain_part(observed.value.slice(range))?)?;
            start = end;
        }
        Ok(())
    }
}

async fn assert_pending<F: Future>(mut future: Pin<&mut F>) {
    poll_fn(|context| { assert!(future.as_mut().poll(context).is_pending()); Poll::Ready(()) }).await;
}


#[tokio::test]
async fn buffer_pool_charges_entry_metadata_before_head_and_releases_failed_entries() {
    let store = Arc::new(ObservedStore::new(false));
    let key = ObjectKey::new("present").unwrap();
    store.put(&key, Bytes::from_static(b"data")).await.unwrap();
    let memory = MemoryBudget::new(4096);
    let cache = BufferPool::with_metadata_budget(store.clone(), CacheBudget::new(4, &rtdb_testkit::TestHostClock), Arc::clone(&memory));
    let pressure = memory.reserve(memory.limit_bytes()).unwrap();
    assert!(matches!(cache.get(&key).await, Err(Error::MemoryLimit { requested, limit: 4096, retained: 4096 }) if requested > key.as_str().len()));
    assert_eq!(store.heads.load(Ordering::SeqCst), 0);
    assert_eq!(store.reads.load(Ordering::SeqCst), 0);
    assert_eq!(cache.retained_bytes(), 0);
    assert!(!cache.evict(&key));
    drop(pressure);

    for path in ["missing/one", "missing/two"] {
        let absent = ObjectKey::new(path).unwrap();
        assert!(matches!(cache.get(&absent).await, Err(Error::MissingObject(_))));
        assert!(!cache.evict(&absent));
        assert_eq!(memory.used_bytes(), 0);
    }
    store.fail.store(true, Ordering::SeqCst);
    assert!(matches!(cache.get(&key).await, Err(Error::Task(message)) if message == "injected download failure"));
    assert!(!cache.evict(&key));
    assert_eq!(memory.used_bytes(), 0);
    assert_eq!(cache.retained_bytes(), 0);

    let lease = cache.get(&key).await.unwrap();
    let entry_bytes = memory.used_bytes();
    assert!(entry_bytes > key.as_str().len());
    let pressure = memory.reserve(memory.limit_bytes() - entry_bytes).unwrap();
    assert_eq!(cache.get(&key).await.unwrap().as_slice(), b"data");
    assert_eq!(memory.used_bytes(), entry_bytes + pressure.bytes());
    assert_eq!(store.heads.load(Ordering::SeqCst), 4);
    assert_eq!(store.reads.load(Ordering::SeqCst), 2);
    let slice = lease.slice(1..2).unwrap();
    drop(lease);
    assert!(cache.evict(&key));
    assert_eq!(memory.used_bytes(), pressure.bytes());
    drop(pressure);
    assert_eq!(memory.used_bytes(), 0);
    assert_eq!(cache.retained_bytes(), 4);
    assert_eq!(slice.as_slice(), b"a");
    drop(slice);
    assert_eq!(cache.retained_bytes(), 0);
}

#[tokio::test]
async fn buffer_pool_shares_one_admitted_active_entry_between_fetchers() {
    let store = Arc::new(ObservedStore::new(true));
    let key = ObjectKey::new("data").unwrap();
    store.put(&key, Bytes::from_static(b"data")).await.unwrap();
    let memory = MemoryBudget::new(4096);
    let cache = BufferPool::with_metadata_budget(store.clone(), CacheBudget::new(4, &rtdb_testkit::TestHostClock), Arc::clone(&memory));
    let mut loader = Box::pin(cache.get(&key));
    assert_pending(loader.as_mut()).await;
    assert_eq!(store.reads.load(Ordering::SeqCst), 1);
    let entry_bytes = memory.used_bytes();
    assert!(entry_bytes > 0);
    let pressure = memory.reserve(memory.limit_bytes() - entry_bytes).unwrap();

    let mut waiter = Box::pin(cache.get(&key));
    assert_pending(waiter.as_mut()).await;
    assert_eq!(memory.used_bytes(), pressure.bytes() + entry_bytes);
    assert_eq!(cache.retained_bytes(), 4);
    assert!(!cache.evict(&key));
    let other = ObjectKey::new("next").unwrap();
    assert!(matches!(cache.get(&other).await, Err(Error::MemoryLimit { limit: 4096, .. })));
    assert!(!cache.evict(&other));
    assert_eq!(store.heads.load(Ordering::SeqCst), 1);
    assert_eq!(store.reads.load(Ordering::SeqCst), 1);

    store.release.add_permits(1);
    let (first, second) = tokio::join!(loader, waiter);
    let first = first.unwrap();
    let second = second.unwrap();
    assert_eq!(first.as_slice(), b"data");
    assert_eq!(second.as_slice(), b"data");
    assert_eq!(store.reads.load(Ordering::SeqCst), 1);
    assert_eq!(memory.used_bytes(), pressure.bytes() + entry_bytes);
    assert!(cache.evict(&key));
    assert_eq!(memory.used_bytes(), pressure.bytes());
    drop(pressure);
    assert_eq!(memory.used_bytes(), 0);
    drop(first);
    assert_eq!(cache.retained_bytes(), 4);
    drop(second);
    assert_eq!(cache.retained_bytes(), 0);
}

#[tokio::test]
async fn buffer_pool_retires_a_cancelled_empty_entry_after_its_last_fetcher() {
    for loader_first in [false, true] {
        let store = Arc::new(ObservedStore::new(true));
        let key = ObjectKey::new("data").unwrap();
        store.put(&key, Bytes::from_static(b"data")).await.unwrap();
        let memory = MemoryBudget::new(4096);
        let cache = BufferPool::with_metadata_budget(store.clone(), CacheBudget::new(4, &rtdb_testkit::TestHostClock), Arc::clone(&memory));
        let mut loader = Box::pin(cache.get(&key));
        assert_pending(loader.as_mut()).await;
        assert_eq!(store.reads.load(Ordering::SeqCst), 1);
        let entry_bytes = memory.used_bytes();
        assert!(entry_bytes > 0);
        let mut waiter = Box::pin(cache.get(&key));
        assert_pending(waiter.as_mut()).await;
        assert_eq!(cache.retained_bytes(), 4);

        let (first, second) = if loader_first { (loader, waiter) } else { (waiter, loader) };
        drop(first);
        assert_eq!(memory.used_bytes(), entry_bytes);
        assert_eq!(cache.retained_bytes(), if loader_first { 0 } else { 4 });
        assert!(!cache.evict(&key));
        drop(second);
        assert_eq!(memory.used_bytes(), 0);
        assert_eq!(cache.retained_bytes(), 0);
        assert!(!cache.evict(&key));

        assert_eq!(cache.get(&key).await.unwrap().as_slice(), b"data");
        assert_eq!(store.reads.load(Ordering::SeqCst), 2);
        assert_eq!(memory.used_bytes(), entry_bytes);
        drop(cache);
        assert_eq!(memory.used_bytes(), 0);
    }
}

#[tokio::test]
async fn buffer_pool_reclaims_only_the_oldest_idle_entry_under_metadata_pressure() {
    let store = Arc::new(MemoryStore::default());
    let keys = ["000", "111", "222"].map(|name| ObjectKey::new(name).unwrap());
    for key in &keys { store.put(key, Bytes::new()).await.unwrap(); }
    let [first, second, third] = &keys;

    let memory = MemoryBudget::new(4096);
    let probe = BufferPool::with_metadata_budget(store.clone(), CacheBudget::new(0, &rtdb_testkit::TestHostClock), Arc::clone(&memory));
    assert!(probe.get(first).await.unwrap().as_slice().is_empty());
    let entry_bytes = memory.used_bytes();
    assert!(entry_bytes > 0);
    drop(probe);
    assert_eq!(memory.used_bytes(), 0);

    let memory = MemoryBudget::new(entry_bytes);
    let cache = BufferPool::with_metadata_budget(store.clone(), CacheBudget::new(0, &rtdb_testkit::TestHostClock), Arc::clone(&memory));
    assert!(cache.get(first).await.unwrap().as_slice().is_empty());
    assert!(cache.get(second).await.unwrap().as_slice().is_empty());
    assert!(!cache.evict(first));
    assert_eq!(cache.retained_bytes(), 0);
    assert_eq!(memory.used_bytes(), entry_bytes);
    assert!(cache.evict(second));
    assert_eq!(memory.used_bytes(), 0);

    let memory = MemoryBudget::new(entry_bytes * 2);
    let cache = BufferPool::with_metadata_budget(store, CacheBudget::new(0, &rtdb_testkit::TestHostClock), Arc::clone(&memory));
    for key in [first, second, first, third] {
        assert!(cache.get(key).await.unwrap().as_slice().is_empty());
    }
    assert!(!cache.evict(second));
    assert_eq!(memory.used_bytes(), entry_bytes * 2);
    assert_eq!(cache.retained_bytes(), 0);
    assert!(cache.evict(first));
    assert!(cache.evict(third));
    assert_eq!(memory.used_bytes(), 0);
}


/// Blocks of 256 bytes fetched in extents of 1 KiB, over an object of 4000 bytes: fifteen full blocks and a short last one.
const GEOMETRY: Geometry = Geometry { block_bytes: 256, extent_bytes: 1024 };

fn fixture() -> (Vec<u8>, ObjectKey) {
    ((0..=255u8).cycle().take(4000).collect(), ObjectKey::new("tables/docs/data/file.arrow").unwrap())
}

fn open(directory: &Path, maximum_bytes: u64, memory: &Arc<MemoryBudget>) -> Arc<DiskCache> {
    DiskCache::open_with(directory, maximum_bytes, Arc::clone(memory), GEOMETRY, &rtdb_testkit::TestHostClock).unwrap()
}

async fn observed(objects: &[(&ObjectKey, &[u8])]) -> Arc<ObservedStore> {
    let remote = Arc::new(ObservedStore::new(false));
    for (key, bytes) in objects { remote.put(key, Bytes::copy_from_slice(bytes)).await.unwrap(); }
    remote
}

async fn scan(store: &Arc<dyn ObjectStore>, key: &ObjectKey, range: Range<u64>) -> Vec<u8> {
    let length = (range.end - range.start) as usize;
    store.reserved_reads().get_reserved_scan_range(key, range, ReadReservation::new(length, ())).await.unwrap().as_slice().to_vec()
}

#[tokio::test]
async fn a_cold_read_fetches_the_window_around_it_and_every_read_inside_kept_windows_needs_no_request_even_after_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let memory = MemoryBudget::new(8 << 20);
    let (bytes, key) = fixture();
    let remote = observed(&[(&key, &bytes)]).await;
    {
        let cache = open(directory.path(), 8 << 20, &memory);
        let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
        assert_eq!(store.head(&key).await.unwrap().size, 4000);
        assert_eq!((remote.tails.load(Ordering::SeqCst), remote.heads.load(Ordering::SeqCst)), (1, 0), "one tail request answers the size");
        assert_eq!(scan(&store, &key, 3990..4000).await, bytes[3990..4000], "the tail kept the footer's blocks");
        assert_eq!(scan(&store, &key, 100..900).await, bytes[100..900]);
        assert_eq!(scan(&store, &key, 0..10).await, bytes[0..10]);
        assert_eq!(scan(&store, &key, 1000..1024).await, bytes[1000..1024]);
        assert_eq!(remote.requested(), [0..1024], "one window serves every read inside it, before it is written");
        assert_eq!(scan(&store, &key, 1000..1100).await, bytes[1000..1100]);
        assert_eq!(remote.requested(), [0..1024, 1024..2048], "a read fetches only the windows it lacks");
        cache.close_and_wait().await;
    }
    assert_eq!(memory.used_bytes(), 0);

    let cache = open(directory.path(), 8 << 20, &memory);
    let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
    let requests = remote.requests();
    assert_eq!(store.head(&key).await.unwrap().size, 4000);
    assert_eq!(scan(&store, &key, 0..2048).await, bytes[0..2048]);
    assert_eq!(scan(&store, &key, 517..1600).await, bytes[517..1600]);
    assert_eq!(scan(&store, &key, 3072..4000).await, bytes[3072..4000]);
    assert_eq!(remote.requests(), requests, "the reopened cache needs neither the size nor a byte");
    assert_eq!(scan(&store, &key, 0..4000).await, bytes);
    assert_eq!(remote.requested()[2..], [2048..3072], "the missing window between kept ones is one request");
}

#[tokio::test]
async fn a_read_that_waits_for_nothing_returns_before_its_blocks_are_written_and_closing_writes_them() {
    let directory = tempfile::tempdir().unwrap();
    let memory = MemoryBudget::new(8 << 20);
    let (bytes, key) = fixture();
    let remote = observed(&[(&key, &bytes)]).await;
    {
        let cache = open(directory.path(), 8 << 20, &memory);
        let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
        assert_eq!(scan(&store, &key, 0..4000).await, bytes);
        cache.close_and_wait().await;
    }
    let cache = open(directory.path(), 8 << 20, &memory);
    let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
    let requests = remote.requests();
    assert_eq!(scan(&store, &key, 0..4000).await, bytes);
    assert_eq!(remote.requests(), requests);
}

#[tokio::test]
async fn concurrent_reads_of_one_window_share_one_fetch() {
    let directory = tempfile::tempdir().unwrap();
    let cache = open(directory.path(), 8 << 20, &MemoryBudget::new(8 << 20));
    let (bytes, key) = fixture();
    let remote = Arc::new(ObservedStore::new(true));
    remote.put(&key, bytes.clone().into()).await.unwrap();
    let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
    assert_eq!(store.head(&key).await.unwrap().size, 4000);
    let mut first = Box::pin(scan(&store, &key, 10..20));
    assert_pending(first.as_mut()).await;
    remote.entered.acquire().await.unwrap().forget();
    let mut second = Box::pin(scan(&store, &key, 500..600));
    assert_pending(second.as_mut()).await;
    remote.release.add_permits(1);
    let (first, second) = tokio::join!(first, second);
    assert_eq!((first, second), (bytes[10..20].to_vec(), bytes[500..600].to_vec()));
    assert_eq!(remote.requested(), [0..1024]);
}

#[tokio::test]
async fn published_length_reads_only_needed_blocks_and_joins_adjacent_extents() {
    let directory = tempfile::tempdir().unwrap();
    let cache = open(directory.path(), 8 << 20, &MemoryBudget::new(8 << 20));
    let (_, key) = fixture();
    let bytes: Vec<u8> = (0..8192).map(|offset| (offset % 251) as u8).collect();
    let remote = observed(&[(&key, &bytes)]).await;
    let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();

    let point = store.reserved_reads().get_reserved_scan_range_with_length(&key, bytes.len() as u64, 10..20, ReadReservation::new(10, ())).await.unwrap();
    let scan = store.reserved_reads().get_reserved_scan_range_with_length(&key, bytes.len() as u64, 1024..4096, ReadReservation::new(3072, ())).await.unwrap();
    assert_eq!(point.as_slice(), &bytes[10..20]);
    assert_eq!(scan.as_slice(), &bytes[1024..4096]);
    assert_eq!(remote.requested(), [0..256, 1024..4096]);
    assert_eq!(remote.requests(), 2);
}

#[tokio::test]
async fn a_published_fetch_survives_cancellation_of_its_first_reader() {
    let directory = tempfile::tempdir().unwrap();
    let cache = open(directory.path(), 8 << 20, &MemoryBudget::new(8 << 20));
    let (bytes, key) = fixture();
    let remote = Arc::new(ObservedStore::new(true));
    remote.put(&key, bytes.clone().into()).await.unwrap();
    let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
    let mut first = Box::pin(store.reserved_reads().get_reserved_scan_range_with_length(&key, 4000, 10..20, ReadReservation::new(10, ())));
    assert_pending(first.as_mut()).await;
    remote.entered.acquire().await.unwrap().forget();
    let mut waiting = Box::pin(store.reserved_reads().get_reserved_scan_range_with_length(&key, 4000, 20..30, ReadReservation::new(10, ())));
    assert_pending(waiting.as_mut()).await;
    drop(first);
    remote.release.add_permits(1);
    assert_eq!(waiting.await.unwrap().as_slice(), &bytes[20..30]);
    assert_eq!(remote.requested(), [0..256]);
}

#[tokio::test]
async fn a_point_read_can_join_a_fast_fetch_while_the_same_scan_has_a_stalled_fetch() {
    let directory = tempfile::tempdir().unwrap();
    let cache = open(directory.path(), 8 << 20, &MemoryBudget::new(8 << 20));
    let (bytes, key) = fixture();
    let remote = Arc::new(ObservedStore { hold_range: Some(0..256), ..ObservedStore::new(false) });
    remote.put(&key, bytes.clone().into()).await.unwrap();
    let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
    let read = |range: Range<u64>| {
        let len = (range.end - range.start) as usize;
        store.reserved_reads().get_reserved_scan_range_with_length(&key, 4000, range, ReadReservation::new(len, ()))
    };
    read(256..768).await.unwrap();
    cache.wait_for_writes().await;
    let mut wide = Box::pin(read(0..1024));
    assert_pending(wide.as_mut()).await;
    remote.entered.acquire().await.unwrap().forget();
    let point = tokio::time::timeout(std::time::Duration::from_secs(2), read(800..807)).await.unwrap().unwrap();
    assert_eq!(point.as_slice(), &bytes[800..807]);
    assert_eq!(remote.requests(), 3);
    remote.release.add_permits(1);
    assert_eq!(wide.await.unwrap().as_slice(), &bytes[..1024]);
}

fn published_frame(bytes: &[u8], range: Range<u64>) -> FrameRange {
    FrameRange {
        digest: rtdb_types::frame_digest([&bytes[range.start as usize..range.end as usize]]),
        range,
    }
}

#[tokio::test]
async fn a_frame_is_available_while_its_range_response_is_stalled() {
    let directory = tempfile::tempdir().unwrap();
    let memory = MemoryBudget::new(8 << 20);
    let cache = open(directory.path(), 8 << 20, &memory);
    let (bytes, key) = fixture();
    let remote = Arc::new(ObservedStore { hold_second_chunk: true, ..ObservedStore::new(false) });
    remote.put(&key, Bytes::copy_from_slice(&bytes)).await.unwrap();
    let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
    let pool = BufferPool::with_metadata_budget(store, CacheBudget::new(1 << 20, &rtdb_testkit::TestHostClock), Arc::clone(&memory));
    let mut frames = pool.scan_frames(&key, 4000, None, [11..70, 70..148].map(|range| published_frame(&bytes, range)), &memory).unwrap();

    let first = tokio::time::timeout(std::time::Duration::from_secs(2), frames.next()).await.unwrap().unwrap().unwrap();
    assert_eq!(first.as_slice(), &bytes[11..70]);
    remote.entered.acquire().await.unwrap().forget();
    let point = pool.scan_frame(&key, 4000, None, published_frame(&bytes, 19..25), rtdb_keys::storage::ReadPriority::Interactive, &memory).await.unwrap();
    assert_eq!(point.as_slice(), &bytes[19..25]);
    let mut second = Box::pin(frames.next());
    assert_pending(second.as_mut()).await;
    remote.fail.store(true, Ordering::SeqCst);
    remote.release.add_permits(1);
    assert!(matches!(second.await.unwrap(), Err(Error::Task(message)) if message == "injected body failure"));
    assert_eq!(remote.requested(), [11..148]);
    drop(frames);
    cache.close_and_wait().await;
    drop(pool);
    drop(cache);

    let cache = open(directory.path(), 8 << 20, &memory);
    let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
    let pool = BufferPool::with_metadata_budget(store, CacheBudget::new(1 << 20, &rtdb_testkit::TestHostClock), Arc::clone(&memory));
    let frame = published_frame(&bytes, 11..70);
    let result = pool.scan_frame(&key, 4000, None, frame, rtdb_keys::storage::ReadPriority::Interactive, &memory).await.unwrap();
    assert_eq!(result.as_slice(), &bytes[11..70]);
    assert_eq!(remote.requests(), 1);
}

#[tokio::test]
async fn a_frame_with_the_wrong_digest_cannot_populate_the_cache() {
    let directory = tempfile::tempdir().unwrap();
    let memory = MemoryBudget::new(8 << 20);
    let cache = open(directory.path(), 8 << 20, &memory);
    let (bytes, key) = fixture();
    let remote = observed(&[(&key, &bytes)]).await;
    let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
    let pool = BufferPool::with_metadata_budget(store, CacheBudget::new(1 << 20, &rtdb_testkit::TestHostClock), Arc::clone(&memory));
    let mut invalid = published_frame(&bytes, 19..303);
    invalid.digest[0] ^= 1;
    let priority = rtdb_keys::storage::ReadPriority::Interactive;
    assert!(matches!(pool.scan_frame(&key, 4000, None, invalid, priority, &memory).await, Err(Error::Remote { .. })));
    assert_eq!(pool.scan_frame(&key, 4000, None, published_frame(&bytes, 19..303), priority, &memory)
        .await.unwrap().as_slice(), &bytes[19..303]);
    assert_eq!(remote.requested(), [19..303, 19..303]);
}

#[tokio::test]
async fn exact_frames_share_one_range_and_survive_restart() {
    let directory = tempfile::tempdir().unwrap();
    let memory = MemoryBudget::new(8 << 20);
    let (bytes, key) = fixture();
    let remote = observed(&[(&key, &bytes)]).await;
    let ranges = [11..277, 277..530, 1031..1110];
    for requests in [2, 0] {
        let cache = open(directory.path(), 8 << 20, &memory);
        let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
        let pool = BufferPool::with_metadata_budget(store, CacheBudget::new(1 << 20, &rtdb_testkit::TestHostClock), Arc::clone(&memory));
        let mut frames = pool.scan_frames(&key, 4000, None, ranges.clone().map(|range| published_frame(&bytes, range)), &memory).unwrap();
        for range in ranges.clone() {
            assert_eq!(frames.next().await.unwrap().unwrap().as_slice(), &bytes[range.start as usize..range.end as usize]);
        }
        assert!(frames.next().await.is_none());
        let point = pool.scan_frame(&key, 4000, None, published_frame(&bytes, 16..32), rtdb_keys::storage::ReadPriority::Interactive, &memory).await.unwrap();
        assert_eq!(point.as_slice(), &bytes[16..32]);
        assert_eq!(cache.traffic().misses, requests);
        cache.close_and_wait().await;
    }
    let mut requested = remote.requested();
    requested.sort_by_key(|range| range.start);
    assert_eq!(requested, [11..530, 1031..1110]);
}

#[tokio::test]
async fn a_batch_delivers_its_first_page_and_fetches_only_selected_blocks() {
    let directory = tempfile::tempdir().unwrap();
    let memory = MemoryBudget::new(8 << 20);
    let cache = open(directory.path(), 8 << 20, &memory);
    let (bytes, key) = fixture();
    let remote = Arc::new(ObservedStore { hold_range: Some(1024..1280), ..ObservedStore::new(false) });
    remote.put(&key, bytes.clone().into()).await.unwrap();
    let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
    let pool = BufferPool::with_metadata_budget(store, CacheBudget::new(1 << 20, &rtdb_testkit::TestHostClock), Arc::clone(&memory));
    let mut pages = pool.scan_ranges(&key, 4000, None, [10..20, 1030..1040], &memory).unwrap();

    let first = tokio::time::timeout(std::time::Duration::from_secs(2), pages.next()).await.unwrap().unwrap().unwrap();
    assert_eq!(first.as_slice(), &bytes[10..20]);
    remote.entered.acquire().await.unwrap().forget();
    let mut second = Box::pin(pages.next());
    assert_pending(second.as_mut()).await;
    let mut requested = remote.requested();
    requested.sort_by_key(|range| range.start);
    assert_eq!(requested, [0..256, 1024..1280]);
    remote.release.add_permits(1);
    assert_eq!(second.await.unwrap().unwrap().as_slice(), &bytes[1030..1040]);
    assert!(pages.next().await.is_none());
}

#[tokio::test]
async fn a_late_published_fetch_cannot_replace_the_fetch_that_followed_invalidation() {
    let directory = tempfile::tempdir().unwrap();
    let memory = MemoryBudget::new(8 << 20);
    let cache = open(directory.path(), 8 << 20, &memory);
    let (bytes, key) = fixture();
    let remote = Arc::new(ObservedStore { hold_all: true, ..ObservedStore::new(false) });
    remote.put(&key, bytes.clone().into()).await.unwrap();
    let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
    let read = || store.reserved_reads().get_reserved_scan_range_with_length(&key, 4000, 10..20, ReadReservation::new(10, ()));
    let mut first = Box::pin(read());
    assert_pending(first.as_mut()).await;
    remote.entered.acquire().await.unwrap().forget();

    store.forget(&key).await.unwrap();
    remote.delete(&key).await.unwrap();
    let replacement = vec![255; bytes.len()];
    remote.put(&key, Bytes::copy_from_slice(&replacement)).await.unwrap();
    let mut second = Box::pin(read());
    assert_pending(second.as_mut()).await;
    remote.entered.acquire().await.unwrap().forget();
    remote.release.add_permits(1);
    assert_eq!(first.await.unwrap().as_slice(), &bytes[10..20]);

    let mut third = Box::pin(read());
    assert_pending(third.as_mut()).await;
    remote.release.add_permits(1);
    let (second, third) = tokio::join!(second, third);
    assert_eq!(second.unwrap().as_slice(), &replacement[10..20]);
    assert_eq!(third.unwrap().as_slice(), &replacement[10..20]);
    cache.close_and_wait().await;
    drop(store);
    drop(cache);
    assert_eq!(remote.requested(), [0..256, 0..256]);

    let cache = open(directory.path(), 8 << 20, &memory);
    let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
    assert_eq!(store.reserved_reads().get_reserved_scan_range_with_length(&key, 4000, 10..20, ReadReservation::new(10, ()))
        .await.unwrap().as_slice(), &replacement[10..20]);
    assert_eq!(remote.requests(), 2);
}

#[tokio::test]
async fn a_full_retained_index_still_shares_active_coverage() {
    let directory = tempfile::tempdir().unwrap();
    let memory = MemoryBudget::new(8 << 10);
    let cache = open(directory.path(), 8 << 20, &memory);
    let (bytes, key) = fixture();
    let remote = Arc::new(ObservedStore { hold_range: Some(512..768), ..ObservedStore::new(false) });
    remote.put(&key, bytes.clone().into()).await.unwrap();
    let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
    let read = |range| store.reserved_reads().get_reserved_scan_range_with_length(&key, 4000, range, ReadReservation::new(10, ()));
    read(0..10).await.unwrap();
    read(256..266).await.unwrap();
    cache.wait_for_writes().await;

    let mut first = Box::pin(read(520..530));
    assert_pending(first.as_mut()).await;
    remote.entered.acquire().await.unwrap().forget();
    let mut second = Box::pin(read(530..540));
    assert_pending(second.as_mut()).await;
    drop(first);
    remote.release.add_permits(1);
    assert_eq!(second.await.unwrap().as_slice(), &bytes[530..540]);
    assert_eq!(remote.requested(), [0..256, 256..512, 512..768]);
    assert!(memory.used_bytes() <= memory.limit_bytes() / 16);
}

#[tokio::test]
async fn a_published_fetch_dropped_while_queued_never_reaches_the_provider() {
    let directory = tempfile::tempdir().unwrap();
    let cache = open(directory.path(), 8 << 20, &MemoryBudget::new(8 << 20));
    let (_, key) = fixture();
    let remote = Arc::new(ObservedStore { hold_all: true, ..ObservedStore::new(false) });
    remote.put(&key, Bytes::from(vec![42; 8192])).await.unwrap();
    let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
    let reads: Vec<_> = (0..16).map(|block| {
        let key = key.clone();
        let store = store.clone();
        let start = block * 256;
        tokio::spawn(async move {
            store.reserved_reads().get_reserved_scan_range_with_length(&key, 8192, start..start + 1, ReadReservation::new(1, ())).await.unwrap()
        })
    }).collect();
    remote.entered.acquire_many(16).await.unwrap().forget();

    let mut withdrawn = Box::pin(store.reserved_reads().get_reserved_scan_range_with_length(&key, 8192, 4096..4097, ReadReservation::new(1, ())));
    assert_pending(withdrawn.as_mut()).await;
    tokio::task::yield_now().await;
    drop(withdrawn);
    remote.release.add_permits(16);
    for read in reads { assert_eq!(read.await.unwrap().as_slice(), &[42]); }
    cache.close_and_wait().await;
    assert_eq!(remote.requests(), 16);
}

#[tokio::test]
async fn published_reads_use_the_scheduler_selected_at_assembly() {
    use rtdb_keys::storage::{IoRegion, disk_cache::TransferAdmission};

    for (admission, in_flight) in [(TransferAdmission::Cache, 16), (TransferAdmission::Provider, 32)] {
        let directory = tempfile::tempdir().unwrap();
        let cache = open(directory.path(), 8 << 20, &MemoryBudget::new(8 << 20));
        let (_, key) = fixture();
        let bytes: Vec<u8> = (0..8192).map(|offset| (offset % 251) as u8).collect();
        let remote = Arc::new(ObservedStore { hold_all: true, ..ObservedStore::new(false) });
        remote.put(&key, Bytes::copy_from_slice(&bytes)).await.unwrap();
        let store = cache.scope_in(ObjectKey::new("db").unwrap(), remote.clone(), IoRegion::new(), admission).unwrap();
        let reads: Vec<_> = (0..32).map(|block| {
            let key = key.clone();
            let store = store.clone();
            let start = block * 256;
            tokio::spawn(async move {
                store.reserved_reads().get_reserved_scan_range_with_length(&key, 8192, start..start + 1, ReadReservation::new(1, ())).await.unwrap()
            })
        }).collect();

        let arrived = tokio::time::timeout(std::time::Duration::from_secs(5), remote.entered.acquire_many(in_flight)).await.unwrap().unwrap();
        arrived.forget();
        assert!(tokio::time::timeout(std::time::Duration::from_millis(50), remote.entered.acquire()).await.is_err());
        remote.release.add_permits(32);
        for (block, read) in reads.into_iter().enumerate() {
            assert_eq!(read.await.unwrap().as_slice(), &bytes[block * 256..block * 256 + 1]);
        }
        assert_eq!(remote.requests(), 32);
        cache.close_and_wait().await;
    }
}

#[tokio::test]
async fn versioned_ranges_survive_restart_and_invalidation_excludes_all_versions() {
    let directory = tempfile::tempdir().unwrap();
    let memory = MemoryBudget::new(8 << 20);
    let (bytes, key) = fixture();
    let remote = observed(&[(&key, &bytes)]).await;
    let first = rtdb_types::PhysicalObjectVersion {
        namespace: rtdb_types::S3ObjectNamespace { bucket: "test".into(), endpoint: None, region: None },
        key: key.to_string(), version: "first".into(),
    };
    let second = rtdb_types::PhysicalObjectVersion { version: "second".into(), ..first.clone() };
    let read = |store: Arc<dyn ObjectStore>, version: rtdb_types::PhysicalObjectVersion| {
        let key = key.clone();
        async move {
            store.reserved_reads().get_reserved_versioned_scan_range(&key, &version, 4000, 10..20, ReadReservation::new(10, ())).await
        }
    };

    {
        let cache = open(directory.path(), 8 << 20, &memory);
        let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
        *remote.version.lock().unwrap() = Some(first.clone());
        assert_eq!(read(store.clone(), first.clone()).await.unwrap().as_slice(), &bytes[10..20]);
        assert!(matches!(read(store.clone(), second.clone()).await, Err(Error::Remote { .. })));
        *remote.version.lock().unwrap() = Some(second.clone());
        assert_eq!(read(store, second.clone()).await.unwrap().as_slice(), &bytes[10..20]);
        cache.close_and_wait().await;
    }
    {
        let cache = open(directory.path(), 8 << 20, &memory);
        let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
        let requests = remote.requests();
        assert_eq!(read(store.clone(), first.clone()).await.unwrap().as_slice(), &bytes[10..20]);
        assert_eq!(read(store.clone(), second.clone()).await.unwrap().as_slice(), &bytes[10..20]);
        assert_eq!(remote.requests(), requests);
        store.forget(&key).await.unwrap();
        cache.close_and_wait().await;
    }
    let cache = open(directory.path(), 8 << 20, &memory);
    let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
    let requests = remote.requests();
    assert!(matches!(read(store.clone(), first).await, Err(Error::Remote { .. })));
    assert_eq!(read(store, second).await.unwrap().as_slice(), &bytes[10..20]);
    assert_eq!(remote.requests(), requests + 2);
}

#[tokio::test]
async fn a_waiting_read_fetches_the_full_missing_extent_after_invalidation() {
    let directory = tempfile::tempdir().unwrap();
    let cache = open(directory.path(), 8 << 20, &MemoryBudget::new(8 << 20));
    let (_, key) = fixture();
    let bytes: Vec<u8> = (0..4352).map(|offset| (offset % 251 + 1) as u8).collect();
    let remote = Arc::new(ObservedStore::new(true));
    remote.put(&key, bytes.clone().into()).await.unwrap();
    let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
    assert_eq!(store.head(&key).await.unwrap().size, 4352);

    let mut first = Box::pin(scan(&store, &key, 2048..2049));
    assert_pending(first.as_mut()).await;
    let mut waiting = Box::pin(scan(&store, &key, 2049..4095));
    assert_pending(waiting.as_mut()).await;
    assert_eq!(remote.requested(), [2048..3072, 3072..3328]);

    store.forget(&key).await.unwrap();
    drop(first);

    assert_eq!(waiting.await, bytes[2049..4095]);
    assert_eq!(remote.requested(), [2048..3072, 3072..3328, 2048..3072, 3072..4096]);
}

#[tokio::test]
async fn deleting_or_forgetting_an_object_drops_its_blocks_and_only_its_own_and_a_reopen_does_not_recover_them() {
    let directory = tempfile::tempdir().unwrap();
    let memory = MemoryBudget::new(8 << 20);
    let (bytes, key) = fixture();
    let sibling = ObjectKey::new("tables/docs/data/file.arrow2").unwrap();
    let deleted = ObjectKey::new("tables/docs/data/deleted.arrow").unwrap();
    let remote = observed(&[(&key, &bytes), (&sibling, &bytes), (&deleted, &bytes)]).await;
    {
        let cache = open(directory.path(), 8 << 20, &memory);
        let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
        for object in [&key, &sibling, &deleted] { scan(&store, object, 0..10).await; }
        cache.wait_for_writes().await;
        store.forget(&key).await.unwrap();
        let requests = remote.requests();
        assert_eq!(scan(&store, &key, 0..10).await, bytes[0..10]);
        assert_eq!(remote.requests(), requests + 2, "a forgotten object's size and blocks are fetched again");
        store.forget(&key).await.unwrap();
        store.delete(&deleted).await.unwrap();
        assert!(matches!(store.reserved_reads().get_reserved_scan_range(&deleted, 0..10, ReadReservation::new(10, ())).await, Err(Error::MissingObject(_))));
        cache.close_and_wait().await;
    }
    let cache = open(directory.path(), 8 << 20, &memory);
    let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
    let requests = remote.requests();
    scan(&store, &sibling, 0..10).await;
    assert_eq!(remote.requests(), requests, "another object keeps its blocks");
    scan(&store, &key, 0..10).await;
    assert_eq!(remote.requests(), requests + 2, "a tombstone keeps a forgotten object's blocks from being recovered");
    assert!(matches!(store.reserved_reads().get_reserved_scan_range(&deleted, 0..10, ReadReservation::new(10, ())).await, Err(Error::MissingObject(_))),
        "nor a deleted one's");
}

#[tokio::test]
async fn a_block_whose_bytes_changed_on_disk_is_read_from_the_provider_and_fetched_again() {
    let directory = tempfile::tempdir().unwrap();
    let memory = MemoryBudget::new(8 << 20);
    let (_, key) = fixture();
    let bytes: Vec<u8> = (0..4000u64).map(|offset| (offset.wrapping_mul(2_654_435_761) >> 13) as u8).collect();
    let remote = observed(&[(&key, &bytes)]).await;
    {
        let cache = open(directory.path(), 8 << 20, &memory);
        let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
        scan(&store, &key, 0..2048).await;
        cache.close_and_wait().await;
    }
    let regions: Vec<_> = std::fs::read_dir(directory.path().join("regions")).unwrap().map(|item| item.unwrap().path()).collect();
    let (path, mut region, block) = regions.into_iter().find_map(|path| {
        let region = std::fs::read(&path).unwrap();
        region.windows(256).position(|window| window == &bytes[256..512]).map(|block| (path, region, block))
    }).unwrap();
    region[block + 100] ^= 0xff;
    std::fs::write(&path, &region).unwrap();

    let cache = open(directory.path(), 8 << 20, &memory);
    let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
    assert_eq!(scan(&store, &key, 1500..1600).await, bytes[1500..1600]);
    assert_eq!(remote.requested().len(), 2, "an intact block is read without checking the others");
    assert_eq!(scan(&store, &key, 300..310).await, bytes[300..310]);
    assert_eq!(remote.requested()[2..], [300..310], "the changed block sends the read to the provider");
    assert_eq!(scan(&store, &key, 300..310).await, bytes[300..310]);
    assert_eq!(remote.requested()[3..], [0..1024], "its extent was dropped and is fetched again");
}

#[tokio::test]
async fn regions_fit_the_capacity_and_a_window_read_again_outlives_a_stream_of_windows_read_once() {
    let directory = tempfile::tempdir().unwrap();
    let maximum = 64 << 10;
    let memory = MemoryBudget::new(8 << 20);
    let cache = open(directory.path(), maximum, &memory);
    let key = ObjectKey::new("tables/docs/data/large.arrow").unwrap();
    let bytes: Vec<u8> = (0..1u64 << 20).map(|offset| (offset / 1024) as u8).collect();
    let remote = observed(&[(&key, &bytes)]).await;
    let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
    scan(&store, &key, 0..10).await;
    cache.wait_for_writes().await;
    scan(&store, &key, 0..10).await;
    for window in 1..400u64 {
        let at = window * 1024;
        assert_eq!(scan(&store, &key, at..at + 10).await, bytes[at as usize..at as usize + 10]);
        if window % 8 == 0 { cache.wait_for_writes().await; }
    }
    cache.wait_for_writes().await;
    assert!(cache.stats().used_bytes <= maximum, "{:?}", cache.stats());
    let requests = remote.requests();
    assert_eq!(scan(&store, &key, 0..10).await, bytes[0..10]);
    assert_eq!(remote.requests(), requests, "the window read twice moved to main");
    scan(&store, &key, 1024..1034).await;
    assert_eq!(remote.requests(), requests + 1, "an early window read once was evicted");
}

#[tokio::test]
async fn the_index_holds_at_most_a_sixteenth_of_the_cache_memory_and_reopens_within_it() {
    let directory = tempfile::tempdir().unwrap();
    let memory = MemoryBudget::new(64 << 10);
    let key = ObjectKey::new("tables/docs/data/large.arrow").unwrap();
    let remote = observed(&[(&key, &[7; 64 << 10])]).await;
    {
        let cache = open(directory.path(), 8 << 20, &memory);
        let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
        for window in 0..64 {
            scan(&store, &key, window * 1024..window * 1024 + 1).await;
            cache.wait_for_writes().await;
        }
        assert!(memory.used_bytes() <= memory.limit_bytes() / 16, "{} bytes of metadata", memory.used_bytes());
        let requests = remote.requests();
        scan(&store, &key, 0..1).await;
        assert_eq!(remote.requests(), requests, "the first windows are funded");
        scan(&store, &key, 62 * 1024..62 * 1024 + 1).await;
        assert_eq!(remote.requests(), requests + 1, "a window past the share is read without being kept");
        cache.close_and_wait().await;
    }
    let cache = open(directory.path(), 8 << 20, &memory);
    assert!(memory.used_bytes() <= memory.limit_bytes() / 16, "{} bytes of metadata", memory.used_bytes());
    let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
    let requests = remote.requests();
    scan(&store, &key, 0..1).await;
    assert_eq!(remote.requests(), requests);
}

#[tokio::test]
async fn forgetting_an_object_while_its_window_is_fetched_keeps_no_copy() {
    let directory = tempfile::tempdir().unwrap();
    let cache = open(directory.path(), 8 << 20, &MemoryBudget::new(8 << 20));
    let (bytes, key) = fixture();
    let remote = Arc::new(ObservedStore::new(true));
    remote.put(&key, bytes.clone().into()).await.unwrap();
    let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
    assert_eq!(store.head(&key).await.unwrap().size, 4000);
    let mut read = Box::pin(scan(&store, &key, 0..10));
    assert_pending(read.as_mut()).await;
    remote.entered.acquire().await.unwrap().forget();
    store.forget(&key).await.unwrap();
    remote.release.add_permits(1);
    assert_eq!(read.await, bytes[0..10]);
    cache.wait_for_writes().await;
    let requests = remote.requests();
    scan(&store, &key, 0..10).await;
    assert_eq!(remote.requests(), requests + 2, "neither the size nor the window was kept");
}

#[tokio::test]
async fn a_provider_without_ranged_reads_is_fetched_whole_once() {
    let directory = tempfile::tempdir().unwrap();
    let cache = open(directory.path(), 8 << 20, &MemoryBudget::new(8 << 20));
    let (bytes, key) = fixture();
    let remote = Arc::new(ObservedStore::whole_objects_only());
    remote.put(&key, bytes.clone().into()).await.unwrap();
    let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
    assert_eq!(store.read_object(&key, ObjectRead::Range(10..20)).await.unwrap().as_ref(), &bytes[10..20]);
    assert_eq!(store.read_object(&key, ObjectRead::Whole).await.unwrap().as_ref(), &bytes[..]);
    assert_eq!(scan(&store, &key, 3000..3100).await, bytes[3000..3100]);
    assert_eq!((remote.heads.load(Ordering::SeqCst), remote.requested()), (1, vec![0..4000]));
}

#[tokio::test]
async fn an_upload_through_the_cache_is_read_back_without_the_provider() {
    let directory = tempfile::tempdir().unwrap();
    let cache = open(directory.path(), 8 << 20, &MemoryBudget::new(8 << 20));
    let (bytes, key) = fixture();
    let remote = Arc::new(ObservedStore::new(false));
    let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
    let source = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(source.path(), &bytes).unwrap();
    store.put_file(&key, source.path()).await.unwrap();
    assert_eq!(scan(&store, &key, 0..4000).await, bytes);
    assert_eq!(store.head(&key).await.unwrap().size, 4000);
    assert_eq!(remote.requests(), 0);
    assert_eq!(cache.traffic().network_write_bytes, 4000);
}

#[tokio::test]
async fn a_reopen_with_another_geometry_reads_no_block_of_the_old_one() {
    let directory = tempfile::tempdir().unwrap();
    let memory = MemoryBudget::new(8 << 20);
    let (bytes, key) = fixture();
    let remote = observed(&[(&key, &bytes)]).await;
    {
        let cache = open(directory.path(), 8 << 20, &memory);
        let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
        scan(&store, &key, 0..4000).await;
        cache.close_and_wait().await;
    }
    let cache = DiskCache::open_with(directory.path(), 8 << 20, Arc::clone(&memory), Geometry { block_bytes: 128, extent_bytes: 1024 }, &rtdb_testkit::TestHostClock).unwrap();
    assert_eq!(cache.stats().used_bytes, 0);
    let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
    assert_eq!(scan(&store, &key, 1500..1600).await, bytes[1500..1600]);
}

#[tokio::test]
async fn an_object_with_kept_blocks_answers_its_size_after_reopen_until_it_is_forgotten() {
    let directory = tempfile::tempdir().unwrap();
    let memory = MemoryBudget::new(8 << 20);
    let (bytes, key) = fixture();
    let remote = observed(&[(&key, &bytes)]).await;
    {
        let cache = open(directory.path(), 8 << 20, &memory);
        let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
        assert_eq!(store.head(&key).await.unwrap().size, 4000);
        assert_eq!(store.head(&key).await.unwrap().size, 4000);
        cache.close_and_wait().await;
    }
    let cache = open(directory.path(), 8 << 20, &memory);
    let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
    assert_eq!(store.head(&key).await.unwrap().size, 4000);
    assert_eq!(scan(&store, &key, 3990..4000).await, bytes[3990..4000]);
    assert_eq!(remote.requests(), 1);
    store.forget(&key).await.unwrap();
    assert_eq!(store.head(&key).await.unwrap().size, 4000);
    assert_eq!(remote.requests(), 2);
}

#[tokio::test]
async fn opening_removes_earlier_layouts_and_nothing_else_and_holds_the_directory() {
    let directory = tempfile::tempdir().unwrap();
    for path in [".tmp/.owner-lock", ".tmp/staged", "c1/0123/tables/file.arrow", "~rtdb-store-ab/0/file", ".ranges/db/a", ".blocks/tombstones", "kept/by/someone"] {
        let path = directory.path().join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, b"bytes").unwrap();
    }
    let cache = DiskCache::open(directory.path(), 8 << 20, MemoryBudget::new(8 << 20), &rtdb_testkit::TestHostClock).unwrap();
    let mut left: Vec<_> = std::fs::read_dir(directory.path()).unwrap().map(|item| item.unwrap().file_name().into_string().unwrap()).collect();
    left.sort();
    assert_eq!(left, [".lock", "kept", "regions", "tombstones"]);
    assert!(DiskCache::open(directory.path(), 8 << 20, MemoryBudget::new(8 << 20), &rtdb_testkit::TestHostClock).is_err(), "the directory has one owner");
    cache.close_and_wait().await;
}

#[tokio::test]
async fn a_cache_too_small_for_a_region_keeps_nothing_and_reads_through() {
    let directory = tempfile::tempdir().unwrap();
    let cache = DiskCache::open(directory.path(), 1000, MemoryBudget::new(8 << 20), &rtdb_testkit::TestHostClock).unwrap();
    let (bytes, key) = fixture();
    let remote = observed(&[(&key, &bytes)]).await;
    let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
    assert_eq!(scan(&store, &key, 0..10).await, bytes[0..10]);
    assert_eq!(scan(&store, &key, 0..10).await, bytes[0..10]);
    assert_eq!(remote.requested(), [0..10, 0..10]);
    assert_eq!(cache.stats().used_bytes, 0);
}

#[tokio::test]
async fn database_scopes_keep_equal_remote_keys_separate_and_return_charged_ranges() {
    let directory = tempfile::tempdir().unwrap();
    let memory = MemoryBudget::new(4 * 1024 * 1024);
    let cache = open(directory.path(), 8 << 20, &memory);
    let first = Arc::new(MemoryStore::default());
    let second = Arc::new(MemoryStore::default());
    let key = ObjectKey::new("same").unwrap();
    first.put(&key, Bytes::from_static(b"first")).await.unwrap();
    second.put(&key, Bytes::from_static(b"other")).await.unwrap();
    let a = cache.scope(ObjectKey::new("first/0").unwrap(), first).unwrap();
    let b = cache.scope(ObjectKey::new("second/0").unwrap(), second).unwrap();
    let first = a.read_object(&key, ObjectRead::Range(1..4)).await.unwrap();
    assert_eq!(first.as_ref(), b"irs");
    assert_eq!(b.read_object(&key, ObjectRead::Whole).await.unwrap().as_ref(), b"other");
    cache.wait_for_writes().await;
    let retained = memory.used_bytes();
    let cloned = first.clone();
    drop(first);
    assert_eq!(memory.used_bytes(), retained);
    drop(cloned);
    assert!(memory.used_bytes() <= retained - 3, "the read's charge, and that of any extent it was cut from, is released");
    assert!(matches!(a.read_object(&key, ObjectRead::Range(0..6)).await, Err(Error::InvalidRange { .. })));
    assert!(a.reserved_reads().get_reserved_range(&key, 0..4, ReadReservation::new(3, ())).await.is_err());
}

#[tokio::test]
async fn a_fresh_read_bypasses_the_cache() {
    let directory = tempfile::tempdir().unwrap();
    let cache = open(directory.path(), 8 << 20, &MemoryBudget::new(4 << 20));
    let remote = observed(&[]).await;
    let store = cache.scope(ObjectKey::new("db/0").unwrap(), remote.clone()).unwrap();
    let key = ObjectKey::new("derived/page").unwrap();
    remote.put(&key, Bytes::from_static(b"page")).await.unwrap();
    assert_eq!(store.read_object(&key, ObjectRead::Fresh).await.unwrap().as_ref(), b"page");
    cache.wait_for_writes().await;
    assert_eq!(cache.stats().used_bytes, 0);
    remote.delete(&key).await.unwrap();
    assert!(matches!(store.read_object(&key, ObjectRead::Fresh).await, Err(Error::MissingObject(_))));
}

#[tokio::test]
async fn fresh_head_observes_provider_deletion_while_cached_reads_survive() {
    let directory = tempfile::tempdir().unwrap();
    let cache = open(directory.path(), 8 << 20, &MemoryBudget::new(4 << 20));
    let database = rtdb_keys::storage::IoRegion::new();
    let remote = Arc::new(ObservedStore::new(false));
    let store = cache.scope_in(ObjectKey::new("db/0").unwrap(), remote.clone(), database.clone(), rtdb_keys::storage::disk_cache::TransferAdmission::Cache).unwrap();
    let key = ObjectKey::new("table/data.arrow").unwrap();
    remote.put(&key, Bytes::from_static(b"data")).await.unwrap();
    assert_eq!(store.read_object(&key, ObjectRead::Whole).await.unwrap().as_ref(), b"data");
    let requests = remote.requests();
    let cached = store.head(&key).await.unwrap();
    assert_eq!(store.head_fresh(&key).await.unwrap(), cached);
    remote.delete(&key).await.unwrap();
    assert!(matches!(store.head_fresh(&key).await, Err(Error::MissingObject(missing)) if missing == key.as_str()));
    assert_eq!(store.head(&key).await.unwrap(), cached);
    assert_eq!(store.read_object(&key, ObjectRead::Whole).await.unwrap().as_ref(), b"data");
    assert_eq!(remote.requests(), requests);

    database.close_and_wait().await;
    assert!(matches!(store.head_fresh(&key).await, Err(Error::Closed(_))));
    assert_eq!(remote.fresh_heads.load(Ordering::SeqCst), 2);
    cache.close_and_wait().await;
}

#[tokio::test]
async fn close_cancels_a_read_waiting_on_the_provider_and_releases_its_memory() {
    let directory = tempfile::tempdir().unwrap();
    let memory = MemoryBudget::new(4 << 20);
    let cache = open(directory.path(), 8 << 20, &memory);
    let remote = Arc::new(ObservedStore::new(true));
    let (bytes, key) = fixture();
    remote.put(&key, bytes.into()).await.unwrap();
    let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
    assert_eq!(store.head(&key).await.unwrap().size, 4000);
    let mut read = Box::pin(scan_result(&store, &key, 0..10));
    assert_pending(read.as_mut()).await;
    remote.entered.acquire().await.unwrap().forget();
    let ((), read) = tokio::join!(cache.close_and_wait(), read);
    assert!(matches!(read, Err(Error::Closed(_))));
    drop(store);
    drop(cache);
    assert_eq!(memory.used_bytes(), 0);
}

async fn scan_result(store: &Arc<dyn ObjectStore>, key: &ObjectKey, range: Range<u64>) -> Result<Vec<u8>> {
    let length = (range.end - range.start) as usize;
    Ok(store.reserved_reads().get_reserved_scan_range(key, range, ReadReservation::new(length, ())).await?.as_slice().to_vec())
}

#[tokio::test]
async fn traffic_counts_fetches_network_reads_and_writes_and_pool_misses() {
    let directory = tempfile::tempdir().unwrap();
    let cache = open(directory.path(), 8 << 20, &MemoryBudget::new(4 << 20));
    let remote = Arc::new(MemoryStore::default());
    let store = cache.scope(ObjectKey::new("db/0").unwrap(), remote.clone()).unwrap();
    let fetched = ObjectKey::new("table/fetched.arrow").unwrap();
    remote.put(&fetched, Bytes::from_static(b"twelve bytes")).await.unwrap();
    assert_eq!(cache.traffic(), rtdb_keys::storage::disk_cache::DiskCacheTraffic::default());

    assert_eq!(store.read_object(&fetched, ObjectRead::Whole).await.unwrap().as_ref(), b"twelve bytes");
    assert_eq!(store.read_object(&fetched, ObjectRead::Whole).await.unwrap().as_ref(), b"twelve bytes");
    let traffic = cache.traffic();
    assert_eq!((traffic.misses, traffic.network_read_bytes, traffic.unkept_bytes), (1, 12, 0), "the tail that answered the size held the whole object");

    store.put(&ObjectKey::new("table/put").unwrap(), Bytes::from_static(b"four")).await.unwrap();
    let source = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(source.path(), b"arrow file").unwrap();
    store.put_file(&ObjectKey::new("table/uploaded.arrow").unwrap(), source.path()).await.unwrap();
    assert_eq!(cache.traffic().network_write_bytes, 14);

    let budget = CacheBudget::new(1 << 20, &rtdb_testkit::TestHostClock);
    let pool = BufferPool::with_budget(store, Arc::clone(&budget));
    assert_eq!(pool.read_object(&fetched, ObjectRead::Whole).await.unwrap().as_slice(), b"twelve bytes");
    assert_eq!(pool.read_object(&fetched, ObjectRead::Whole).await.unwrap().as_slice(), b"twelve bytes");
    assert_eq!(budget.misses(), 1, "the second read is served from memory");
}

fn copy_directory(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for item in std::fs::read_dir(from).unwrap() {
        let item = item.unwrap();
        if item.file_type().unwrap().is_dir() { copy_directory(&item.path(), &to.join(item.file_name())); } else { std::fs::copy(item.path(), to.join(item.file_name())).unwrap(); }
    }
}

#[tokio::test]
async fn a_region_cut_or_damaged_anywhere_reopens_to_correct_reads() {
    let written = tempfile::tempdir().unwrap();
    let memory = MemoryBudget::new(8 << 20);
    let (_, key) = fixture();
    let bytes: Vec<u8> = (0..4000u64).map(|offset| (offset.wrapping_mul(2_654_435_761) >> 13) as u8).collect();
    let remote = observed(&[(&key, &bytes)]).await;
    {
        let cache = open(written.path(), 8 << 20, &memory);
        let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
        scan(&store, &key, 0..3000).await;
        cache.close_and_wait().await;
    }
    let region = std::fs::read_dir(written.path().join("regions")).unwrap().map(|item| item.unwrap().path())
        .max_by_key(|path| std::fs::metadata(path).unwrap().len()).unwrap();
    let length = std::fs::metadata(&region).unwrap().len();
    for (step, damage) in (0..length).step_by(29).enumerate() {
        let copy = tempfile::tempdir().unwrap();
        copy_directory(written.path(), copy.path());
        let damaged = copy.path().join("regions").join(region.file_name().unwrap());
        let mut contents = std::fs::read(&damaged).unwrap();
        if step % 2 == 0 { contents.truncate(damage as usize); } else { contents[damage as usize] ^= 0x5a; }
        std::fs::write(&damaged, contents).unwrap();
        let cache = open(copy.path(), 8 << 20, &memory);
        let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
        assert_eq!(scan(&store, &key, 0..4000).await, bytes, "damage at byte {damage} of {length}");
        cache.close_and_wait().await;
    }
}

async fn charged_scan(store: &Arc<dyn ObjectStore>, memory: &Arc<MemoryBudget>, key: &ObjectKey, range: Range<u64>) -> rtdb_keys::storage::RetainedBytes {
    let length = (range.end - range.start) as usize;
    store.reserved_reads().get_reserved_scan_range(key, range, ReadReservation::new(length, memory.reserve(length).unwrap())).await.unwrap()
}

#[tokio::test]
async fn a_read_within_one_extent_keeps_that_extent_or_its_covering_blocks_and_a_read_across_extents_keeps_only_its_bytes() {
    let directory = tempfile::tempdir().unwrap();
    let memory = MemoryBudget::new(8 << 20);
    let (bytes, key) = fixture();
    let remote = observed(&[(&key, &bytes)]).await;
    let cache = open(directory.path(), 8 << 20, &memory);
    let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
    assert_eq!(store.head(&key).await.unwrap().size, 4000);

    let (fetched, small) = (charged_scan(&store, &memory, &key, 10..1000).await, charged_scan(&store, &memory, &key, 1000..1010).await);
    assert_eq!((fetched.as_slice(), small.as_slice()), (&bytes[10..1000], &bytes[1000..1010]));
    cache.wait_for_writes().await;
    let held = memory.used_bytes();
    drop(small);
    assert_eq!(held - memory.used_bytes(), 10, "a small share of an extent is copied");
    let held = memory.used_bytes();
    drop(fetched);
    assert_eq!(held - memory.used_bytes(), 990 + 1024, "a read served from most of an extent keeps that extent until it is dropped");

    let before = memory.used_bytes();
    let (kept, small) = (charged_scan(&store, &memory, &key, 300..500).await, charged_scan(&store, &memory, &key, 600..610).await);
    assert_eq!((kept.as_slice(), small.as_slice()), (&bytes[300..500], &bytes[600..610]));
    assert_eq!(memory.used_bytes() - before, 256 + 10, "a disk hit keeps its covering block, the excess funded from the cache, unless it is a small share of it");
    drop((kept, small));
    assert_eq!(memory.used_bytes(), before);

    let across = charged_scan(&store, &memory, &key, 1000..1100).await;
    assert_eq!(across.as_slice(), &bytes[1000..1100]);
    drop(across);
    cache.wait_for_writes().await;
    let before = memory.used_bytes();
    let assembled = charged_scan(&store, &memory, &key, 1000..1100).await;
    assert_eq!(assembled.as_slice(), &bytes[1000..1100]);
    assert_eq!(memory.used_bytes() - before, 100, "a read across two kept extents is assembled into its own bytes");
    drop(assembled);
    assert_eq!(memory.used_bytes(), before);
    assert_eq!(remote.requested(), [0..1024, 1024..2048]);
    cache.close_and_wait().await;
}

#[tokio::test]
async fn two_claims_on_one_key_through_the_cache_reach_the_provider_and_exactly_one_wins() {
    let directory = tempfile::tempdir().unwrap();
    let memory = MemoryBudget::new(8 << 20);
    let remote = observed(&[]).await;
    let cache = open(directory.path(), 8 << 20, &memory);
    let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
    let key = ObjectKey::new("ledger/0000000000000001").unwrap();
    let (first, second) = tokio::join!(
        store.put_if(&key, Bytes::from_static(b"first"), rtdb_store::Condition::Absent),
        store.put_if(&key, Bytes::from_static(b"second"), rtdb_store::Condition::Absent),
    );
    let winner: &[u8] = match (first, second) {
        (Ok(rtdb_store::PutOutcome::Applied(_)), Ok(rtdb_store::PutOutcome::Conflict)) => b"first",
        (Ok(rtdb_store::PutOutcome::Conflict), Ok(rtdb_store::PutOutcome::Applied(_))) => b"second",
        outcome => panic!("exactly one claim must win: {outcome:?}"),
    };
    assert_eq!(remote.inner.read_object(&key, ObjectRead::Whole).await.unwrap().as_ref(), winner, "the provider holds the winner's bytes");
    assert_eq!(store.read_object(&key, ObjectRead::Whole).await.unwrap().as_ref(), winner, "the cache serves the provider's bytes, not the loser's");
    assert!(matches!(store.put_if(&key, Bytes::copy_from_slice(winner), rtdb_store::Condition::Absent).await,
        Ok(rtdb_store::PutOutcome::Conflict)), "a won claim does not let a later claim of the same bytes win");
    cache.close_and_wait().await;
}

#[tokio::test]
async fn a_claim_after_a_cached_miss_loses_to_a_writer_that_created_the_key_at_the_provider() {
    let directory = tempfile::tempdir().unwrap();
    let memory = MemoryBudget::new(8 << 20);
    let remote = observed(&[]).await;
    let cache = open(directory.path(), 8 << 20, &memory);
    let store = cache.scope(ObjectKey::new("db").unwrap(), remote.clone()).unwrap();
    let key = ObjectKey::new("ledger/0000000000000002").unwrap();
    assert!(store.read_object(&key, ObjectRead::Whole).await.is_err(), "the key is absent before the other writer creates it");
    remote.inner.put_if(&key, Bytes::from_static(b"other"), rtdb_store::Condition::Absent).await.unwrap();
    assert!(matches!(store.put_if(&key, Bytes::from_static(b"mine"), rtdb_store::Condition::Absent).await,
        Ok(rtdb_store::PutOutcome::Conflict)), "the claim is decided at the provider, not by the earlier miss");
    assert_eq!(store.read_object(&key, ObjectRead::Whole).await.unwrap().as_ref(), b"other");
    cache.close_and_wait().await;
}

#[tokio::test]
async fn a_fresh_read_reaches_the_provider_where_a_cached_read_does_not() {
    let directory = tempfile::tempdir().unwrap();
    let cache = open(directory.path(), 8 << 20, &MemoryBudget::new(4 << 20));
    let (bytes, key) = fixture();
    let remote = observed(&[(&key, &bytes)]).await;
    let store = cache.scope(ObjectKey::new("db/0").unwrap(), remote.clone()).unwrap();
    assert_eq!(store.read_object(&key, ObjectRead::Whole).await.unwrap().as_ref(), &bytes[..]);
    cache.wait_for_writes().await;
    let requests = remote.requests();
    assert_eq!(store.read_object(&key, ObjectRead::Whole).await.unwrap().as_ref(), &bytes[..]);
    assert_eq!(remote.requests(), requests, "the cached read is served from kept blocks");
    assert_eq!(store.read_object(&key, ObjectRead::Fresh).await.unwrap().as_ref(), &bytes[..]);
    assert!(remote.requests() > requests, "the fresh read asks the provider");
}

#[tokio::test]
async fn a_ranged_read_through_the_cache_returns_exactly_its_range_and_later_reads_inside_it_need_no_request() {
    let directory = tempfile::tempdir().unwrap();
    let cache = open(directory.path(), 8 << 20, &MemoryBudget::new(4 << 20));
    let (bytes, key) = fixture();
    let remote = observed(&[(&key, &bytes)]).await;
    let store = cache.scope(ObjectKey::new("db/0").unwrap(), remote.clone()).unwrap();
    assert_eq!(store.read_object(&key, ObjectRead::Range(10..20)).await.unwrap().as_ref(), &bytes[10..20]);
    cache.wait_for_writes().await;
    let requests = remote.requests();
    assert_eq!(store.read_object(&key, ObjectRead::Range(12..18)).await.unwrap().as_ref(), &bytes[12..18]);
    assert_eq!(remote.requests(), requests);
    assert!(matches!(store.read_object(&key, ObjectRead::Range(3990..4001)).await, Err(Error::InvalidRange { .. })));
}

#[tokio::test]
async fn an_observed_read_through_the_cache_asks_the_provider_and_carries_its_version() {
    let directory = tempfile::tempdir().unwrap();
    let cache = open(directory.path(), 8 << 20, &MemoryBudget::new(4 << 20));
    let (bytes, key) = fixture();
    let remote = observed(&[(&key, &bytes)]).await;
    let version = rtdb_types::PhysicalObjectVersion {
        namespace: rtdb_types::S3ObjectNamespace { bucket: "test".into(), endpoint: None, region: None },
        key: key.to_string(), version: "published".into(),
    };
    *remote.version.lock().unwrap() = Some(version.clone());
    let store = cache.scope(ObjectKey::new("db/0").unwrap(), remote.clone()).unwrap();
    assert_eq!(store.read_object(&key, ObjectRead::Range(10..20)).await.unwrap().as_ref(), &bytes[10..20]);
    cache.wait_for_writes().await;
    let requests = remote.requests();
    let observed = store.observe_object(&key, ObservedRead::Range(10..20)).await.unwrap();
    assert_eq!((observed.value.as_ref(), observed.version), (&bytes[10..20], Some(version)));
    assert_eq!(remote.requests(), requests + 1, "a kept range does not answer an observed read");
    assert_eq!(store.observe_object(&key, ObservedRead::Exact(4000)).await.unwrap().value.as_ref(), &bytes[..]);
    assert!(store.observe_object(&key, ObservedRead::Exact(3999)).await.is_err());
}
