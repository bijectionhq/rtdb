//! The node's disk cache of immutable remote objects.
//!
//! An object is read in aligned blocks, the unit of checksums and of disk reads.
//! Missing blocks are fetched in extents, runs of blocks within an aligned window, one request each; an extent is kept as one record in a region file.
//! Regions are appended by one writer, sealed with an index of their records, and evicted whole under S3-FIFO.
//! Reads never wait for the disk: a fetched extent serves reads from memory until the writer has written it.

mod fetch;
mod index;
mod ranges;
mod policy;
mod region;
mod scheduler;
mod store;
mod tombstones;
mod writer;

use rtdb_store::ObjectStore as _;
use std::{collections::BTreeMap, fs::{self, File, OpenOptions}, ops::Range, path::{Path, PathBuf}, sync::{Arc, OnceLock, atomic::{AtomicU64, Ordering}}};

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use bytes::Bytes;
use fs2::FileExt;
use parking_lot::Mutex;
use rtdb_types::{HostClock, MemoryBudget, MemoryReservation};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use rtdb_types::store::{Error, ObjectKey, Result};
use crate::storage::{IoRegion, ObjectStore, ReadPriority, ReadReservation, RetainedBytes};
use index::{Index, Piece, ReadSource, Stored};
use crate::storage::peer_cache::PeerFetch;
use region::Region;
use scheduler::Scheduler;
use tombstones::Tombstones;
use writer::{Command, Writer};

const REGIONS: &str = "regions";
const TOMBSTONES: &str = "tombstones";
const STAGING: &str = "tmp";
const LOCK: &str = ".lock";
/// Layouts of earlier versions, removed on opening: whole files under their namespaces, and the staging, range and block directories.
const EARLIER_LAYOUTS: [&str; 4] = [".tmp", ".ranges", ".blocks", "c1"];
const EARLIER_NAMESPACE: &str = "~rtdb-store-";
const MAXIMUM_REGION_BYTES: u64 = 64 << 20;
const MINIMUM_REGION_BYTES: u64 = 4 << 10;
/// The share of the node's memory budget the index may hold, and the larger share the write buffer may.
const INDEX_SHARE: usize = 16;
const BUFFER_SHARE: usize = 8;
/// Rounds of waiting for extents other reads are fetching before a read goes to the provider without the cache.
const WAIT_ROUNDS: usize = 4;
const MAX_CONCURRENT_FETCHES: usize = 16;
const MAX_FETCH_BYTES: usize = 4 << 20;
const VERSIONED_KEYS: &str = "~rtdb-versioned";

fn versioned_prefix(key: &ObjectKey) -> ObjectKey {
    let scope = URL_SAFE_NO_PAD.encode(key.as_str());
    ObjectKey::new(format!("{VERSIONED_KEYS}/{scope}")).expect("encoded version namespace")
}

pub(crate) fn versioned_key(key: &ObjectKey, version: &rtdb_types::PhysicalObjectVersion) -> Result<ObjectKey> {
    let encoded = serde_json::to_vec(version).map_err(|error| Error::Task(error.to_string()))?;
    let identity = URL_SAFE_NO_PAD.encode(ring::digest::digest(&ring::digest::SHA256, &encoded));
    ObjectKey::new(format!("{}/{identity}", versioned_prefix(key)))
}

fn unversioned_key(key: &ObjectKey) -> Option<ObjectKey> {
    let (domain, encoded) = key.as_str().split_once('/')?;
    if domain != VERSIONED_KEYS { return None; }
    let (encoded, _) = encoded.split_once('/')?;
    let bytes = URL_SAFE_NO_PAD.decode(encoded).ok()?;
    ObjectKey::new(String::from_utf8(bytes).ok()?).ok()
}

/// The sizes the cache reads, checks and fetches in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Geometry {
    /// The unit of checksums and of disk reads.
    pub block_bytes: u64,
    /// The largest range one region record keeps, and the alignment of generic read windows.
    pub extent_bytes: u64,
}
impl Default for Geometry {
    fn default() -> Self { Self { block_bytes: 64 << 10, extent_bytes: 1 << 20 } }
}
impl Geometry {
    /// The geometry and region size for a cache of `capacity` bytes: a region is a sixteenth of it, within fixed bounds, and holds at least four extents.
    /// A cache too small for the smallest region keeps nothing.
    fn fitted(self, capacity: u64) -> Option<(Self, u64)> {
        let region = (capacity / 16).min(MAXIMUM_REGION_BYTES);
        if region < MINIMUM_REGION_BYTES { return None; }
        let block_bytes = self.block_bytes.clamp(1, region / 4);
        let extent_bytes = self.extent_bytes.clamp(block_bytes, region / 4) / block_bytes * block_bytes;
        Some((Self { block_bytes, extent_bytes }, region))
    }
    fn align(&self, range: &Range<u64>, length: u64) -> Range<u64> {
        let block = self.block_bytes;
        range.start / block * block..range.end.div_ceil(block).saturating_mul(block).min(length)
    }

    fn windows(&self, range: &Range<u64>, length: u64) -> Range<u64> {
        let extent = self.extent_bytes;
        range.start / extent * extent..range.end.div_ceil(extent).saturating_mul(extent).min(length)
    }

    fn checksum_window(&self, record: Range<u64>, wanted: Range<u64>) -> Range<u64> {
        let relative = wanted.start.max(record.start) - record.start..wanted.end.min(record.end) - record.start;
        let aligned = self.align(&relative, record.end - record.start);
        record.start + aligned.start..record.start + aligned.end
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DiskCacheStats { pub maximum_bytes: u64, pub used_bytes: u64 }

/// Upstream's `RemoteBufferPool` counters, accumulated since the cache opened, and the fetched bytes the cache could not keep.
#[derive(Default)]
struct Traffic { misses: AtomicU64, read: AtomicU64, written: AtomicU64, unkept: AtomicU64 }
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DiskCacheTraffic { pub misses: u64, pub network_read_bytes: u64, pub network_write_bytes: u64, pub unkept_bytes: u64 }

/// What the writer thread shares with readers.
struct Shared {
    regions: PathBuf,
    geometry: Geometry,
    region_bytes: u64,
    maximum_bytes: u64,
    memory: Arc<MemoryBudget>,
    index: Mutex<Index>,
    tombstones: Mutex<Tombstones>,
}
impl Shared {
    fn reserve(&self, bytes: usize) -> Result<Arc<MemoryReservation>> { reserve(&self.memory, bytes) }
}

fn reserve(memory: &Arc<MemoryBudget>, bytes: usize) -> Result<Arc<MemoryReservation>> {
    memory.reserve(bytes).map_err(|_| Error::MemoryLimit { requested: bytes, limit: memory.limit_bytes(), retained: memory.used_bytes() })
}

struct Keeping { shared: Arc<Shared>, writer: Writer }

pub struct DiskCache {
    clock: &'static dyn HostClock,
    maximum_bytes: u64,
    memory: Arc<MemoryBudget>,
    /// `None` for a cache too small to keep a region, which reads through to the provider.
    keeping: Option<Keeping>,
    operations: Arc<IoRegion>,
    cancellation: CancellationToken,
    fetches: Arc<Scheduler>,
    fetch_cost: ranges::FetchCost,
    traffic: Traffic,
    /// Set once, when the node joins a zone whose peers serve their caches.
    peers: OnceLock<Arc<PeerFetch>>,
    /// Where whole objects are staged before they are kept, emptied on open.
    staging: PathBuf,
    /// The bytes staged now, which with the kept bytes stay within `maximum_bytes`.
    staged: Arc<AtomicU64>,
    _lock: File,
}

/// A file in the cache's staging directory, its length counted against the cache's capacity until it is dropped.
pub(crate) struct Staged { file: tempfile::NamedTempFile, length: u64, staged: Arc<AtomicU64> }

impl Staged {
    pub(crate) fn path(&self) -> &Path { self.file.path() }
    pub(crate) fn reopen(&self) -> Result<File> { self.file.reopen().map_err(|error| Error::io(self.file.path(), error)) }
}

impl Drop for Staged {
    fn drop(&mut self) { self.staged.fetch_sub(self.length, Ordering::Relaxed); }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum TransferAdmission {
    Cache,
    Provider,
}

#[derive(Clone)]
struct ReadProvider {
    store: Arc<dyn ObjectStore>,
    admission: TransferAdmission,
}

/// One read of `range` of the provider's object `remote_key`, kept under `key`, through the cache.
struct CacheRead<'a> {
    remote: &'a ReadProvider,
    remote_key: &'a ObjectKey,
    key: &'a ObjectKey,
    size: u64,
    range: Range<u64>,
    reservation: ReadReservation,
    admission: crate::storage::io_region::IoAdmission,
    /// Whether `size` is the published length rather than one the cache probed.
    known_length: bool,
    version: Option<&'a rtdb_types::PhysicalObjectVersion>,
    /// The priority of a read that must return exactly the bytes asked for; `None` for an interactive read.
    exact: Option<ReadPriority>,
}

/// The extents a read claimed, released if it stops before completing them so that the reads waiting on it fetch them instead.
/// Readers wait on `signal` for the claims; each claim carries a receiver that has seen every signal before it was made.
struct Claims { shared: Arc<Shared>, key: ObjectKey, signal: watch::Sender<()>, mine: watch::Receiver<()>, claimed: Vec<u64> }
impl Claims {
    fn new(shared: &Arc<Shared>, key: &ObjectKey) -> Self {
        let (signal, mine) = watch::channel(());
        Self { shared: Arc::clone(shared), key: key.clone(), signal, mine, claimed: Vec::new() }
    }
    /// Wakes the reads waiting on the claims completed so far.
    fn completed(&mut self) {
        self.signal.send_replace(());
        self.mine.mark_unchanged();
    }
}
impl Drop for Claims {
    fn drop(&mut self) { if !self.claimed.is_empty() { self.shared.index.lock().abandon(&self.key, &self.claimed, &self.mine); } }
}

/// An extent a read has in hand, beginning at block `first`.
enum Hand { Memory(RetainedBytes), Disk { end: u64, stored: Stored } }

impl DiskCache {
    /// Opens the cache with the default [`Geometry`].
    pub fn open(root: impl AsRef<Path>, maximum_bytes: u64, memory: Arc<MemoryBudget>, clock: &'static dyn HostClock) -> Result<Arc<Self>> {
        Self::open_with(root, maximum_bytes, memory, Geometry::default(), clock)
    }

    /// Reopens the regions under `root` and evicts to fit `maximum_bytes`.
    /// The index, at most a sixteenth of `memory`, and the write buffer, at most an eighth, draw on the node's budget.
    /// Holds an exclusive lock on `root` until the cache is dropped; the owner calls `close_and_wait` first.
    pub fn open_with(root: impl AsRef<Path>, maximum_bytes: u64, memory: Arc<MemoryBudget>, geometry: Geometry, clock: &'static dyn HostClock) -> Result<Arc<Self>> {
        if maximum_bytes == 0 { return Err(Error::Task("Disk cache capacity must be positive".into())); }
        let root = root.as_ref();
        fs::create_dir_all(root).map_err(|error| Error::io(root, error))?;
        let root = fs::canonicalize(root).map_err(|error| Error::io(root, error))?;
        let lock = lock(&root.join(LOCK))?;
        remove_earlier_layouts(&root)?;
        let regions = root.join(REGIONS);
        private_directory(&regions)?;
        let staging = root.join(STAGING);
        remove_entry(&staging)?;
        private_directory(&staging)?;
        let keeping = match geometry.fitted(maximum_bytes) {
            Some((geometry, region_bytes)) => Some(Self::reopen(&root, regions, geometry, region_bytes, maximum_bytes, &memory)?),
            None => {
                fs::remove_dir_all(&regions).map_err(|error| Error::io(&regions, error))?;
                sync(&root)?;
                remove_entry(&root.join(TOMBSTONES))?;
                None
            }
        };
        let minimum_fetch_bytes = keeping.as_ref().map_or(1, |keeping| keeping.shared.geometry.block_bytes as usize);
        let scan_bytes = (memory.limit_bytes() / 4).max(minimum_fetch_bytes);
        let transfer_bytes = memory.limit_bytes().max(scan_bytes.saturating_add(minimum_fetch_bytes));
        let fetches = Scheduler::new(MAX_CONCURRENT_FETCHES, transfer_bytes, scan_bytes);
        Ok(Arc::new(Self { clock, maximum_bytes, memory, keeping, operations: IoRegion::new(), cancellation: CancellationToken::new(),
            fetches, fetch_cost: ranges::FetchCost::default(), traffic: Traffic::default(), peers: OnceLock::new(), staging, staged: Arc::default(),
            _lock: lock }))
    }

    fn reopen(root: &Path, regions: PathBuf, geometry: Geometry, region_bytes: u64, maximum_bytes: u64, memory: &Arc<MemoryBudget>) -> Result<Keeping> {
        let charge = Arc::into_inner(reserve(memory, 0)?).ok_or_else(|| Error::Task("Disk cache index charge is shared".into()))?;
        let mut index = Index::new(geometry, charge, memory.limit_bytes() / INDEX_SHARE, (memory.limit_bytes() / BUFFER_SHARE) as u64);
        let (mut tombstones, retired) = Tombstones::open(root.join(TOMBSTONES))?;
        let oldest = index.recover(Region::reopen_all(&regions, geometry.block_bytes)?, &retired);
        tombstones.retain_newer_than(oldest)?;
        while index.disk_bytes() > maximum_bytes && let Some(id) = index.victim() {
            let Some((region, hot)) = index.evict(id) else { break };
            for hot in hot { index.reinsert(hot, None); }
            if !region.remove() { return Err(Error::Task("Disk cache could not remove an evicted region".into())); }
        }
        let shared = Arc::new(Shared { regions, geometry, region_bytes, maximum_bytes, memory: Arc::clone(memory), index: Mutex::new(index), tombstones: Mutex::new(tombstones) });
        Ok(Keeping { writer: Writer::start(Arc::clone(&shared))?, shared })
    }

    pub fn traffic(&self) -> DiskCacheTraffic {
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        DiskCacheTraffic { misses: load(&self.traffic.misses), network_read_bytes: load(&self.traffic.read), network_write_bytes: load(&self.traffic.written), unkept_bytes: load(&self.traffic.unkept) }
    }
    fn fetched(&self, bytes: u64) {
        self.traffic.misses.fetch_add(1, Ordering::Relaxed);
        self.traffic.read.fetch_add(bytes, Ordering::Relaxed);
    }
    fn wrote(&self, bytes: u64) { self.traffic.written.fetch_add(bytes, Ordering::Relaxed); }
    fn unkept(&self, bytes: u64) { self.traffic.unkept.fetch_add(bytes, Ordering::Relaxed); }

    pub fn stats(&self) -> DiskCacheStats {
        DiskCacheStats { maximum_bytes: self.maximum_bytes, used_bytes: self.keeping.as_ref().map_or(0, |keeping| keeping.shared.index.lock().disk_bytes()) }
    }

    /// Rejects new reads, cancels fetches, joins admitted work, and drains the writer of the extents already fetched.
    pub async fn close_and_wait(&self) {
        self.operations.close();
        self.cancellation.cancel();
        self.operations.wait().await;
        if let Some(keeping) = &self.keeping {
            keeping.writer.stop().await;
            keeping.shared.index.lock().discard_buffered();
        }
    }

    /// Waits until the extents fetched so far are written or dropped.
    pub async fn wait_for_writes(&self) {
        let Some(keeping) = &self.keeping else { return };
        let (done, written) = tokio::sync::oneshot::channel();
        if keeping.writer.send(Command::Flush(done)).is_ok() { let _ = written.await; }
    }

    /// Drops the kept extents of `key`, so that its next read goes to the provider, and records a tombstone where a restart could otherwise recover them.
    pub fn invalidate(&self, key: &ObjectKey) -> Result<()> {
        let Some(keeping) = &self.keeping else { return Ok(()) };
        let tombstone = keeping.shared.index.lock().invalidate(key, &versioned_prefix(key));
        match tombstone {
            Some(seq) => keeping.shared.tombstones.lock().append(key, seq),
            None => Ok(()),
        }
    }

    pub fn scope(self: &Arc<Self>, namespace: ObjectKey, remote: Arc<dyn ObjectStore>) -> Result<Arc<dyn ObjectStore>> {
        self.scope_in(namespace, remote, Arc::clone(&self.operations), TransferAdmission::Cache)
    }

    /// Gates this store's requests with `io`, including reads served from the cache.
    /// Its owner closes and joins that region after consumers finish; other scopes remain usable.
    pub fn scope_in(self: &Arc<Self>, namespace: ObjectKey, remote: Arc<dyn ObjectStore>, io: Arc<IoRegion>, admission: TransferAdmission) -> Result<Arc<dyn ObjectStore>> {
        if namespace.as_str().split('/').next() == Some(VERSIONED_KEYS) {
            return Err(Error::InvalidKey(namespace.to_string()));
        }
        if !remote.reserved_reads().permits_shared_read_cache() {
            return Err(Error::Closed("The object owner requires a fresh read for each use".into()));
        }
        Ok(Arc::new(store::CachedStore::new(Arc::clone(self), namespace, ReadProvider { store: remote, admission }, io)))
    }

    fn reserve(&self, bytes: usize) -> Result<Arc<MemoryReservation>> { reserve(&self.memory, bytes) }

    /// Asks `peers` for a missing range before the provider, wherever the cache can verify what they answer.
    pub fn consult_peers(&self, peers: Arc<PeerFetch>) -> Result<()> {
        self.peers.set(peers).map_err(|_| Error::Task("The disk cache already consults its zone's peers".into()))
    }

    /// The bytes of `range` of the cached object `key` this cache holds in memory or on disk, charged to its budget.
    /// Never waits on or starts a fetch.
    pub fn cached(&self, key: &ObjectKey, range: Range<u64>) -> Option<RetainedBytes> {
        let keeping = self.keeping.as_ref()?;
        let geometry = keeping.shared.geometry;
        let length = usize::try_from(range.end.checked_sub(range.start)?).ok()?;
        let charge = self.reserve(length).ok()?;
        let mut output = Vec::with_capacity(length);
        while output.len() < length {
            let at = range.start + output.len() as u64;
            let source = keeping.shared.index.lock().held(key, at)?;
            match source {
                ReadSource::Memory { first, bytes } => {
                    let to = range.end.min(first + bytes.len() as u64);
                    output.extend_from_slice(&bytes.as_slice()[(at - first) as usize..(to - first) as usize]);
                }
                ReadSource::Disk { first, end, stored } => {
                    let to = range.end.min(end);
                    let within = geometry.checksum_window(first..end, at..to);
                    let checksums = &stored.checksums[((within.start - first) / geometry.block_bytes) as usize
                        ..(within.end - first).div_ceil(geometry.block_bytes) as usize];
                    let offset = stored.payload_offset + within.start - first;
                    let bytes = stored.region.read(offset, (within.end - within.start) as usize, geometry.block_bytes, checksums).ok()??;
                    output.extend_from_slice(&bytes[(at - within.start) as usize..(to - within.start) as usize]);
                }
                ReadSource::Pending(_) | ReadSource::Legacy(_) | ReadSource::Missing => return None,
            }
        }
        ReadReservation::new(length, charge).finish(Bytes::from(output)).ok()
    }

    /// A staging file for a whole object of `length` bytes, or `None` where this cache keeps nothing or the bytes
    /// already kept and staged leave no room for it.
    pub(crate) fn stage(&self, length: u64) -> Result<Option<Staged>> {
        let Some(keeping) = &self.keeping else { return Ok(None) };
        let kept = keeping.shared.index.lock().disk_bytes();
        let mut staged = self.staged.load(Ordering::Relaxed);
        loop {
            let Some(total) = staged.checked_add(length).filter(|total| total.saturating_add(kept) <= self.maximum_bytes) else {
                return Ok(None);
            };
            match self.staged.compare_exchange_weak(staged, total, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => break,
                Err(current) => staged = current,
            }
        }
        let staged = Staged { file: tempfile::NamedTempFile::new_in(&self.staging).map_err(|error| Error::io(&self.staging, error))?,
            length, staged: Arc::clone(&self.staged) };
        Ok(Some(staged))
    }

    /// Whether a miss may ask the zone's peers.
    pub(crate) fn consults_peers(&self) -> bool { self.peers.get().is_some() }

    /// Whether this cache holds every byte of the object `key`, in memory or on disk.
    pub(crate) fn holds_object(&self, key: &ObjectKey) -> bool {
        let Some(keeping) = &self.keeping else { return false };
        let index = keeping.shared.index.lock();
        let Some(size) = index.known_size(key) else { return false };
        let mut at = 0;
        while at < size {
            at = match index.held(key, at) {
                Some(ReadSource::Memory { first, bytes }) => first + bytes.len() as u64,
                Some(ReadSource::Disk { end, .. }) => end,
                _ => return false,
            };
        }
        true
    }

    /// `range` of the object `key` from the zone peer its rank prefers, unverified and charged to the peer budget
    /// until dropped.
    pub(crate) async fn peer_range(&self, key: &ObjectKey, range: Range<u64>) -> Option<crate::storage::peer_cache::PeerBytes> {
        let peers = self.peers.get()?;
        self.cancellation.run_until_cancelled(peers.fetch(key, range)).await.flatten()
    }

    /// The whole cached object `key`, when this cache holds all of it. Never waits on or starts a fetch.
    pub(crate) fn cached_object(&self, key: &ObjectKey) -> Option<RetainedBytes> {
        let size = self.keeping.as_ref()?.shared.index.lock().known_size(key)?;
        self.cached(key, 0..size)
    }

    /// The whole object `key` from the zone peer its rank prefers, unverified; `None` wherever the cache consults no
    /// peers or the peer does not answer all of it.
    pub(crate) async fn peer_object(&self, key: &ObjectKey) -> Option<Bytes> {
        let peers = self.peers.get()?;
        let answer = self.cancellation.run_until_cancelled(peers.fetch_object(key)).await.flatten()?;
        Some(answer.bytes.clone())
    }

    /// Keeps `bytes`, the whole object `key` its caller has verified, as far as the write buffer allows.
    pub(crate) fn keep_object(&self, key: &ObjectKey, bytes: &Bytes) {
        let Some(keeping) = &self.keeping else { return };
        let size = bytes.len() as u64;
        let mut claims = Claims::new(&keeping.shared, key);
        let pieces = keeping.shared.index.lock().plan(key, size, 0..size, 0..size, &claims.mine, &mut claims.claimed);
        for piece in pieces {
            let Piece::Fetch(blocks) = piece else { continue };
            let length = (blocks.end - blocks.start) as usize;
            let Ok(reservation) = self.reserve(length) else { return };
            let Ok(extent) = ReadReservation::new(length, reservation).finish(bytes.slice(blocks.start as usize..blocks.end as usize)) else { return };
            self.keep(keeping, key, blocks.start, extent, &claims.mine);
        }
        claims.completed();
    }

    /// The size of an object: from the index, or else from the provider.
    /// A ranged provider is asked for the object's last extent, which answers the size and keeps the footer readers fetch next.
    async fn size(&self, remote: &ReadProvider, remote_key: &ObjectKey, key: &ObjectKey) -> Result<u64> {
        let Some(keeping) = &self.keeping else {
            return Ok(self.transfer(remote, 0, remote.store.head(remote_key)).await?.size);
        };
        if let Some(size) = keeping.shared.index.lock().known_size(key) { return Ok(size); }
        if !remote.store.reserved_reads().supports_scan_ranges(remote_key) {
            let size = self.transfer(remote, 0, remote.store.head(remote_key)).await?.size;
            keeping.shared.index.lock().note_size(key, size);
            return Ok(size);
        }
        let geometry = keeping.shared.geometry;
        let Ok(reservation) = self.reserve(geometry.extent_bytes as usize) else {
            return Ok(self.transfer(remote, 0, remote.store.head(remote_key)).await?.size);
        };
        let (size, tail) = self.transfer(remote, geometry.extent_bytes as usize, remote.store.get_tail(remote_key, geometry.extent_bytes)).await?;
        self.fetched(tail.len() as u64);
        let Some(tail_start) = size.checked_sub(tail.len() as u64).filter(|_| tail.len() as u64 <= geometry.extent_bytes) else {
            return Err(Error::Remote { key: remote_key.to_string(), message: "provider returned a tail longer than asked or than its object".into() });
        };
        let tail = ReadReservation::new(tail.len(), reservation).finish(tail)?;
        let kept = tail_start.div_ceil(geometry.block_bytes).saturating_mul(geometry.block_bytes).min(size)..size;
        let mut claims = Claims::new(&keeping.shared, key);
        let pieces = keeping.shared.index.lock().plan(key, size, kept.clone(), kept, &claims.mine, &mut claims.claimed);
        for piece in pieces {
            let Piece::Fetch(blocks) = piece else { continue };
            self.keep(keeping, key, blocks.start, tail.slice((blocks.start - tail_start) as usize..(blocks.end - tail_start) as usize), &claims.mine);
        }
        Ok(size)
    }

    async fn cancelled<T>(&self, work: impl std::future::Future<Output = Result<T>>) -> Result<T> {
        self.cancellation.run_until_cancelled(work).await.ok_or_else(cache_closed)?
    }

    async fn transfer<T>(&self, remote: &ReadProvider, bytes: usize, work: impl std::future::Future<Output = Result<T>>) -> Result<T> {
        if remote.admission == TransferAdmission::Provider { return self.cancelled(work).await; }
        let permit = self.cancelled(self.fetches.acquire(0, bytes, None)).await?;
        self.cancelled(IoRegion::retaining(Arc::new(permit), work)).await
    }

    /// Hands a fetched extent to the writer where the index kept it.
    fn keep(&self, keeping: &Keeping, key: &ObjectKey, first: u64, bytes: RetainedBytes, mine: &watch::Receiver<()>) {
        let length = bytes.len() as u64;
        let Some(queued) = keeping.shared.index.lock().complete(key, first, bytes, mine) else { self.unkept(length); return };
        if let Err(Command::Write(queued)) = keeping.writer.send(Command::Write(queued)) {
            keeping.shared.index.lock().discard(&queued);
            self.unkept(length);
        }
    }

    /// Reads `range` of an object of `size` bytes through the blocks that hold it.
    /// A fetch can supply several missing runs or read a whole object from a provider without ranged reads.
    /// An extent another read is fetching is waited for; where blocks cannot be funded, read or reached, the range is read from the provider without the cache.
    async fn read(self: &Arc<Self>, read: CacheRead<'_>) -> Result<RetainedBytes> {
        let CacheRead { remote, remote_key, key, size, range, reservation, admission, known_length, version, exact } = read;
        let priority = exact.unwrap_or(ReadPriority::Interactive);
        let exact = exact.is_some();
        reservation.check_range(&range)?;
        if range.end > size { return Err(Error::InvalidRange { key: remote_key.to_string(), start: range.start, end: range.end, length: size }); }
        if range.is_empty() { return reservation.finish(Bytes::new()); }
        let Some(keeping) = &self.keeping else { return self.read_through(remote, remote_key, size, range, reservation, version).await };
        let geometry = keeping.shared.geometry;
        let ranged = remote.store.reserved_reads().supports_scan_ranges(remote_key);
        if known_length && ranged {
            let object = Arc::new(ranges::ScanObject {
                priority, key: key.clone(), remote_key: remote_key.clone(), length: size, version: version.cloned(), remote: remote.clone(),
                query_memory: None, frames: Vec::new(), exact,
            });
            let parts = self.plan_ranges(&object, std::slice::from_ref(&range), &admission)?;
            return self.read_scan_range(object, range, reservation, admission, parts).await;
        }
        let wanted = geometry.align(&range, size);
        let span = if ranged { geometry.windows(&wanted, size) } else { 0..size };
        if known_length && keeping.shared.index.lock().known_size(key).is_some_and(|current| current != size) {
            return Err(Error::Remote { key: remote_key.to_string(), message: "cached object differs from the published length".into() });
        }
        let mut claims = Claims::new(&keeping.shared, key);
        // Runs this read fetched, by their blocks: a later round reuses one only where it plans exactly the same run.
        let mut fetched: BTreeMap<(u64, u64), RetainedBytes> = BTreeMap::new();
        let mut hands = None;
        for _ in 0..WAIT_ROUNDS {
            let pieces = keeping.shared.index.lock().plan(key, size, wanted.clone(), span.clone(), &claims.mine, &mut claims.claimed);
            let mut round = BTreeMap::new();
            let (mut fetch, mut waits) = (Vec::new(), Vec::new());
            let mut pending = Vec::new();
            for piece in pieces {
                match piece {
                    Piece::Memory { first, bytes } => { round.insert(first, Hand::Memory(bytes)); }
                    Piece::Disk { first, end, stored } => { round.insert(first, Hand::Disk { end, stored }); }
                    Piece::Wait(other) => waits.push(other),
                    Piece::Pending(other) => pending.push(other),
                    Piece::Fetch(blocks) => match fetched.get(&(blocks.start, blocks.end)) {
                        Some(bytes) => { round.insert(blocks.start, Hand::Memory(bytes.share())); }
                        None => fetch.push(blocks),
                    },
                }
            }
            if !fetch.is_empty() {
                let result = if known_length {
                    let cache = Arc::clone(self);
                    let provider = Arc::clone(remote);
                    let provider_key = remote_key.clone();
                    let version = version.cloned();
                    IoRegion::run_async_admitted(admission.clone(), async move {
                        let bytes = cache.fetch_claimed(provider.as_ref(), &provider_key, size, ranged, &fetch,
                            version.as_ref(), &mut claims).await?;
                        Ok((fetch, claims, bytes))
                    }).await
                } else {
                    self.fetch_claimed(remote, remote_key, size, ranged, &fetch, version, &mut claims).await
                        .map(|bytes| (fetch, claims, bytes))
                };
                let (pieces, owner, bytes) = match result {
                    Ok(result) => result,
                    Err(Error::MemoryLimit { .. }) => return self.read_through(remote, remote_key, size, range, reservation, version).await,
                    Err(error) => return Err(error),
                };
                claims = owner;
                for (blocks, bytes) in pieces.into_iter().zip(bytes) {
                    round.insert(blocks.start, Hand::Memory(bytes.share()));
                    fetched.insert((blocks.start, blocks.end), bytes);
                }
            }
            if waits.is_empty() && pending.is_empty() { hands = Some(round); break; }
            if !pending.is_empty() { self.fetches.dispatch(); }
            for mut other in waits { self.cancellation.run_until_cancelled(other.changed()).await.ok_or_else(cache_closed)?.ok(); }
            for other in pending {
                self.cancellation.run_until_cancelled(other.read()).await.ok_or_else(cache_closed)?.ok();
            }
        }
        drop(claims);
        let Some(hands) = hands.filter(|hands| covers(hands, &wanted)) else {
            return self.read_through(remote, remote_key, size, range, reservation, version).await;
        };
        let (shared, key_owned, span) = (Arc::clone(&keeping.shared), key.clone(), range.clone());
        let assembled = IoRegion::run_admitted(admission, move || {
            let range = span;
            let block_bytes = geometry.block_bytes;
            let read_disk = |first: u64, end: u64, stored: &Stored| {
                let within = geometry.checksum_window(first..end, wanted.clone());
                let checksums = &stored.checksums[((within.start - first) / block_bytes) as usize..(within.end - first).div_ceil(block_bytes) as usize];
                let offset = stored.payload_offset + within.start - first;
                match stored.region.read(offset, (within.end - within.start) as usize, block_bytes, checksums) {
                    Ok(Some(bytes)) => Some((within.start, bytes)),
                    unreadable => {
                        let reason = match unreadable { Err(error) => error.to_string(), _ => "a block no longer matches its checksum".into() };
                        tracing::warn!(target: "rtdb_cache::disk_cache", "Disk cache dropped bytes {first}.. of {key_owned}: {reason}");
                        shared.index.lock().discard_stored(&key_owned, first, &stored.region);
                        None
                    }
                }
            };
            let mut hands = hands;
            // A slice keeps all of what it is cut from alive for as long as the reader holds it, which a buffer pool may do indefinitely,
            // so a read that is a small share of its extent or blocks is copied instead.
            if hands.len() == 1 && let Some((first, hand)) = hands.pop_first() {
                let within = |start: u64| (range.start - start) as usize..(range.end - start) as usize;
                let length = reservation.length();
                let slices = move |kept: usize| 2 * length >= kept;
                return match hand {
                    Hand::Memory(bytes) if slices(bytes.len()) => reservation.finish_sharing(bytes.slice(within(first))).map(Ok),
                    Hand::Memory(bytes) => reservation.finish(Bytes::copy_from_slice(&bytes.as_slice()[within(first)])).map(Ok),
                    Hand::Disk { end, stored } => {
                        let Some((start, bytes)) = read_disk(first, end, &stored) else { return Ok(Err(reservation)) };
                        match slices(bytes.len()).then(|| shared.reserve(bytes.len() - length).ok()).flatten() {
                            Some(excess) => {
                                let blocks = ReadReservation::new(bytes.len(), excess).finish(Bytes::from(bytes))?;
                                reservation.finish_sharing(blocks.slice(within(start))).map(Ok)
                            }
                            None => reservation.finish(Bytes::copy_from_slice(&bytes[within(start)])).map(Ok),
                        }
                    }
                };
            }
            let mut output = vec![0u8; reservation.length()];
            for (first, hand) in hands {
                let (start, bytes) = match &hand {
                    Hand::Memory(bytes) => (first, std::borrow::Cow::Borrowed(bytes.as_slice())),
                    Hand::Disk { end, stored } => match read_disk(first, *end, stored) {
                        Some((start, bytes)) => (start, std::borrow::Cow::Owned(bytes)),
                        None => return Ok(Err(reservation)),
                    },
                };
                let from = range.start.max(start);
                let to = range.end.min(start + bytes.len() as u64);
                if from < to {
                    output[(from - range.start) as usize..(to - range.start) as usize].copy_from_slice(&bytes[(from - start) as usize..(to - start) as usize]);
                }
            }
            reservation.finish(Bytes::from(output)).map(Ok)
        }).await?;
        match assembled {
            Ok(bytes) => Ok(bytes),
            Err(reservation) => self.read_through(remote, remote_key, size, range, reservation, version).await,
        }
    }

    async fn fetch_claimed(&self, remote: &ReadProvider, remote_key: &ObjectKey, size: u64, ranged: bool,
        fetch: &[Range<u64>], version: Option<&rtdb_types::PhysicalObjectVersion>, claims: &mut Claims,
    ) -> Result<Vec<RetainedBytes>> {
        let bytes = self.fetch(remote, remote_key, size, ranged, fetch, version).await?;
        let keeping = self.keeping.as_ref().expect("the read owns cache claims");
        for (blocks, bytes) in fetch.iter().zip(&bytes) {
            self.keep(keeping, &claims.key, blocks.start, bytes.share(), &claims.mine);
        }
        claims.completed();
        Ok(bytes)
    }

    /// Fetches missing runs in the cache's memory and returns one allocation slice per run.
    async fn fetch(&self, remote: &ReadProvider, remote_key: &ObjectKey, size: u64, ranged: bool, fetch: &[Range<u64>],
        version: Option<&rtdb_types::PhysicalObjectVersion>) -> Result<Vec<RetainedBytes>> {
        if !ranged {
            let length = usize::try_from(size).map_err(|error| Error::Task(error.to_string()))?;
            let reservation = crate::storage::object_store::reserve_read(length, remote.store.reserved_reads().whole_object_allocation(remote_key, length)?, |bytes| self.reserve(bytes))?;
            let object = match version {
                Some(version) => self.transfer(remote, length, remote.store.reserved_reads().get_reserved_versioned_scan_range(remote_key, version, size, 0..size, reservation)).await?,
                None => self.transfer(remote, length, remote.store.reserved_reads().get_reserved_object(remote_key, reservation)).await?,
            };
            self.fetched(size);
            return Ok(fetch.iter().map(|range| object.slice(range.start as usize..range.end as usize)).collect());
        }
        let mut responses = Vec::with_capacity(fetch.len());
        for range in fetch {
            let range = range.clone();
            let length = (range.end - range.start) as usize;
            let reservation = crate::storage::object_store::reserve_read(length, remote.store.reserved_reads().scan_range_allocation(remote_key, length)?, |bytes| self.reserve(bytes))?;
            responses.push(self.fetch_range(remote, remote_key, size, range, reservation, version).await?);
            self.fetched(length as u64);
        }
        Ok(responses)
    }

    async fn fetch_range(&self, remote: &ReadProvider, key: &ObjectKey, size: u64, range: Range<u64>, reservation: ReadReservation,
        version: Option<&rtdb_types::PhysicalObjectVersion>) -> Result<RetainedBytes> {
        let length = reservation.length();
        match version {
            Some(version) => self.transfer(remote, length, remote.store.reserved_reads().get_reserved_versioned_scan_range(key, version, size, range, reservation)).await,
            None => self.transfer(remote, length, remote.store.reserved_reads().get_reserved_scan_range_with_length(key, size, range, reservation)).await,
        }
    }

    async fn read_through(&self, remote: &ReadProvider, remote_key: &ObjectKey, size: u64, range: Range<u64>, reservation: ReadReservation,
        version: Option<&rtdb_types::PhysicalObjectVersion>) -> Result<RetainedBytes> {
        let length = reservation.length() as u64;
        let bytes = if version.is_some() || remote.store.reserved_reads().supports_scan_ranges(remote_key) {
            self.fetch_range(remote, remote_key, size, range, reservation, version).await?
        } else {
            self.transfer(remote, reservation.length(), remote.store.reserved_reads().get_reserved_range(remote_key, range, reservation)).await?
        };
        self.fetched(length);
        self.unkept(length);
        Ok(bytes)
    }

    /// Keeps the extents of an object just uploaded from `source`, as far as the write buffer allows.
    pub(crate) async fn warm(&self, key: &ObjectKey, source: &Path) -> Result<()> {
        let Some(keeping) = &self.keeping else { return Ok(()) };
        let size = fs::metadata(source).map_err(|error| Error::io(source, error))?.len();
        let mut claims = Claims::new(&keeping.shared, key);
        let pieces = keeping.shared.index.lock().plan(key, size, 0..size, 0..size, &claims.mine, &mut claims.claimed);
        let source = source.to_owned();
        for piece in pieces {
            let Piece::Fetch(bytes) = piece else { continue };
            let length = (bytes.end - bytes.start) as usize;
            let Ok(reservation) = self.reserve(length) else { return Ok(()) };
            let path = source.clone();
            let read = IoRegion::run_admitted(self.operations.admit()?, move || {
                use std::os::unix::fs::FileExt;
                let mut buffer = vec![0; length];
                File::open(&path).and_then(|file| file.read_exact_at(&mut buffer, bytes.start)).map_err(|error| Error::io(&path, error))?;
                ReadReservation::new(length, reservation).finish(Bytes::from(buffer))
            }).await?;
            self.keep(keeping, key, bytes.start, read, &claims.mine);
        }
        Ok(())
    }
}

fn cache_closed() -> Error { Error::Closed("disk cache is closed".into()) }

fn sync(directory: &Path) -> Result<()> {
    crate::storage::sync_directory(directory, crate::storage::AppleSync::default()).map_err(|error| Error::io(directory, error))
}

/// Whether `hands`, keyed by their byte offset, cover the requested range.
fn covers(hands: &BTreeMap<u64, Hand>, wanted: &Range<u64>) -> bool {
    let mut next = wanted.start;
    for (first, hand) in hands {
        let end = match hand {
            Hand::Memory(bytes) => first + bytes.len() as u64,
            Hand::Disk { end, .. } => *end,
        };
        if *first <= next && end > next { next = end; }
    }
    next >= wanted.end
}

fn lock(path: &Path) -> Result<File> {
    if fs::symlink_metadata(path).is_ok_and(|metadata| !metadata.is_file()) { return Err(Error::InvalidKey(path.display().to_string())); }
    let file = OpenOptions::new().create(true).truncate(false).read(true).write(true).open(path).map_err(|error| Error::io(path, error))?;
    file.try_lock_exclusive().map_err(|error| Error::io(path, error))?;
    Ok(file)
}

/// Removes what earlier versions kept, once their own lock shows that no earlier process still holds the directory.
fn remove_earlier_layouts(root: &Path) -> Result<()> {
    let earlier_lock = root.join(".tmp/.owner-lock");
    let _earlier = match fs::symlink_metadata(&earlier_lock) {
        Ok(metadata) if metadata.is_file() => Some(lock(&earlier_lock)?),
        _ => None,
    };
    for item in fs::read_dir(root).map_err(|error| Error::io(root, error))? {
        let item = item.map_err(|error| Error::io(root, error))?;
        let name = item.file_name();
        let name = name.to_string_lossy();
        if EARLIER_LAYOUTS.contains(&name.as_ref()) || name.starts_with(EARLIER_NAMESPACE) { remove_entry(&item.path())?; }
    }
    Ok(())
}

fn remove_entry(path: &Path) -> Result<()> {
    let removed = match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_dir() => fs::remove_dir_all(path),
        Ok(_) => fs::remove_file(path),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => Err(error),
    };
    removed.map_err(|error| Error::io(path, error))
}

fn private_directory(path: &Path) -> Result<()> {
    match fs::create_dir(path) {
        Ok(()) => {},
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {},
        Err(error) => return Err(Error::io(path, error)),
    }
    let metadata = fs::symlink_metadata(path).map_err(|error| Error::io(path, error))?;
    if !metadata.is_dir() || metadata.is_symlink() { return Err(Error::InvalidKey(path.display().to_string())); }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn memory(bytes: usize) -> Hand { Hand::Memory(ReadReservation::new(bytes, ()).finish(Bytes::from(vec![0; bytes])).unwrap()) }

    #[test]
    fn hands_cover_a_read_only_without_a_gap() {
        let hands = BTreeMap::from([(0, memory(10)), (10, memory(30))]);
        assert!(covers(&hands, &(0..40)));
        assert!(covers(&hands, &(20..30)));
        let gapped = BTreeMap::from([(0, memory(10)), (20, memory(20))]);
        assert!(!covers(&gapped, &(0..40)));
        assert!(covers(&gapped, &(20..40)));
    }

    #[test]
    fn staging_counts_against_capacity_and_leftovers_are_removed_on_open() {
        let directory = tempfile::tempdir().unwrap();
        let open = || DiskCache::open(directory.path(), 64 << 20, MemoryBudget::new(256 << 20), &rtdb_testkit::TestHostClock).unwrap();
        let cache = open();
        let staged = cache.stage(40 << 20).unwrap().expect("room for the first object");
        assert!(staged.path().starts_with(directory.path().canonicalize().unwrap().join(STAGING)));
        assert!(cache.stage(40 << 20).unwrap().is_none(), "two staged objects would overrun the capacity");
        let leftover = staged.path().to_owned();
        std::mem::forget(staged);
        drop(cache);

        let reopened = open();
        assert!(!leftover.exists(), "a staging file left by an earlier process is removed on open");
        assert!(reopened.stage(40 << 20).unwrap().is_some());
    }
}
