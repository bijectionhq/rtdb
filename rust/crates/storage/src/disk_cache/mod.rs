//! The node's disk cache of immutable remote objects.
//!
//! An object is read in aligned blocks, the unit of checksums and of disk reads.
//! Missing blocks are fetched in extents, runs of blocks within an aligned window, one request each; an extent is kept as one record in a region file.
//! Regions are appended by one writer, sealed with an index of their records, and evicted whole under S3-FIFO.
//! Reads never wait for the disk: a fetched extent serves reads from memory until the writer has written it.

mod index;
mod policy;
mod region;
mod store;
mod tombstones;
mod writer;

use std::{collections::BTreeMap, fs::{self, File, OpenOptions}, ops::Range, path::{Path, PathBuf}, sync::{Arc, atomic::{AtomicU64, Ordering}}};

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use bytes::Bytes;
use fs2::FileExt;
use futures::{StreamExt, TryStreamExt, stream};
use parking_lot::Mutex;
use rtdb_columnar::{MemoryBudget, MemoryReservation};
use tokio::sync::{Semaphore, SemaphorePermit, watch};
use tokio_util::sync::CancellationToken;

use crate::{Error, IoRegion, ObjectKey, ObjectStore, ReadReservation, Result, RetainedBytes};
use index::{Index, Piece, Stored};
use region::Region;
use tombstones::Tombstones;
use writer::{Command, Writer};

const REGIONS: &str = "regions";
const TOMBSTONES: &str = "tombstones";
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
const FETCH_AHEAD: usize = 4;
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
    /// The largest run of blocks one request fetches and one record keeps; extents are aligned to it.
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
    fn extent_blocks(&self) -> u64 { self.extent_bytes / self.block_bytes }
    fn blocks_of(&self, size: u64) -> u64 { size.div_ceil(self.block_bytes) }
    fn bytes(&self, blocks: Range<u64>, size: u64) -> Range<u64> { (blocks.start * self.block_bytes).min(size)..(blocks.end * self.block_bytes).min(size) }
    fn payload_len(&self, blocks: Range<u64>, size: u64) -> u64 { let bytes = self.bytes(blocks, size); bytes.end - bytes.start }
    /// The blocks holding `range`.
    fn covering(&self, range: &Range<u64>) -> Range<u64> { range.start / self.block_bytes..range.end.div_ceil(self.block_bytes) }
    /// The aligned windows around `blocks`, within an object of `count` blocks.
    fn windows(&self, blocks: &Range<u64>, count: u64) -> Range<u64> {
        let extent = self.extent_blocks();
        blocks.start / extent * extent..blocks.end.div_ceil(extent).saturating_mul(extent).min(count)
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
    maximum_bytes: u64,
    memory: Arc<MemoryBudget>,
    /// `None` for a cache too small to keep a region, which reads through to the provider.
    keeping: Option<Keeping>,
    operations: Arc<IoRegion>,
    cancellation: CancellationToken,
    fetch_slots: Semaphore,
    traffic: Traffic,
    _lock: File,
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
    pub fn open(root: impl AsRef<Path>, maximum_bytes: u64, memory: Arc<MemoryBudget>) -> Result<Arc<Self>> {
        Self::open_with(root, maximum_bytes, memory, Geometry::default())
    }

    /// Reopens the regions under `root` and evicts to fit `maximum_bytes`.
    /// The index, at most a sixteenth of `memory`, and the write buffer, at most an eighth, draw on the node's budget.
    /// Holds an exclusive lock on `root` until the cache is dropped; the owner calls `close_and_wait` first.
    pub fn open_with(root: impl AsRef<Path>, maximum_bytes: u64, memory: Arc<MemoryBudget>, geometry: Geometry) -> Result<Arc<Self>> {
        if maximum_bytes == 0 { return Err(Error::Task("Disk cache capacity must be positive".into())); }
        let root = root.as_ref();
        fs::create_dir_all(root).map_err(|error| Error::io(root, error))?;
        let root = fs::canonicalize(root).map_err(|error| Error::io(root, error))?;
        let lock = lock(&root.join(LOCK))?;
        remove_earlier_layouts(&root)?;
        let regions = root.join(REGIONS);
        private_directory(&regions)?;
        let keeping = match geometry.fitted(maximum_bytes) {
            Some((geometry, region_bytes)) => Some(Self::reopen(&root, regions, geometry, region_bytes, maximum_bytes, &memory)?),
            None => {
                fs::remove_dir_all(&regions).map_err(|error| Error::io(&regions, error))?;
                sync(&root)?;
                remove_entry(&root.join(TOMBSTONES))?;
                None
            }
        };
        Ok(Arc::new(Self { maximum_bytes, memory, keeping, operations: IoRegion::new(), cancellation: CancellationToken::new(),
            fetch_slots: Semaphore::new(MAX_CONCURRENT_FETCHES), traffic: Traffic::default(), _lock: lock }))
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
        self.scope_in(namespace, remote, Arc::clone(&self.operations))
    }

    /// Gates this store's requests with `io`, including reads served from the cache.
    /// Its owner closes and joins that region after consumers finish; other scopes remain usable.
    pub fn scope_in(self: &Arc<Self>, namespace: ObjectKey, remote: Arc<dyn ObjectStore>, io: Arc<IoRegion>) -> Result<Arc<dyn ObjectStore>> {
        if namespace.as_str().split('/').next() == Some(VERSIONED_KEYS) {
            return Err(Error::InvalidKey(namespace.to_string()));
        }
        if !remote.permits_shared_read_cache() {
            return Err(Error::Closed("The object owner requires a fresh read for each use".into()));
        }
        Ok(Arc::new(store::CachedStore::new(Arc::clone(self), namespace, remote, io)))
    }

    fn reserve(&self, bytes: usize) -> Result<Arc<MemoryReservation>> { reserve(&self.memory, bytes) }

    /// The size of an object: from the index, or else from the provider.
    /// A ranged provider is asked for the object's last extent, which answers the size and keeps the footer readers fetch next.
    async fn size(&self, remote: &dyn ObjectStore, remote_key: &ObjectKey, key: &ObjectKey) -> Result<u64> {
        let Some(keeping) = &self.keeping else { return Ok(self.cancelled(remote.head(remote_key)).await?.size) };
        if let Some(size) = keeping.shared.index.lock().known_size(key) { return Ok(size); }
        let _slot = self.fetch_slot().await?;
        if !remote.supports_scan_ranges(remote_key) {
            let size = self.cancelled(remote.head(remote_key)).await?.size;
            keeping.shared.index.lock().note_size(key, size);
            return Ok(size);
        }
        let geometry = keeping.shared.geometry;
        let Ok(reservation) = self.reserve(geometry.extent_bytes as usize) else {
            return Ok(self.cancelled(remote.head(remote_key)).await?.size);
        };
        let (size, tail) = self.cancelled(remote.get_tail(remote_key, geometry.extent_bytes)).await?;
        self.fetched(tail.len() as u64);
        let Some(tail_start) = size.checked_sub(tail.len() as u64).filter(|_| tail.len() as u64 <= geometry.extent_bytes) else {
            return Err(Error::Remote { key: remote_key.to_string(), message: "provider returned a tail longer than asked or than its object".into() });
        };
        let tail = ReadReservation::new(tail.len(), reservation).finish(tail)?;
        let count = geometry.blocks_of(size);
        let kept = tail_start.div_ceil(geometry.block_bytes)..count;
        let mut claims = Claims::new(&keeping.shared, key);
        let pieces = keeping.shared.index.lock().plan(key, size, kept.clone(), kept, &claims.mine, &mut claims.claimed);
        for piece in pieces {
            let Piece::Fetch(blocks) = piece else { continue };
            let bytes = geometry.bytes(blocks.clone(), size);
            self.keep(keeping, key, blocks.start, tail.slice((bytes.start - tail_start) as usize..(bytes.end - tail_start) as usize), &claims.mine);
        }
        Ok(size)
    }

    async fn cancelled<T>(&self, work: impl std::future::Future<Output = Result<T>>) -> Result<T> {
        self.cancellation.run_until_cancelled(work).await.ok_or_else(cache_closed)?
    }

    async fn fetch_slot(&self) -> Result<SemaphorePermit<'_>> {
        self.cancellation.run_until_cancelled(self.fetch_slots.acquire()).await
            .ok_or_else(cache_closed)?.map_err(|_| cache_closed())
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
    async fn read(self: &Arc<Self>, remote: &Arc<dyn ObjectStore>, remote_key: &ObjectKey, key: &ObjectKey, size: u64, range: Range<u64>,
        reservation: ReadReservation, admission: crate::io_region::IoAdmission, known_length: bool,
        version: Option<&rtdb_types::PhysicalObjectVersion>) -> Result<RetainedBytes> {
        reservation.check_range(&range)?;
        if range.end > size { return Err(Error::InvalidRange { key: remote_key.to_string(), start: range.start, end: range.end, length: size }); }
        if range.is_empty() { return reservation.finish(Bytes::new()); }
        let Some(keeping) = &self.keeping else { return self.read_through(remote.as_ref(), remote_key, size, range, reservation, version).await };
        let geometry = keeping.shared.geometry;
        let ranged = remote.supports_scan_ranges(remote_key);
        let wanted = geometry.covering(&range);
        let count = geometry.blocks_of(size);
        let span = match (ranged, known_length) {
            (true, true) => wanted.clone(),
            (true, false) => geometry.windows(&wanted, count),
            (false, _) => 0..count,
        };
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
            for piece in pieces {
                match piece {
                    Piece::Memory { first, bytes } => { round.insert(first, Hand::Memory(bytes)); }
                    Piece::Disk { first, end, stored } => { round.insert(first, Hand::Disk { end, stored }); }
                    Piece::Wait(other) => waits.push(other),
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
                        let bytes = cache.fetch_claimed(provider.as_ref(), &provider_key, size, ranged, &geometry, &fetch, true,
                            version.as_ref(), &mut claims).await?;
                        Ok((fetch, claims, bytes))
                    }).await
                } else {
                    self.fetch_claimed(remote.as_ref(), remote_key, size, ranged, &geometry, &fetch, false, version, &mut claims).await
                        .map(|bytes| (fetch, claims, bytes))
                };
                let (pieces, owner, bytes) = match result {
                    Ok(result) => result,
                    Err(Error::MemoryLimit { .. }) => return self.read_through(remote.as_ref(), remote_key, size, range, reservation, version).await,
                    Err(error) => return Err(error),
                };
                claims = owner;
                for (blocks, bytes) in pieces.into_iter().zip(bytes) {
                    round.insert(blocks.start, Hand::Memory(bytes.share()));
                    fetched.insert((blocks.start, blocks.end), bytes);
                }
            }
            if waits.is_empty() { hands = Some(round); break; }
            for mut other in waits { self.cancellation.run_until_cancelled(other.changed()).await.ok_or_else(cache_closed)?.ok(); }
        }
        drop(claims);
        let Some(hands) = hands.filter(|hands| covers(hands, &wanted, &geometry)) else {
            return self.read_through(remote.as_ref(), remote_key, size, range, reservation, version).await;
        };
        let (shared, key_owned, span) = (Arc::clone(&keeping.shared), key.clone(), range.clone());
        let assembled = IoRegion::run_admitted(admission, move || {
            let range = span;
            let block_bytes = geometry.block_bytes;
            let read_disk = |first: u64, end: u64, stored: &Stored| {
                let blocks = first.max(wanted.start)..end.min(wanted.end);
                let within = geometry.bytes(blocks.clone(), size);
                let checksums = &stored.checksums[(blocks.start - first) as usize..(blocks.end - first) as usize];
                let offset = stored.payload_offset + (blocks.start - first) * block_bytes;
                match stored.region.read(offset, (within.end - within.start) as usize, block_bytes, checksums) {
                    Ok(Some(bytes)) => Some((within.start, bytes)),
                    unreadable => {
                        let reason = match unreadable { Err(error) => error.to_string(), _ => "a block no longer matches its checksum".into() };
                        tracing::warn!("Disk cache dropped blocks {first}.. of {key_owned}: {reason}");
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
                    Hand::Memory(bytes) if slices(bytes.len()) => reservation.finish_sharing(bytes.slice(within(first * block_bytes))).map(Ok),
                    Hand::Memory(bytes) => reservation.finish(Bytes::copy_from_slice(&bytes.as_slice()[within(first * block_bytes)])).map(Ok),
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
                    Hand::Memory(bytes) => (first * block_bytes, std::borrow::Cow::Borrowed(bytes.as_slice())),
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
            Err(reservation) => self.read_through(remote.as_ref(), remote_key, size, range, reservation, version).await,
        }
    }

    async fn fetch_claimed(&self, remote: &dyn ObjectStore, remote_key: &ObjectKey, size: u64, ranged: bool, geometry: &Geometry,
        fetch: &[Range<u64>], known_length: bool, version: Option<&rtdb_types::PhysicalObjectVersion>, claims: &mut Claims,
    ) -> Result<Vec<RetainedBytes>> {
        let bytes = self.fetch(remote, remote_key, size, ranged, geometry, fetch, known_length, version).await?;
        let keeping = self.keeping.as_ref().expect("the read owns cache claims");
        for (blocks, bytes) in fetch.iter().zip(&bytes) {
            self.keep(keeping, &claims.key, blocks.start, bytes.share(), &claims.mine);
        }
        claims.completed();
        Ok(bytes)
    }

    /// Fetches missing runs in the cache's memory and returns one allocation slice per run.
    async fn fetch(&self, remote: &dyn ObjectStore, remote_key: &ObjectKey, size: u64, ranged: bool, geometry: &Geometry, fetch: &[Range<u64>],
        known_length: bool, version: Option<&rtdb_types::PhysicalObjectVersion>) -> Result<Vec<RetainedBytes>> {
        if !ranged {
            let length = usize::try_from(size).map_err(|error| Error::Task(error.to_string()))?;
            let reservation = crate::cache::reserve_read(length, remote.whole_object_allocation(remote_key, length)?, |bytes| self.reserve(bytes))?;
            let _slot = self.fetch_slot().await?;
            let object = match version {
                Some(version) => self.cancelled(remote.get_reserved_versioned_scan_range(remote_key, version, size, 0..size, reservation)).await?,
                None => self.cancelled(remote.get_reserved_object(remote_key, reservation)).await?,
            };
            self.fetched(size);
            return Ok(fetch.iter().map(|blocks| { let bytes = geometry.bytes(blocks.clone(), size); object.slice(bytes.start as usize..bytes.end as usize) }).collect());
        }
        let request_limit = if known_length { (self.memory.limit_bytes() / 8).min(MAX_FETCH_BYTES) as u64 } else { 0 };
        let gap_limit = if known_length { geometry.block_bytes } else { 0 };
        let requests = fetch_requests(fetch, geometry, size, request_limit, gap_limit);
        let concurrency = if known_length { FETCH_AHEAD } else { 1 };
        let responses: Vec<_> = stream::iter(requests).map(|(pieces, range)| async move {
            let length = (range.end - range.start) as usize;
            let reservation = crate::cache::reserve_read(length, remote.scan_range_allocation(remote_key, length)?, |bytes| self.reserve(bytes))?;
            let response = self.fetch_range(remote, remote_key, size, range.clone(), reservation, version).await?;
            self.fetched(length as u64);
            Ok::<_, Error>((pieces, range.start, response))
        }).buffered(concurrency).try_collect().await?;
        Ok(responses.into_iter().flat_map(|(pieces, start, response)| fetch[pieces].iter().map(move |blocks| {
            let range = geometry.bytes(blocks.clone(), size);
            response.slice((range.start - start) as usize..(range.end - start) as usize)
        })).collect())
    }

    async fn fetch_range(&self, remote: &dyn ObjectStore, key: &ObjectKey, size: u64, range: Range<u64>, reservation: ReadReservation,
        version: Option<&rtdb_types::PhysicalObjectVersion>) -> Result<RetainedBytes> {
        let _slot = self.fetch_slot().await?;
        match version {
            Some(version) => self.cancelled(remote.get_reserved_versioned_scan_range(key, version, size, range, reservation)).await,
            None => self.cancelled(remote.get_reserved_scan_range(key, range, reservation)).await,
        }
    }

    async fn read_through(&self, remote: &dyn ObjectStore, remote_key: &ObjectKey, size: u64, range: Range<u64>, reservation: ReadReservation,
        version: Option<&rtdb_types::PhysicalObjectVersion>) -> Result<RetainedBytes> {
        let length = reservation.length() as u64;
        let bytes = if version.is_some() || remote.supports_scan_ranges(remote_key) {
            self.fetch_range(remote, remote_key, size, range, reservation, version).await?
        } else {
            let _slot = self.fetch_slot().await?;
            self.cancelled(remote.get_reserved_range(remote_key, range, reservation)).await?
        };
        self.fetched(length);
        self.unkept(length);
        Ok(bytes)
    }

    /// Keeps the extents of an object just uploaded from `source`, as far as the write buffer allows.
    async fn warm(&self, key: &ObjectKey, source: &Path) -> Result<()> {
        let Some(keeping) = &self.keeping else { return Ok(()) };
        let size = fs::metadata(source).map_err(|error| Error::io(source, error))?.len();
        let geometry = keeping.shared.geometry;
        let count = geometry.blocks_of(size);
        let mut claims = Claims::new(&keeping.shared, key);
        let pieces = keeping.shared.index.lock().plan(key, size, 0..count, 0..count, &claims.mine, &mut claims.claimed);
        let source = source.to_owned();
        for piece in pieces {
            let Piece::Fetch(blocks) = piece else { continue };
            let bytes = geometry.bytes(blocks.clone(), size);
            let length = (bytes.end - bytes.start) as usize;
            let Ok(reservation) = self.reserve(length) else { return Ok(()) };
            let path = source.clone();
            let read = IoRegion::run_admitted(self.operations.admit()?, move || {
                use std::os::unix::fs::FileExt;
                let mut buffer = vec![0; length];
                File::open(&path).and_then(|file| file.read_exact_at(&mut buffer, bytes.start)).map_err(|error| Error::io(&path, error))?;
                ReadReservation::new(length, reservation).finish(Bytes::from(buffer))
            }).await?;
            self.keep(keeping, key, blocks.start, read, &claims.mine);
        }
        Ok(())
    }
}

fn cache_closed() -> Error { Error::Closed("disk cache is closed".into()) }

fn sync(directory: &Path) -> Result<()> {
    crate::sync_directory(directory, crate::AppleSync::default()).map_err(|error| Error::io(directory, error))
}

/// Whether `hands`, keyed by their first block, hold every block of `wanted`.
fn fetch_requests(
    missing: &[Range<u64>], geometry: &Geometry, size: u64, request_limit: u64, gap_limit: u64,
) -> Vec<(Range<usize>, Range<u64>)> {
    let mut requests: Vec<(Range<usize>, Range<u64>)> = Vec::new();
    let mut gap_bytes = 0;
    for (piece, blocks) in missing.iter().enumerate() {
        let range = geometry.bytes(blocks.clone(), size);
        if let Some((pieces, previous)) = requests.last_mut()
            && let Some(gap) = range.start.checked_sub(previous.end)
            && gap <= gap_limit - gap_bytes
            && range.end - previous.start <= request_limit
        {
            pieces.end = piece + 1;
            previous.end = range.end;
            gap_bytes += gap;
        } else {
            requests.push((piece..piece + 1, range));
            gap_bytes = 0;
        }
    }
    requests
}

fn covers(hands: &BTreeMap<u64, Hand>, wanted: &Range<u64>, geometry: &Geometry) -> bool {
    let mut next = wanted.start;
    for (first, hand) in hands {
        let end = match hand {
            Hand::Memory(bytes) => first + (bytes.len() as u64).div_ceil(geometry.block_bytes),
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

    fn memory(blocks: u64) -> Hand { Hand::Memory(ReadReservation::new((blocks * 10) as usize, ()).finish(Bytes::from(vec![0; (blocks * 10) as usize])).unwrap()) }

    #[test]
    fn hands_cover_a_read_only_without_a_gap() {
        let geometry = Geometry { block_bytes: 10, extent_bytes: 40 };
        let hands = BTreeMap::from([(0, memory(1)), (1, memory(3))]);
        assert!(covers(&hands, &(0..4), &geometry));
        assert!(covers(&hands, &(2..3), &geometry));
        let gapped = BTreeMap::from([(0, memory(1)), (2, memory(2))]);
        assert!(!covers(&gapped, &(0..4), &geometry), "block 1 is in no hand");
        assert!(covers(&gapped, &(2..4), &geometry));
    }
}
