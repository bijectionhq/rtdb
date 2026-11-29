use std::{collections::BTreeMap, fs::{self, File, OpenOptions}, io::{Read, Seek, SeekFrom, Write}, ops::Range, path::{Path, PathBuf}, sync::{Arc, OnceLock, atomic::{AtomicU64, Ordering}}, time::SystemTime};
use async_trait::async_trait;
use bytes::Bytes;
use fs2::FileExt;
use parking_lot::Mutex;
use rtdb_columnar::{MemoryBudget, MemoryReservation};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::{Error, IoRegion, ObjectKey, ObjectStore, ReadReservation, Result, RetainedBytes, StoredObject,
    block_index::{BlockIndex, Hot, Part, Queued, Stored}, block_log::{self, BLOCKS, Region, Tombstones}};

/// Where an earlier version kept range copies, removed on opening.
const RANGES: &str = ".ranges";
/// The block index may hold this share of the cache's memory budget in metadata, and its write buffer the larger `BUFFER_SHARE`.
const INDEX_SHARE: usize = 16;
const BUFFER_SHARE: usize = 8;
/// The size of the aligned blocks a scan read is fetched and kept in, unless the cache is too small to hold regions of them.
pub const DEFAULT_BLOCK_BYTES: u64 = 1 << 20;
const MINIMUM_REGION_BYTES: u64 = 64 << 10;
const MAXIMUM_REGION_BYTES: u64 = 64 << 20;
const WRITE_BATCH: u64 = 4 << 20;
/// The regions a cache must hold to keep blocks: one open per queue, and room to evict and refill.
const KEPT_REGIONS: u64 = 4;
const TOMBSTONE_PRUNE: usize = 4096;
/// Rounds of waiting for blocks another read is fetching before a read fetches its range without the cache.
const WAIT_ROUNDS: usize = 4;

fn is_reserved(key: &ObjectKey) -> bool { matches!(key.as_str().split('/').next(), Some(BLOCKS | RANGES)) }

fn micros(time: SystemTime) -> u64 {
    time.duration_since(SystemTime::UNIX_EPOCH).unwrap_or_default().as_micros().min(u64::MAX as u128) as u64
}

/// The path moves when a leased file is invalidated; readers hold the lock while they open it.
struct CachedFile { path: parking_lot::RwLock<PathBuf>, size: u64 }
struct Entry {
    key: ObjectKey,
    file: OnceLock<CachedFile>,
    loading: Arc<tokio::sync::Mutex<()>>,
    accessed: AtomicU64,
    /// Set once the entry has left the cache, so its file goes with the last lease.
    retired: std::sync::atomic::AtomicBool,
    _reservation: Arc<MemoryReservation>,
}
impl Drop for Entry {
    fn drop(&mut self) {
        if self.retired.load(Ordering::Acquire) { if let Some(file) = self.file.get() { let _ = fs::remove_file(&*file.path.read()); } }
    }
}
/// `bytes` totals the sizes of the entries with files; the block log counts its own regions.
struct State { entries: BTreeMap<ObjectKey, Arc<Entry>>, clock: u64, bytes: u64, blocks: BlockIndex }
impl State {
    fn counted(&mut self, entry: &Entry, add: bool) {
        let Some(file) = entry.file.get() else { return };
        self.bytes = if add { self.bytes.saturating_add(file.size) } else { self.bytes.saturating_sub(file.size) };
    }
}

/// What the cache evicts next to make room: the least recently used idle whole file, or the region S3-FIFO picks, whichever is older.
enum Victim { File, Region(u64) }

pub struct DiskCache {
    root: PathBuf,
    block_directory: PathBuf,
    /// Whether the capacity holds enough block regions; a smaller cache keeps whole files only.
    keeps_blocks: bool,
    maximum_bytes: u64,
    memory: Arc<MemoryBudget>,
    state: Mutex<State>,
    tombstones: Mutex<Tombstones>,
    written: tokio::sync::Notify,
    operations: Arc<IoRegion>,
    cancellation: CancellationToken,
    _directory_lock: File,
    traffic: Traffic,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DiskCacheStats { pub maximum_bytes: u64, pub pinned_bytes: u64, pub evictable_bytes: u64 }

/// Upstream's `RemoteBufferPool` counters, accumulated since the cache opened.
#[derive(Default)]
struct Traffic { misses: AtomicU64, read: AtomicU64, written: AtomicU64 }
/// Reads the cache could not serve from disk, and bytes read from and written to the remote store through it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DiskCacheTraffic { pub misses: u64, pub network_read_bytes: u64, pub network_write_bytes: u64 }

/// The entry is taken on drop so that its reference is released under the cache's lock.
pub struct DiskLease { cache: Arc<DiskCache>, entry: Option<Arc<Entry>> }
impl DiskLease {
    fn new(cache: &Arc<DiskCache>, entry: Arc<Entry>) -> Self { Self { cache: Arc::clone(cache), entry: Some(entry) } }
    fn entry(&self) -> &Arc<Entry> { self.entry.as_ref().expect("a live disk lease holds its entry") }
    pub fn path(&self) -> PathBuf { self.entry().file.get().expect("published disk lease").path.read().clone() }
    fn open(&self) -> std::io::Result<File> { File::open(&*self.entry().file.get().expect("published disk lease").path.read()) }
    pub fn size(&self) -> u64 { self.entry().file.get().expect("published disk lease").size }
}
impl Drop for DiskLease {
    fn drop(&mut self) { if let Some(entry) = self.entry.take() { self.cache.release(entry); } }
}

/// The blocks a read claimed, released if it stops before fetching them so that waiting readers fetch them instead.
struct Claims<'a> { cache: &'a DiskCache, key: &'a ObjectKey, mine: &'a watch::Receiver<()>, blocks: Vec<u64> }
impl Drop for Claims<'_> {
    fn drop(&mut self) { if !self.blocks.is_empty() { self.cache.state.lock().blocks.abandon(self.key, &self.blocks, self.mine); } }
}

/// A block a read has in hand.
enum Piece { Memory(RetainedBytes), Disk(Stored) }

/// The contiguous runs of a sorted list of block numbers.
fn runs(blocks: &[u64]) -> Vec<Range<u64>> {
    let mut runs: Vec<Range<u64>> = Vec::new();
    for block in blocks {
        match runs.last_mut() {
            Some(run) if run.end == *block => run.end += 1,
            _ => runs.push(*block..*block + 1),
        }
    }
    runs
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

impl DiskCache {
    /// Opens the cache with blocks of [`DEFAULT_BLOCK_BYTES`].
    pub fn open(root: impl AsRef<Path>, maximum_bytes: u64, memory: Arc<MemoryBudget>) -> Result<Arc<Self>> {
        Self::open_with_blocks(root, maximum_bytes, memory, DEFAULT_BLOCK_BYTES)
    }

    /// Reuses complete files and kept blocks, and evicts to fit the configured cache capacity.
    /// Scan reads are fetched and kept in aligned blocks of `block_bytes`, at most half a region, where a region is a sixteenth of the capacity within fixed bounds.
    /// Pinned files may exceed capacity until their final lease is released; metadata, download chunks and blocks waiting to be written use `memory`.
    /// Holds an exclusive directory lock until all cache owners and leases are released.
    /// The region owner must call `close_and_wait` before dropping the cache or shutting down its Tokio runtime.
    pub fn open_with_blocks(root: impl AsRef<Path>, maximum_bytes: u64, memory: Arc<MemoryBudget>, block_bytes: u64) -> Result<Arc<Self>> {
        if maximum_bytes == 0 { return Err(Error::Task("Disk cache capacity must be positive".into())); }
        let operations = IoRegion::new();
        let selected = Arc::new(root.as_ref().to_path_buf());
        let _discovery = operations.admit_read(selected.clone(), ())?;
        fs::create_dir_all(selected.as_path()).map_err(|error| Error::io(selected.as_path(), error))?;
        let root = fs::canonicalize(selected.as_path()).map_err(|error| Error::io(selected.as_path(), error))?;
        let temporary = root.join(".tmp");
        private_directory(&temporary)?;
        let lock_path = temporary.join(".owner-lock");
        let create_lock = match fs::symlink_metadata(&lock_path) {
            Ok(metadata) if metadata.is_file() && !metadata.is_symlink() => false,
            Ok(_) => return Err(Error::InvalidKey(lock_path.display().to_string())),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => true,
            Err(error) => return Err(Error::io(&lock_path, error)),
        };
        let directory_lock = OpenOptions::new().create_new(create_lock).read(true).write(true).open(&lock_path).map_err(|error| Error::io(&lock_path, error))?;
        directory_lock.try_lock_exclusive().map_err(|error| Error::io(&lock_path, error))?;
        for item in fs::read_dir(&temporary).map_err(|error| Error::io(&temporary, error))? {
            let item = item.map_err(|error| Error::io(&temporary, error))?;
            if item.file_name() == ".owner-lock" { continue; }
            let path = item.path();
            if item.file_type().map_err(|error| Error::io(&path, error))?.is_dir() { fs::remove_dir_all(&path) } else { fs::remove_file(&path) }.map_err(|error| Error::io(&path, error))?;
        }
        let ranges = root.join(RANGES);
        if fs::symlink_metadata(&ranges).is_ok() {
            if fs::symlink_metadata(&ranges).is_ok_and(|metadata| metadata.is_dir() && !metadata.is_symlink()) { fs::remove_dir_all(&ranges) } else { fs::remove_file(&ranges) }
                .map_err(|error| Error::io(&ranges, error))?;
        }
        let blocks = root.join(BLOCKS);
        private_directory(&blocks)?;
        let tombstones = Tombstones::open(&blocks)?;
        let region_bytes = (maximum_bytes / 16).clamp(MINIMUM_REGION_BYTES, MAXIMUM_REGION_BYTES);
        let block_bytes = block_bytes.clamp(1, region_bytes / 2);
        let charge = Arc::into_inner(memory.reserve(0).map_err(|_| Error::MemoryLimit { requested: 0, limit: memory.limit_bytes(), retained: memory.used_bytes() })?)
            .ok_or_else(|| Error::Task("Disk cache index charge is shared".into()))?;
        let index = BlockIndex::new(block_bytes, region_bytes, maximum_bytes, charge, memory.limit_bytes() / INDEX_SHARE, (memory.limit_bytes() / BUFFER_SHARE) as u64);
        let cache = Arc::new(Self { root, block_directory: blocks, keeps_blocks: KEPT_REGIONS * region_bytes <= maximum_bytes, maximum_bytes, memory, state: Mutex::new(State { entries: BTreeMap::new(), clock: 0, bytes: 0, blocks: index }),
            tombstones: Mutex::new(tombstones), written: tokio::sync::Notify::new(),
            operations, cancellation: CancellationToken::new(), _directory_lock: directory_lock, traffic: Traffic::default() });
        cache.discover(&cache.root)?;
        cache.recover_blocks()?;
        cache.trim();
        Ok(cache)
    }

    /// Indexes the blocks of reopened regions that no tombstone retired and no whole file supersedes, then drops the tombstones no region needs.
    fn recover_blocks(&self) -> Result<()> {
        let tombstones = block_log::read_tombstones(&self.block_directory)?;
        let block_bytes = self.state.lock().blocks.block_bytes;
        let regions = block_log::recover_regions(&self.block_directory, block_bytes as u32)?;
        let oldest = {
            let mut state = self.state.lock();
            let State { entries, blocks, clock, .. } = &mut *state;
            let oldest = blocks.recover(regions, &tombstones, micros, |key| entries.get(key).is_some_and(|entry| entry.file.get().is_some()));
            *clock = (*clock).max(micros(SystemTime::now()));
            oldest
        };
        self.tombstones.lock().retain_newer_than(oldest)?;
        Ok(())
    }

    fn begin_operation(&self) -> Result<crate::io_region::IoAdmission> {
        self.operations.admit()
    }
    pub fn traffic(&self) -> DiskCacheTraffic {
        DiskCacheTraffic { misses: self.traffic.misses.load(Ordering::Relaxed), network_read_bytes: self.traffic.read.load(Ordering::Relaxed),
            network_write_bytes: self.traffic.written.load(Ordering::Relaxed) }
    }
    fn missed(&self, read_bytes: u64) {
        self.traffic.misses.fetch_add(1, Ordering::Relaxed);
        self.traffic.read.fetch_add(read_bytes, Ordering::Relaxed);
    }
    fn wrote(&self, bytes: u64) { self.traffic.written.fetch_add(bytes, Ordering::Relaxed); }
    /// Rejects new cache work, cancels downloads, and joins all admitted work, including blocking reads whose callers were cancelled
    /// and the writing of blocks already fetched.
    /// Existing leases remain pinned and keep the directory lock until released.
    pub async fn close_and_wait(&self) {
        self.operations.close();
        self.cancellation.cancel();
        self.operations.wait().await;
        self.state.lock().blocks.drop_buffered();
        self.written.notify_waiters();
    }

    /// Waits until the blocks fetched so far are written to disk or dropped.
    pub async fn wait_for_writes(&self) {
        loop {
            let written = self.written.notified();
            let mut written = std::pin::pin!(written);
            written.as_mut().enable();
            {
                let state = self.state.lock();
                if !state.blocks.flushing && !state.blocks.has_queue() { return; }
            }
            written.await;
        }
    }

    fn discover(&self, directory: &Path) -> Result<()> {
        for item in fs::read_dir(directory).map_err(|error| Error::io(directory, error))? {
            let item = item.map_err(|error| Error::io(directory, error))?;
            let path = item.path();
            let metadata = fs::symlink_metadata(&path).map_err(|error| Error::io(&path, error))?;
            if metadata.file_type().is_symlink() { continue; }
            if item.file_name() == ".tmp" { continue; }
            if directory == self.root && (item.file_name() == BLOCKS || item.file_name() == RANGES) { continue; }
            if metadata.is_dir() { self.discover(&path)?; continue; }
            if !metadata.is_file() { continue; }
            let relative = path.strip_prefix(&self.root).map_err(|error| Error::Task(error.to_string()))?;
            let key = ObjectKey::new(relative.to_string_lossy().replace(std::path::MAIN_SEPARATOR, "/"))?;
            let entry = self.new_entry(&key)?;
            let accessed = micros(metadata.accessed().unwrap_or(SystemTime::UNIX_EPOCH).max(metadata.modified().unwrap_or(SystemTime::UNIX_EPOCH)));
            entry.accessed.store(accessed, Ordering::Relaxed);
            let _ = entry.file.set(CachedFile { path: parking_lot::RwLock::new(path), size: metadata.len() });
            let mut state = self.state.lock();
            state.clock = state.clock.max(accessed);
            state.counted(&entry, true);
            state.entries.insert(key, Arc::new(entry));
        }
        Ok(())
    }
    fn reserve(&self, bytes: usize) -> Result<Arc<MemoryReservation>> {
        self.memory.reserve(bytes).map_err(|_| Error::MemoryLimit { requested: bytes, limit: self.memory.limit_bytes(), retained: self.memory.used_bytes() })
    }
    fn new_entry(&self, key: &ObjectKey) -> Result<Entry> {
        let bytes = key.as_str().len().checked_mul(3).and_then(|bytes| bytes.checked_add(self.root.as_os_str().len())).and_then(|bytes| bytes.checked_add(1024)).ok_or_else(|| Error::Task("Disk cache metadata allocation exceeds range".into()))?;
        Ok(Entry { key: key.clone(), file: OnceLock::new(), loading: Arc::new(tokio::sync::Mutex::new(())), accessed: AtomicU64::new(0), retired: Default::default(), _reservation: self.reserve(bytes)? })
    }
    fn entry(&self, key: &ObjectKey) -> Result<Arc<Entry>> {
        let mut state = self.state.lock();
        let entry = match state.entries.get(key) { Some(entry) => Arc::clone(entry), None => { let entry = Arc::new(self.new_entry(key)?); state.entries.insert(key.clone(), Arc::clone(&entry)); entry } };
        state.clock = state.clock.saturating_add(1);
        entry.accessed.store(state.clock, Ordering::Relaxed);
        Ok(entry)
    }
    /// Kept blocks count as evictable: a read holding one keeps its region file open, not its place in the cache.
    pub fn stats(&self) -> DiskCacheStats {
        let state = self.state.lock();
        let mut result = DiskCacheStats { maximum_bytes: self.maximum_bytes, pinned_bytes: 0, evictable_bytes: state.blocks.disk_bytes() };
        for entry in state.entries.values() {
            let size = entry.file.get().map_or(0, |file| file.size);
            if Arc::strong_count(entry) > 1 { result.pinned_bytes = result.pinned_bytes.saturating_add(size); } else { result.evictable_bytes = result.evictable_bytes.saturating_add(size); }
        }
        result
    }
    /// Removes a lease's entry if it never got a file and nobody else holds it.
    fn release(&self, entry: Arc<Entry>) {
        let mut state = self.state.lock();
        if entry.file.get().is_none() && Arc::strong_count(&entry) == 2
            && state.entries.get(&entry.key).is_some_and(|current| Arc::ptr_eq(current, &entry))
        {
            state.entries.remove(&entry.key);
        }
        drop(entry);
        self.trim_locked(&mut state);
    }
    fn trim(&self) { self.trim_locked(&mut self.state.lock()); }
    /// Evicts without giving blocks another pass, since reading them back would hold the lock through disk reads; the writer's evictions give it.
    fn trim_locked(&self, state: &mut State) {
        while state.bytes + state.blocks.disk_bytes() > self.maximum_bytes {
            match self.victim(state) {
                Some(Victim::File) => if !self.evict_oldest(state) { break },
                Some(Victim::Region(id)) => if let Some((region, _)) = state.blocks.evict_region(id, false) { region.remove(); },
                None => break,
            }
        }
    }
    fn victim(&self, state: &State) -> Option<Victim> {
        let file = state.entries.values().filter(|entry| entry.file.get().is_some() && Arc::strong_count(entry) == 1)
            .map(|entry| entry.accessed.load(Ordering::Relaxed)).min();
        match (file, state.blocks.victim()) {
            (Some(file), Some((id, created))) => Some(if created < file { Victim::Region(id) } else { Victim::File }),
            (Some(_), None) => Some(Victim::File),
            (None, Some((id, _))) => Some(Victim::Region(id)),
            (None, None) => None,
        }
    }
    fn cached_file(self: &Arc<Self>, key: &ObjectKey) -> Option<DiskLease> {
        let mut state = self.state.lock();
        let entry = state.entries.get(key).filter(|entry| entry.file.get().is_some()).cloned()?;
        state.clock = state.clock.saturating_add(1);
        entry.accessed.store(state.clock, Ordering::Relaxed);
        Some(DiskLease::new(self, entry))
    }

    /// The size of a whole cached file, or else the size the block index holds for the object.
    fn known_size(&self, cache_key: &ObjectKey) -> Option<u64> {
        let state = self.state.lock();
        state.entries.get(cache_key).and_then(|entry| entry.file.get()).map(|file| file.size).or_else(|| state.blocks.known_size(cache_key))
    }

    /// Reads `range` of an object of `size` bytes through the aligned blocks that cover it.
    /// Kept blocks are read from disk or the write buffer; missing ones are fetched in contiguous runs, one request per run, and buffered for the writer.
    /// A block another read is fetching is waited for rather than fetched twice.
    /// Where the blocks cannot be funded, or stay out of reach, the range is read from the provider without the cache.
    async fn read_blocks(self: &Arc<Self>, remote: &dyn ObjectStore, remote_key: &ObjectKey, cache_key: &ObjectKey, size: u64, range: Range<u64>,
        reservation: ReadReservation, operation: crate::io_region::IoAdmission) -> Result<RetainedBytes> {
        let block_bytes = self.state.lock().blocks.block_bytes;
        let wanted: Vec<u64> = (range.start / block_bytes..=(range.end - 1) / block_bytes).collect();
        let (sender, mine) = watch::channel(());
        let mut claims = Claims { cache: self.as_ref(), key: cache_key, mine: &mine, blocks: Vec::new() };
        let mut held: BTreeMap<u64, Piece> = BTreeMap::new();
        for _ in 0..WAIT_ROUNDS {
            let missing: Vec<u64> = wanted.iter().copied().filter(|block| !held.contains_key(block)).collect();
            let parts = self.state.lock().blocks.plan(cache_key, size, missing, &mine, &mut claims.blocks);
            let mut fetch = Vec::new();
            let mut waits = Vec::new();
            for (block, part) in parts {
                match part {
                    Part::Memory(bytes) => { held.insert(block, Piece::Memory(bytes)); }
                    Part::Disk(stored) => { held.insert(block, Piece::Disk(stored)); }
                    Part::Wait(other) => waits.push(other),
                    Part::Fetch => fetch.push(block),
                }
            }
            for run in runs(&fetch) {
                let (start, end) = (run.start * block_bytes, (run.end * block_bytes).min(size));
                let length = usize::try_from(end - start).map_err(|error| Error::Task(error.to_string()))?;
                let funded = remote.scan_range_allocation(remote_key, length)
                    .and_then(|allocation| crate::cache::reserve_read(length, allocation, |bytes| self.reserve(bytes)));
                let Ok(funded) = funded else {
                    drop(claims);
                    drop(sender);
                    return self.read_uncached(remote, remote_key, range, reservation).await;
                };
                let bytes = self.cancellation.run_until_cancelled(remote.get_reserved_scan_range(remote_key, start..end, funded))
                    .await.ok_or_else(cache_closed)??;
                self.missed(length as u64);
                {
                    let mut state = self.state.lock();
                    for block in run {
                        let from = (block * block_bytes - start) as usize;
                        let to = (((block + 1) * block_bytes).min(size) - start) as usize;
                        let piece = bytes.slice(from..to);
                        state.blocks.complete_fetch(cache_key, block, piece.share(), &mine);
                        held.insert(block, Piece::Memory(piece));
                    }
                }
            }
            if !fetch.is_empty() {
                sender.send_replace(());
                self.schedule_flush();
            }
            if waits.is_empty() { break; }
            for mut other in waits { self.cancellation.run_until_cancelled(other.changed()).await.ok_or_else(cache_closed)?.ok(); }
        }
        drop(claims);
        drop(sender);
        if held.len() != wanted.len() { return self.read_uncached(remote, remote_key, range, reservation).await; }
        let Ok(scratch) = self.reserve(block_bytes as usize) else { return self.read_uncached(remote, remote_key, range, reservation).await };
        let (cache, key, span) = (Arc::clone(self), cache_key.clone(), range.clone());
        let assembled = IoRegion::run_admitted(operation, move || {
            let range = span;
            let _scratch = scratch;
            let mut output = vec![0u8; reservation.length()];
            for (block, piece) in held {
                let block_start = block * block_bytes;
                let read;
                let bytes: &[u8] = match &piece {
                    Piece::Memory(bytes) => bytes.as_slice(),
                    Piece::Disk(stored) => match stored.region.read(stored.offset, stored.length, stored.checksum) {
                        Ok(Some(bytes)) => { read = bytes; &read }
                        unreadable => {
                            let reason = match unreadable { Err(error) => error.to_string(), _ => "its bytes no longer match their checksum".into() };
                            tracing::warn!("Disk cache dropped block {block} of {key}: {reason}");
                            cache.state.lock().blocks.discard_stored(&key, block, &stored.region);
                            return Ok(Err(reservation));
                        }
                    },
                };
                let from = range.start.max(block_start);
                let to = range.end.min(block_start + bytes.len() as u64);
                output[(from - range.start) as usize..(to - range.start) as usize].copy_from_slice(&bytes[(from - block_start) as usize..(to - block_start) as usize]);
            }
            reservation.finish(Bytes::from(output)).map(Ok)
        }).await?;
        match assembled {
            Ok(bytes) => Ok(bytes),
            Err(reservation) => self.read_uncached(remote, remote_key, range, reservation).await,
        }
    }

    async fn read_uncached(&self, remote: &dyn ObjectStore, remote_key: &ObjectKey, range: Range<u64>, reservation: ReadReservation) -> Result<RetainedBytes> {
        let length = reservation.length() as u64;
        let bytes = self.cancellation.run_until_cancelled(remote.get_reserved_scan_range(remote_key, range, reservation)).await.ok_or_else(cache_closed)??;
        self.missed(length);
        Ok(bytes)
    }

    /// Starts the writer if blocks wait for it and it is not running; the cache's region joins it on close.
    fn schedule_flush(self: &Arc<Self>) {
        {
            let mut state = self.state.lock();
            if state.blocks.flushing || !state.blocks.has_queue() { return; }
            state.blocks.flushing = true;
        }
        let Ok(operation) = self.begin_operation() else {
            self.state.lock().blocks.flushing = false;
            self.written.notify_waiters();
            return;
        };
        let cache = Arc::clone(self);
        tokio::spawn(IoRegion::run_admitted(operation, move || { cache.flush(); Ok(()) }));
    }

    /// Appends buffered blocks to the open region of their queue until none wait.
    /// It runs on through cancellation, since what it writes is already in memory and bounded by the write buffer.
    fn flush(self: &Arc<Self>) {
        loop {
            let batch = {
                let mut state = self.state.lock();
                let batch = state.blocks.take_batch(WRITE_BATCH);
                if batch.is_empty() {
                    state.blocks.flushing = false;
                    drop(state);
                    self.written.notify_waiters();
                    return;
                }
                batch
            };
            for queued in &batch {
                if let Err(error) = self.write_block(queued) {
                    tracing::debug!("Disk cache kept no copy of block {} of {}: {error}", queued.block, queued.key);
                    self.state.lock().blocks.discard_buffered(queued);
                }
            }
            self.trim();
            self.prune_tombstones();
        }
    }

    fn write_block(self: &Arc<Self>, queued: &Queued) -> Result<()> {
        let log = queued.buffered.log;
        let payload = queued.buffered.bytes.as_slice();
        let length = block_log::record_overhead(&queued.key) + payload.len() as u64;
        let writable = self.state.lock().blocks.writable(log, length);
        let (region, offset) = match writable {
            Some(writable) => writable,
            None => {
                let (id, region_bytes, block_bytes, headroom) = {
                    let mut state = self.state.lock();
                    state.blocks.seal(log);
                    (state.blocks.next_region_id(), state.blocks.region_bytes, state.blocks.block_bytes, state.blocks.open_headroom())
                };
                if length + block_log::REGION_HEADER > region_bytes || !self.make_room(region_bytes + headroom) {
                    return Err(Error::Task("Disk cache has no room for another block region".into()));
                }
                let region = Region::create(&self.block_directory, id, log, block_bytes as u32)?;
                let mut state = self.state.lock();
                let created = state.clock;
                state.blocks.add_region(region, created)
            }
        };
        let checksum = crc32fast::hash(payload);
        let record = block_log::Record { seq: queued.buffered.seq, block: queued.block, object_size: queued.object_size, payload_len: payload.len() as u32, payload_crc: checksum };
        let (payload_offset, end) = region.append(offset, &queued.key, &record, payload)?;
        self.state.lock().blocks.finish_write(queued, &region, payload_offset, end, checksum);
        Ok(())
    }

    /// Evicts until `needed` more bytes fit, reading back the blocks of an evicted region that earned another pass so the writer keeps them in main.
    fn make_room(&self, needed: u64) -> bool {
        if needed > self.maximum_bytes { return false; }
        loop {
            let evicted = {
                let mut state = self.state.lock();
                if state.bytes + state.blocks.disk_bytes() + needed <= self.maximum_bytes { return true; }
                match self.victim(&state) {
                    None => return false,
                    Some(Victim::File) => { if !self.evict_oldest(&mut state) { return false; } continue; }
                    Some(Victim::Region(id)) => state.blocks.evict_region(id, true),
                }
            };
            let Some((region, hot)) = evicted else { return false };
            let read: Vec<(Hot, Option<RetainedBytes>)> = hot.into_iter().map(|hot| { let bytes = self.read_back(&hot); (hot, bytes) }).collect();
            let mut state = self.state.lock();
            for (hot, bytes) in read { state.blocks.reinsert(hot, bytes); }
            drop(state);
            region.remove();
        }
    }

    fn read_back(&self, hot: &Hot) -> Option<RetainedBytes> {
        let reservation = self.reserve(hot.stored.length as usize).ok()?;
        let bytes = hot.stored.region.read(hot.stored.offset, hot.stored.length, hot.stored.checksum).ok()??;
        ReadReservation::new(bytes.len(), reservation).finish(Bytes::from(bytes)).ok()
    }

    fn prune_tombstones(&self) {
        let mut tombstones = self.tombstones.lock();
        if tombstones.appended < TOMBSTONE_PRUNE { return; }
        let oldest = self.state.lock().blocks.oldest_record();
        if let Err(error) = tombstones.retain_newer_than(oldest) { tracing::warn!("Disk cache kept its block tombstones: {error}"); }
    }

    /// Concurrent readers share a load; cancellation discards its temporary file and leaves the next caller able to retry.
    pub async fn get(self: &Arc<Self>, cache_key: &ObjectKey, store: &dyn ObjectStore, remote_key: &ObjectKey) -> Result<DiskLease> {
        if is_reserved(cache_key) { return Err(Error::InvalidKey(cache_key.to_string())); }
        let _operation = self.begin_operation()?;
        let entry = self.entry(cache_key)?;
        let lease = DiskLease::new(self, entry);
        let guard = self.cancellation.run_until_cancelled(lease.entry().loading.lock()).await.ok_or_else(cache_closed)?;
        if lease.entry().file.get().is_none() {
            let mut temporary = tempfile::NamedTempFile::new_in(self.root.join(".tmp")).map_err(|error| Error::io(&self.root, error))?;
            let streamed = self.cancellation.run_until_cancelled(store.try_fill_disk_cache(remote_key, &mut temporary, &self.memory))
                .await.ok_or_else(cache_closed)??;
            let size = match streamed {
                Some(size) => size,
                None => self.fill_with_reserved_reads(store, remote_key, &mut temporary).await?,
            };
            if self.cancellation.is_cancelled() { return Err(cache_closed()); }
            self.publish(cache_key, &lease.entry(), temporary, size)?;
            self.missed(size);
        }
        drop(guard);
        self.trim();
        Ok(lease)
    }
    async fn fill_with_reserved_reads(
        &self, store: &dyn ObjectStore, remote_key: &ObjectKey, temporary: &mut tempfile::NamedTempFile,
    ) -> Result<u64> {
        let object = self.cancellation.run_until_cancelled(store.head(remote_key)).await.ok_or_else(cache_closed)??;
        let ranges = store.supports_scan_ranges(remote_key);
        let chunk_size = if ranges {
            (1024 * 1024).min(self.memory.limit_bytes().saturating_sub(self.memory.used_bytes()) / 2).max(1) as u64
        } else {
            object.size.max(1)
        };
        let mut offset = 0;
        while offset < object.size {
            let end = object.size.min(offset.saturating_add(chunk_size));
            let length = usize::try_from(end - offset).map_err(|error| Error::Task(error.to_string()))?;
            let bytes = self.cancellation.run_until_cancelled(async {
                if ranges {
                    let allocation = store.scan_range_allocation(remote_key, length)?;
                    let reservation = crate::cache::reserve_read(length, allocation, |bytes| self.reserve(bytes))?;
                    store.get_reserved_range(remote_key, offset..end, reservation).await
                } else {
                    let allocation = store.whole_object_allocation(remote_key, length)?;
                    let reservation = crate::cache::reserve_read(length, allocation, |bytes| self.reserve(bytes))?;
                    store.get_reserved_object(remote_key, reservation).await
                }
            }).await.ok_or_else(cache_closed)??;
            temporary.write_all(bytes.as_slice()).map_err(|error| Error::io(temporary.path(), error))?;
            offset = end;
        }
        Ok(object.size)
    }

    fn publish(&self, key: &ObjectKey, entry: &Arc<Entry>, temporary: tempfile::NamedTempFile, size: u64) -> Result<()> {
        let mut state = self.state.lock();
        let current = state.entries.get(key).is_some_and(|current| Arc::ptr_eq(current, entry));
        let path = if current {
            let path = self.root.join(key.as_str());
            let parent = path.parent().ok_or_else(|| Error::InvalidKey(key.to_string()))?;
            fs::create_dir_all(parent).map_err(|error| Error::io(parent, error))?;
            temporary.persist(&path).map_err(|error| Error::io(&path, error.error))?;
            path
        } else {
            debug_assert!(entry.retired.load(Ordering::Acquire));
            temporary.keep().map_err(|error| Error::io(error.file.path(), error.error))?.1
        };
        entry.file.set(CachedFile { path: parking_lot::RwLock::new(path), size })
            .map_err(|_| Error::Task("Disk cache entry published twice".into()))?;
        if current {
            state.counted(entry, true);
            state.blocks.superseded(key);
        }
        Ok(())
    }

    /// Drops the cached copy of a key and its kept blocks, so the next read goes to the remote store.
    /// An idle file is removed now. A leased one moves into the staging directory, where its readers keep it until the last lease ends and a restart clears it.
    /// Where a block record of the key may be on disk, a synced tombstone keeps a restart from recovering it.
    pub fn invalidate(&self, cache_key: &ObjectKey) -> Result<()> {
        let (retired, tombstone) = {
            let mut state = self.state.lock();
            let retired = self.retire(&mut state, cache_key);
            (retired, state.blocks.invalidate(cache_key))
        };
        if let Some(seq) = tombstone { self.tombstones.lock().append(cache_key, seq)?; }
        retired
    }

    fn retire(&self, state: &mut State, cache_key: &ObjectKey) -> Result<()> {
        let Some(entry) = state.entries.get(cache_key) else { return Ok(()) };
        if let Some(file) = entry.file.get() {
            let staging = self.root.join(".tmp");
            let retired = tempfile::Builder::new().prefix("retired-").tempfile_in(&staging).map_err(|error| Error::io(&staging, error))?
                .into_temp_path().keep().map_err(|error| Error::io(&staging, error.error))?;
            let mut path = file.path.write();
            match fs::rename(&*path, &retired) {
                Ok(()) => *path = retired,
                Err(error) => {
                    let _ = fs::remove_file(&retired);
                    if error.kind() != std::io::ErrorKind::NotFound { return Err(Error::io(&*path, error)); }
                    *path = retired;
                }
            }
        }
        entry.retired.store(true, Ordering::Release);
        if let Some(entry) = state.entries.remove(cache_key) { state.counted(&entry, false); }
        Ok(())
    }

    fn evict_oldest(&self, state: &mut State) -> bool {
        let Some(key) = state.entries.iter()
            .filter(|(_, entry)| entry.file.get().is_some() && Arc::strong_count(entry) == 1)
            .min_by_key(|(_, entry)| entry.accessed.load(Ordering::Relaxed)).map(|(key, _)| key.clone()) else { return false };
        let Some(entry) = state.entries.remove(&key) else { return false };
        let path = entry.file.get().expect("an evicted entry has a file").path.read().clone();
        match fs::remove_file(&path) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                tracing::warn!("Disk cache eviction failed at {}: {error}", path.display());
                state.entries.insert(key, entry);
                false
            }
            _ => {
                state.counted(&entry, false);
                true
            }
        }
    }
    pub fn scope(self: &Arc<Self>, namespace: ObjectKey, remote: Arc<dyn ObjectStore>) -> Result<Arc<dyn ObjectStore>> {
        self.scope_in(namespace, remote, Arc::clone(&self.operations))
    }
    /// Gates this store's requests with `io`, including cache hits and retained blocking work.
    /// Its owner closes and joins that region after consumers finish; other cache scopes remain usable.
    /// The remote capability must retain any offloaded provider work in the same region.
    pub fn scope_in(self: &Arc<Self>, namespace: ObjectKey, remote: Arc<dyn ObjectStore>, io: Arc<IoRegion>) -> Result<Arc<dyn ObjectStore>> {
        if !remote.permits_shared_read_cache() {
            return Err(Error::Closed("The object owner requires a fresh read for each use".into()));
        }
        if is_reserved(&namespace) { return Err(Error::InvalidKey(namespace.to_string())); }
        Ok(Arc::new(DiskCachedStore { cache: Arc::clone(self), namespace, remote, io }))
    }

    /// Caches a completed immutable upload; the caller keeps `source` unchanged until this returns.
    /// The source file remains at its original path.
    pub async fn put_file(self: &Arc<Self>, key: &ObjectKey, source: &Path) -> Result<()> {
        if is_reserved(key) { return Err(Error::InvalidKey(key.to_string())); }
        self.put_file_admitted(key, source, None).await
    }
    async fn put_file_admitted(self: &Arc<Self>, key: &ObjectKey, source: &Path, scope: Option<crate::io_region::IoAdmission>) -> Result<()> {
        let operation = self.begin_operation()?;
        let operation = match scope { Some(scope) => operation.and(scope), None => operation };
        let lease = DiskLease::new(self, self.entry(key)?);
        let guard = self.cancellation.run_until_cancelled(Arc::clone(&lease.entry().loading).lock_owned()).await.ok_or_else(cache_closed)?;
        if lease.entry().file.get().is_some() { return Ok(()); }
        let input = File::open(source).map_err(|error| Error::io(source, error))?;
        let paths = self.reserve(source.as_os_str().len().checked_add(key.as_str().len()).and_then(|size| size.checked_add(1024)).ok_or_else(|| Error::Task("Cache copy path allocation exceeds range".into()))?)?;
        let (cache, source, key) = (Arc::clone(self), source.to_owned(), key.clone());
        IoRegion::run_admitted(operation, move || {
            let (cache, source, key, lease, _guard, mut input, _paths) = (cache, source, key, lease, guard, input, paths);
            let size = input.metadata().map_err(|error| Error::io(&source, error))?.len();
            let chunk_size = (64 * 1024).min(cache.memory.limit_bytes().saturating_sub(cache.memory.used_bytes()) / 2).max(1);
            let _reservation = cache.reserve(chunk_size)?;
            let mut chunk = vec![0u8; chunk_size];
            let mut temporary = tempfile::NamedTempFile::new_in(cache.root.join(".tmp")).map_err(|error| Error::io(&cache.root, error))?;
            let mut remaining = size;
            while remaining > 0 {
                if cache.cancellation.is_cancelled() { return Err(cache_closed()); }
                let length = remaining.min(chunk_size as u64) as usize;
                input.read_exact(&mut chunk[..length]).map_err(|error| Error::io(&source, error))?;
                temporary.write_all(&chunk[..length]).map_err(|error| Error::io(temporary.path(), error))?;
                remaining -= length as u64;
            }
            cache.publish(&key, &lease.entry(), temporary, size)
        }).await
    }
}

fn cache_closed() -> Error { Error::Closed("disk cache is closed".into()) }

struct DiskCachedStore { cache: Arc<DiskCache>, namespace: ObjectKey, remote: Arc<dyn ObjectStore>, io: Arc<IoRegion> }
struct OwnedRead(RetainedBytes);
impl AsRef<[u8]> for OwnedRead { fn as_ref(&self) -> &[u8] { self.0.as_slice() } }
impl DiskCachedStore {
    fn key(&self, key: &ObjectKey) -> Result<ObjectKey> { ObjectKey::new(format!("{}/{key}", self.namespace)) }
}
#[async_trait]
impl ObjectStore for DiskCachedStore {
    fn s3_publication_address(&self, key: &ObjectKey) -> Option<(rtdb_types::S3ObjectNamespace, String)> {
        self.remote.s3_publication_address(key)
    }
    fn permits_shared_read_cache(&self) -> bool { self.remote.permits_shared_read_cache() }
    fn apple_sync(&self) -> crate::AppleSync { self.remote.apple_sync() }
    fn local_maintenance_store(&self) -> Option<&crate::LocalStore> { self.remote.local_maintenance_store() }
    fn index_page_lifecycle(&self) -> Option<&dyn crate::object_store::IndexPageLifecycle> {
        self.remote.index_page_lifecycle()
    }
    async fn admit_catalog(
        &self, cut: Option<rtdb_types::CatalogCut>, checkpoint: Option<rtdb_types::CatalogCheckpoint>,
    ) -> rtdb_types::Result<Option<Arc<dyn Send + Sync>>> {
        self.remote.admit_catalog(cut, checkpoint).await
    }
    fn defers_trie_releases(&self) -> bool { self.remote.defers_trie_releases() }
    fn releases_receipt_l0(&self) -> bool { self.remote.releases_receipt_l0() }
    async fn advance_catalog_floor(&self, installed: rtdb_types::CatalogCut) -> rtdb_types::Result<bool> {
        self.remote.advance_catalog_floor(installed).await
    }
    async fn release_trie_files(&self, receipt: &ObjectKey, contents: Bytes) -> rtdb_types::Result<bool> {
        self.remote.release_trie_files(receipt, contents).await
    }
    async fn close_classic_trie_admission(&self, cut: rtdb_types::CatalogCut, paths: &[Option<&str>]) -> rtdb_types::Result<Vec<bool>> {
        self.remote.close_classic_trie_admission(cut, paths).await
    }
    async fn classic_trie_retirement_ready(&self, key: &ObjectKey, version: Option<&rtdb_types::PhysicalObjectVersion>)
        -> rtdb_types::Result<bool> {
        self.remote.classic_trie_retirement_ready(key, version).await
    }
    async fn settle_classic_trie(&self, key: &ObjectKey, version: Option<&rtdb_types::PhysicalObjectVersion>)
        -> rtdb_types::Result<()> {
        let _scope = self.io.admit()?;
        let _operation = self.cache.begin_operation()?;
        self.remote.settle_classic_trie(key, version).await?;
        self.cache.invalidate(&self.key(key)?)?;
        Ok(())
    }
    fn supports_directory_page_release(&self) -> bool { self.remote.supports_directory_page_release() }
    async fn release_entity_directory_page(&self, key: &ObjectKey, cut: Option<rtdb_types::CatalogCut>) -> rtdb_types::Result<bool> {
        let _scope = self.io.admit()?;
        let _operation = self.cache.begin_operation()?;
        if !self.remote.release_entity_directory_page(key, cut).await? { return Ok(false); }
        self.cache.invalidate(&self.key(key)?)?;
        Ok(true)
    }
    async fn release_entity_directory_pages(&self, keys: &[ObjectKey], cut: Option<rtdb_types::CatalogCut>) -> rtdb_types::Result<usize> {
        let _scope = self.io.admit()?;
        let _operation = self.cache.begin_operation()?;
        let released = self.remote.release_entity_directory_pages(keys, cut).await?;
        for key in &keys[..released] { self.cache.invalidate(&self.key(key)?)?; }
        Ok(released)
    }

    async fn search_staging_owner(&self) -> rtdb_types::Result<Option<rtdb_format::search_manifest::SearchStagingOwner>> {
        self.remote.search_staging_owner().await
    }
    async fn search_staging_drained(&self, owner: rtdb_format::search_manifest::SearchStagingOwner) -> rtdb_types::Result<bool> {
        self.remote.search_staging_drained(owner).await
    }
    fn requires_search_publication(&self) -> bool { self.remote.requires_search_publication() }
    fn releases_exact_search_runs(&self) -> bool { self.remote.releases_exact_search_runs() }
    async fn permits_search_release(&self, key: &ObjectKey, publication: Option<&rtdb_format::log::proto::PublishedObjectVersion>,
        cut: Option<rtdb_types::CatalogCut>) -> rtdb_types::Result<bool> {
        let _scope = self.io.admit()?;
        self.remote.permits_search_release(key, publication, cut).await
    }
    async fn permits_search_tombstone_prune(&self, key: &ObjectKey, publication: Option<&rtdb_format::log::proto::PublishedObjectVersion>,
        checkpoint: rtdb_types::BlockIndex, cut: rtdb_types::CatalogCut) -> rtdb_types::Result<bool> {
        let _scope = self.io.admit()?;
        self.remote.permits_search_tombstone_prune(key, publication, checkpoint, cut).await
    }
    async fn release_search_run(&self, key: &ObjectKey, publication: Option<&rtdb_format::log::proto::PublishedObjectVersion>,
        cut: Option<rtdb_types::CatalogCut>) -> rtdb_types::Result<bool> {
        let _scope = self.io.admit()?;
        let _operation = self.cache.begin_operation()?;
        if !self.remote.release_search_run(key, publication, cut).await? { return Ok(false); }
        self.cache.invalidate(&self.key(key)?)?;
        Ok(true)
    }

    async fn head(&self, key: &ObjectKey) -> Result<StoredObject> {
        let _scope = self.io.admit_read(self.cache.clone(), self.key(key)?)?;
        let _operation = self.cache.begin_operation()?;
        let cache_key = self.key(key)?;
        if let Some(size) = self.cache.known_size(&cache_key) { return Ok(StoredObject { key: key.clone(), size }); }
        let object = self.cache.cancellation.run_until_cancelled(self.remote.head(key)).await.ok_or_else(cache_closed)??;
        if self.remote.supports_scan_ranges(key) { self.cache.state.lock().blocks.note_size(&cache_key, object.size); }
        Ok(object)
    }
    async fn head_fresh(&self, key: &ObjectKey) -> Result<StoredObject> {
        let _scope = self.io.admit_read(self.cache.clone(), self.key(key)?)?;
        let _operation = self.cache.begin_operation()?;
        self.cache.cancellation.run_until_cancelled(self.remote.head_fresh(key)).await.ok_or_else(cache_closed)?
    }
    async fn observe_head(&self, key: &ObjectKey) -> Result<crate::ObjectObservation<StoredObject>> {
        self.remote.observe_head(key).await
    }
    async fn observe_heads(&self, keys: &[ObjectKey]) -> Result<std::collections::BTreeMap<ObjectKey, crate::ObjectObservation<StoredObject>>> {
        self.remote.observe_heads(keys).await
    }
    async fn observe_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<crate::ObjectObservation<Bytes>> {
        self.remote.observe_range(key, range).await
    }
    async fn retirement_version(&self, key: &ObjectKey) -> Result<Option<rtdb_types::PhysicalObjectVersion>> {
        let _scope = self.io.admit_read(self.cache.clone(), self.key(key)?)?;
        let _operation = self.cache.begin_operation()?;
        self.cache.cancellation.run_until_cancelled(self.remote.retirement_version(key)).await.ok_or_else(cache_closed)?
    }
    async fn retirement_publication(&self, key: &ObjectKey) -> Result<Option<rtdb_types::PhysicalObjectPublication>> {
        let _scope = self.io.admit_read(self.cache.clone(), self.key(key)?)?;
        let _operation = self.cache.begin_operation()?;
        self.cache.cancellation.run_until_cancelled(self.remote.retirement_publication(key)).await.ok_or_else(cache_closed)?
    }
    async fn get(&self, key: &ObjectKey) -> Result<Bytes> {
        self.get_range(key, 0..self.head(key).await?.size).await
    }
    async fn get_fresh(&self, key: &ObjectKey) -> Result<Bytes> {
        let _scope = self.io.admit_read(self.cache.clone(), self.key(key)?)?;
        let _operation = self.cache.begin_operation()?;
        self.cache.cancellation.run_until_cancelled(self.remote.get_fresh(key)).await.ok_or_else(cache_closed)?
    }
    async fn get_fresh_exact(&self, key: &ObjectKey, length: usize) -> Result<Bytes> { self.remote.get_fresh_exact(key, length).await }
    async fn observe_fresh_exact(&self, key: &ObjectKey, length: usize) -> Result<crate::ObjectObservation<Bytes>> {
        let _scope = self.io.admit_read(self.cache.clone(), self.key(key)?)?;
        let _operation = self.cache.begin_operation()?;
        self.cache.cancellation.run_until_cancelled(self.remote.observe_fresh_exact(key, length)).await.ok_or_else(cache_closed)?
    }
    async fn get_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<Bytes> {
        let length = usize::try_from(range.end.checked_sub(range.start).ok_or_else(|| Error::InvalidRange { key: key.to_string(), start: range.start, end: range.end, length: 0 })?).map_err(|error| Error::Task(error.to_string()))?;
        let reservation = ReadReservation::new(length, self.cache.reserve(length)?);
        self.get_reserved_range(key, range, reservation).await.map(|bytes| Bytes::from_owner(OwnedRead(bytes)))
    }
    async fn get_reserved_range(&self, key: &ObjectKey, range: Range<u64>, reservation: ReadReservation) -> Result<RetainedBytes> {
        let scope = self.io.admit_read(self.cache.clone(), self.key(key)?)?;
        let cache_key = self.key(key)?;
        let lease = self.cache.get(&cache_key, self.remote.as_ref(), key).await?;
        if range.end.checked_sub(range.start) != Some(reservation.length() as u64) || range.end > lease.size() {
            return Err(Error::InvalidRange { key: key.to_string(), start: range.start, end: range.end, length: lease.size() });
        }
        let operation = self.cache.begin_operation()?.and(scope);
        IoRegion::run_admitted(operation, move || {
            let lease = lease;
            let mut file = lease.open().map_err(|error| Error::io(lease.path(), error))?;
            file.seek(SeekFrom::Start(range.start)).map_err(|error| Error::io(lease.path(), error))?;
            let mut bytes = vec![0; reservation.length()];
            file.read_exact(&mut bytes).map_err(|error| Error::io(lease.path(), error))?;
            reservation.finish(Bytes::from(bytes))
        }).await
    }
    fn supports_scan_ranges(&self, key: &ObjectKey) -> bool { self.remote.supports_scan_ranges(key) }
    fn supports_observed_scan_ranges(&self, key: &ObjectKey) -> bool { self.remote.supports_observed_scan_ranges(key) }

    async fn get_reserved_scan_range(&self, key: &ObjectKey, range: Range<u64>, reservation: ReadReservation) -> Result<RetainedBytes> {
        let scope = self.io.admit_read(self.cache.clone(), self.key(key)?)?;
        let operation = self.cache.begin_operation()?.and(scope);
        let cache_key = self.key(key)?;
        if let Some(lease) = self.cache.cached_file(&cache_key) {
            let key = key.clone();
            return IoRegion::run_admitted(operation, move || {
                let file = lease.open().map_err(|error| Error::io(lease.path(), error))?;
                let path = lease.path().to_path_buf();
                let local = crate::LocalFile::whole(file, Some(lease)).map_err(|error| Error::io(&path, error))?;
                crate::object_store::map_range(local, &key, range, reservation)
            }).await;
        }
        if !self.cache.keeps_blocks { return self.cache.read_uncached(self.remote.as_ref(), key, range, reservation).await; }
        reservation.check_range(&range)?;
        let size = match self.cache.known_size(&cache_key) {
            Some(size) => size,
            None => {
                let object = self.cache.cancellation.run_until_cancelled(self.remote.head(key)).await.ok_or_else(cache_closed)??;
                self.cache.state.lock().blocks.note_size(&cache_key, object.size);
                object.size
            }
        };
        if range.end > size { return Err(Error::InvalidRange { key: key.to_string(), start: range.start, end: range.end, length: size }); }
        if range.is_empty() { return reservation.finish(Bytes::new()); }
        self.cache.read_blocks(self.remote.as_ref(), key, &cache_key, size, range, reservation, operation).await
    }
    async fn put(&self, key: &ObjectKey, bytes: Bytes) -> Result<()> {
        let _scope = self.io.admit()?;
        let _operation = self.cache.begin_operation()?;
        let length = bytes.len() as u64;
        self.remote.put(key, bytes).await?;
        self.cache.wrote(length);
        Ok(())
    }
    /// The lease pins the cached file, so the cache neither evicts nor counts as free what a reader still maps.
    async fn local_file(&self, key: &ObjectKey) -> Result<Option<crate::LocalFile>> {
        let scope = self.io.admit_read(self.cache.clone(), self.key(key)?)?;
        let lease = self.cache.get(&self.key(key)?, self.remote.as_ref(), key).await?;
        let operation = self.cache.begin_operation()?.and(scope);
        IoRegion::run_admitted(operation, move || {
            let file = lease.open().map_err(|error| Error::io(lease.path(), error))?;
            let path = lease.path().to_path_buf();
            Ok(Some(crate::LocalFile::whole(file, Some(lease)).map_err(|error| Error::io(&path, error))?))
        }).await
    }
    async fn cached_local_file(&self, key: &ObjectKey) -> Result<Option<crate::LocalFile>> {
        let scope = self.io.admit_read(self.cache.clone(), self.key(key)?)?;
        let operation = self.cache.begin_operation()?.and(scope);
        let Some(lease) = self.cache.cached_file(&self.key(key)?) else { return Ok(None) };
        IoRegion::run_admitted(operation, move || {
            let file = lease.open().map_err(|error| Error::io(lease.path(), error))?;
            let path = lease.path().to_path_buf();
            Ok(Some(crate::LocalFile::whole(file, Some(lease)).map_err(|error| Error::io(&path, error))?))
        }).await
    }
    async fn put_with_publication(&self, key: &ObjectKey, bytes: Bytes) -> Result<Option<rtdb_types::PhysicalObjectPublication>> {
        let _scope = self.io.admit()?;
        let _operation = self.cache.begin_operation()?;
        let length = bytes.len() as u64;
        let publication = self.remote.put_with_publication(key, bytes).await?;
        self.cache.wrote(length);
        Ok(publication)
    }
    async fn put_file(&self, key: &ObjectKey, source: &Path) -> Result<()> {
        self.put_file_with_publication(key, source).await.map(drop)
    }
    async fn put_file_with_publication(&self, key: &ObjectKey, source: &Path) -> Result<Option<rtdb_types::PhysicalObjectPublication>> {
        let scope = self.io.admit()?;
        let _operation = self.cache.begin_operation()?;
        let written = self.remote.put_file_with_publication(key, source).await?;
        self.cache.wrote(fs::metadata(source).map_err(|error| Error::io(source, error))?.len());
        self.cache.put_file_admitted(&self.key(key)?, source, Some(scope)).await?;
        Ok(written)
    }
    async fn list(&self, directory: Option<&ObjectKey>) -> Result<Vec<StoredObject>> { let _scope = self.io.admit_read(self.cache.clone(), (self.namespace.clone(), directory.cloned()))?; let _operation = self.cache.begin_operation()?; self.cache.cancellation.run_until_cancelled(self.remote.list(directory)).await.ok_or_else(cache_closed)? }
    async fn delete(&self, key: &ObjectKey) -> Result<()> {
        let _scope = self.io.admit()?;
        let _operation = self.cache.begin_operation()?;
        self.remote.delete(key).await?;
        self.cache.invalidate(&self.key(key)?)
    }
    async fn reclaim_unreachable_object(&self, key: &ObjectKey) -> Result<bool> {
        let _scope = self.io.admit()?;
        let _operation = self.cache.begin_operation()?;
        if !self.remote.reclaim_unreachable_object(key).await? {
            return Ok(false);
        }
        self.cache.invalidate(&self.key(key)?)?;
        Ok(true)
    }
    fn queues_offloaded_payload_reclamation(&self) -> bool { self.remote.queues_offloaded_payload_reclamation() }
    async fn collect_recovery_file(&self, key: &ObjectKey) -> rtdb_types::Result<()> {
        let _scope = self.io.admit()?;
        let _operation = self.cache.begin_operation()?;
        self.remote.collect_recovery_file(key).await?;
        self.cache.invalidate(&self.key(key)?).map_err(Into::into)
    }
    async fn forget(&self, key: &ObjectKey) -> Result<()> { let _scope = self.io.admit()?; self.cache.invalidate(&self.key(key)?) }
    async fn copy(&self, source: &ObjectKey, destination: &ObjectKey) -> Result<()> { let _scope = self.io.admit()?; let _operation = self.cache.begin_operation()?; self.remote.copy(source, destination).await }
}
