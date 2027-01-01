//! Sealed-byte disk read tier with a dedicated writer, CRC32-verified region files,
//! second-chance region eviction and durable tombstones (Pass L §3.3).
//!
//! Holds ONLY sealed bytes — never sees keys or plaintext.

use std::{
    collections::{BTreeMap, VecDeque},
    fs::{self, File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    ops::Range,
    path::{Path, PathBuf},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
};

use bytes::Bytes;
#[cfg(not(target_arch = "wasm32"))]
use fs2::FileExt;
use parking_lot::Mutex;
use rtdb_unit_contract::{error::{Error, Result}, key::ObjectKey};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use bijection_effects::Monotonic;
use tokio::{
    io::AsyncWriteExt,
    sync::{mpsc, oneshot},
};

use crate::cache_step::outlives;
use crate::disk_cache_step::{
    CHECKSUM_BYTES, EvictAction, MAX_CACHE_RECORD_KEY_BYTES, MAXIMUM_REGION_BYTES, RECORD_HEADER_BYTES,
    continue_eviction, eviction_pending, header_intact,
    advance_recovered_seq, block_storage_len, cached_range_bounds, evict_step, fit_geometry,
    invalidate_key_admitted, keep_buffered_matches, keep_fits_cache, open_capacity_valid,
    record_block_offset, recovered_entry_replaces, should_seal_active, stage_capacity_next,
    valid_recovered_header, valid_tombstone_key_len,
};
use crate::peer_cache::{PeerBytes, PeerFetch};
use disk_cache_w29_step::{
    BlockSpan, block_span, drops_failed_region, holds_header, record_bytes, recovered_span, region_after,
    standing_tombstone, torn_log_length,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod disk_cache_w29_step;

const REGIONS: &str = "regions";
const TOMBSTONES: &str = "tombstones";
const STAGING: &str = "tmp";
const LOCK: &str = ".lock";
const WRITER_QUEUE: usize = 256;
// The checksummed header is followed by data blocks, each ending with its own CRC32.
const RECORD_MAGIC: &[u8; 4] = b"RDC2";
const COPY_BYTES: usize = 64 << 10;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Geometry {
    pub block_bytes: u64,
    pub extent_bytes: u64,
}

impl Default for Geometry {
    fn default() -> Self {
        Self {
            block_bytes: 64 << 10,
            extent_bytes: 1 << 20,
        }
    }
}

impl Geometry {
    fn fitted(self, capacity: u64) -> Option<(Self, u64)> {
        let (block_bytes, extent_bytes, region) =
            fit_geometry(capacity, self.block_bytes, self.extent_bytes)?;
        Some((Self { block_bytes, extent_bytes }, region))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DiskCacheStats {
    pub maximum_bytes: u64,
    pub used_bytes: u64,
}

#[derive(Default)]
struct Traffic {
    misses: AtomicU64,
    read: AtomicU64,
    written: AtomicU64,
    unkept: AtomicU64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DiskCacheTraffic {
    pub misses: u64,
    pub network_read_bytes: u64,
    pub network_write_bytes: u64,
    pub unkept_bytes: u64,
}

#[derive(Clone)]
struct StoredLocation {
    region_id: u64,
    offset: u64,
    length: u64,
    block_bytes: u64,
    seq: u64,
}

struct RegionEntry {
    path: PathBuf,
    size: u64,
    hot: bool,
}

struct BufferedEntry {
    bytes: Bytes,
    seq: u64,
}

struct FundedBytes {
    bytes: Bytes,
    _reservation: Arc<MemoryReservation>,
}

impl AsRef<[u8]> for FundedBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

struct IndexState {
    next_seq: u64,
    next_region: u64,
    disk_bytes: u64,
    /// In-memory write-back buffer for entries queued to the writer.
    buffered: BTreeMap<ObjectKey, BufferedEntry>,
    /// On-disk entries indexed by object key.
    stored: BTreeMap<ObjectKey, StoredLocation>,
    /// Regions get one second chance after a read sets their hot bit.
    regions: BTreeMap<u64, RegionEntry>,
    fifo: VecDeque<u64>,
    /// Monotonic invalidation sequence per key.
    tombstones: BTreeMap<ObjectKey, u64>,
}

impl IndexState {
    fn new(tombstones: BTreeMap<ObjectKey, u64>) -> Self {
        let next_seq = tombstones.values().copied().max().unwrap_or(0) + 1;
        Self {
            next_seq,
            next_region: 1,
            disk_bytes: 0,
            buffered: BTreeMap::new(),
            stored: BTreeMap::new(),
            regions: BTreeMap::new(),
            fifo: VecDeque::new(),
            tombstones,
        }
    }

    fn alloc_seq(&mut self) -> u64 {
        let seq = self.next_seq;
        self.next_seq += 1;
        seq
    }

    fn is_live(&self, key: &ObjectKey, seq: u64) -> bool {
        outlives(seq, self.tombstones.get(key).copied())
    }

    fn evict_to_fit(&mut self, max_bytes: u64, active_id: Option<u64>) -> Vec<PathBuf> {
        let mut removed = Vec::new();
        while eviction_pending(self.disk_bytes, max_bytes, self.fifo.len()) {
            let Some(candidate) = self.fifo.pop_front() else { break };
            let (exists, is_hot) = self.look_at(candidate);
            let action = evict_step(Some(candidate) == active_id, self.fifo.len(), exists, is_hot);
            self.apply_eviction(candidate, action, &mut removed);
            if !continue_eviction(action) { break; }
        }
        removed
    }

    fn apply_eviction(&mut self, candidate: u64, action: EvictAction, removed: &mut Vec<PathBuf>) {
        match action {
            EvictAction::Stop | EvictAction::RequeueActive => self.fifo.push_back(candidate),
            EvictAction::SkipMissing => {}
            EvictAction::CoolHot => self.cool(candidate),
            EvictAction::Evict => removed.extend(self.remove_region(candidate)),
        }
    }

    /// Whether the region stands, and whether a read has touched it since it last came up for eviction.
    fn look_at(&self, id: u64) -> (bool, bool) {
        self.regions.get(&id).map_or((false, false), |region| (true, region.hot))
    }

    fn cool(&mut self, id: u64) {
        if let Some(region) = self.regions.get_mut(&id) { region.hot = false; }
        self.fifo.push_back(id);
    }

    fn remove_region(&mut self, id: u64) -> Option<PathBuf> {
        let region = self.regions.remove(&id)?;
        self.disk_bytes -= region.size;
        self.stored.retain(|_, loc| loc.region_id != id);
        Some(region.path)
    }

    fn alloc_region(&mut self) -> u64 {
        let id = self.next_region;
        self.next_region += 1;
        id
    }

    /// Counts the record of `added` bytes that `region` has grown by.
    fn grow_region(&mut self, region: &ActiveRegion, added: u64) {
        if let Some(entry) = self.regions.get_mut(&region.id) {
            entry.size = region.size;
        } else {
            self.regions.insert(region.id, RegionEntry { path: region.path.clone(), size: region.size, hot: false });
            self.fifo.push_back(region.id);
        }
        self.disk_bytes += added;
    }

    /// Indexes a record that its region holds, unless its key was invalidated since. Says whether it did.
    fn index(&mut self, key: &ObjectKey, location: StoredLocation) -> bool {
        let live = self.is_live(key, location.seq);
        if live { self.stored.insert(key.clone(), location); }
        live
    }
}

/// One failed operation on a specific key in one simulated node's disk cache.
#[cfg(feature = "sim")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CacheIo {
    Read,
    Write,
    Sync,
}

struct Shared {
    #[cfg(feature = "sim")]
    fault: Mutex<Option<(ObjectKey, CacheIo)>>,
    regions_dir: PathBuf,
    staging: PathBuf,
    tombstones_path: PathBuf,
    region_bytes: u64,
    block_bytes: u64,
    maximum_bytes: u64,
    state: Mutex<IndexState>,
    traffic: Arc<Traffic>,
    _lock: Arc<File>,
}

#[cfg(feature = "sim")]
impl Shared {
    fn check_io(&self, key: &ObjectKey, op: CacheIo) -> io::Result<()> {
        let mut fault = self.fault.lock();
        if fault.as_ref().is_some_and(|(target, operation)| target == key && *operation == op) {
            *fault = None;
            return Err(io::Error::other(format!("injected cache {op:?} failure")));
        }
        Ok(())
    }
}

enum WriterCommand {
    Keep {
        key: ObjectKey,
        bytes: Bytes,
        seq: u64,
    },
    Warm {
        key: ObjectKey,
        source: File,
        staged: StagedCapacity,
        seq: u64,
        done: oneshot::Sender<Result<bool>>,
    },
    Invalidate {
        key: ObjectKey,
        seq: u64,
        done: oneshot::Sender<Result<()>>,
    },
}

struct ActiveRegion {
    id: u64,
    path: PathBuf,
    file: File,
    size: u64,
}

/// A serial command receiver. Only an actual disk operation occupies an offload slot.
struct DiskWriter {
    commands: Mutex<Option<mpsc::Sender<WriterCommand>>>,
    finished: tokio::sync::Mutex<Option<oneshot::Receiver<()>>>,
    pending: Mutex<Option<bijection_effects::Task>>,
    tasks: std::sync::OnceLock<rtdb_effects::task::TaskGroup>,
}

fn reply<T>(done: oneshot::Sender<T>, result: T) {
    // Cancellation drops the receiver after the writer has already completed the operation.
    let _ = done.send(result);
}

impl DiskWriter {
    fn start(shared: Arc<Shared>, runtime: Arc<dyn Monotonic>) -> Self {
        let (commands, mut rx) = mpsc::channel(WRITER_QUEUE);
        let (done, finished) = oneshot::channel();
        let run = async move {
            let mut active = None;
            while let Some(cmd) = rx.recv().await {
                let disk = Arc::clone(&shared);
                active = bijection_effects::run_offloaded(runtime.as_ref(), move || {
                    Self::handle(&disk, &mut active, cmd);
                    active
                }).await;
            }
            bijection_effects::run_offloaded(runtime.as_ref(), move || Self::seal(&mut active)).await;
            reply(done, ());
        };
        let writer = Self {
            commands: Mutex::new(Some(commands)),
            finished: tokio::sync::Mutex::new(Some(finished)),
            pending: Mutex::new(Some(Box::pin(run))),
            tasks: std::sync::OnceLock::new(),
        };
        writer.drive();
        writer
    }

    // A synchronous open may precede the executor. In that case the first
    // async command or close starts the receiver and drains buffered keeps.
    fn drive(&self) {
        let mut pending = self.pending.lock();
        if pending.is_some() && let Some(tasks) = rtdb_effects::task::TaskGroup::capture()
            && let Some(run) = pending.take()
        {
            self.tasks.get_or_init(|| tasks).start(run);
        }
    }

    fn sender(&self) -> Result<mpsc::Sender<WriterCommand>> {
        self.drive();
        self.commands.lock().clone().ok_or_else(writer_closed)
    }

    fn handle(shared: &Arc<Shared>, active: &mut Option<ActiveRegion>, cmd: WriterCommand) {
        match cmd {
            WriterCommand::Keep { key, bytes, seq } => Self::keep(shared, active, &key, &bytes, seq),
            WriterCommand::Warm { key, source, staged, seq, done } => {
                let result = Self::warm(shared, active, &key, source, staged, seq);
                reply(done, result);
            }
            WriterCommand::Invalidate { key, seq, done } => {
                reply(done, append_tombstone(shared, &key, seq));
            }
        }
    }

    fn keep(shared: &Shared, active: &mut Option<ActiveRegion>, key: &ObjectKey, bytes: &Bytes, seq: u64) {
        let length = bytes.len() as u64;
        let result = Self::store(shared, active, key, seq, length, &mut bytes.as_ref());
        let mut state = shared.state.lock();
        let entry_seq = state.buffered.get(key).map(|entry| entry.seq);
        if keep_buffered_matches(entry_seq.is_some(), entry_seq.unwrap_or(0), seq) {
            state.buffered.remove(key);
        }
        Self::count_unkept(shared, &result, length);
    }

    /// The staged file and its capacity are given back before the caller learns the outcome.
    fn warm(
        shared: &Shared, active: &mut Option<ActiveRegion>, key: &ObjectKey, mut source: File, staged: StagedCapacity, seq: u64,
    ) -> Result<bool> {
        let result = Self::store_staged(shared, active, key, &mut source, staged.length, seq);
        Self::count_unkept(shared, &result, staged.length);
        result
    }

    fn store_staged(
        shared: &Shared, active: &mut Option<ActiveRegion>, key: &ObjectKey, source: &mut File, expected: u64, seq: u64,
    ) -> Result<bool> {
        let path = &shared.staging;
        let length = source
            .metadata()
            .map_err(|error| Error::io(path, error))?
            .len();
        if length != expected {
            return Err(Error::ImmutableLength {
                key: key.to_string(),
                length: expected as usize,
            });
        }
        source.rewind().map_err(|error| Error::io(path, error))?;
        Self::store(shared, active, key, seq, length, source)
    }

    fn count_unkept(shared: &Shared, result: &Result<bool>, length: u64) {
        if !matches!(result, Ok(true)) {
            shared.traffic.unkept.fetch_add(length, Ordering::Relaxed);
        }
    }

    fn seal(active: &mut Option<ActiveRegion>) {
        if let Some(region) = active.take() {
            let _ = flush(&region.file);
        }
    }

    fn store(
        shared: &Shared,
        active: &mut Option<ActiveRegion>,
        key: &ObjectKey,
        seq: u64,
        length: u64,
        source: &mut impl Read,
    ) -> Result<bool> {
        if !shared.state.lock().is_live(key, seq) {
            return Ok(false);
        }
        let block_bytes = shared.block_bytes;
        let header = record_header(key, seq, length, block_bytes)?;
        let blocks = block_storage_bytes(length, block_bytes);
        let Some(added) = record_bytes(header.len() as u64, blocks, shared.maximum_bytes) else {
            return Ok(false);
        };
        let region = Self::region_for(shared, active, added)?;
        let offset = region.size + header.len() as u64;
        if let Err(error) = Self::append(shared, region, key, &header, source, length) {
            let error = Error::io(&region.path, error);
            Self::undo_append(active);
            return Err(error);
        }
        region.size += added;
        let location = StoredLocation { region_id: region.id, offset, length, block_bytes, seq };
        Ok(Self::publish_record(shared, region, key, added, location))
    }

    fn publish_record(shared: &Shared, region: &ActiveRegion, key: &ObjectKey, added: u64, location: StoredLocation) -> bool {
        let mut state = shared.state.lock();
        state.grow_region(region, added);
        let live = state.index(key, location);
        let removed = state.evict_to_fit(shared.maximum_bytes, Some(region.id));
        drop(state);
        unlink_regions(removed);
        live
    }

    /// The region that takes a record of `added` bytes: the active one, or a new one behind it if that is full.
    fn region_for<'r>(
        shared: &Shared, active: &'r mut Option<ActiveRegion>, added: u64,
    ) -> Result<&'r mut ActiveRegion> {
        if active
            .as_ref()
            .is_some_and(|region| should_seal_active(region.size, added, shared.region_bytes))
        {
            Self::seal(active);
        }
        match active {
            Some(region) => Ok(region),
            None => Ok(active.insert(Self::create_region(shared)?)),
        }
    }

    fn create_region(shared: &Shared) -> Result<ActiveRegion> {
        let id = shared.state.lock().alloc_region();
        let path = shared.regions_dir.join(format!("r-{id:016x}.bin"));
        let file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&path)
            .map_err(|error| Error::io(&path, error))?;
        Ok(ActiveRegion { id, path, file, size: 0 })
    }

    #[cfg_attr(not(feature = "sim"), allow(unused_variables))]
    fn append(
        shared: &Shared, region: &mut ActiveRegion, key: &ObjectKey, header: &[u8], source: &mut impl Read, length: u64,
    ) -> io::Result<()> {
        region.file.write_all(header)?;
        #[cfg(feature = "sim")]
        shared.check_io(key, CacheIo::Write)?;
        write_blocks(source, &mut region.file, length, shared.block_bytes)
    }

    /// Cuts the active region back to the records that it held before a failed write, and writes no more to it.
    fn undo_append(active: &mut Option<ActiveRegion>) {
        let Some(region) = active.as_mut() else { return };
        let _ = region.file.set_len(region.size);
        if drops_failed_region(region.size) {
            let path = region.path.clone();
            *active = None;
            unlink_regions([path]);
        } else {
            Self::seal(active);
        }
    }

    async fn stop(&self) {
        self.drive();
        self.commands.lock().take();
        let mut finished = self.finished.lock().await;
        if let Some(done) = finished.as_mut() {
            let _ = done.await;
            finished.take();
        }
    }
}

fn writer_closed() -> Error {
    Error::Closed("disk cache writer".into())
}

fn unlink_regions(paths: impl IntoIterator<Item = PathBuf>) {
    for path in paths {
        let _ = fs::remove_file(path);
    }
}

/// A temporary file bounded against the cache's staging capacity until it is dropped.
pub struct Staged {
    file: tokio::fs::File,
    capacity: StagedCapacity,
}

impl Staged {
    pub fn file_mut(&mut self) -> &mut tokio::fs::File {
        &mut self.file
    }
}

struct StagedCapacity {
    length: u64,
    used: Arc<AtomicU64>,
}

impl Drop for StagedCapacity {
    fn drop(&mut self) {
        self.used.fetch_sub(self.length, Ordering::Relaxed);
    }
}

mod lifetime;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lifetime_step;

/// Sealed-byte disk read tier shared across a node's domains (Pass L §3.3).
pub struct DiskCache {
    root: PathBuf,
    monotonic: Arc<dyn Monotonic>,
    maximum_bytes: u64,
    memory: Arc<MemoryBudget>,
    keeping: Option<(Arc<Shared>, DiskWriter)>,
    traffic: Arc<Traffic>,
    peers: OnceLock<Arc<PeerFetch>>,
    staging: PathBuf,
    staged: Arc<AtomicU64>,
    _lock: Arc<File>,
}

impl DiskCache {
    pub fn open(
        root: impl AsRef<Path>,
        maximum_bytes: u64,
        memory: Arc<MemoryBudget>,
        monotonic: Arc<dyn Monotonic>,
    ) -> Result<Arc<Self>> {
        Self::open_with(root, maximum_bytes, memory, Geometry::default(), monotonic)
    }

    pub fn open_with(
        root: impl AsRef<Path>,
        maximum_bytes: u64,
        memory: Arc<MemoryBudget>,
        geometry: Geometry,
        monotonic: Arc<dyn Monotonic>,
    ) -> Result<Arc<Self>> {
        if !open_capacity_valid(maximum_bytes) {
            return Err(Error::Task("Disk cache capacity must be positive".into()));
        }
        let root = root.as_ref();
        fs::create_dir_all(root).map_err(|error| Error::io(root, error))?;
        let root = fs::canonicalize(root).map_err(|error| Error::io(root, error))?;
        let lock = Arc::new(lock_file(&root.join(LOCK))?);
        let regions_dir = root.join(REGIONS);
        fs::create_dir_all(&regions_dir).map_err(|error| Error::io(&regions_dir, error))?;
        let staging = Self::prepare_staging(&root)?;

        let traffic = Arc::new(Traffic::default());
        let keeping = Self::recover(&root, &regions_dir, &staging, geometry, maximum_bytes, &traffic, &lock, Arc::clone(&monotonic))?;

        Ok(Arc::new(Self {
            root,
            monotonic,
            maximum_bytes,
            memory,
            keeping,
            traffic,
            peers: OnceLock::new(),
            staging,
            staged: Arc::default(),
            _lock: lock,
        }))
    }

    fn prepare_staging(root: &Path) -> Result<PathBuf> {
        let staging = root.join(STAGING);
        if staging.exists() {
            let _ = fs::remove_dir_all(&staging);
        }
        fs::create_dir_all(&staging).map_err(|error| Error::io(&staging, error))?;
        Ok(staging)
    }

    /// The regions of an earlier run and the writer that appends more, or `None` for a cache too small to keep a region.
    fn recover(
        root: &Path, regions_dir: &Path, staging: &Path, geometry: Geometry, maximum_bytes: u64,
        traffic: &Arc<Traffic>, lock: &Arc<File>, runtime: Arc<dyn Monotonic>,
    ) -> Result<Option<(Arc<Shared>, DiskWriter)>> {
        let Some((fitted, region_bytes)) = geometry.fitted(maximum_bytes) else { return Ok(None) };
        let tombstones_path = root.join(TOMBSTONES);
        let mut state = IndexState::new(read_tombstones(&tombstones_path)?);
        recover_regions(regions_dir, &mut state)?;
        unlink_regions(state.evict_to_fit(maximum_bytes, None));
        let shared = Arc::new(Shared {
            #[cfg(feature = "sim")]
            fault: Mutex::new(None),
            regions_dir: regions_dir.to_path_buf(),
            staging: staging.to_path_buf(),
            tombstones_path,
            region_bytes,
            block_bytes: fitted.block_bytes,
            maximum_bytes,
            state: Mutex::new(state),
            traffic: Arc::clone(traffic),
            _lock: Arc::clone(lock),
        });
        let writer = DiskWriter::start(Arc::clone(&shared), runtime);
        Ok(Some((shared, writer)))
    }

    pub fn monotonic(&self) -> &Arc<dyn Monotonic> {
        &self.monotonic
    }

    pub fn memory(&self) -> &Arc<MemoryBudget> {
        &self.memory
    }

    pub fn consult_peers(&self, peers: Arc<PeerFetch>) -> Result<()> {
        self.peers
            .set(peers)
            .map_err(|_| Error::Task("Disk cache peer consultation is already attached".into()))
    }

    pub fn consults_peers(&self) -> bool {
        self.peers.get().is_some()
    }

    pub async fn peer_range(&self, key: &ObjectKey, range: Range<u64>) -> Option<PeerBytes> {
        self.peers.get()?.fetch(key, range).await
    }

    pub async fn peer_object(&self, key: &ObjectKey, length: Option<usize>) -> Option<PeerBytes> {
        self.peers.get()?.fetch_object(key, length).await
    }

    pub fn stats(&self) -> DiskCacheStats {
        DiskCacheStats {
            maximum_bytes: self.maximum_bytes,
            used_bytes: self
                .keeping
                .as_ref()
                .map_or(0, |(shared, _)| shared.state.lock().disk_bytes),
        }
    }

    pub fn traffic(&self) -> DiskCacheTraffic {
        let load = |c: &AtomicU64| c.load(Ordering::Relaxed);
        DiskCacheTraffic {
            misses: load(&self.traffic.misses),
            network_read_bytes: load(&self.traffic.read),
            network_write_bytes: load(&self.traffic.written),
            unkept_bytes: load(&self.traffic.unkept),
        }
    }

    pub fn record_miss(&self, bytes: u64) {
        self.traffic.misses.fetch_add(1, Ordering::Relaxed);
        self.traffic.read.fetch_add(bytes, Ordering::Relaxed);
    }

    pub fn record_write(&self, bytes: u64) {
        self.traffic.written.fetch_add(bytes, Ordering::Relaxed);
    }

    pub fn record_unkept(&self, bytes: u64) {
        self.traffic.unkept.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Fail exactly the next matching on-disk operation, leaving unrelated traffic untouched.
    #[cfg(feature = "sim")]
    #[allow(clippy::expect_used, reason = "Only a simulation calls this, and a fault it cannot set must fail its run.")]
    pub fn fail_next_io(&self, key: &ObjectKey, op: CacheIo) {
        let (shared, _) = self.keeping.as_ref().expect("disk cache has storage");
        let mut fault = shared.fault.lock();
        assert!(fault.is_none(), "unconsumed cache fault: {fault:?}");
        *fault = Some((key.clone(), op));
    }

    pub fn holds_object(&self, key: &ObjectKey) -> bool {
        let Some((shared, _)) = &self.keeping else {
            return false;
        };
        let st = shared.state.lock();
        st.buffered.contains_key(key) || st.stored.contains_key(key)
    }

    pub async fn cached_object(&self, key: &ObjectKey) -> Option<Bytes> {
        if rtdb_buggify::buggify!("cache.disk.bypass_read", 120_000) {
            return None;
        }
        self.read_cached(key, None, u64::MAX, None).await
    }

    pub async fn cached_object_within(&self, key: &ObjectKey, maximum_bytes: u64) -> Option<Bytes> {
        if rtdb_buggify::buggify!("cache.disk.bypass_bounded_read", 120_000) {
            return None;
        }
        self.read_cached(key, None, maximum_bytes, None).await
    }

    pub async fn cached(&self, key: &ObjectKey, range: Range<u64>) -> Option<Bytes> {
        if rtdb_buggify::buggify!("cache.disk.bypass_range_read", 120_000) {
            return None;
        }
        self.read_cached(key, Some(range), u64::MAX, None).await
    }

    pub(crate) async fn read_cached(
        &self,
        key: &ObjectKey,
        range: Option<Range<u64>>,
        maximum_bytes: u64,
        retained_owner: Option<Arc<dyn Send + Sync>>,
    ) -> Option<Bytes> {
        let (shared, _) = self.keeping.as_ref()?;
        let (path, loc, range) = {
            let mut state = shared.state.lock();
            if let Some(entry) = state.buffered.get(key) {
                let range = cached_range(range, entry.bytes.len() as u64, maximum_bytes)?;
                return Some(entry.bytes.slice(range.start as usize..range.end as usize));
            }
            let loc = state.stored.get(key)?.clone();
            let range = cached_range(range, loc.length, maximum_bytes)?;
            let region = state.regions.get_mut(&loc.region_id)?;
            region.hot = true;
            (region.path.clone(), loc, range)
        };
        #[cfg(feature = "sim")]
        if shared.check_io(key, CacheIo::Read).is_err() { return None; }
        let lock = Arc::clone(&self._lock);
        bijection_effects::run_offloaded(self.monotonic.as_ref(), move || {
            let _lock = lock;
            // The reservation must outlive the blocking read even if its caller is cancelled.
            let _retained_owner = retained_owner;
            read_verified_record(&path, &loc, range)
        }).await
    }

    pub fn keep_object(&self, key: &ObjectKey, bytes: &Bytes) {
        if !self.try_keep_object(key, bytes) {
            self.record_unkept(bytes.len() as u64);
        }
    }

    fn try_keep_object(&self, key: &ObjectKey, bytes: &Bytes) -> bool {
        if rtdb_buggify::buggify!("cache.disk.skip_keep", 120_000) {
            return false;
        }
        self.buffer_object(key, bytes).is_some()
    }

    /// Buffers the object and queues its write, or gives `None` where it does not fit, or no slot or memory is free.
    fn buffer_object(&self, key: &ObjectKey, bytes: &Bytes) -> Option<()> {
        let (shared, writer) = self.keeping.as_ref()?;
        let key_length = key.as_str().len();
        let blocks = block_storage_bytes(bytes.len() as u64, shared.block_bytes);
        if !keep_fits_cache(key_length, blocks, shared.maximum_bytes) {
            return None;
        }
        let Ok(sender) = writer.sender() else { return None };
        let Ok(permit) = sender.try_reserve() else { return None };
        let reservation = self.memory.try_reserve(bytes.len())?;
        let bytes = Bytes::from_owner(FundedBytes {
            bytes: bytes.clone(),
            _reservation: reservation,
        });
        let mut state = shared.state.lock();
        let seq = state.alloc_seq();
        state.buffered.insert(key.clone(), BufferedEntry { bytes: bytes.clone(), seq });
        permit.send(WriterCommand::Keep { key: key.clone(), bytes, seq });
        Some(())
    }

    pub async fn stage(&self, length: u64) -> Result<Option<Staged>> {
        if self.keeping.is_none() {
            return Ok(None);
        }
        if self
            .staged
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                stage_capacity_next(current, length, self.maximum_bytes)
            })
            .is_err()
        {
            return Ok(None);
        }
        let capacity = StagedCapacity {
            length,
            used: Arc::clone(&self.staged),
        };
        let path = self.staging.clone();
        let lock = Arc::clone(&self._lock);
        let file = bijection_effects::run_offloaded(self.monotonic.as_ref(), move || {
            let _lock = lock;
            tempfile::tempfile_in(&path).map_err(|error| Error::io(path, error))
        }).await?;
        Ok(Some(Staged {
            file: tokio::fs::File::from_std(file),
            capacity,
        }))
    }

    /// Streams a staged object into a region and waits for it to be readable.
    pub async fn warm(&self, key: &ObjectKey, mut source: Staged) -> Result<bool> {
        let Some((shared, writer)) = &self.keeping else {
            return Ok(false);
        };
        source
            .file
            .flush()
            .await
            .map_err(|error| Error::io(&self.staging, error))?;
        let source_file = source.file.into_std().await;
        let permit = writer
            .sender()?
            .reserve_owned()
            .await
            .map_err(|_| writer_closed())?;
        let (done, result) = oneshot::channel();
        {
            let mut state = shared.state.lock();
            let seq = state.alloc_seq();
            permit.send(WriterCommand::Warm {
                key: key.clone(),
                source: source_file,
                staged: source.capacity,
                seq,
                done,
            });
        }
        result.await.map_err(|_| writer_closed())?
    }

    pub async fn invalidate(&self, key: &ObjectKey) -> Result<()> {
        let Some((shared, writer)) = &self.keeping else {
            return Ok(());
        };
        if !invalidate_key_admitted(key.as_str().len()) {
            return Ok(());
        }
        let permit = writer
            .sender()?
            .reserve_owned()
            .await
            .map_err(|_| writer_closed())?;
        let (done, result) = oneshot::channel();
        {
            let mut state = shared.state.lock();
            let seq = state.alloc_seq();
            state.tombstones.insert(key.clone(), seq);
            state.buffered.remove(key);
            state.stored.remove(key);
            permit.send(WriterCommand::Invalidate {
                key: key.clone(),
                seq,
                done,
            });
        }
        result.await.map_err(|_| writer_closed())?
    }

    pub async fn close_and_wait(&self) {
        if let Some((shared, writer)) = &self.keeping {
            writer.stop().await;
            shared.state.lock().buffered.clear();
        }
    }
}

fn lock_file(path: &Path) -> Result<File> {
    let file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .open(path)
        .map_err(|error| Error::io(path, error))?;
    #[cfg(not(target_arch = "wasm32"))]
    file.try_lock_exclusive()
        .map_err(|error| Error::io(path, error))?;
    Ok(file)
}

fn cached_range(range: Option<Range<u64>>, length: u64, maximum_bytes: u64) -> Option<Range<u64>> {
    let (has_range, start, end) = match range {
        Some(r) => (true, r.start, r.end),
        None => (false, 0, 0),
    };
    let (s, e) = cached_range_bounds(has_range, start, end, length, maximum_bytes)?;
    Some(s..e)
}

fn block_storage_bytes(length: u64, block_bytes: u64) -> Option<u64> {
    if block_bytes == 0 { return None; }
    block_storage_len(length, block_bytes)
}

fn record_header(key: &ObjectKey, seq: u64, length: u64, block_bytes: u64) -> Result<Vec<u8>> {
    let key_bytes = key.as_str().as_bytes();
    if key_bytes.len() > MAX_CACHE_RECORD_KEY_BYTES {
        return Err(Error::InvalidKey(key.to_string()));
    }
    let mut header = Vec::with_capacity(RECORD_HEADER_BYTES + key_bytes.len());
    header.extend_from_slice(RECORD_MAGIC);
    header.extend_from_slice(&seq.to_le_bytes());
    header.extend_from_slice(&(key_bytes.len() as u32).to_le_bytes());
    header.extend_from_slice(&length.to_le_bytes());
    header.extend_from_slice(&(block_bytes as u32).to_le_bytes());
    header.extend_from_slice(key_bytes);
    header.extend_from_slice(&crc32fast::hash(&header).to_le_bytes());
    Ok(header)
}

fn write_blocks(
    source: &mut impl Read,
    file: &mut File,
    mut length: u64,
    block_bytes: u64,
) -> io::Result<()> {
    let mut buffer = [0; COPY_BYTES];
    while length != 0 {
        let mut block = length.min(block_bytes);
        length -= block;
        let mut crc = crc32fast::Hasher::new();
        while block != 0 {
            let (chunk, _) = buffer.split_at_mut(block.min(COPY_BYTES as u64) as usize);
            source.read_exact(chunk)?;
            crc.update(chunk);
            file.write_all(chunk)?;
            block -= chunk.len() as u64;
        }
        file.write_all(&crc.finalize().to_le_bytes())?;
    }
    Ok(())
}

/// A record that cannot be read is a miss, like one whose bytes fail their checksum.
fn read_verified_record(path: &Path, loc: &StoredLocation, range: Range<u64>) -> Option<Bytes> {
    if range.is_empty() {
        return Some(Bytes::new());
    }
    read_checked_blocks(path, loc, range).ok().flatten()
}

fn read_checked_blocks(path: &Path, loc: &StoredLocation, range: Range<u64>) -> io::Result<Option<Bytes>> {
    let mut file = File::open(path)?;
    let Some((first_block, offset)) = record_block_offset(loc.offset, range.start, loc.block_bytes) else {
        return Ok(None);
    };
    file.seek(SeekFrom::Start(offset))?;
    let mut output = vec![0; usize::try_from(range.end - range.start).map_err(io::Error::other)?];
    if !fill_blocks(&mut file, loc, first_block, range, &mut output)? {
        return Ok(None);
    }
    Ok(Some(Bytes::from(output)))
}

fn fill_blocks(file: &mut File, loc: &StoredLocation, first_block: u64, range: Range<u64>, mut unread: &mut [u8]) -> io::Result<bool> {
    let mut scratch = [0; COPY_BYTES];
    let mut at = first_block * loc.block_bytes;
    while at < range.end {
        let span = block_span(at, loc.block_bytes, loc.length, range.start, range.end);
        let Some((slice, rest)) = unread.split_at_mut_checked((span.end - span.start) as usize) else {
            return Ok(false);
        };
        unread = rest;
        if !read_checked_block(file, &mut scratch, at, span, slice)? {
            return Ok(false);
        }
        at = span.block_end;
    }
    Ok(true)
}

/// Reads the block that begins at `at` into `slice` as far as `span` asks for it. Says whether its checksum holds.
fn read_checked_block(
    file: &mut File, scratch: &mut [u8], at: u64, span: BlockSpan, slice: &mut [u8],
) -> io::Result<bool> {
    let mut crc = crc32fast::Hasher::new();
    hash_skipped_bytes(file, &mut crc, scratch, span.start - at)?;
    file.read_exact(slice)?;
    crc.update(slice);
    hash_skipped_bytes(file, &mut crc, scratch, span.block_end - span.end)?;
    let mut checksum = [0; CHECKSUM_BYTES as usize];
    file.read_exact(&mut checksum)?;
    Ok(crc.finalize() == u32::from_le_bytes(checksum))
}

fn hash_skipped_bytes(
    file: &mut File,
    crc: &mut crc32fast::Hasher,
    scratch: &mut [u8],
    mut length: u64,
) -> io::Result<()> {
    while length != 0 {
        let (chunk, _) = scratch.split_at_mut(length.min(scratch.len() as u64) as usize);
        file.read_exact(chunk)?;
        crc.update(chunk);
        length -= chunk.len() as u64;
    }
    Ok(())
}

/// Waits until the medium holds `file`.
#[cfg(not(feature = "sim"))]
fn flush(file: &File) -> io::Result<()> {
    rtdb_blob::durable::sync_file(file, rtdb_blob::durable::SyncPolicy::Full)
}

/// A simulated crash ends a node and never the host, so it loses nothing that the host still has to write. The flush
/// would only wait for the real disk. `CacheIo::Sync` injects its failure.
#[cfg(feature = "sim")]
fn flush(_: &File) -> io::Result<()> {
    Ok(())
}

fn append_tombstone(shared: &Shared, key: &ObjectKey, seq: u64) -> Result<()> {
    let path = &shared.tombstones_path;
    let key_bytes = key.as_str().as_bytes();
    let mut record = Vec::with_capacity(8 + 4 + key_bytes.len() + 4);
    record.extend_from_slice(&seq.to_le_bytes());
    record.extend_from_slice(&(key_bytes.len() as u32).to_le_bytes());
    record.extend_from_slice(key_bytes);
    let checksum = crc32fast::hash(&record);
    record.extend_from_slice(&checksum.to_le_bytes());
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(|error| Error::io(path, error))?;
    let offset = file
        .metadata()
        .map_err(|error| Error::io(path, error))?
        .len();
    if let Err(error) = file.write_all(&record) {
        file.set_len(offset)
            .map_err(|error| Error::io(path, error))?;
        return Err(Error::io(path, error));
    }
    #[cfg(feature = "sim")]
    shared.check_io(key, CacheIo::Sync).map_err(|error| Error::io(path, error))?;
    flush(&file).map_err(|error| Error::io(path, error))?;
    Ok(())
}

fn take<const N: usize>(bytes: &mut &[u8]) -> Option<[u8; N]> {
    let (head, rest) = bytes.split_first_chunk()?;
    *bytes = rest;
    Some(*head)
}

/// The first tombstone of `bytes`, as its sequence number, its key and the bytes after it. `None` when it is torn.
fn take_tombstone(bytes: &[u8]) -> Option<(u64, &[u8], &[u8])> {
    let mut fields = bytes;
    let seq = u64::from_le_bytes(take(&mut fields)?);
    let key_len = u32::from_le_bytes(take(&mut fields)?) as usize;
    if !valid_tombstone_key_len(key_len) {
        return None;
    }
    let (key, mut rest) = fields.split_at_checked(key_len)?;
    let crc = u32::from_le_bytes(take(&mut rest)?);
    (crc32fast::hash(bytes.get(..12 + key_len)?) == crc).then_some((seq, key, rest))
}

/// The tombstone log of an earlier run, or `None` if there was none.
fn open_tombstones(path: &Path) -> Result<Option<File>> {
    match OpenOptions::new().read(true).write(true).open(path) {
        Ok(file) => Ok(Some(file)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(Error::io(path, error)),
    }
}

fn read_tombstones(path: &Path) -> Result<BTreeMap<ObjectKey, u64>> {
    let Some(mut file) = open_tombstones(path)? else { return Ok(BTreeMap::new()) };
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)
        .map_err(|error| Error::io(path, error))?;
    let (tombstones, remaining) = replay_tombstones(&bytes);
    if let Some(whole) = torn_log_length(bytes.len(), remaining) {
        file.set_len(whole as u64).map_err(|error| Error::io(path, error))?;
    }
    Ok(tombstones)
}

fn replay_tombstones(mut unread: &[u8]) -> (BTreeMap<ObjectKey, u64>, usize) {
    let mut tombstones = BTreeMap::new();
    while let Some((seq, key, rest)) = take_tombstone(unread) {
        if let Some(key) = object_key(key) {
            let seq = standing_tombstone(tombstones.get(&key).copied(), seq);
            tombstones.insert(key, seq);
        }
        unread = rest;
    }
    (tombstones, unread.len())
}

fn object_key(bytes: &[u8]) -> Option<ObjectKey> {
    let Ok(text) = std::str::from_utf8(bytes) else { return None };
    let Ok(key) = ObjectKey::new(text) else { return None };
    Some(key)
}

/// The id that a region's file name holds. Another file has none.
fn region_id(name: &std::ffi::OsStr) -> Option<u64> {
    let hex = name.to_str()?.strip_prefix("r-")?.strip_suffix(".bin")?;
    let Ok(id) = u64::from_str_radix(hex, 16) else { return None };
    Some(id)
}

/// The region files of `dir` in the order of their ids.
fn region_files(dir: &Path) -> Result<Vec<(u64, PathBuf)>> {
    let mut files: Vec<(u64, PathBuf)> = Vec::new();
    for entry in fs::read_dir(dir).map_err(|error| Error::io(dir, error))? {
        let entry = entry.map_err(|error| Error::io(dir, error))?;
        if let Some(id) = region_id(&entry.file_name()) {
            files.push((id, entry.path()));
        }
    }
    files.sort_by_key(|(id, _)| *id);
    Ok(files)
}

fn recover_regions(dir: &Path, state: &mut IndexState) -> Result<()> {
    for (id, path) in region_files(dir)? {
        recover_region(id, path, state)?;
    }
    Ok(())
}

/// Indexes the whole records at the start of one region. A region without any goes.
fn recover_region(id: u64, path: PathBuf, state: &mut IndexState) -> Result<()> {
    let mut file = File::open(&path).map_err(|error| Error::io(&path, error))?;
    let size = file
        .metadata()
        .map_err(|error| Error::io(&path, error))?
        .len();
    state.next_region = region_after(state.next_region, id);
    let mut at = 0;
    while let Some(record) = recover_record(&mut file, at, size).map_err(|error| Error::io(&path, error))? {
        at = record.end;
        index_recovered(id, record, state);
    }
    if at == 0 {
        drop(file);
        return fs::remove_file(&path).map_err(|error| Error::io(&path, error));
    }
    state.regions.insert(id, RegionEntry { path, size, hot: false });
    state.fifo.push_back(id);
    state.disk_bytes += size;
    Ok(())
}

/// Indexes a recovered record unless its key was invalidated after it or a newer record of the key was found.
fn index_recovered(region_id: u64, record: RecoveredRecord, state: &mut IndexState) {
    let RecoveredRecord { key, header: RecordHeader { seq, length, block_bytes, .. }, offset, .. } = record;
    state.next_seq = advance_recovered_seq(state.next_seq, seq);
    let prev_seq = state.stored.get(&key).map(|prev| prev.seq);
    if recovered_entry_replaces(state.is_live(&key, seq), prev_seq.is_some(), prev_seq.unwrap_or(0), seq) {
        state.stored.insert(key, StoredLocation { region_id, offset, length, block_bytes, seq });
    }
}

/// The part of a record header before its key.
struct RecordHeader {
    seq: u64,
    key_len: usize,
    length: u64,
    block_bytes: u64,
}

struct RecoveredRecord {
    key: ObjectKey,
    header: RecordHeader,
    /// Where its blocks begin and where they end.
    offset: u64,
    end: u64,
}

/// `None` where the bytes are not the header of a record that this cache writes.
fn parse_header(fixed: &[u8]) -> Option<RecordHeader> {
    let mut fields = fixed;
    if take::<4>(&mut fields)? != *RECORD_MAGIC {
        return None;
    }
    let seq = u64::from_le_bytes(take(&mut fields)?);
    let key_len = u32::from_le_bytes(take(&mut fields)?) as usize;
    let length = u64::from_le_bytes(take(&mut fields)?);
    let block_bytes = u32::from_le_bytes(take(&mut fields)?) as u64;
    valid_recovered_header(seq, key_len, block_bytes).then_some(RecordHeader { seq, key_len, length, block_bytes })
}

/// The record at `at`, or `None` where the file holds no whole one there. Its blocks are checked when they are read.
fn recover_record(file: &mut File, at: u64, size: u64) -> io::Result<Option<RecoveredRecord>> {
    if !holds_header(at, size) {
        return Ok(None);
    }
    let mut fixed = [0; RECORD_HEADER_BYTES - CHECKSUM_BYTES as usize];
    file.seek(SeekFrom::Start(at))?;
    file.read_exact(&mut fixed)?;
    let Some(header) = parse_header(&fixed) else { return Ok(None) };
    let blocks = block_storage_bytes(header.length, header.block_bytes);
    let Some((offset, end)) = recovered_span(at, header.key_len as u64, blocks, size) else { return Ok(None) };
    Ok(recover_key(file, &fixed, header.key_len)?.map(|key| RecoveredRecord { key, header, offset, end }))
}

fn recover_key(file: &mut File, fixed: &[u8], key_len: usize) -> io::Result<Option<ObjectKey>> {
    let mut key = vec![0; key_len];
    let mut checksum = [0; CHECKSUM_BYTES as usize];
    file.read_exact(&mut key)?;
    file.read_exact(&mut checksum)?;
    let mut crc = crc32fast::Hasher::new();
    crc.update(fixed);
    crc.update(&key);
    if !header_intact(crc.finalize(), u32::from_le_bytes(checksum)) {
        return Ok(None);
    }
    Ok(object_key(&key))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncSeekExt;

    const CAPACITY: u64 = 4 << 20;

    fn open(root: &Path, memory: &Arc<MemoryBudget>) -> Arc<DiskCache> {
        DiskCache::open(
            root,
            CAPACITY,
            Arc::clone(memory),
            rtdb_effects::system::monotonic(),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn queue_full_and_closed_leave_only_admitted_bytes_buffered() {
        let directory = tempfile::tempdir().unwrap();
        let memory = MemoryBudget::new(64);
        let cache = open(directory.path(), &memory);
        let (shared, writer) = cache.keeping.as_ref().unwrap();
        writer.stop().await;
        let (sender, mut receiver) = mpsc::channel(1);
        *writer.commands.lock() = Some(sender);
        let key = ObjectKey::new("unit").unwrap();
        let rejected = ObjectKey::new("rejected").unwrap();
        let data = Bytes::from_static(b"admitted");
        let replacement = Bytes::from_static(b"replacement");
        cache.keep_object(&key, &data);
        assert_eq!(memory.used_bytes(), data.len());

        cache.keep_object(&key, &replacement);
        cache.keep_object(&rejected, &replacement);
        assert_eq!(shared.state.lock().buffered.len(), 1);
        let retained = cache.cached_object(&key).await.unwrap();
        assert_eq!(retained, data);
        assert!(!cache.holds_object(&rejected));
        assert_eq!(memory.used_bytes(), data.len());

        drop(receiver.try_recv().unwrap());
        drop(receiver);
        cache.keep_object(&rejected, &replacement);
        assert_eq!(shared.state.lock().buffered.len(), 1);
        assert!(!cache.holds_object(&rejected));
        assert_eq!(cache.traffic().unkept_bytes, (3 * replacement.len()) as u64);
        cache.close_and_wait().await;
        assert_eq!(memory.used_bytes(), data.len());
        drop(retained);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[tokio::test]
    async fn keep_refused_by_memory_budget_leaves_no_buffered_object() {
        let directory = tempfile::tempdir().unwrap();
        let memory = MemoryBudget::new(1);
        let cache = open(directory.path(), &memory);
        let key = ObjectKey::new("unit").unwrap();
        cache.keep_object(&key, &Bytes::from_static(b"too large"));
        assert!(!cache.holds_object(&key));
        assert_eq!(cache.traffic().unkept_bytes, 9);
        assert_eq!(memory.used_bytes(), 0);
        cache.close_and_wait().await;
    }

    #[test]
    fn writer_started_without_runtime_persists_and_releases_the_write_buffer() {
        let directory = tempfile::tempdir().unwrap();
        let memory = MemoryBudget::new(64);
        let cache = open(directory.path(), &memory);
        let key = ObjectKey::new("unit").unwrap();
        let body = Bytes::from_static(b"admitted");
        cache.keep_object(&key, &body);

        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        runtime.block_on(async {
            cache.close_and_wait().await;
            assert_eq!(cache.cached_object(&key).await, Some(body));
        });
        assert_eq!(memory.used_bytes(), 0);
        assert!(cache.stats().used_bytes > 0);
    }

    #[tokio::test]
    async fn invalidation_appends_one_tombstone_and_hides_the_record_after_reopen() {
        let directory = tempfile::tempdir().unwrap();
        let memory = MemoryBudget::new(64);
        let cache = open(directory.path(), &memory);
        let key = ObjectKey::new("unit").unwrap();
        cache.keep_object(&key, &Bytes::from_static(b"kept"));
        cache.close_and_wait().await;
        drop(cache);

        let cache = open(directory.path(), &memory);
        assert!(cache.holds_object(&key));
        cache.invalidate(&key).await.unwrap();
        cache.close_and_wait().await;
        assert_eq!(
            tokio::fs::metadata(directory.path().join(TOMBSTONES))
                .await
                .unwrap()
                .len(),
            16 + key.as_str().len() as u64,
        );
        drop(cache);

        let cache = open(directory.path(), &memory);
        assert!(!cache.holds_object(&key));
        cache.close_and_wait().await;
    }

    #[tokio::test]
    async fn range_reads_verify_every_covering_block_and_skip_other_blocks() {
        let directory = tempfile::tempdir().unwrap();
        let memory = MemoryBudget::new(64);
        let geometry = Geometry {
            block_bytes: 4,
            extent_bytes: 16,
        };
        let cache = DiskCache::open_with(
            directory.path(),
            CAPACITY,
            Arc::clone(&memory),
            geometry,
            rtdb_effects::system::monotonic(),
        )
        .unwrap();
        let key = ObjectKey::new("unit").unwrap();
        cache.keep_object(&key, &Bytes::from_static(b"abcdefghijklmn"));
        cache.close_and_wait().await;
        let (path, damaged_offset) = {
            let state = cache.keeping.as_ref().unwrap().0.state.lock();
            let location = &state.stored[&key];
            (
                state.regions[&location.region_id].path.clone(),
                location.offset + 2 * (geometry.block_bytes + CHECKSUM_BYTES),
            )
        };
        let mut file = tokio::fs::OpenOptions::new()
            .write(true)
            .open(path)
            .await
            .unwrap();
        file.seek(SeekFrom::Start(damaged_offset)).await.unwrap();
        file.write_all(b"X").await.unwrap();
        file.flush().await.unwrap();

        assert_eq!(
            cache.cached(&key, 2..8).await,
            Some(Bytes::from_static(b"cdefgh"))
        );
        assert_eq!(
            cache.cached(&key, 12..14).await,
            Some(Bytes::from_static(b"mn"))
        );
        assert_eq!(cache.cached(&key, 10..11).await, None);
        assert_eq!(cache.cached(&key, 7..9).await, None);
        assert_eq!(cache.cached_object(&key).await, None);
        assert_eq!(cache.cached(&key, 14..14).await, Some(Bytes::new()));
        assert_eq!(cache.cached(&key, 14..15).await, None);
    }

    #[tokio::test]
    async fn warm_streams_a_staged_object_larger_than_memory_and_recovers_its_geometry() {
        let directory = tempfile::tempdir().unwrap();
        let memory = MemoryBudget::new(1);
        let geometry = Geometry {
            block_bytes: 11_000,
            extent_bytes: 22_000,
        };
        let cache = DiskCache::open_with(
            directory.path(),
            CAPACITY,
            Arc::clone(&memory),
            geometry,
            rtdb_effects::system::monotonic(),
        )
        .unwrap();
        let key = ObjectKey::new("unit").unwrap();
        let chunk = [65; 4096];
        let length = COPY_BYTES as u64 * 2 + chunk.len() as u64;
        let mut staged = cache.stage(length).await.unwrap().unwrap();
        for _ in 0..length / chunk.len() as u64 - 1 {
            staged.file_mut().write_all(&chunk).await.unwrap();
        }
        staged.file_mut().write_all(&[66; 4096]).await.unwrap();
        assert!(cache.warm(&key, staged).await.unwrap());
        assert_eq!(cache.staged.load(Ordering::Relaxed), 0);
        assert_eq!(memory.peak_bytes(), 0);
        let boundary = length - chunk.len() as u64;
        assert_eq!(
            cache.cached(&key, boundary - 1..boundary + 1).await,
            Some(Bytes::from_static(b"AB"))
        );
        cache.close_and_wait().await;
        drop(cache);

        let reopened = open(directory.path(), &memory);
        let verified = reopened.cached_object(&key).await.unwrap();
        assert_eq!(verified.len() as u64, length);
        assert!(verified[..boundary as usize].iter().all(|&byte| byte == 65));
        assert_eq!(&verified[boundary as usize..], &[66; 4096]);
        reopened.close_and_wait().await;
    }
}
