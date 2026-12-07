//! Sealed-byte disk read tier with an Active Object writer, CRC32-verified region files,
//! S3-FIFO eviction and durable tombstones (Pass L §3.3).
//!
//! Holds ONLY sealed bytes — never sees keys or plaintext.

use std::{
    collections::{HashMap, VecDeque},
    fs::{self, File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    ops::Range,
    path::{Path, PathBuf},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
};

use bytes::Bytes;
use fs2::FileExt;
use parking_lot::Mutex;
use rtdb_blob::{
    error::{Error, Result},
    io_region::IoRegion,
    key::ObjectKey,
};
use rtdb_budget::memory::MemoryBudget;
use rtdb_effects::Monotonic;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::peer_cache::{PeerBytes, PeerFetch};

const REGIONS: &str = "regions";
const TOMBSTONES: &str = "tombstones";
const STAGING: &str = "tmp";
const LOCK: &str = ".lock";
const MAXIMUM_REGION_BYTES: u64 = 64 << 20;
const MINIMUM_REGION_BYTES: u64 = 4 << 10;
const WRITER_QUEUE: usize = 256;
const RECORD_MAGIC: &[u8; 4] = b"RDC1";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Geometry {
    pub block_bytes: u64,
    pub extent_bytes: u64,
}

impl Default for Geometry {
    fn default() -> Self {
        Self { block_bytes: 64 << 10, extent_bytes: 1 << 20 }
    }
}

impl Geometry {
    fn fitted(self, capacity: u64) -> Option<(Self, u64)> {
        let region = (capacity / 16).min(MAXIMUM_REGION_BYTES);
        if region < MINIMUM_REGION_BYTES {
            return None;
        }
        let block_bytes = self.block_bytes.clamp(1, region / 4);
        let extent_bytes = self.extent_bytes.clamp(block_bytes, region / 4) / block_bytes * block_bytes;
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
    crc32: u32,
    seq: u64,
}

struct RegionEntry {
    id: u64,
    path: PathBuf,
    size: u64,
    hot: bool,
}

struct IndexState {
    next_seq: u64,
    next_region: u64,
    disk_bytes: u64,
    /// In-memory write-back buffer for entries queued to the Active Object writer.
    buffered: HashMap<ObjectKey, (Bytes, u64)>,
    /// On-disk entries indexed by object key.
    stored: HashMap<ObjectKey, StoredLocation>,
    /// S3-FIFO regions (probation + main tracked via `hot` bit).
    regions: HashMap<u64, RegionEntry>,
    fifo: VecDeque<u64>,
    /// Monotonic invalidation sequence per key.
    tombstones: HashMap<ObjectKey, u64>,
}

impl IndexState {
    fn new(tombstones: HashMap<ObjectKey, u64>) -> Self {
        let next_seq = tombstones.values().copied().max().unwrap_or(0) + 1;
        Self {
            next_seq,
            next_region: 1,
            disk_bytes: 0,
            buffered: HashMap::new(),
            stored: HashMap::new(),
            regions: HashMap::new(),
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
        self.tombstones.get(key).is_none_or(|tomb| seq > *tomb)
    }
}

struct Shared {
    regions_dir: PathBuf,
    tombstones_path: PathBuf,
    region_bytes: u64,
    maximum_bytes: u64,
    state: Mutex<IndexState>,
}

enum WriterCommand {
    Keep { key: ObjectKey, bytes: Bytes, seq: u64 },
    Invalidate { key: ObjectKey, seq: u64 },
}

/// Active Object: owns a `tokio::select!` loop persisting sealed extents into region files
/// and evicting regions under S3-FIFO once `maximum_bytes` is exceeded.
struct DiskWriter {
    commands: mpsc::Sender<WriterCommand>,
    shutdown: CancellationToken,
    handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl DiskWriter {
    fn start(shared: Arc<Shared>) -> Self {
        let (commands, mut rx) = mpsc::channel(WRITER_QUEUE);
        let shutdown = CancellationToken::new();
        let stop = shutdown.clone();
        let handle = if tokio::runtime::Handle::try_current().is_ok() {
            Some(tokio::spawn(async move {
                Self::run_loop(shared, &mut rx, stop).await;
            }))
        } else {
            None
        };
        Self { commands, shutdown, handle: Mutex::new(handle) }
    }

    async fn run_loop(
        shared: Arc<Shared>,
        rx: &mut mpsc::Receiver<WriterCommand>,
        stop: CancellationToken,
    ) {
        let mut active_region: Option<(u64, PathBuf, File, u64)> = None;
        loop {
            tokio::select! {
                cmd = rx.recv() => match cmd {
                    Some(cmd) => Self::handle_command(&shared, &mut active_region, cmd),
                    None => break,
                },
                () = stop.cancelled() => {
                    while let Ok(cmd) = rx.try_recv() {
                        Self::handle_command(&shared, &mut active_region, cmd);
                    }
                    break;
                }
            }
        }
        if let Some((_, _, file, _)) = active_region.take() {
            let _ = file.sync_data();
        }
    }

    fn handle_command(
        shared: &Arc<Shared>,
        active_region: &mut Option<(u64, PathBuf, File, u64)>,
        cmd: WriterCommand,
    ) {
        match cmd {
            WriterCommand::Keep { key, bytes, seq } => {
                let live = shared.state.lock().is_live(&key, seq);
                if !live {
                    return;
                }
                let record_len = bytes.len() as u64;
                if record_len > shared.maximum_bytes {
                    return;
                }
                if active_region
                    .as_ref()
                    .is_some_and(|(_, _, _, size)| *size + record_len + 64 > shared.region_bytes)
                {
                    if let Some((_, _, file, _)) = active_region.take() {
                        let _ = file.sync_data();
                    }
                }
                if active_region.is_none() {
                    let id = {
                        let mut st = shared.state.lock();
                        let id = st.next_region;
                        st.next_region += 1;
                        id
                    };
                    let path = shared.regions_dir.join(format!("r-{id:016x}.bin"));
                    if let Ok(file) = OpenOptions::new().create(true).read(true).append(true).open(&path) {
                        let mut st = shared.state.lock();
                        st.regions.insert(id, RegionEntry { id, path: path.clone(), size: 0, hot: false });
                        st.fifo.push_back(id);
                        *active_region = Some((id, path, file, 0));
                    }
                }
                if let Some((region_id, _, file, size)) = active_region.as_mut() {
                    let offset = *size;
                    let crc32 = crc32fast::hash(&bytes);
                    let key_bytes = key.as_str().as_bytes();
                    let mut header = Vec::with_capacity(4 + 8 + 4 + key_bytes.len() + 8 + 4);
                    header.extend_from_slice(RECORD_MAGIC);
                    header.extend_from_slice(&seq.to_le_bytes());
                    header.extend_from_slice(&(key_bytes.len() as u32).to_le_bytes());
                    header.extend_from_slice(key_bytes);
                    header.extend_from_slice(&record_len.to_le_bytes());
                    header.extend_from_slice(&crc32.to_le_bytes());
                    if file.write_all(&header).is_ok() && file.write_all(&bytes).is_ok() {
                        let payload_offset = offset + header.len() as u64;
                        let written = header.len() as u64 + record_len;
                        *size += written;
                        let mut st = shared.state.lock();
                        if let Some(reg) = st.regions.get_mut(region_id) {
                            reg.size += written;
                        }
                        st.disk_bytes += written;
                        if st.is_live(&key, seq) {
                            st.stored.insert(
                                key.clone(),
                                StoredLocation {
                                    region_id: *region_id,
                                    offset: payload_offset,
                                    length: record_len,
                                    crc32,
                                    seq,
                                },
                            );
                        }
                        if st.buffered.get(&key).is_some_and(|(_, bseq)| *bseq <= seq) {
                            st.buffered.remove(&key);
                        }
                        Self::evict_to_fit(&mut st, shared.maximum_bytes, Some(*region_id));
                    }
                }
            }
            WriterCommand::Invalidate { key, seq } => {
                let _ = append_tombstone(&shared.tombstones_path, &key, seq);
            }
        }
    }

    fn evict_to_fit(st: &mut IndexState, max_bytes: u64, active_id: Option<u64>) {
        while st.disk_bytes > max_bytes {
            let Some(candidate) = st.fifo.pop_front() else {
                break;
            };
            if Some(candidate) == active_id {
                st.fifo.push_back(candidate);
                if st.fifo.len() <= 1 {
                    break;
                }
                continue;
            }
            if let Some(reg) = st.regions.get_mut(&candidate) {
                if reg.hot {
                    reg.hot = false;
                    st.fifo.push_back(candidate);
                    continue;
                }
            }
            if let Some(removed) = st.regions.remove(&candidate) {
                st.disk_bytes = st.disk_bytes.saturating_sub(removed.size);
                st.stored.retain(|_, loc| loc.region_id != candidate);
                let _ = fs::remove_file(&removed.path);
            }
        }
    }

    async fn stop(&self) {
        self.shutdown.cancel();
        let handle = self.handle.lock().take();
        if let Some(handle) = handle {
            let _ = handle.await;
        }
    }
}

/// Staged file in the disk cache's staging directory, bounded against capacity until dropped.
pub struct Staged {
    file: tempfile::NamedTempFile,
    length: u64,
    staged: Arc<AtomicU64>,
}

impl Staged {
    pub fn path(&self) -> &Path {
        self.file.path()
    }

    pub fn reopen(&self) -> Result<File> {
        self.file.reopen().map_err(|error| Error::io(self.file.path(), error))
    }
}

impl Drop for Staged {
    fn drop(&mut self) {
        self.staged.fetch_sub(self.length, Ordering::Relaxed);
    }
}

/// Sealed-byte disk read tier shared across a node's domains (Pass L §3.3).
pub struct DiskCache {
    monotonic: Arc<dyn Monotonic>,
    maximum_bytes: u64,
    memory: Arc<MemoryBudget>,
    keeping: Option<(Arc<Shared>, DiskWriter)>,
    operations: Arc<IoRegion>,
    cancellation: CancellationToken,
    traffic: Traffic,
    peers: OnceLock<Arc<PeerFetch>>,
    staging: PathBuf,
    staged: Arc<AtomicU64>,
    _lock: File,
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
        if maximum_bytes == 0 {
            return Err(Error::Task("Disk cache capacity must be positive".into()));
        }
        let root = root.as_ref();
        fs::create_dir_all(root).map_err(|error| Error::io(root, error))?;
        let root = fs::canonicalize(root).map_err(|error| Error::io(root, error))?;
        let lock = lock_file(&root.join(LOCK))?;
        let regions_dir = root.join(REGIONS);
        fs::create_dir_all(&regions_dir).map_err(|error| Error::io(&regions_dir, error))?;
        let staging = root.join(STAGING);
        if staging.exists() {
            let _ = fs::remove_dir_all(&staging);
        }
        fs::create_dir_all(&staging).map_err(|error| Error::io(&staging, error))?;

        let keeping = match geometry.fitted(maximum_bytes) {
            Some((_fitted, region_bytes)) => {
                let tombstones_path = root.join(TOMBSTONES);
                let tombstones = read_tombstones(&tombstones_path)?;
                let mut state = IndexState::new(tombstones);
                recover_regions(&regions_dir, &mut state)?;
                DiskWriter::evict_to_fit(&mut state, maximum_bytes, None);
                let shared = Arc::new(Shared {
                    regions_dir,
                    tombstones_path,
                    region_bytes,
                    maximum_bytes,
                    state: Mutex::new(state),
                });
                let writer = DiskWriter::start(Arc::clone(&shared));
                Some((shared, writer))
            }
            None => None,
        };

        Ok(Arc::new(Self {
            monotonic,
            maximum_bytes,
            memory,
            keeping,
            operations: IoRegion::new(),
            cancellation: CancellationToken::new(),
            traffic: Traffic::default(),
            peers: OnceLock::new(),
            staging,
            staged: Arc::default(),
            _lock: lock,
        }))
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

    pub async fn peer_object(&self, key: &ObjectKey) -> Option<Bytes> {
        Some(self.peers.get()?.fetch_object(key).await?.bytes)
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

    pub fn holds_object(&self, key: &ObjectKey) -> bool {
        let Some((shared, _)) = &self.keeping else {
            return false;
        };
        let st = shared.state.lock();
        st.buffered.contains_key(key) || st.stored.contains_key(key)
    }

    pub fn cached_object(&self, key: &ObjectKey) -> Option<Bytes> {
        let (shared, _) = self.keeping.as_ref()?;
        let (path, loc) = {
            let mut st = shared.state.lock();
            if let Some((bytes, _)) = st.buffered.get(key) {
                return Some(bytes.clone());
            }
            let loc = st.stored.get(key)?.clone();
            if let Some(reg) = st.regions.get_mut(&loc.region_id) {
                reg.hot = true;
                (reg.path.clone(), loc)
            } else {
                return None;
            }
        };
        read_verified_record(&path, &loc)
    }

    pub fn cached(&self, key: &ObjectKey, range: Range<u64>) -> Option<Bytes> {
        let whole = self.cached_object(key)?;
        let len = whole.len() as u64;
        if range.start > range.end || range.end > len {
            return None;
        }
        Some(whole.slice(range.start as usize..range.end as usize))
    }

    pub fn keep_object(&self, key: &ObjectKey, bytes: &Bytes) {
        let Some((shared, writer)) = &self.keeping else {
            self.record_unkept(bytes.len() as u64);
            return;
        };
        let seq = {
            let mut st = shared.state.lock();
            let seq = st.alloc_seq();
            st.buffered.insert(key.clone(), (bytes.clone(), seq));
            seq
        };
        if writer
            .commands
            .try_send(WriterCommand::Keep { key: key.clone(), bytes: bytes.clone(), seq })
            .is_err()
        {
            self.record_unkept(bytes.len() as u64);
        }
    }

    pub fn stage(&self, length: u64) -> Result<Option<Staged>> {
        if self.keeping.is_none() || length > self.maximum_bytes {
            return Ok(None);
        }
        let current = self.staged.fetch_add(length, Ordering::Relaxed);
        if current.saturating_add(length) > self.maximum_bytes {
            self.staged.fetch_sub(length, Ordering::Relaxed);
            return Ok(None);
        }
        let file = tempfile::NamedTempFile::new_in(&self.staging)
            .map_err(|error| Error::io(&self.staging, error))?;
        Ok(Some(Staged { file, length, staged: Arc::clone(&self.staged) }))
    }

    pub async fn warm(&self, key: &ObjectKey, source: &Path) -> Result<()> {
        let bytes = tokio::fs::read(source).await.map_err(|error| Error::io(source, error))?;
        self.keep_object(key, &Bytes::from(bytes));
        Ok(())
    }

    pub fn invalidate(&self, key: &ObjectKey) -> Result<()> {
        let Some((shared, writer)) = &self.keeping else {
            return Ok(());
        };
        let seq = {
            let mut st = shared.state.lock();
            let seq = st.alloc_seq();
            st.tombstones.insert(key.clone(), seq);
            st.buffered.remove(key);
            st.stored.remove(key);
            seq
        };
        append_tombstone(&shared.tombstones_path, key, seq)?;
        let _ = writer.commands.try_send(WriterCommand::Invalidate { key: key.clone(), seq });
        Ok(())
    }

    pub async fn close_and_wait(&self) {
        self.operations.close();
        self.cancellation.cancel();
        self.operations.wait().await;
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
    file.try_lock_exclusive().map_err(|error| Error::io(path, error))?;
    Ok(file)
}

fn read_verified_record(path: &Path, loc: &StoredLocation) -> Option<Bytes> {
    let mut file = File::open(path).ok()?;
    file.seek(SeekFrom::Start(loc.offset)).ok()?;
    let mut buf = vec![0u8; loc.length as usize];
    file.read_exact(&mut buf).ok()?;
    if crc32fast::hash(&buf) != loc.crc32 {
        return None;
    }
    Some(Bytes::from(buf))
}

fn append_tombstone(path: &Path, key: &ObjectKey, seq: u64) -> Result<()> {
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
    file.write_all(&record).map_err(|error| Error::io(path, error))?;
    file.sync_data().map_err(|error| Error::io(path, error))?;
    Ok(())
}

fn read_tombstones(path: &Path) -> Result<HashMap<ObjectKey, u64>> {
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(HashMap::new()),
        Err(error) => return Err(Error::io(path, error)),
    };
    let mut tombstones = HashMap::new();
    let mut at = 0;
    while at + 12 <= bytes.len() {
        let seq = u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap());
        let key_len = u32::from_le_bytes(bytes[at + 8..at + 12].try_into().unwrap()) as usize;
        if key_len == 0 || key_len > 4096 || at + 12 + key_len + 4 > bytes.len() {
            break;
        }
        let body = &bytes[at..at + 12 + key_len];
        let crc = u32::from_le_bytes(bytes[at + 12 + key_len..at + 16 + key_len].try_into().unwrap());
        if crc32fast::hash(body) != crc {
            break;
        }
        if let Ok(text) = std::str::from_utf8(&bytes[at + 12..at + 12 + key_len])
            && let Ok(key) = ObjectKey::new(text)
        {
            let entry = tombstones.entry(key).or_insert(seq);
            *entry = (*entry).max(seq);
        }
        at += 16 + key_len;
    }
    Ok(tombstones)
}

fn recover_regions(dir: &Path, state: &mut IndexState) -> Result<()> {
    let mut files: Vec<(u64, PathBuf)> = Vec::new();
    for entry in fs::read_dir(dir).map_err(|error| Error::io(dir, error))? {
        let entry = entry.map_err(|error| Error::io(dir, error))?;
        let name = entry.file_name();
        let Some(text) = name.to_str() else { continue };
        let Some(hex) = text.strip_prefix("r-").and_then(|s| s.strip_suffix(".bin")) else { continue };
        if let Ok(id) = u64::from_str_radix(hex, 16) {
            files.push((id, entry.path()));
        }
    }
    files.sort_by_key(|(id, _)| *id);
    for (id, path) in files {
        let bytes = fs::read(&path).map_err(|error| Error::io(&path, error))?;
        let size = bytes.len() as u64;
        state.next_region = state.next_region.max(id + 1);
        state.regions.insert(id, RegionEntry { id, path: path.clone(), size, hot: false });
        state.fifo.push_back(id);
        state.disk_bytes += size;

        let mut at = 0usize;
        while at + 4 + 8 + 4 <= bytes.len() {
            if &bytes[at..at + 4] != RECORD_MAGIC {
                break;
            }
            let seq = u64::from_le_bytes(bytes[at + 4..at + 12].try_into().unwrap());
            let key_len = u32::from_le_bytes(bytes[at + 12..at + 16].try_into().unwrap()) as usize;
            let header_end = at + 16 + key_len + 12;
            if header_end > bytes.len() {
                break;
            }
            let length = u64::from_le_bytes(bytes[at + 16 + key_len..at + 24 + key_len].try_into().unwrap());
            let crc32 = u32::from_le_bytes(bytes[at + 24 + key_len..header_end].try_into().unwrap());
            let payload_end = header_end.saturating_add(length as usize);
            if payload_end > bytes.len() {
                break;
            }
            if crc32fast::hash(&bytes[header_end..payload_end]) == crc32
                && let Ok(text) = std::str::from_utf8(&bytes[at + 16..at + 16 + key_len])
                && let Ok(key) = ObjectKey::new(text)
            {
                state.next_seq = state.next_seq.max(seq + 1);
                if state.is_live(&key, seq) {
                    let replace = state.stored.get(&key).is_none_or(|prev| seq > prev.seq);
                    if replace {
                        state.stored.insert(
                            key,
                            StoredLocation {
                                region_id: id,
                                offset: header_end as u64,
                                length,
                                crc32,
                                seq,
                            },
                        );
                    }
                }
            }
            at = payload_end;
        }
    }
    Ok(())
}
