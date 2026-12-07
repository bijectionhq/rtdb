use std::{
    collections::HashMap,
    fs::{self, File},
    io::{Read, Seek, SeekFrom, Write},
    ops::Range,
    path::{Path, PathBuf},
    sync::Arc,
};

use async_trait::async_trait;
use bytes::Bytes;
use rtdb_columnar::page_layout::ObjectForm;
use rtdb_unit_store::unit_name::UnitName;
use rtdb_unit_store::{AppleSync, IoRegion, LocalFile, ObjectStore, ReadReservation, ReservedReads, RetainedBytes, StoredUnit, durability::{sync_parents, sync_publication_parents}, ledger::Ledger, object_store::checked_range};
use rtdb_store::{DeleteOutcome, ObjectRead, Condition, PutOutcome, Tag, StoredObject, read_expecting, wrong_size};
use rtdb_store::{error::Error, key::ObjectKey, error::Result};
use rtdb_store::{
    directory::registers::fork_staging::WritingForkStaging,
    fork_upload::{ForkUpload, UploadFence, UploadOutcome},
};
use rtdb_store::ObjectStore as _;
use rtdb_budget::runtime::HostClock;

#[cfg(test)]
use std::collections::BTreeMap;
#[cfg(test)]
use rtdb_store::{ExpectedObject, ObservedRead, sha256};
#[cfg(test)]
use rtdb_testkit::memory_store::MemoryStore;

pub struct LocalStore {
    clock: &'static dyn HostClock,
    root: Arc<PathBuf>,
    io: Arc<IoRegion>,
    catalog: Option<Arc<crate::local_catalog::LocalCatalogLedger>>,
    mapped: Arc<parking_lot::Mutex<MappedObjects>>,
    segments: Arc<crate::segments::Segments>,
    apple_sync: AppleSync,
}

/// The mappings of every local store on one root, so that removing an object through any of them releases its mapping.
fn root_mappings(root: &Path) -> Arc<parking_lot::Mutex<MappedObjects>> {
    static ROOTS: std::sync::LazyLock<parking_lot::Mutex<HashMap<PathBuf, std::sync::Weak<parking_lot::Mutex<MappedObjects>>>>> =
        std::sync::LazyLock::new(Default::default);
    let mut roots = ROOTS.lock();
    roots.retain(|_, mapped| mapped.strong_count() > 0);
    if let Some(mapped) = roots.get(root).and_then(std::sync::Weak::upgrade) { return mapped; }
    let mapped = Arc::default();
    roots.insert(root.to_path_buf(), Arc::downgrade(&mapped));
    mapped
}

/// How many local objects stay mapped for scan reads at once.
const MAPPED_OBJECT_LIMIT: usize = 512;

/// Read-only mappings of local objects, shared between scan reads so that a read does not open and map its file again.
/// Every use compares the file's identity with the mapped one, so a removed or replaced object is never read through an older mapping.
/// The mappings are not charged to a memory budget: they are read-only and file-backed, so their resident pages are clean
/// page cache that the kernel reclaims under pressure without writeback and shares with every other reader of the file,
/// whereas a budget bounds the allocations the kernel cannot take back.
/// What a mapping does hold is address space and, once its file is removed, that file's disk blocks, which is what
/// `MAPPED_OBJECT_LIMIT` and the sweep bound.
#[derive(Default)]
struct MappedObjects {
    entries: HashMap<PathBuf, MappedObject>,
    clock: u64,
    swept: Option<std::time::Instant>,
}

/// The least time between two checks of every mapped object's file.
const MAPPED_OBJECT_SWEEP: std::time::Duration = std::time::Duration::from_secs(1);

struct MappedObject {
    map: Arc<memmap2::Mmap>,
    identity: FileIdentity,
    used: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct FileIdentity {
    device: u64,
    inode: u64,
    length: u64,
    modified: Option<std::time::SystemTime>,
}

impl FileIdentity {
    fn of(metadata: &fs::Metadata) -> Self {
        #[cfg(unix)]
        let (device, inode) = { use std::os::unix::fs::MetadataExt; (metadata.dev(), metadata.ino()) };
        #[cfg(not(unix))]
        let (device, inode) = (0, 0);
        Self { device, inode, length: metadata.len(), modified: metadata.modified().ok() }
    }
}

impl MappedObjects {
    fn evict(&mut self, path: &Path) -> Option<MappedObject> { self.entries.remove(path) }

    fn get(&mut self, path: &Path, identity: FileIdentity) -> Option<Arc<memmap2::Mmap>> {
        self.clock += 1;
        let clock = self.clock;
        let entry = self.entries.get_mut(path)?;
        if entry.identity != identity { return None; }
        entry.used = clock;
        Some(Arc::clone(&entry.map))
    }
}

/// A slice of a shared object mapping.
struct MappedSlice {
    map: Arc<memmap2::Mmap>,
    range: Range<usize>,
}

impl AsRef<[u8]> for MappedSlice {
    fn as_ref(&self) -> &[u8] { &self.map[self.range.clone()] }
}

/// The object's current mapping and length; an empty object has no mapping.
fn mapped_object(mapped: &parking_lot::Mutex<MappedObjects>, path: &Path, key: &ObjectKey, clock: &dyn HostClock)
    -> Result<(Option<Arc<memmap2::Mmap>>, u64)> {
    let metadata = match fs::metadata(path) {
        Ok(metadata) => metadata,
        Err(error) => {
            let evicted = mapped.lock().entries.remove(path);
            drop(evicted);
            return Err(if error.kind() == std::io::ErrorKind::NotFound { Error::MissingObject(key.to_string()) } else { Error::io(path, error) });
        }
    };
    let identity = FileIdentity::of(&metadata);
    if identity.length == 0 { return Ok((None, 0)); }
    let hit = mapped.lock().get(path, identity);
    sweep_mappings(mapped, clock);
    if let Some(map) = hit { return Ok((Some(map), identity.length)); }

    let file = open_object(path, key)?;
    let opened = FileIdentity::of(&file.metadata().map_err(|error| Error::io(path, error))?);
    if opened.length == 0 { return Ok((None, 0)); }
    // SAFETY: object files are published atomically and never modified in place; a replacement is a new file with its own identity.
    let map = Arc::new(unsafe { memmap2::Mmap::map(&file) }.map_err(|error| Error::io(path, error))?);
    remember_mapping(mapped, path, opened, Arc::clone(&map));
    Ok((Some(map), opened.length))
}

/// Releases, at most once per sweep interval, the mappings whose files were removed or replaced outside this store.
fn sweep_mappings(mapped: &parking_lot::Mutex<MappedObjects>, clock: &dyn HostClock) {
    let held: Vec<(PathBuf, FileIdentity)> = {
        let mut objects = mapped.lock();
        let now = clock.runtime_now();
        let due = objects.swept.is_none_or(|swept| now.saturating_duration_since(swept) >= MAPPED_OBJECT_SWEEP);
        if due { objects.swept = Some(now); }
        if due { objects.entries.iter().map(|(path, entry)| (path.clone(), entry.identity)).collect() } else { Vec::new() }
    };
    if held.is_empty() { return; }
    let stale: Vec<PathBuf> = held.into_iter()
        .filter(|(path, identity)| fs::metadata(path).map_or(true, |metadata| FileIdentity::of(&metadata) != *identity))
        .map(|(path, _)| path).collect();
    let evicted: Vec<MappedObject> = {
        let mut objects = mapped.lock();
        stale.iter().filter_map(|path| objects.evict(path)).collect()
    };
    drop(evicted);
}

fn remember_mapping(mapped: &parking_lot::Mutex<MappedObjects>, path: &Path, identity: FileIdentity, map: Arc<memmap2::Mmap>) {
    let mut evicted = Vec::new();
    {
        let mut objects = mapped.lock();
        while objects.entries.len() >= MAPPED_OBJECT_LIMIT {
            let Some(oldest) = objects.entries.iter().min_by_key(|(_, entry)| entry.used).map(|(path, _)| path.clone()) else { break; };
            if let Some(entry) = objects.entries.remove(&oldest) { evicted.push(entry); }
        }
        objects.clock += 1;
        let used = objects.clock;
        evicted.extend(objects.entries.insert(path.to_path_buf(), MappedObject { map, identity, used }));
    }
    // Unmapping happens outside the lock.
    drop(evicted);
}

struct AdmittedFile<R> {
    file: R,
    _admission: rtdb_unit_store::io_region::IoAdmission,
}

/// Reads a checkpoint's immutable files on one admitted blocking worker.
pub struct LocalCheckpointReader<'a> {
    root: &'a Path,
    io: &'a IoRegion,
    segments: &'a crate::segments::Segments,
    lease: Option<&'a rtdb_unit_store::ReadLease>,
}

impl LocalCheckpointReader<'_> {
    pub fn read(&self, key: &ObjectKey, memory: &Arc<rtdb_budget::memory::MemoryBudget>)
        -> rtdb_value::error::Result<RetainedBytes> {
        let _admission = self.io.admit()?;
        if let Some(lease) = self.lease { lease.check()?; }
        if let Some(member) = self.segments.open(key)? {
            let length = usize::try_from(member.len())
                .map_err(|_| Error::Task(format!("Checkpoint object {key} exceeds addressable memory")))?;
            let reservation = ReadReservation::funded(length, memory.reserve(length)?, None);
            let bytes = match self.lease {
                Some(lease) => lease.classify(member.read(key))?,
                None => member.read(key)?,
            };
            return Ok(reservation.finish(bytes)?);
        }
        let path = self.root.join(key.as_str());
        let opened = open_object(&path, key);
        let mut file = match self.lease {
            Some(lease) => lease.classify(opened)?,
            None => opened?,
        };
        let length = usize::try_from(file.metadata().map_err(|error| Error::io(&path, error))?.len())
            .map_err(|_| Error::Task(format!("Checkpoint object {key} exceeds addressable memory")))?;
        let reservation = ReadReservation::funded(length, memory.reserve(length)?, None);
        let bytes = read_local_exact(&mut file, &path, key, length)?;
        Ok(reservation.finish(bytes)?)
    }
}

impl LocalStore {
    pub fn root(&self) -> &Path { &self.root }

    pub(crate) fn io_region(&self) -> &Arc<IoRegion> { &self.io }

    /// Admits scratch writes for a local checkpoint until the batch finishes or is dropped.
    /// Returns no batch when the platform or descriptor limit precludes staging.
    pub async fn begin_checkpoint_publication(&self, terminal_name: fn(&str) -> bool) -> Result<Option<crate::LocalPublicationBatch<'_>>> {
        crate::LocalPublicationBatch::open(self, false, terminal_name).await
    }

    /// Admits a batch whose staged objects are published together as segment files.
    /// With `checkpoint-bench`, `RTDB_BENCH_SEGMENT_WRITEV=false` selects streaming writes for buffered members.
    /// `RTDB_BENCH_SEGMENT_PUBLISHERS` limits concurrent segment publications per process in that build.
    pub async fn begin_segment_publication(&self, terminal_name: fn(&str) -> bool) -> Result<Option<crate::LocalPublicationBatch<'_>>> {
        crate::LocalPublicationBatch::open(self, true, terminal_name).await
    }

    /// Reads a published local checkpoint under the caller's current recovery view.
    pub async fn read_checkpoint<T: Send + 'static>(
        &self, read: impl FnOnce(LocalCheckpointReader<'_>) -> rtdb_value::error::Result<T> + Send + 'static,
    ) -> rtdb_value::error::Result<T> {
        let io = self.io.clone();
        let segments = Arc::clone(&self.segments);
        let lease = IoRegion::current_read_lease();
        self.io.read(self.root.clone(), (), move |root, _| {
            Ok(read(LocalCheckpointReader { root, io: &io, segments: &segments, lease: lease.as_deref() }))
        }).await?
    }

    /// Opens a store with an independent I/O region; its owner calls `close_and_wait` before runtime shutdown.
    pub fn open(root: impl AsRef<Path>, clock: &'static dyn HostClock) -> Result<Self> {
        Self::open_in(root, IoRegion::new(), clock)
    }
    /// Shares a caller-owned I/O region with sibling stores; closing the region closes admission for every sibling.
    pub fn open_in(root: impl AsRef<Path>, io: Arc<IoRegion>, clock: &'static dyn HostClock) -> Result<Self> {
        let selected = Arc::new(root.as_ref().to_path_buf());
        let _operation = io.admit_read(selected.clone(), ())?;
        let root = selected.as_path();
        fs::create_dir_all(root).map_err(|err| Error::io(root, err))?;
        let root = fs::canonicalize(root).map_err(|err| Error::io(root, err))?;
        let mapped = root_mappings(&root);
        let segments = crate::segments::root_segments(&root);
        Ok(Self { clock, root: Arc::new(root), io, catalog: None, mapped, segments, apple_sync: AppleSync::Full })
    }
    /// Selects the Apple platform sync policy for this store's durable file and directory flushes.
    pub fn with_apple_sync(mut self, apple_sync: AppleSync) -> Self {
        self.apple_sync = apple_sync;
        if let Some(catalog) = &self.catalog {
            self.catalog = Some(Arc::new(catalog.with_apple_sync(apple_sync)));
        }
        self
    }
    /// The durability policy used for local filesystem syncs on Apple platforms.
    pub fn apple_sync(&self) -> AppleSync { self.apple_sync }
    pub(crate) fn segments(&self) -> &Arc<crate::segments::Segments> { &self.segments }
    pub(crate) fn clock(&self) -> &'static dyn HostClock { self.clock }
    /// Joins the retirement and erasure ledger on a shared local filesystem.
    pub fn with_catalog_ledger(mut self, replica_epoch: rtdb_budget::position::StorageEpoch, terminal_name: fn(&str) -> bool) -> Self {
        self.catalog = Some(Arc::new(crate::local_catalog::LocalCatalogLedger::new(self.root.clone(), replica_epoch, self.apple_sync, terminal_name)));
        self
    }
    /// Synchronizes an existing immutable object and its directory entries through the storage root.
    pub async fn sync_existing(&self, key: &ObjectKey) -> Result<()> {
        let apple_sync = self.apple_sync;
        let segments = Arc::clone(&self.segments);
        self.io.read(self.root.clone(), key.clone(), move |root, key| {
            check_key(key)?;
            let (path, file) = match segments.open(key)? {
                Some(member) => (member.path, member.file),
                None => { let path = root.join(key.as_str()); let file = open_object(&path, key)?; (path, file) }
            };
            rtdb_unit_store::sync_file(&file, apple_sync).map_err(|error| Error::io(&path, error))?;
            sync_parents(&path, root, apple_sync)
        }).await
    }

    /// Retains local recovery media while startup opens its checkpoint and replica cursor.
    pub async fn hold_recovery_open(&self) -> rtdb_value::error::Result<Arc<dyn Send + Sync>> {
        let ledger = self.catalog.as_ref().ok_or_else(|| rtdb_value::error::Anomaly::unsupported(
            "rtdb.storage/recovery-hold", "This store has no local catalog ledger"))?.clone();
        Ok(Arc::new(self.io.read(ledger, "recovery-open", |ledger, _| Ok(ledger.hold_recovery_open())).await??))
    }

    /// Acquires exclusive recovery custody, or returns `None` while the gate is held.
    /// The last guard clone releases custody on drop.
    pub async fn try_lock_recovery_deletion(&self) -> rtdb_value::error::Result<Option<Arc<dyn Send + Sync>>> {
        let ledger = self.catalog.as_ref().ok_or_else(|| rtdb_value::error::Anomaly::unsupported(
            "rtdb.storage/recovery-hold", "This store has no local catalog ledger"))?.clone();
        let gate = self.io.read(ledger, "recovery-open", |ledger, _| Ok(ledger.try_lock_recovery_deletion())).await??;
        Ok(gate.map(|gate| Arc::new(gate) as Arc<dyn Send + Sync>))
    }

    /// Installs the erasure floor at `cut`; a catalog captured before it is refused from then on.
    pub async fn close_erasure_catalog(&self, cut: rtdb_budget::position::CatalogCut) -> rtdb_value::error::Result<()> {
        let ledger = self.catalog.clone().ok_or_else(|| rtdb_value::error::Anomaly::unsupported(
            "rtdb.storage/erasure-catalog", "This store has no local catalog ledger"))?;
        self.io.read(ledger, cut, |ledger, &cut| Ok(ledger.close_erasure_admission(cut))).await?
    }

    pub async fn require_erasure_catalog(&self, cut: Option<rtdb_budget::position::CatalogCut>) -> rtdb_value::error::Result<()> {
        let ledger = self.catalog.clone().ok_or_else(|| rtdb_value::error::Anomaly::unsupported(
            "rtdb.storage/erasure-catalog", "This store has no local catalog ledger"))?;
        self.io.read(ledger, cut, |ledger, &cut| Ok(ledger.require_erasure_admission(cut))).await?
    }

    pub async fn verifies_erasure_catalog(&self, cut: rtdb_budget::position::CatalogCut) -> rtdb_value::error::Result<bool> {
        let ledger = self.catalog.clone().ok_or_else(|| rtdb_value::error::Anomaly::unsupported(
            "rtdb.storage/erasure-catalog", "This store has no local catalog ledger"))?;
        self.io.read(ledger, cut, |ledger, &cut| Ok(ledger.verifies_erasure_admission(cut))).await?
    }

    /// Rejects new work and joins this store's I/O region, including cancelled callers' blocking work.
    pub async fn close_and_wait(&self) { self.io.close_and_wait().await; }

    fn path(&self, key: &ObjectKey) -> PathBuf { self.root.join(key.as_str()) }

    #[cfg(test)]
    /// Durably writes `objects` as the segment `name` and registers its members.
    /// A key already stored with different bytes, as a file of its own or in another segment, is a conflict.
    pub(crate) async fn install_segment(&self, objects: BTreeMap<String, Bytes>) -> Result<()> {
        let root = Arc::clone(&self.root);
        let segments = Arc::clone(&self.segments);
        let apple_sync = self.apple_sync;
        self.io.run(move || {
            for (key, bytes) in &objects {
                let key = ObjectKey::new(key.clone())?;
                if let Some(member) = segments.open(&key)? { same_member_bytes(&member, &key, bytes)?; continue; }
                match fs::read(root.join(key.as_str())) {
                    Ok(existing) if existing != bytes.as_ref() => return Err(Error::ConflictingObject(key.to_string())),
                    Ok(_) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(Error::io(&root.join(key.as_str()), error)),
                }
            }
            let (encoded, index) = rtdb_unit_store::pack::encode_pack(&objects, Vec::new(), 0);
            let directory = segments.directory();
            fs::create_dir_all(&directory).map_err(|error| Error::io(&directory, error))?;
            let temp_dir = root.join(".tmp");
            fs::create_dir_all(&temp_dir).map_err(|error| Error::io(&temp_dir, error))?;
            let mut upload = tempfile::NamedTempFile::new_in(&temp_dir).map_err(|error| Error::io(&temp_dir, error))?;
            upload.write_all(&encoded).map_err(|error| Error::io(upload.path(), error))?;
            rtdb_unit_store::sync_file(upload.as_file(), apple_sync).map_err(|error| Error::io(upload.path(), error))?;
            let path = crate::segments::SegmentFile::first(&directory);
            upload.persist_noclobber(&path).map_err(|error| Error::io(&path, error.error))?;
            sync_publication_parents(&path, &root, apple_sync)?;
            segments.install(&[(path, index)])
        }).await
    }

    /// Copies to an explicit destination store, including a different filesystem root.
    /// Publication is immutable and accepts identical retries; both I/O regions retain admitted work through cancellation.
    /// Missing sources return MissingObject, different destination bytes return ConflictingObject, and either closed region returns Closed.
    /// An I/O or synchronization error can occur after the destination has been published.
    pub async fn copy_to(&self, source: &ObjectKey, destination: &LocalStore, key: &ObjectKey) -> Result<()> {
        check_key(source)?;
        let admission = self.io.admit_read(self.root.clone(), source.clone())?;
        let local = match self.segments.open(source)? {
            // SAFETY: segment members are windows of an immutable publication.
            Some(member) => unsafe { LocalFile::from_immutable(member.file, member.window) },
            None => {
                let path = self.path(source);
                open_local_file(&path, source)?
            }
        };
        destination.publish_file(key, AdmittedFile { file: local.into_reader(), _admission: admission }, None).await
    }

    async fn publish_bytes(&self, key: &ObjectKey, bytes: Bytes, condition: Condition, guard: Option<File>) -> Result<PutOutcome> {
        let (root, path, key) = (self.root.clone(), self.path(key), key.clone());
        let catalog = self.catalog.clone();
        let apple_sync = self.apple_sync;
        let segments = Arc::clone(&self.segments);
        self.io
            .run_sized(bytes.len() as u64, move || {
                let _guard = guard;
                check_key(&key)?;
                if let Some(member) = segments.open(&key)? {
                    return match condition {
                        Condition::AbsentOrIdentical => match same_member_bytes(&member, &key, &bytes) {
                            Ok(()) => Ok(PutOutcome::Applied(Tag::content(&bytes))),
                            Err(Error::ConflictingObject(_)) => Ok(PutOutcome::Conflict),
                            Err(error) => Err(error),
                        },
                        _ => Ok(PutOutcome::Conflict),
                    };
                }
                let parent = path
                    .parent()
                    .ok_or_else(|| Error::InvalidKey(key.to_string()))?;
                fs::create_dir_all(parent).map_err(|error| Error::io(parent, error))?;
                let temp_dir = root.join(".tmp");
                fs::create_dir_all(&temp_dir).map_err(|error| Error::io(&temp_dir, error))?;
                let mut upload = tempfile::NamedTempFile::new_in(&temp_dir)
                    .map_err(|error| Error::io(&temp_dir, error))?;
                upload
                    .write_all(&bytes)
                    .map_err(|error| Error::io(upload.path(), error))?;
                rtdb_unit_store::sync_file(upload.as_file(), apple_sync)
                    .map_err(|error| Error::io(upload.path(), error))?;
                let _gate = match catalog.as_ref() {
                    Some(catalog) => catalog.publication_gate(&key)?,
                    None => None,
                };
                match condition {
                    Condition::Matches(tag) => {
                        let _lock = lock_tagged_objects(&root)?;
                        let Some(current) = read_tagged_file(&path, &key)? else { return Ok(PutOutcome::Conflict); };
                        if Tag::content(&current) != tag { return Ok(PutOutcome::Conflict); }
                        upload.persist(&path).map_err(|error| Error::io(&path, error.error))?;
                    }
                    Condition::Absent | Condition::AbsentOrIdentical => match upload.persist_noclobber(&path) {
                        Ok(_) => {}
                        Err(error) if error.error.kind() == std::io::ErrorKind::AlreadyExists => {
                            if condition == Condition::Absent
                                || read_tagged_file(&path, &key)?.as_deref() != Some(bytes.as_ref())
                            {
                                return Ok(PutOutcome::Conflict);
                            }
                        }
                        Err(error) => return Err(Error::io(&path, error.error)),
                    },
                }
                sync_publication_parents(&path, &root, apple_sync)?;
                Ok(PutOutcome::Applied(Tag::content(&bytes)))
            })
            .await
    }

    async fn remove_in_region<T: Send + 'static>(
        &self,
        key: ObjectKey,
        confirmed: impl FnOnce() -> T + Send + 'static,
    ) -> Result<T> {
        check_key(&key)?;
        let path = self.path(&key);
        let root = self.root.clone();
        let mapped = Arc::clone(&self.mapped);
        let apple_sync = self.apple_sync;
        let segments = Arc::clone(&self.segments);
        self.io
            .run(move || {
                let _lock = lock_tagged_objects(&root)?;
                remove_object(&segments, &root, &key, &path, &mapped, apple_sync)?;
                Ok(confirmed())
            })
            .await
    }

    async fn publish_file(&self, key: &ObjectKey, input: AdmittedFile<impl Read + Send + 'static>, guard: Option<File>) -> Result<()> {
        let (root, path, key) = (Arc::clone(&self.root), self.path(key), key.clone());
        let catalog = self.catalog.clone();
        let apple_sync = self.apple_sync;
        let segments = Arc::clone(&self.segments);
        self.io.run(move || {
            let _guard = guard;
            let mut input = input;
            check_key(&key)?;
            if let Some(member) = segments.open(&key)? {
                return if member.same_as(&mut input.file)? { Ok(()) } else { Err(Error::ConflictingObject(key.to_string())) };
            }
            let parent = path.parent().ok_or_else(|| Error::InvalidKey(key.to_string()))?;
            fs::create_dir_all(parent).map_err(|error| Error::io(parent, error))?;
            let temp_dir = root.join(".tmp");
            fs::create_dir_all(&temp_dir).map_err(|error| Error::io(&temp_dir, error))?;
            let mut upload = tempfile::NamedTempFile::new_in(&temp_dir).map_err(|error| Error::io(&temp_dir, error))?;
            std::io::copy(&mut input.file, &mut upload).map_err(|error| Error::io(upload.path(), error))?;
            rtdb_unit_store::sync_file(upload.as_file(), apple_sync).map_err(|error| Error::io(upload.path(), error))?;
            let _gate = match catalog.as_ref() {
                Some(catalog) => catalog.publication_gate(&key)?,
                None => None,
            };
            install_local_file(upload, &path, &key)?;
            sync_publication_parents(&path, &root, apple_sync)
        }).await
    }

    async fn fork_upload_lock(&self, id: uuid::Uuid) -> Result<File> {
        let root = self.root.clone();
        self.io.run(move || {
            let scratch = root.join(".tmp");
            fs::create_dir_all(&scratch).map_err(|error| Error::io(&scratch, error))?;
            let path = scratch.join(format!("fork-upload-{:02x}.lock", id.as_bytes()[0]));
            let file = File::options().read(true).write(true).create(true).truncate(false).open(&path)
                .map_err(|error| Error::io(&path, error))?;
            file.lock().map_err(|error| Error::io(&path, error))?;
            Ok(file)
        }).await
    }

    async fn publish_fork<T, F: std::future::Future<Output = Result<T>>>(
        &self, staging: WritingForkStaging, key: &ObjectKey, digest: [u8; 32], length: u64,
        publish: impl FnOnce(File) -> F,
    ) -> Result<T> {
        let upload = ForkUpload { id: uuid::Uuid::new_v4(), key: key.clone(), length, digest, fence: UploadFence::Local };
        let guard = self.fork_upload_lock(upload.id).await?;
        staging.admit(&upload).await.map_err(|error| Error::Remote { key: key.to_string(), message: error.to_string() })?;
        let published = publish(guard).await?;
        staging.resolved(&upload).await.map_err(|error| Error::Remote { key: key.to_string(), message: error.to_string() })?;
        Ok(published)
    }
}

// Replacements and deletions share a cross-process lock. Create-only writes use atomic no-clobber publication.
fn lock_tagged_objects(root: &Path) -> Result<File> {
    let scratch = root.join(".tmp");
    fs::create_dir_all(&scratch).map_err(|error| Error::io(&scratch, error))?;
    let path = scratch.join("cas.lock");
    let file = File::options().read(true).write(true).create(true).truncate(false).open(&path)
        .map_err(|error| Error::io(&path, error))?;
    file.lock().map_err(|error| Error::io(&path, error))?;
    Ok(file)
}

fn read_tagged_file(path: &Path, key: &ObjectKey) -> Result<Option<Bytes>> {
    let mut file = match open_object(path, key) {
        Ok(file) => file,
        Err(Error::MissingObject(_)) => return Ok(None),
        Err(error) => return Err(error),
    };
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes).map_err(|error| Error::io(path, error))?;
    Ok(Some(Bytes::from(bytes)))
}

fn open_object(path: &Path, key: &ObjectKey) -> Result<File> {
    File::open(path).map_err(|error| {
        if error.kind() == std::io::ErrorKind::NotFound { Error::MissingObject(key.to_string()) }
        else { Error::io(path, error) }
    })
}

fn open_local_file(path: &Path, key: &ObjectKey) -> Result<LocalFile> {
    let file = open_object(path, key)?;
    let length = file.metadata().map_err(|error| Error::io(path, error))?.len();
    // SAFETY: objects are published once and are immutable for the lifetime of an open handle.
    Ok(unsafe { LocalFile::from_immutable(file, 0..length) })
}

fn read_local_exact(file: &mut File, path: &Path, key: &ObjectKey, length: usize) -> Result<Bytes> {
    let mut bytes = vec![0; length];
    file.read_exact(&mut bytes).map_err(|error| Error::io(path, error))?;
    if file.read(&mut [0]).map_err(|error| Error::io(path, error))? != 0 {
        return Err(wrong_size(key, length));
    }
    Ok(Bytes::from(bytes))
}

pub(crate) fn install_local_file(upload: tempfile::NamedTempFile, path: &Path, key: &ObjectKey) -> Result<()> {
    match upload.persist_noclobber(path) {
        Ok(_) => Ok(()),
        Err(error) if error.error.kind() == std::io::ErrorKind::AlreadyExists => {
            if equal_local_files(path, error.file.path())? { Ok(()) } else { Err(Error::ConflictingObject(key.to_string())) }
        }
        Err(error) => Err(Error::io(path, error.error)),
    }
}

pub(crate) fn equal_local_files(left: &Path, right: &Path) -> Result<bool> {
    let mut left_file = File::open(left).map_err(|error| Error::io(left, error))?;
    let mut right_file = File::open(right).map_err(|error| Error::io(right, error))?;
    let length = left_file.metadata().map_err(|error| Error::io(left, error))?.len();
    if length != right_file.metadata().map_err(|error| Error::io(right, error))?.len() { return Ok(false); }
    let mut left_bytes = [0u8; 64 * 1024];
    let mut right_bytes = [0u8; 64 * 1024];
    let mut remaining = length;
    while remaining != 0 {
        let count = remaining.min(left_bytes.len() as u64) as usize;
        left_file.read_exact(&mut left_bytes[..count]).map_err(|error| Error::io(left, error))?;
        right_file.read_exact(&mut right_bytes[..count]).map_err(|error| Error::io(right, error))?;
        if left_bytes[..count] != right_bytes[..count] { return Ok(false); }
        remaining -= count as u64;
    }
    Ok(true)
}

fn read_local_range(path: &Path, key: &ObjectKey, range: Range<u64>) -> Result<Bytes> {
    let mut file = open_object(path, key)?;
    let length = file.metadata().map_err(|error| Error::io(path, error))?.len();
    let slice = checked_range(key, range.clone(), length)?;
    file.seek(SeekFrom::Start(range.start)).map_err(|error| Error::io(path, error))?;
    let mut bytes = vec![0; slice.len()];
    file.read_exact(&mut bytes).map_err(|error| Error::io(path, error))?;
    Ok(Bytes::from(bytes))
}

impl LocalStore {
    async fn read_whole(&self, key: &ObjectKey) -> Result<Bytes> {
        let segments = Arc::clone(&self.segments);
        self.io.read(self.root.clone(), key.clone(), move |root, key| {
            check_key(key)?;
            if let Some(member) = segments.open(key)? { return member.read(key); }
            let path = root.join(key.as_str());
            let mut file = open_object(&path, key)?;
            let mut bytes = Vec::new();
            file.read_to_end(&mut bytes).map_err(|error| Error::io(&path, error))?;
            Ok(Bytes::from(bytes))
        }).await
    }

    async fn read_exact(&self, key: &ObjectKey, length: usize) -> Result<Bytes> {
        let segments = Arc::clone(&self.segments);
        self.io.read_sized(length as u64, self.root.clone(), key.clone(), move |root, key| {
            check_key(key)?;
            if let Some(member) = segments.open(key)? {
                if member.len() != length as u64 { return Err(wrong_size(key, length)); }
                return member.read(key);
            }
            let path = root.join(key.as_str());
            let mut file = open_object(&path, key)?;
            if file.metadata().map_err(|error| Error::io(&path, error))?.len() != length as u64 {
                return Err(wrong_size(key, length));
            }
            read_local_exact(&mut file, &path, key, length)
        }).await
    }

    async fn read_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<Bytes> {
        let segments = Arc::clone(&self.segments);
        let bytes = range.end.saturating_sub(range.start);
        self.io.read_sized(bytes, self.root.clone(), (key.clone(), range), move |root, (key, range)| {
            check_key(key)?;
            if let Some(member) = segments.open(key)? { return member.read_range(key, range.clone()); }
            read_local_range(&root.join(key.as_str()), key, range.clone())
        }).await
    }
}

#[async_trait]
impl rtdb_store::ObjectStore for LocalStore {

    async fn head(&self, key: &ObjectKey) -> Result<StoredObject> {
        let segments = Arc::clone(&self.segments);
        self.io.read(self.root.clone(), key.clone(), move |root, key| {
            check_key(key)?;
            if let Some(size) = segments.with_member(key, |member| Ok(member.len()))? { return Ok(StoredObject { key: key.clone(), size }); }
            let path = root.join(key.as_str());
            let size = fs::metadata(&path).map_err(|error| {
                if error.kind() == std::io::ErrorKind::NotFound { Error::MissingObject(key.to_string()) } else { Error::io(&path, error) }
            })?.len();
            Ok(StoredObject { key: key.clone(), size })
        }).await
    }

    /// A local disk has no cache to bypass, and the catalog digest is checked by the sealing layer above, which holds
    /// the read tiers: every whole read returns the stored bytes.
    async fn read_object(&self, key: &ObjectKey, read: ObjectRead<'_>) -> Result<Bytes> {
        match read {
            ObjectRead::Whole | ObjectRead::Sealed(_) | ObjectRead::Fresh => self.read_whole(key).await,
            ObjectRead::Expecting(sha256) => read_expecting(self, key, sha256).await,
            ObjectRead::FreshExact(length) => self.read_exact(key, length).await,
            ObjectRead::Range(range) => self.read_range(key, range).await,
        }
    }

    async fn get_tagged(&self, key: &ObjectKey) -> Result<Option<(Bytes, Tag)>> {
        match self.read_whole(key).await {
            Ok(bytes) => {
                let tag = Tag::content(&bytes);
                Ok(Some((bytes, tag)))
            }
            Err(Error::MissingObject(_)) => Ok(None),
            Err(error) => Err(error),
        }
    }

    async fn put_if(&self, key: &ObjectKey, bytes: Bytes, condition: Condition) -> Result<PutOutcome> {
        if let Some(staging) = WritingForkStaging::current().filter(|_| condition == Condition::AbsentOrIdentical) {
            let (digest, length) = (rtdb_store::sha256(&bytes), bytes.len() as u64);
            return self.publish_fork(staging, key, digest, length, |guard| self.publish_bytes(key, bytes, condition, Some(guard))).await;
        }
        self.publish_bytes(key, bytes, condition, None).await
    }

    async fn settle_fork_upload(&self, upload: &ForkUpload) -> Result<UploadOutcome> {
        if upload.fence != UploadFence::Local {
            return Err(Error::Closed("The fork upload belongs to a different provider".into()));
        }
        // The producer holds this kernel lock from before admission through its no-clobber publication.
        // With admission closed, acquiring it excludes delayed local work even across a process crash.
        let guard = self.fork_upload_lock(upload.id).await?;
        let mut file = match self.local_file(&upload.key).await {
            Ok(Some(file)) => file,
            Ok(None) | Err(Error::MissingObject(_)) => return Ok(UploadOutcome::Abandoned),
            Err(error) => return Err(error),
        }.into_reader();
        let path = self.path(&upload.key);
        let (expected, length) = (upload.digest, upload.length);
        self.io.run(move || {
            let _guard = guard;
            let (digest, measured) = rtdb_store::reader_sha256(&mut file, &path)?;
            Ok(if measured == length && digest == expected { UploadOutcome::Written } else { UploadOutcome::Abandoned })
        }).await
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<bool> {
        check_key(key)?;
        let (root, path, key, tag) = (self.root.clone(), self.path(key), key.clone(), tag.clone());
        let segments = self.segments.clone();
        let mapped = self.mapped.clone();
        let apple_sync = self.apple_sync;
        self.io.run(move || {
            let _lock = lock_tagged_objects(&root)?;
            let current = match segments.open(&key)? {
                Some(member) => Some(member.read(&key)?),
                None => read_tagged_file(&path, &key)?,
            };
            let Some(current) = current else { return Ok(true); };
            if Tag::content(&current) != tag { return Ok(false); }
            remove_object(&segments, &root, &key, &path, &mapped, apple_sync)?;
            Ok(true)
        }).await
    }

    async fn put_file(&self, key: &ObjectKey, source: &Path) -> Result<()> {
        let admission = self.io.admit_read(self.root.clone(), source.to_path_buf())?;
        let file = File::open(source).map_err(|error| Error::io(source, error))?;
        let length = file.metadata().map_err(|error| Error::io(source, error))?.len();
        let mut input = AdmittedFile { file, _admission: admission };
        if let Some(staging) = WritingForkStaging::current() {
            let source = source.to_owned();
            let (digest, measured, file) = self.io.run(move || {
                let (digest, measured) = rtdb_store::reader_sha256(&mut input.file, &source)?;
                input.file.rewind().map_err(|error| Error::io(&source, error))?;
                Ok((digest, measured, input))
            }).await?;
            if length != measured { return Err(Error::Task(format!("The staged source for {key} changed size"))); }
            let input = AdmittedFile { file: file.file.take(length), _admission: file._admission };
            return self.publish_fork(staging, key, digest, length, |guard| self.publish_file(key, input, Some(guard))).await;
        }
        let input = AdmittedFile { file: input.file.take(length), _admission: input._admission };
        self.publish_file(key, input, None).await
    }

    async fn copy(&self, source: &ObjectKey, destination: &ObjectKey) -> Result<()> {
        self.copy_to(source, self, destination).await
    }

    async fn list(&self, directory: Option<&ObjectKey>) -> Result<Vec<StoredObject>> {
        let segments = Arc::clone(&self.segments);
        if let Some(directory) = directory { check_key(directory)?; }
        self.io.read(self.root.clone(), directory.cloned(), move |root, directory| {
            fn visit(root: &Path, path: &Path, result: &mut Vec<StoredObject>) -> Result<()> {
                let metadata = match fs::symlink_metadata(path) {
                    Ok(metadata) => metadata,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
                    Err(error) => return Err(Error::io(path, error)),
                };
                if metadata.is_symlink() {
                    return Err(Error::InvalidKey(path.display().to_string()));
                }
                if metadata.is_file() {
                    let relative = path.strip_prefix(root).map_err(|_| Error::InvalidKey(path.display().to_string()))?;
                    let key = ObjectKey::new(relative.to_str().ok_or_else(|| Error::InvalidKey(relative.display().to_string()))?)?;
                    result.push(StoredObject { key, size: metadata.len() });
                } else if metadata.is_dir() {
                    for entry in fs::read_dir(path).map_err(|error| Error::io(path, error))? {
                        let entry = entry.map_err(|error| Error::io(path, error))?;
                        let segments = path == root && entry.file_name() == crate::segments::SEGMENT_DIRECTORY;
                        if entry.file_name() != ".tmp" && !segments { visit(root, &entry.path(), result)?; }
                    }
                }
                Ok(())
            }
            let start = directory.as_ref().map_or_else(|| root.clone(), |key| root.join(key.as_str()));
            let mut result = Vec::new();
            visit(root, &start, &mut result)?;
            for (key, size) in segments.list(directory.as_ref())? {
                result.push(StoredObject { key, size });
            }
            result.sort_by(|a, b| a.key.cmp(&b.key));
            Ok(result)
        }).await
    }

    async fn delete(&self, key: &ObjectKey) -> Result<()> {
        self.remove_in_region(key.clone(), || ()).await
    }
}

#[async_trait]
impl ObjectStore for LocalStore {
    async fn put_unit(&self, name: &UnitName, _form: ObjectForm, bytes: Bytes) -> Result<StoredUnit> { rtdb_unit_store::raw_unit::put(self, name, bytes).await }
    async fn put_unit_file(&self, name: &UnitName, _form: ObjectForm, source: &Path) -> Result<StoredUnit> { rtdb_unit_store::raw_unit::put_file(self, name, source).await }


}

#[async_trait::async_trait]
impl rtdb_unit_store::search_staging::SearchStageOwner for LocalStore {
    async fn admit_staging(&self) -> rtdb_value::error::Result<()> {
        let ledger = self.catalog.clone().ok_or_else(|| {
            rtdb_value::error::Anomaly::unsupported("rtdb.storage/search-staging-unsupported", "The local store has no catalog ledger")
        })?;
        self.io.read(ledger, (), |ledger, _| ledger.search_attachment().map(drop)).await?;
        Ok(())
    }
}

#[async_trait::async_trait]
impl rtdb_unit_store::catalog_authority::CatalogAuthority for LocalStore {
    async fn advance_catalog_floor(
        &self,
        installed: rtdb_budget::position::CatalogCut,
    ) -> rtdb_value::error::Result<bool> {
        let Some(ledger) = self.catalog.clone() else {
            return Ok(true);
        };
        self.io
            .read(ledger, installed, |ledger, &cut| {
                Ok(ledger
                    .close_admission(cut, &[None])
                    .map(|admitted| admitted[0]))
            })
            .await?
    }
}

#[async_trait::async_trait]
impl ReservedReads for LocalStore {
    /// A local object is never rewritten under its key, and an open file outlives a delete, so the file is the object for as long as it is held.
    async fn local_file(&self, key: &ObjectKey) -> Result<Option<LocalFile>> {
        let segments = Arc::clone(&self.segments);
        self.io.read(self.root.clone(), key.clone(), move |root, key| {
            check_key(key)?;
            if let Some(member) = segments.open(key)? {
                // SAFETY: segment members are windows of an immutable publication.
                return Ok(Some(unsafe { LocalFile::from_immutable(member.file, member.window) }));
            }
            open_local_file(&root.join(key.as_str()), key).map(Some)
        }).await
    }

    async fn forget(&self, key: &ObjectKey) -> Result<()> {
        check_key(key)?;
        if self.segments.holds(key)? { return Ok(()); }
        let evicted = self.mapped.lock().evict(&self.path(key));
        drop(evicted);
        Ok(())
    }
    // An opened immutable inode survives unlink. An unopened one retries the new replay base.
    fn permits_shared_read_cache(&self) -> bool { true }
    async fn get_reserved_range(&self, key: &ObjectKey, range: Range<u64>, reservation: ReadReservation) -> Result<RetainedBytes> {
        reservation.check_range(&range)?;
        let segments = Arc::clone(&self.segments);
        let bytes = range.end - range.start;
        self.io.read_sized(bytes, self.root.clone(), (key.clone(), range), move |root, (key, range)| {
            check_key(key)?;
            if let Some(member) = segments.open(key)? { return reservation.finish(member.read_range(key, range.clone())?); }
            reservation.finish(read_local_range(&root.join(key.as_str()), key, range.clone())?)
        }).await
    }
    async fn get_reserved_scan_range(&self, key: &ObjectKey, range: Range<u64>, reservation: ReadReservation) -> Result<RetainedBytes> {
        reservation.check_range(&range)?;
        let mapped = Arc::clone(&self.mapped);
        let clock = self.clock;
        let segments = Arc::clone(&self.segments);
        self.io.read(self.root.clone(), (key.clone(), range), move |root, (key, range)| {
            check_key(key)?;
            let member = segments.with_member(key, |member| {
                let within = checked_range(key, range.clone(), member.len())?;
                let (map, _) = mapped_object(&mapped, &member.segment.path, key, clock)?;
                let start = member.entry.offset as usize;
                Ok((map, start + within.start..start + within.end))
            })?;
            let (map, range) = match member {
                Some(mapped) => mapped,
                None => {
                    let (map, length) = mapped_object(&mapped, &root.join(key.as_str()), key, clock)?;
                    (map, checked_range(key, range.clone(), length)?)
                }
            };
            match map {
                Some(map) if !range.is_empty() => reservation.finish(Bytes::from_owner(MappedSlice { map, range })),
                _ => reservation.finish(Bytes::new()),
            }
        }).await
    }
}

#[async_trait]
impl rtdb_unit_store::retirement::Retirement for LocalStore {
    fn ledger(&self) -> rtdb_value::error::Result<Ledger> {
        Ok(Ledger::local(self.root(), Arc::clone(&self.io)))
    }
    async fn delete_versions(&self, key: &ObjectKey, observer: rtdb_unit_store::retirement::DeletionObserver) -> Result<DeleteOutcome> {
        self.remove_in_region(key.clone(), move || {
            observer(DeleteOutcome::Deleted);
            DeleteOutcome::Deleted
        }).await
    }
}

/// Removes an object, whether a segment member or a file of its own.
fn remove_object(segments: &crate::segments::Segments, root: &Path, key: &ObjectKey, path: &Path,
    mapped: &parking_lot::Mutex<MappedObjects>, apple_sync: AppleSync) -> Result<()> {
    let scratch = root.join(".tmp");
    if segments.remove(key, &scratch, apple_sync, |segment| remove_local_object(root, segment, mapped, apple_sync))? { return Ok(()); }
    remove_local_object(root, path, mapped, apple_sync)
}

/// Refuses a key inside the segment directory, which names segment files rather than objects.
fn check_key(key: &ObjectKey) -> Result<()> {
    if crate::segments::reserved(key) { return Err(Error::InvalidKey(key.to_string())); }
    Ok(())
}

/// An immutable write to a segment member's key succeeds only with the member's own bytes.
fn same_member_bytes(member: &crate::segments::OpenedMember, key: &ObjectKey, bytes: &[u8]) -> Result<()> {
    if member.len() != bytes.len() as u64 || !member.same_as(&mut &bytes[..])? { return Err(Error::ConflictingObject(key.to_string())); }
    Ok(())
}

fn remove_local_object(root: &Path, path: &Path, mapped: &parking_lot::Mutex<MappedObjects>, apple_sync: AppleSync) -> Result<()> {
    // A mapping keeps a removed file's space allocated, so it goes with the file;
    // the second eviction catches a read that mapped the file again before the unlink.
    let evicted = mapped.lock().evict(path);
    drop(evicted);
    let removed = fs::remove_file(path);
    let evicted = mapped.lock().evict(path);
    drop(evicted);
    match removed {
        Ok(()) => (),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
        Err(error) => return Err(Error::io(path, error)),
    }
    // A retry can observe an unlink whose parent was not flushed.
    // If a containing directory is also absent, confirm its removal.
    let mut parent = path.parent().ok_or_else(|| Error::InvalidKey(path.display().to_string()))?;
    loop {
        match rtdb_unit_store::sync_directory(parent, apple_sync) {
            Ok(()) => return Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound && parent != root => {
                parent = parent.parent().ok_or_else(|| Error::InvalidKey(path.display().to_string()))?;
            }
            Err(error) => return Err(Error::io(parent, error)),
        }
    }
}

#[cfg(test)]
mod mapping_tests {
    use rtdb_store::ObjectStore as _;
    use super::*;

    #[test]
    fn no_object_key_names_the_key_home_so_no_replica_peer_or_disk_cache_can_route_one() {
        for key in ["keys", "keys/d/lineage/00", "keys/cell/db/00000000000000000000000000000001/seg/00000000000000000000000000000001"] {
            assert!(matches!(ObjectKey::new(key), Err(Error::InvalidKey(_))), "{key}");
        }
        assert!(ObjectKey::new("tables/keys/data").is_ok(), "only the top-level directory is the key home's");
    }

    #[tokio::test]
    async fn a_claim_loses_to_the_same_bytes_where_a_publication_retries_over_them() {
        let location = tempfile::tempdir().unwrap();
        let local = LocalStore::open(location.path(), &rtdb_testkit::TestHostClock).unwrap();
        let memory = MemoryStore::default();
        for store in [&local as &dyn ObjectStore, &memory] {
            let key = ObjectKey::new("tables/t/data/claimed.arrow").unwrap();
            store.put_if(&key, Bytes::from_static(b"one"), Condition::Absent).await.unwrap();
            assert!(matches!(store.put_if(&key, Bytes::from_static(b"one"), Condition::Absent).await, Ok(PutOutcome::Conflict)));
            store.put_if(&key, Bytes::from_static(b"one"), Condition::AbsentOrIdentical).await.unwrap();
            assert!(matches!(store.put_if(&key, Bytes::from_static(b"two"), Condition::AbsentOrIdentical).await, Ok(PutOutcome::Conflict)));
            assert_eq!(store.read_object(&key, ObjectRead::Whole).await.unwrap().as_ref(), b"one");
        }
        local.close_and_wait().await;
    }

    #[tokio::test]
    async fn a_tagged_replacement_has_one_winner_across_filesystem_openings() {
        let directory = tempfile::tempdir().unwrap();
        let a = LocalStore::open(directory.path(), &rtdb_testkit::TestHostClock).unwrap();
        let b = LocalStore::open(directory.path(), &rtdb_testkit::TestHostClock).unwrap();
        let key = ObjectKey::new("route/c/orders").unwrap();
        let original = Bytes::from_static(b"first");
        assert!(a.get_tagged(&key).await.unwrap().is_none());
        let tag = a.put_if(&key, original.clone(), Condition::Absent).await.unwrap().applied().unwrap();
        assert_eq!(b.get_tagged(&key).await.unwrap(), Some((original, tag.clone())));
        let (left, right) = tokio::join!(
            a.put_if(&key, Bytes::from_static(b"left"), Condition::Matches(tag.clone())),
            b.put_if(&key, Bytes::from_static(b"right"), Condition::Matches(tag.clone())),
        );
        assert!(matches!((left.unwrap(), right.unwrap()),
            (PutOutcome::Applied(_), PutOutcome::Conflict) | (PutOutcome::Conflict, PutOutcome::Applied(_))));
        assert!(!b.delete_tagged(&key, &tag).await.unwrap());
        let (_, current) = a.get_tagged(&key).await.unwrap().unwrap();
        assert!(b.delete_tagged(&key, &current).await.unwrap());
        assert!(a.get_tagged(&key).await.unwrap().is_none());
        a.close_and_wait().await;
        b.close_and_wait().await;
    }

    #[tokio::test]
    async fn local_stores_carry_independent_apple_sync_policies() {
        let first_dir = tempfile::tempdir().unwrap();
        let second_dir = tempfile::tempdir().unwrap();
        let full = LocalStore::open(first_dir.path(), &rtdb_testkit::TestHostClock).unwrap();
        let fsync = LocalStore::open(second_dir.path(), &rtdb_testkit::TestHostClock).unwrap().with_apple_sync(AppleSync::Fsync);
        assert_eq!(full.apple_sync(), AppleSync::Full);
        assert_eq!(fsync.apple_sync(), AppleSync::Fsync);
        let key = ObjectKey::new("tables/t/data/entry.arrow").unwrap();
        full.put(&key, Bytes::from_static(b"full")).await.unwrap();
        fsync.put(&key, Bytes::from_static(b"fsync")).await.unwrap();
        assert_eq!(full.read_object(&key, ObjectRead::Whole).await.unwrap().as_ref(), b"full");
        assert_eq!(fsync.read_object(&key, ObjectRead::Whole).await.unwrap().as_ref(), b"fsync");
        full.close_and_wait().await;
        fsync.close_and_wait().await;
    }

    #[tokio::test]
    async fn a_local_file_reads_and_seeks_relative_to_its_object() {
        let location = tempfile::tempdir().unwrap();
        let store = LocalStore::open(location.path(), &rtdb_testkit::TestHostClock).unwrap();
        let key = ObjectKey::new("tables/t/data/entry.arrow").unwrap();
        store.put(&key, Bytes::from_static(b"0123456789")).await.unwrap();
        let local = store.local_file(&key).await.unwrap().unwrap();
        assert_eq!(local.len(), 10);
        assert_eq!(&local.map().unwrap()[..], b"0123456789");
        let mut reader = local.into_reader();
        assert_eq!(reader.seek(SeekFrom::End(-3)).unwrap(), 7);
        let mut tail = Vec::new();
        reader.read_to_end(&mut tail).unwrap();
        assert_eq!(tail, b"789");
        assert_eq!(reader.seek(SeekFrom::Current(-10)).unwrap(), 0);
        assert!(reader.seek(SeekFrom::Current(-1)).is_err());
        store.close_and_wait().await;
    }

    fn members(entries: &[(&str, &'static [u8])]) -> BTreeMap<String, Bytes> {
        entries.iter().map(|(key, bytes)| (key.to_string(), Bytes::from_static(bytes))).collect()
    }

    #[tokio::test]
    async fn segment_members_read_like_objects_of_their_own() {
        let location = tempfile::tempdir().unwrap();
        let store = LocalStore::open(location.path(), &rtdb_testkit::TestHostClock).unwrap();
        let loose = ObjectKey::new("tables/t/data/loose.arrow").unwrap();
        store.put(&loose, Bytes::from_static(b"loose")).await.unwrap();
        store.install_segment(members(&[("tables/t/data/l00-b01.arrow", b"0123456789"), ("blocks/b01.binpb", b"root")])).await.unwrap();
        let data = ObjectKey::new("tables/t/data/l00-b01.arrow").unwrap();
        let root = ObjectKey::new("blocks/b01.binpb").unwrap();

        assert_eq!(store.head(&data).await.unwrap().size, 10);
        assert_eq!(store.read_object(&root, ObjectRead::Whole).await.unwrap().as_ref(), b"root");
        assert_eq!(store.read_object(&data, ObjectRead::FreshExact(10)).await.unwrap().as_ref(), b"0123456789");
        assert!(store.read_object(&data, ObjectRead::FreshExact(9)).await.is_err());
        assert_eq!(store.read_object(&data, ObjectRead::Range(2..5)).await.unwrap().as_ref(), b"234");
        assert!(matches!(store.read_object(&data, ObjectRead::Range(8..11)).await, Err(Error::InvalidRange { .. })));
        let scanned = store.get_reserved_scan_range(&data, 7..10, ReadReservation::new(3, ())).await.unwrap();
        assert_eq!(scanned.as_slice(), b"789");
        let mut tail = Vec::new();
        let mut reader = store.local_file(&data).await.unwrap().unwrap().into_reader();
        reader.seek(SeekFrom::End(-4)).unwrap();
        reader.read_to_end(&mut tail).unwrap();
        assert_eq!(tail, b"6789");
        let checkpoint = store.read_checkpoint(move |reader| {
            Ok(reader.read(&root, &rtdb_budget::memory::MemoryBudget::new(1 << 10))?.as_slice().to_vec())
        }).await.unwrap();
        assert_eq!(checkpoint, b"root");

        let listed: Vec<_> = store.list(None).await.unwrap().into_iter().map(|object| (object.key.to_string(), object.size)).collect();
        assert_eq!(listed, vec![
            ("blocks/b01.binpb".to_owned(), 4),
            ("tables/t/data/l00-b01.arrow".to_owned(), 10),
            ("tables/t/data/loose.arrow".to_owned(), 5),
        ]);
        let tables = store.list(Some(&ObjectKey::new("tables/t").unwrap())).await.unwrap();
        assert_eq!(tables.len(), 2, "a listing under a directory takes only that directory's members");
        store.close_and_wait().await;
    }

    #[tokio::test]
    async fn a_segment_member_keeps_its_bytes_against_later_writes() {
        let location = tempfile::tempdir().unwrap();
        let store = LocalStore::open(location.path(), &rtdb_testkit::TestHostClock).unwrap();
        store.install_segment(members(&[("blocks/b01.binpb", b"root")])).await.unwrap();
        let root = ObjectKey::new("blocks/b01.binpb").unwrap();
        store.put(&root, Bytes::from_static(b"root")).await.unwrap();
        assert!(matches!(store.put(&root, Bytes::from_static(b"other")).await, Err(Error::ConflictingObject(_))));
        assert!(matches!(store.put(&ObjectKey::new("~segments/b02.seg").unwrap(), Bytes::from_static(b"x")).await, Err(Error::InvalidKey(_))));
        assert!(matches!(store.install_segment(members(&[("blocks/b01.binpb", b"other")])).await, Err(Error::ConflictingObject(_))));
        let loose = ObjectKey::new("blocks/b03.binpb").unwrap();
        store.put(&loose, Bytes::from_static(b"loose")).await.unwrap();
        assert!(matches!(store.install_segment(members(&[("blocks/b03.binpb", b"other")])).await, Err(Error::ConflictingObject(_))));
        assert_eq!(store.read_object(&root, ObjectRead::Whole).await.unwrap().as_ref(), b"root");

        let copy = tempfile::tempdir().unwrap();
        let destination = LocalStore::open(copy.path(), &rtdb_testkit::TestHostClock).unwrap();
        store.copy_to(&root, &destination, &root).await.unwrap();
        assert_eq!(destination.read_object(&root, ObjectRead::Whole).await.unwrap().as_ref(), b"root");
        store.close_and_wait().await;
        destination.close_and_wait().await;
    }

    fn segment_files(root: &Path) -> Vec<PathBuf> {
        let mut files: Vec<_> = fs::read_dir(root.join("~segments")).map(|entries| entries.map(|entry| entry.unwrap().path())
            .filter(|path| path.extension().is_some_and(|extension| extension == "seg")).collect()).unwrap_or_default();
        files.sort();
        files
    }

    #[tokio::test]
    async fn a_deleted_member_leaves_the_disk_and_stays_deleted() {
        let location = tempfile::tempdir().unwrap();
        let (data, root) = (ObjectKey::new("tables/t/data/l00-b01.arrow").unwrap(), ObjectKey::new("blocks/b01.binpb").unwrap());
        {
            let store = LocalStore::open(location.path(), &rtdb_testkit::TestHostClock).unwrap();
            store.install_segment(members(&[(data.as_str(), b"data-bytes"), (root.as_str(), b"erased-root-bytes")])).await.unwrap();
            drop(store.get_reserved_scan_range(&data, 0..4, ReadReservation::new(4, ())).await.unwrap());
            store.delete(&root).await.unwrap();
            assert!(matches!(store.read_object(&root, ObjectRead::Whole).await, Err(Error::MissingObject(_))));
            assert_eq!(store.read_object(&data, ObjectRead::Whole).await.unwrap().as_ref(), b"data-bytes");
            store.close_and_wait().await;
        }
        let files = segment_files(location.path());
        assert_eq!(files.len(), 1, "the rewrite replaces its segment");
        assert!(files[0].to_str().unwrap().ends_with("-0000000000000001.seg"));
        let on_disk = fs::read(&files[0]).unwrap();
        assert!(!on_disk.windows(17).any(|window| window == b"erased-root-bytes"), "a deleted member's bytes leave the disk");

        let store = LocalStore::open(location.path(), &rtdb_testkit::TestHostClock).unwrap();
        assert!(matches!(store.head(&root).await, Err(Error::MissingObject(_))), "a deleted member stays deleted after a restart");
        assert_eq!(store.read_object(&data, ObjectRead::Whole).await.unwrap().as_ref(), b"data-bytes");
        store.delete(&data).await.unwrap();
        assert!(segment_files(location.path()).is_empty(), "the last member's removal deletes the segment");
        assert!(store.mapped.lock().entries.is_empty(), "removed segments release their mappings");
        assert!(store.list(None).await.unwrap().is_empty());
        store.close_and_wait().await;
    }

    fn write_segment(root: &Path, name: &str, objects: &[(&str, &'static [u8])]) {
        let directory = root.join("~segments");
        fs::create_dir_all(&directory).unwrap();
        let (encoded, _) = rtdb_unit_store::pack::encode_pack(&members(objects), Vec::new(), 0);
        fs::write(directory.join(name), encoded).unwrap();
    }

    #[tokio::test]
    async fn a_restart_keeps_one_writer_for_each_key_and_drops_superseded_segments() {
        let location = tempfile::tempdir().unwrap();
        let root = location.path();
        write_segment(root, "aaaa-0000000000000000.seg", &[("blocks/b01.binpb", b"root"), ("blocks/b02.binpb", b"two")]);
        write_segment(root, "bbbb-0000000000000000.seg", &[("blocks/b01.binpb", b"root"), ("blocks/b04.binpb", b"four")]);
        write_segment(root, "cccc-0000000000000000.seg", &[("blocks/b03.binpb", b"stale")]);
        write_segment(root, "cccc-0000000000000001.seg", &[("blocks/b03.binpb", b"three")]);
        write_segment(root, "dddd-0000000000000000.seg", &[("blocks/b02.binpb", b"two")]);
        let store = LocalStore::open(root, &rtdb_testkit::TestHostClock).unwrap();
        assert_eq!(store.read_object(&ObjectKey::new("blocks/b03.binpb").unwrap(), ObjectRead::Whole).await.unwrap().as_ref(), b"three");
        assert_eq!(store.list(None).await.unwrap().len(), 4);
        let names: Vec<_> = segment_files(root).iter().map(|path| path.file_name().unwrap().to_str().unwrap().to_owned()).collect();
        assert_eq!(names, vec!["aaaa-0000000000000000.seg", "bbbb-0000000000000001.seg", "cccc-0000000000000001.seg"],
            "a segment sharing keys is rewritten without them or removed, and an earlier generation is removed");
        store.delete(&ObjectKey::new("blocks/b01.binpb").unwrap()).await.unwrap();
        assert_eq!(store.read_object(&ObjectKey::new("blocks/b04.binpb").unwrap(), ObjectRead::Whole).await.unwrap().as_ref(), b"four");
        store.close_and_wait().await;
        drop(store);
        let reopened = LocalStore::open(root, &rtdb_testkit::TestHostClock).unwrap();
        assert!(matches!(reopened.head(&ObjectKey::new("blocks/b01.binpb").unwrap()).await, Err(Error::MissingObject(_))),
            "a deleted key has no second copy to come back from");
        reopened.close_and_wait().await;
    }

    #[tokio::test]
    async fn segments_holding_different_bytes_for_one_key_are_refused() {
        let location = tempfile::tempdir().unwrap();
        write_segment(location.path(), "aaaa-0000000000000000.seg", &[("blocks/b01.binpb", b"root")]);
        write_segment(location.path(), "bbbb-0000000000000000.seg", &[("blocks/b01.binpb", b"other")]);
        let store = LocalStore::open(location.path(), &rtdb_testkit::TestHostClock).unwrap();
        assert!(matches!(store.read_object(&ObjectKey::new("blocks/b01.binpb").unwrap(), ObjectRead::Whole).await, Err(Error::Task(_))));
        assert_eq!(segment_files(location.path()).len(), 2, "nothing is removed when the copies disagree");
        store.close_and_wait().await;
    }

    #[tokio::test]
    async fn a_rewrite_replaces_a_generation_that_failed_before_registration() {
        let location = tempfile::tempdir().unwrap();
        write_segment(location.path(), "aaaa-0000000000000000.seg", &[("blocks/b01.binpb", b"root"), ("blocks/b02.binpb", b"two")]);
        fs::write(location.path().join("~segments/aaaa-0000000000000001.seg"), b"torn").unwrap();
        let store = LocalStore::open(location.path(), &rtdb_testkit::TestHostClock).unwrap();
        store.delete(&ObjectKey::new("blocks/b01.binpb").unwrap()).await.unwrap();
        assert_eq!(store.read_object(&ObjectKey::new("blocks/b02.binpb").unwrap(), ObjectRead::Whole).await.unwrap().as_ref(), b"two");
        store.close_and_wait().await;
    }

    #[tokio::test]
    async fn segment_files_are_not_objects() {
        let location = tempfile::tempdir().unwrap();
        let store = LocalStore::open(location.path(), &rtdb_testkit::TestHostClock).unwrap();
        store.install_segment(members(&[("blocks/b01.binpb", b"root")])).await.unwrap();
        let file = ObjectKey::new(format!("~segments/{}", segment_files(location.path())[0].file_name().unwrap().to_str().unwrap())).unwrap();
        assert!(matches!(store.read_object(&file, ObjectRead::Whole).await, Err(Error::InvalidKey(_))));
        assert!(matches!(store.head(&file).await, Err(Error::InvalidKey(_))));
        assert!(matches!(store.delete(&file).await, Err(Error::InvalidKey(_))));
        assert!(matches!(store.list(Some(&ObjectKey::new("~segments").unwrap())).await, Err(Error::InvalidKey(_))));
        let nested = ObjectKey::new("tables/t/~segments/kept.arrow").unwrap();
        store.put(&nested, Bytes::from_static(b"nested")).await.unwrap();
        assert_eq!(store.list(Some(&ObjectKey::new("tables").unwrap())).await.unwrap().len(), 1, "only the root's segment directory is hidden");
        store.close_and_wait().await;
    }

    #[tokio::test]
    async fn a_segment_that_does_not_decode_holds_no_members() {
        let location = tempfile::tempdir().unwrap();
        fs::create_dir_all(location.path().join("~segments")).unwrap();
        let (encoded, _) = rtdb_unit_store::pack::encode_pack(&members(&[("blocks/b01.binpb", b"root")]), Vec::new(), 0);
        fs::write(location.path().join("~segments/b01-0000000000000000.seg"), &encoded[..encoded.len() - 3]).unwrap();
        let store = LocalStore::open(location.path(), &rtdb_testkit::TestHostClock).unwrap();
        assert!(matches!(store.read_object(&ObjectKey::new("blocks/b01.binpb").unwrap(), ObjectRead::Whole).await, Err(Error::MissingObject(_))));
        assert!(store.list(None).await.unwrap().is_empty());
        store.close_and_wait().await;
    }

    #[tokio::test]
    async fn removing_an_object_releases_its_mapping() {
        let location = tempfile::tempdir().unwrap();
        let store = Arc::new(LocalStore::open(location.path(), &rtdb_testkit::TestHostClock).unwrap());
        let pool = rtdb_unit_store::cache::BufferPool::new(store.clone(), 1 << 20, &rtdb_testkit::TestHostClock);
        let (kept, removed) = (ObjectKey::new("tables/t/data/kept.arrow").unwrap(), ObjectKey::new("tables/t/data/removed.arrow").unwrap());
        for key in [&kept, &removed] {
            store.put(key, Bytes::from_static(b"page bytes")).await.unwrap();
            drop(pool.get_scan_range(key, 0..4).await.unwrap());
        }
        assert_eq!(store.mapped.lock().entries.len(), 2);
        store.delete(&removed).await.unwrap();
        assert!(store.mapped.lock().entries.keys().all(|path| path.ends_with("kept.arrow")));
        let sibling = LocalStore::open(location.path(), &rtdb_testkit::TestHostClock).unwrap();
        sibling.delete(&kept).await.unwrap();
        assert!(store.mapped.lock().entries.is_empty(), "a store on the same root releases the mapping");
    }

    async fn memory_store_with_ten_bytes() -> (MemoryStore, ObjectKey) {
        let store = MemoryStore::default();
        let key = ObjectKey::new("object").unwrap();
        store.put(&key, Bytes::from_static(b"0123456789")).await.unwrap();
        (store, key)
    }

    #[tokio::test]
    async fn a_memory_store_serves_cached_and_fresh_reads_from_its_one_copy() {
        let (store, key) = memory_store_with_ten_bytes().await;
        assert_eq!(store.read_object(&key, ObjectRead::Whole).await.unwrap().as_ref(), b"0123456789");
        assert_eq!(store.read_object(&key, ObjectRead::Fresh).await.unwrap().as_ref(), b"0123456789");
        assert_eq!(store.read_object(&key, ObjectRead::FreshExact(10)).await.unwrap().as_ref(), b"0123456789");
        assert!(matches!(store.read_object(&key, ObjectRead::FreshExact(9)).await, Err(Error::ImmutableLength { .. })));
        assert!(matches!(store.read_object(&ObjectKey::new("absent").unwrap(), ObjectRead::Fresh).await, Err(Error::MissingObject(_))));
    }

    #[tokio::test]
    async fn a_memory_store_ranged_read_returns_exactly_its_range() {
        let (store, key) = memory_store_with_ten_bytes().await;
        assert_eq!(store.read_object(&key, ObjectRead::Range(2..5)).await.unwrap().as_ref(), b"234");
        assert!(store.read_object(&key, ObjectRead::Range(10..10)).await.unwrap().is_empty());
        assert!(matches!(store.read_object(&key, ObjectRead::Range(8..11)).await, Err(Error::InvalidRange { .. })));
    }

    #[tokio::test]
    async fn a_memory_store_observed_read_returns_its_bytes_and_no_version() {
        let (store, key) = memory_store_with_ten_bytes().await;
        let exact = store.observe_object(&key, ObservedRead::Exact(10)).await.unwrap();
        assert_eq!((exact.value.as_ref(), exact.version), (&b"0123456789"[..], None));
        let range = store.observe_object(&key, ObservedRead::Range(2..5)).await.unwrap();
        assert_eq!((range.value.as_ref(), range.version), (&b"234"[..], None));
        assert!(matches!(store.observe_object(&key, ObservedRead::Exact(9)).await, Err(Error::ImmutableLength { .. })));
    }

    #[tokio::test]
    async fn a_memory_store_digest_read_refuses_bytes_that_do_not_match() {
        let (store, key) = memory_store_with_ten_bytes().await;
        assert_eq!(store.read_object(&key, ObjectRead::Expecting(&sha256(b"0123456789"))).await.unwrap().as_ref(), b"0123456789");
        assert!(matches!(store.read_object(&key, ObjectRead::Expecting(&[0; 32])).await, Err(Error::CorruptUnit { .. })));
        let sealed = ExpectedObject { sha256: [0; 32], length: None };
        assert_eq!(store.read_object(&key, ObjectRead::Sealed(&sealed)).await.unwrap().as_ref(), b"0123456789", "a provider leaves the sealed digest to the sealing layer");
    }
}

#[cfg(test)]
mod provider_lanes {
    use super::*;

    #[tokio::test]
    async fn separate_provider_regions_for_one_deployment_share_its_request_limit() {
        use rtdb_unit_store::IoLane;
        use std::{future::{Future as _, poll_fn}, task::Poll};

        let lane = IoLane::cell();
        let owner = IoRegion::new();
        let first = owner.child_in_deployment_lane(lane.clone(), Arc::from("first"));
        let standby = owner.child_in_deployment_lane(lane.clone(), Arc::from("first"));
        let peer = owner.child_in_deployment_lane(lane, Arc::from("second"));
        let mut active = Vec::new();
        for region in [&first, &standby] {
            for _ in 0..4 {
                active.push(region.admit_scheduled(1).await.unwrap());
            }
        }
        let child = first.child();
        let mut waiting = Box::pin(child.admit_scheduled(1));
        assert!(poll_fn(|cx| Poll::Ready(waiting.as_mut().poll(cx).is_pending())).await);
        let directory = tempfile::tempdir().unwrap();
        let store = LocalStore::open_in(directory.path(), peer, &rtdb_testkit::TestHostClock).unwrap();
        let key = ObjectKey::new("peer-object").unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let bytes = bytes::Bytes::from_static(b"peer data");
            store.put(&key, bytes.clone()).await.unwrap();
            assert_eq!(store.read_object(&key, ObjectRead::Whole).await.unwrap(), bytes);
        }).await.unwrap();
        assert!(poll_fn(|cx| Poll::Ready(waiting.as_mut().poll(cx).is_pending())).await);
        drop(active.pop());
        drop(waiting.await.unwrap());
        drop(active);
        owner.close_and_wait().await;
    }
}
