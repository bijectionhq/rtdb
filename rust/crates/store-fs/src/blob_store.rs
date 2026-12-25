//! Local filesystem byte provider leaf implementing `rtdb-blob`'s required-only contract (Pass L §3.1).
//!
//! Opened once from [`FsConfig`], [`IoRegion`], and [`StorageRoot`]: probes directory existence and
//! full-sync durability (`F_FULLFSYNC` on Apple), sweeps uncommitted `.stage/` files, mints an exact
//! [`NamespaceId`] from the canonicalized root, and returns disjoint-prefix handles with
//! [`Locality::LocalFiles`].

use std::{
    fs::{self, File},
    io::{Read, Seek, SeekFrom, Write},
    ops::Range,
    path::{Path, PathBuf},
    sync::{Arc, Weak},
    time::Duration,
};

use async_trait::async_trait;
use bytes::Bytes;
use logkeeper_durable::{Disk, Media, Synced, Written};
use parking_lot::Mutex;
use rtdb_blob::{
    AbortOutcome, BlobMeta, BlobRetirement, BlobStore, ChildCursor, ChildPage, ChildRequest,
    ChildTail, CreateOutcome, DeleteOutcome, EraseOutcome, ExpectedObject, ForkCancellation,
    ForkReply, ForkUploadId, ForkUploadToken, Holds, IoRegion, ListContinuation, ListPage, LocalFile,
    LocalFiles, Locality, NamespaceId, ObjectKey, OpenedProvider, ProviderProfile, ReadContext,
    ReplaceOutcome, RetirementHandle, StageExpiry, StagePayload, StorageRoot, Tag, UploadToken,
    Versioning,
    error::{Error, Result},
    reader_sha256, sha256,
};
use rtdb_value::page::{Page, PageSize};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    durability::{AppleSync, Publication, probe_full_sync, sync_absence, sync_directory, sync_file, sync_publication_parents},
    object_metadata,
};

const STAGE_DIR: &str = ".stage";
/// The file under a storage root whose OS lock serializes every compare-and-set on that root.
const CAS_LOCK: &str = ".cas.lock";
/// The file under a storage root on which every open handle holds a shared OS lock for its lifetime.
const HOLDERS_LOCK: &str = ".holders.lock";

/// Configuration for the local filesystem byte provider leaf (Pass L §3.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FsConfig {
    pub root: PathBuf,
    #[serde(skip)]
    pub apple_sync: AppleSync,
}

impl FsConfig {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into(), apple_sync: AppleSync::Full }
    }

    pub fn with_apple_sync(mut self, apple_sync: AppleSync) -> Self {
        self.apple_sync = apple_sync;
        self
    }

    /// Single probing open for the filesystem provider (Pass L §3.1, invariant 18).
    /// Refuses a missing root directory or an unsupported `AppleSync::Full` medium rather than guessing.
    pub async fn open(
        &self,
        io: Arc<IoRegion>,
        storage_root: &StorageRoot,
    ) -> Result<OpenedProvider> {
        let (store, profile) = open_probed(self, io).await?;
        let leases = store.ephemeral();
        OpenedProvider::from_probed(profile, store, leases, storage_root)
    }

    /// Opens the retirement handle for pass D's collector over the same probed filesystem namespace.
    pub async fn open_retirement(
        &self,
        io: Arc<IoRegion>,
        storage_root: &StorageRoot,
    ) -> Result<RetirementHandle> {
        let store = open_store(self, io).await?;
        let root = store.root.clone();
        let apple_sync = store.apple_sync;
        store.io.run(&ReadContext::foreground(), move || probe_full_sync(&root, apple_sync)).await?;
        RetirementHandle::new(store, storage_root)
    }
}

/// Passive: one handle's hold on its storage root, owned by that handle (lane 14, wave-4 census S2).
/// The root, not the process, is what several handles share: a CLI and a node of one local deployment open the same
/// directory from two processes. So the hold is an OS file lock under the root, never a process-global map keyed by path.
/// Its compare-and-set lock serializes every check-then-publish on the root against every other handle, in this process
/// or another, through an OS lock on [`CAS_LOCK`]; the mutex orders this handle's own threads, which share one open file.
/// Its shared lock on [`HOLDERS_LOCK`] lasts as long as the handle, so the stage is swept only by a handle that opens
/// with no other holder anywhere, and never under another handle's in-flight staged upload or fork transfer.
struct RootLock {
    cas: Mutex<File>,
    _holder: File,
}

impl RootLock {
    /// Holds `root` without touching its stage.
    fn open(root: &Path) -> Result<Self> {
        let holder = lock_file(root, HOLDERS_LOCK)?;
        Self::held(root, holder)
    }

    /// Holds `root`, first sweeping its stage when no other handle, in any process, holds it.
    fn open_sweeping(root: &Path, apple_sync: AppleSync) -> Result<Self> {
        let holder = lock_file(root, HOLDERS_LOCK)?;
        match holder.try_lock() {
            Ok(()) => {
                let swept = sweep_stage_dir(root, apple_sync);
                holder.unlock().map_err(|error| Error::io(root, error))?;
                swept?;
            }
            Err(fs::TryLockError::WouldBlock) => {}
            Err(fs::TryLockError::Error(error)) => return Err(Error::io(root, error)),
        }
        Self::held(root, holder)
    }

    fn held(root: &Path, holder: File) -> Result<Self> {
        holder.lock_shared().map_err(|error| Error::io(root, error))?;
        Ok(Self { cas: Mutex::new(lock_file(root, CAS_LOCK)?), _holder: holder })
    }

    /// Excludes every other handle's compare-and-set on the root until the guard drops.
    fn lock(&self) -> Result<RootGuard<'_>> {
        let file = self.cas.lock();
        file.lock().map_err(|error| Error::io(CAS_LOCK, error))?;
        Ok(RootGuard(file))
    }
}

/// One compare-and-set's exclusion on its root.
struct RootGuard<'a>(parking_lot::MutexGuard<'a, File>);

impl Drop for RootGuard<'_> {
    fn drop(&mut self) {
        // An unlock that fails leaves the lock to the file's close when its handle drops.
        let _ = self.0.unlock();
    }
}

fn lock_file(root: &Path, name: &str) -> Result<File> {
    let path = root.join(name);
    fs::OpenOptions::new().read(true).write(true).create(true).truncate(false).open(&path)
        .map_err(|error| Error::io(&path, error))
}

/// Passive filesystem byte store implementing [`BlobStore`], [`BlobRetirement`], and [`LocalFiles`].
pub struct FsBlobStore {
    root: Arc<PathBuf>,
    namespace: NamespaceId,
    io: Arc<IoRegion>,
    apple_sync: AppleSync,
    cas_lock: Arc<RootLock>,
    custody: Custody,
}

/// What a handle's create promises once it returns.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Custody {
    /// A Settlement fact: the staged file and every parent directory up to the root are synced under the handle's
    /// [`AppleSync`] policy (`F_FULLFSYNC` by default) before the create is acknowledged.
    Durable,
    /// A Lease's holding (`rtdb_blob::LeaseSpace`): neither the staged file nor its directories are synced. A crash may lose
    /// or tear the record; its key is its content's address, so its reader refuses it rather than misreading it.
    Ephemeral,
}

/// A handle on `config`'s root that leaves its stage alone.
async fn open_store(config: &FsConfig, io: Arc<IoRegion>) -> Result<Arc<FsBlobStore>> {
    let root = canonical_root(config, &io).await?;
    let held = root.clone();
    let lock = io.run(&ReadContext::foreground(), move || RootLock::open(&held)).await?;
    Ok(FsBlobStore::held(config, io, root, lock))
}

impl FsBlobStore {
    fn held(config: &FsConfig, io: Arc<IoRegion>, root: PathBuf, lock: RootLock) -> Arc<Self> {
        let namespace = NamespaceId::from_probe(format!("fs:{}", root.display()));
        Arc::new(Self {
            root: Arc::new(root), namespace, io, apple_sync: config.apple_sync, cas_lock: Arc::new(lock),
            custody: Custody::Durable,
        })
    }

    /// The handle for ephemeral custody on this root: the same namespace, root lock and I/O region, creating without a
    /// barrier. Only [`FsConfig::open`] makes one, for the provider's lease space.
    fn ephemeral(&self) -> Arc<Self> {
        Arc::new(Self {
            root: Arc::clone(&self.root),
            namespace: self.namespace.clone(),
            io: Arc::clone(&self.io),
            apple_sync: self.apple_sync,
            cas_lock: Arc::clone(&self.cas_lock),
            custody: Custody::Ephemeral,
        })
    }
}

async fn canonical_root(config: &FsConfig, io: &IoRegion) -> Result<PathBuf> {
    let path = config.root.clone();
    let canonical = io.run(&ReadContext::foreground(), move || {
        match fs::metadata(&path) {
            Ok(meta) if meta.is_dir() => fs::canonicalize(&path).map_err(|error| Error::io(&path, error)),
            Ok(_) => Err(Error::probe_refused("store-fs", format!("storage root {} is not a directory", path.display()))),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound =>
                Err(Error::probe_refused("store-fs", format!("storage root {} does not exist", path.display()))),
            Err(error) => Err(Error::io(&path, error)),
        }
    }).await?;
    Ok(canonical)
}

async fn open_probed(
    config: &FsConfig,
    io: Arc<IoRegion>,
) -> Result<(Arc<FsBlobStore>, ProviderProfile)> {
    let root = canonical_root(config, &io).await?;
    let held = root.clone();
    let apple_sync = config.apple_sync;
    let (durability, lock) = io.run(&ReadContext::foreground(), move || {
        let durability = probe_full_sync(&held, apple_sync)?;
        let metadata_probe = tempfile::NamedTempFile::new_in(&held).map_err(|error| Error::io(&held, error))?;
        object_metadata::write(metadata_probe.as_file(), metadata_probe.path(), Uuid::new_v4(), [0; 32])?;
        Ok((durability, RootLock::open_sweeping(&held, apple_sync)?))
    }).await?;
    let store = FsBlobStore::held(config, io, root, lock);
    let namespace = store.namespace.clone();
    let profile = ProviderProfile {
        namespace,
        versioning: Versioning::Unversioned { observed: "local-filesystem".into() },
        holds: Holds::None { observed: "local-filesystem".into() },
        locality: Locality::LocalFiles(Arc::clone(&store) as Arc<dyn LocalFiles>),
        durability,
        stage_expiry: StageExpiry {
            observed: "swept-on-exclusive-open".into(),
            max_age: Duration::ZERO,
        },
    };
    Ok((store, profile))
}

fn sweep_stage_dir(root: &Path, apple_sync: AppleSync) -> Result<()> {
    let stage = root.join(STAGE_DIR);
    fs::create_dir_all(&stage).map_err(|error| Error::io(&stage, error))?;
    for entry in fs::read_dir(&stage).map_err(|error| Error::io(&stage, error))? {
        let entry = entry.map_err(|error| Error::io(&stage, error))?;
        let path = entry.path();
        if path.is_dir() {
            fs::remove_dir_all(&path).map_err(|error| Error::io(&path, error))?;
        } else {
            fs::remove_file(&path).map_err(|error| Error::io(&path, error))?;
        }
    }
    sync_directory(&stage, apple_sync).map_err(|error| Error::io(&stage, error))?;
    sync_directory(root, apple_sync).map_err(|error| Error::io(root, error))?;
    Ok(())
}

/// A synced object that waits for its name.
struct Staged<M: Media> {
    file: Synced<M>,
    digest: [u8; 32],
    size: u64,
    /// Removes the temporary name when it goes.
    _temporary: tempfile::TempPath,
}

/// Writes `payload` with its metadata and syncs it, for the name `live` on `media`.
fn prepare_stage<M: Media<File = File>>(
    media: M, live: &Path, root: &Path, generation: Uuid, payload: StagePayload,
) -> Result<Staged<M>> {
    let (staged, digest, size) = write_stage(root, generation, payload)?;
    let (file, temporary) = staged.into_parts();
    let file = Written::<M>::opened(media, &*temporary, live, file)
        .sync()
        .map_err(|error| Error::io(&*temporary, error))?;
    Ok(Staged { file, digest, size, _temporary: temporary })
}

/// The staged file of `payload` with its metadata, not yet synced.
fn write_stage(root: &Path, generation: Uuid, payload: StagePayload) -> Result<(tempfile::NamedTempFile, [u8; 32], u64)> {
    let directory = root.join(STAGE_DIR);
    let mut staged = tempfile::NamedTempFile::new_in(&directory).map_err(|error| Error::io(&directory, error))?;
    let (digest, size) = match payload {
        StagePayload::Bytes(bytes) => {
            if rtdb_effects::buggify!("store_fs::flush_stage_prefix") && bytes.len() > 1 {
                let (prefix, tail) = bytes.split_at(bytes.len() / 2);
                staged.write_all(prefix).map_err(|error| Error::io(staged.path(), error))?;
                staged.as_file().sync_data().map_err(|error| Error::io(staged.path(), error))?;
                staged.write_all(tail).map_err(|error| Error::io(staged.path(), error))?;
            } else {
                staged.write_all(&bytes).map_err(|error| Error::io(staged.path(), error))?;
            }
            (sha256(&bytes), bytes.len() as u64)
        }
        StagePayload::File(source) => {
            let mut reader = File::open(&source).map_err(|error| Error::io(&source, error))?;
            std::io::copy(&mut reader, &mut staged).map_err(|error| Error::io(staged.path(), error))?;
            staged.seek(SeekFrom::Start(0)).map_err(|error| Error::io(staged.path(), error))?;
            let path = staged.path().to_owned();
            reader_sha256(staged.as_file_mut(), &path)?
        }
    };
    object_metadata::write(staged.as_file(), staged.path(), generation, digest)?;
    Ok((staged, digest, size))
}

fn stage_path(root: &Path, stage_id: Uuid) -> PathBuf {
    root.join(STAGE_DIR).join(stage_id.simple().to_string())
}

/// Links `staged` at its key `dest` iff that is absent, durably.
fn link_create_only(staged: Synced<Publication<'_>>, dest: &Path, root: &Path, apple_sync: AppleSync) -> Result<bool> {
    create_parent(dest)?;
    let failed = |error| Error::io(dest, error);
    let Some(published) = staged.publish_new().map_err(failed)? else {
        // The writer that came first may have stopped before its own sync, and the caller may take its object as published.
        sync_publication_parents(dest, root, apple_sync).map_err(Error::after_change)?;
        return Ok(false);
    };
    published.settle().map(|_| true).map_err(|error| failed(error).after_change())
}

fn create_parent(dest: &Path) -> Result<()> {
    match dest.parent() {
        Some(parent) => fs::create_dir_all(parent).map_err(|error| Error::io(parent, error)),
        None => Ok(()),
    }
}

/// Links `staged` at `dest` iff `dest` is absent, syncing nothing.
#[cfg_attr(not(test), expect(clippy::disallowed_methods, reason = "an ephemeral object may be lost, and a lease write takes no barrier"))]
fn link_unsynced(staged: &Path, dest: &Path) -> Result<bool> {
    create_parent(dest)?;
    match fs::hard_link(staged, dest) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
        Err(error) => Err(Error::io(dest, error)),
    }
}

/// Returns `Ok(true)` when the active stage file was unlinked, or `Ok(false)` when already absent.
fn abort_stage(root: &Path, stage_id: Uuid, apple_sync: AppleSync) -> Result<bool> {
    let stage_dir = root.join(STAGE_DIR);
    let stage_path = stage_dir.join(stage_id.simple().to_string());
    let removed = match fs::remove_file(&stage_path) {
        Ok(()) => true,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(error) => return Err(Error::io(&stage_path, error)),
    };
    // A previous attempt may have unlinked the marker and failed its directory sync.
    sync_directory(&stage_dir, apple_sync).map_err(|error| Error::io(&stage_dir, error).after_change())?;
    Ok(removed)
}

/// The handles of a staged upload and of a fork upload.
const STAGED_UPLOAD: &[u8] = rtdb_value::format_tag::named(b"rtdb/fs-upload/v1\0");
const FORK_UPLOAD: &[u8] = rtdb_value::format_tag::named(b"rtdb/fs-fork-upload/v1\0");

fn fork_stage_id(token: &ForkUploadToken, namespace: &NamespaceId) -> Result<Uuid> {
    token.verify_namespace(namespace)?;
    token.body(FORK_UPLOAD)
        .and_then(|body| Uuid::from_slice(body).ok())
        .ok_or_else(|| Error::Unsent("invalid filesystem fork handle".into()))
}

fn read_meta(root: &Path, key: &ObjectKey, caller: &Weak<()>) -> Result<BlobMeta> {
    let file = crate::member_directory::open_regular(root, key, caller)?
        .ok_or_else(|| Error::MissingObject(key.to_string()))?;
    object_metadata::read(&file, &root.join(key.as_str()), key)
}

pub(super) fn require_read_caller(caller: &Weak<()>) -> Result<()> {
    if caller.strong_count() == 0 {
        return Err(Error::Closed("filesystem read has no caller".into()));
    }
    Ok(())
}

#[cfg(not(any(target_os = "linux", target_vendor = "apple", windows)))]
pub(super) fn inspect_read_path(
    root: &Path, prefix: &ObjectKey, caller: &Weak<()>,
) -> Result<Option<(PathBuf, fs::FileType)>> {
    let mut path = root.to_path_buf();
    let mut segments = prefix.as_str().split('/').peekable();
    while let Some(segment) = segments.next() {
        path.push(segment);
        require_read_caller(caller)?;
        let metadata = match fs::symlink_metadata(&path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(Error::io(&path, error)),
        };
        let kind = metadata.file_type();
        if kind.is_symlink() {
            return Err(Error::InvalidKey(prefix.to_string()));
        }
        if segments.peek().is_some() && !kind.is_dir() {
            return Err(Error::InvalidKey(prefix.to_string()));
        }
        if segments.peek().is_none() {
            return Ok(Some((path, kind)));
        }
    }
    Ok(None)
}

fn inventory_kind(root: &Path, prefix: &ObjectKey) -> Result<Option<fs::FileType>> {
    let mut path = root.to_path_buf();
    let mut components = prefix.as_str().split('/').peekable();
    while let Some(component) = components.next() {
        path.push(component);
        let kind = match fs::symlink_metadata(&path) {
            Ok(meta) => meta.file_type(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(Error::io(&path, error)),
        };
        if components.peek().is_none() {
            return Ok(Some(kind));
        }
        if kind.is_file() {
            return Ok(None);
        }
        if !kind.is_dir() {
            return Err(Error::InvalidKey(prefix.to_string()));
        }
    }
    Ok(None)
}

struct Inventory<'a> {
    root: &'a Path,
    after: Option<&'a str>,
    bound: usize,
    caller: &'a Weak<()>,
    cas_lock: &'a RootLock,
    custody: Custody,
    entries: Vec<BlobMeta>,
}

impl Inventory<'_> {
    fn object(&mut self, key: ObjectKey) -> Result<()> {
        if self.after.is_some_and(|after| key.as_str() <= after) {
            return Ok(());
        }
        let _guard = self.cas_lock.lock()?;
        match read_meta(self.root, &key, self.caller) {
            Ok(meta) => self.entries.push(meta),
            Err(Error::MissingObject(_)) => (),
            Err(error) => return Err(error),
        }
        Ok(())
    }

    fn directory(&mut self, key: Option<&ObjectKey>) -> Result<()> {
        require_read_caller(self.caller)?;
        let path = key.map_or_else(|| self.root.to_owned(), |key| self.root.join(key.as_str()));
        // A conditional fill replaces the directory entry. Keep each enumeration stable
        // through readdir, then release before recursing or acquiring the metadata lock.
        let guard = if self.custody == Custody::Ephemeral { Some(self.cas_lock.lock()?) } else { None };
        let children = match fs::read_dir(&path) {
            Ok(children) => children,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(Error::io(&path, error)),
        };
        let mut ordered = Vec::new();
        for entry in children {
            require_read_caller(self.caller)?;
            let entry = entry.map_err(|error| Error::io(&path, error))?;
            let name = entry.file_name();
            let name = name.to_str().ok_or_else(|| Error::InvalidKey(entry.path().display().to_string()))?;
            if name.starts_with('.') || (key.is_none() && name == rtdb_blob::key::KEY_HOME_PREFIX) {
                continue;
            }
            let name = key.map_or_else(|| name.to_owned(), |parent| format!("{parent}/{name}"));
            let kind = entry.file_type().map_err(|error| Error::io(entry.path(), error))?;
            ordered.push((if kind.is_dir() { format!("{name}/") } else { name }, kind));
        }
        drop(guard);
        ordered.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        for (name, kind) in ordered {
            if self.entries.len() >= self.bound {
                break;
            }
            if self.after.is_some_and(|after| name.as_str() <= after && (!kind.is_dir() || !after.starts_with(&name))) {
                continue;
            }
            if kind.is_dir() {
                let child = ObjectKey::new(name.trim_end_matches('/'))?;
                self.directory(Some(&child))?;
            } else if kind.is_file() {
                self.object(ObjectKey::new(name)?)?;
            } else {
                return Err(Error::InvalidKey(name));
            }
        }
        Ok(())
    }
}

fn decode_token(token: &UploadToken, expected_ns: &NamespaceId) -> Result<Uuid> {
    token.verify_namespace(expected_ns)?;
    token.body(STAGED_UPLOAD)
        .and_then(|body| Uuid::from_slice(body).ok())
        .ok_or_else(|| Error::InvalidKey(token.key().to_string()))
}

struct ChildDirectory {
    namespace: NamespaceId,
    prefix: ObjectKey,
    entries: crate::member_directory::Directory,
    interrupted: bool,
}

#[async_trait]
impl BlobStore for FsBlobStore {
    fn namespace(&self) -> &NamespaceId {
        &self.namespace
    }

    fn certifies_tagged_absence(&self) -> bool {
        cfg!(any(target_os = "linux", target_vendor = "apple", windows))
    }

    async fn create(&self, key: &ObjectKey, bytes: Bytes) -> Result<CreateOutcome> {
        let root = self.root.clone();
        let key = key.clone();
        let apple_sync = self.apple_sync;
        let lock = self.cas_lock.clone();
        let custody = self.custody;
        self.io.run(&ReadContext::foreground(), move || {
            #[cfg(test)]
            let _barrier = (custody == Custody::Ephemeral).then(crate::durability::NoLeaseBarrier::start);
            let generation = Uuid::new_v4();
            let dest = root.join(key.as_str());
            let created = match custody {
                Custody::Durable => {
                    let objects = Publication { root: &root, apple_sync };
                    let staged = prepare_stage(objects, &dest, &root, generation, StagePayload::Bytes(bytes))?;
                    let _guard = lock.lock()?;
                    link_create_only(staged.file, &dest, &root, apple_sync)?
                }
                Custody::Ephemeral => {
                    let (staged, _, _) = write_stage(&root, generation, StagePayload::Bytes(bytes))?;
                    let _guard = lock.lock()?;
                    link_unsynced(staged.path(), &dest)?
                }
            };
            Ok(if created { CreateOutcome::Created(object_metadata::tag(generation)) } else { CreateOutcome::Occupied })
        }).await
    }

    async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> Result<ReplaceOutcome> {
        if rtdb_effects::buggify!("store_fs::delay_replace") {
            rtdb_effects::yield_now().await;
        }
        let root = self.root.clone();
        let key = key.clone();
        let tag = tag.clone();
        let apple_sync = self.apple_sync;
        let lock = self.cas_lock.clone();
        let custody = self.custody;
        self.io.run(&ReadContext::foreground(), move || {
            #[cfg(test)]
            let _barrier = (custody == Custody::Ephemeral).then(crate::durability::NoLeaseBarrier::start);
            let generation = Uuid::new_v4();
            let dest = root.join(key.as_str());
            let durable = match custody {
                Custody::Durable => {
                    let objects = Publication { root: &root, apple_sync };
                    Some(prepare_stage(objects, &dest, &root, generation, StagePayload::Bytes(bytes.clone()))?)
                }
                Custody::Ephemeral => None,
            };
            let _guard = lock.lock()?;
            let caller = Arc::new(());
            match read_meta(&root, &key, &Arc::downgrade(&caller)) {
                Ok(meta) if meta.tag == tag => (),
                Ok(_) | Err(Error::MissingObject(_)) => return Ok(ReplaceOutcome::Conflict),
                Err(error) => return Err(error),
            }
            match durable {
                Some(staged) => {
                    let failed = |error| Error::io(&dest, error);
                    let published = staged.file.publish().map_err(failed)?;
                    published.settle().map(drop).map_err(|error| failed(error).after_change())?;
                }
                None => {
                    // Switch the reservation to a new, empty inode before writing any payload.
                    // Even a process death with another root holder leaves no unlisted payload in .stage.
                    let parent = dest.parent().ok_or_else(|| Error::InvalidKey(key.to_string()))?;
                    let empty = tempfile::NamedTempFile::new_in(parent).map_err(|error| Error::io(parent, error))?;
                    object_metadata::write(empty.as_file(), empty.path(), generation, sha256(&bytes))?;
                    #[cfg_attr(not(test), expect(clippy::disallowed_methods, reason = "an ephemeral object may be lost, and a lease write takes no barrier"))]
                    let mut file = empty.persist(&dest).map_err(|error| Error::io(&dest, error.error))?;
                    file.write_all(&bytes).map_err(|error| Error::io(&dest, error).after_change())?;
                }
            }
            Ok(ReplaceOutcome::Replaced(object_metadata::tag(generation)))
        }).await
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<DeleteOutcome> {
        let root = Arc::clone(&self.root);
        let key = key.clone();
        let tag = tag.clone();
        let apple_sync = self.apple_sync;
        let lock = Arc::clone(&self.cas_lock);
        let ctx = ReadContext::foreground();
        self.io
            .run(&ctx, move || {
                let _guard = lock.lock()?;
                let dest = root.join(key.as_str());
                let caller = Arc::new(());
                let current = match read_meta(&root, &key, &Arc::downgrade(&caller)) {
                    Ok(meta) => meta,
                    Err(Error::MissingObject(_)) => {
                        sync_absence(&dest, &root, apple_sync)?;
                        return Ok(DeleteOutcome::Missing);
                    }
                    Err(error) => return Err(error),
                };
                if current.tag != tag {
                    return Ok(DeleteOutcome::Conflict);
                }
                match fs::remove_file(&dest) {
                    Ok(()) => {
                        sync_publication_parents(&dest, &root, apple_sync).map_err(Error::after_change)?;
                        Ok(DeleteOutcome::Deleted)
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                        sync_absence(&dest, &root, apple_sync)?;
                        Ok(DeleteOutcome::Missing)
                    }
                    Err(error) => Err(Error::io(&dest, error)),
                }
            })
            .await
    }

    async fn read(
        &self,
        key: &ObjectKey,
        range: Option<Range<u64>>,
        ctx: &ReadContext,
    ) -> Result<Bytes> {
        if rtdb_effects::buggify!("store_fs::delay_read_open") {
            rtdb_effects::yield_now().await;
        }
        let root = Arc::clone(&self.root);
        let key = key.clone();
        let caller = Arc::new(());
        let worker = Arc::downgrade(&caller);
        let lease_lock = (self.custody == Custody::Ephemeral).then(|| self.cas_lock.clone());
        self.io
            .run(ctx, move || {
                let path = root.join(key.as_str());
                let mut file = {
                    let _guard = lease_lock.as_ref().map(|lock| lock.lock()).transpose()?;
                    crate::member_directory::open_regular(&root, &key, &worker)?
                        .ok_or_else(|| Error::MissingObject(key.to_string()))?
                };
                let length = file.metadata().map_err(|error| Error::io(&path, error))?.len();
                let Some(range) = range else {
                    let mut buf = Vec::with_capacity(usize::try_from(length).unwrap_or(0));
                    file.read_to_end(&mut buf).map_err(|error| Error::io(&path, error))?;
                    return Ok(Bytes::from(buf));
                };
                if range.start > range.end || range.end > length {
                    return Err(Error::InvalidRange {
                        key: key.to_string(),
                        start: range.start,
                        end: range.end,
                        length,
                    });
                }
                let count = usize::try_from(range.end - range.start).map_err(|_| Error::InvalidRange {
                    key: key.to_string(),
                    start: range.start,
                    end: range.end,
                    length,
                })?;
                file.seek(SeekFrom::Start(range.start))
                    .map_err(|error| Error::io(&path, error))?;
                let mut buf = vec![0u8; count];
                if rtdb_effects::buggify!("store_fs::split_range_read") && count > 1 {
                    let (first, rest) = buf.split_at_mut(count / 2);
                    file.read_exact(first).map_err(|error| Error::io(&path, error))?;
                    file.read_exact(rest).map_err(|error| Error::io(&path, error))?;
                } else {
                    file.read_exact(&mut buf).map_err(|error| Error::io(&path, error))?;
                }
                Ok(Bytes::from(buf))
            })
            .await
    }

    async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<BlobMeta> {
        let root = Arc::clone(&self.root);
        let key = key.clone();
        let caller = Arc::new(());
        let worker = Arc::downgrade(&caller);
        let lock = self.cas_lock.clone();
        self.io.run(ctx, move || {
            let _guard = lock.lock()?;
            read_meta(&root, &key, &worker)
        }).await
    }

    async fn get_tagged(
        &self,
        key: &ObjectKey,
        ctx: &ReadContext,
    ) -> Result<Option<(Bytes, Tag)>> {
        let root = Arc::clone(&self.root);
        let key = key.clone();
        let caller = Arc::new(());
        let worker = Arc::downgrade(&caller);
        let lock = self.cas_lock.clone();
        self.io
            .run(ctx, move || {
                let path = root.join(key.as_str());
                let (mut file, tag) = {
                    let _guard = lock.lock()?;
                    let Some(file) = crate::member_directory::open_regular(&root, &key, &worker)? else {
                        return Ok(None);
                    };
                    let tag = object_metadata::read(&file, &path, &key)?.tag;
                    (file, tag)
                };
                let mut bytes = Vec::new();
                let mut chunk = [0; 16 * 1024];
                let mut interrupt = rtdb_effects::buggify!("store_fs::interrupt_tagged_read");
                loop {
                    require_read_caller(&worker)?;
                    let read = if std::mem::take(&mut interrupt) {
                        Err(std::io::ErrorKind::Interrupted.into())
                    } else {
                        file.read(&mut chunk)
                    };
                    match read {
                        Ok(0) => break,
                        Ok(size) => bytes.extend(chunk.iter().take(size)),
                        Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                        Err(error) => return Err(Error::io(&path, error)),
                    }
                }
                require_read_caller(&worker)?;
                Ok(Some((Bytes::from(bytes), tag)))
            })
            .await
    }

    async fn list_page(
        &self,
        prefix: Option<&ObjectKey>,
        continuation: Option<&ListContinuation>,
        limit: usize,
        ctx: &ReadContext,
    ) -> Result<ListPage> {
        let size = PageSize(limit);
        let root = Arc::clone(&self.root);
        let prefix = prefix.cloned();
        let after = continuation.map(|c| c.as_str().to_owned());
        let caller = Arc::new(());
        let worker = Arc::downgrade(&caller);
        let custody = self.custody;
        let lock = self.cas_lock.clone();
        self.io.run(ctx, move || {
            let mut inventory = Inventory {
                root: &root, after: after.as_deref(), bound: size.ask(),
                caller: &worker, cas_lock: &lock, custody, entries: Vec::new(),
            };
            match prefix {
                None => inventory.directory(None)?,
                Some(prefix) => {
                    match inventory_kind(&root, &prefix)? {
                        Some(kind) if kind.is_dir() => inventory.directory(Some(&prefix))?,
                        Some(kind) if kind.is_file() => inventory.object(prefix)?,
                        Some(_) => return Err(Error::InvalidKey(prefix.to_string())),
                        None => (),
                    }
                }
            }
            let page = Page::cut(inventory.entries, size);
            let next = page.resume().map(|last| ListContinuation::new(last.key.as_str()));
            Ok(ListPage { entries: page.into_items(), next })
        }).await
    }

    async fn list_children(
        &self, prefix: &ObjectKey, request: ChildRequest, ctx: &ReadContext,
    ) -> Result<ChildPage> {
        let limit = request.limit.get().min(rtdb_blob::DEFAULT_LIST_PAGE_LIMIT);
        let cursor = match request.cursor {
            None => None,
            Some(ChildCursor::Local(cursor)) => {
                let cursor = cursor.downcast::<ChildDirectory>().map_err(|_| Error::InvalidKey(prefix.to_string()))?;
                if cursor.namespace != self.namespace || cursor.prefix != *prefix {
                    return Err(Error::InvalidKey(prefix.to_string()));
                }
                Some((cursor.entries, cursor.interrupted))
            }
            Some(_) => return Err(Error::InvalidKey(prefix.to_string())),
        };
        let root = Arc::clone(&self.root);
        let prefix = prefix.clone();
        let namespace = self.namespace.clone();
        let caller = Arc::new(());
        let worker = Arc::downgrade(&caller);
        self.io.run(ctx, move || {
            require_read_caller(&worker)?;
            let mut page = ChildPage { keys: Vec::new(), child_prefixes: Vec::new(), unreadable: 0, missing_names: false, tail: ChildTail::Unknown };
            let (mut entries, mut interrupted) = match cursor {
                Some(held) => held,
                None => {
                    let Some(entries) = crate::member_directory::Directory::open(&root, &prefix, &worker)? else {
                        if cfg!(any(target_os = "linux", target_vendor = "apple", windows)) {
                            page.tail = ChildTail::End;
                        }
                        return Ok(page);
                    };
                    (entries, false)
                }
            };
            for _ in 0..limit {
                require_read_caller(&worker)?;
                let entry = match entries.next(&worker) {
                    Ok(Some(entry)) => entry,
                    Ok(None) => {
                        if !interrupted && entries.certifies_complete(&root, &prefix, &worker) {
                            page.tail = ChildTail::End;
                        }
                        return Ok(page);
                    }
                    Err(_) => {
                        interrupted = true;
                        page.missing_names = true;
                        continue;
                    }
                };
                require_read_caller(&worker)?;
                if !entries.is_regular(&entry).is_ok_and(|regular| regular) {
                    page.unreadable += 1;
                    continue;
                }
                let name = entry.name();
                let Some(name) = name.to_str() else { page.unreadable += 1; continue };
                if name.starts_with('.') {
                    page.unreadable += 1;
                    continue;
                }
                match ObjectKey::new(format!("{}/{}", prefix.as_str(), name)) {
                    Ok(child) => page.keys.push(child),
                    Err(_) => page.unreadable += 1,
                }
            }
            page.tail = ChildTail::More(ChildCursor::Local(Box::new(ChildDirectory { namespace, prefix, entries, interrupted })));
            Ok(page)
        }).await
    }

    async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> Result<UploadToken> {
        let root = self.root.clone();
        let namespace = self.namespace.clone();
        let key = key.clone();
        let apple_sync = self.apple_sync;
        let lock = self.cas_lock.clone();
        if rtdb_effects::buggify!("store_fs::delay_stage_flush") {
            rtdb_effects::yield_now().await;
        }
        self.io.run(&ReadContext::foreground(), move || {
            let generation = Uuid::new_v4();
            let path = stage_path(&root, generation);
            let staged = prepare_stage(Disk(apple_sync.into()), &path, &root, generation, payload)?;
            let _guard = lock.lock()?;
            let failed = |error| Error::io(&path, error);
            let published = staged.file.publish_new().map_err(failed)?
                .ok_or_else(|| failed(std::io::ErrorKind::AlreadyExists.into()))?;
            published.settle().map(drop).map_err(failed)?;
            Ok(UploadToken::mint(namespace, key, STAGED_UPLOAD, generation.as_bytes()))
        }).await
    }

    async fn complete(&self, token: &UploadToken) -> Result<CreateOutcome> {
        let generation = decode_token(token, &self.namespace)?;
        let root = self.root.clone();
        let key = token.key().clone();
        let apple_sync = self.apple_sync;
        let lock = self.cas_lock.clone();
        if rtdb_effects::buggify!("store_fs::delay_stage_link") {
            rtdb_effects::yield_now().await;
        }
        self.io.run(&ReadContext::foreground(), move || {
            let _guard = lock.lock()?;
            let caller = Arc::new(());
            let dest = root.join(key.as_str());
            let tag = object_metadata::tag(generation);
            match read_meta(&root, &key, &Arc::downgrade(&caller)) {
                Ok(meta) if meta.tag == tag => {
                    sync_publication_parents(&dest, &root, apple_sync).map_err(Error::after_change)?;
                    abort_stage(&root, generation, apple_sync).map_err(Error::after_change)?;
                    return Ok(CreateOutcome::Created(tag));
                }
                Ok(_) | Err(Error::MissingObject(_)) => (),
                Err(error) => return Err(error),
            }
            let staged = stage_path(&root, generation);
            let file = File::options().write(true).open(&staged).map_err(|error| {
                if error.kind() == std::io::ErrorKind::NotFound {
                    Error::Closed(format!("staged upload for {key} was aborted or already ended"))
                } else {
                    Error::io(&staged, error)
                }
            })?;
            // `stage` synced these bytes. No state outlives the call that made it, so this one syncs the unchanged file again.
            let objects = Publication { root: &root, apple_sync };
            let synced = Written::<Publication<'_>>::opened(objects, &staged, &dest, file)
                .sync()
                .map_err(|error| Error::io(&staged, error))?;
            let created = link_create_only(synced, &dest, &root, apple_sync)?;
            abort_stage(&root, generation, apple_sync).map_err(Error::after_change)?;
            Ok(if created { CreateOutcome::Created(tag) } else { CreateOutcome::Occupied })
        }).await
    }

    async fn abort(&self, token: &UploadToken) -> Result<AbortOutcome> {
        let generation = decode_token(token, &self.namespace)?;
        let root = self.root.clone();
        let key = token.key().clone();
        let apple_sync = self.apple_sync;
        let lock = self.cas_lock.clone();
        self.io.run(&ReadContext::foreground(), move || {
            let _guard = lock.lock()?;
            if abort_stage(&root, generation, apple_sync)? {
                return Ok(AbortOutcome::Revoked);
            }
            let caller = Arc::new(());
            let completed = match read_meta(&root, &key, &Arc::downgrade(&caller)) {
                Ok(meta) if meta.tag == object_metadata::tag(generation) => Some(meta),
                Ok(_) | Err(Error::MissingObject(_)) => None,
                Err(error) => return Err(error),
            };
            Ok(AbortOutcome::AlreadyEnded { completed })
        }).await
    }

    async fn completed(&self, token: &UploadToken) -> Result<Option<BlobMeta>> {
        let generation = decode_token(token, &self.namespace)?;
        let root = self.root.clone();
        let key = token.key().clone();
        let lock = self.cas_lock.clone();
        let apple_sync = self.apple_sync;
        self.io.run(&ReadContext::foreground(), move || {
            let _guard = lock.lock()?;
            let caller = Arc::new(());
            match read_meta(&root, &key, &Arc::downgrade(&caller)) {
                Ok(meta) if meta.tag == object_metadata::tag(generation) => {
                    let staged = stage_path(&root, generation);
                    match fs::metadata(&staged) {
                        Ok(_) => {
                            sync_publication_parents(&root.join(key.as_str()), &root, apple_sync)?;
                            abort_stage(&root, generation, apple_sync)?;
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
                        Err(error) => return Err(Error::io(&staged, error)),
                    }
                    Ok(Some(meta))
                }
                Ok(_) | Err(Error::MissingObject(_)) => Ok(None),
                Err(error) => Err(error),
            }
        }).await
    }

    async fn allocate_fork(&self, key: &ObjectKey, id: ForkUploadId, _size: u64) -> Result<ForkUploadToken> {
        let stage_id = Uuid::new_v4();
        let root = self.root.clone();
        let apple_sync = self.apple_sync;
        let lock = self.cas_lock.clone();
        self.io.run(&ReadContext::foreground(), move || {
            let _guard = lock.lock()?;
            let path = stage_path(&root, stage_id);
            let marker = File::options().write(true).create_new(true).open(&path).map_err(|error| Error::io(&path, error))?;
            sync_file(&marker, apple_sync).map_err(|error| Error::io(&path, error))?;
            sync_directory(&root.join(STAGE_DIR), apple_sync).map_err(|error| Error::io(&path, error))
        }).await?;
        Ok(ForkUploadToken::mint(id, self.namespace.clone(), key.clone(), FORK_UPLOAD, stage_id.as_bytes()))
    }

    async fn transfer_fork(
        &self, token: &ForkUploadToken, payload: StagePayload, expected: ExpectedObject,
    ) -> Result<ForkReply<CreateOutcome>> {
        let stage_id = fork_stage_id(token, &self.namespace)?;
        let root = self.root.clone();
        let key = token.key().clone();
        let apple_sync = self.apple_sync;
        let lock = self.cas_lock.clone();
        self.io.run(&ReadContext::foreground(), move || {
            let dest = root.join(key.as_str());
            let staged = prepare_stage(Publication { root: &root, apple_sync }, &dest, &root, stage_id, payload)?;
            expected.check(&key, staged.digest, staged.size)?;
            let _guard = lock.lock()?;
            let marker = stage_path(&root, stage_id);
            fs::metadata(&marker).map_err(|error| {
                if error.kind() == std::io::ErrorKind::NotFound {
                    Error::Closed(format!("fork upload for {key} was cancelled"))
                } else {
                    Error::io(&marker, error)
                }
            })?;
            let created = link_create_only(staged.file, &dest, &root, apple_sync)?;
            abort_stage(&root, stage_id, apple_sync)?;
            Ok(if created { CreateOutcome::Created(object_metadata::tag(stage_id)) } else { CreateOutcome::Occupied })
        }).await.map(|outcome| token.reply(expected, outcome))
    }

    async fn cancel_fork(&self, token: &ForkUploadToken) -> Result<ForkReply<ForkCancellation, ()>> {
        let stage_id = fork_stage_id(token, &self.namespace)?;
        let root = self.root.clone();
        let lock = self.cas_lock.clone();
        let apple_sync = self.apple_sync;
        let _ = self.io.run(&ReadContext::foreground(), move || {
            let _guard = lock.lock()?;
            abort_stage(&root, stage_id, apple_sync)
        }).await?;
        Ok(token.reply((), ForkCancellation::Fenced))
    }

    async fn completed_fork(
        &self,
        token: &ForkUploadToken,
        expected: ExpectedObject,
    ) -> Result<ForkReply<Option<BlobMeta>>> {
        let stage_id = fork_stage_id(token, &self.namespace)?;
        let root = self.root.clone();
        let key = token.key().clone();
        let lock = self.cas_lock.clone();
        self.io
            .run(&ReadContext::foreground(), move || {
                let _guard = lock.lock()?;
                let caller = Arc::new(());
                let expected_tag = object_metadata::tag(stage_id);
                let meta = match read_meta(&root, &key, &Arc::downgrade(&caller)) {
                    Ok(meta) if meta.tag == expected_tag => meta,
                    Ok(_) | Err(Error::MissingObject(_)) => return Ok(None),
                    Err(error) => return Err(error),
                };
                if expected.length.is_some_and(|length| meta.size != length) {
                    return Ok(None);
                }
                let path = root.join(key.as_str());
                let bytes = match fs::read(&path) {
                    Ok(bytes) => bytes,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                    Err(error) => return Err(Error::io(&path, error)),
                };
                if expected.check(&key, sha256(&bytes), bytes.len() as u64).is_err() {
                    return Ok(None);
                }
                Ok(Some(meta))
            })
            .await.map(|observed| token.reply(expected, observed))
    }
}

#[async_trait]
impl BlobRetirement for FsBlobStore {
    fn namespace(&self) -> &NamespaceId {
        &self.namespace
    }

    async fn erase(&self, key: &ObjectKey) -> Result<EraseOutcome> {
        let root = Arc::clone(&self.root);
        let key = key.clone();
        let apple_sync = self.apple_sync;
        let ctx = ReadContext::background();
        let lock = self.cas_lock.clone();
        self.io
            .run(&ctx, move || {
                let _guard = lock.lock()?;
                let dest = root.join(key.as_str());
                match fs::remove_file(&dest) {
                    Ok(()) => {
                        sync_publication_parents(&dest, &root, apple_sync).map_err(Error::after_change)?;
                        Ok(EraseOutcome::Settled)
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                        sync_absence(&dest, &root, apple_sync)?;
                        Ok(EraseOutcome::Settled)
                    }
                    Err(error) => Err(Error::io(&dest, error)),
                }
            })
            .await
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<DeleteOutcome> {
        BlobStore::delete_tagged(self, key, tag).await
    }
}

#[async_trait]
impl LocalFiles for FsBlobStore {
    async fn open_local(&self, key: &ObjectKey) -> Result<LocalFile> {
        let root = Arc::clone(&self.root);
        let key = key.clone();
        let ctx = ReadContext::foreground();
        self.io
            .run(&ctx, move || {
                let path = root.join(key.as_str());
                match LocalFile::open(&path) {
                    Ok(file) => Ok(file),
                    Err(Error::Io { source, .. }) if source.kind() == std::io::ErrorKind::NotFound => {
                        Err(Error::MissingObject(key.to_string()))
                    }
                    Err(error) => Err(error),
                }
            })
            .await
    }
}

#[cfg(test)]
mod tests {
    use rtdb_blob::{contract, faulty::Faulty};
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, ProcessIdentity, Seed};

    use super::*;

    #[test]
    fn partial_stage_flush_and_interrupted_reads_preserve_payload_and_tag() {
        use rtdb_effects::buggify::{BUGGIFY_PPM_SCALE, BuggifyConfig, BuggifyGuard, is_compiled};

        let directory = tempfile::tempdir().unwrap();
        let effects = DeterministicEffects::new(Seed(33), FaultPlan::empty()).unwrap();
        let io = IoRegion::new(Arc::clone(effects.effects().monotonic()));
        effects.block_on(async {
            let (store, _) = open_probed(&FsConfig::new(directory.path()), io).await.unwrap();
            let key = ObjectKey::new("objects/split").unwrap();
            let ctx = ReadContext::foreground();
            let bytes = Bytes::from_static(b"012345678");
            let guard = BuggifyGuard::enter(33, BuggifyConfig::always_active(BUGGIFY_PPM_SCALE));
            let CreateOutcome::Created(tag) = store.create(&key, bytes.clone()).await.unwrap() else { panic!() };
            assert_eq!(store.read(&key, Some(1..8), &ctx).await.unwrap(), bytes.slice(1..8));
            assert_eq!(store.get_tagged(&key, &ctx).await.unwrap(), Some((bytes, tag)));
            let report = guard.finish();
            for site in ["store_fs::flush_stage_prefix", "store_fs::split_range_read", "store_fs::interrupt_tagged_read"] {
                assert_eq!(report.sites.get(site).map(|stats| stats.fires), is_compiled().then_some(1));
            }
        });
    }

    #[test]
    fn cancellation_retry_needs_the_stage_directory_even_after_unlink() {
        let root = tempfile::tempdir().unwrap();
        let id = Uuid::new_v4();
        let dir = root.path().join(STAGE_DIR);
        fs::create_dir(&dir).unwrap();
        fs::write(stage_path(root.path(), id), b"").unwrap();
        assert!(abort_stage(root.path(), id, AppleSync::Fsync).unwrap());
        assert!(!abort_stage(root.path(), id, AppleSync::Fsync).unwrap());
        fs::remove_dir(&dir).unwrap();
        assert!(abort_stage(root.path(), id, AppleSync::Fsync).is_err());
    }

    #[test]
    fn a_create_that_finds_an_object_syncs_its_name() {
        let root = tempfile::tempdir().unwrap();
        fs::create_dir(root.path().join(STAGE_DIR)).unwrap();
        let dest = root.path().join("a/object");
        let link = || {
            let objects = Publication { root: root.path(), apple_sync: AppleSync::Fsync };
            let staged = prepare_stage(objects, &dest, root.path(), Uuid::new_v4(), StagePayload::Bytes(Bytes::from_static(b"x"))).unwrap();
            let before = crate::durability::barriers();
            let created = link_create_only(staged.file, &dest, root.path(), AppleSync::Fsync).unwrap();
            (created, crate::durability::barriers() > before)
        };
        assert_eq!(link(), (true, true));
        assert_eq!(link(), (false, true));
    }

    #[tokio::test]
    async fn filesystem_blob_store_passes_contract_suite() {
        let directory = tempfile::tempdir().unwrap();
        let (store, _) = open_probed(&FsConfig::new(directory.path()), IoRegion::new(rtdb_effects::system::monotonic()))
            .await
            .unwrap();
        contract::exercise(store.as_ref(), "plain").await;
    }

    #[test]
    fn faulty_filesystem_blob_store_passes_contract_suite() {
        let directory = tempfile::tempdir().unwrap();
        let effects = DeterministicEffects::new(Seed(10), FaultPlan::empty()).unwrap();
        effects.block_on(async {
            let (store, _) = open_probed(&FsConfig::new(directory.path()), IoRegion::new(rtdb_effects::system::monotonic()))
                .await
                .unwrap();
            let faulty = Faulty::new(store, effects.consultation(), ProcessIdentity::new("n1"));
            contract::exercise(&faulty, "decorated").await;
        });
        assert!(!effects.trace().is_empty());
    }

    #[tokio::test]
    async fn open_refuses_missing_directory_and_sweeps_stale_stages() {
        let dir = tempfile::tempdir().unwrap();
        let missing = FsConfig::new(dir.path().join("does-not-exist"));
        let err = missing.open(IoRegion::new(rtdb_effects::system::monotonic()), &StorageRoot::root()).await.err().unwrap();
        assert!(matches!(err, Error::ProbeRefused { .. }));

        let stale = dir.path().join(STAGE_DIR);
        fs::create_dir_all(&stale).unwrap();
        fs::write(stale.join("orphan"), b"uncommitted").unwrap();

        let opened = FsConfig::new(dir.path()).open(IoRegion::new(rtdb_effects::system::monotonic()), &StorageRoot::root()).await.unwrap();
        assert!(!stale.join("orphan").exists());
        assert!(matches!(opened.profile.locality, Locality::LocalFiles(_)));
        assert!(matches!(opened.profile.versioning, Versioning::Unversioned { .. }));
        assert!(matches!(opened.profile.holds, Holds::None { .. }));
    }

    #[tokio::test]
    async fn a_handle_opening_beside_a_holder_in_another_process_leaves_its_staged_uploads() {
        let dir = tempfile::tempdir().unwrap();
        let config = FsConfig::new(dir.path());
        drop(config.open(IoRegion::new(rtdb_effects::system::monotonic()), &StorageRoot::root()).await.unwrap());
        let in_flight = dir.path().join(STAGE_DIR).join("in-flight");
        let other_process = File::open(dir.path().join(HOLDERS_LOCK)).unwrap();
        other_process.lock_shared().unwrap();
        fs::write(&in_flight, b"staged by the other process").unwrap();

        drop(config.open(IoRegion::new(rtdb_effects::system::monotonic()), &StorageRoot::root()).await.unwrap());
        assert!(in_flight.exists());

        drop(other_process);
        drop(config.open(IoRegion::new(rtdb_effects::system::monotonic()), &StorageRoot::root()).await.unwrap());
        assert!(!in_flight.exists(), "a handle opening alone sweeps");
    }

    #[tokio::test]
    async fn child_probe_reports_truncation_and_ignores_nested_and_unrelated_paths() {
        let directory = tempfile::tempdir().unwrap();
        let opened = FsConfig::new(directory.path()).open(IoRegion::new(rtdb_effects::system::monotonic()), &StorageRoot::root()).await.unwrap();
        let registers = opened.registers;
        for name in ["members/a", "members/keys", "members/nested/c", "outside/d"] {
            registers.create(&ObjectKey::new(name).unwrap(), Bytes::from_static(b"record")).await.unwrap();
        }
        let prefix = ObjectKey::new("members").unwrap();
        let ctx = ReadContext::foreground();
        let bounded = registers.list_children(&prefix, ChildRequest { limit: std::num::NonZeroUsize::MIN, cursor: None }, &ctx).await.unwrap();
        assert!(matches!(bounded.tail, ChildTail::More(ChildCursor::Local(_))));
        assert!(bounded.keys.len() <= 1);
        let mut complete = registers.list_children(&prefix, ChildRequest { limit: std::num::NonZeroUsize::new(rtdb_blob::DEFAULT_LIST_PAGE_LIMIT).unwrap(), cursor: None }, &ctx).await.unwrap();
        complete.keys.sort();
        if cfg!(any(target_os = "linux", target_vendor = "apple", windows)) {
            assert!(matches!(complete.tail, ChildTail::End));
        } else {
            assert!(matches!(complete.tail, ChildTail::Unknown));
        }
        assert_eq!(complete.unreadable, 1);
        assert_eq!(complete.keys, [ObjectKey::new("members/a").unwrap(), ObjectKey::new("members/keys").unwrap()]);
    }

    #[tokio::test]
    async fn a_regular_file_at_the_member_prefix_cannot_supply_a_complete_listing() {
        let directory = tempfile::tempdir().unwrap();
        let opened = FsConfig::new(directory.path()).open(IoRegion::new(rtdb_effects::system::monotonic()), &StorageRoot::root()).await.unwrap();
        let registers = directory.path().join("registers");
        fs::create_dir_all(&registers).unwrap();
        fs::write(registers.join("members"), b"malformed").unwrap();
        let prefix = ObjectKey::new("members").unwrap();
        let listing = opened.registers.list_children(&prefix,
            ChildRequest { limit: std::num::NonZeroUsize::MIN, cursor: None }, &ReadContext::foreground()).await;
        assert!(listing.is_err());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_dangling_member_path_is_unreadable_in_listing_and_exact_reads() {
        let directory = tempfile::tempdir().unwrap();
        let opened = FsConfig::new(directory.path()).open(IoRegion::new(rtdb_effects::system::monotonic()), &StorageRoot::root()).await.unwrap();
        let members = directory.path().join("registers/members");
        fs::create_dir_all(&members).unwrap();
        std::os::unix::fs::symlink(members.join("missing"), members.join("member")).unwrap();
        let ctx = ReadContext::foreground();
        let prefix = ObjectKey::new("members").unwrap();
        let page = opened.registers.list_children(&prefix,
            ChildRequest { limit: std::num::NonZeroUsize::MIN, cursor: None }, &ctx).await.unwrap();
        assert_eq!(page.unreadable, 1);
        let member = ObjectKey::new("members/member").unwrap();
        assert!(opened.registers.get_tagged(&member, &ctx).await.is_err());
    }

    #[cfg(any(target_os = "linux", target_vendor = "apple"))]
    #[tokio::test]
    async fn a_rebound_directory_cannot_certify_complete_membership() {
        let disk = tempfile::tempdir().unwrap();
        let opened = FsConfig::new(disk.path()).open(IoRegion::new(rtdb_effects::system::monotonic()), &StorageRoot::root()).await.unwrap();
        let directory = disk.path().join("registers/members");
        fs::create_dir_all(&directory).unwrap();
        for name in ["a", "b"] {
            fs::write(directory.join(name), []).unwrap();
        }
        let prefix = ObjectKey::new("members").unwrap();
        let ctx = ReadContext::foreground();
        let first = opened.registers.list_children(&prefix,
            ChildRequest { limit: std::num::NonZeroUsize::MIN, cursor: None }, &ctx).await.unwrap();
        let ChildTail::More(cursor) = first.tail else { panic!("the first page must retain its directory") };

        fs::rename(&directory, directory.with_file_name("original")).unwrap();
        let empty = disk.path().join("empty");
        fs::create_dir(&empty).unwrap();
        std::os::unix::fs::symlink(empty, directory).unwrap();
        let second = opened.registers.list_children(&prefix,
            ChildRequest { limit: std::num::NonZeroUsize::new(2).unwrap(), cursor: Some(cursor) }, &ctx).await.unwrap();
        assert_eq!(second.keys.len(), 1);
        assert_ne!(first.keys, second.keys);
        assert!(matches!(second.tail, ChildTail::Unknown));
    }

    #[tokio::test]
    async fn child_listing_resumes_the_owned_directory_cursor() {
        let directory = tempfile::tempdir().unwrap();
        let opened = FsConfig::new(directory.path()).open(IoRegion::new(rtdb_effects::system::monotonic()), &StorageRoot::root()).await.unwrap();
        let path = directory.path().join("registers/members");
        fs::create_dir_all(&path).unwrap();
        let limit = rtdb_blob::DEFAULT_LIST_PAGE_LIMIT;
        for index in 0..=limit {
            fs::write(path.join(index.to_string()), []).unwrap();
        }
        let prefix = ObjectKey::new("members").unwrap();
        let ctx = ReadContext::foreground();
        let first = opened.registers.list_children(&prefix, ChildRequest { limit: std::num::NonZeroUsize::new(rtdb_blob::DEFAULT_LIST_PAGE_LIMIT).unwrap(), cursor: None }, &ctx).await.unwrap();
        assert_eq!(first.keys.len(), limit);
        let ChildTail::More(cursor @ ChildCursor::Local(_)) = first.tail else { panic!("missing local cursor") };
        let next = opened.registers.list_children(&prefix, ChildRequest { limit: std::num::NonZeroUsize::new(limit).unwrap(), cursor: Some(cursor) }, &ctx).await.unwrap();
        assert_eq!(next.keys.len(), 1);
        if cfg!(any(target_os = "linux", target_vendor = "apple", windows)) {
            assert!(matches!(next.tail, ChildTail::End));
        } else {
            assert!(matches!(next.tail, ChildTail::Unknown));
        }
        assert!(!first.keys.contains(&next.keys[0]));
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn a_directory_cursor_holds_the_windows_directory_until_exhaustion() {
        let disk = tempfile::tempdir().unwrap();
        let opened = FsConfig::new(disk.path()).open(IoRegion::new(rtdb_effects::system::monotonic()), &StorageRoot::root()).await.unwrap();
        let directory = disk.path().join("registers/members");
        fs::create_dir_all(&directory).unwrap();
        for name in ["a", "b"] {
            fs::write(directory.join(name), []).unwrap();
        }
        let prefix = ObjectKey::new("members").unwrap();
        let ctx = ReadContext::foreground();
        let first = opened.registers.list_children(&prefix,
            ChildRequest { limit: std::num::NonZeroUsize::MIN, cursor: None }, &ctx).await.unwrap();
        let ChildTail::More(cursor) = first.tail else { panic!("the first page must retain its directory") };
        let moved = directory.with_file_name("moved");
        assert!(fs::rename(&directory, &moved).is_err());

        let second = opened.registers.list_children(&prefix,
            ChildRequest { limit: std::num::NonZeroUsize::new(2).unwrap(), cursor: Some(cursor) }, &ctx).await.unwrap();
        assert_eq!(second.keys.len(), 1);
        assert_ne!(first.keys, second.keys);
        assert!(matches!(second.tail, ChildTail::End));
        fs::rename(&directory, &moved).unwrap();
    }

    #[tokio::test]
    async fn replacement_and_recreation_never_reuse_the_same_generation() {
        let directory = tempfile::tempdir().unwrap();
        let config = FsConfig::new(directory.path());
        let (one, _) = open_probed(&config, IoRegion::new(rtdb_effects::system::monotonic())).await.unwrap();
        let two = open_store(&config, IoRegion::new(rtdb_effects::system::monotonic())).await.unwrap();
        {
            let _held = one.cas_lock.lock().unwrap();
            let elsewhere = File::open(directory.path().join(CAS_LOCK)).unwrap();
            assert!(matches!(elsewhere.try_lock(), Err(fs::TryLockError::WouldBlock)), "a handle in another process waits");
            assert!(two.cas_lock.cas.try_lock().is_some(), "the other handle owns its own lock");
        }
        assert!(File::open(directory.path().join(CAS_LOCK)).unwrap().try_lock().is_ok());
        let key = ObjectKey::new("registers/state").unwrap();
        let bytes = Bytes::from_static(b"same");
        let CreateOutcome::Created(old) = one.create(&key, bytes.clone()).await.unwrap() else { panic!() };
        let ReplaceOutcome::Replaced(next) = two.replace(&key, &old, bytes.clone()).await.unwrap() else { panic!() };
        assert_ne!(old, next);
        assert_eq!(BlobRetirement::delete_tagged(two.as_ref(), &key, &old).await.unwrap(), DeleteOutcome::Conflict);
        assert_eq!(BlobRetirement::delete_tagged(two.as_ref(), &key, &next).await.unwrap(), DeleteOutcome::Deleted);
        assert_eq!(BlobRetirement::delete_tagged(two.as_ref(), &key, &next).await.unwrap(), DeleteOutcome::Missing);
        let CreateOutcome::Created(current) = one.create(&key, bytes).await.unwrap() else { panic!() };
        assert_ne!(current, old);
        drop((one, two));
        let (reopened, _) = open_probed(&config, IoRegion::new(rtdb_effects::system::monotonic())).await.unwrap();
        assert_eq!(reopened.head(&key, &ReadContext::foreground()).await.unwrap().tag, current);
    }

    #[tokio::test]
    async fn retirement_open_preserves_live_stages_and_completion_identifies_the_exact_publication() {
        let directory = tempfile::tempdir().unwrap();
        let config = FsConfig::new(directory.path());
        let storage_root = StorageRoot::root();
        let opened = config.open(IoRegion::new(rtdb_effects::system::monotonic()), &storage_root).await.unwrap();
        let key = ObjectKey::new("upload").unwrap();
        let bytes = Bytes::from_static(b"same");
        let aborted = opened.immutable.stage(&key, StagePayload::Bytes(bytes.clone())).await.unwrap();
        assert_eq!(opened.immutable.abort(&aborted).await.unwrap(), AbortOutcome::Revoked);
        assert_eq!(opened.immutable.abort(&aborted).await.unwrap(), AbortOutcome::AlreadyEnded { completed: None });
        let active = opened.immutable.stage(&key, StagePayload::Bytes(bytes.clone())).await.unwrap();
        let _retirement = config.open_retirement(IoRegion::new(rtdb_effects::system::monotonic()), &storage_root).await.unwrap();
        let other_writer = config.open(IoRegion::new(rtdb_effects::system::monotonic()), &storage_root).await.unwrap();
        let published = other_writer.immutable.complete_staged(&active, sha256(&bytes), 4).await.unwrap();
        let completed = opened.immutable.completed(&active).await.unwrap().unwrap();
        assert_eq!(completed.tag, published.tag);
        assert_eq!(opened.immutable.completed(&aborted).await.unwrap(), None);
        assert_eq!(
            opened.immutable.abort(&active).await.unwrap(),
            AbortOutcome::AlreadyEnded { completed: Some(completed) }
        );
        assert_eq!(
            opened.immutable.abort(&aborted).await.unwrap(),
            AbortOutcome::AlreadyEnded { completed: None }
        );
        assert!(opened.immutable.complete_staged(&aborted, sha256(&bytes), 4).await.is_err());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn inventory_refuses_in_scope_bad_entries_and_never_opens_siblings() {
        let directory = tempfile::tempdir().unwrap();
        let (store, _) = open_probed(&FsConfig::new(directory.path()), IoRegion::new(rtdb_effects::system::monotonic())).await.unwrap();
        let prefix = ObjectKey::new("inventory").unwrap();
        let ctx = ReadContext::foreground();
        fs::create_dir(directory.path().join("unrelated")).unwrap();
        std::os::unix::fs::symlink("missing", directory.path().join("unrelated/bad")).unwrap();
        for key in ["inventory/a/x", "inventory/a-y", "inventory/z"] {
            store.create(&ObjectKey::new(key).unwrap(), Bytes::from_static(b"x")).await.unwrap();
        }
        let entries = rtdb_blob::list_all(store.as_ref(), Some(&prefix), 1, &ctx).await.unwrap();
        let keys: Vec<_> = entries.iter().map(|meta| meta.key.as_str()).collect();
        assert_eq!(keys, ["inventory/a-y", "inventory/a/x", "inventory/z"]);

        std::os::unix::fs::symlink("missing", directory.path().join("inventory/bad")).unwrap();
        assert!(matches!(store.list_page(Some(&prefix), None, 100, &ctx).await, Err(Error::InvalidKey(_))));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn inventory_does_not_treat_permission_denied_as_absence() {
        use std::{io::ErrorKind, os::unix::fs::PermissionsExt};

        let directory = tempfile::tempdir().unwrap();
        let (store, _) = open_probed(&FsConfig::new(directory.path()), IoRegion::new(rtdb_effects::system::monotonic())).await.unwrap();
        let key = ObjectKey::new("protected/object").unwrap();
        store.create(&key, Bytes::from_static(b"x")).await.unwrap();
        let path = directory.path().join(key.as_str());
        fs::set_permissions(&path, fs::Permissions::from_mode(0)).unwrap();
        let denied = File::open(&path).is_err_and(|error| error.kind() == ErrorKind::PermissionDenied);
        let prefix = ObjectKey::new("protected").unwrap();
        let page = store.list_page(Some(&prefix), None, 100, &ReadContext::foreground()).await;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        if denied {
            assert!(matches!(page, Err(Error::Io { source, .. }) if source.kind() == ErrorKind::PermissionDenied));
        } else {
            assert_eq!(page.unwrap().entries.len(), 1);
        }
    }

    #[tokio::test]
    async fn spaces_staging_and_retirement_work_end_to_end() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = FsConfig::new(dir.path());
        let root = StorageRoot::parse("cell-a").unwrap();
        let opened = cfg.open(IoRegion::new(rtdb_effects::system::monotonic()), &root).await.unwrap();
        let ((units, leases), spaces) = opened.open_units(|units, _, _, leases| Ok::<_, Error>((units, leases))).unwrap();
        let retirement = cfg.open_retirement(IoRegion::new(rtdb_effects::system::monotonic()), &root).await.unwrap();

        // The reservation grants a single conditional fill on the lease mount.
        let held = ObjectKey::new("held-answers/db/0000000000000001/digest").unwrap();
        assert_eq!(leases.namespace(), units.namespace());
        let CreateOutcome::Created(tag) = leases.reserve(&held, [1; 32]).await.unwrap() else { panic!() };
        assert!(matches!(leases.fill(&held, &tag, Bytes::from_static(b"witness")).await.unwrap(), ReplaceOutcome::Replaced(_)));
        assert_eq!(leases.fill(&held, &tag, Bytes::from_static(b"other")).await.unwrap(), ReplaceOutcome::Conflict);
        assert!(dir.path().join("cell-a/leases").join(held.as_str()).is_file());
        assert_eq!(retirement.erase(rtdb_blob::FamilySpace::Lease, &held).await.unwrap(), EraseOutcome::Settled);
        assert!(matches!(leases.head(&held, &ReadContext::foreground()).await, Err(Error::MissingObject(_))));

        let key = ObjectKey::new("segment/01").unwrap();
        let pub1 = units.publish(&key, Bytes::from_static(b"sealed-bytes")).await.unwrap();
        let pub2 = units.publish(&key, Bytes::from_static(b"sealed-bytes")).await.unwrap();
        assert_eq!(pub1.digest, pub2.digest);
        assert!(matches!(
            units.publish(&key, Bytes::from_static(b"conflicting")).await,
            Err(Error::ConflictingObject(_))
        ));
        let ctx = ReadContext::foreground();
        assert_eq!(units.read(&key, Some(0..6), &ctx).await.unwrap(), Bytes::from_static(b"sealed"));

        let staged_key = ObjectKey::new("staged/02").unwrap();
        let token = spaces.immutable.stage(&staged_key, StagePayload::Bytes(Bytes::from_static(b"xyz"))).await.unwrap();
        assert!(matches!(spaces.immutable.read(&staged_key, None, &ctx).await, Err(Error::MissingObject(_))));
        spaces.immutable.abort(&token).await.unwrap();
        assert!(spaces.immutable.complete_staged(&token, sha256(b"xyz"), 3).await.is_err());

        let token2 = spaces.immutable.stage(&staged_key, StagePayload::Bytes(Bytes::from_static(b"xyz"))).await.unwrap();
        spaces.immutable.complete_staged(&token2, sha256(b"xyz"), 3).await.unwrap();
        assert!(spaces.immutable.completed(&token2).await.unwrap().is_some());

        assert_eq!(retirement.erase(rtdb_blob::FamilySpace::Unit, &key).await.unwrap(), EraseOutcome::Settled);
        assert!(matches!(units.read(&key, None, &ctx).await, Err(Error::MissingObject(_))));
    }
}
