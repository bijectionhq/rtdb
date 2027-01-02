//! Local filesystem byte provider leaf implementing `rtdb-blob`'s required-only contract (Pass L §3.1).
//!
//! Opened once from [`FsConfig`], [`IoRegion`], and [`StorageRoot`]: probes directory existence and
//! full-sync durability (`F_FULLFSYNC` on Apple), sweeps uncommitted `.stage/` files, mints an exact
//! [`NamespaceId`] from the canonicalized root, and returns disjoint-prefix handles with
//! [`Locality::LocalFiles`].

use std::{
    fs::{self, File},
    io::{Read, Write},
    ops::Range,
    path::{Path, PathBuf},
    sync::{Arc, Weak},
    time::Duration,
};
#[cfg(any(not(unix), test))]
use std::io::{Seek, SeekFrom};

use async_trait::async_trait;
use bytes::Bytes;
use rtdb_blob::durable::{Barriers, SyncPolicy, Synced, Written};
use bijection_effects::Entropy;
use rtdb_blob::{
    AbortOutcome, BlobMeta, BlobRetirement, BlobStore, ChildCursor, ChildPage, ChildRequest, ChildTail, CreateOutcome,
    DeleteOutcome, EraseOutcome, ExpectedObject, ForkCancellation, ForkReply, ForkUploadId, ForkUploadToken, Holds,
    IoRegion, ListContinuation, ListPage, LocalFile, LocalFiles, Locality, NamespaceId, OpenedProvider,
    ProviderProfile, ReadContext, ReplaceOutcome, RetirementHandle, StageExpiry, StagePayload, Tag, TaggedObject, UploadToken,
    Versioning, sha256,
};
use rtdb_unit_contract::{ObjectKey, StorageRoot, error::{Error, Result}};
use rtdb_storage_encoding::page::{Page, PageSize};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    directory_io::{optional_path, require_read_caller},
    durability::{AppleSync, Publication, probe_full_sync, sync_directory, sync_file},
    names::{Custody, RootGuard, RootLock},
    object_metadata,
    settled::{
        self, InventoryVisit, Prefix, PublicationStep, Step, TagState, Unsettled, checked_range_len,
        child_cursor_matches, child_interrupted, child_page_limit, fork_candidate,
        inventory_visit, is_hidden_inventory_name, read_capacity,
        read_step, same_tag, tag_state, transfer_split,
    },
};

const STAGE_DIR: &str = ".stage";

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
        entropy: Arc<dyn Entropy>,
        storage_root: &StorageRoot,
    ) -> Result<OpenedProvider> {
        let clock = Arc::clone(io.monotonic());
        let (store, profile) = open_probed(self, io, Arc::clone(&entropy)).await?;
        let leases = store.ephemeral();
        OpenedProvider::from_probed(clock, entropy, profile, store, leases, storage_root)
    }

    /// Opens the retirement handle for pass D's collector over the same probed filesystem namespace.
    pub async fn open_retirement(
        &self,
        io: Arc<IoRegion>,
        entropy: Arc<dyn Entropy>,
        storage_root: &StorageRoot,
    ) -> Result<RetirementHandle> {
        let store = open_store(self, io, entropy).await?;
        let root = store.root.clone();
        let apple_sync = store.apple_sync;
        store.io.run(&ReadContext::foreground(), move || probe_full_sync(&root, apple_sync)).await?;
        RetirementHandle::new(store, storage_root)
    }
}

/// Passive filesystem byte store implementing [`BlobStore`], [`BlobRetirement`], and [`LocalFiles`].
pub struct FsBlobStore {
    root: Arc<PathBuf>,
    namespace: NamespaceId,
    io: Arc<IoRegion>,
    entropy: Arc<dyn Entropy>,
    apple_sync: AppleSync,
    cas_lock: Arc<RootLock>,
    custody: Custody,
}

/// A handle on `config`'s root that leaves its stage alone.
async fn open_store(config: &FsConfig, io: Arc<IoRegion>, entropy: Arc<dyn Entropy>) -> Result<Arc<FsBlobStore>> {
    let root = canonical_root(config, &io).await?;
    let held = root.clone();
    let apple_sync = config.apple_sync;
    let lock = io.run(&ReadContext::foreground(), move || RootLock::open(&held, apple_sync)).await?;
    Ok(FsBlobStore::held(config, io, entropy, root, lock))
}

impl FsBlobStore {
    fn held(config: &FsConfig, io: Arc<IoRegion>, entropy: Arc<dyn Entropy>, root: PathBuf, lock: RootLock) -> Arc<Self> {
        let namespace = NamespaceId::from_probe(format!("fs:{}", root.display()));
        Arc::new(Self {
            root: Arc::new(root), namespace, io, entropy, apple_sync: config.apple_sync, cas_lock: Arc::new(lock),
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
            entropy: Arc::clone(&self.entropy),
            apple_sync: self.apple_sync,
            cas_lock: Arc::clone(&self.cas_lock),
            custody: Custody::Ephemeral,
        })
    }

    /// Keep the file, the observation of its tag and any body read in the same admitted worker.
    async fn observe_tagged<T: Send + 'static>(
        &self, key: &ObjectKey, ctx: &ReadContext, read: impl FnOnce(TaggedFile<'_>) -> Result<T> + Send + 'static,
    ) -> Result<Option<T>> {
        let root = Arc::clone(&self.root);
        let key = key.clone();
        let caller = Arc::new(());
        let worker = Arc::downgrade(&caller);
        let custody = self.custody;
        let lock = Arc::clone(&self.cas_lock);
        self.io.run(ctx, move || {
            let path = root.join(key.as_str());
            TaggedFile::open(&lock, custody, &key, &path, &worker)?.map(read).transpose()
        }).await
    }
}

/// A name that no other object or stage has.
fn drawn(entropy: &dyn Entropy) -> Result<Uuid> {
    Ok(Uuid::from_bytes(rtdb_effects::entropy::uuid_from(entropy).map_err(|_| rtdb_value::errors::entropy_failed())?))
}

async fn canonical_root(config: &FsConfig, io: &IoRegion) -> Result<PathBuf> {
    let path = config.root.clone();
    let canonical = io.run(&ReadContext::foreground(), move || {
        let meta = optional_path(&path, fs::metadata(&path))?.ok_or_else(||
            Error::probe_refused("store-fs", format!("storage root {} does not exist", path.display()))
        )?;
        if !meta.is_dir() {
            return Err(Error::probe_refused("store-fs", format!("storage root {} is not a directory", path.display())));
        }
        fs::canonicalize(&path).map_err(|error| Error::io(&path, error))
    }).await?;
    Ok(canonical)
}

async fn open_probed(
    config: &FsConfig,
    io: Arc<IoRegion>,
    entropy: Arc<dyn Entropy>,
) -> Result<(Arc<FsBlobStore>, ProviderProfile)> {
    let root = canonical_root(config, &io).await?;
    let held = root.clone();
    let apple_sync = config.apple_sync;
    let probe = drawn(entropy.as_ref())?;
    let (durability, lock) = io.run(&ReadContext::foreground(), move || {
        let durability = probe_full_sync(&held, apple_sync)?;
        let metadata_probe = tempfile::NamedTempFile::new_in(&held).map_err(|error| Error::io(&held, error))?;
        object_metadata::write(metadata_probe.as_file(), metadata_probe.path(), probe, [0; 32])?;
        let lock = RootLock::open_sweeping(&held, apple_sync, || sweep_stage_dir(&held, apple_sync))?;
        Ok((durability, lock))
    }).await?;
    let store = FsBlobStore::held(config, io, entropy, root, lock);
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
struct Staged<M: Barriers> {
    file: Synced<M>,
    digest: [u8; 32],
    size: u64,
    /// Removes the temporary name when it goes.
    _temporary: tempfile::TempPath,
}

/// Writes `payload` with its metadata and syncs it, for the name `live` on `media`.
fn prepare_stage<M: Barriers>(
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
    let StagePayload(bytes) = payload;
    if let Some(mid) = transfer_split(rtdb_buggify::buggify!("store_fs::flush_stage_prefix"), bytes.len()) {
        let (prefix, tail) = bytes.split_at(mid);
        staged.write_all(prefix).map_err(|error| Error::io(staged.path(), error))?;
        staged.as_file().sync_data().map_err(|error| Error::io(staged.path(), error))?;
        staged.write_all(tail).map_err(|error| Error::io(staged.path(), error))?;
    } else {
        staged.write_all(&bytes).map_err(|error| Error::io(staged.path(), error))?;
    }
    let (digest, size) = (sha256(&bytes), bytes.len() as u64);
    object_metadata::write(staged.as_file(), staged.path(), generation, digest)?;
    Ok((staged, digest, size))
}

fn stage_path(root: &Path, stage_id: Uuid) -> PathBuf {
    root.join(STAGE_DIR).join(stage_id.simple().to_string())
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

/// The refusal of an upload that has no staged file any more. The file goes only when the upload ends, and the caller may rely
/// on that end only once it is synced.
fn ended(root: &Path, what: String, apple_sync: AppleSync) -> Error {
    let stage = root.join(STAGE_DIR);
    match sync_directory(&stage, apple_sync) {
        Ok(()) => Error::Closed(what),
        Err(error) => Error::io(&stage, error),
    }
}

/// The handles of a staged upload and of a fork upload.
const STAGED_UPLOAD: &[u8] = rtdb_storage_encoding::format_tag::named(b"rtdb/fs-upload/v1\0");
const FORK_UPLOAD: &[u8] = rtdb_storage_encoding::format_tag::named(b"rtdb/fs-fork-upload/v1\0");

fn fork_stage_id(token: &ForkUploadToken, namespace: &NamespaceId) -> Result<Uuid> {
    token.verify_namespace(namespace)?;
    token.body(FORK_UPLOAD)
        .and_then(|body| Uuid::from_slice(body).ok())
        .ok_or_else(|| Error::Unsent("invalid filesystem fork handle".into()))
}

/// What has the name `prefix`. `None`: nothing, as the directory shows that is given with it.
fn inventory_kind(lock: &RootLock, prefix: &ObjectKey) -> Result<(PathBuf, Option<fs::FileType>)> {
    let (mut path, remaining) = lock.inventory_start(prefix);
    let mut components = remaining.split('/').peekable();
    while let Some(component) = components.next() {
        path.push(component);
        let observed = optional_path(&path, fs::symlink_metadata(&path))?
            .map(|meta| (meta.file_type(), meta.is_file(), meta.is_dir()));
        match settled::prefix_step(observed, components.peek().is_none()) {
            Prefix::Done(kind) => {
                if !path.pop() { return Err(Error::InvalidKey(prefix.to_string())); }
                return Ok((path, kind));
            }
            Prefix::Descend => {}
            Prefix::Reject => return Err(Error::InvalidKey(prefix.to_string())),
        }
    }
    Ok((path, None))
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

/// Bound the number of consecutive metadata reads that can exclude a publisher.
const INVENTORY_GROUP: usize = 32;

impl Inventory<'_> {
    fn objects(&mut self, keys: &mut Vec<ObjectKey>) -> Result<()> {
        if keys.is_empty() { return Ok(()); }
        require_read_caller(self.caller)?;
        let mut guard = self.cas_lock.lock(self.custody)?;
        self.entries = guard.inventory_files(keys, self.caller, std::mem::take(&mut self.entries))?;
        drop(guard);
        keys.clear();
        Ok(())
    }

    fn directory(&mut self, key: Option<&ObjectKey>) -> Result<()> {
        require_read_caller(self.caller)?;
        let path = key.map_or_else(|| self.root.to_owned(), |key| self.root.join(key.as_str()));
        // A replacement changes the directory entry. Keep each enumeration stable
        // through readdir, then release before recursing or acquiring the metadata lock.
        let mut guard = self.cas_lock.lock(self.custody)?;
        let Some(children) = optional_path(&path, fs::read_dir(&path))? else {
            return guard.settle(&path, Unsettled::new((), false, Step::Before));
        };
        let ordered = self.read_directory_entries(&path, key.is_none(), children)?;
        let mut ordered = guard.settle(&path, Unsettled::new(ordered, true, Step::Before))?;
        drop(guard);
        let mut name = key.map_or_else(String::new, |parent| format!("{parent}/"));
        let prefix = name.len();
        if self.after.is_some() {
            ordered.retain(|(suffix, kind)| {
                name.truncate(prefix);
                name.push_str(suffix);
                !matches!(self.visit_action(&name, *kind), InventoryVisit::Skip)
            });
        }

        // A flat directory needs only this page and its lookahead in order.
        // Empty subdirectories or vanished objects may make it necessary to visit the rest.
        let needed = (self.bound - self.entries.len()).min(ordered.len());
        if needed < ordered.len() {
            ordered.select_nth_unstable_by(needed, |a, b| a.0.cmp(&b.0));
        }
        let (first, rest) = ordered.split_at_mut(needed);
        let mut files = Vec::new();
        for batch in [first, rest] {
            if self.entries.len() >= self.bound { break; }
            batch.sort_unstable_by(|a, b| a.0.cmp(&b.0));
            for (suffix, kind) in batch {
                name.truncate(prefix);
                name.push_str(suffix);
                if !self.visit_one(&name, *kind, &mut files)? { return Ok(()); }
            }
            self.objects(&mut files)?;
        }
        Ok(())
    }

    fn read_directory_entries(
        &self, path: &Path, at_root: bool, children: fs::ReadDir,
    ) -> Result<Vec<(String, fs::FileType)>> {
        let mut ordered = Vec::new();
        for entry in children {
            require_read_caller(self.caller)?;
            let entry = entry.map_err(|error| Error::io(path, error))?;
            let Some(mut name) = inventory_name(&entry, at_root)? else { continue };
            let kind = entry.file_type().map_err(|error| Error::io(entry.path(), error))?;
            if kind.is_dir() { name.push('/'); }
            ordered.push((name, kind));
        }
        Ok(ordered)
    }

    fn visit_action(&self, name: &str, kind: fs::FileType) -> InventoryVisit {
        let (at_or_before, contains_cursor) = self.after.map_or((false, false), |after| {
            (name <= after, after.starts_with(name))
        });
        inventory_visit(self.entries.len(), self.bound, at_or_before, contains_cursor, kind.is_dir(), kind.is_file())
    }

    fn visit_one(&mut self, name: &str, kind: fs::FileType, files: &mut Vec<ObjectKey>) -> Result<bool> {
        match self.visit_action(name, kind) {
            InventoryVisit::Stop => return Ok(false),
            InventoryVisit::Skip => {}
            InventoryVisit::Directory => {
                self.objects(files)?;
                self.directory(Some(&ObjectKey::new(name.trim_end_matches('/'))?))?;
            }
            InventoryVisit::Object => {
                match ObjectKey::new(name) {
                    Ok(key) => files.push(key),
                    Err(error) => {
                        self.objects(files)?;
                        return Err(error);
                    }
                }
                if files.len() == INVENTORY_GROUP.min(self.bound - self.entries.len()) { self.objects(files)?; }
            }
            InventoryVisit::Invalid => {
                self.objects(files)?;
                return Err(Error::InvalidKey(name.to_owned()));
            }
        }
        Ok(true)
    }

    fn list_prefix(&mut self, prefix: ObjectKey) -> Result<()> {
        let (directory, kind) = inventory_kind(self.cas_lock, &prefix)?;
        match kind.map(|kind| (kind.is_dir(), kind.is_file(), kind)) {
            Some((true, _, _)) => self.directory(Some(&prefix)),
            Some((false, true, kind)) => {
                let mut files = Vec::new();
                self.visit_one(prefix.as_str(), kind, &mut files)?;
                self.objects(&mut files)
            }
            Some((false, false, _)) => Err(Error::InvalidKey(prefix.to_string())),
            None => self.cas_lock.confirm_absence(&directory, self.custody),
        }
    }
}

fn inventory_name(entry: &fs::DirEntry, at_root: bool) -> Result<Option<String>> {
    let name = entry.file_name().into_string().map_err(|_| Error::InvalidKey(entry.path().display().to_string()))?;
    if is_hidden_inventory_name(name.starts_with('.'), at_root, name == rtdb_storage_encoding::object::path::KEY_HOME_PREFIX) {
        return Ok(None);
    }
    Ok(Some(name))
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

fn check_matching_tag(guard: &mut RootGuard<'_>, key: &ObjectKey, tag: &Tag, step: Step) -> Result<TagState<BlobMeta>> {
    let caller = Arc::new(());
    let observed = match guard.meta(key, &Arc::downgrade(&caller), step) {
        Ok(meta) => Some((same_tag(&meta.tag.0, &tag.0), meta)),
        Err(Error::MissingObject(_)) => None,
        Err(error) => return Err(error),
    };
    Ok(tag_state(observed))
}

fn stage_replacement<'a>(
    custody: Custody, root: &'a Path, apple_sync: AppleSync, dest: &Path, generation: Uuid, bytes: &Bytes,
) -> Result<Option<Staged<Publication<'a>>>> {
    match custody {
        Custody::Durable => {
            let objects = Publication { root, apple_sync };
            prepare_stage(objects, dest, root, generation, StagePayload(bytes.clone())).map(Some)
        }
        Custody::Ephemeral => Ok(None),
    }
}

fn publish_replacement(
    guard: &mut RootGuard<'_>, action: PublicationStep<Staged<Publication<'_>>>, dest: &Path,
    key: &ObjectKey, generation: Uuid, bytes: &Bytes,
) -> Result<ReplaceOutcome> {
    match action {
        PublicationStep::Conflict => return Ok(ReplaceOutcome::Conflict),
        PublicationStep::Durable(staged) => guard.replace(key, staged.file)?,
        PublicationStep::Ephemeral => write_ephemeral_replacement(dest, key, generation, bytes)?,
    }
    Ok(ReplaceOutcome::Replaced(object_metadata::tag(generation)))
}

fn write_ephemeral_replacement(dest: &Path, key: &ObjectKey, generation: Uuid, bytes: &Bytes) -> Result<()> {
    // Switch the reservation to a new, empty inode before writing any payload.
    // Even a process death with another root holder leaves no unlisted payload in .stage.
    let parent = dest.parent().ok_or_else(|| Error::InvalidKey(key.to_string()))?;
    let empty = tempfile::NamedTempFile::new_in(parent).map_err(|error| Error::io(parent, error))?;
    object_metadata::write(empty.as_file(), empty.path(), generation, sha256(bytes))?;
    #[cfg_attr(not(test), expect(clippy::disallowed_methods, reason = "an ephemeral object may be lost, and a lease write takes no barrier"))]
    let mut file = empty.persist(dest).map_err(|error| Error::io(dest, error.error))?;
    file.write_all(bytes).map_err(|error| Error::io(dest, error).after_change())
}

fn read_whole_file(file: &mut File, path: &Path, length: u64) -> Result<Bytes> {
    let mut buf = Vec::with_capacity(read_capacity(length));
    file.read_to_end(&mut buf).map_err(|error| Error::io(path, error))?;
    Ok(Bytes::from(buf))
}

fn read_file_range(file: &mut File, path: &Path, key: &ObjectKey, range: Range<u64>, length: u64) -> Result<Bytes> {
    let invalid = || Error::InvalidRange { key: key.to_string(), start: range.start, end: range.end, length };
    let count = checked_range_len(range.start, range.end, length).ok_or_else(invalid)?;
    #[cfg(unix)]
    let read = |offset, buf: &mut [u8]| {
        use std::os::unix::fs::FileExt;
        file.read_exact_at(buf, offset)
    };
    #[cfg(not(unix))]
    let mut read = {
        file.seek(SeekFrom::Start(range.start)).map_err(|error| Error::io(path, error))?;
        |_, buf: &mut [u8]| file.read_exact(buf)
    };
    let mut buf = vec![0u8; count];
    if let Some(mid) = transfer_split(rtdb_buggify::buggify!("store_fs::split_range_read"), count) {
        let (first, rest) = buf.split_at_mut(mid);
        read(range.start, first).map_err(|error| Error::io(path, error))?;
        read(range.start + mid as u64, rest).map_err(|error| Error::io(path, error))?;
    } else {
        read(range.start, &mut buf).map_err(|error| Error::io(path, error))?;
    }
    Ok(Bytes::from(buf))
}

struct TaggedFile<'a> {
    file: File,
    meta: BlobMeta,
    path: &'a Path,
    worker: &'a Weak<()>,
}

impl<'a> TaggedFile<'a> {
    fn open(lock: &RootLock, custody: Custody, key: &ObjectKey, path: &'a Path, worker: &'a Weak<()>) -> Result<Option<Self>> {
        // Windows opens the metadata stream by name. Exclude replacement until it belongs to this file.
        #[cfg(windows)]
        let mut guard = lock.lock(custody)?;
        #[cfg(windows)]
        let opened = guard.find(key, worker, Step::Before)?;
        #[cfg(not(windows))]
        let opened = lock.find(key, worker, custody)?;
        let Some(file) = opened else { return Ok(None) };
        let meta = object_metadata::read(&file, path, key)?;
        require_read_caller(worker)?;
        Ok(Some(Self { file, meta, path, worker }))
    }

    fn read(mut self) -> Result<(Bytes, Tag)> {
        let bytes = read_all_interruptible(&mut self.file, self.path, self.worker, self.meta.size)?;
        Ok((bytes, self.meta.tag))
    }
}

fn read_all_interruptible(file: &mut impl Read, path: &Path, worker: &Weak<()>, length: u64) -> Result<Bytes> {
    // Length is a reservation hint. Only EOF ends the read, including when a file has changed size.
    let mut bytes = Vec::with_capacity(read_capacity(length).min(rtdb_blob::WHOLE_OBJECT_BYTES));
    const CHUNK: usize = 16 * 1024;
    let mut interrupt = rtdb_buggify::buggify!("store_fs::interrupt_tagged_read");
    loop {
        require_read_caller(worker)?;
        let read = if std::mem::take(&mut interrupt) {
            Err(std::io::ErrorKind::Interrupted.into())
        } else {
            file.by_ref().take(CHUNK as u64).read_to_end(&mut bytes)
        };
        let step = read_step(read.map_err(|error| (error.kind() == std::io::ErrorKind::Interrupted, error)));
        let Some(n) = settled::read_progress(step).map_err(|error| Error::io(path, error))? else { break };
        // A short read_to_end already saw EOF before reaching the limit.
        // Some(0) is an interruption and must retry.
        if n != 0 && n < CHUNK { break; }
    }
    require_read_caller(worker)?;
    Ok(Bytes::from(bytes))
}

fn open_child_cursor(
    namespace: &NamespaceId, prefix: &ObjectKey, cursor: Option<ChildCursor>,
) -> Result<Option<(crate::member_directory::Directory, bool)>> {
    let Some(cursor) = cursor else { return Ok(None) };
    let ChildCursor::Local(cursor) = cursor else { return Err(Error::InvalidKey(prefix.to_string())) };
    let cursor = cursor.downcast::<ChildDirectory>().map_err(|_| Error::InvalidKey(prefix.to_string()))?;
    if !child_cursor_matches(cursor.namespace == *namespace, cursor.prefix == *prefix) {
        return Err(Error::InvalidKey(prefix.to_string()));
    }
    Ok(Some((cursor.entries, cursor.interrupted)))
}

fn parse_child_entry(
    entries: &crate::member_directory::Directory, entry: crate::member_directory::Entry, prefix: &ObjectKey,
) -> Option<ObjectKey> {
    let regular = matches!(entries.is_regular(&entry), Ok(true));
    let name = entry.name();
    let name = name.to_str()?;
    let name = settled::child_name(regular, ObjectKey::valid_component(name), name)?;
    ObjectKey::new(format!("{}/{}", prefix.as_str(), name)).ok()
}

fn record_child(page: &mut ChildPage, child: Option<ObjectKey>) {
    match child {
        Some(key) => page.keys.push(key),
        None => page.unreadable += 1,
    }
}

fn child_tail(missing: bool, certified: bool, prior: bool) -> ChildTail {
    if settled::child_end(missing, certified, prior) { ChildTail::End } else { ChildTail::Unknown }
}

fn collect_child_page(
    root: &Path, prefix: ObjectKey, namespace: NamespaceId, limit: usize, worker: &Weak<()>,
    mut entries: crate::member_directory::Directory, prior_interruption: bool,
) -> Result<ChildPage> {
    let mut page = empty_children(ChildTail::Unknown);
    for _ in 0..limit {
        require_read_caller(worker)?;
        match entries.next(worker) {
            Ok(Some(entry)) => {
                require_read_caller(worker)?;
                record_child(&mut page, parse_child_entry(&entries, entry, &prefix));
            }
            Ok(None) => {
                let certified = entries.certifies_complete(root, &prefix, worker);
                page.tail = child_tail(page.missing_names, certified, prior_interruption);
                return Ok(page);
            }
            Err(_read_error) => page.missing_names = true,
        }
    }
    let interrupted = child_interrupted(prior_interruption, page.missing_names);
    page.tail = ChildTail::More(ChildCursor::Local(Box::new(ChildDirectory { namespace, prefix, entries, interrupted })));
    Ok(page)
}

fn open_staged_for_complete(root: &Path, key: &ObjectKey, generation: Uuid, apple_sync: AppleSync) -> Result<File> {
    let staged = stage_path(root, generation);
    File::options().write(true).open(&staged).map_err(|error| {
        if error.kind() == std::io::ErrorKind::NotFound {
            ended(root, format!("staged upload for {key} was aborted or already ended"), apple_sync)
        } else {
            Error::io(&staged, error)
        }
    })
}

fn check_fork_payload(file: &mut File, path: &Path, key: &ObjectKey, expected: ExpectedObject, meta: BlobMeta) -> Result<Option<BlobMeta>> {
    use sha2::{Digest, Sha256};

    let mut digest = Sha256::new();
    let size = std::io::copy(file, &mut digest).map_err(|error| Error::io(path, error))?;
    let valid = expected.check(key, digest.finalize().into(), size).is_ok();
    Ok(settled::accepted_payload(meta, valid))
}

fn create_outcome(created: bool, tag: Tag) -> CreateOutcome {
    match settled::created_tag(created, tag) {
        Some(tag) => CreateOutcome::Created(tag),
        None => CreateOutcome::Occupied,
    }
}

fn read_object(mut file: File, path: &Path, key: &ObjectKey, range: Option<Range<u64>>) -> Result<Bytes> {
    let length = file.metadata().map_err(|error| Error::io(path, error))?.len();
    match range {
        None => read_whole_file(&mut file, path, length),
        Some(range) => read_file_range(&mut file, path, key, range, length),
    }
}

fn missing_children() -> ChildPage {
    let tail = if cfg!(any(target_os = "linux", target_vendor = "apple", windows)) {
        ChildTail::End
    } else {
        ChildTail::Unknown
    };
    empty_children(tail)
}

fn empty_children(tail: ChildTail) -> ChildPage {
    ChildPage { keys: Vec::new(), child_prefixes: Vec::new(), unreadable: 0, missing_names: false, tail }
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
        let generation = drawn(self.entropy.as_ref())?;
        self.io.run(&ReadContext::foreground(), move || {
            #[cfg(test)]
            let _barrier = (custody == Custody::Ephemeral).then(crate::durability::NoLeaseBarrier::start);
            let dest = root.join(key.as_str());
            let created = match custody {
                Custody::Durable => {
                    let objects = Publication { root: &root, apple_sync };
                    let staged = prepare_stage(objects, &dest, &root, generation, StagePayload(bytes))?;
                    lock.lock(custody)?.create(&key, staged.file)?
                }
                Custody::Ephemeral => {
                    let (staged, _, _) = write_stage(&root, generation, StagePayload(bytes))?;
                    let _guard = lock.lock(custody)?;
                    link_unsynced(staged.path(), &dest)?
                }
            };
            Ok(create_outcome(created, object_metadata::tag(generation)))
        }).await
    }

    async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> Result<ReplaceOutcome> {
        if rtdb_buggify::buggify!("store_fs::delay_replace") {
            rtdb_effects::yield_now().await;
        }
        let root = self.root.clone();
        let key = key.clone();
        let tag = tag.clone();
        let apple_sync = self.apple_sync;
        let lock = self.cas_lock.clone();
        let custody = self.custody;
        let generation = drawn(self.entropy.as_ref())?;
        self.io.run(&ReadContext::foreground(), move || {
            #[cfg(test)]
            let _barrier = (custody == Custody::Ephemeral).then(crate::durability::NoLeaseBarrier::start);
            let dest = root.join(key.as_str());
            let durable = stage_replacement(custody, &root, apple_sync, &dest, generation, &bytes)?;
            let mut guard = lock.lock(custody)?;
            let current = check_matching_tag(&mut guard, &key, &tag, Step::Before)?.matching().is_some();
            let action = settled::publish_stage(current, durable);
            publish_replacement(&mut guard, action, &dest, &key, generation, &bytes)
        }).await
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<DeleteOutcome> {
        let key = key.clone();
        let tag = tag.clone();
        let lock = Arc::clone(&self.cas_lock);
        let ctx = ReadContext::foreground();
        self.io
            .run(&ctx, move || {
                // The end of a lease is promised like that of any other object.
                let mut guard = lock.lock(Custody::Durable)?;
                match check_matching_tag(&mut guard, &key, &tag, Step::After)? {
                    TagState::Current(_) => {
                        Ok(if guard.remove(&key)? { DeleteOutcome::Deleted } else { DeleteOutcome::Missing })
                    }
                    TagState::Conflict => Ok(DeleteOutcome::Conflict),
                    TagState::Missing => Ok(DeleteOutcome::Missing),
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
        if rtdb_buggify::buggify!("store_fs::delay_read_open") {
            rtdb_effects::yield_now().await;
        }
        let root = Arc::clone(&self.root);
        let key = key.clone();
        let caller = Arc::new(());
        let worker = Arc::downgrade(&caller);
        let custody = self.custody;
        let lock = self.cas_lock.clone();
        self.io
            .run(ctx, move || {
                let path = root.join(key.as_str());
                let file = lock.find(&key, &worker, custody)?
                    .ok_or_else(|| Error::MissingObject(key.to_string()))?;
                read_object(file, &path, &key, range)
            })
            .await
    }

    async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<BlobMeta> {
        let key = key.clone();
        let caller = Arc::new(());
        let worker = Arc::downgrade(&caller);
        let custody = self.custody;
        let lock = self.cas_lock.clone();
        let root = Arc::clone(&self.root);
        self.io.run(ctx, move || {
            let path = root.join(key.as_str());
            TaggedFile::open(&lock, custody, &key, &path, &worker)?
                .map(|held| held.meta).ok_or_else(|| Error::MissingObject(key.to_string()))
        }).await
    }

    async fn get_tagged(
        &self,
        key: &ObjectKey,
        ctx: &ReadContext,
    ) -> Result<Option<(Bytes, Tag)>> {
        self.observe_tagged(key, ctx, |held| held.read()).await
    }

    async fn get_if_changed(&self, key: &ObjectKey, known: &Tag, ctx: &ReadContext) -> Result<TaggedObject> {
        let known = known.clone();
        let observed = self.observe_tagged(key, ctx, move |held| {
            let same = same_tag(&held.meta.tag.0, &known.0);
            match settled::changed_file(same, held) {
                None => Ok(TaggedObject::Unchanged),
                Some(file) => {
                    let (bytes, tag) = file.read()?;
                    Ok(TaggedObject::Changed(bytes, tag))
                }
            }
        }).await?;
        Ok(observed.unwrap_or(TaggedObject::Missing))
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
                Some(prefix) => inventory.list_prefix(prefix)?,
            }
            let page = Page::cut(inventory.entries, size);
            let next = page.resume().map(|last| ListContinuation::new(last.key.as_str()));
            Ok(ListPage { entries: page.into_items(), next })
        }).await
    }

    async fn list_children(
        &self, prefix: &ObjectKey, request: ChildRequest, ctx: &ReadContext,
    ) -> Result<ChildPage> {
        let limit = child_page_limit(request.limit.get(), rtdb_blob::DEFAULT_LIST_PAGE_LIMIT);
        let cursor = open_child_cursor(&self.namespace, prefix, request.cursor)?;
        let root = Arc::clone(&self.root);
        let prefix = prefix.clone();
        let namespace = self.namespace.clone();
        let caller = Arc::new(());
        let worker = Arc::downgrade(&caller);
        let custody = self.custody;
        let lock = self.cas_lock.clone();
        self.io.run(ctx, move || {
            require_read_caller(&worker)?;
            let path = root.join(prefix.as_str());
            // The names of a page were read before this. So each change that they show is one that the sync covers.
            let settled = |page: ChildPage, found| lock.lock(custody)?.settle(&path, Unsettled::new(page, found, Step::Before));
            let (entries, interrupted) = match cursor {
                Some(held) => held,
                None => match crate::member_directory::Directory::open(&root, &prefix, &worker)? {
                    Some(entries) => (entries, false),
                    None => return settled(missing_children(), false),
                },
            };
            let page = collect_child_page(&root, prefix, namespace, limit, &worker, entries, interrupted)?;
            settled(page, true)
        }).await
    }

    async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> Result<UploadToken> {
        let root = self.root.clone();
        let namespace = self.namespace.clone();
        let key = key.clone();
        let apple_sync = self.apple_sync;
        let lock = self.cas_lock.clone();
        if rtdb_buggify::buggify!("store_fs::delay_stage_flush") {
            rtdb_effects::yield_now().await;
        }
        let generation = drawn(self.entropy.as_ref())?;
        self.io.run(&ReadContext::foreground(), move || {
            let path = stage_path(&root, generation);
            let staged = prepare_stage(SyncPolicy::from(apple_sync), &path, &root, generation, payload)?;
            let _guard = lock.lock(Custody::Durable)?;
            let failed = |error| Error::io(&path, error);
            let published = staged.file.publish_new().map_err(failed)?
                .ok_or_else(|| failed(std::io::ErrorKind::AlreadyExists.into()))?;
            published.settle().map_err(failed)?;
            Ok(UploadToken::mint(namespace, key, STAGED_UPLOAD, generation.as_bytes()))
        }).await
    }

    async fn complete(&self, token: &UploadToken) -> Result<CreateOutcome> {
        let generation = decode_token(token, &self.namespace)?;
        let root = self.root.clone();
        let key = token.key().clone();
        let apple_sync = self.apple_sync;
        let lock = self.cas_lock.clone();
        if rtdb_buggify::buggify!("store_fs::delay_stage_link") {
            rtdb_effects::yield_now().await;
        }
        self.io.run(&ReadContext::foreground(), move || {
            let mut guard = lock.lock(Custody::Durable)?;
            let dest = root.join(key.as_str());
            let tag = object_metadata::tag(generation);
            if check_matching_tag(&mut guard, &key, &tag, Step::After)?.matching().is_some() {
                abort_stage(&root, generation, apple_sync).map_err(Error::after_change)?;
                return Ok(CreateOutcome::Created(tag));
            }
            let staged = stage_path(&root, generation);
            let file = open_staged_for_complete(&root, &key, generation, apple_sync)?;
            // `stage` synced these bytes. No state outlives the call that made it, so this one syncs the unchanged file again.
            let objects = Publication { root: &root, apple_sync };
            let synced = Written::<Publication<'_>>::opened(objects, &staged, &dest, file)
                .sync()
                .map_err(|error| Error::io(&staged, error))?;
            let created = guard.create(&key, synced)?;
            abort_stage(&root, generation, apple_sync).map_err(Error::after_change)?;
            Ok(create_outcome(created, tag))
        }).await
    }

    async fn abort(&self, token: &UploadToken) -> Result<AbortOutcome> {
        let generation = decode_token(token, &self.namespace)?;
        let root = self.root.clone();
        let key = token.key().clone();
        let apple_sync = self.apple_sync;
        let lock = self.cas_lock.clone();
        self.io.run(&ReadContext::foreground(), move || {
            let mut guard = lock.lock(Custody::Durable)?;
            if abort_stage(&root, generation, apple_sync)? {
                return Ok(AbortOutcome::Revoked);
            }
            let tag = object_metadata::tag(generation);
            let completed = check_matching_tag(&mut guard, &key, &tag, Step::Before)?.matching();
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
            let mut guard = lock.lock(Custody::Durable)?;
            let tag = object_metadata::tag(generation);
            let completed = check_matching_tag(&mut guard, &key, &tag, Step::Before)?.matching();
            if completed.is_some() {
                let staged = stage_path(&root, generation);
                if optional_path(&staged, fs::metadata(&staged))?.is_some() {
                    abort_stage(&root, generation, apple_sync)?;
                }
            }
            Ok(completed)
        }).await
    }

    async fn allocate_fork(&self, key: &ObjectKey, id: ForkUploadId, _size: u64) -> Result<ForkUploadToken> {
        let stage_id = drawn(self.entropy.as_ref())?;
        let root = self.root.clone();
        let apple_sync = self.apple_sync;
        let lock = self.cas_lock.clone();
        self.io.run(&ReadContext::foreground(), move || {
            let _guard = lock.lock(Custody::Durable)?;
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
            let mut guard = lock.lock(Custody::Durable)?;
            let marker = stage_path(&root, stage_id);
            fs::metadata(&marker).map_err(|error| {
                if error.kind() == std::io::ErrorKind::NotFound {
                    ended(&root, format!("fork upload for {key} was cancelled"), apple_sync)
                } else {
                    Error::io(&marker, error)
                }
            })?;
            let created = guard.create(&key, staged.file)?;
            abort_stage(&root, stage_id, apple_sync).map_err(Error::after_change)?;
            Ok(if created { CreateOutcome::Created(object_metadata::tag(stage_id)) } else { CreateOutcome::Occupied })
        }).await.map(|outcome| token.reply(expected, outcome))
    }

    async fn cancel_fork(&self, token: &ForkUploadToken) -> Result<ForkReply<ForkCancellation, ()>> {
        let stage_id = fork_stage_id(token, &self.namespace)?;
        let root = self.root.clone();
        let lock = self.cas_lock.clone();
        let apple_sync = self.apple_sync;
        let _ = self.io.run(&ReadContext::foreground(), move || {
            let _guard = lock.lock(Custody::Durable)?;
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
                let path = root.join(key.as_str());
                let caller = Arc::new(());
                let mut guard = lock.lock(Custody::Durable)?;
                let Some(mut file) = guard.find(&key, &Arc::downgrade(&caller), Step::Before)? else { return Ok(None) };
                let meta = object_metadata::read(&file, &path, &key)?;
                if !fork_candidate(&meta.tag.0, &object_metadata::tag(stage_id).0, expected.length, meta.size) {
                    return Ok(None);
                }
                // This handle pins the generation observed under the lock. A replacement publishes a new inode.
                drop(guard);
                check_fork_payload(&mut file, &path, &key, expected, meta)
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
        let key = key.clone();
        let ctx = ReadContext::background();
        let lock = self.cas_lock.clone();
        self.io.run(&ctx, move || lock.lock(Custody::Durable)?.remove(&key).map(|_| EraseOutcome::Settled)).await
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
        let caller = Arc::new(());
        let worker = Arc::downgrade(&caller);
        let custody = self.custody;
        let lock = self.cas_lock.clone();
        self.io
            .run(&ctx, move || {
                let file = lock.find(&key, &worker, custody)?
                    .ok_or_else(|| Error::MissingObject(key.to_string()))?;
                let length = file.metadata().map_err(|error| Error::io(root.join(key.as_str()), error))?.len();
                Ok(LocalFile::from_file(file, length))
            })
            .await
    }
}

#[cfg(test)]
mod tests {
    use rtdb_blob::{contract, consulted::Consulted};
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, ProcessIdentity, Seed};

    use super::*;
    use crate::names::{CAS_LOCK, HOLDERS_LOCK};

    #[test]
    fn ranges_and_transfer_splits_preserve_exact_byte_counts() {
        assert_eq!(checked_range_len(7, 7, 7), Some(0));
        assert_eq!(checked_range_len(8, 7, 9), None);
        assert_eq!(checked_range_len(7, 9, 8), None);
        assert_eq!(checked_range_len(u64::MAX - 1, u64::MAX, u64::MAX), Some(1));
        assert_eq!(checked_range_len(0, u64::MAX, u64::MAX), usize::try_from(u64::MAX).ok());
        assert_eq!(transfer_split(false, 8), None);
        assert_eq!(transfer_split(true, 0), None);
        assert_eq!(transfer_split(true, 1), None);
        assert_eq!(transfer_split(true, 2), Some(1));
        assert_eq!(transfer_split(true, 9), Some(4));
    }

    #[test]
    fn file_ranges_use_the_requested_offset_and_reject_a_short_body() {
        let mut file = tempfile::tempfile().unwrap();
        file.write_all(b"0123456789").unwrap();
        let path = Path::new("range");
        let key = ObjectKey::new("range").unwrap();
        let mut read = |range| read_file_range(&mut file, path, &key, range, 10);
        assert!(read(10..10).unwrap().is_empty());
        assert!(matches!(read(9..11), Err(Error::InvalidRange { .. })));
        assert_eq!(read(4..9).unwrap().as_ref(), b"45678");
        assert_eq!(read(0..3).unwrap().as_ref(), b"012");
        #[cfg(unix)]
        assert_eq!(file.stream_position().unwrap(), 10);
        file.set_len(8).unwrap();
        assert!(matches!(read_file_range(&mut file, path, &key, 3..10, 10),
            Err(Error::Io { source, .. }) if source.kind() == std::io::ErrorKind::UnexpectedEof));
    }

    #[test]
    fn interrupted_reads_and_io_failures_are_distinct_from_eof() {
        use crate::settled::ReadStep;
        assert!(matches!(read_step::<u8>(Ok(0)), ReadStep::End));
        assert!(matches!(read_step::<u8>(Ok(42)), ReadStep::Append(42)));
        assert!(matches!(read_step(Err((true, 1))), ReadStep::Interrupted));
        assert!(matches!(read_step(Err((false, 2))), ReadStep::Failed(2)));
    }

    #[test]
    fn tagged_reads_stop_at_eof_and_check_the_caller_between_chunks() {
        let path = Path::new("register");
        let caller = Arc::new(());
        let worker = Arc::downgrade(&caller);
        for size in [0, 1, 16_383, 16_384, 16_385, 65_543] {
            let bytes: Vec<_> = (0..size).map(|i| i as u8).collect();
            for hint in [0, size, size + 8] {
                let opened = read_all_interruptible(&mut bytes.as_slice(), path, &worker, hint).unwrap();
                assert_eq!(opened.as_ref(), bytes.as_slice());
            }
        }

        struct Once<'a> {
            remaining: &'a [u8],
            ended: bool,
        }
        impl Read for Once<'_> {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                assert!(!self.ended, "the reader already returned EOF");
                let n = self.remaining.read(buf)?;
                self.ended = n == 0;
                Ok(n)
            }
        }
        let mut file = Once { remaining: b"one", ended: false };
        assert_eq!(read_all_interruptible(&mut file, path, &worker, 1).unwrap().as_ref(), b"one");
        assert!(file.ended);

        struct Cancel {
            caller: Option<Arc<()>>,
            read: usize,
        }
        impl Read for Cancel {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                drop(self.caller.take());
                self.read += buf.len();
                assert!(self.read <= 16 * 1024);
                buf.fill(1);
                Ok(buf.len())
            }
        }
        let mut file = Cancel { caller: Some(caller), read: 0 };
        assert!(matches!(read_all_interruptible(&mut file, path, &worker, 32_768), Err(Error::Closed(_))));
        assert!(file.read > 0);
    }

    #[test]
    fn conditional_reads_open_a_body_only_for_a_different_generation() {
        use rtdb_buggify::{BUGGIFY_PPM_SCALE, BuggifyConfig, BuggifyGuard, is_compiled};

        let directory = tempfile::tempdir().unwrap();
        let effects = DeterministicEffects::new(Seed(34), FaultPlan::empty()).unwrap();
        let io = IoRegion::new(Arc::clone(effects.effects().monotonic()));
        effects.block_on(async {
            let (store, _) = open_probed(&FsConfig::new(directory.path()), io, Arc::clone(effects.effects().entropy())).await.unwrap();
            let key = ObjectKey::new("registers/state").unwrap();
            let ctx = ReadContext::foreground();
            let bytes = Bytes::from_static(b"same");
            let CreateOutcome::Created(old) = store.create(&key, bytes.clone()).await.unwrap() else { panic!() };
            let guard = BuggifyGuard::enter(34, BuggifyConfig::always_active(BUGGIFY_PPM_SCALE));
            assert_eq!(store.get_if_changed(&key, &old, &ctx).await.unwrap(), TaggedObject::Unchanged);
            let ReplaceOutcome::Replaced(new) = store.replace(&key, &old, bytes.clone()).await.unwrap() else { panic!() };
            assert_eq!(store.get_if_changed(&key, &old, &ctx).await.unwrap(), TaggedObject::Changed(bytes, new.clone()));
            assert_eq!(store.get_if_changed(&key, &new, &ctx).await.unwrap(), TaggedObject::Unchanged);
            assert_eq!(BlobStore::delete_tagged(store.as_ref(), &key, &new).await.unwrap(), DeleteOutcome::Deleted);
            assert_eq!(store.get_if_changed(&key, &new, &ctx).await.unwrap(), TaggedObject::Missing);
            let report = guard.finish();
            assert_eq!(report.sites.get("store_fs::interrupt_tagged_read").map(|stats| stats.fires), is_compiled().then_some(1));
        });
    }

    #[test]
    fn partial_stage_flush_and_interrupted_reads_preserve_payload_and_tag() {
        use rtdb_buggify::{BUGGIFY_PPM_SCALE, BuggifyConfig, BuggifyGuard, is_compiled};

        let directory = tempfile::tempdir().unwrap();
        let effects = DeterministicEffects::new(Seed(33), FaultPlan::empty()).unwrap();
        let io = IoRegion::new(Arc::clone(effects.effects().monotonic()));
        effects.block_on(async {
            let (store, _) = open_probed(&FsConfig::new(directory.path()), io, Arc::clone(effects.effects().entropy())).await.unwrap();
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

    #[tokio::test]
    async fn filesystem_blob_store_passes_contract_suite() {
        let directory = tempfile::tempdir().unwrap();
        let (store, _) = open_probed(&FsConfig::new(directory.path()), IoRegion::new(rtdb_effects::system::monotonic()), rtdb_effects::system::entropy())
            .await
            .unwrap();
        contract::exercise(store.as_ref(), "plain").await;
    }

    #[test]
    fn faulty_filesystem_blob_store_passes_contract_suite() {
        let directory = tempfile::tempdir().unwrap();
        let effects = DeterministicEffects::new(Seed(10), FaultPlan::empty()).unwrap();
        effects.block_on(async {
            let (store, _) = open_probed(&FsConfig::new(directory.path()), IoRegion::new(rtdb_effects::system::monotonic()), rtdb_effects::system::entropy())
                .await
                .unwrap();
            let faulty = Consulted::new(store, effects.consultation(), ProcessIdentity::new("n1"));
            contract::exercise(&faulty, "decorated").await;
        });
        assert!(!effects.trace().is_empty());
    }

    #[tokio::test]
    async fn open_refuses_missing_directory_and_sweeps_stale_stages() {
        let dir = tempfile::tempdir().unwrap();
        let missing = FsConfig::new(dir.path().join("does-not-exist"));
        let err = missing.open(IoRegion::new(rtdb_effects::system::monotonic()), rtdb_effects::system::entropy(), &StorageRoot::root()).await.err().unwrap();
        assert!(matches!(err, Error::ProbeRefused { .. }));

        let stale = dir.path().join(STAGE_DIR);
        fs::create_dir_all(&stale).unwrap();
        fs::write(stale.join("orphan"), b"uncommitted").unwrap();

        let opened = FsConfig::new(dir.path()).open(IoRegion::new(rtdb_effects::system::monotonic()), rtdb_effects::system::entropy(), &StorageRoot::root()).await.unwrap();
        assert!(!stale.join("orphan").exists());
        assert!(matches!(opened.profile.locality, Locality::LocalFiles(_)));
        assert!(matches!(opened.profile.versioning, Versioning::Unversioned { .. }));
        assert!(matches!(opened.profile.holds, Holds::None { .. }));
    }

    #[tokio::test]
    async fn a_handle_opening_beside_a_holder_in_another_process_leaves_its_staged_uploads() {
        let dir = tempfile::tempdir().unwrap();
        let config = FsConfig::new(dir.path());
        drop(config.open(IoRegion::new(rtdb_effects::system::monotonic()), rtdb_effects::system::entropy(), &StorageRoot::root()).await.unwrap());
        let in_flight = dir.path().join(STAGE_DIR).join("in-flight");
        let other_process = File::open(dir.path().join(HOLDERS_LOCK)).unwrap();
        other_process.lock_shared().unwrap();
        fs::write(&in_flight, b"staged by the other process").unwrap();

        drop(config.open(IoRegion::new(rtdb_effects::system::monotonic()), rtdb_effects::system::entropy(), &StorageRoot::root()).await.unwrap());
        assert!(in_flight.exists());

        drop(other_process);
        drop(config.open(IoRegion::new(rtdb_effects::system::monotonic()), rtdb_effects::system::entropy(), &StorageRoot::root()).await.unwrap());
        assert!(!in_flight.exists(), "a handle opening alone sweeps");
    }

    #[tokio::test]
    async fn child_probe_reports_truncation_and_ignores_nested_and_unrelated_paths() {
        let directory = tempfile::tempdir().unwrap();
        let opened = FsConfig::new(directory.path()).open(IoRegion::new(rtdb_effects::system::monotonic()), rtdb_effects::system::entropy(), &StorageRoot::root()).await.unwrap();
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
        let opened = FsConfig::new(directory.path()).open(IoRegion::new(rtdb_effects::system::monotonic()), rtdb_effects::system::entropy(), &StorageRoot::root()).await.unwrap();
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
        let opened = FsConfig::new(directory.path()).open(IoRegion::new(rtdb_effects::system::monotonic()), rtdb_effects::system::entropy(), &StorageRoot::root()).await.unwrap();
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
        let opened = FsConfig::new(disk.path()).open(IoRegion::new(rtdb_effects::system::monotonic()), rtdb_effects::system::entropy(), &StorageRoot::root()).await.unwrap();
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

    #[test]
    fn a_prior_read_failure_prevents_a_clean_final_page_from_certifying_the_listing() {
        let directory = tempfile::tempdir().unwrap();
        let prefix = ObjectKey::new("members").unwrap();
        fs::create_dir(directory.path().join(prefix.as_str())).unwrap();
        let caller = Arc::new(());
        let worker = Arc::downgrade(&caller);
        let entries = crate::member_directory::Directory::open(directory.path(), &prefix, &worker).unwrap().unwrap();
        let page = collect_child_page(
            directory.path(), prefix, NamespaceId::from_probe("fs:test"), 1, &worker, entries, true,
        ).unwrap();
        assert!(page.keys.is_empty());
        assert!(!page.missing_names);
        assert!(matches!(page.tail, ChildTail::Unknown));
    }

    #[tokio::test]
    async fn child_listing_resumes_the_owned_directory_cursor() {
        let directory = tempfile::tempdir().unwrap();
        let opened = FsConfig::new(directory.path()).open(IoRegion::new(rtdb_effects::system::monotonic()), rtdb_effects::system::entropy(), &StorageRoot::root()).await.unwrap();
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
        let opened = FsConfig::new(disk.path()).open(IoRegion::new(rtdb_effects::system::monotonic()), rtdb_effects::system::entropy(), &StorageRoot::root()).await.unwrap();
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
        let (one, _) = open_probed(&config, IoRegion::new(rtdb_effects::system::monotonic()), rtdb_effects::system::entropy()).await.unwrap();
        let two = open_store(&config, IoRegion::new(rtdb_effects::system::monotonic()), rtdb_effects::system::entropy()).await.unwrap();
        {
            let _held = one.cas_lock.lock(Custody::Durable).unwrap();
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
        assert_eq!(one.replace(&key, &old, bytes.clone()).await.unwrap(), ReplaceOutcome::Conflict);
        assert_eq!(BlobRetirement::delete_tagged(two.as_ref(), &key, &old).await.unwrap(), DeleteOutcome::Conflict);
        assert_eq!(BlobRetirement::delete_tagged(two.as_ref(), &key, &next).await.unwrap(), DeleteOutcome::Deleted);
        assert_eq!(BlobRetirement::delete_tagged(two.as_ref(), &key, &next).await.unwrap(), DeleteOutcome::Missing);
        let CreateOutcome::Created(current) = one.create(&key, bytes).await.unwrap() else { panic!() };
        assert_ne!(current, old);
        drop((one, two));
        let (reopened, _) = open_probed(&config, IoRegion::new(rtdb_effects::system::monotonic()), rtdb_effects::system::entropy()).await.unwrap();
        assert_eq!(reopened.head(&key, &ReadContext::foreground()).await.unwrap().tag, current);
    }

    #[tokio::test]
    async fn fork_completion_requires_the_generation_and_expected_content() {
        let directory = tempfile::tempdir().unwrap();
        let (store, _) = open_probed(
            &FsConfig::new(directory.path()),
            IoRegion::new(rtdb_effects::system::monotonic()),
            rtdb_effects::system::entropy(),
        ).await.unwrap();
        let key = ObjectKey::new("fork/object").unwrap();
        let bytes = Bytes::from(vec![42; 256 * 1024 + 1]);
        let size = bytes.len() as u64;
        let expected = ExpectedObject { sha256: sha256(&bytes), length: Some(size) };
        let token = store.allocate_fork(&key, ForkUploadId(Uuid::from_u128(1)), size).await.unwrap();
        let reply = store.transfer_fork(&token, StagePayload(bytes.clone()), expected).await.unwrap();
        let CreateOutcome::Created(tag) = reply.open(&token, expected).unwrap() else { panic!() };
        for request in [expected, ExpectedObject { length: None, ..expected }] {
            let reply = store.completed_fork(&token, request).await.unwrap();
            assert_eq!(reply.open(&token, request).unwrap().unwrap().tag, tag);
        }
        for request in [
            ExpectedObject { length: Some(size - 1), ..expected },
            ExpectedObject { sha256: sha256(b"else"), ..expected },
        ] {
            let reply = store.completed_fork(&token, request).await.unwrap();
            assert_eq!(reply.open(&token, request).unwrap(), None);
        }
        let mut damaged = File::options().write(true).open(directory.path().join(key.as_str())).unwrap();
        damaged.seek(SeekFrom::End(-1)).unwrap();
        damaged.write_all(&[43]).unwrap();
        drop(damaged);
        let observed = store.head(&key, &ReadContext::foreground()).await.unwrap();
        assert_eq!((&observed.tag, observed.size, observed.sha256), (&tag, size, Some(expected.sha256)));
        let reply = store.completed_fork(&token, expected).await.unwrap();
        assert_eq!(reply.open(&token, expected).unwrap(), None);
        assert!(matches!(store.replace(&key, &tag, bytes).await.unwrap(), ReplaceOutcome::Replaced(_)));
        let reply = store.completed_fork(&token, expected).await.unwrap();
        assert_eq!(reply.open(&token, expected).unwrap(), None);
    }

    #[tokio::test]
    async fn retirement_open_preserves_live_stages_and_completion_identifies_the_exact_publication() {
        let directory = tempfile::tempdir().unwrap();
        let config = FsConfig::new(directory.path());
        let storage_root = StorageRoot::root();
        let opened = config.open(IoRegion::new(rtdb_effects::system::monotonic()), rtdb_effects::system::entropy(), &storage_root).await.unwrap();
        let key = ObjectKey::new("upload").unwrap();
        let bytes = Bytes::from_static(b"same");
        let aborted = opened.immutable.stage(&key, StagePayload(bytes.clone())).await.unwrap();
        assert_eq!(opened.immutable.abort(&aborted).await.unwrap(), AbortOutcome::Revoked);
        assert_eq!(opened.immutable.abort(&aborted).await.unwrap(), AbortOutcome::AlreadyEnded { completed: None });
        let active = opened.immutable.stage(&key, StagePayload(bytes.clone())).await.unwrap();
        let _retirement = config.open_retirement(IoRegion::new(rtdb_effects::system::monotonic()), rtdb_effects::system::entropy(), &storage_root).await.unwrap();
        let other_writer = config.open(IoRegion::new(rtdb_effects::system::monotonic()), rtdb_effects::system::entropy(), &storage_root).await.unwrap();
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

    #[tokio::test]
    async fn a_bounded_inventory_reaches_past_empty_directories_and_resumes_inside_a_subtree() {
        let directory = tempfile::tempdir().unwrap();
        let (store, _) = open_probed(
            &FsConfig::new(directory.path()), IoRegion::new(rtdb_effects::system::monotonic()), rtdb_effects::system::entropy(),
        ).await.unwrap();
        let prefix = ObjectKey::new("many").unwrap();
        for empty in ["a", "b", "c", "m/b", "z"] {
            fs::create_dir_all(directory.path().join("many").join(empty)).unwrap();
        }
        let mut keys: Vec<_> = (0..40).rev().map(|n| format!("many/r{n:02}")).collect();
        keys.extend(["many/m/a", "many/m/d", "many/m-a", "many/m0", "many/d"].map(str::to_owned));
        for key in &keys { fs::write(directory.path().join(key), key.as_bytes()).unwrap(); }
        keys.sort();
        let ctx = ReadContext::foreground();
        for after in [None, Some("many/c"), Some("many/m-a"), Some("many/m/a"), Some("many/r18"), Some("many/z")] {
            let remaining: Vec<_> = keys.iter().map(String::as_str).filter(|key| after.is_none_or(|a| *key > a)).collect();
            let cursor = after.map(ListContinuation::new);
            for limit in [0, 1, 2, 13, usize::MAX] {
                let page = store.list_page(Some(&prefix), cursor.as_ref(), limit, &ctx).await.unwrap();
                let end = remaining.len().min(PageSize(limit).most());
                assert!(page.entries.iter().map(|entry| entry.key.as_str()).eq(remaining[..end].iter().copied()));
                assert_eq!(page.next.as_ref().map(ListContinuation::as_str), (end < remaining.len()).then(|| remaining[end - 1]));
            }
        }
    }

    #[test]
    fn a_vanished_sibling_releases_its_place_in_the_page_before_the_next_lookup() {
        let disk = tempfile::tempdir().unwrap();
        let root = disk.path();
        let lock = RootLock::open(root, AppleSync::Fsync).unwrap();
        let demand = Arc::new(());
        let caller = Arc::downgrade(&demand);
        for key in ["a", "c"] { fs::write(root.join(key), key.as_bytes()).unwrap(); }
        let file = fs::metadata(root.join("a")).unwrap().file_type();
        let mut inventory = Inventory {
            root, after: None, bound: PageSize(1).ask(), caller: &caller, cas_lock: &lock,
            custody: Custody::Durable, entries: Vec::new(),
        };
        let mut group = Vec::new();
        assert!(inventory.visit_one("a", file, &mut group).unwrap());
        assert_eq!((group.len(), inventory.entries.len()), (1, 0));
        assert!(inventory.visit_one("b", file, &mut group).unwrap());
        assert_eq!((group.len(), inventory.entries.len()), (0, 1));
        assert!(inventory.visit_one("c", file, &mut group).unwrap());
        assert_eq!((group.len(), inventory.entries.len()), (0, 2));
        assert!(!inventory.visit_one("d", file, &mut group).unwrap());
        assert!(inventory.entries.iter().map(|m| m.key.as_str()).eq(["a", "c"]));
    }

    #[cfg(target_vendor = "apple")]
    #[test]
    fn inventory_checks_a_remembered_parent_for_new_links() {
        let disk = tempfile::tempdir().unwrap();
        let root = disk.path().canonicalize().unwrap();
        fs::create_dir_all(root.join("a/b/c")).unwrap();
        let lock = RootLock::open(&root, AppleSync::Fsync).unwrap();
        lock.confirm_absence(&root.join("a/b/c"), Custody::Durable).unwrap();
        let key = ObjectKey::new("a/b/c/missing").unwrap();
        assert_eq!(lock.inventory_start(&key), (root.join("a/b/c"), "missing"));
        fs::rename(root.join("a/b"), root.join("a/old")).unwrap();
        std::os::unix::fs::symlink("old", root.join("a/b")).unwrap();
        assert!(matches!(inventory_kind(&lock, &key), Err(Error::InvalidKey(_))));
    }

    #[test]
    fn inventory_returns_the_parent_whose_entry_decided_each_prefix() {
        let disk = tempfile::tempdir().unwrap();
        let root = disk.path();
        fs::create_dir_all(root.join("a/b/c")).unwrap();
        fs::write(root.join("a/b/c/file"), []).unwrap();
        let lock = RootLock::open(root, AppleSync::Fsync).unwrap();
        lock.confirm_absence(&root.join("a/b/c"), Custody::Durable).unwrap();
        for (prefix, parent, kind) in [
            ("missing/a/b", "", None),
            ("a/b/missing/d", "a/b", None),
            ("a/b/c/file/more", "a/b/c", None),
            ("a/b/c", "a/b", Some(true)),
            ("a/b/c/file", "a/b/c", Some(false)),
        ] {
            let (path, found) = inventory_kind(&lock, &ObjectKey::new(prefix).unwrap()).unwrap();
            assert_eq!(path, root.join(parent));
            assert_eq!(found.map(|kind| kind.is_dir()), kind);
        }
    }

    #[tokio::test]
    async fn inventory_resumes_inside_a_directory_and_excludes_the_exact_cursor() {
        let directory = tempfile::tempdir().unwrap();
        let (store, _) = open_probed(&FsConfig::new(directory.path()), IoRegion::new(rtdb_effects::system::monotonic()), rtdb_effects::system::entropy()).await.unwrap();
        let prefix = ObjectKey::new("inventory").unwrap();
        let first = ObjectKey::new("inventory/nested/a").unwrap();
        let second = ObjectKey::new("inventory/nested/b").unwrap();
        let last = ObjectKey::new("inventory/z").unwrap();
        for key in [&first, &second, &last] {
            store.create(key, Bytes::from_static(b"x")).await.unwrap();
        }
        let ctx = ReadContext::foreground();
        let after = ListContinuation::new(first.as_str());
        let page = store.list_page(Some(&prefix), Some(&after), 1, &ctx).await.unwrap();
        assert_eq!(page.entries.len(), 1);
        assert_eq!(page.entries[0].key, second);
        assert_eq!(page.next.unwrap().as_str(), second.as_str());
        let exact = store.list_page(Some(&first), Some(&after), 1, &ctx).await.unwrap();
        assert!(exact.entries.is_empty());
        assert!(exact.next.is_none());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn inventory_refuses_in_scope_bad_entries_and_never_opens_siblings() {
        let directory = tempfile::tempdir().unwrap();
        let (store, _) = open_probed(&FsConfig::new(directory.path()), IoRegion::new(rtdb_effects::system::monotonic()), rtdb_effects::system::entropy()).await.unwrap();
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
        let (store, _) = open_probed(&FsConfig::new(directory.path()), IoRegion::new(rtdb_effects::system::monotonic()), rtdb_effects::system::entropy()).await.unwrap();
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
        let opened = cfg.open(IoRegion::new(rtdb_effects::system::monotonic()), rtdb_effects::system::entropy(), &root).await.unwrap();
        let ((units, leases), spaces) = opened.open_units(|units, _, _, leases| Ok::<_, Error>((units, leases))).unwrap();
        let retirement = cfg.open_retirement(IoRegion::new(rtdb_effects::system::monotonic()), rtdb_effects::system::entropy(), &root).await.unwrap();

        // The reservation grants a single conditional fill on the lease mount.
        let held = ObjectKey::new("held-answers/db/0000000000000001/digest").unwrap();
        assert_eq!(leases.namespace(), units.namespace());
        let CreateOutcome::Created(tag) = leases.reserve(&held, [1; 32]).await.unwrap() else { panic!() };
        assert!(matches!(leases.fill(&held, &tag, Bytes::from_static(b"witness")).await.unwrap(), ReplaceOutcome::Replaced(_)));
        assert_eq!(leases.fill(&held, &tag, Bytes::from_static(b"other")).await.unwrap(), ReplaceOutcome::Conflict);
        assert!(dir.path().join("cell-a/leases").join(held.as_str()).is_file());
        assert_eq!(retirement.erase(rtdb_unit_contract::FamilySpace::Lease, &held).await.unwrap(), EraseOutcome::Settled);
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
        let token = spaces.immutable.stage(&staged_key, StagePayload(Bytes::from_static(b"xyz"))).await.unwrap();
        assert!(matches!(spaces.immutable.read(&staged_key, None, &ctx).await, Err(Error::MissingObject(_))));
        spaces.immutable.abort(&token).await.unwrap();
        assert!(spaces.immutable.complete_staged(&token, sha256(b"xyz"), 3).await.is_err());

        let token2 = spaces.immutable.stage(&staged_key, StagePayload(Bytes::from_static(b"xyz"))).await.unwrap();
        spaces.immutable.complete_staged(&token2, sha256(b"xyz"), 3).await.unwrap();
        assert!(spaces.immutable.completed(&token2).await.unwrap().is_some());

        assert_eq!(retirement.erase(rtdb_unit_contract::FamilySpace::Unit, &key).await.unwrap(), EraseOutcome::Settled);
        assert!(matches!(units.read(&key, None, &ctx).await, Err(Error::MissingObject(_))));
    }
}
