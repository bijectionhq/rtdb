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
use parking_lot::Mutex;
use rtdb_blob::{
    BlobMeta, BlobRetirement, BlobStore, ChildCursor, ChildPage, ChildRequest, ChildTail, CreateOutcome, EraseOutcome,
    ExpectedObject, ForkCancellation, ForkUploadId, ForkUploadToken, Holds, IoRegion,
    ListContinuation, ListPage, LocalFile, LocalFiles, Locality, NamespaceId, ObjectKey,
    OpenedProvider, ProviderProfile, ReadContext, ReplaceOutcome, RetirementHandle, StageExpiry,
    StagePayload, StorageRoot, Tag, UploadToken, Versioning,
    error::{Error, Result},
    file_sha256, reader_sha256, sha256,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::durability::{AppleSync, probe_full_sync, sync_directory, sync_file, sync_parents};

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
        storage_root: &StorageRoot,
    ) -> Result<OpenedProvider> {
        let (store, profile) = open_probed(self, io).await?;
        OpenedProvider::from_probed(profile, store, storage_root)
    }

    /// Opens the retirement handle for pass D's collector over the same probed filesystem namespace.
    pub async fn open_retirement(
        &self,
        io: Arc<IoRegion>,
        storage_root: &StorageRoot,
    ) -> Result<RetirementHandle> {
        let (store, _) = open_probed(self, io).await?;
        RetirementHandle::new(store, storage_root)
    }
}

#[derive(Serialize, Deserialize)]
struct FsUploadTokenPayload {
    stage_id: Uuid,
    digest: [u8; 32],
    size: u64,
}

/// Passive filesystem byte store implementing [`BlobStore`], [`BlobRetirement`], and [`LocalFiles`].
pub struct FsBlobStore {
    root: Arc<PathBuf>,
    namespace: NamespaceId,
    io: Arc<IoRegion>,
    apple_sync: AppleSync,
    cas_lock: Arc<Mutex<()>>,
}

async fn open_probed(
    config: &FsConfig,
    io: Arc<IoRegion>,
) -> Result<(Arc<FsBlobStore>, ProviderProfile)> {
    let root_path = config.root.clone();
    let apple_sync = config.apple_sync;
    let (canonical, durability) = io
        .run(&ReadContext::foreground(), move || {
            if !root_path.exists() {
                return Err(Error::probe_refused(
                    "store-fs",
                    format!("storage root {} does not exist", root_path.display()),
                ));
            }
            if !root_path.is_dir() {
                return Err(Error::probe_refused(
                    "store-fs",
                    format!("storage root {} is not a directory", root_path.display()),
                ));
            }
            let canonical = fs::canonicalize(&root_path).map_err(|error| Error::io(&root_path, error))?;
            let durability = probe_full_sync(&canonical, apple_sync)?;
            sweep_stage_dir(&canonical, apple_sync)?;
            Ok((canonical, durability))
        })
        .await?;

    let namespace = NamespaceId::from_probe(format!("fs:{}", canonical.display()));
    let store = Arc::new(FsBlobStore {
        root: Arc::new(canonical),
        namespace: namespace.clone(),
        io,
        apple_sync,
        cas_lock: Arc::new(Mutex::new(())),
    });
    let profile = ProviderProfile {
        namespace,
        versioning: Versioning::Unversioned { observed: "local-filesystem".into() },
        holds: Holds::None { observed: "local-filesystem".into() },
        locality: Locality::LocalFiles(Arc::clone(&store) as Arc<dyn LocalFiles>),
        durability,
        stage_expiry: StageExpiry {
            observed: "swept-on-open".into(),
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

fn reject_hidden(key: &ObjectKey) -> Result<()> {
    if key.as_str().split('/').any(|part| part.starts_with('.')) {
        return Err(Error::InvalidKey(key.to_string()));
    }
    Ok(())
}

fn tag_for_digest(digest: &[u8; 32]) -> Tag {
    Tag(rtdb_value::ordered_hex::hex_bytes(digest))
}

fn write_stage_file(root: &Path, stage_id: Uuid, bytes: &[u8], apple_sync: AppleSync) -> Result<PathBuf> {
    let stage_dir = root.join(STAGE_DIR);
    fs::create_dir_all(&stage_dir).map_err(|error| Error::io(&stage_dir, error))?;
    let path = stage_dir.join(stage_id.simple().to_string());
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)
        .map_err(|error| Error::io(&path, error))?;
    file.write_all(bytes).map_err(|error| Error::io(&path, error))?;
    sync_file(&file, apple_sync).map_err(|error| Error::io(&path, error))?;
    sync_directory(&stage_dir, apple_sync).map_err(|error| Error::io(&stage_dir, error))?;
    Ok(path)
}

fn copy_stage_file(root: &Path, stage_id: Uuid, source: &Path, apple_sync: AppleSync) -> Result<(PathBuf, [u8; 32], u64)> {
    let (digest, size) = file_sha256(source)?;
    let stage_dir = root.join(STAGE_DIR);
    fs::create_dir_all(&stage_dir).map_err(|error| Error::io(&stage_dir, error))?;
    let path = stage_dir.join(stage_id.simple().to_string());
    let mut reader = File::open(source).map_err(|error| Error::io(source, error))?;
    let mut writer = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)
        .map_err(|error| Error::io(&path, error))?;
    std::io::copy(&mut reader, &mut writer).map_err(|error| Error::io(&path, error))?;
    sync_file(&writer, apple_sync).map_err(|error| Error::io(&path, error))?;
    sync_directory(&stage_dir, apple_sync).map_err(|error| Error::io(&stage_dir, error))?;
    Ok((path, digest, size))
}

fn link_create_only(root: &Path, stage_path: &Path, dest: &Path, apple_sync: AppleSync) -> Result<bool> {
    if let Some(parent) = dest.parent() {
        fs::create_dir_all(parent).map_err(|error| Error::io(parent, error))?;
    }
    match fs::hard_link(stage_path, dest) {
        Ok(()) => {
            sync_parents(dest, root, apple_sync)?;
            let _ = fs::remove_file(stage_path);
            let _ = sync_directory(&root.join(STAGE_DIR), apple_sync);
            Ok(true)
        }
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            let _ = fs::remove_file(stage_path);
            Ok(false)
        }
        Err(error) => Err(Error::io(dest, error)),
    }
}

fn abort_stage(root: &Path, stage_id: Uuid, apple_sync: AppleSync) -> Result<()> {
    let stage_dir = root.join(STAGE_DIR);
    let stage_path = stage_dir.join(stage_id.simple().to_string());
    match fs::remove_file(&stage_path) {
        Ok(()) => sync_directory(&stage_dir, apple_sync).map_err(|error| Error::io(&stage_dir, error)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(Error::io(&stage_path, error)),
    }
}

fn fork_stage_id(token: &ForkUploadToken, namespace: &NamespaceId) -> Result<Uuid> {
    token.verify_namespace(namespace)?;
    reject_hidden(token.key())?;
    Uuid::from_slice(token.opaque()).map_err(|_| Error::Task("invalid filesystem fork handle".into()))
}

fn read_meta(path: &Path, key: &ObjectKey) -> Result<BlobMeta> {
    let (digest, size) = match file_sha256(path) {
        Ok(pair) => pair,
        Err(Error::Io { source, .. }) if source.kind() == std::io::ErrorKind::NotFound => {
            return Err(Error::MissingObject(key.to_string()));
        }
        Err(error) => return Err(error),
    };
    Ok(BlobMeta {
        key: key.clone(),
        size,
        tag: tag_for_digest(&digest),
        sha256: Some(digest),
        version: None,
    })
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

fn collect_keys(root: &Path, current: &Path, out: &mut Vec<ObjectKey>) -> Result<()> {
    let entries = match fs::read_dir(current) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(Error::io(current, error)),
    };
    for entry in entries {
        let entry = entry.map_err(|error| Error::io(current, error))?;
        let name = entry.file_name();
        if name.to_str().is_none_or(|s| s.starts_with('.')) {
            continue;
        }
        let path = entry.path();
        let file_type = entry.file_type().map_err(|error| Error::io(&path, error))?;
        if file_type.is_dir() {
            collect_keys(root, &path, out)?;
        } else if file_type.is_file() {
            let relative = path
                .strip_prefix(root)
                .map_err(|_| Error::InvalidKey(path.display().to_string()))?;
            let key_str = relative
                .components()
                .map(|c| c.as_os_str().to_string_lossy())
                .collect::<Vec<_>>()
                .join("/");
            if let Ok(key) = ObjectKey::new(key_str) {
                out.push(key);
            }
        }
    }
    Ok(())
}

fn decode_token(token: &UploadToken, expected_ns: &NamespaceId) -> Result<FsUploadTokenPayload> {
    token.verify_namespace(expected_ns)?;
    serde_json::from_slice(token.opaque())
        .map_err(|error| Error::Task(format!("malformed filesystem upload token: {error}")))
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
        reject_hidden(key)?;
        let root = Arc::clone(&self.root);
        let key = key.clone();
        let apple_sync = self.apple_sync;
        let ctx = ReadContext::foreground();
        self.io
            .run(&ctx, move || {
                let stage_path = write_stage_file(&root, Uuid::new_v4(), &bytes, apple_sync)?;
                let dest = root.join(key.as_str());
                if link_create_only(&root, &stage_path, &dest, apple_sync)? {
                    Ok(CreateOutcome::Created(tag_for_digest(&rtdb_blob::sha256(&bytes))))
                } else {
                    Ok(CreateOutcome::Occupied)
                }
            })
            .await
    }

    async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> Result<ReplaceOutcome> {
        reject_hidden(key)?;
        let root = Arc::clone(&self.root);
        let key = key.clone();
        let tag = tag.clone();
        let apple_sync = self.apple_sync;
        let lock = Arc::clone(&self.cas_lock);
        let ctx = ReadContext::foreground();
        self.io
            .run(&ctx, move || {
                let _guard = lock.lock();
                let dest = root.join(key.as_str());
                let current = match read_meta(&dest, &key) {
                    Ok(meta) => meta,
                    Err(Error::MissingObject(_)) => return Ok(ReplaceOutcome::Conflict),
                    Err(error) => return Err(error),
                };
                if current.tag != tag {
                    return Ok(ReplaceOutcome::Conflict);
                }
                let stage_path = write_stage_file(&root, Uuid::new_v4(), &bytes, apple_sync)?;
                if let Some(parent) = dest.parent() {
                    fs::create_dir_all(parent).map_err(|error| Error::io(parent, error))?;
                }
                fs::rename(&stage_path, &dest).map_err(|error| Error::io(&dest, error))?;
                sync_parents(&dest, &root, apple_sync)?;
                Ok(ReplaceOutcome::Replaced(tag_for_digest(&rtdb_blob::sha256(&bytes))))
            })
            .await
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<bool> {
        reject_hidden(key)?;
        let root = Arc::clone(&self.root);
        let key = key.clone();
        let tag = tag.clone();
        let apple_sync = self.apple_sync;
        let lock = Arc::clone(&self.cas_lock);
        let ctx = ReadContext::foreground();
        self.io
            .run(&ctx, move || {
                let _guard = lock.lock();
                let dest = root.join(key.as_str());
                let current = match read_meta(&dest, &key) {
                    Ok(meta) => meta,
                    Err(Error::MissingObject(_)) => return Ok(true),
                    Err(error) => return Err(error),
                };
                if current.tag != tag {
                    return Ok(false);
                }
                match fs::remove_file(&dest) {
                    Ok(()) => {
                        sync_parents(&dest, &root, apple_sync)?;
                        Ok(true)
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(true),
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
        reject_hidden(key)?;
        let root = Arc::clone(&self.root);
        let key = key.clone();
        self.io
            .run(ctx, move || {
                let path = root.join(key.as_str());
                let mut file = match File::open(&path) {
                    Ok(file) => file,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                        return Err(Error::MissingObject(key.to_string()));
                    }
                    Err(error) => return Err(Error::io(&path, error)),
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
                file.read_exact(&mut buf).map_err(|error| Error::io(&path, error))?;
                Ok(Bytes::from(buf))
            })
            .await
    }

    async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<BlobMeta> {
        reject_hidden(key)?;
        let root = Arc::clone(&self.root);
        let key = key.clone();
        self.io.run(ctx, move || read_meta(&root.join(key.as_str()), &key)).await
    }

    async fn get_tagged(
        &self,
        key: &ObjectKey,
        ctx: &ReadContext,
    ) -> Result<Option<(Bytes, Tag)>> {
        reject_hidden(key)?;
        let root = Arc::clone(&self.root);
        let key = key.clone();
        let caller = Arc::new(());
        let worker = Arc::downgrade(&caller);
        self.io
            .run(ctx, move || {
                let Some(mut file) = crate::member_directory::open_regular(&root, &key, &worker)? else { return Ok(None) };
                let path = root.join(key.as_str());
                require_read_caller(&worker)?;
                let kind = file.metadata().map_err(|error| Error::io(&path, error))?.file_type();
                if !kind.is_file() {
                    return Err(Error::InvalidKey(key.to_string()));
                }
                let mut bytes = Vec::new();
                let mut chunk = [0; 16 * 1024];
                loop {
                    require_read_caller(&worker)?;
                    match file.read(&mut chunk) {
                        Ok(0) => break,
                        Ok(size) => bytes.extend_from_slice(&chunk[..size]),
                        Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                        Err(error) => return Err(Error::io(&path, error)),
                    }
                }
                require_read_caller(&worker)?;
                let tag = tag_for_digest(&rtdb_blob::sha256(&bytes));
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
        let limit = limit.max(1);
        let root = Arc::clone(&self.root);
        let prefix = prefix.cloned();
        let after = continuation.map(|c| c.as_str().to_owned());
        self.io
            .run(ctx, move || {
                let mut keys = Vec::new();
                collect_keys(&root, &root, &mut keys)?;
                keys.sort();
                let mut matching: Vec<ObjectKey> = keys
                    .into_iter()
                    .filter(|key| {
                        prefix.as_ref().is_none_or(|p| {
                            key.as_str() == p.as_str()
                                || key.as_str().starts_with(&format!("{}/", p.as_str()))
                        })
                    })
                    .filter(|key| after.as_deref().is_none_or(|cursor| key.as_str() > cursor))
                    .collect();
                let has_more = matching.len() > limit;
                matching.truncate(limit);
                let next = has_more.then(|| {
                    ListContinuation::new(matching.last().expect("limit >= 1").as_str())
                });
                let mut entries = Vec::with_capacity(matching.len());
                for key in matching {
                    if let Ok(meta) = read_meta(&root.join(key.as_str()), &key) {
                        entries.push(meta);
                    }
                }
                Ok(ListPage { entries, next })
            })
            .await
    }

    async fn list_children(
        &self, prefix: &ObjectKey, request: ChildRequest, ctx: &ReadContext,
    ) -> Result<ChildPage> {
        reject_hidden(prefix)?;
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
        reject_hidden(key)?;
        let root = Arc::clone(&self.root);
        let namespace = self.namespace.clone();
        let key = key.clone();
        let apple_sync = self.apple_sync;
        let ctx = ReadContext::foreground();
        self.io
            .run(&ctx, move || {
                let stage_id = Uuid::new_v4();
                let (digest, size) = match payload {
                    StagePayload::Bytes(bytes) => {
                        let digest = sha256(&bytes);
                        let size = bytes.len() as u64;
                        write_stage_file(&root, stage_id, &bytes, apple_sync)?;
                        (digest, size)
                    }
                    StagePayload::File(source) => {
                        let (_, digest, size) = copy_stage_file(&root, stage_id, &source, apple_sync)?;
                        (digest, size)
                    }
                };
                let opaque = serde_json::to_vec(&FsUploadTokenPayload { stage_id, digest, size })
                    .map_err(|error| Error::Task(error.to_string()))?;
                Ok(UploadToken::mint(namespace, key, opaque))
            })
            .await
    }

    async fn complete(&self, token: &UploadToken) -> Result<CreateOutcome> {
        let payload = decode_token(token, &self.namespace)?;
        let root = Arc::clone(&self.root);
        let key = token.key().clone();
        let apple_sync = self.apple_sync;
        let ctx = ReadContext::foreground();
        self.io
            .run(&ctx, move || {
                let stage_path = root.join(STAGE_DIR).join(payload.stage_id.simple().to_string());
                if !stage_path.exists() {
                    return Err(Error::Remote {
                        key: key.to_string(),
                        message: "staged upload was aborted or expired".into(),
                    });
                }
                let dest = root.join(key.as_str());
                if link_create_only(&root, &stage_path, &dest, apple_sync)? {
                    Ok(CreateOutcome::Created(tag_for_digest(&payload.digest)))
                } else {
                    Ok(CreateOutcome::Occupied)
                }
            })
            .await
    }

    async fn abort(&self, token: &UploadToken) -> Result<()> {
        let payload = decode_token(token, &self.namespace)?;
        let root = Arc::clone(&self.root);
        let apple_sync = self.apple_sync;
        let ctx = ReadContext::foreground();
        self.io.run(&ctx, move || abort_stage(&root, payload.stage_id, apple_sync)).await
    }

    async fn completed(&self, token: &UploadToken) -> Result<Option<BlobMeta>> {
        let payload = decode_token(token, &self.namespace)?;
        let root = Arc::clone(&self.root);
        let key = token.key().clone();
        let ctx = ReadContext::foreground();
        self.io
            .run(&ctx, move || {
                let stage_path = root.join(STAGE_DIR).join(payload.stage_id.simple().to_string());
                if stage_path.exists() {
                    return Ok(None);
                }
                match read_meta(&root.join(key.as_str()), &key) {
                    Ok(meta) if meta.sha256 == Some(payload.digest) && meta.size == payload.size => {
                        Ok(Some(meta))
                    }
                    Ok(_) | Err(Error::MissingObject(_)) => Ok(None),
                    Err(error) => Err(error),
                }
            })
            .await
    }

    async fn allocate_fork(&self, key: &ObjectKey, id: ForkUploadId, _size: u64) -> Result<ForkUploadToken> {
        reject_hidden(key)?;
        let stage_id = Uuid::new_v4();
        let root = Arc::clone(&self.root);
        let apple_sync = self.apple_sync;
        self.io.run(&ReadContext::foreground(), move || {
            write_stage_file(&root, stage_id, &[], apple_sync)?;
            Ok(())
        }).await?;
        Ok(ForkUploadToken::mint(id, self.namespace.clone(), key.clone(), stage_id.as_bytes().to_vec()))
    }

    async fn transfer_fork(
        &self, token: &ForkUploadToken, payload: StagePayload, expected: ExpectedObject,
    ) -> Result<CreateOutcome> {
        let stage_id = fork_stage_id(token, &self.namespace)?;
        let root = Arc::clone(&self.root);
        let key = token.key().clone();
        let apple_sync = self.apple_sync;
        self.io.run(&ReadContext::foreground(), move || {
            let stage_path = root.join(STAGE_DIR).join(stage_id.simple().to_string());
            // Opening an existing file cannot recreate the path after cancellation unlinks it.
            let mut stage = fs::OpenOptions::new().read(true).write(true).truncate(true).open(&stage_path)
                .map_err(|error| Error::io(&stage_path, error))?;
            match payload {
                StagePayload::Bytes(bytes) => stage.write_all(&bytes).map_err(|error| Error::io(&stage_path, error))?,
                StagePayload::File(source) => {
                    let mut source_file = File::open(&source).map_err(|error| Error::io(&source, error))?;
                    std::io::copy(&mut source_file, &mut stage).map_err(|error| Error::io(&stage_path, error))?;
                }
            }
            stage.seek(SeekFrom::Start(0)).map_err(|error| Error::io(&stage_path, error))?;
            let (digest, size) = reader_sha256(&mut stage, &stage_path)?;
            expected.check(&key, digest, size)?;
            sync_file(&stage, apple_sync).map_err(|error| Error::io(&stage_path, error))?;
            if link_create_only(&root, &stage_path, &root.join(key.as_str()), apple_sync)? {
                Ok(CreateOutcome::Created(tag_for_digest(&digest)))
            } else {
                Ok(CreateOutcome::Occupied)
            }
        }).await
    }

    async fn cancel_fork(&self, token: &ForkUploadToken) -> Result<ForkCancellation> {
        let stage_id = fork_stage_id(token, &self.namespace)?;
        let root = Arc::clone(&self.root);
        let apple_sync = self.apple_sync;
        self.io.run(&ReadContext::foreground(), move || abort_stage(&root, stage_id, apple_sync)).await?;
        Ok(ForkCancellation::Fenced)
    }
}

#[async_trait]
impl BlobRetirement for FsBlobStore {
    fn namespace(&self) -> &NamespaceId {
        &self.namespace
    }

    async fn erase(&self, key: &ObjectKey) -> Result<EraseOutcome> {
        reject_hidden(key)?;
        let root = Arc::clone(&self.root);
        let key = key.clone();
        let apple_sync = self.apple_sync;
        let ctx = ReadContext::background();
        self.io
            .run(&ctx, move || {
                let dest = root.join(key.as_str());
                match fs::remove_file(&dest) {
                    Ok(()) => {
                        sync_parents(&dest, &root, apple_sync)?;
                        Ok(EraseOutcome::Settled)
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                        Ok(EraseOutcome::Settled)
                    }
                    Err(error) => Err(Error::io(&dest, error)),
                }
            })
            .await
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<bool> {
        BlobStore::delete_tagged(self, key, tag).await
    }
}

#[async_trait]
impl LocalFiles for FsBlobStore {
    async fn open_local(&self, key: &ObjectKey) -> Result<LocalFile> {
        reject_hidden(key)?;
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

    #[tokio::test]
    async fn filesystem_blob_store_passes_contract_suite() {
        let directory = tempfile::tempdir().unwrap();
        let (store, _) = open_probed(&FsConfig::new(directory.path()), IoRegion::new())
            .await
            .unwrap();
        contract::exercise(store.as_ref(), "plain").await;
    }

    #[test]
    fn faulty_filesystem_blob_store_passes_contract_suite() {
        let directory = tempfile::tempdir().unwrap();
        let effects = DeterministicEffects::new(Seed(10), FaultPlan::empty()).unwrap();
        effects.block_on(async {
            let (store, _) = open_probed(&FsConfig::new(directory.path()), IoRegion::new())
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
        let err = missing.open(IoRegion::new(), &StorageRoot::root()).await.err().unwrap();
        assert!(matches!(err, Error::ProbeRefused { .. }));

        let stale = dir.path().join(STAGE_DIR);
        fs::create_dir_all(&stale).unwrap();
        fs::write(stale.join("orphan"), b"uncommitted").unwrap();

        let opened = FsConfig::new(dir.path()).open(IoRegion::new(), &StorageRoot::root()).await.unwrap();
        assert!(!stale.join("orphan").exists());
        assert!(matches!(opened.profile.locality, Locality::LocalFiles(_)));
        assert!(matches!(opened.profile.versioning, Versioning::Unversioned { .. }));
        assert!(matches!(opened.profile.holds, Holds::None { .. }));
    }

    #[tokio::test]
    async fn child_probe_reports_truncation_and_ignores_nested_and_unrelated_paths() {
        let directory = tempfile::tempdir().unwrap();
        let opened = FsConfig::new(directory.path()).open(IoRegion::new(), &StorageRoot::root()).await.unwrap();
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
        let opened = FsConfig::new(directory.path()).open(IoRegion::new(), &StorageRoot::root()).await.unwrap();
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
        let opened = FsConfig::new(directory.path()).open(IoRegion::new(), &StorageRoot::root()).await.unwrap();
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
        let opened = FsConfig::new(disk.path()).open(IoRegion::new(), &StorageRoot::root()).await.unwrap();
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
        let opened = FsConfig::new(directory.path()).open(IoRegion::new(), &StorageRoot::root()).await.unwrap();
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
        let opened = FsConfig::new(disk.path()).open(IoRegion::new(), &StorageRoot::root()).await.unwrap();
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
    async fn spaces_staging_and_retirement_work_end_to_end() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = FsConfig::new(dir.path());
        let root = StorageRoot::parse("cell-a").unwrap();
        let opened = cfg.open(IoRegion::new(), &root).await.unwrap();
        let (units, spaces) = opened.open_units(|units, _, _| Ok::<_, Error>(units)).unwrap();
        let retirement = cfg.open_retirement(IoRegion::new(), &root).await.unwrap();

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

        assert_eq!(retirement.erase_unit(&key).await.unwrap(), EraseOutcome::Settled);
        assert!(matches!(units.read(&key, None, &ctx).await, Err(Error::MissingObject(_))));
    }
}
