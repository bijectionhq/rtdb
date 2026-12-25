use crate::Tag;
use std::{
    cell::OnceCell,
    collections::{BTreeMap, HashMap},
    num::NonZeroUsize,
    ops::{Bound, Range},
    sync::{Arc, atomic::{AtomicU64, Ordering}},
    time::Duration,
};

use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::Mutex;
use rtdb_value::{
    page::{Page, PageSize},
    position::{ObjectNamespace, PhysicalObjectVersion},
    timestamp::Timestamp,
};
use uuid::Uuid;

use logkeeper_proto::ForkCancellation;
use crate::{
    error::{Error, Result},
    io_region::ReadContext,
    key::{ObjectKey, StorageRoot},
    namespace::NamespaceId,
    object::{
        AbortOutcome, BlobMeta, ChildCursor, ChildPage, ChildRequest, ChildTail, CreateOutcome,
        DeleteOutcome, EraseOutcome, ExpectedObject, ForkReply, ForkUploadId,
        ForkUploadToken, ListContinuation, ListPage, ReplaceOutcome, StagePayload,
        UploadOperationId, UploadToken, sha256,
    },
    profile::{
        Durability, Holds, Locality, ProviderProfile, RetentionHolds, StageExpiry, VersionEntry,
        VersionInventory, VersionPage, Versioning,
    },
    spaces::{OpenedProvider, RetirementHandle},
    store::{BlobRetirement, BlobStore, DEFAULT_LIST_PAGE_LIMIT},
};

/// The handles of a staged upload and of a fork upload.
const STAGED_UPLOAD: &[u8] = rtdb_value::format_tag::named(b"rtdb/memory-upload/v1\0");
pub const FORK_UPLOAD: &[u8] = rtdb_value::format_tag::named(b"rtdb/memory-fork-upload/v1\0");

#[derive(Clone, PartialEq, Eq)]
enum Creator {
    Staged(UploadOperationId),
    Fork(ForkUploadToken),
}

#[derive(Clone)]
struct StoredEntry {
    bytes: Bytes,
    digest: OnceCell<[u8; 32]>,
    tag: Tag,
    version_id: String,
    hold_until: Option<Timestamp>,
    creator: Option<Creator>,
}

impl StoredEntry {
    fn sha256(&self) -> [u8; 32] {
        *self.digest.get_or_init(|| sha256(&self.bytes))
    }
}

#[derive(Clone)]
struct StagedEntry {
    key: ObjectKey,
    bytes: Bytes,
    aborted: bool,
    completed: bool,
}

#[derive(Default)]
struct State {
    objects: BTreeMap<ObjectKey, StoredEntry>,
    staged: HashMap<Uuid, StagedEntry>,
    fork_allocations: HashMap<Uuid, ForkUploadToken>,
    now: i64,
}

impl State {
    fn listing<'a>(
        &'a self, prefix: Option<&ObjectKey>, after: Option<&str>, include_exact: bool,
    ) -> impl Iterator<Item = (&'a ObjectKey, &'a StoredEntry)> + use<'a> {
        let directory = prefix.map(|prefix| format!("{}/", prefix.as_str()));
        let lower = match after {
            Some(after) if directory.as_deref().is_none_or(|directory| after >= directory) => Bound::Excluded(after),
            _ => directory.as_deref().map_or(Bound::Unbounded, Bound::Included),
        };
        let exact = prefix.filter(|prefix| include_exact && after.is_none_or(|after| prefix.as_str() > after))
            .and_then(|prefix| self.objects.get_key_value(prefix));
        let descendants = self.objects.range::<str, _>((lower, Bound::Unbounded))
            .take_while(move |(key, _)| directory.as_deref().is_none_or(|dir| key.as_str().starts_with(dir)));
        exact.into_iter().chain(descendants)
    }
}

#[derive(Clone, Copy)]
enum Tagging {
    /// Distinct monotonic tag per write (models GCS generation / Azure server ETag / local FS).
    Monotonic,
    /// Deterministic strong quoted digest of the stored bytes (models S3 single-PUT MD5 ETag,
    /// reproducing `A -> B -> A` and `A -> delete -> A` tag aliasing).
    ContentSha256,
}

/// Passive in-memory [`BlobStore`] + [`BlobRetirement`] implementation for deterministic tests.
pub struct MemoryBlobStore {
    namespace: NamespaceId,
    state: Mutex<State>,
    next_tag: AtomicU64,
    report_sha256: bool,
    tagging: Tagging,
}

impl MemoryBlobStore {
    pub fn new(namespace: impl Into<String>) -> Arc<Self> {
        Arc::new(Self {
            namespace: NamespaceId::from_probe(namespace),
            state: Mutex::default(),
            next_tag: AtomicU64::new(1),
            report_sha256: true,
            tagging: Tagging::Monotonic,
        })
    }

    pub fn without_native_sha256(namespace: impl Into<String>) -> Arc<Self> {
        Arc::new(Self {
            namespace: NamespaceId::from_probe(namespace),
            state: Mutex::default(),
            next_tag: AtomicU64::new(1),
            report_sha256: false,
            tagging: Tagging::Monotonic,
        })
    }

    /// An in-memory store whose conditional-write tags are deterministic content digests of the
    /// stored bytes (modeling S3 single-PUT ETags, where `A -> B -> A` and `A -> delete -> A`
    /// reproduce the exact same `Tag` while still minting distinct physical version IDs).
    pub fn content_tagged(namespace: impl Into<String>) -> Arc<Self> {
        Arc::new(Self {
            namespace: NamespaceId::from_probe(namespace),
            state: Mutex::default(),
            next_tag: AtomicU64::new(1),
            report_sha256: true,
            tagging: Tagging::ContentSha256,
        })
    }

    pub fn open_with_retirement(
        self: &Arc<Self>,
        root: &StorageRoot,
    ) -> Result<(OpenedProvider, RetirementHandle)> {
        let profile = ProviderProfile {
            namespace: self.namespace.clone(),
            versioning: Versioning::Versioned(Arc::clone(self) as Arc<dyn VersionInventory>),
            holds: Holds::Retention(Arc::clone(self) as Arc<dyn RetentionHolds>),
            locality: Locality::Remote { observed: "memory".into() },
            durability: Durability::ProviderDurable { observed: "memory".into() },
            stage_expiry: StageExpiry {
                observed: "memory-bounded".into(),
                max_age: Duration::from_secs(3600),
            },
        };
        // One write, no client barrier: the lease space mounts the leaf itself.
        let opened = OpenedProvider::from_probed(
            profile,
            Arc::clone(self) as Arc<dyn BlobStore>,
            Arc::clone(self) as Arc<dyn BlobStore>,
            root,
        )?;
        let retirement =
            RetirementHandle::new(Arc::clone(self) as Arc<dyn BlobRetirement>, root)?;
        Ok((opened, retirement))
    }

    /// Opens this store as [`Self::open_with_retirement`] does, with every space reaching it through `decorate`: a
    /// test's fault-injecting or observing [`BlobStore`] decorator. Retirement reaches the store undecorated.
    pub fn open_decorated(
        self: &Arc<Self>,
        root: &StorageRoot,
        decorate: impl FnOnce(Arc<dyn BlobStore>) -> Arc<dyn BlobStore>,
    ) -> Result<(OpenedProvider, RetirementHandle)> {
        let (probed, retirement) = self.open_with_retirement(root)?;
        let decorated = decorate(Arc::clone(self) as Arc<dyn BlobStore>);
        Ok((OpenedProvider::from_probed(probed.profile, Arc::clone(&decorated), decorated, root)?, retirement))
    }

    #[cfg(test)]
    pub fn set_clock_micros(&self, now_micros: i64) {
        self.state.lock().now = now_micros;
    }

    /// Forks an independent CoW snapshot of this in-memory blob store.
    /// Every stored [`Bytes`] payload is shared by reference count with zero byte copying, while
    /// future writes, deletes, holds, and tags in either store stay completely isolated.
    pub fn fork_snapshot(&self) -> Arc<Self> {
        let state = self.state.lock();
        Arc::new(Self {
            namespace: self.namespace.clone(),
            state: Mutex::new(State {
                objects: state.objects.clone(),
                staged: state.staged.clone(),
                fork_allocations: state.fork_allocations.clone(),
                now: state.now,
            }),
            next_tag: AtomicU64::new(self.next_tag.load(Ordering::Relaxed)),
            report_sha256: self.report_sha256,
            tagging: self.tagging,
        })
    }

    fn physical_version(&self, key: &ObjectKey, version: &str) -> PhysicalObjectVersion {
        PhysicalObjectVersion {
            namespace: ObjectNamespace {
                bucket: self.namespace.to_string(),
                endpoint: Some("memory:".into()),
                region: None,
            },
            key: key.to_string(),
            version: version.to_owned(),
        }
    }

    fn mint_entry(&self, bytes: Bytes, creator: Option<Creator>, digest: OnceCell<[u8; 32]>) -> StoredEntry {
        let seq = self.next_tag.fetch_add(1, Ordering::Relaxed);
        let tag = match self.tagging {
            Tagging::Monotonic => Tag(format!("etag-{seq}")),
            Tagging::ContentSha256 => {
                let digest = *digest.get_or_init(|| sha256(&bytes));
                let mut hex = String::with_capacity(66);
                hex.push('"');
                for byte in digest {
                    use std::fmt::Write as _;
                    let _ = write!(&mut hex, "{byte:02x}");
                }
                hex.push('"');
                Tag(hex)
            }
        };
        StoredEntry { bytes, digest, tag, version_id: format!("v-{seq}"), hold_until: None, creator }
    }

    fn meta_of(&self, key: &ObjectKey, entry: &StoredEntry) -> BlobMeta {
        BlobMeta {
            key: key.clone(),
            size: entry.bytes.len() as u64,
            tag: entry.tag.clone(),
            sha256: self.report_sha256.then(|| entry.sha256()),
            version: Some(self.physical_version(key, &entry.version_id)),
        }
    }

    fn parse_token(&self, token: &UploadToken) -> Result<Uuid> {
        token.verify_namespace(&self.namespace)?;
        token.body(STAGED_UPLOAD)
            .and_then(|body| Uuid::from_slice(body).ok())
            .ok_or_else(|| Error::Unsent("invalid memory upload token".into()))
    }

    fn fork_allocation(&self, token: &ForkUploadToken) -> Result<Uuid> {
        token.verify_namespace(&self.namespace)?;
        token.body(FORK_UPLOAD)
            .and_then(|body| Uuid::from_slice(body).ok())
            .ok_or_else(|| Error::Unsent("invalid memory fork handle".into()))
    }
}

#[async_trait]
impl BlobStore for MemoryBlobStore {
    fn namespace(&self) -> &NamespaceId {
        &self.namespace
    }

    async fn create(&self, key: &ObjectKey, bytes: Bytes) -> Result<CreateOutcome> {
        let mut state = self.state.lock();
        if state.objects.contains_key(key) {
            return Ok(CreateOutcome::Occupied);
        }
        let entry = self.mint_entry(bytes, None, OnceCell::new());
        let tag = entry.tag.clone();
        state.objects.insert(key.clone(), entry);
        Ok(CreateOutcome::Created(tag))
    }

    async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> Result<ReplaceOutcome> {
        let mut state = self.state.lock();
        let Some(existing) = state.objects.get_mut(key) else {
            return Ok(ReplaceOutcome::Conflict);
        };
        if &existing.tag != tag {
            return Ok(ReplaceOutcome::Conflict);
        }
        let mut replacement = self.mint_entry(bytes, None, OnceCell::new());
        replacement.hold_until = existing.hold_until;
        *existing = replacement;
        Ok(ReplaceOutcome::Replaced(existing.tag.clone()))
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<DeleteOutcome> {
        let mut state = self.state.lock();
        match state.objects.get(key) {
            None => Ok(DeleteOutcome::Missing),
            Some(existing) if &existing.tag == tag => {
                state.objects.remove(key);
                Ok(DeleteOutcome::Deleted)
            }
            Some(_) => Ok(DeleteOutcome::Conflict),
        }
    }

    async fn read(
        &self,
        key: &ObjectKey,
        range: Option<Range<u64>>,
        ctx: &ReadContext,
    ) -> Result<Bytes> {
        if let Some(lease) = ctx.lease() {
            lease.check()?;
        }
        let state = self.state.lock();
        let entry = state
            .objects
            .get(key)
            .ok_or_else(|| Error::MissingObject(key.to_string()))?;
        match range {
            None => Ok(entry.bytes.clone()),
            Some(range) => {
                let len = entry.bytes.len() as u64;
                if range.start > range.end || range.end > len {
                    return Err(Error::InvalidRange {
                        key: key.to_string(),
                        start: range.start,
                        end: range.end,
                        length: len,
                    });
                }
                Ok(entry.bytes.slice(range.start as usize..range.end as usize))
            }
        }
    }

    async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<BlobMeta> {
        if let Some(lease) = ctx.lease() {
            lease.check()?;
        }
        let state = self.state.lock();
        let entry = state
            .objects
            .get(key)
            .ok_or_else(|| Error::MissingObject(key.to_string()))?;
        Ok(self.meta_of(key, entry))
    }

    async fn get_tagged(
        &self,
        key: &ObjectKey,
        ctx: &ReadContext,
    ) -> Result<Option<(Bytes, Tag)>> {
        if let Some(lease) = ctx.lease() {
            lease.check()?;
        }
        let state = self.state.lock();
        Ok(state.objects.get(key).map(|entry| (entry.bytes.clone(), entry.tag.clone())))
    }

    async fn list_page(
        &self,
        prefix: Option<&ObjectKey>,
        continuation: Option<&ListContinuation>,
        limit: usize,
        ctx: &ReadContext,
    ) -> Result<ListPage> {
        if let Some(lease) = ctx.lease() {
            lease.check()?;
        }
        let state = self.state.lock();
        let after = continuation.map(ListContinuation::as_str);
        let size = PageSize(limit);
        let page = Page::cut(
            state.listing(prefix, after, true).take(size.ask()).map(|(key, entry)| self.meta_of(key, entry)).collect(), size,
        );
        let next = page.resume().map(|last| ListContinuation::new(last.key.as_str()));
        Ok(ListPage { entries: page.into_items(), next })
    }

    async fn list_children(
        &self, prefix: &ObjectKey, request: ChildRequest, ctx: &ReadContext,
    ) -> Result<ChildPage> {
        if let Some(lease) = ctx.lease() {
            lease.check()?;
        }
        let max = const { NonZeroUsize::new(DEFAULT_LIST_PAGE_LIMIT).unwrap() };
        let (limit, continuation) = request.provider_page(max, prefix)?;
        let directory = format!("{prefix}/");
        let state = self.state.lock();
        let lower_bound = |cursor: Option<&ListContinuation>| match cursor {
            Some(cursor) if cursor.as_str().starts_with(&directory) => {
                let name = cursor.as_str();
                if let Some(base) = name.strip_suffix('/') {
                    // The byte after '/' in key order skips the entire collapsed subtree.
                    Bound::Included(format!("{base}0"))
                } else {
                    Bound::Excluded(name.to_owned())
                }
            }
            _ => Bound::Included(directory.clone()),
        };
        let mut lower = lower_bound(continuation.as_ref());
        let mut keys = Vec::new();
        let mut child_prefixes = Vec::new();
        let mut last = None;
        for index in 0..=limit.get() {
            let bound = match &lower {
                Bound::Included(name) => Bound::Included(name.as_str()),
                Bound::Excluded(name) => Bound::Excluded(name.as_str()),
                Bound::Unbounded => Bound::Unbounded,
            };
            let Some((key, _)) = state.objects.range::<str, _>((bound, Bound::Unbounded)).next() else { break };
            let Some(name) = key.as_str().strip_prefix(&directory) else { break };
            if index == limit.get() {
                let last = last.ok_or_else(|| Error::Task("a full page of children holds none".into()))?;
                let tail = ChildTail::More(ChildCursor::Provider(last));
                return Ok(ChildPage { keys, child_prefixes, unreadable: 0, missing_names: false, tail });
            }
            let cursor = match name.split_once('/') {
                Some((child, _)) => {
                    child_prefixes.push(child.to_owned());
                    ListContinuation::new(format!("{directory}{child}/"))
                }
                None => {
                    keys.push(key.clone());
                    ListContinuation::new(key.as_str())
                }
            };
            lower = lower_bound(Some(&cursor));
            last = Some(cursor);
        }
        Ok(ChildPage { keys, child_prefixes, unreadable: 0, missing_names: false, tail: ChildTail::End })
    }

    async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> Result<UploadToken> {
        let bytes = match payload {
            StagePayload::Bytes(bytes) => bytes,
            StagePayload::File(path) => {
                Bytes::from(crate::object::read_staged_file(&path).await.map_err(|e| Error::io(&path, e))?)
            }
        };
        let id = Uuid::from_u128(
            0xB10B_57A6_0000_0000_0000_0000_0000_0000
                | u128::from(self.next_tag.fetch_add(1, Ordering::Relaxed)),
        );
        self.state.lock().staged.insert(
            id,
            StagedEntry { key: key.clone(), bytes, aborted: false, completed: false },
        );
        Ok(UploadToken::mint(self.namespace.clone(), key.clone(), STAGED_UPLOAD, id.as_bytes()))
    }

    async fn complete(&self, token: &UploadToken) -> Result<CreateOutcome> {
        let id = self.parse_token(token)?;
        let mut state = self.state.lock();
        let State { objects, staged, .. } = &mut *state;
        let Some(staged) = staged.get_mut(&id) else {
            return Err(Error::MissingObject(token.key().to_string()));
        };
        if staged.aborted {
            return Err(Error::Closed("staged upload was aborted".into()));
        }
        let key = staged.key.clone();
        let bytes = staged.bytes.clone();
        let op = Creator::Staged(UploadOperationId::from_uuid(id));
        if staged.completed {
            let observation = match objects.get(&key) {
                Some(entry) => crate::publish::EndedUploadObservation::Present {
                    tag: entry.tag.clone(),
                    content_matches: entry.bytes == bytes,
                    operation_matches: entry.creator == Some(op),
                },
                None => crate::publish::EndedUploadObservation::Absent,
            };
            return crate::publish::settle_ended_upload_observation(
                &key,
                observation,
                "staged upload ended without creating the occupying object",
                "staged upload already completed and key is absent",
            );
        }
        if objects.contains_key(&key) {
            return Ok(CreateOutcome::Occupied);
        }
        staged.completed = true;
        let entry = self.mint_entry(bytes, Some(op), OnceCell::new());
        let tag = entry.tag.clone();
        objects.insert(key, entry);
        Ok(CreateOutcome::Created(tag))
    }

    async fn abort(&self, token: &UploadToken) -> Result<AbortOutcome> {
        let id = self.parse_token(token)?;
        let mut state = self.state.lock();
        let State { objects, staged, .. } = &mut *state;
        match staged.get_mut(&id) {
            Some(entry) if !entry.aborted && !entry.completed => {
                entry.aborted = true;
                Ok(AbortOutcome::Revoked)
            }
            Some(entry) if entry.completed => {
                let op = Creator::Staged(UploadOperationId::from_uuid(id));
                let completed = objects
                    .get(&entry.key)
                    .filter(|stored| stored.creator == Some(op) && stored.bytes == entry.bytes)
                    .map(|stored| self.meta_of(&entry.key, stored));
                Ok(AbortOutcome::AlreadyEnded { completed })
            }
            _ => Ok(AbortOutcome::AlreadyEnded { completed: None }),
        }
    }

    async fn completed(&self, token: &UploadToken) -> Result<Option<BlobMeta>> {
        let id = self.parse_token(token)?;
        let state = self.state.lock();
        let Some(staged) = state.staged.get(&id) else {
            return Ok(None);
        };
        if !staged.completed {
            return Ok(None);
        }
        let op = Creator::Staged(UploadOperationId::from_uuid(id));
        Ok(state
            .objects
            .get(&staged.key)
            .filter(|entry| entry.creator == Some(op) && entry.bytes == staged.bytes)
            .map(|entry| self.meta_of(&staged.key, entry)))
    }

    async fn allocate_fork(&self, key: &ObjectKey, id: ForkUploadId, _size: u64) -> Result<ForkUploadToken> {
        let allocation = Uuid::from_u128(
            0xB10B_F09C_0000_0000_0000_0000_0000_0000
                | u128::from(self.next_tag.fetch_add(1, Ordering::Relaxed)),
        );
        let token = ForkUploadToken::mint(id, self.namespace.clone(), key.clone(), FORK_UPLOAD, allocation.as_bytes());
        self.state.lock().fork_allocations.insert(allocation, token.clone());
        Ok(token)
    }

    async fn transfer_fork(
        &self, token: &ForkUploadToken, payload: StagePayload, expected: ExpectedObject,
    ) -> Result<ForkReply<CreateOutcome>> {
        let allocation = self.fork_allocation(token)?;
        let key = token.key();
        let bytes = payload.into_verified_bytes(key, expected).await?;
        let mut state = self.state.lock();
        if state.fork_allocations.get(&allocation) != Some(token) {
            return Err(Error::Closed("fork upload was cancelled or consumed".into()));
        }
        state.fork_allocations.remove(&allocation);
        if state.objects.contains_key(key) {
            return Ok(token.reply(expected, CreateOutcome::Occupied));
        }
        let entry = self.mint_entry(bytes, Some(Creator::Fork(token.clone())), OnceCell::from(expected.sha256));
        let tag = entry.tag.clone();
        state.objects.insert(key.clone(), entry);
        Ok(token.reply(expected, CreateOutcome::Created(tag)))
    }

    async fn cancel_fork(&self, token: &ForkUploadToken) -> Result<ForkReply<ForkCancellation, ()>> {
        let allocation = self.fork_allocation(token)?;
        let mut state = self.state.lock();
        if let Some(recorded) = state.fork_allocations.get(&allocation) {
            if recorded != token { return Err(Error::InvalidKey(token.key().to_string())); }
            state.fork_allocations.remove(&allocation);
        }
        Ok(token.reply((), ForkCancellation::Fenced))
    }

    async fn completed_fork(
        &self,
        token: &ForkUploadToken,
        expected: ExpectedObject,
    ) -> Result<ForkReply<Option<BlobMeta>>> {
        self.fork_allocation(token)?;
        let op = Creator::Fork(token.clone());
        let state = self.state.lock();
        let observed = state
            .objects
            .get(token.key())
            .filter(|entry| {
                entry.creator == Some(op)
                    && expected.check(token.key(), entry.sha256(), entry.bytes.len() as u64).is_ok()
            })
            .map(|entry| self.meta_of(token.key(), entry));
        Ok(token.reply(expected, observed))
    }
    fn certifies_tagged_absence(&self) -> bool { true }
}

#[async_trait]
impl BlobRetirement for MemoryBlobStore {
    fn namespace(&self) -> &NamespaceId {
        &self.namespace
    }

    async fn erase(&self, key: &ObjectKey) -> Result<EraseOutcome> {
        let mut state = self.state.lock();
        let now = state.now;
        if let Some(entry) = state.objects.get(key)
            && let Some(until) = entry.hold_until
            && until.0 > now
        {
            return Ok(EraseOutcome::Held { until });
        }
        state.objects.remove(key);
        Ok(EraseOutcome::Settled)
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<DeleteOutcome> {
        BlobStore::delete_tagged(self, key, tag).await
    }
}

#[async_trait]
impl VersionInventory for MemoryBlobStore {
    async fn observe_head(&self, key: &ObjectKey) -> Result<BlobMeta> {
        self.head(key, &ReadContext::foreground()).await
    }

    async fn observe_read(
        &self,
        key: &ObjectKey,
        range: Option<Range<u64>>,
    ) -> Result<(Bytes, Option<PhysicalObjectVersion>)> {
        let state = self.state.lock();
        let entry = state
            .objects
            .get(key)
            .ok_or_else(|| Error::MissingObject(key.to_string()))?;
        let bytes = match range {
            None => entry.bytes.clone(),
            Some(range) => {
                let len = entry.bytes.len() as u64;
                if range.start > range.end || range.end > len {
                    return Err(Error::InvalidRange {
                        key: key.to_string(),
                        start: range.start,
                        end: range.end,
                        length: len,
                    });
                }
                entry.bytes.slice(range.start as usize..range.end as usize)
            }
        };
        Ok((bytes, Some(self.physical_version(key, &entry.version_id))))
    }

    async fn list_versions(
        &self,
        prefix: Option<&ObjectKey>,
        continuation: Option<&ListContinuation>,
        limit: usize,
    ) -> Result<VersionPage> {
        let page = self.list_page(prefix, continuation, limit, &ReadContext::foreground()).await?;
        Ok(VersionPage {
            entries: page
                .entries
                .into_iter()
                .map(|m| VersionEntry {
                    version: m.version.unwrap_or_else(|| self.physical_version(&m.key, "v-0")),
                    key: m.key,
                    size: m.size,
                    is_latest: true,
                    is_delete_marker: false,
                })
                .collect(),
            next: page.next,
        })
    }
}

#[async_trait]
impl RetentionHolds for MemoryBlobStore {
    async fn place_hold(
        &self,
        key: &ObjectKey,
        version: &PhysicalObjectVersion,
        retain_until: Timestamp,
    ) -> Result<()> {
        let mut state = self.state.lock();
        let entry = state
            .objects
            .get_mut(key)
            .ok_or_else(|| Error::MissingObject(key.to_string()))?;
        if self.physical_version(key, &entry.version_id) != *version {
            return Err(Error::ConflictingObject(key.to_string()));
        }
        entry.hold_until = Some(retain_until);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn staged_reads_share_the_original_allocation_across_replacement() {
        let store = MemoryBlobStore::new("shared");
        let key = ObjectKey::new("page").unwrap();
        let ctx = ReadContext::foreground();
        let original = Bytes::from(vec![7; 4096]);
        let token = store.stage(&key, StagePayload::Bytes(original.clone())).await.unwrap();
        let CreateOutcome::Created(tag) = store.complete(&token).await.unwrap() else { panic!() };
        let full = store.read(&key, None, &ctx).await.unwrap();
        let range = store.read(&key, Some(13..77), &ctx).await.unwrap();
        let (tagged, _) = store.get_tagged(&key, &ctx).await.unwrap().unwrap();
        let (observed, version) = store.observe_read(&key, Some(13..77)).await.unwrap();
        assert_eq!(full.as_ptr(), original.as_ptr());
        assert_eq!(tagged.as_ptr(), original.as_ptr());
        assert_eq!(range.as_ptr(), original[13..].as_ptr());
        assert_eq!(observed.as_ptr(), range.as_ptr());
        assert_eq!(store.head(&key, &ctx).await.unwrap().sha256, Some(sha256(&original)));

        let next = Bytes::from(vec![8; 4096]);
        assert!(matches!(store.replace(&key, &tag, next.clone()).await.unwrap(), ReplaceOutcome::Replaced(_)));
        let head = store.head(&key, &ctx).await.unwrap();
        assert_ne!(head.version, version);
        assert_eq!(head.sha256, Some(sha256(&next)));
        assert_eq!(store.read(&key, None, &ctx).await.unwrap().as_ptr(), next.as_ptr());
        assert_eq!(full, original);
        assert_eq!(range, original.slice(13..77));
        assert_eq!(observed, range);
    }

    #[tokio::test]
    async fn pages_of_every_limit_list_each_object_once() {
        let store = MemoryBlobStore::new("pages");
        for path in ["a", "b", "c"] { store.create(&ObjectKey::new(path).unwrap(), Bytes::new()).await.unwrap(); }
        for limit in [0, 1, 2, 3, usize::MAX] {
            let (mut told, mut after) = (Vec::new(), None);
            loop {
                let page = store.list_page(None, after.as_ref(), limit, &ReadContext::foreground()).await.unwrap();
                told.extend(page.entries.into_iter().map(|entry| entry.key.to_string()));
                after = page.next;
                if after.is_none() { break; }
            }
            assert_eq!(told, ["a", "b", "c"], "limit {limit}");
        }
    }

    #[tokio::test]
    async fn child_pages_count_common_prefixes_once_before_enforcing_the_limit() {
        let store = MemoryBlobStore::new("children");
        let prefix = ObjectKey::new("parent").unwrap();
        for path in ["parent/a/one", "parent/a/two", "parent/b", "parent/b/one", "parent/c"] {
            store.create(&ObjectKey::new(path).unwrap(), Bytes::new()).await.unwrap();
        }
        let context = ReadContext::foreground();
        let request = |cursor| ChildRequest { limit: NonZeroUsize::new(2).unwrap(), cursor };
        let first = store.list_children(&prefix, request(None), &context).await.unwrap();
        assert_eq!(first.child_prefixes, ["a"]);
        assert_eq!(first.keys, [ObjectKey::new("parent/b").unwrap()]);
        let ChildTail::More(cursor) = first.tail else { panic!() };
        let second = store.list_children(&prefix, request(Some(cursor)), &context).await.unwrap();
        assert_eq!(second.child_prefixes, ["b"]);
        assert_eq!(second.keys, [ObjectKey::new("parent/c").unwrap()]);
        assert!(matches!(second.tail, ChildTail::End));
    }
}
