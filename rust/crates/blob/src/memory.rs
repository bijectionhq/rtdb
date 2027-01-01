//! RTDB's simulated physical versions, retention clock and upload fences.
//! Each immutable payload travels with its tag and physical version across snapshot forks.
#[path = "memory_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod memory_step;
use memory_step::{Completion, ForkRequest, Stage};

use std::{collections::BTreeMap, ops::Range, sync::Arc, time::Duration};

use async_trait::async_trait;
use bijection_object_store::Condition;
use bytes::Bytes;
use parking_lot::Mutex;
use rtdb_storage_encoding::position::{ObjectNamespace, PhysicalObjectVersion};
use rtdb_value::timestamp::Timestamp;
use uuid::Uuid;

use crate::{
    AbortOutcome, BlobMeta, BlobRetirement, BlobStore, ChildPage, ChildRequest, CreateOutcome, DeleteOutcome,
    Durability, EraseOutcome, ExpectedObject, ForkCancellation, ForkReply, ForkUploadId, ForkUploadToken, Holds,
    ListContinuation, ListPage, Locality, NamespaceId, OpenedProvider, ProviderProfile, ReadContext, ReplaceOutcome,
    RetentionHolds, RetirementHandle, StageExpiry, StagePayload, Tag, UploadToken, VersionContinuation, VersionEntry,
    VersionInventory, VersionPage, Versioning, provider, sha256,
};
use rtdb_unit_contract::{Error, ObjectKey, Result, StorageRoot};

const STAGED_UPLOAD: &[u8] = rtdb_storage_encoding::format_tag::named(b"rtdb/memory-upload/v1\0");
pub const FORK_UPLOAD: &[u8] = rtdb_storage_encoding::format_tag::named(b"rtdb/memory-fork-upload/v1\0");

#[derive(Clone, PartialEq, Eq)]
enum Creator {
    Staged(Uuid),
    Fork(ForkUploadToken),
}

#[derive(Clone)]
struct Version {
    bytes: Bytes,
    meta: BlobMeta,
    hold: Option<Timestamp>,
    creator: Option<Creator>,
}

#[derive(Clone, Default)]
struct State {
    versions: BTreeMap<ObjectKey, Version>,
    stages: BTreeMap<Uuid, (ObjectKey, Stage<Bytes>)>,
    forks: BTreeMap<Uuid, ForkUploadToken>,
    sequence: u64,
    now: i64,
    retained_bytes: usize,
}

impl State {
    fn next(&mut self) -> Result<u64> {
        self.sequence = memory_step::next_version(self.sequence).ok_or_else(|| Error::Closed("Version space exhausted".into()))?;
        Ok(self.sequence)
    }

    fn version(&self, key: &ObjectKey) -> Result<&Version> {
        self.versions.get(key).ok_or_else(|| Error::MissingObject(key.to_string()))
    }

    fn owned(&self, key: &ObjectKey, creator: Creator) -> Option<BlobMeta> {
        self.versions.get(key).filter(|v| v.creator.as_ref() == Some(&creator)).map(|v| v.meta.clone())
    }
}

#[derive(Clone, Copy)]
enum Tags { Generation, Content, ReadBack }

pub struct MemoryBlobStore {
    namespace: NamespaceId,
    state: Mutex<State>,
    tags: Tags,
    capacity_bytes: Option<usize>,
}

impl MemoryBlobStore {
    fn mount(namespace: impl Into<String>, tags: Tags, capacity_bytes: Option<usize>) -> Arc<Self> {
        Arc::new(Self { namespace: NamespaceId::from_probe(namespace), state: Mutex::default(), tags, capacity_bytes })
    }

    pub fn new(namespace: impl Into<String>) -> Arc<Self> { Self::mount(namespace, Tags::Generation, None) }
    pub fn with_capacity(namespace: impl Into<String>, capacity_bytes: usize) -> Arc<Self> {
        Self::mount(namespace, Tags::Generation, Some(capacity_bytes))
    }
    pub fn without_native_sha256(namespace: impl Into<String>) -> Arc<Self> { Self::mount(namespace, Tags::ReadBack, None) }
    pub fn content_tagged(namespace: impl Into<String>) -> Arc<Self> { Self::mount(namespace, Tags::Content, None) }

    pub fn retained_bytes(&self) -> usize { self.state.lock().retained_bytes }

    pub fn fork_snapshot(&self) -> Arc<Self> {
        Arc::new(Self {
            namespace: self.namespace.clone(),
            state: Mutex::new(self.state.lock().clone()),
            tags: self.tags,
            capacity_bytes: self.capacity_bytes,
        })
    }

    #[cfg(test)]
    pub fn set_clock_micros(&self, now: i64) { self.state.lock().now = now; }

    fn admit_bytes(&self, state: &State, incoming: usize, released: usize) -> Result<()> {
        match self.capacity_bytes {
            Some(limit) if !memory_step::fits(limit, state.retained_bytes, incoming, released) => {
                Err(Error::MemoryLimit { requested: incoming, limit, retained: state.retained_bytes })
            }
            _ => Ok(()),
        }
    }

    fn write(
        &self, state: &mut State, key: &ObjectKey, bytes: Bytes, condition: Condition, creator: Option<Creator>,
        already_charged: usize,
    ) -> Result<Tag> {
        if !condition.holds(state.versions.get(key).map(|version| &version.meta.tag)) {
            return Err(Error::RegisterChanged { key: key.to_string() });
        }
        let previous = state.versions.get(key).map_or(0, |version| version.bytes.len());
        let incoming = bytes.len();
        self.admit_bytes(state, incoming, previous.saturating_add(already_charged))?;
        let meta = self.describe(key, &bytes, state.next()?);
        let tag = meta.tag.clone();
        state.versions.insert(key.clone(), Version { bytes, meta, hold: None, creator });
        state.retained_bytes = memory_step::retained_after(state.retained_bytes, previous, incoming);
        Ok(tag)
    }

    fn describe(&self, key: &ObjectKey, bytes: &Bytes, revision: u64) -> BlobMeta {
        let digest = sha256(bytes);
        let (tag, stated) = match self.tags {
            Tags::Generation => (Tag(format!("etag-{revision}")), Some(digest)),
            Tags::ReadBack => (Tag(format!("etag-{revision}")), None),
            Tags::Content => (Tag(format!("\"{:x}\"", <sha2::Sha256 as sha2::Digest>::digest(bytes))), Some(digest)),
        };
        let version = PhysicalObjectVersion {
            namespace: ObjectNamespace { bucket: self.namespace.to_string(), endpoint: Some("memory:".into()), region: None },
            key: key.to_string(), version: format!("v-{revision}"),
        };
        BlobMeta { key: key.clone(), size: bytes.len() as u64, tag, sha256: stated, version: Some(version) }
    }

    fn create_as(
        &self, state: &mut State, key: &ObjectKey, bytes: Bytes, creator: Option<Creator>, already_charged: usize,
    ) -> Result<CreateOutcome> {
        match self.write(state, key, bytes, Condition::Absent, creator, already_charged) {
            Ok(tag) => Ok(CreateOutcome::Created(tag)),
            Err(Error::RegisterChanged { .. }) => Ok(CreateOutcome::Occupied),
            Err(error) => Err(error),
        }
    }

    fn stage_id(&self, token: &UploadToken) -> Result<Uuid> {
        token.verify_namespace(&self.namespace)?;
        token.body(STAGED_UPLOAD).and_then(|body| Uuid::from_slice(body).ok())
            .ok_or_else(|| Error::Unsent("Invalid memory upload".into()))
    }

    fn fork_id(&self, token: &ForkUploadToken) -> Result<Uuid> {
        token.verify_namespace(&self.namespace)?;
        token.body(FORK_UPLOAD).and_then(|body| Uuid::from_slice(body).ok())
            .ok_or_else(|| Error::Unsent("Invalid fork upload".into()))
    }

    pub fn open_with_retirement(
        self: &Arc<Self>,
        clock: Arc<dyn bijection_effects::Monotonic>,
        entropy: Arc<dyn bijection_effects::Entropy>,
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
            clock, entropy,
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
        clock: Arc<dyn bijection_effects::Monotonic>,
        entropy: Arc<dyn bijection_effects::Entropy>,
        root: &StorageRoot,
        decorate: impl FnOnce(Arc<dyn BlobStore>) -> Arc<dyn BlobStore>,
    ) -> Result<(OpenedProvider, RetirementHandle)> {
        let (probed, retirement) = self.open_with_retirement(Arc::clone(&clock), Arc::clone(&entropy), root)?;
        let decorated = decorate(Arc::clone(self) as Arc<dyn BlobStore>);
        Ok((OpenedProvider::from_probed(clock, entropy, probed.profile, Arc::clone(&decorated), decorated, root)?, retirement))
    }

}

#[async_trait]
impl BlobStore for MemoryBlobStore {
    fn namespace(&self) -> &NamespaceId { &self.namespace }
    fn certifies_tagged_absence(&self) -> bool { true }

    async fn create(&self, key: &ObjectKey, bytes: Bytes) -> Result<CreateOutcome> {
        self.create_as(&mut self.state.lock(), key, bytes, None, 0)
    }

    async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> Result<ReplaceOutcome> {
        match self.write(&mut self.state.lock(), key, bytes, Condition::Matches(tag.clone()), None, 0) {
            Ok(tag) => Ok(ReplaceOutcome::Replaced(tag)),
            Err(Error::RegisterChanged { .. }) => Ok(ReplaceOutcome::Conflict),
            Err(error) => Err(error),
        }
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<DeleteOutcome> {
        let mut state = self.state.lock();
        let Some(version) = state.versions.get(key) else { return Ok(DeleteOutcome::Missing) };
        if version.meta.tag != *tag { return Ok(DeleteOutcome::Conflict); }
        if let Some(removed) = state.versions.remove(key) {
            state.retained_bytes = memory_step::retained_after(state.retained_bytes, removed.bytes.len(), 0);
        }
        Ok(DeleteOutcome::Deleted)
    }

    async fn read(&self, key: &ObjectKey, range: Option<Range<u64>>, ctx: &ReadContext) -> Result<Bytes> {
        if let Some(lease) = ctx.lease() { lease.check()?; }
        Ok(self.observe_read(key, range).await?.0)
    }

    async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<BlobMeta> {
        if let Some(lease) = ctx.lease() { lease.check()?; }
        Ok(self.state.lock().version(key)?.meta.clone())
    }

    async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<Option<(Bytes, Tag)>> {
        if let Some(lease) = ctx.lease() { lease.check()?; }
        let state = self.state.lock();
        let Some(version) = state.versions.get(key) else { return Ok(None) };
        Ok(Some((version.bytes.clone(), version.meta.tag.clone())))
    }

    async fn list_page(&self, prefix: Option<&ObjectKey>, after: Option<&ListContinuation>, limit: usize, ctx: &ReadContext) -> Result<ListPage> {
        if let Some(lease) = ctx.lease() { lease.check()?; }
        let state = self.state.lock();
        let keys = state.versions.keys().filter(|key| prefix.is_none_or(|p| key.is_under(p))).cloned();
        let (page, next) = provider::page(keys, after, limit);
        let entries = page.into_iter().map(|key| state.version(&key).map(|v| v.meta.clone())).collect::<Result<_>>()?;
        Ok(ListPage { entries, next })
    }

    async fn list_children(&self, prefix: &ObjectKey, request: ChildRequest, ctx: &ReadContext) -> Result<ChildPage> {
        if let Some(lease) = ctx.lease() { lease.check()?; }
        provider::children(self.state.lock().versions.keys(), prefix, request)
    }

    async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> Result<UploadToken> {
        let bytes = payload.0;
        let incoming = bytes.len();
        let mut state = self.state.lock();
        self.admit_bytes(&state, incoming, 0)?;
        let id = Uuid::from_u128(u128::from(state.next()?));
        state.stages.insert(id, (key.clone(), Stage::Ready(bytes)));
        state.retained_bytes = memory_step::retained_after(state.retained_bytes, 0, incoming);
        Ok(UploadToken::mint(self.namespace.clone(), key.clone(), STAGED_UPLOAD, id.as_bytes()))
    }

    async fn complete(&self, token: &UploadToken) -> Result<CreateOutcome> {
        let id = self.stage_id(token)?;
        let key = token.key();
        let mut state = self.state.lock();
        let creator = Creator::Staged(id);
        let entry = state.stages.get(&id).map(|(held, stage)| (held == key, stage));
        let bytes = match memory_step::completion(entry) {
            Completion::Publish(bytes) => bytes.clone(),
            Completion::CheckOwner => return state.owned(key, creator).map(|m| CreateOutcome::Created(m.tag))
                .ok_or_else(|| Error::Closed("Completed upload no longer owns its key".into())),
            Completion::Inactive => return Err(Error::Closed("Inactive upload".into())),
        };
        let staged_len = bytes.len();
        let outcome = self.create_as(&mut state, key, bytes, Some(creator), staged_len)?;
        if let CreateOutcome::Created(_) = &outcome {
            state.stages.insert(id, (key.clone(), Stage::Published));
            state.retained_bytes = memory_step::retained_after(state.retained_bytes, staged_len, 0);
        }
        Ok(outcome)
    }

    async fn abort(&self, token: &UploadToken) -> Result<AbortOutcome> {
        let id = self.stage_id(token)?;
        let mut state = self.state.lock();
        let (key, stage) = state.stages.get_mut(&id).ok_or_else(|| Error::MissingObject(token.key().to_string()))?;
        if key != token.key() { return Err(Error::InvalidKey(token.key().to_string())); }
        let staged_len = match stage { Stage::Ready(bytes) => bytes.len(), _ => 0 };
        if memory_step::revoke(stage) {
            state.retained_bytes = memory_step::retained_after(state.retained_bytes, staged_len, 0);
            return Ok(AbortOutcome::Revoked);
        }
        Ok(AbortOutcome::AlreadyEnded { completed: state.owned(token.key(), Creator::Staged(id)) })
    }

    async fn completed(&self, token: &UploadToken) -> Result<Option<BlobMeta>> {
        let id = self.stage_id(token)?;
        Ok(self.state.lock().owned(token.key(), Creator::Staged(id)))
    }

    async fn allocate_fork(&self, key: &ObjectKey, id: ForkUploadId, _: u64) -> Result<ForkUploadToken> {
        let mut state = self.state.lock();
        let handle = Uuid::from_u128(u128::from(state.next()?));
        let token = ForkUploadToken::mint(id, self.namespace.clone(), key.clone(), FORK_UPLOAD, handle.as_bytes());
        state.forks.insert(handle, token.clone());
        Ok(token)
    }

    async fn transfer_fork(&self, token: &ForkUploadToken, payload: StagePayload, expected: ExpectedObject) -> Result<ForkReply<CreateOutcome>> {
        let id = self.fork_id(token)?;
        let bytes = payload.into_verified_bytes(token.key(), expected)?;
        let mut state = self.state.lock();
        let exact = state.forks.get(&id).map(|held| held == token);
        if !memory_step::permits_fork(ForkRequest::Transfer, exact) {
            return Err(Error::Closed("Inactive fork upload".into()));
        }
        state.forks.remove(&id);
        let answer = self.create_as(&mut state, token.key(), bytes, Some(Creator::Fork(token.clone())), 0)?;
        Ok(token.reply(expected, answer))
    }

    async fn cancel_fork(&self, token: &ForkUploadToken) -> Result<ForkReply<ForkCancellation, ()>> {
        let id = self.fork_id(token)?;
        let mut state = self.state.lock();
        let exact = state.forks.get(&id).map(|held| held == token);
        if !memory_step::permits_fork(ForkRequest::Cancel, exact) {
            return Err(Error::InvalidKey(token.key().to_string()));
        }
        state.forks.remove(&id);
        Ok(token.reply((), ForkCancellation::Fenced))
    }

    async fn completed_fork(&self, token: &ForkUploadToken, expected: ExpectedObject) -> Result<ForkReply<Option<BlobMeta>>> {
        self.fork_id(token)?;
        let state = self.state.lock();
        let owned = state.owned(token.key(), Creator::Fork(token.clone()));
        if let Some(meta) = &owned {
            let bytes = &state.version(token.key())?.bytes;
            if expected.check(token.key(), sha256(bytes), meta.size).is_err() { return Ok(token.reply(expected, None)); }
        }
        Ok(token.reply(expected, owned))
    }
}

#[async_trait]
impl BlobRetirement for MemoryBlobStore {
    fn namespace(&self) -> &NamespaceId { &self.namespace }

    async fn erase(&self, key: &ObjectKey) -> Result<EraseOutcome> {
        let mut state = self.state.lock();
        if let Some(version) = state.versions.get(key) {
            if let Some(until) = memory_step::active_hold(version.hold.map(|t| t.0), state.now) {
                return Ok(EraseOutcome::Held { until: Timestamp(until) });
            }
            if let Some(removed) = state.versions.remove(key) {
                state.retained_bytes = memory_step::retained_after(state.retained_bytes, removed.bytes.len(), 0);
            }
        }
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

    async fn observe_read(&self, key: &ObjectKey, range: Option<Range<u64>>) -> Result<(Bytes, Option<PhysicalObjectVersion>)> {
        let state = self.state.lock();
        let version = state.version(key)?;
        let meta = &version.meta;
        let bytes = match range {
            None => version.bytes.clone(),
            Some(r) if !memory_step::readable(r.start, r.end, meta.size) => return Err(Error::InvalidRange {
                key: key.to_string(), start: r.start, end: r.end, length: meta.size,
            }),
            Some(r) => version.bytes.slice(r.start as usize..r.end as usize),
        };
        Ok((bytes, meta.version.clone()))
    }

    async fn list_versions(&self, prefix: Option<&ObjectKey>, continuation: Option<&VersionContinuation>, limit: usize) -> Result<VersionPage> {
        let continuation = match continuation {
            None => None,
            Some(VersionContinuation::Memory(cursor)) => Some(cursor),
            #[cfg(any(feature = "s3", feature = "gcs", feature = "azure"))]
            Some(VersionContinuation::Cloud(_)) => return Err(Error::InvalidInventory { key: self.namespace.to_string() }),
        };
        let page = self.list_page(prefix, continuation, limit, &ReadContext::foreground()).await?;
        let entries = page.entries.into_iter().map(|meta| {
            let version = meta.version.ok_or_else(|| Error::InvalidInventory { key: meta.key.to_string() })?;
            Ok(VersionEntry { key: meta.key, version, size: meta.size, is_latest: Some(true), is_delete_marker: false })
        }).collect::<Result<_>>()?;
        Ok(VersionPage { entries, next: page.next.map(VersionContinuation::Memory) })
    }
}

#[async_trait]
impl RetentionHolds for MemoryBlobStore {
    async fn place_hold(&self, key: &ObjectKey, version: &PhysicalObjectVersion, until: Timestamp) -> Result<()> {
        let mut state = self.state.lock();
        let current = state.versions.get_mut(key).ok_or_else(|| Error::MissingObject(key.to_string()))?;
        if current.meta.version.as_ref() != Some(version) { return Err(Error::ConflictingObject(key.to_string())); }
        current.hold = Some(until);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::num::NonZeroUsize;
    use crate::ChildTail;

    #[tokio::test]
    async fn snapshot_retains_tags_when_a_sibling_is_erased() {
        let source = MemoryBlobStore::new("snapshot");
        let key = ObjectKey::new("a").unwrap();
        let bytes = Bytes::from_static(b"first");
        let CreateOutcome::Created(tag) = source.create(&key, bytes.clone()).await.unwrap() else { panic!() };
        let fork = source.fork_snapshot();
        source.erase(&key).await.unwrap();
        assert_eq!(fork.get_tagged(&key, &ReadContext::foreground()).await.unwrap(), Some((bytes, tag)));
    }

    #[tokio::test]
    async fn snapshot_checks_the_tag_of_its_own_payload() {
        let source = MemoryBlobStore::content_tagged("snapshot");
        let key = ObjectKey::new("a").unwrap();
        let original = Bytes::from_static(b"first");
        let CreateOutcome::Created(tag) = source.create(&key, original.clone()).await.unwrap() else { panic!() };
        let fork = source.fork_snapshot();
        let ReplaceOutcome::Replaced(next) = source.replace(&key, &tag, Bytes::from_static(b"next")).await.unwrap() else { panic!() };
        assert!(matches!(fork.replace(&key, &next, Bytes::new()).await.unwrap(), ReplaceOutcome::Conflict));
        assert_eq!(fork.get_tagged(&key, &ReadContext::foreground()).await.unwrap(), Some((original, tag.clone())));
        assert!(matches!(fork.replace(&key, &tag, Bytes::new()).await.unwrap(), ReplaceOutcome::Replaced(_)));
    }

    #[tokio::test]
    async fn staged_reads_share_the_original_allocation_across_replacement() {
        let store = MemoryBlobStore::new("shared");
        let key = ObjectKey::new("page").unwrap();
        let ctx = ReadContext::foreground();
        let original = Bytes::from(vec![7; 4096]);
        let token = store.stage(&key, StagePayload(original.clone())).await.unwrap();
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

    #[tokio::test]
    async fn capacity_limit_enforces_stored_and_staged_bytes_and_reclaims_on_removal() {
        let store = MemoryBlobStore::with_capacity("capped", 10);
        let a = ObjectKey::new("a").unwrap();
        let b = ObjectKey::new("b").unwrap();
        let CreateOutcome::Created(tag_a) = store.create(&a, Bytes::from(vec![1; 6])).await.unwrap() else { panic!() };
        assert_eq!(store.retained_bytes(), 6);

        let err = store.create(&b, Bytes::from(vec![2; 5])).await.unwrap_err();
        assert!(matches!(err, Error::MemoryLimit { requested: 5, limit: 10, retained: 6 }));
        assert_eq!(rtdb_value::error::Anomaly::from(err).code, rtdb_unit_contract::error::MEMORY_LIMIT);
        assert_eq!(store.retained_bytes(), 6);

        let token = store.stage(&b, StagePayload(Bytes::from(vec![2; 4]))).await.unwrap();
        assert_eq!(store.retained_bytes(), 10);
        assert!(matches!(
            store.stage(&ObjectKey::new("c").unwrap(), StagePayload(Bytes::from(vec![3; 1]))).await,
            Err(Error::MemoryLimit { requested: 1, limit: 10, retained: 10 })
        ));
        assert!(matches!(store.complete(&token).await.unwrap(), CreateOutcome::Created(_)));
        assert_eq!(store.retained_bytes(), 10);

        let err = store.replace(&a, &tag_a, Bytes::from(vec![9; 7])).await.unwrap_err();
        assert!(matches!(err, Error::MemoryLimit { requested: 7, limit: 10, retained: 10 }));
        assert!(matches!(store.replace(&a, &tag_a, Bytes::from(vec![9; 5])).await.unwrap(), ReplaceOutcome::Replaced(tag_a2) if {
            let _ = tag_a2;
            true
        }));
        assert_eq!(store.retained_bytes(), 9);

        let token_c = store.stage(&ObjectKey::new("c").unwrap(), StagePayload(Bytes::from(vec![3; 1]))).await.unwrap();
        assert_eq!(store.retained_bytes(), 10);
        assert_eq!(store.abort(&token_c).await.unwrap(), AbortOutcome::Revoked);
        assert_eq!(store.retained_bytes(), 9);

        assert_eq!(store.erase(&b).await.unwrap(), EraseOutcome::Settled);
        assert_eq!(store.retained_bytes(), 5);
        assert!(matches!(store.create(&b, Bytes::from(vec![2; 5])).await.unwrap(), CreateOutcome::Created(_)));
        assert_eq!(store.retained_bytes(), 10);
    }
}
