//! RTDB's simulated physical versions, retention clock and upload fences.
//! The shared Memory owns all live bytes and performs the conditional mutations.
use std::{collections::BTreeMap, ops::Range, sync::Arc, time::Duration};

use async_trait::async_trait;
use bijection_object_store::{Condition, Memory, ObjectStore, Objects, RegisterError};
use bytes::Bytes;
use futures::FutureExt;
use parking_lot::Mutex;
use rtdb_value::{position::{ObjectNamespace, PhysicalObjectVersion}, timestamp::Timestamp};
use uuid::Uuid;

use crate::{
    AbortOutcome, BlobMeta, BlobRetirement, BlobStore, ChildPage, ChildRequest, CreateOutcome,
    DeleteOutcome, Durability, EraseOutcome, Error, ExpectedObject, ForkCancellation, ForkReply,
    ForkUploadId, ForkUploadToken, Holds, ListContinuation, ListPage, Locality, NamespaceId, ObjectKey,
    OpenedProvider, ProviderProfile, ReadContext, ReplaceOutcome, Result, RetentionHolds, RetirementHandle,
    StageExpiry, StagePayload, StorageRoot, Tag, UploadToken, VersionEntry, VersionInventory, VersionPage,
    Versioning, provider, sha256,
};

const STAGED_UPLOAD: &[u8] = rtdb_value::format_tag::named(b"rtdb/memory-upload/v1\0");
pub const FORK_UPLOAD: &[u8] = rtdb_value::format_tag::named(b"rtdb/memory-fork-upload/v1\0");

#[derive(Clone, PartialEq, Eq)]
enum Creator {
    Staged(Uuid),
    Fork(ForkUploadToken),
}

#[derive(Clone)]
struct Version {
    meta: BlobMeta,
    hold: Option<Timestamp>,
    creator: Option<Creator>,
}

#[derive(Clone)]
enum Stage {
    Ready(Bytes),
    Cancelled,
    Published,
}

#[derive(Clone, Default)]
struct State {
    bytes: Arc<Memory>,
    versions: BTreeMap<ObjectKey, Version>,
    stages: BTreeMap<Uuid, (ObjectKey, Stage)>,
    forks: BTreeMap<Uuid, ForkUploadToken>,
    sequence: u64,
    now: i64,
}

// Only the foundation's immediate memory port is polled under the snapshot lock.
// No simulator task may interleave a physical write and its version evidence.
fn immediate<T>(key: &ObjectKey, work: impl Future<Output = std::result::Result<T, RegisterError>>) -> Result<T> {
    work.now_or_never().ok_or_else(|| Error::Task("Memory suspended within a snapshot".into()))?
        .map_err(|error| provider::failure(key.as_str(), error))
}

impl State {
    fn next(&mut self) -> Result<u64> {
        self.sequence = self.sequence.checked_add(1).ok_or_else(|| Error::Closed("Version space exhausted".into()))?;
        Ok(self.sequence)
    }

    fn get(&self, key: &ObjectKey) -> Result<(Bytes, Tag)> {
        immediate(key, self.bytes.get(key.as_str()))?.ok_or_else(|| Error::MissingObject(key.to_string()))
    }

    fn version(&self, key: &ObjectKey) -> Result<&Version> {
        self.versions.get(key).ok_or_else(|| Error::MissingObject(key.to_string()))
    }

    fn writable(&mut self) -> Result<&Memory> {
        if Arc::strong_count(&self.bytes) > 1 {
            let copy = Memory::default();
            for key in self.versions.keys() {
                immediate(key, copy.put(key.as_str(), self.get(key)?.0))?;
            }
            self.bytes = Arc::new(copy);
        }
        Ok(&self.bytes)
    }

    fn remove(&mut self, key: &ObjectKey) -> Result<()> {
        self.writable()?;
        let (_, generation) = self.get(key)?;
        immediate(key, self.bytes.delete(key.as_str(), Some(generation)))?;
        self.versions.remove(key);
        Ok(())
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
}

impl MemoryBlobStore {
    fn mount(namespace: impl Into<String>, tags: Tags) -> Arc<Self> {
        Arc::new(Self { namespace: NamespaceId::from_probe(namespace), state: Mutex::default(), tags })
    }

    pub fn new(namespace: impl Into<String>) -> Arc<Self> { Self::mount(namespace, Tags::Generation) }
    pub fn without_native_sha256(namespace: impl Into<String>) -> Arc<Self> { Self::mount(namespace, Tags::ReadBack) }
    pub fn content_tagged(namespace: impl Into<String>) -> Arc<Self> { Self::mount(namespace, Tags::Content) }

    pub fn fork_snapshot(&self) -> Arc<Self> {
        Arc::new(Self { namespace: self.namespace.clone(), state: Mutex::new(self.state.lock().clone()), tags: self.tags })
    }

    #[cfg(test)]
    pub fn set_clock_micros(&self, now: i64) { self.state.lock().now = now; }

    fn write(
        &self, state: &mut State, key: &ObjectKey, bytes: Bytes, condition: Condition, creator: Option<Creator>,
    ) -> Result<Tag> {
        let revision = state.next()?;
        let size = bytes.len() as u64;
        let digest = sha256(&bytes);
        let tag = match self.tags {
            Tags::Generation | Tags::ReadBack => Tag(format!("etag-{revision}")),
            Tags::Content => Tag(format!("\"{:x}\"", <sha2::Sha256 as sha2::Digest>::digest(&bytes))),
        };
        let version = PhysicalObjectVersion {
            namespace: ObjectNamespace { bucket: self.namespace.to_string(), endpoint: Some("memory:".into()), region: None },
            key: key.to_string(), version: format!("v-{revision}"),
        };
        let meta = BlobMeta { key: key.clone(), size, tag: tag.clone(), version: Some(version),
            sha256: (!matches!(self.tags, Tags::ReadBack)).then_some(digest) };
        let hold = None;
        immediate(key, state.writable()?.put_if(key.as_str(), bytes, condition))?;
        state.versions.insert(key.clone(), Version { meta, hold, creator });
        Ok(tag)
    }

    fn create_as(&self, state: &mut State, key: &ObjectKey, bytes: Bytes, creator: Option<Creator>) -> Result<CreateOutcome> {
        match self.write(state, key, bytes, Condition::Absent, creator) {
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
        clock: Arc<dyn logkeeper_effects::Monotonic>,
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
            clock,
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
        clock: Arc<dyn logkeeper_effects::Monotonic>,
        root: &StorageRoot,
        decorate: impl FnOnce(Arc<dyn BlobStore>) -> Arc<dyn BlobStore>,
    ) -> Result<(OpenedProvider, RetirementHandle)> {
        let (probed, retirement) = self.open_with_retirement(Arc::clone(&clock), root)?;
        let decorated = decorate(Arc::clone(self) as Arc<dyn BlobStore>);
        Ok((OpenedProvider::from_probed(clock, probed.profile, Arc::clone(&decorated), decorated, root)?, retirement))
    }

}

#[async_trait]
impl BlobStore for MemoryBlobStore {
    fn namespace(&self) -> &NamespaceId { &self.namespace }
    fn certifies_tagged_absence(&self) -> bool { true }

    async fn create(&self, key: &ObjectKey, bytes: Bytes) -> Result<CreateOutcome> {
        self.create_as(&mut self.state.lock(), key, bytes, None)
    }

    async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> Result<ReplaceOutcome> {
        let mut state = self.state.lock();
        if !state.versions.get(key).is_some_and(|v| &v.meta.tag == tag) { return Ok(ReplaceOutcome::Conflict); }
        state.writable()?;
        let generation = state.get(key)?.1;
        self.write(&mut state, key, bytes, Condition::Matches(generation), None).map(ReplaceOutcome::Replaced)
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<DeleteOutcome> {
        let mut state = self.state.lock();
        let Some(version) = state.versions.get(key) else { return Ok(DeleteOutcome::Missing) };
        if version.meta.tag != *tag { return Ok(DeleteOutcome::Conflict); }
        state.remove(key)?;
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
        Ok(Some((state.get(key)?.0, version.meta.tag.clone())))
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
        let bytes = payload.into_bytes().await?;
        let mut state = self.state.lock();
        let id = Uuid::from_u128(u128::from(state.next()?));
        state.stages.insert(id, (key.clone(), Stage::Ready(bytes)));
        Ok(UploadToken::mint(self.namespace.clone(), key.clone(), STAGED_UPLOAD, id.as_bytes()))
    }

    async fn complete(&self, token: &UploadToken) -> Result<CreateOutcome> {
        let id = self.stage_id(token)?;
        let key = token.key();
        let mut state = self.state.lock();
        let creator = Creator::Staged(id);
        let bytes = match state.stages.get(&id).filter(|(k, _)| k == key).map(|(_, stage)| stage) {
            Some(Stage::Ready(bytes)) => bytes.clone(),
            Some(Stage::Published) => return state.owned(key, creator).map(|m| CreateOutcome::Created(m.tag))
                .ok_or_else(|| Error::Closed("Completed upload no longer owns its key".into())),
            Some(Stage::Cancelled) | None => return Err(Error::Closed("Inactive upload".into())),
        };
        let outcome = self.create_as(&mut state, key, bytes, Some(creator))?;
        if matches!(outcome, CreateOutcome::Created(_)) { state.stages.insert(id, (key.clone(), Stage::Published)); }
        Ok(outcome)
    }

    async fn abort(&self, token: &UploadToken) -> Result<AbortOutcome> {
        let id = self.stage_id(token)?;
        let mut state = self.state.lock();
        let (key, stage) = state.stages.get_mut(&id).ok_or_else(|| Error::MissingObject(token.key().to_string()))?;
        if key != token.key() { return Err(Error::InvalidKey(token.key().to_string())); }
        if matches!(stage, Stage::Ready(_)) {
            *stage = Stage::Cancelled;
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
        let bytes = payload.into_verified_bytes(token.key(), expected).await?;
        let mut state = self.state.lock();
        if state.forks.get(&id) != Some(token) { return Err(Error::Closed("Inactive fork upload".into())); }
        state.forks.remove(&id);
        let answer = self.create_as(&mut state, token.key(), bytes, Some(Creator::Fork(token.clone())))?;
        Ok(token.reply(expected, answer))
    }

    async fn cancel_fork(&self, token: &ForkUploadToken) -> Result<ForkReply<ForkCancellation, ()>> {
        let id = self.fork_id(token)?;
        let mut state = self.state.lock();
        if state.forks.get(&id).is_some_and(|held| held != token) { return Err(Error::InvalidKey(token.key().to_string())); }
        state.forks.remove(&id);
        Ok(token.reply((), ForkCancellation::Fenced))
    }

    async fn completed_fork(&self, token: &ForkUploadToken, expected: ExpectedObject) -> Result<ForkReply<Option<BlobMeta>>> {
        self.fork_id(token)?;
        let state = self.state.lock();
        let owned = state.owned(token.key(), Creator::Fork(token.clone()));
        if let Some(meta) = &owned {
            let bytes = state.get(token.key())?.0;
            if expected.check(token.key(), sha256(&bytes), meta.size).is_err() { return Ok(token.reply(expected, None)); }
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
            if let Some(until) = version.hold.filter(|t| t.0 > state.now) { return Ok(EraseOutcome::Held { until }); }
            state.remove(key)?;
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
        let meta = &state.version(key)?.meta;
        let bytes = match range {
            None => state.get(key)?.0,
            Some(r) if r.start > r.end || r.end > meta.size => return Err(Error::InvalidRange {
                key: key.to_string(), start: r.start, end: r.end, length: meta.size,
            }),
            Some(r) if r.is_empty() => Bytes::new(),
            Some(r) => immediate(key, state.bytes.range_get(key.as_str(), r))?
                .ok_or_else(|| Error::MissingObject(key.to_string()))?,
        };
        Ok((bytes, meta.version.clone()))
    }

    async fn list_versions(&self, prefix: Option<&ObjectKey>, continuation: Option<&ListContinuation>, limit: usize) -> Result<VersionPage> {
        let page = self.list_page(prefix, continuation, limit, &ReadContext::foreground()).await?;
        let entries = page.entries.into_iter().map(|meta| {
            let version = meta.version.ok_or_else(|| Error::InvalidInventory { key: meta.key.to_string() })?;
            Ok(VersionEntry { key: meta.key, version, size: meta.size, is_latest: true, is_delete_marker: false })
        }).collect::<Result<_>>()?;
        Ok(VersionPage { entries, next: page.next })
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
