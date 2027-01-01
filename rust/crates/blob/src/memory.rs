//! RTDB's simulated physical versions, retention clock and upload fences.
//! Each immutable payload travels with its tag and physical version across snapshot forks.
#[path = "memory_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod memory_step;
use memory_step::{Completion, ConditionalRead, ForkRequest, Stage};

use std::{collections::BTreeMap, ops::{Bound::{Included, Unbounded}, Range}, sync::Arc, time::Duration};

use async_trait::async_trait;
use bijection_object_store::Condition;
use bytes::Bytes;
use parking_lot::RwLock;
use rtdb_storage_encoding::position::{ObjectNamespace, PhysicalObjectVersion};
use rtdb_value::timestamp::Timestamp;
use uuid::Uuid;

use crate::{
    AbortOutcome, BlobMeta, BlobRetirement, BlobStore, ChildCursor, ChildPage, ChildRequest, CreateOutcome, DeleteOutcome,
    Durability, EraseOutcome, ExpectedObject, ForkCancellation, ForkReply, ForkUploadId, ForkUploadToken, Holds,
    ListContinuation, ListPage, Locality, NamespaceId, OpenedProvider, ProviderProfile, ReadContext, ReplaceOutcome,
    RetentionHolds, RetirementHandle, StageExpiry, StagePayload, Tag, TaggedObject, UploadToken, VersionContinuation, VersionEntry,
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

/// Compute the digest before taking the state lock.
/// A stage retains it with the same immutable bytes until publication or revocation.
#[derive(Clone)]
struct Prepared {
    bytes: Bytes,
    digest: [u8; 32],
}

impl Prepared {
    fn new(bytes: Bytes) -> Self {
        Self { digest: sha256(&bytes), bytes }
    }

    fn verified(key: &ObjectKey, payload: StagePayload, expected: ExpectedObject) -> Result<Self> {
        let bytes = payload.into_verified_bytes(key, expected)?;
        Ok(Self { bytes, digest: expected.sha256 })
    }
}

#[derive(Clone)]
struct Version {
    bytes: Bytes,
    meta: BlobMeta,
    hold: Option<Timestamp>,
    creator: Option<Creator>,
}

impl Version {
    fn read_bytes(&self, range: Option<Range<u64>>) -> Result<Bytes> {
        match range {
            None => Ok(self.bytes.clone()),
            Some(r) if !memory_step::readable(r.start, r.end, self.meta.size) => Err(Error::InvalidRange {
                key: self.meta.key.to_string(), start: r.start, end: r.end, length: self.meta.size,
            }),
            Some(r) => Ok(self.bytes.slice(r.start as usize..r.end as usize)),
        }
    }
}

#[derive(Clone, Default)]
struct State {
    versions: BTreeMap<ObjectKey, Version>,
    stages: BTreeMap<Uuid, (ObjectKey, Stage<Prepared>)>,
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

    fn owned(&self, key: &ObjectKey, creator: Creator) -> Option<&Version> {
        self.versions.get(key).filter(|v| v.creator.as_ref() == Some(&creator))
    }

    /// An exact key and its descendants are separate ranges: `a-` sorts between `a` and `a/`.
    /// Seek to the cursor inclusively so the provider's page decision still handles equality.
    fn inventory<'a>(&'a self, prefix: Option<&'a ObjectKey>, cursor: Option<&str>) -> impl Iterator<Item = &'a BlobMeta> + use<'a> {
        let exact = prefix
            .filter(|key| memory_step::include_exact(cursor.map(|at| key.as_str().cmp(at))))
            .and_then(|key| self.versions.get(key));
        let directory = prefix.map(|key| format!("{key}/"));
        let start = directory.as_deref().max(cursor).map_or(Unbounded, Included);
        let descendants = self.versions.range::<str, _>((start, Unbounded))
            .take_while(move |(key, _)| prefix.is_none_or(|p| key.is_under(p)))
            .map(|(_, version)| version);
        exact.into_iter().chain(descendants).map(|version| &version.meta)
    }
}

#[derive(Clone, Copy)]
enum Tags { Generation, Content, ReadBack }

pub struct MemoryBlobStore {
    namespace: NamespaceId,
    state: RwLock<State>,
    tags: Tags,
    capacity_bytes: Option<usize>,
}

impl MemoryBlobStore {
    fn mount(namespace: impl Into<String>, tags: Tags, capacity_bytes: Option<usize>) -> Arc<Self> {
        Arc::new(Self { namespace: NamespaceId::from_probe(namespace), state: RwLock::default(), tags, capacity_bytes })
    }

    pub fn new(namespace: impl Into<String>) -> Arc<Self> { Self::mount(namespace, Tags::Generation, None) }
    pub fn with_capacity(namespace: impl Into<String>, capacity_bytes: usize) -> Arc<Self> {
        Self::mount(namespace, Tags::Generation, Some(capacity_bytes))
    }
    pub fn without_native_sha256(namespace: impl Into<String>) -> Arc<Self> { Self::mount(namespace, Tags::ReadBack, None) }
    pub fn content_tagged(namespace: impl Into<String>) -> Arc<Self> { Self::mount(namespace, Tags::Content, None) }

    pub fn retained_bytes(&self) -> usize { self.state.read().retained_bytes }

    pub fn fork_snapshot(&self) -> Arc<Self> {
        Arc::new(Self {
            namespace: self.namespace.clone(),
            state: RwLock::new(self.state.read().clone()),
            tags: self.tags,
            capacity_bytes: self.capacity_bytes,
        })
    }

    #[cfg(test)]
    pub fn set_clock_micros(&self, now: i64) { self.state.write().now = now; }

    fn admit_bytes(&self, state: &State, incoming: usize, released: usize) -> Result<()> {
        match self.capacity_bytes {
            Some(limit) if !memory_step::fits(limit, state.retained_bytes, incoming, released) => {
                Err(Error::MemoryLimit { requested: incoming, limit, retained: state.retained_bytes })
            }
            _ => Ok(()),
        }
    }

    fn write(
        &self, state: &mut State, key: &ObjectKey, payload: Prepared, condition: Condition, creator: Option<Creator>,
        already_charged: usize,
    ) -> Result<Tag> {
        let current = state.versions.get(key);
        if !condition.holds(current.map(|version| &version.meta.tag)) {
            return Err(Error::RegisterChanged { key: key.to_string() });
        }
        let previous = current.map_or(0, |version| version.bytes.len());
        let incoming = payload.bytes.len();
        self.admit_bytes(state, incoming, previous.saturating_add(already_charged))?;
        let meta = self.describe(key, &payload, state.next()?);
        let tag = meta.tag.clone();
        state.versions.insert(key.clone(), Version { bytes: payload.bytes, meta, hold: None, creator });
        state.retained_bytes = memory_step::retained_after(state.retained_bytes, previous, incoming);
        Ok(tag)
    }

    fn describe(&self, key: &ObjectKey, payload: &Prepared, revision: u64) -> BlobMeta {
        let digest = payload.digest;
        let (tag, stated) = match self.tags {
            Tags::Generation => (Tag(format!("etag-{revision}")), Some(digest)),
            Tags::ReadBack => (Tag(format!("etag-{revision}")), None),
            Tags::Content => (Tag(format!("\"{:x}\"", sha2::digest::Output::<sha2::Sha256>::from(digest))), Some(digest)),
        };
        let version = PhysicalObjectVersion {
            namespace: ObjectNamespace { bucket: self.namespace.to_string(), endpoint: Some("memory:".into()), region: None },
            key: key.to_string(), version: format!("v-{revision}"),
        };
        BlobMeta { key: key.clone(), size: payload.bytes.len() as u64, tag, sha256: stated, version: Some(version) }
    }

    fn create_as(
        &self, state: &mut State, key: &ObjectKey, payload: Prepared, creator: Option<Creator>, already_charged: usize,
    ) -> Result<CreateOutcome> {
        match self.write(state, key, payload, Condition::Absent, creator, already_charged) {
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
        let payload = Prepared::new(bytes);
        self.create_as(&mut self.state.write(), key, payload, None, 0)
    }

    async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> Result<ReplaceOutcome> {
        let payload = Prepared::new(bytes);
        match self.write(&mut self.state.write(), key, payload, Condition::Matches(tag.clone()), None, 0) {
            Ok(tag) => Ok(ReplaceOutcome::Replaced(tag)),
            Err(Error::RegisterChanged { .. }) => Ok(ReplaceOutcome::Conflict),
            Err(error) => Err(error),
        }
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<DeleteOutcome> {
        let mut state = self.state.write();
        let Some(version) = state.versions.get(key) else { return Ok(DeleteOutcome::Missing) };
        if version.meta.tag != *tag { return Ok(DeleteOutcome::Conflict); }
        if let Some(removed) = state.versions.remove(key) {
            state.retained_bytes = memory_step::retained_after(state.retained_bytes, removed.bytes.len(), 0);
        }
        Ok(DeleteOutcome::Deleted)
    }

    async fn read(&self, key: &ObjectKey, range: Option<Range<u64>>, ctx: &ReadContext) -> Result<Bytes> {
        if let Some(lease) = ctx.lease() { lease.check()?; }
        self.state.read().version(key)?.read_bytes(range)
    }

    async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<BlobMeta> {
        if let Some(lease) = ctx.lease() { lease.check()?; }
        Ok(self.state.read().version(key)?.meta.clone())
    }

    async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<Option<(Bytes, Tag)>> {
        if let Some(lease) = ctx.lease() { lease.check()?; }
        let state = self.state.read();
        let Some(version) = state.versions.get(key) else { return Ok(None) };
        Ok(Some((version.bytes.clone(), version.meta.tag.clone())))
    }

    async fn get_if_changed(&self, key: &ObjectKey, known: &Tag, ctx: &ReadContext) -> Result<TaggedObject> {
        if let Some(lease) = ctx.lease() { lease.check()?; }
        let state = self.state.read();
        let entry = state.versions.get(key).map(|version| (&version.meta.tag == known, version));
        Ok(match memory_step::conditional_read(entry) {
            ConditionalRead::Missing => TaggedObject::Missing,
            ConditionalRead::Unchanged => TaggedObject::Unchanged,
            ConditionalRead::Changed(version) => TaggedObject::Changed(version.bytes.clone(), version.meta.tag.clone()),
        })
    }

    async fn list_page(&self, prefix: Option<&ObjectKey>, after: Option<&ListContinuation>, limit: usize, ctx: &ReadContext) -> Result<ListPage> {
        if let Some(lease) = ctx.lease() { lease.check()?; }
        let state = self.state.read();
        let candidates = state.inventory(prefix, after.map(ListContinuation::as_str));
        let (entries, next) = provider::page(candidates.cloned(), after, limit, |meta| &meta.key);
        Ok(ListPage { entries, next })
    }

    async fn list_children(&self, prefix: &ObjectKey, request: ChildRequest, ctx: &ReadContext) -> Result<ChildPage> {
        if let Some(lease) = ctx.lease() { lease.check()?; }
        let cursor = match &request.cursor {
            Some(ChildCursor::Provider(token)) => Some(token.as_str()),
            Some(ChildCursor::Local(_)) | None => None,
        };
        let state = self.state.read();
        let keys = state.inventory(Some(prefix), cursor).map(|meta| &meta.key);
        provider::children(keys, prefix, request)
    }

    async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> Result<UploadToken> {
        let payload = Prepared::new(payload.0);
        let incoming = payload.bytes.len();
        let mut state = self.state.write();
        self.admit_bytes(&state, incoming, 0)?;
        let id = Uuid::from_u128(u128::from(state.next()?));
        state.stages.insert(id, (key.clone(), Stage::Ready(payload)));
        state.retained_bytes = memory_step::retained_after(state.retained_bytes, 0, incoming);
        Ok(UploadToken::mint(self.namespace.clone(), key.clone(), STAGED_UPLOAD, id.as_bytes()))
    }

    async fn complete(&self, token: &UploadToken) -> Result<CreateOutcome> {
        let id = self.stage_id(token)?;
        let key = token.key();
        let mut state = self.state.write();
        let creator = Creator::Staged(id);
        let entry = state.stages.get(&id).map(|(held, stage)| (held == key, stage));
        let payload = match memory_step::completion(entry) {
            Completion::Publish(payload) => payload.clone(),
            Completion::CheckOwner => return state.owned(key, creator).map(|v| CreateOutcome::Created(v.meta.tag.clone()))
                .ok_or_else(|| Error::Closed("Completed upload no longer owns its key".into())),
            Completion::Inactive => return Err(Error::Closed("Inactive upload".into())),
        };
        let staged_len = payload.bytes.len();
        let outcome = self.create_as(&mut state, key, payload, Some(creator), staged_len)?;
        if let CreateOutcome::Created(_) = &outcome {
            state.stages.insert(id, (key.clone(), Stage::Published));
            state.retained_bytes = memory_step::retained_after(state.retained_bytes, staged_len, 0);
        }
        Ok(outcome)
    }

    async fn abort(&self, token: &UploadToken) -> Result<AbortOutcome> {
        let id = self.stage_id(token)?;
        let mut state = self.state.write();
        let (key, stage) = state.stages.get_mut(&id).ok_or_else(|| Error::MissingObject(token.key().to_string()))?;
        if key != token.key() { return Err(Error::InvalidKey(token.key().to_string())); }
        let staged_len = match stage { Stage::Ready(payload) => payload.bytes.len(), _ => 0 };
        if memory_step::revoke(stage) {
            state.retained_bytes = memory_step::retained_after(state.retained_bytes, staged_len, 0);
            return Ok(AbortOutcome::Revoked);
        }
        Ok(AbortOutcome::AlreadyEnded { completed: state.owned(token.key(), Creator::Staged(id)).map(|v| v.meta.clone()) })
    }

    async fn completed(&self, token: &UploadToken) -> Result<Option<BlobMeta>> {
        let id = self.stage_id(token)?;
        Ok(self.state.read().owned(token.key(), Creator::Staged(id)).map(|v| v.meta.clone()))
    }

    async fn allocate_fork(&self, key: &ObjectKey, id: ForkUploadId, _: u64) -> Result<ForkUploadToken> {
        let mut state = self.state.write();
        let handle = Uuid::from_u128(u128::from(state.next()?));
        let token = ForkUploadToken::mint(id, self.namespace.clone(), key.clone(), FORK_UPLOAD, handle.as_bytes());
        state.forks.insert(handle, token.clone());
        Ok(token)
    }

    async fn transfer_fork(&self, token: &ForkUploadToken, payload: StagePayload, expected: ExpectedObject) -> Result<ForkReply<CreateOutcome>> {
        let id = self.fork_id(token)?;
        let payload = Prepared::verified(token.key(), payload, expected)?;
        let mut state = self.state.write();
        let exact = state.forks.get(&id).map(|held| held == token);
        if !memory_step::permits_fork(ForkRequest::Transfer, exact) {
            return Err(Error::Closed("Inactive fork upload".into()));
        }
        state.forks.remove(&id);
        let answer = self.create_as(&mut state, token.key(), payload, Some(Creator::Fork(token.clone())), 0)?;
        Ok(token.reply(expected, answer))
    }

    async fn cancel_fork(&self, token: &ForkUploadToken) -> Result<ForkReply<ForkCancellation, ()>> {
        let id = self.fork_id(token)?;
        let mut state = self.state.write();
        let exact = state.forks.get(&id).map(|held| held == token);
        if !memory_step::permits_fork(ForkRequest::Cancel, exact) {
            return Err(Error::InvalidKey(token.key().to_string()));
        }
        state.forks.remove(&id);
        Ok(token.reply((), ForkCancellation::Fenced))
    }

    async fn completed_fork(&self, token: &ForkUploadToken, expected: ExpectedObject) -> Result<ForkReply<Option<BlobMeta>>> {
        self.fork_id(token)?;
        let (meta, bytes) = {
            let state = self.state.read();
            let Some(version) = state.owned(token.key(), Creator::Fork(token.clone())) else {
                return Ok(token.reply(expected, None));
            };
            (version.meta.clone(), version.bytes.clone())
        };
        let digest = meta.sha256.unwrap_or_else(|| sha256(&bytes));
        let matches = expected.check(token.key(), digest, meta.size).is_ok();
        Ok(token.reply(expected, matches.then_some(meta)))
    }
}

#[async_trait]
impl BlobRetirement for MemoryBlobStore {
    fn namespace(&self) -> &NamespaceId { &self.namespace }

    async fn erase(&self, key: &ObjectKey) -> Result<EraseOutcome> {
        let mut state = self.state.write();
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
        let state = self.state.read();
        let version = state.version(key)?;
        Ok((version.read_bytes(range)?, version.meta.version.clone()))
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
        let mut state = self.state.write();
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
        assert_eq!(tag, Tag(format!("\"{:x}\"", <sha2::Sha256 as sha2::Digest>::digest(&original))));
        let fork = source.fork_snapshot();
        let ReplaceOutcome::Replaced(next) = source.replace(&key, &tag, Bytes::from_static(b"next")).await.unwrap() else { panic!() };
        assert!(matches!(fork.replace(&key, &next, Bytes::new()).await.unwrap(), ReplaceOutcome::Conflict));
        assert_eq!(fork.get_tagged(&key, &ReadContext::foreground()).await.unwrap(), Some((original, tag.clone())));
        assert!(matches!(fork.replace(&key, &tag, Bytes::new()).await.unwrap(), ReplaceOutcome::Replaced(_)));
    }

    #[tokio::test]
    async fn staged_content_keeps_its_digest_and_creator_across_a_snapshot() {
        let store = MemoryBlobStore::content_tagged("stages");
        let key = ObjectKey::new("one").unwrap();
        let bytes = Bytes::from_static(b"content");
        let token = store.stage(&key, StagePayload(bytes.clone())).await.unwrap();
        let snapshot = store.fork_snapshot();
        assert_eq!(store.abort(&token).await.unwrap(), AbortOutcome::Revoked);
        assert_eq!(store.retained_bytes(), 0);
        let created = snapshot.complete(&token).await.unwrap();
        assert_eq!(snapshot.complete(&token).await.unwrap(), created);
        assert_eq!(snapshot.retained_bytes(), bytes.len());
        let meta = snapshot.completed(&token).await.unwrap().unwrap();
        assert_eq!(meta.sha256, Some(sha256(&bytes)));
        assert_eq!(created, CreateOutcome::Created(meta.tag.clone()));
        assert_eq!(snapshot.abort(&token).await.unwrap(), AbortOutcome::AlreadyEnded { completed: Some(meta) });
        assert!(store.completed(&token).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn fork_receipts_bind_verified_bytes_and_the_original_owner_in_both_digest_modes() {
        for store in [MemoryBlobStore::new("native"), MemoryBlobStore::without_native_sha256("readback")] {
            let key = ObjectKey::new("fork").unwrap();
            let bytes = Bytes::from_static(b"abc");
            let token = store.allocate_fork(&key, ForkUploadId(Uuid::from_u128(1)), 3).await.unwrap();
            let expected = ExpectedObject { sha256: sha256(&bytes), length: Some(3) };
            let wrong = ExpectedObject { sha256: sha256(b"abd"), ..expected };
            assert!(matches!(store.transfer_fork(&token, StagePayload(bytes.clone()), wrong).await, Err(Error::CorruptUnit { .. })));
            let reply = store.transfer_fork(&token, StagePayload(bytes.clone()), expected).await.unwrap();
            let CreateOutcome::Created(tag) = reply.open(&token, expected).unwrap() else { panic!() };
            let receipt = store.completed_fork(&token, expected).await.unwrap().open(&token, expected).unwrap().unwrap();
            assert_eq!(receipt.tag, tag);
            assert_eq!(receipt.sha256, matches!(store.tags, Tags::Generation).then_some(expected.sha256));
            for other in [wrong, ExpectedObject { length: Some(4), ..expected }] {
                assert!(store.completed_fork(&token, other).await.unwrap().open(&token, other).unwrap().is_none());
            }
            assert!(matches!(store.replace(&key, &tag, bytes).await.unwrap(), ReplaceOutcome::Replaced(_)));
            assert!(store.completed_fork(&token, expected).await.unwrap().open(&token, expected).unwrap().is_none());
        }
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
    async fn conditional_and_range_reads_use_the_same_committed_bytes() {
        let store = MemoryBlobStore::new("reads");
        let ctx = ReadContext::foreground();
        let key = ObjectKey::new("page").unwrap();
        let unknown = Tag("absent".into());
        assert!(matches!(store.get_if_changed(&key, &unknown, &ctx).await.unwrap(), TaggedObject::Missing));
        let bytes = Bytes::from(vec![1, 2, 3]);
        let CreateOutcome::Created(tag) = store.create(&key, bytes.clone()).await.unwrap() else { panic!() };
        assert!(matches!(store.get_if_changed(&key, &tag, &ctx).await.unwrap(), TaggedObject::Unchanged));
        let TaggedObject::Changed(value, observed) = store.get_if_changed(&key, &unknown, &ctx).await.unwrap() else { panic!() };
        assert_eq!(observed, tag);
        assert_eq!(value.as_ptr(), bytes.as_ptr());
        for start in 0..=4 {
            for end in 0..=4 {
                let plain = store.read(&key, Some(start..end), &ctx).await;
                let tracked = store.observe_read(&key, Some(start..end)).await;
                if start <= end && end <= 3 {
                    let expected = value.slice(start as usize..end as usize);
                    assert_eq!(plain.unwrap(), expected);
                    assert_eq!(tracked.unwrap().0, expected);
                } else {
                    assert!(matches!(plain, Err(Error::InvalidRange { length: 3, .. })));
                    assert!(matches!(tracked, Err(Error::InvalidRange { length: 3, .. })));
                }
            }
        }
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
    async fn inventory_seeks_match_component_filtering_even_when_the_cursor_is_gone() {
        let store = MemoryBlobStore::new("inventory");
        let ctx = ReadContext::foreground();
        let keys = ["a", "a-", "a/b", "a/b/x", "a/d", "a/é", "a0", "b/z", "é/y"]
            .map(|s| ObjectKey::new(s).unwrap());
        for key in keys.iter().rev() {
            store.create(key, Bytes::new()).await.unwrap();
        }
        {
            let state = store.state.read();
            let exact = &keys[0];
            let mut candidates = state.inventory(Some(exact), Some(exact.as_str()));
            assert_eq!(candidates.next().map(|meta| &meta.key), Some(exact));
        }
        for prefix in [None, Some("a"), Some("a/b"), Some("b"), Some("é"), Some("absent")] {
            let prefix = prefix.map(|s| ObjectKey::new(s).unwrap());
            for after in [None, Some("a"), Some("a-"), Some("a/b"), Some("a/c"), Some("a/é"), Some("b/z")] {
                let cursor = after.map(ListContinuation::new);
                let expected = keys.iter().filter(|key| prefix.as_ref().is_none_or(|p| key.is_under(p)))
                    .filter(|key| after.is_none_or(|at| key.as_str() > at)).collect::<Vec<_>>();
                for limit in [0, 1, 3, usize::MAX] {
                    let page = store.list_page(prefix.as_ref(), cursor.as_ref(), limit, &ctx).await.unwrap();
                    let count = expected.len().min(limit.max(1));
                    assert!(page.entries.iter().map(|entry| &entry.key).eq(expected.iter().copied().take(count)));
                    let next = (count < expected.len()).then(|| expected[count - 1].as_str());
                    assert_eq!(page.next.as_ref().map(ListContinuation::as_str), next);
                }
            }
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
