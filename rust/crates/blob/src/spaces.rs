use crate::upload::ForkCancellation;
use crate::{Tag, TaggedObject};
use std::{ops::Range, sync::Arc};

use bytes::Bytes;

use rtdb_unit_contract::{error::{Error, Result}, key::{FamilySpace, ObjectKey, StorageRoot}};
use crate::{
    io_region::ReadContext, namespace::NamespaceId,
    object::{
        AbortOutcome, BlobMeta, ChildPage, ChildRequest, CreateOutcome, DeleteOutcome, EraseOutcome,
        ExpectedObject, ForkUploadId, ForkUploadToken, ListContinuation, ListPage,
        ReplaceOutcome, StagePayload, UploadToken,
    },
    profile::ProviderProfile, publish::{Published, found, publish, publish_staged, verify_occupied},
    read_back::{ByHead, by_head, holds, matches_transfer, settled_by_head}, spaces_step::{self, Resume},
    store::{BlobRetirement, BlobStore, DEFAULT_LIST_PAGE_LIMIT, list_all},
};

/// A listed object under its key in the mount. One that lies outside breaks the listing: left out, it would read as absent.
fn unqualify_listed(prefix: &ObjectKey, meta: BlobMeta) -> Result<BlobMeta> {
    let key = meta.key.strip_prefix(prefix).ok_or_else(|| Error::InvalidInventory { key: meta.key.to_string() })?;
    Ok(BlobMeta { key, ..meta })
}

/// What a store answered about the completion of one exact fork upload.
type Completion = Result<Option<BlobMeta>>;

fn unqualify_meta(prefix: &ObjectKey, mut meta: BlobMeta) -> Option<BlobMeta> {
    meta.key = meta.key.strip_prefix(prefix)?;
    Some(meta)
}

/// The metadata of the object that `token` completed, under its key in the mount. A store that names another object
/// contradicts the upload: read as no completion, it would leave the caller to give up an object that exists.
fn own_completion(prefix: &ObjectKey, token: &ObjectKey, meta: BlobMeta) -> Result<BlobMeta> {
    let contradicts = || Error::CorruptUnit {
        key: token.to_string(), reason: "completion metadata names another object than the staged upload".into(),
    };
    if !spaces_step::completion_key_matches(meta.key == *token) { return Err(contradicts()); }
    unqualify_meta(prefix, meta).ok_or_else(contradicts)
}

#[derive(Clone)]
struct MountedSpace {
    clock: Arc<dyn bijection_effects::Monotonic>,
    store: Arc<dyn BlobStore>,
    prefix: ObjectKey,
}

impl MountedSpace {
    #[cfg(any(test, feature = "test-support"))]
    fn faulty(
        self,
        consultation: rtdb_effects::deterministic::Consultation,
        process: rtdb_effects::deterministic::ProcessIdentity,
    ) -> Self {
        Self { clock: self.clock, store: Arc::new(crate::consulted::Consulted::new(self.store, consultation, process)), prefix: self.prefix }
    }

    fn check_upload_token(&self, token: &UploadToken) -> Result<()> {
        token.verify_namespace(self.namespace())?;
        if !spaces_step::upload_token_in_mount(token.key().strip_prefix(&self.prefix).is_some()) {
            return Err(Error::InvalidKey(token.key().to_string()));
        }
        Ok(())
    }

    fn list_prefix(&self, subprefix: Option<&ObjectKey>) -> Result<ObjectKey> {
        match (spaces_step::list_prefix_mode(subprefix.is_some()), subprefix) {
            (spaces_step::ListPrefixMode::Subprefix, Some(key)) => self.qualify(key),
            _ => Ok(self.prefix.clone()),
        }
    }

    fn namespace(&self) -> &NamespaceId {
        self.store.namespace()
    }

    fn prefix(&self) -> &ObjectKey {
        &self.prefix
    }

    fn qualify(&self, key: &ObjectKey) -> Result<ObjectKey> {
        self.prefix.join(key)
    }

    async fn publish(&self, key: &ObjectKey, bytes: Bytes) -> Result<Published> {
        let full = self.qualify(key)?;
        publish(self.clock.as_ref(), self.store.as_ref(), &full, bytes).await
    }

    async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> Result<UploadToken> {
        let full = self.qualify(key)?;
        self.store.stage(&full, payload).await
    }

    async fn complete_staged(
        &self,
        token: &UploadToken,
        expected_digest: [u8; 32],
        expected_size: u64,
    ) -> Result<Published> {
        self.check_upload_token(token)?;
        publish_staged(self.store.as_ref(), token, expected_digest, expected_size).await
    }

    async fn abort(&self, token: &UploadToken) -> Result<AbortOutcome> {
        self.check_upload_token(token)?;
        Ok(match self.store.abort(token).await? {
            AbortOutcome::Revoked => AbortOutcome::Revoked,
            AbortOutcome::AlreadyEnded { completed } => AbortOutcome::AlreadyEnded {
                completed: completed.map(|meta| own_completion(&self.prefix, token.key(), meta)).transpose()?,
            },
            AbortOutcome::Unconfirmed => AbortOutcome::Unconfirmed,
        })
    }

    async fn completed(&self, token: &UploadToken) -> Result<Option<BlobMeta>> {
        self.check_upload_token(token)?;
        self.store.completed(token).await?.map(|meta| own_completion(&self.prefix, token.key(), meta)).transpose()
    }

    async fn read(
        &self,
        key: &ObjectKey,
        range: Option<Range<u64>>,
        ctx: &ReadContext,
    ) -> Result<Bytes> {
        let full = self.qualify(key)?;
        self.store.read(&full, range, ctx).await
    }

    async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<BlobMeta> {
        let full = self.qualify(key)?;
        let mut meta = self.store.head(&full, ctx).await?;
        meta.key = key.clone();
        Ok(meta)
    }

    async fn list_page(
        &self,
        subprefix: Option<&ObjectKey>,
        continuation: Option<&ListContinuation>,
        limit: usize,
        ctx: &ReadContext,
    ) -> Result<ListPage> {
        let full_prefix = self.list_prefix(subprefix)?;
        let page = self.store.list_page(Some(&full_prefix), continuation, limit, ctx).await?;
        Ok(ListPage {
            entries: page.entries.into_iter().map(|meta| unqualify_listed(&self.prefix, meta)).collect::<Result<_>>()?,
            next: page.next,
        })
    }

    async fn list_all(
        &self,
        subprefix: Option<&ObjectKey>,
        ctx: &ReadContext,
    ) -> Result<Vec<BlobMeta>> {
        let full_prefix = self.list_prefix(subprefix)?;
        let entries =
            list_all(self.store.as_ref(), Some(&full_prefix), DEFAULT_LIST_PAGE_LIMIT, ctx).await?;
        entries.into_iter().map(|meta| unqualify_listed(&self.prefix, meta)).collect()
    }

    async fn get_tagged(
        &self,
        key: &ObjectKey,
        ctx: &ReadContext,
    ) -> Result<Option<(Bytes, Tag)>> {
        let full = self.qualify(key)?;
        self.store.get_tagged(&full, ctx).await
    }

    async fn create(&self, key: &ObjectKey, bytes: Bytes) -> Result<CreateOutcome> {
        let full = self.qualify(key)?;
        self.store.create(&full, bytes).await
    }
}

/// Passive handle covering ONLY the `units/` prefix under [`StorageRoot`].
/// Moved into `UnitStore` so no other component can write unsealed bytes into sealed families
/// (Pass L §3.1, invariant 5).
pub struct UnitSpace(MountedSpace);

/// Single-use proof of successful transfer or fenced convergence.
pub struct ForkTransfer {
    token: ForkUploadToken,
    key: ObjectKey,
    published: Published,
}

impl ForkTransfer {
    pub fn into_publication(
        self, token: &ForkUploadToken, key: &ObjectKey, digest: [u8; 32], size: u64,
    ) -> Option<Published> {
        matches_transfer(
            &self.token == token, &self.key == key, &digest, size, &self.published.digest, self.published.size,
        ).then_some(self.published)
    }
}

impl UnitSpace {
    pub(crate) fn new(clock: Arc<dyn bijection_effects::Monotonic>, store: Arc<dyn BlobStore>, root: &StorageRoot) -> Result<Self> {
        Ok(Self(MountedSpace { clock, store, prefix: root.space_key(FamilySpace::Unit, None)? }))
    }

    pub fn namespace(&self) -> &NamespaceId {
        self.0.namespace()
    }

    pub fn prefix(&self) -> &ObjectKey {
        self.0.prefix()
    }

    pub fn qualify(&self, key: &ObjectKey) -> Result<ObjectKey> {
        self.0.qualify(key)
    }

    pub async fn publish(&self, key: &ObjectKey, bytes: Bytes) -> Result<Published> {
        // A retry after an unknown create could still land after retirement.
        // UnitStore charges one durable obligation for exactly one send.
        let digest = crate::object::sha256(&bytes);
        crate::publish::create_content(self.0.clock.as_ref(), self.0.store.as_ref(), &self.qualify(key)?, bytes, digest, 1).await
    }

    pub async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> Result<UploadToken> {
        self.0.stage(key, payload).await
    }

    pub async fn complete_staged(
        &self,
        token: &UploadToken,
        expected_digest: [u8; 32],
        expected_size: u64,
    ) -> Result<Published> {
        self.0.complete_staged(token, expected_digest, expected_size).await
    }

    pub async fn abort(&self, token: &UploadToken) -> Result<AbortOutcome> {
        self.0.abort(token).await
    }

    pub async fn completed(&self, token: &UploadToken) -> Result<Option<BlobMeta>> {
        self.0.completed(token).await
    }

    pub fn fork_uploads(&self) -> ForkSpace<'_> { ForkSpace(&self.0) }
}

/// Fork transfers borrow their actual mount. No register or cross-mount operation is exposed.
pub struct ForkSpace<'a>(&'a MountedSpace);

impl ForkSpace<'_> {
    pub async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<BlobMeta> {
        self.0.head(key, ctx).await
    }

    pub async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<Option<(Bytes, Tag)>> {
        self.0.get_tagged(key, ctx).await
    }

    pub async fn allocate_fork(&self, key: &ObjectKey, id: ForkUploadId, size: u64) -> Result<ForkUploadToken> {
        let full = self.0.qualify(key)?;
        let token = self.0.store.allocate_fork(&full, id, size).await?;
        self.check_fork_token(key, id, &token)?;
        Ok(token)
    }

    pub async fn transfer_fork(
        &self, key: &ObjectKey, id: ForkUploadId, token: &ForkUploadToken, payload: StagePayload,
        digest: [u8; 32], size: u64,
    ) -> Result<ForkTransfer> {
        self.check_fork_token(key, id, token)?;
        let expected = ExpectedObject { sha256: digest, length: Some(size) };
        let published = match self.0.store.transfer_fork(token, payload, expected).await?
            .open(token, expected).map_err(Error::after_change)?
        {
            CreateOutcome::Created(tag) => Published { digest, size, tag, version: None },
            CreateOutcome::Occupied => {
                if !self.cancel_fork(key, id, token).await.map_err(Error::after_change)?.fences_transfer() {
                    // Its bytes can still land, so this is no refusal.
                    return Err(Error::Remote {
                        key: key.to_string(),
                        message: "fork upload could not be fenced after a concurrent write".into(),
                    });
                }
                verify_occupied(self.0.store.as_ref(), token.key(), digest, size).await?
            }
        };
        Ok(ForkTransfer { token: token.clone(), key: key.clone(), published })
    }

    pub async fn cancel_fork(&self, key: &ObjectKey, id: ForkUploadId, token: &ForkUploadToken) -> Result<ForkCancellation> {
        self.check_fork_token(key, id, token)?;
        self.0.store.cancel_fork(token).await?.open(token, ())
    }

    pub async fn completed_fork(
        &self,
        key: &ObjectKey,
        id: ForkUploadId,
        token: &ForkUploadToken,
        expected: ExpectedObject,
    ) -> Result<Option<BlobMeta>> {
        self.check_fork_token(key, id, token)?;
        let Some(meta) = self.0.store.completed_fork(token, expected).await?.open(token, expected)? else {
            return Ok(None);
        };
        let said = by_head(&expected.sha256, expected.length, meta.sha256.as_ref(), meta.size);
        if spaces_step::fork_completion_contradicts(&meta.key == token.key(), matches!(said, ByHead::Other)) {
            return Err(Error::CorruptUnit {
                key: key.to_string(),
                reason: "completion metadata contradicts the admitted fork upload".into(),
            });
        }
        Ok(Some(BlobMeta { key: key.clone(), ..meta }))
    }

    /// Classify one authorized transfer after admission has closed.
    pub async fn settle_attached(
        &self, key: &ObjectKey, id: ForkUploadId, token: &ForkUploadToken, digest: [u8; 32], length: u64,
    ) -> Result<crate::upload::CancelSettlement> {
        use crate::upload::{self, Attachment, CancelSettlement};

        let expected = ExpectedObject { sha256: digest, length: Some(length) };
        let Some((cancelled, concurrent)) = self.cancel_racing_completion(key, id, token, expected).await else {
            return Ok(CancelSettlement::Committed);
        };
        let completed = match concurrent {
            Some(result) => result,
            None => self.completed_fork(key, id, token, expected).await,
        };
        match upload::attachment(cancelled, completed)? {
            Attachment::Answer(answer) => Ok(answer),
            Attachment::ReadBack => self.fenced_evidence(key, digest, length).await.map(upload::fenced_content),
        }
    }

    /// The cancellation, and the lookup that ran beside it where that one still counts. `None` says that this exact
    /// upload had committed before the cancellation answered.
    async fn cancel_racing_completion(
        &self, key: &ObjectKey, id: ForkUploadId, token: &ForkUploadToken, expected: ExpectedObject,
    ) -> Option<(Result<ForkCancellation>, Option<Completion>)> {
        use crate::upload;
        use futures::future::{Either, select};

        let cancel = std::pin::pin!(self.cancel_fork(key, id, token));
        let completion = std::pin::pin!(self.completed_fork(key, id, token, expected));
        match select(cancel, completion).await {
            Either::Left((result, pending)) => {
                let seen = if upload::recheck_after_cancel(&result) { None } else { Some(pending.await) };
                Some((result, seen))
            }
            Either::Right((result, pending)) => {
                if upload::committed_first(&result) { return None; }
                Some((pending.await, None))
            }
        }
    }

    async fn fenced_evidence(&self, key: &ObjectKey, digest: [u8; 32], length: u64) -> Result<Option<bool>> {
        use crate::object::sha256;

        let ctx = ReadContext::foreground();
        let Some(meta) = found(self.head(key, &ctx).await)? else { return Ok(None); };
        let said = settled_by_head(by_head(&digest, Some(length), meta.sha256.as_ref(), meta.size), false);
        if said.is_some() { return Ok(said); }
        let Some((bytes, tag)) = self.get_tagged(key, &ctx).await? else { return Ok(None); };
        let bytes = crate::publish::stable_read(tag == meta.tag, bytes).ok_or_else(|| Error::Remote {
            key: key.to_string(),
            message: "Object tag changed during fork settlement read-back".into(),
        })?;
        Ok(Some(holds(&digest, Some(length), &sha256(&bytes), bytes.len() as u64)))
    }

    fn check_fork_token(&self, key: &ObjectKey, id: ForkUploadId, token: &ForkUploadToken) -> Result<()> {
        token.verify_namespace(self.0.namespace())?;
        let qualified = self.0.qualify(key)?;
        if !spaces_step::fork_token_matches(token.id() == id, token.key() == &qualified) {
            return Err(Error::CorruptUnit {
                key: key.to_string(),
                reason: "fork upload handle does not match the admitted upload".into(),
            });
        }
        Ok(())
    }
}

impl UnitSpace {
    pub async fn read(
        &self,
        key: &ObjectKey,
        range: Option<Range<u64>>,
        ctx: &ReadContext,
    ) -> Result<Bytes> {
        self.0.read(key, range, ctx).await
    }

    pub async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<BlobMeta> {
        self.0.head(key, ctx).await
    }

    pub async fn get_tagged(
        &self,
        key: &ObjectKey,
        ctx: &ReadContext,
    ) -> Result<Option<(Bytes, Tag)>> {
        self.0.get_tagged(key, ctx).await
    }

    pub async fn list_page(
        &self,
        subprefix: Option<&ObjectKey>,
        continuation: Option<&ListContinuation>,
        limit: usize,
        ctx: &ReadContext,
    ) -> Result<ListPage> {
        self.0.list_page(subprefix, continuation, limit, ctx).await
    }

    pub async fn list_all(
        &self,
        subprefix: Option<&ObjectKey>,
        ctx: &ReadContext,
    ) -> Result<Vec<BlobMeta>> {
        self.0.list_all(subprefix, ctx).await
    }
}

/// Passive handle covering ONLY the `immutable/` prefix under [`StorageRoot`].
/// Create-only immutable objects (append-only evidence, birth roots, plain objects);
/// exposes no `replace` and no `erase`.
#[derive(Clone)]
pub struct ImmutableSpace(MountedSpace);

impl ImmutableSpace {
    pub fn fork_uploads(&self) -> ForkSpace<'_> { ForkSpace(&self.0) }

    pub(crate) fn new(clock: Arc<dyn bijection_effects::Monotonic>, store: Arc<dyn BlobStore>, root: &StorageRoot) -> Result<Self> {
        Ok(Self(MountedSpace { clock, store, prefix: root.space_key(FamilySpace::Immutable, None)? }))
    }

    pub fn namespace(&self) -> &NamespaceId {
        self.0.namespace()
    }

    pub fn prefix(&self) -> &ObjectKey {
        self.0.prefix()
    }

    pub fn qualify(&self, key: &ObjectKey) -> Result<ObjectKey> {
        self.0.qualify(key)
    }

    /// Strict create-only claim: fails with `CreateOutcome::Occupied` even for equal bytes.
    pub async fn create(&self, key: &ObjectKey, bytes: Bytes) -> Result<CreateOutcome> {
        self.0.create(key, bytes).await
    }

    /// Immutable content-addressed publication: create-only + SHA-256 check on `Occupied`.
    pub async fn publish(&self, key: &ObjectKey, bytes: Bytes) -> Result<Published> {
        self.0.publish(key, bytes).await
    }

    pub async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> Result<UploadToken> {
        self.0.stage(key, payload).await
    }

    pub async fn complete_staged(
        &self,
        token: &UploadToken,
        expected_digest: [u8; 32],
        expected_size: u64,
    ) -> Result<Published> {
        self.0.complete_staged(token, expected_digest, expected_size).await
    }

    pub async fn abort(&self, token: &UploadToken) -> Result<AbortOutcome> {
        self.0.abort(token).await
    }

    pub async fn completed(&self, token: &UploadToken) -> Result<Option<BlobMeta>> {
        self.0.completed(token).await
    }

    pub async fn read(
        &self,
        key: &ObjectKey,
        range: Option<Range<u64>>,
        ctx: &ReadContext,
    ) -> Result<Bytes> {
        self.0.read(key, range, ctx).await
    }

    pub async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<BlobMeta> {
        self.0.head(key, ctx).await
    }

    pub async fn get_tagged(
        &self,
        key: &ObjectKey,
        ctx: &ReadContext,
    ) -> Result<Option<(Bytes, Tag)>> {
        self.0.get_tagged(key, ctx).await
    }

    pub async fn list_page(
        &self,
        subprefix: Option<&ObjectKey>,
        continuation: Option<&ListContinuation>,
        limit: usize,
        ctx: &ReadContext,
    ) -> Result<ListPage> {
        self.0.list_page(subprefix, continuation, limit, ctx).await
    }

    pub async fn list_all(
        &self,
        subprefix: Option<&ObjectKey>,
        ctx: &ReadContext,
    ) -> Result<Vec<BlobMeta>> {
        self.0.list_all(subprefix, ctx).await
    }
}

/// Passive handle covering ONLY the `leases/` prefix under [`StorageRoot`]: ephemeral custody.
///
/// A record here is a Lease's holding, not a Settlement fact: losing it only ends the lease, which its redeemer observes
/// and refuses, so its payload write, [`Self::fill`], carries no durability barrier. The leaf decides what that means: the
/// filesystem leaf mounts a handle that neither syncs the staged file nor its parent directories, while an object store's
/// conditional PUT has no client barrier to drop. A filled record is immutable and
/// retired only through [`RetirementHandle::erase`], so erasure and floor advances reach it as they reach any object.
///
/// Like [`UnitSpace`], it is moved only into `rtdb_unit_store::unit_store::UnitStore`, whose `EphemeralCustody` is its one
/// writer: no durable family is ever written here, and no lease is ever written through a durable space.
pub struct LeaseSpace(MountedSpace);

impl LeaseSpace {
    pub(crate) fn new(clock: Arc<dyn bijection_effects::Monotonic>, store: Arc<dyn BlobStore>, root: &StorageRoot) -> Result<Self> {
        Ok(Self(MountedSpace { clock, store, prefix: root.space_key(FamilySpace::Lease, None)? }))
    }

    pub fn namespace(&self) -> &NamespaceId {
        self.0.namespace()
    }

    pub fn prefix(&self) -> &ObjectKey {
        self.0.prefix()
    }

    const MARKER: &'static [u8] = b"rtdb.pending-witness\0";

    pub fn is_pending(bytes: &[u8]) -> bool {
        spaces_step::pending_generation(Self::MARKER, bytes).is_some()
    }

    /// One conditional create, never retried with the same nonce on a content-tagged store.
    pub async fn reserve(&self, key: &ObjectKey, nonce: [u8; 32]) -> Result<CreateOutcome> {
        let marker = spaces_step::pending_marker(Self::MARKER, &nonce);
        self.0.create(key, marker.into()).await
    }

    /// Resume only within one generation. A fresh reader can encounter a stale
    /// preflight's late marker even after a complete sweep. Replace that marker
    /// conditionally before granting a send, revoking the old tag in the same step.
    pub async fn resume(&self, key: &ObjectKey, nonce: [u8; 32], ctx: &ReadContext) -> Result<Option<Tag>> {
        let Some((bytes, tag)) = self.0.get_tagged(key, ctx).await? else { return Ok(None) };
        let stored = spaces_step::pending_generation(Self::MARKER, &bytes);
        match spaces_step::resume_marker(stored, &nonce) {
            Resume::Reuse => Ok(Some(tag)),
            Resume::Refuse => Ok(None),
            Resume::Replace => self.take_over(key, &tag, nonce).await,
        }
    }

    /// Replaces the older marker that `tag` names. Only the replacement gives a tag to fill.
    async fn take_over(&self, key: &ObjectKey, tag: &Tag, nonce: [u8; 32]) -> Result<Option<Tag>> {
        let marker = spaces_step::pending_marker(Self::MARKER, &nonce);
        match self.0.store.replace(&self.0.qualify(key)?, tag, marker.into()).await? {
            ReplaceOutcome::Replaced(fresh) => Ok(Some(fresh)),
            ReplaceOutcome::Conflict => Ok(None),
        }
    }

    /// The provider orders replacement against retirement across all mounts of the key.
    /// A tag must identify this marker occurrence even after crash and recreation.
    /// Content tags therefore require fresh marker nonces and collision resistance.
    /// An unanswered send can still land before revocation.
    pub async fn fill(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> Result<ReplaceOutcome> {
        self.0.store.replace(&self.0.qualify(key)?, tag, bytes).await
    }

    pub async fn read(
        &self,
        key: &ObjectKey,
        range: Option<Range<u64>>,
        ctx: &ReadContext,
    ) -> Result<Bytes> {
        self.0.read(key, range, ctx).await
    }

    pub async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<BlobMeta> {
        self.0.head(key, ctx).await
    }

    pub async fn list_page(
        &self,
        subprefix: Option<&ObjectKey>,
        continuation: Option<&ListContinuation>,
        limit: usize,
        ctx: &ReadContext,
    ) -> Result<ListPage> {
        self.0.list_page(subprefix, continuation, limit, ctx).await
    }

    pub async fn list_all(
        &self,
        subprefix: Option<&ObjectKey>,
        ctx: &ReadContext,
    ) -> Result<Vec<BlobMeta>> {
        self.0.list_all(subprefix, ctx).await
    }
}

/// Passive handle covering ONLY the `registers/` prefix under [`StorageRoot`].
/// Always permits tag-CAS replace and tagged delete, including for cells (Pass L §3.1).
#[derive(Clone)]
pub struct RegisterSpace(MountedSpace, Arc<dyn bijection_effects::Entropy>);

impl RegisterSpace {
    pub fn entropy(&self) -> &dyn bijection_effects::Entropy { self.1.as_ref() }

    pub fn monotonic(&self) -> &dyn bijection_effects::Monotonic { self.0.clock.as_ref() }

    /// Keep a ready answer when both it and the register deadline are ready.
    pub async fn within<T>(&self, budget: std::time::Duration, work: impl std::future::Future<Output = T>) -> Option<T> {
        tokio::select! {
            biased;
            answer = work => Some(answer),
            () = self.0.clock.sleep(budget) => None,
        }
    }

    pub(crate) fn new(clock: Arc<dyn bijection_effects::Monotonic>, entropy: Arc<dyn bijection_effects::Entropy>,
        store: Arc<dyn BlobStore>, root: &StorageRoot,
    ) -> Result<Self> {
        Ok(Self(MountedSpace { clock, store, prefix: Self::physical_prefix(root)? }, entropy))
    }

    /// The provider prefix of the register mount under this storage root.
    pub fn physical_prefix(root: &StorageRoot) -> Result<ObjectKey> {
        root.space_key(FamilySpace::Register, None)
    }

    pub fn namespace(&self) -> &NamespaceId {
        self.0.namespace()
    }

    pub fn certifies_tagged_absence(&self) -> bool {
        self.0.store.certifies_tagged_absence()
    }

    pub fn prefix(&self) -> &ObjectKey {
        self.0.prefix()
    }

    pub fn qualify(&self, key: &ObjectKey) -> Result<ObjectKey> {
        self.0.qualify(key)
    }

    /// Decorates the space's underlying [`BlobStore`] with a passive deterministic fault decorator.
    #[cfg(any(test, feature = "test-support"))]
    pub fn faulty(
        self,
        consultation: rtdb_effects::deterministic::Consultation,
        process: rtdb_effects::deterministic::ProcessIdentity,
    ) -> Self {
        Self(self.0.faulty(consultation, process), self.1)
    }

    pub async fn create(&self, key: &ObjectKey, bytes: Bytes) -> Result<CreateOutcome> {
        self.0.create(key, bytes).await
    }

    pub async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> Result<ReplaceOutcome> {
        let full = self.qualify(key)?;
        self.0.store.replace(&full, tag, bytes).await
    }

    pub async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<DeleteOutcome> {
        let full = self.qualify(key)?;
        self.0.store.delete_tagged(&full, tag).await
    }

    pub async fn get_tagged(
        &self,
        key: &ObjectKey,
        ctx: &ReadContext,
    ) -> Result<Option<(Bytes, Tag)>> {
        self.0.get_tagged(key, ctx).await
    }

    pub async fn get_if_changed(&self, key: &ObjectKey, known: &Tag, ctx: &ReadContext) -> Result<TaggedObject> {
        self.0.store.get_if_changed(&self.qualify(key)?, known, ctx).await
    }

    pub async fn list_children(
        &self, prefix: &ObjectKey, request: ChildRequest, ctx: &ReadContext,
    ) -> Result<ChildPage> {
        let full = self.qualify(prefix)?;
        let ChildPage { keys, child_prefixes, mut unreadable, missing_names, tail } = self.0.store.list_children(&full, request, ctx).await?;
        let keys = keys.into_iter().filter_map(|key| {
            let logical = key.strip_prefix(&self.0.prefix);
            unreadable += spaces_step::child_key_unreadable_inc(logical.is_some());
            logical
        }).collect();
        Ok(ChildPage { keys, child_prefixes, unreadable, missing_names, tail })
    }

    pub async fn list_page(
        &self,
        subprefix: Option<&ObjectKey>,
        continuation: Option<&ListContinuation>,
        limit: usize,
        ctx: &ReadContext,
    ) -> Result<ListPage> {
        self.0.list_page(subprefix, continuation, limit, ctx).await
    }

    pub async fn list_all(
        &self,
        subprefix: Option<&ObjectKey>,
        ctx: &ReadContext,
    ) -> Result<Vec<BlobMeta>> {
        self.0.list_all(subprefix, ctx).await
    }
}

/// Passive retirement handle moved ONLY to pass D's collector (Pass L §3.1, invariant 9).
/// Writers never receive this handle; it is non-`Clone` to enforce single-owner transfer.
pub struct RetirementHandle {
    retirement: Arc<dyn BlobRetirement>,
    root: StorageRoot,
}

impl RetirementHandle {
    pub fn new(retirement: Arc<dyn BlobRetirement>, root: &StorageRoot) -> Result<Self> {
        for space in [FamilySpace::Unit, FamilySpace::Immutable, FamilySpace::Register, FamilySpace::Lease] {
            let size = space.extent(root.prefix(), None);
            if !spaces_step::space_extent_fits(size, isize::MAX as usize) {
                return Err(Error::MessageTooLarge { size, maximum: isize::MAX as usize });
            }
        }
        Ok(Self { retirement, root: root.clone() })
    }

    pub fn namespace(&self) -> &NamespaceId {
        self.retirement.namespace()
    }

    /// The namespace alone does not distinguish two roots of one bucket.
    /// Agreement on one mounted directory fixes the root for every space.
    pub fn covers_registers(&self, registers: &RegisterSpace) -> bool {
        spaces_step::retirement_covers_space(
            self.namespace() == registers.namespace(),
            FamilySpace::Register.covers(self.root.prefix(), registers.prefix()),
        )
    }

    pub fn covers_leases(&self, leases: &LeaseSpace) -> bool {
        spaces_step::retirement_covers_space(
            self.namespace() == leases.namespace(),
            FamilySpace::Lease.covers(self.root.prefix(), leases.prefix()),
        )
    }

    /// Exact all-versions erasure in the space selected by the key's family.
    /// Lease settlement includes fills racing revocation. No successor mount
    /// may restore a removed marker tag. A fresh head detects a surviving
    /// current body but cannot certify hidden versions.
    pub async fn erase(&self, space: FamilySpace, key: &ObjectKey) -> Result<EraseOutcome> {
        let full = self.root.space_key(space, Some(key))?;
        self.retirement.erase(&full).await
    }
}

/// The non-unit disjoint spaces returned alongside [`UnitStore`] after moving [`OpenedProvider`]'s
/// private [`UnitSpace`] into `rtdb-unit-store`.
pub struct ProviderSpaces {
    pub profile: ProviderProfile,
    pub immutable: ImmutableSpace,
    pub registers: RegisterSpace,
}

/// Complete output of a provider leaf's single probing `open` (Pass L §3.1).
///
/// `units` and `leases` are private and are moved only into
/// `rtdb_unit_store::unit_store::UnitStore::open_provider`, so no caller outside `rtdb-unit-store` ever holds
/// `UnitSpace` or writes unsealed bytes to a sealed family (invariant 5), and none holds `LeaseSpace` to write a durable
/// record without its barrier.
///
/// ```compile_fail
/// use bytes::Bytes;
/// use rtdb_unit_contract::ObjectKey;
/// use rtdb_blob::OpenedProvider;
///
/// async fn raw_unit_write(opened: OpenedProvider, key: &ObjectKey) {
///     let _ = opened.units.publish(key, Bytes::from_static(b"unsealed")).await;
/// }
/// ```
///
/// ```compile_fail
/// use bytes::Bytes;
/// use rtdb_unit_contract::ObjectKey;
/// use rtdb_blob::OpenedProvider;
///
/// async fn unbarriered_write(opened: OpenedProvider, key: &ObjectKey) {
///     let _ = opened.leases.reserve(key, [0; 32]).await;
/// }
/// ```
pub struct OpenedProvider {
    pub profile: ProviderProfile,
    units: UnitSpace,
    leases: LeaseSpace,
    pub immutable: ImmutableSpace,
    pub registers: RegisterSpace,
}

impl OpenedProvider {
    /// Constructs the disjoint-prefix handles from an already-probed leaf store and root. `leases` is the leaf's
    /// handle for ephemeral custody on the same namespace: a barrier-free handle where the leaf barrier-syncs its durable
    /// writes (the filesystem), and the leaf itself where its one write carries no client barrier (object stores, memory).
    pub fn from_probed(
        clock: Arc<dyn bijection_effects::Monotonic>,
        entropy: Arc<dyn bijection_effects::Entropy>,
        profile: ProviderProfile,
        store: Arc<dyn BlobStore>,
        leases: Arc<dyn BlobStore>,
        root: &StorageRoot,
    ) -> Result<Self> {
        if !spaces_step::lease_namespace_matches(leases.namespace() == store.namespace()) {
            return Err(Error::Task("a lease store must share its leaf's namespace".into()));
        }
        let units = UnitSpace::new(Arc::clone(&clock), Arc::clone(&store), root)?;
        let leases = LeaseSpace::new(Arc::clone(&clock), leases, root)?;
        let immutable = ImmutableSpace::new(Arc::clone(&clock), Arc::clone(&store), root)?;
        let registers = RegisterSpace::new(clock, entropy, store, root)?;
        Ok(Self { profile, units, leases, immutable, registers })
    }

    /// Decorates every disjoint space's underlying [`BlobStore`] with a passive deterministic fault decorator.
    #[cfg(any(test, feature = "test-support"))]
    pub fn faulty(
        self,
        consultation: rtdb_effects::deterministic::Consultation,
        process: rtdb_effects::deterministic::ProcessIdentity,
    ) -> Self {
        Self {
            profile: self.profile,
            units: UnitSpace(self.units.0.faulty(consultation.clone(), process.clone())),
            leases: LeaseSpace(self.leases.0.faulty(consultation.clone(), process.clone())),
            immutable: ImmutableSpace(self.immutable.0.faulty(consultation.clone(), process.clone())),
            registers: self.registers.faulty(consultation, process),
        }
    }

    /// Consumes `OpenedProvider`, moving its private [`UnitSpace`] and [`LeaseSpace`] into `open_units`
    /// (`rtdb_unit_store::unit_store::UnitStore::open_provider`) and returning the opened store
    /// alongside the remaining disjoint [`ProviderSpaces`].
    #[doc(hidden)]
    pub fn open_units<T, E>(
        self,
        open_units: impl FnOnce(UnitSpace, ImmutableSpace, RegisterSpace, LeaseSpace) -> std::result::Result<T, E>,
    ) -> std::result::Result<(T, ProviderSpaces), E> {
        let spaces = ProviderSpaces {
            profile: self.profile,
            immutable: self.immutable.clone(),
            registers: self.registers.clone(),
        };
        let opened = open_units(self.units, self.immutable, self.registers, self.leases)?;
        Ok((opened, spaces))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{memory::MemoryBlobStore, object::sha256};

    #[test]
    fn pending_markers_require_the_complete_prefix_and_exact_nonce_width() {
        let mut bytes = [b"rtdb.pending-witness\0".as_slice(), &[0xff; 32]].concat();
        assert!(LeaseSpace::is_pending(&bytes));
        assert!(!LeaseSpace::is_pending(&bytes[..bytes.len() - 1]));
        bytes[0] ^= 1;
        assert!(!LeaseSpace::is_pending(&bytes));
        bytes[0] ^= 1;
        bytes.push(0);
        assert!(!LeaseSpace::is_pending(&bytes));
    }

    #[tokio::test]
    async fn only_the_same_generation_reuses_the_observed_marker_tag() {
        let store = MemoryBlobStore::content_tagged("lease-resume");
        let (opened, _) = store.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &StorageRoot::root()).unwrap();
        let leases = opened.leases;
        let key = ObjectKey::new("witness").unwrap();
        let ctx = ReadContext::foreground();
        let mut nonce = [0xff; 32];
        nonce[..8].copy_from_slice(&255u64.to_be_bytes());
        assert_eq!(leases.resume(&key, nonce, &ctx).await.unwrap(), None);
        let CreateOutcome::Created(old) = leases.reserve(&key, nonce).await.unwrap() else { panic!() };
        nonce[8..].fill(0);
        assert_eq!(leases.resume(&key, nonce, &ctx).await.unwrap(), Some(old.clone()));
        let mut next = nonce;
        next[..8].copy_from_slice(&256u64.to_be_bytes());
        let fresh = leases.resume(&key, next, &ctx).await.unwrap().unwrap();
        assert_ne!(fresh, old);
        assert_eq!(leases.resume(&key, nonce, &ctx).await.unwrap(), None);
        assert_eq!(leases.fill(&key, &old, Bytes::new()).await.unwrap(), ReplaceOutcome::Conflict);
        assert!(matches!(leases.fill(&key, &fresh, Bytes::from_static(b"answer")).await.unwrap(), ReplaceOutcome::Replaced(_)));
        assert_eq!(leases.resume(&key, next, &ctx).await.unwrap(), None);
    }

    #[test]
    fn fork_replies_and_receipts_are_bound_to_the_exact_transfer() {
        let key = ObjectKey::new("one").unwrap();
        let other = ObjectKey::new("two").unwrap();
        let mint = |id| ForkUploadToken::mint(
            ForkUploadId(uuid::Uuid::from_u128(id)), NamespaceId::from_probe("fork"), key.clone(), b"test", b"body",
        );
        let token = mint(1);
        let foreign = mint(2);
        assert_eq!(token.reply(1, 7).open(&token, 1).unwrap(), 7);
        assert!(matches!(token.reply(1, 7).open(&foreign, 1), Err(Error::CorruptUnit { .. })));
        assert!(matches!(token.reply(1, 7).open(&token, 2), Err(Error::CorruptUnit { .. })));

        let digest = sha256(b"data");
        let receipt = || ForkTransfer {
            token: token.clone(),
            key: key.clone(),
            published: Published { digest, size: 4, tag: Tag("tag".into()), version: None },
        };
        assert!(receipt().into_publication(&token, &key, digest, 4).is_some());
        assert!(receipt().into_publication(&foreign, &key, digest, 4).is_none());
        assert!(receipt().into_publication(&token, &other, digest, 4).is_none());
        assert!(receipt().into_publication(&token, &key, sha256(b"else"), 4).is_none());
        assert!(receipt().into_publication(&token, &key, digest, 5).is_none());
    }

    #[tokio::test]
    async fn attached_settlement_distinguishes_ownership_from_fenced_read_back() {
        use crate::upload::CancelSettlement;

        let store = MemoryBlobStore::without_native_sha256("fork-settlement");
        let (opened, _) = store.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &StorageRoot::root()).unwrap();
        let forks = opened.units.fork_uploads();
        let key = ObjectKey::new("object").unwrap();
        let id = ForkUploadId(uuid::Uuid::from_u128(1));
        let bytes = Bytes::from_static(b"content");
        let digest = sha256(&bytes);
        let length = bytes.len() as u64;
        let absent = forks.allocate_fork(&key, id, length).await.unwrap();
        assert_eq!(forks.settle_attached(&key, id, &absent, digest, length).await.unwrap(), CancelSettlement::Abandoned);

        let owned = forks.allocate_fork(&key, id, length).await.unwrap();
        forks.transfer_fork(&key, id, &owned, StagePayload(bytes), digest, length).await.unwrap();
        assert_eq!(forks.settle_attached(&key, id, &owned, digest, length).await.unwrap(), CancelSettlement::Committed);
        assert_eq!(forks.settle_attached(&key, id, &absent, digest, length).await.unwrap(), CancelSettlement::ConvergedOther);
        assert_eq!(forks.settle_attached(&key, id, &absent, sha256(b"another"), length).await.unwrap(), CancelSettlement::Conflict);
    }

    #[tokio::test]
    async fn a_register_deadline_keeps_a_ready_reply_and_ends_a_pending_call() {
        use std::{future, time::Duration};

        let store = MemoryBlobStore::new("shared");
        let (opened, _) = store.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &StorageRoot::root()).unwrap();
        assert_eq!(opened.registers.within(Duration::ZERO, future::ready(7)).await, Some(7));
        assert_eq!(opened.registers.within(Duration::ZERO, future::pending::<u8>()).await, None);
    }

    #[test]
    fn opening_and_retirement_choose_the_same_disjoint_directories() {
        let store = MemoryBlobStore::new("shared");
        for (root, parent) in [
            (StorageRoot::root(), ""),
            (StorageRoot::parse("realm/é").unwrap(), "realm/é/"),
        ] {
            let (opened, retirement) = store.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &root).unwrap();
            let key = ObjectKey::new("catalog/space/page").unwrap();
            assert!(retirement.covers_registers(&opened.registers));
            assert!(retirement.covers_leases(&opened.leases));
            for (label, read, space) in [
                ("units", opened.units.prefix(), FamilySpace::Unit),
                ("immutable", opened.immutable.prefix(), FamilySpace::Immutable),
                ("registers", opened.registers.prefix(), FamilySpace::Register),
                ("leases", opened.leases.prefix(), FamilySpace::Lease),
            ] {
                assert_eq!(read.as_str(), format!("{parent}{label}"));
                assert_eq!(read.join(&key).unwrap(), retirement.root.space_key(space, Some(&key)).unwrap());
            }
            let sibling = StorageRoot::parse(&format!("{parent}other")).unwrap();
            let (_, unrelated) = store.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &sibling).unwrap();
            assert!(!unrelated.covers_registers(&opened.registers));
            assert!(!unrelated.covers_leases(&opened.leases));
        }
    }

    #[tokio::test]
    async fn a_completion_that_names_another_object_is_corrupt_and_never_absent() {
        let store = MemoryBlobStore::new("shared");
        let (opened, _) = store.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &StorageRoot::root()).unwrap();
        let (key, bytes) = (ObjectKey::new("object").unwrap(), Bytes::from_static(b"content"));
        let token = opened.units.stage(&key, StagePayload(bytes.clone())).await.unwrap();
        opened.units.complete_staged(&token, sha256(&bytes), bytes.len() as u64).await.unwrap();
        let meta = store.completed(&token).await.unwrap().unwrap();
        let prefix = opened.units.prefix();
        assert_eq!(own_completion(prefix, token.key(), meta.clone()).unwrap().key, key);
        for other in ["units/other", "immutable/object"] {
            let named = BlobMeta { key: ObjectKey::new(other).unwrap(), ..meta.clone() };
            assert!(matches!(own_completion(prefix, token.key(), named), Err(Error::CorruptUnit { .. })));
        }
        assert_eq!(unqualify_listed(prefix, meta.clone()).unwrap().key, key);
        for outside in ["immutable/object", "units"] {
            let listed = BlobMeta { key: ObjectKey::new(outside).unwrap(), ..meta.clone() };
            assert!(matches!(unqualify_listed(prefix, listed), Err(Error::InvalidInventory { .. })), "never left out");
        }
    }

    #[tokio::test]
    async fn staged_operations_refuse_tokens_outside_the_mount() {
        let store = MemoryBlobStore::new("shared");
        let (opened, _) = store.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &StorageRoot::root()).unwrap();
        let other_root = StorageRoot::parse("other").unwrap();
        let (other, _) = store.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &other_root).unwrap();
        let key = ObjectKey::new("object").unwrap();
        let bytes = Bytes::from_static(b"content");
        let unit = opened.units;
        let immutable = opened.immutable;
        let unit_token = unit.stage(&key, StagePayload(bytes.clone())).await.unwrap();
        let immutable_token = immutable.stage(&key, StagePayload(bytes.clone())).await.unwrap();
        let digest = sha256(&bytes);
        let size = bytes.len() as u64;
        for result in [
            unit.complete_staged(&immutable_token, digest, size).await.map(|_| ()),
            unit.abort(&immutable_token).await.map(|_| ()),
            unit.completed(&immutable_token).await.map(|_| ()),
            immutable.complete_staged(&unit_token, digest, size).await.map(|_| ()),
            immutable.abort(&unit_token).await.map(|_| ()),
            immutable.completed(&unit_token).await.map(|_| ()),
            other.immutable.abort(&immutable_token).await.map(|_| ()),
        ] {
            assert!(matches!(result, Err(Error::InvalidKey(_))));
        }
        unit.complete_staged(&unit_token, digest, size).await.unwrap();
        immutable.complete_staged(&immutable_token, digest, size).await.unwrap();
        assert_eq!(unit.completed(&unit_token).await.unwrap().unwrap().key, key);
        assert_eq!(immutable.completed(&immutable_token).await.unwrap().unwrap().key, key);
    }
}
