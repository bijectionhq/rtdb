use crate::upload::ForkCancellation;
use crate::{Tag, TaggedObject};
use std::ops::Range;

use async_trait::async_trait;
use bytes::Bytes;

use crate::{
    error::{Error, Result},
    io_region::ReadContext,
    key::ObjectKey,
    namespace::NamespaceId,
    object::{
        AbortOutcome, BlobMeta, ChildPage, ChildRequest, CreateOutcome, DeleteOutcome, EraseOutcome,
        ExpectedObject, ForkReply, ForkUploadId, ForkUploadToken, ListContinuation, ListPage,
        ReplaceOutcome, StagePayload, UploadToken,
    },
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod store_step;

/// Default page size for paged listings.
pub const DEFAULT_LIST_PAGE_LIMIT: usize = 1000;

/// Read-only access to complete objects in the register namespace.
/// Check the declared size before reading and the cumulative size as bytes arrive.
/// Only a confirmed missing key returns `None`.
#[async_trait]
pub trait RegisterRead: Send + Sync {
    async fn read(&self, relative_key: &str, valid_size: fn(Option<i64>) -> bool) -> rtdb_value::error::Result<Option<Vec<u8>>>;
}

/// Passive byte-storage port implemented by every provider leaf (Pass L §3.1).
/// Conditional reads compare the observed tag, using provider-side body avoidance where available.
#[async_trait]
pub trait BlobStore: Send + Sync {
    /// Exact provider namespace identity minted by the leaf's probing open.
    fn namespace(&self) -> &NamespaceId;

    /// Create-only write: creates `key` iff absent, returning `Created(tag)` or `Occupied`. `Occupied` proves that this
    /// call wrote nothing, so an adapter sends the write at most once. A lost reply and any `5xx`, `503` included, leave
    /// the outcome unknown and answer `Error::Remote`. `Error::IoLaneFull` proves that the write was not applied.
    async fn create(&self, key: &ObjectKey, bytes: Bytes) -> Result<CreateOutcome>;

    /// Tag-CAS replace: replaces `key` iff its current tag equals `tag`. `Conflict` is proof as `Occupied` is, and errors
    /// answer as for [`Self::create`].
    async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> Result<ReplaceOutcome>;

    /// Conditional delete: deletes `key` iff its current tag equals `tag`. Returns
    /// [`DeleteOutcome::Deleted`] only when this call matched `tag` and removed the object,
    /// [`DeleteOutcome::Missing`] when the key was already absent (`404` / `NotFound`), and
    /// [`DeleteOutcome::Conflict`] when the version of `tag` is not at the key (`412`). `Conflict` and
    /// `Missing` prove that this call removed nothing, so an adapter sends the delete at most once,
    /// and errors answer as for [`Self::create`]. A tag names content on S3, not a write: a delete
    /// of unknown outcome can still remove a later object with the same bytes unless the register
    /// carries fresh per-write identity.
    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<DeleteOutcome>;

    /// Reads the whole object (`range == None`) or the requested byte range (`range == Some(r)`).
    async fn read(&self, key: &ObjectKey, range: Option<Range<u64>>, ctx: &ReadContext) -> Result<Bytes>;

    /// Reads fresh metadata for `key`.
    async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<BlobMeta>;

    /// Fresh bytes and their conditional-write tag from one observation, or `None` when the key was not found.
    async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<Option<(Bytes, Tag)>>;

    /// Whether a tagged miss can settle absence independently of a listing.
    fn certifies_tagged_absence(&self) -> bool;

    async fn get_if_changed(&self, key: &ObjectKey, known: &Tag, ctx: &ReadContext) -> Result<TaggedObject> {
        Ok(match self.get_tagged(key, ctx).await? {
            Some((_, tag)) if &tag == known => TaggedObject::Unchanged,
            Some((bytes, tag)) => TaggedObject::Changed(bytes, tag),
            None => TaggedObject::Missing,
        })
    }

    /// Complete, unordered paged listing by opaque continuation token.
    async fn list_page(
        &self,
        prefix: Option<&ObjectKey>,
        continuation: Option<&ListContinuation>,
        limit: usize,
        ctx: &ReadContext,
    ) -> Result<ListPage>;

    /// Lists direct child names. The demand probe never follows a continuation.
    async fn list_children(
        &self, _prefix: &ObjectKey, _request: ChildRequest, _ctx: &ReadContext,
    ) -> Result<ChildPage> {
        Err(Error::Unsupported("This provider offers no direct child name listing".into()))
    }

    /// Stages bytes invisibly until [`Self::complete`] and returns an opaque, namespace-bound fence token.
    async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> Result<UploadToken>;

    /// Publishes a staged upload create-only, returning `Created(tag)` or `Occupied`. Sent once so
    /// a lost reply stays an unknown error (`Error::Remote`) rather than turning into a retried
    /// `Occupied` or `NoSuchUpload`. When a provider reports an ended session (`404`/`410`,
    /// `NoSuchUpload`, `InvalidBlockList`), adapters settle by exact operation- and content-bound
    /// read-back (`completed(token)`): returning `Created(tag)` iff THIS exact upload created the
    /// object, `ConflictingObject` if rival bytes occupy the key, `Closed` if another upload
    /// created the occupying object, or `Error::Remote` (unknown) if the key is absent.
    /// [`crate::publish_staged`] settles `Occupied` by content and unknown errors strictly via
    /// `completed(token)`, while propagating definite refusals (`PermissionDenied`, `Closed`,
    /// `IoLaneFull`, etc.).
    async fn complete(&self, token: &UploadToken) -> Result<CreateOutcome>;

    /// Revokes a staged upload so no future [`Self::complete`] can publish it. Returns:
    /// - [`AbortOutcome::Revoked`] when this call cancelled an active upload and the provider
    ///   fences any late completion (`Memory`, `Fs`, GCS `499`);
    /// - [`AbortOutcome::AlreadyEnded { completed }`] when the provider confirms the upload
    ///   ended and cannot land late (including `completed: Some(meta)` when THIS exact single-use
    ///   upload committed the verified object on any provider);
    /// - [`AbortOutcome::Unconfirmed`] when THIS upload is not observed as completed and the
    ///   provider cannot rule out a racing or delayed write (S3 `AbortMultipartUpload` racing
    ///   `CompleteMultipartUpload`, Azure delayed `Put Block`/`Put Block List` or zero-byte
    ///   `<BlockList/>`, or GCS contradictory `2xx` with no owned object).
    /// Interrupted cancellations (`5xx` / timeout) return `Error::Remote`.
    async fn abort(&self, token: &UploadToken) -> Result<AbortOutcome>;

    /// Checks whether the exact staged attempt identified by `token` (bound to its operation
    /// identity, size, and content digest) published the current object, returning its metadata if so.
    async fn completed(&self, token: &UploadToken) -> Result<Option<BlobMeta>>;

    /// Allocates a handle for an admitted fork upload without sending payload.
    async fn allocate_fork(&self, _key: &ObjectKey, _id: ForkUploadId, _size: u64) -> Result<ForkUploadToken> {
        Err(Error::Unsupported("This provider offers no fork upload allocation".into()))
    }

    /// The native leaf binds every successful transfer, cancel and completion reply to
    /// the request it served. Decorators forward that binding intact, including misses.
    /// Transfers and completes the payload using the exact handle attached to the fork register.
    async fn transfer_fork(
        &self, _token: &ForkUploadToken, _payload: StagePayload, _expected: ExpectedObject,
    ) -> Result<ForkReply<CreateOutcome>> {
        Err(Error::Unsupported("This provider offers no fork upload transfer".into()))
    }

    /// Cancels the exact attached handle and reports the strength of the resulting fence.
    async fn cancel_fork(&self, _token: &ForkUploadToken) -> Result<ForkReply<ForkCancellation, ()>> {
        Err(Error::Unsupported("This provider offers no fork upload cancellation".into()))
    }

    /// Checks whether the exact fork upload identified by `token` (bound to `token.id()`'s
    /// operation identity and `expected`'s size and SHA-256) already committed the occupying
    /// object, returning its verified metadata if so.
    async fn completed_fork(
        &self, _token: &ForkUploadToken, _expected: ExpectedObject,
    ) -> Result<ForkReply<Option<BlobMeta>>> {
        Err(Error::Unsupported("This provider offers no fork upload completion check".into()))
    }
}

#[async_trait]
impl<B: BlobStore + ?Sized> BlobStore for std::sync::Arc<B> {
    fn namespace(&self) -> &NamespaceId {
        (**self).namespace()
    }

    fn certifies_tagged_absence(&self) -> bool {
        (**self).certifies_tagged_absence()
    }

    async fn create(&self, key: &ObjectKey, bytes: Bytes) -> Result<CreateOutcome> {
        (**self).create(key, bytes).await
    }

    async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> Result<ReplaceOutcome> {
        (**self).replace(key, tag, bytes).await
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<DeleteOutcome> {
        (**self).delete_tagged(key, tag).await
    }

    async fn read(&self, key: &ObjectKey, range: Option<Range<u64>>, ctx: &ReadContext) -> Result<Bytes> {
        (**self).read(key, range, ctx).await
    }

    async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<BlobMeta> {
        (**self).head(key, ctx).await
    }

    async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<Option<(Bytes, Tag)>> {
        (**self).get_tagged(key, ctx).await
    }

    async fn get_if_changed(&self, key: &ObjectKey, known: &Tag, ctx: &ReadContext) -> Result<TaggedObject> {
        (**self).get_if_changed(key, known, ctx).await
    }

    async fn list_page(
        &self,
        prefix: Option<&ObjectKey>,
        continuation: Option<&ListContinuation>,
        limit: usize,
        ctx: &ReadContext,
    ) -> Result<ListPage> {
        (**self).list_page(prefix, continuation, limit, ctx).await
    }

    async fn list_children(
        &self, prefix: &ObjectKey, request: ChildRequest, ctx: &ReadContext,
    ) -> Result<ChildPage> {
        (**self).list_children(prefix, request, ctx).await
    }

    async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> Result<UploadToken> {
        (**self).stage(key, payload).await
    }

    async fn complete(&self, token: &UploadToken) -> Result<CreateOutcome> {
        (**self).complete(token).await
    }

    async fn abort(&self, token: &UploadToken) -> Result<AbortOutcome> {
        (**self).abort(token).await
    }

    async fn completed(&self, token: &UploadToken) -> Result<Option<BlobMeta>> {
        (**self).completed(token).await
    }

    async fn allocate_fork(&self, key: &ObjectKey, id: ForkUploadId, size: u64) -> Result<ForkUploadToken> {
        (**self).allocate_fork(key, id, size).await
    }

    async fn transfer_fork(
        &self, token: &ForkUploadToken, payload: StagePayload, expected: ExpectedObject,
    ) -> Result<ForkReply<CreateOutcome>> {
        (**self).transfer_fork(token, payload, expected).await
    }

    async fn cancel_fork(&self, token: &ForkUploadToken) -> Result<ForkReply<ForkCancellation, ()>> {
        (**self).cancel_fork(token).await
    }

    async fn completed_fork(
        &self, token: &ForkUploadToken, expected: ExpectedObject,
    ) -> Result<ForkReply<Option<BlobMeta>>> {
        (**self).completed_fork(token, expected).await
    }
}

/// Passive retirement port implemented by provider leaves and moved ONLY into [`crate::spaces::RetirementHandle`].
/// Writers never hold this port (Pass L invariant 9).
#[async_trait]
pub trait BlobRetirement: Send + Sync {
    /// Exact namespace identity of the retirement authority's opened provider.
    fn namespace(&self) -> &NamespaceId;

    /// Exact all-versions physical erasure of `key`.
    /// Returns `EraseOutcome::Settled` once no version remains, or `EraseOutcome::Held { until }` under retention lock.
    async fn erase(&self, key: &ObjectKey) -> Result<EraseOutcome>;

    /// Tagged removal of a single immutable record (e.g. a conclusion record).
    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<DeleteOutcome>;
}

/// Collects every entry under `prefix` using `list_page`, guarding against non-advancing continuation tokens
/// (Pass L §3.1, I01-29).
pub async fn list_all(
    store: &dyn BlobStore,
    prefix: Option<&ObjectKey>,
    page_limit: usize,
    ctx: &ReadContext,
) -> Result<Vec<BlobMeta>> {
    let limit = store_step::page_limit(rtdb_buggify::buggify!("blob::single_entry_pages"), page_limit);
    let mut entries = Vec::new();
    let mut walk = crate::object::ListingWalk::begin();
    while let Some(after) = walk.asks() {
        let page = store.list_page(prefix, after, limit, ctx).await?;
        walk.advance(page.next, prefix)?;
        entries.extend(page.entries);
    }
    Ok(entries)
}
