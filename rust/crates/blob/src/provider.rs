//! Translate the foundation's conditional register answers at the RTDB storage boundary.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod provider_w47_step;

use provider_w47_step::{AbortAction, Receipt, StageContent};
use std::{borrow::Borrow, num::NonZeroUsize, ops::Range, sync::Arc};

use async_trait::async_trait;
use bijection_object_store::{Condition, MultipartUpload, ObjectStore, Objects, RegisterError};
use bytes::Bytes;

use crate::{
    AbortOutcome, BlobMeta, BlobRetirement, BlobStore, ChildCursor, ChildPage, ChildRequest, ChildTail, CreateOutcome,
    DEFAULT_LIST_PAGE_LIMIT, DeleteOutcome, EraseOutcome, ExpectedObject, ForkCancellation, ForkReply, ForkUploadId,
    ForkUploadToken, IoRegion, ListContinuation, ListPage, NamespaceId, OpenedProvider, ProviderProfile, ReadContext,
    ReplaceOutcome, RetirementHandle, StagePayload, Tag, TaggedObject, UploadOperationId, UploadToken,
    WHOLE_OBJECT_BYTES, object::ProviderChild, sha256,
};
use rtdb_unit_contract::{Error, ObjectKey, Result, StorageRoot};

pub(crate) fn failure(key: &str, error: RegisterError) -> Error {
    match error {
        RegisterError::Busy => Error::IoLaneFull,
        RegisterError::Denied { operation, object } => Error::PermissionDenied {
            key: object, message: format!("Provider refused {operation}"),
        },
        RegisterError::Ambiguous => Error::Remote {
            key: key.to_owned(), message: "Provider did not confirm the outcome".into(),
        },
        RegisterError::Unprovisioned { object } => Error::MissingObject(object),
        RegisterError::Failed(reason) => Error::Unsent(reason),
        RegisterError::Lost => Error::RegisterChanged { key: key.to_owned() },
    }
}

// One send. Only the failed precondition proves a rival holds the name.
// Settlement of immutable content is above this port, in publish.
async fn create(store: &dyn Objects, key: &ObjectKey, bytes: Bytes) -> Result<CreateOutcome> {
    match store.put_if(key.as_str(), bytes, Condition::Absent).await {
        Ok(tag) => Ok(CreateOutcome::Created(tag)),
        Err(RegisterError::Lost) => Ok(CreateOutcome::Occupied),
        Err(error) => Err(failure(key.as_str(), error)),
    }
}

async fn replace(store: &dyn Objects, key: &ObjectKey, tag: Tag, bytes: Bytes) -> Result<ReplaceOutcome> {
    match store.put_if(key.as_str(), bytes, Condition::Matches(tag)).await {
        Ok(tag) => Ok(ReplaceOutcome::Replaced(tag)),
        Err(RegisterError::Lost) => Ok(ReplaceOutcome::Conflict),
        Err(error) => Err(failure(key.as_str(), error)),
    }
}

pub(crate) fn page<T>(
    entries: impl Iterator<Item = T>, after: Option<&ListContinuation>, limit: usize, key: impl Fn(&T) -> &ObjectKey,
) -> (Vec<T>, Option<ListContinuation>) {
    let mut entries = entries.filter(|entry| provider_w47_step::after_cursor(after.map(|a| a.precedes(key(entry).as_str()))));
    let page: Vec<_> = entries.by_ref().take(provider_w47_step::page_size(limit)).collect();
    let next = provider_w47_step::continuation(entries.next().is_some(), page.last())
        .map(|last| ListContinuation::new(key(last).as_str()));
    (page, next)
}

fn listed(name: &str) -> ProviderChild<'_> {
    if name.ends_with('/') { ProviderChild::Prefix(Some(name)) } else { ProviderChild::Object(Some(name)) }
}

struct ChildName<K> {
    key: K,
    end: usize,
}

impl<K: Borrow<ObjectKey>> ChildName<K> {
    fn new(key: K, prefix: &ObjectKey) -> Option<Self> {
        let end = key.borrow().child_listing_name(prefix)?.len();
        Some(Self { key, end })
    }

    fn name(&self) -> &str {
        // The end was measured on a UTF-8 prefix of this same immutable key.
        self.key.borrow().as_str().split_at(self.end).0
    }
}

/// The object store and the memory version map both supply keys in byte order.
/// Descendants of a directory therefore project to one contiguous run of the same child name.
pub(crate) fn children<K: Borrow<ObjectKey>>(
    keys: impl Iterator<Item = K>, prefix: &ObjectKey, request: ChildRequest,
) -> Result<ChildPage> {
    let max = const { NonZeroUsize::new(DEFAULT_LIST_PAGE_LIMIT).unwrap() };
    let (limit, after) = request.provider_page(max, prefix)?;
    let dir = format!("{prefix}/");
    let mut page: Vec<ChildName<K>> = Vec::new();
    let mut more = false;
    for key in keys {
        let Some(child) = ChildName::new(key, prefix) else { continue };
        let name = child.name();
        if !provider_w47_step::after_cursor(after.as_ref().map(|a| a.precedes(name))) { continue; }
        if page.last().map(ChildName::name) == Some(name) { continue; }
        if page.len() == limit.get() {
            more = true;
            break;
        }
        page.push(child);
    }
    let tail = match provider_w47_step::continuation(more, page.last()) {
        Some(last) => ChildTail::More(ChildCursor::Provider(ListContinuation::new(last.name()))),
        None => ChildTail::End,
    };
    let entries = page.iter().map(|child| listed(child.name()));
    Ok(ChildPage::from_provider_entries(entries, prefix, None, &dir, limit, tail, false))
}

const UPLOAD: &[u8] = rtdb_storage_encoding::format_tag::named(b"rtdb/object-upload/v1\0");

const FORK: &[u8] = rtdb_storage_encoding::format_tag::named(b"rtdb/object-fork/v1\0");

#[cfg(any(test, feature = "s3", feature = "gcs", feature = "azure"))]
pub mod versions;

#[derive(Clone)]
pub enum Storage {
    Unversioned(Arc<dyn ObjectStore>),
    #[cfg(any(feature = "s3", feature = "gcs", feature = "azure"))]
    Cloud(versions::Source, versions::History),
}

impl Storage {
    fn check_precondition(&self, _tag: &Tag) -> Result<()> {
        #[cfg(feature = "s3")]
        if let Self::Cloud(versions::Source::S3 { precondition, .. }, _) = self {
            return precondition(_tag);
        }
        Ok(())
    }
}

pub struct Provider {
    storage: Storage,
    prefix: Option<ObjectKey>,
    io: Arc<IoRegion>,
    entropy: Arc<dyn bijection_effects::Entropy>,
    namespace: NamespaceId,
    provider: &'static str,
    holds: String,
    stage_expiry: crate::StageExpiry,
}

impl Provider {
    #[allow(clippy::too_many_arguments)]
    pub fn remote(
        storage: Storage, prefix: Option<ObjectKey>, io: Arc<IoRegion>,
        entropy: Arc<dyn bijection_effects::Entropy>, namespace: NamespaceId,
        provider: &'static str, holds: String, stage_expiry: crate::StageExpiry,
    ) -> Arc<Self> {
        Arc::new(Self { storage, prefix, io, entropy, namespace, provider, holds, stage_expiry })
    }

    fn fork_upload(&self, token: &ForkUploadToken) -> Result<UploadToken> {
        token.verify_namespace(&self.namespace)?;
        let nonce = token.body(FORK).and_then(|b| uuid::Uuid::from_slice(b).ok())
            .ok_or_else(|| Error::Unsent("Invalid fork allocation".into()))?;
        let id = token.id().0;
        let digest = sha256(&[id.as_bytes().as_slice(), nonce.as_bytes().as_slice()].concat());
        let (handle, _) = digest.split_at(16);
        Ok(UploadToken::mint(self.namespace.clone(), token.key().clone(), UPLOAD, handle))
    }

    fn stage_key(&self, token: &UploadToken) -> Result<ObjectKey> {
        token.verify_namespace(&self.namespace)?;
        let id = token.body(UPLOAD).and_then(|bytes| uuid::Uuid::from_slice(bytes).ok())
            .ok_or_else(|| Error::Unsent("Invalid upload handle".into()))?;
        let key = self.physical(token.key())?;
        let target = <sha2::Sha256 as sha2::Digest>::digest(key.as_str().as_bytes());
        self.physical(&ObjectKey::new(format!("staging/{target:x}/{}", id.simple()))?)
    }

    fn versioning(self: &Arc<Self>, _root: &StorageRoot) -> crate::Versioning {
        match &self.storage {
            Storage::Unversioned(_) => crate::Versioning::Unversioned { observed: format!("{}:unversioned", self.provider) },
            #[cfg(any(feature = "s3", feature = "gcs", feature = "azure"))]
            Storage::Cloud(source, history) => match history {
                versions::History::Current => crate::Versioning::Unversioned { observed: format!("{}:unversioned", self.provider) },
                #[cfg(feature = "gcs")]
                versions::History::Generations => crate::Versioning::Unversioned { observed: "gcs:versioning-disabled".into() },
                versions::History::Versions(namespace) => crate::Versioning::Versioned(Arc::new(versions::Inventory {
                    provider: self.clone(), source: source.clone(), namespace: namespace.clone(), root: _root.clone(),
                })),
            },
        }
    }

    pub fn open(self: Arc<Self>, root: &StorageRoot) -> Result<OpenedProvider> {
        let profile = ProviderProfile {
            namespace: self.namespace.clone(),
            versioning: self.versioning(root),
            holds: crate::Holds::None { observed: self.holds.clone() },
            locality: crate::Locality::Remote { observed: self.provider.into() },
            durability: crate::Durability::ProviderDurable { observed: self.provider.into() },
            stage_expiry: self.stage_expiry.clone(),
        };
        OpenedProvider::from_probed(Arc::clone(self.io.monotonic()), Arc::clone(&self.entropy), profile, self.clone(), self, root)
    }

    pub fn retirement(self: Arc<Self>, root: &StorageRoot) -> Result<RetirementHandle> {
        RetirementHandle::new(self, root)
    }

    fn physical(&self, key: &ObjectKey) -> Result<ObjectKey> {
        match &self.prefix { None => Ok(key.clone()), Some(base) => base.join(key) }
    }

    /// The source of every version that a retirement has to delete, where the bucket can hold more than the current one.
    #[cfg(any(feature = "s3", feature = "gcs", feature = "azure"))]
    fn version_source(&self) -> Option<versions::Source> {
        match &self.storage {
            Storage::Unversioned(_) | Storage::Cloud(_, versions::History::Current) => None,
            #[cfg(feature = "gcs")]
            Storage::Cloud(source, versions::History::Generations) => Some(source.clone()),
            Storage::Cloud(source, versions::History::Versions(_)) => Some(source.clone()),
        }
    }

    async fn run<T, F, Fut>(&self, ctx: &ReadContext, cost: u64, work: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(Arc<dyn ObjectStore>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<T>> + Send + 'static,
    {
        let store: Arc<dyn ObjectStore> = match &self.storage {
            Storage::Unversioned(store) => store.clone(),
            #[cfg(feature = "s3")]
            Storage::Cloud(versions::Source::S3 { objects, .. }, _) => objects.clone(),
            #[cfg(any(feature = "gcs", feature = "azure"))]
            Storage::Cloud(source @ versions::Source::Bearer(_), _) => {
                let source = source.clone();
                return self.io.run_async_sized(ctx, cost, async move {
                    let store: Arc<dyn ObjectStore> = source.current().await?;
                    work(store).await
                }).await;
            }
        };
        self.io.run_async_sized(ctx, cost, async move { work(store).await }).await
    }

    async fn inventory<T: Send + 'static>(
        &self, prefix: Option<&ObjectKey>, ctx: &ReadContext,
        select: impl FnOnce(&mut dyn Iterator<Item = ObjectKey>) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let base = self.prefix.clone();
        let physical = ObjectKey::provider_directory_prefix(base.as_ref(), prefix)?.unwrap_or_default();
        self.run(ctx, 0, move |store| async move {
            let entries = store.list_prefix(&physical).await.map_err(|error| failure(&physical, error))?;
            checked_inventory(entries, base.as_ref(), &physical, select)
        }).await
    }

    async fn verify_receipt(&self, key: &ObjectKey, record: &[u8], ctx: &ReadContext) -> Result<Option<BlobMeta>> {
        let Some(receipt) = published_receipt(key, record)? else { return Ok(None) };
        let Some((bytes, current)) = self.get_tagged(key, ctx).await? else { return Ok(None) };
        Ok(receipted(&receipt, key, &bytes, current))
    }
}

fn inventoried(name: String, base: Option<&ObjectKey>, physical: &str, request: &ObjectKey) -> Result<Option<ObjectKey>> {
    if !name.starts_with(physical) { return Err(Error::InvalidInventory { key: name }); }
    ObjectKey::from_provider_listing(Some(&name), base, Some(physical), request)
}

/// Keep only the selected page, but refuse a malformed listing even beyond the lookahead.
fn checked_inventory<T>(
    entries: Vec<(String, Option<u64>)>, base: Option<&ObjectKey>, physical: &str,
    select: impl FnOnce(&mut dyn Iterator<Item = ObjectKey>) -> Result<T>,
) -> Result<T> {
    let request = ObjectKey::new("inventory")?;
    let mut keys = entries.into_iter().filter_map(|(name, _)| {
        inventoried(name, base, physical, &request).transpose()
    }).peekable();
    // Leave the first error at the front for the mandatory validation of the remaining entries.
    let mut valid = std::iter::from_fn(|| keys.next_if(|item| item.is_ok())?.ok());
    let selected = select(&mut valid);
    for key in keys { key?; }
    selected
}

fn ready_body(bytes: Bytes) -> Result<Bytes> {
    let size = provider_w47_step::ready_size(bytes.len(), WHOLE_OBJECT_BYTES)
        .map_err(|size| Error::MessageTooLarge { size, maximum: WHOLE_OBJECT_BYTES })?;
    let mut ready = bytes::BytesMut::with_capacity(size);
    ready.extend_from_slice(b"R");
    ready.extend_from_slice(&bytes);
    Ok(ready.freeze())
}

/// Deletes only the version of `tag`, which the caller has just observed.
async fn delete_observed(store: &dyn ObjectStore, name: &str, tag: Tag) -> Result<DeleteOutcome> {
    match store.delete(name, Some(tag)).await {
        Ok(()) => Ok(DeleteOutcome::Deleted),
        Err(RegisterError::Lost) => Ok(DeleteOutcome::Conflict),
        Err(RegisterError::Unprovisioned { .. }) => Ok(DeleteOutcome::Missing),
        Err(error) => Err(failure(name, error)),
    }
}

async fn revoke(store: &dyn ObjectStore, name: &str, tag: Tag) -> Result<AbortOutcome> {
    match store.put_if_match(name, Bytes::from_static(b"A"), tag).await {
        Ok(_) => Ok(AbortOutcome::Revoked),
        Err(RegisterError::Lost) => Ok(AbortOutcome::Unconfirmed),
        Err(error) => Err(failure(name, error)),
    }
}

enum StageEnd {
    Answer(AbortOutcome),
    Receipt(Bytes),
}

/// A published stage is terminal. Keep its receipt for comparison with the current target.
async fn end_stage(store: &dyn ObjectStore, name: &str) -> Result<StageEnd> {
    let Some((bytes, tag)) = store.get(name).await.map_err(|e| failure(name, e))? else {
        return Ok(StageEnd::Answer(AbortOutcome::Unconfirmed));
    };
    match provider_w47_step::abort_action(bytes.first().copied()) {
        AbortAction::Revoke => revoke(store, name, tag).await.map(StageEnd::Answer),
        AbortAction::Ended => Ok(StageEnd::Answer(AbortOutcome::AlreadyEnded { completed: None })),
        AbortAction::ReadReceipt => Ok(StageEnd::Receipt(bytes)),
        AbortAction::Unconfirmed => Ok(StageEnd::Answer(AbortOutcome::Unconfirmed)),
    }
}

impl StageContent<Bytes> {
    fn staged_bytes(key: &ObjectKey, ready: &Bytes) -> Result<Bytes> {
        let start = provider_w47_step::ready_start(ready)
            .ok_or_else(|| Error::Remote { key: key.to_string(), message: "Upload already claimed".into() })?;
        Ok(ready.slice(start..))
    }

    fn verified_fork(key: &ObjectKey, payload: StagePayload, expected: ExpectedObject) -> Result<(Bytes, Self)> {
        let ready = ready_body(payload.into_verified_bytes(key, expected)?)?;
        let bytes = Self::staged_bytes(key, &ready)?;
        Ok((ready, Self::VerifiedFork { bytes, digest: expected.sha256 }))
    }
}

/// Claim the observed stage before publishing and bind its terminal receipt to that claim.
async fn finish_stage(
    store: &dyn ObjectStore, name: &str, key: &ObjectKey, content: StageContent<Bytes>, generation: Tag,
) -> Result<CreateOutcome> {
    // Only the winner of this CAS may send the publish request.
    let claimed = store.put_if_match(name, Bytes::from_static(b"P"), generation).await
        .map_err(|e| failure(name, e))?;
    let (outcome, receipt) = publish_ready(store, key, content).await?;
    store.put_if_match(name, receipt, claimed).await.map_err(|_| Error::Remote {
        key: key.to_string(), message: "Unconfirmed upload receipt".into(),
    })?;
    Ok(outcome)
}

const PART_BYTES: usize = 8 << 20;

/// The stage has already been claimed.
/// A single part needs only the conditional publication request, with the same absence guard as multipart completion.
async fn publish_ready(store: &dyn ObjectStore, key: &ObjectKey, content: StageContent<Bytes>) -> Result<(CreateOutcome, Bytes)> {
    let (bytes, verified) = content.into_parts();
    let digest = verified.unwrap_or_else(|| sha256(&bytes));
    let result = if bytes.len() <= PART_BYTES {
        store.put_if_none_match(key.as_str(), bytes).await
    } else {
        let parts = (0..bytes.len()).step_by(PART_BYTES)
            .map(|start| bytes.slice(start..provider_w47_step::part_end(start, bytes.len(), PART_BYTES))).collect();
        store.multipart_upload(key.as_str(), MultipartUpload { parts, condition: Some(Condition::Absent) }).await
    };
    match result {
        Ok(tag) => {
            let mut receipt = bytes::BytesMut::with_capacity(1 + digest.len() + tag.0.len());
            receipt.extend_from_slice(b"C");
            receipt.extend_from_slice(&digest);
            receipt.extend_from_slice(tag.0.as_bytes());
            Ok((CreateOutcome::Created(tag), receipt.freeze()))
        }
        Err(RegisterError::Lost) => Ok((CreateOutcome::Occupied, Bytes::from_static(b"A"))),
        Err(error) => Err(failure(key.as_str(), error)),
    }
}

struct PublishedReceipt<'a> {
    digest: &'a [u8],
    tag: &'a [u8],
}

/// The object at `key` where it is the one that the receipt names, by its tag and by its digest.
fn receipted(receipt: &PublishedReceipt<'_>, key: &ObjectKey, bytes: &Bytes, current: Tag) -> Option<BlobMeta> {
    if !provider_w47_step::field_matches(receipt.tag, current.0.as_bytes()) { return None; }
    let digest = sha256(bytes);
    if !provider_w47_step::field_matches(receipt.digest, &digest) { return None; }
    Some(BlobMeta { key: key.clone(), size: bytes.len() as u64, tag: current, sha256: Some(digest), version: None })
}

fn published_receipt<'a>(key: &ObjectKey, receipt: &'a [u8]) -> Result<Option<PublishedReceipt<'a>>> {
    let Some((&marker, record)) = receipt.split_first() else { return Ok(None) };
    match provider_w47_step::receipt_action(marker, record.is_empty()) {
        Receipt::Pending => Err(Error::Remote { key: key.to_string(), message: "Upload still pending".into() }),
        Receipt::Absent => Ok(None),
        Receipt::Published => {
            let (digest, tag) = provider_w47_step::receipt_fields(record)
                .ok_or_else(|| Error::InvalidInventory { key: key.to_string() })?;
            Ok(Some(PublishedReceipt { digest, tag }))
        }
    }
}

#[async_trait]
impl BlobStore for Provider {
    fn namespace(&self) -> &NamespaceId { &self.namespace }
    fn certifies_tagged_absence(&self) -> bool { false }

    async fn create(&self, key: &ObjectKey, bytes: Bytes) -> Result<CreateOutcome> {
        let key = self.physical(key)?;
        self.run(&ReadContext::foreground(), bytes.len() as u64, move |store| async move {
            create(store.as_ref(), &key, bytes).await
        }).await
    }

    async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> Result<ReplaceOutcome> {
        self.storage.check_precondition(tag)?;
        let key = self.physical(key)?;
        let tag = tag.clone();
        self.run(&ReadContext::foreground(), bytes.len() as u64, move |store| async move {
            replace(store.as_ref(), &key, tag, bytes).await
        }).await
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<DeleteOutcome> {
        self.storage.check_precondition(tag)?;
        let key = self.physical(key)?;
        let tag = tag.clone();
        self.run(&ReadContext::foreground(), 0, move |store| async move {
            let name = key.as_str();
            match store.get_if_changed(name, Some(&tag)).await.map_err(|e| failure(name, e))? {
                TaggedObject::Missing => Ok(DeleteOutcome::Missing),
                TaggedObject::Changed(..) => Ok(DeleteOutcome::Conflict),
                TaggedObject::Unchanged => delete_observed(store.as_ref(), name, tag).await,
            }
        }).await
    }

    async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<Option<(Bytes, Tag)>> {
        let key = self.physical(key)?;
        self.run(ctx, 0, move |store| async move {
            store.get(key.as_str()).await.map_err(|e| failure(key.as_str(), e))
        }).await
    }

    async fn get_if_changed(&self, key: &ObjectKey, known: &Tag, ctx: &ReadContext) -> Result<TaggedObject> {
        self.storage.check_precondition(known)?;
        let key = self.physical(key)?;
        let known = known.clone();
        self.run(ctx, 0, move |store| async move {
            store.get_if_changed(key.as_str(), Some(&known)).await.map_err(|e| failure(key.as_str(), e))
        }).await
    }

    async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<BlobMeta> {
        let (body, tag) = self.get_tagged(key, ctx).await?.ok_or_else(|| Error::MissingObject(key.to_string()))?;
        Ok(BlobMeta { key: key.clone(), size: body.len() as u64, tag, sha256: Some(sha256(&body)), version: None })
    }

    async fn read(&self, key: &ObjectKey, range: Option<Range<u64>>, ctx: &ReadContext) -> Result<Bytes> {
        let Some(range) = range else {
            return self.get_tagged(key, ctx).await?.map(|(body, _)| body).ok_or_else(|| Error::MissingObject(key.to_string()));
        };
        if range.is_empty() {
            let length = self.get_tagged(key, ctx).await?.map(|(body, _)| body.len() as u64)
                .ok_or_else(|| Error::MissingObject(key.to_string()))?;
            if provider_w47_step::valid_empty_range(range.start, range.end, length) { return Ok(Bytes::new()); }
            return Err(Error::InvalidRange { key: key.to_string(), start: range.start, end: range.end, length });
        }
        let physical = self.physical(key)?;
        self.run(ctx, range.end - range.start, move |store| async move {
            store.range_get(physical.as_str(), range).await.map_err(|e| failure(physical.as_str(), e))?
                .ok_or_else(|| Error::MissingObject(physical.to_string()))
        }).await
    }

    async fn list_page(&self, prefix: Option<&ObjectKey>, after: Option<&ListContinuation>, limit: usize, ctx: &ReadContext) -> Result<ListPage> {
        let after = after.cloned();
        let (keys, next) = self.inventory(prefix, ctx, move |keys| {
            Ok(page(keys, after.as_ref(), limit, |key| key))
        }).await?;
        let mut entries = Vec::with_capacity(keys.len());
        for key in keys { entries.push(self.head(&key, ctx).await?); }
        Ok(ListPage { entries, next })
    }

    async fn list_children(&self, prefix: &ObjectKey, request: ChildRequest, ctx: &ReadContext) -> Result<ChildPage> {
        let directory = prefix.clone();
        self.inventory(Some(prefix), ctx, move |keys| children(keys, &directory, request)).await
    }

    async fn allocate_fork(&self, key: &ObjectKey, id: ForkUploadId, size: u64) -> Result<ForkUploadToken> {
        if !provider_w47_step::fork_fits(size, WHOLE_OBJECT_BYTES as u64) {
            return Err(Error::MessageTooLarge { size: usize::try_from(size).unwrap_or(usize::MAX), maximum: WHOLE_OBJECT_BYTES - 1 });
        }
        let nonce = UploadOperationId::mint(self.entropy.as_ref())?;
        let token = ForkUploadToken::mint(id, self.namespace.clone(), key.clone(), FORK, nonce.0.as_bytes());
        let stage = self.stage_key(&self.fork_upload(&token)?)?;
        self.run(&ReadContext::foreground(), 1, move |store| async move {
            store.put_if_none_match(stage.as_str(), Bytes::from_static(b"F")).await.map_err(|e| failure(stage.as_str(), e))
        }).await?;
        Ok(token)
    }

    async fn transfer_fork(&self, token: &ForkUploadToken, payload: StagePayload, expected: ExpectedObject) -> Result<ForkReply<CreateOutcome>> {
        let upload = self.fork_upload(token)?;
        let stage = self.stage_key(&upload)?;
        let (ready, content) = StageContent::verified_fork(token.key(), payload, expected)?;
        let (stage, generation) = self.run(&ReadContext::foreground(), ready.len() as u64, move |store| async move {
            let name = stage.as_str();
            let (body, tag) = store.get(name).await.map_err(|e| failure(name, e))?
                .ok_or_else(|| Error::MissingObject(name.into()))?;
            if !provider_w47_step::fork_allocated(&body) {
                return Err(Error::Closed("Fork allocation already used".into()));
            }
            store.put_if_match(name, ready, tag).await.map_err(|e| failure(name, e))
                .map(|generation| (stage, generation))
        }).await?;
        let key = self.physical(upload.key())?;
        let outcome = self.run(&ReadContext::foreground(), 0, move |store| async move {
            finish_stage(store.as_ref(), stage.as_str(), &key, content, generation).await
        }).await?;
        Ok(token.reply(expected, outcome))
    }

    async fn cancel_fork(&self, token: &ForkUploadToken) -> Result<ForkReply<ForkCancellation, ()>> {
        let abort = self.abort(&self.fork_upload(token)?).await?;
        let status = if abort.is_fenced() { ForkCancellation::Fenced } else { ForkCancellation::Unconfirmed };
        Ok(token.reply((), status))
    }

    async fn completed_fork(&self, token: &ForkUploadToken, expected: ExpectedObject) -> Result<ForkReply<Option<BlobMeta>>> {
        let meta = self.completed(&self.fork_upload(token)?).await?;
        Ok(token.reply(expected, meta.filter(|m| matches!(
            crate::read_back::by_head(&expected.sha256, expected.length, m.sha256.as_ref(), m.size),
            crate::read_back::ByHead::Same,
        ))))
    }

    async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> Result<UploadToken> {
        let id = UploadOperationId::mint(self.entropy.as_ref())?;
        let token = UploadToken::mint(self.namespace.clone(), key.clone(), UPLOAD, id.0.as_bytes());
        let stage = self.stage_key(&token)?;
        let ready = ready_body(payload.0)?;
        self.run(&ReadContext::foreground(), ready.len() as u64, move |store| async move {
            store.put_if_none_match(stage.as_str(), ready).await.map_err(|e| failure(stage.as_str(), e))
        }).await?;
        Ok(token)
    }

    async fn complete(&self, token: &UploadToken) -> Result<CreateOutcome> {
        let stage = self.stage_key(token)?;
        let key = self.physical(token.key())?;
        self.run(&ReadContext::foreground(), 0, move |store| async move {
            let name = stage.as_str();
            let (ready, generation) = store.get(name).await.map_err(|e| failure(name, e))?
                .ok_or_else(|| Error::MissingObject(name.into()))?;
            let content = StageContent::Read(StageContent::staged_bytes(&key, &ready)?);
            finish_stage(store.as_ref(), name, &key, content, generation).await
        }).await
    }

    async fn abort(&self, token: &UploadToken) -> Result<AbortOutcome> {
        let stage = self.stage_key(token)?;
        let ctx = ReadContext::foreground();
        let state = self.run(&ctx, 0, move |store| async move {
            end_stage(store.as_ref(), stage.as_str()).await
        }).await?;
        match state {
            StageEnd::Answer(outcome) => Ok(outcome),
            StageEnd::Receipt(record) => Ok(AbortOutcome::AlreadyEnded {
                completed: self.verify_receipt(token.key(), &record, &ctx).await?,
            }),
        }
    }

    async fn completed(&self, token: &UploadToken) -> Result<Option<BlobMeta>> {
        let stage = self.stage_key(token)?;
        let ctx = ReadContext::foreground();
        let receipt = self.run(&ctx, 0, move |store| async move {
            store.get(stage.as_str()).await.map_err(|e| failure(stage.as_str(), e))
        }).await?;
        let Some((receipt, _)) = receipt else { return Ok(None) };
        self.verify_receipt(token.key(), &receipt, &ctx).await
    }
}

#[async_trait]
impl BlobRetirement for Provider {
    fn namespace(&self) -> &NamespaceId { &self.namespace }

    async fn erase(&self, key: &ObjectKey) -> Result<EraseOutcome> {
        let key = self.physical(key)?;
        let ctx = ReadContext::foreground();
        #[cfg(any(feature = "s3", feature = "gcs", feature = "azure"))]
        if let Some(source) = self.version_source() {
            return self.io.run_async(&ctx, async move { versions::erase(&source, key.as_str()).await }).await;
        }
        self.run(&ctx, 0, move |store| async move {
            let name = key.as_str();
            if let Some((_, tag)) = store.get(name).await.map_err(|e| failure(name, e))? {
                store.delete(name, Some(tag)).await.map_err(|e| failure(name, e))?;
                if store.get(name).await.map_err(|e| failure(name, e).after_change())?.is_some() {
                    return Err(Error::Remote { key: name.into(), message: "Object remains after retirement".into() });
                }
            }
            Ok(EraseOutcome::Settled)
        }).await
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<DeleteOutcome> {
        BlobStore::delete_tagged(self, key, tag).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bijection_object_store::ObjectOperation;

    #[test]
    fn zero_limit_still_advances_past_the_cursor() {
        let keys = ["a", "b", "c"].map(|name| ObjectKey::new(name).unwrap());
        let (first, next) = page(keys.clone().into_iter(), Some(&ListContinuation::new("a")), 0, |key| key);
        assert_eq!(first, [keys[1].clone()]);
        assert_eq!(next.as_ref().unwrap().as_str(), "b");
        let (last, end) = page(keys.clone().into_iter(), next.as_ref(), 1, |key| key);
        assert_eq!(last, [keys[2].clone()]);
        assert!(end.is_none());
    }

    #[test]
    fn owned_and_borrowed_children_share_the_same_utf8_page_boundaries() {
        let prefix = ObjectKey::new("répertoire").unwrap();
        let keys = ["répertoire/β", "répertoire/β/one", "répertoire/β/two", "répertoire/雪", "répertoires/more"]
            .map(|name| ObjectKey::new(name).unwrap());
        let request = |cursor| ChildRequest { limit: NonZeroUsize::new(2).unwrap(), cursor };
        let first = children(keys.clone().into_iter(), &prefix, request(None)).unwrap();
        assert_eq!(first.keys, [keys[0].clone()]);
        assert_eq!(first.child_prefixes, ["β"]);
        let ChildTail::More(cursor) = first.tail else { panic!() };
        let next = children(keys.iter(), &prefix, request(Some(cursor))).unwrap();
        assert_eq!(next.keys, [keys[3].clone()]);
        assert!(next.child_prefixes.is_empty());
        assert!(matches!(next.tail, ChildTail::End));
    }

    #[test]
    fn child_page_stops_after_the_first_distinct_name_beyond_its_limit() {
        let prefix = ObjectKey::new("dir").unwrap();
        let keys = ["dir/a/1", "dir/a/2", "dir/b", "dir/b/3", "dir/c"].map(|s| ObjectKey::new(s).unwrap());
        let mut visited = 0;
        let request = ChildRequest { limit: NonZeroUsize::new(1).unwrap(), cursor: None };
        let first = children(keys.iter().inspect(|_| visited += 1), &prefix, request).unwrap();
        assert_eq!(visited, 3);
        assert_eq!(first.child_prefixes, ["a"]);
        assert!(first.keys.is_empty());
        assert!(matches!(first.tail, ChildTail::More(ChildCursor::Provider(token)) if token.as_str() == "dir/a/"));
    }

    #[test]
    fn both_inventory_selectors_validate_names_before_and_beyond_the_page() {
        let mount = ObjectKey::new("base").unwrap();
        let directory = ObjectKey::new("dir").unwrap();
        let physical = "base/dir/";
        let entries = || ["a", "b/one", "b/two", "c", "d"].map(|name| (format!("{physical}{name}"), None)).to_vec();
        let after = ListContinuation::new("dir/a");
        let objects = |keys: &mut dyn Iterator<Item = ObjectKey>| Ok(page(keys, Some(&after), 1, |key| key));
        let names = |keys: &mut dyn Iterator<Item = ObjectKey>| children(keys, &directory, ChildRequest {
            limit: NonZeroUsize::new(1).unwrap(), cursor: Some(ChildCursor::Provider(after.clone())),
        });
        let (keys, next) = checked_inventory(entries(), Some(&mount), physical, objects).unwrap();
        assert_eq!(keys, [ObjectKey::new("dir/b/one").unwrap()]);
        assert_eq!(next.unwrap().as_str(), "dir/b/one");
        let children = checked_inventory(entries(), Some(&mount), physical, names).unwrap();
        assert_eq!(children.child_prefixes, ["b"]);
        assert!(matches!(children.tail, ChildTail::More(ChildCursor::Provider(t)) if t.as_str() == "dir/b/"));
        for at in 0..=entries().len() {
            let mut invalid = entries();
            invalid.insert(at, ("base/dir/../x".into(), None));
            assert!(matches!(checked_inventory(invalid.clone(), Some(&mount), physical, objects), Err(Error::Remote { .. })));
            assert!(matches!(checked_inventory(invalid, Some(&mount), physical, names), Err(Error::Remote { .. })));
        }
        let mut wrong_mount = entries();
        wrong_mount.push(("other/dir/e".into(), None));
        let result = checked_inventory(wrong_mount, Some(&mount), physical, |_| Err::<(), _>(Error::IoLaneFull));
        assert!(matches!(result, Err(Error::InvalidInventory { key }) if key == "other/dir/e"));
    }

    #[test]
    fn inventory_checks_the_full_mount_prefix_and_every_relative_key() {
        let base = ObjectKey::new("base").unwrap();
        let request = ObjectKey::new("inventory").unwrap();
        let project = |name: &str| inventoried(name.to_owned(), Some(&base), "base/dir/", &request);
        assert_eq!(project("base/dir/name").unwrap(), Some(ObjectKey::new("dir/name").unwrap()));
        assert!(matches!(project("base/dir-other/name"), Err(Error::InvalidInventory { .. })));
        assert!(matches!(project("base/dir/../name"), Err(Error::Remote { .. })));
    }

    #[test]
    fn allocation_and_ready_body_reserve_the_same_marker_byte() {
        for size in [0, WHOLE_OBJECT_BYTES - 1, WHOLE_OBJECT_BYTES, usize::MAX] {
            let ready = provider_w47_step::ready_size(size, WHOLE_OBJECT_BYTES);
            assert_eq!(ready.is_ok(), provider_w47_step::fork_fits(size as u64, WHOLE_OBJECT_BYTES as u64));
            assert_eq!(ready.is_ok(), size < WHOLE_OBJECT_BYTES);
        }
        assert_eq!(provider_w47_step::ready_size(usize::MAX, WHOLE_OBJECT_BYTES), Err(usize::MAX));
    }

    #[test]
    fn only_a_bare_allocation_can_transfer_and_only_ready_bytes_can_publish() {
        for body in [b"".as_slice(), b"Fx", b"P", b"C", b"A"] {
            assert!(!provider_w47_step::fork_allocated(body));
            assert_eq!(provider_w47_step::ready_start(body), None);
        }
        assert!(provider_w47_step::fork_allocated(b"F"));
        assert_eq!(provider_w47_step::ready_start(b"F"), None);
        for body in [b"R".as_slice(), b"RR"] {
            assert!(!provider_w47_step::fork_allocated(body));
            assert_eq!(provider_w47_step::ready_start(body), Some(1));
        }
    }

    #[test]
    fn parts_stop_at_the_payload_end_even_when_a_full_part_would_overflow() {
        use provider_w47_step::part_end;
        assert_eq!(part_end(0, 9, 4), 4);
        assert_eq!(part_end(4, 8, 4), 8);
        assert_eq!(part_end(8, 9, 4), 9);
        assert_eq!(part_end(usize::MAX - 1, usize::MAX, 4), usize::MAX);
    }

    #[test]
    fn fork_content_shares_only_the_verified_ready_body() {
        let key = ObjectKey::new("one").unwrap();
        for bytes in [Bytes::new(), Bytes::from_static(b"Rcontent")] {
            let expected = ExpectedObject { sha256: sha256(&bytes), length: Some(bytes.len() as u64) };
            for wrong in [
                ExpectedObject { sha256: [0; 32], ..expected },
                ExpectedObject { length: Some(1), ..expected },
            ] {
                assert!(matches!(
                    StageContent::verified_fork(&key, StagePayload(bytes.clone()), wrong),
                    Err(Error::CorruptUnit { .. }),
                ));
            }
            let (ready, content) = StageContent::verified_fork(&key, StagePayload(bytes.clone()), expected).unwrap();
            let (body, digest) = content.into_parts();
            assert_eq!(body, bytes);
            assert_eq!(digest, Some(expected.sha256));
            assert_eq!(StageContent::Read(bytes.clone()).into_parts(), (bytes, None));
            assert_eq!(ready.first(), Some(&b'R'));
            if !body.is_empty() { assert_eq!(body.as_ptr(), ready[1..].as_ptr()); }
        }
    }

    fn fork_provider(backend: Arc<dyn ObjectStore>) -> Arc<Provider> {
        Provider::remote(Storage::Unversioned(backend), Some(ObjectKey::new("deployment").unwrap()),
            IoRegion::new(rtdb_effects::system::monotonic()), rtdb_effects::system::entropy(), NamespaceId::from_probe("test"), "memory",
            "none".into(), crate::StageExpiry { observed: "test".into(), max_age: std::time::Duration::from_secs(60) })
    }

    #[tokio::test]
    async fn empty_ranges_check_the_observed_length_and_propagate_read_failures() {
        use bijection_object_store::{Fault, Faulty, Memory};
        let provider = fork_provider(Arc::new(Faulty::new(Memory::new(), [Fault::Refuse])));
        let key = ObjectKey::new("one").unwrap();
        let ctx = ReadContext::foreground();
        assert!(matches!(provider.read(&key, Some(0..0), &ctx).await, Err(Error::IoLaneFull)));
        assert!(matches!(provider.read(&key, Some(0..0), &ctx).await, Err(Error::MissingObject(name)) if name == "one"));
        provider.create(&key, Bytes::from_static(b"body")).await.unwrap();
        for at in 0..=4 {
            assert!(provider.read(&key, Some(at..at), &ctx).await.unwrap().is_empty());
        }
        for (start, end) in [(3, 2), (5, 5), (u64::MAX, 0), (u64::MAX, u64::MAX)] {
            let error = provider.read(&key, Some(start..end), &ctx).await.unwrap_err();
            assert!(matches!(error, Error::InvalidRange { key, start: from, end: to, length: 4 }
                if key == "one" && (from, to) == (start, end)));
        }
    }

    #[tokio::test]
    async fn the_admitted_request_holds_only_one_backend_reference() {
        let provider = fork_provider(Arc::new(bijection_object_store::Memory::new()));
        let handles = provider.run(&ReadContext::foreground(), 3, |store| async move {
            Ok(Arc::strong_count(&store))
        }).await.unwrap();
        assert_eq!(handles, 2);
    }

    #[cfg(any(feature = "gcs", feature = "azure"))]
    #[tokio::test]
    async fn a_bearer_request_refreshes_inside_each_successful_admission() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        let source = versions::Source::Bearer(Arc::new(move || {
            counter.fetch_add(1, Ordering::Relaxed);
            Box::pin(async { Err(Error::IoLaneFull) })
        }));
        let scope = rtdb_storage_encoding::position::ObjectNamespace {
            bucket: "bucket".into(), endpoint: None, region: None,
        };
        let io = IoRegion::new(rtdb_effects::system::monotonic());
        let provider = Provider::remote(Storage::Cloud(source, versions::History::Versions(scope)), None,
            io.clone(), rtdb_effects::system::entropy(), NamespaceId::from_probe("test"), "bearer",
            "none".into(), crate::StageExpiry { observed: "test".into(), max_age: std::time::Duration::from_secs(60) });
        let key = ObjectKey::new("one").unwrap();
        for expected in 1..=2 {
            assert!(matches!(provider.get_tagged(&key, &ReadContext::foreground()).await, Err(Error::IoLaneFull)));
            assert_eq!(calls.load(Ordering::Relaxed), expected);
        }
        io.close();
        assert!(matches!(provider.get_tagged(&key, &ReadContext::foreground()).await, Err(Error::Closed(_))));
        assert_eq!(calls.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn a_fork_needs_only_one_read_to_check_its_allocation() {
        use bijection_object_store::{Fault, Faulty, Memory};
        let schedule = std::iter::repeat_n(Fault::Pass, 6).chain([Fault::Refuse]);
        let backend = Arc::new(Faulty::new(Memory::new(), schedule));
        let provider = fork_provider(backend.clone());
        let key = ObjectKey::new("one").unwrap();
        let bytes = Bytes::from_static(b"content");
        let size = bytes.len() as u64;
        let expected = ExpectedObject { sha256: sha256(&bytes), length: Some(size) };
        let token = provider.allocate_fork(&key, ForkUploadId(uuid::Uuid::from_u128(42)), size).await.unwrap();
        let reply = provider.transfer_fork(&token, StagePayload(bytes.clone()), expected).await.unwrap();
        let CreateOutcome::Created(tag) = reply.open(&token, expected).unwrap() else { panic!() };
        assert!(matches!(backend.get("deployment/one").await, Err(RegisterError::Busy)));
        assert_eq!(backend.get("deployment/one").await.unwrap(), Some((bytes, tag.clone())));
        let completed = fork_provider(backend).completed_fork(&token, expected).await.unwrap();
        let meta = completed.open(&token, expected).unwrap().unwrap();
        assert_eq!(meta.tag, tag);
        assert_eq!(meta.sha256, Some(expected.sha256));
    }

    #[tokio::test]
    async fn a_lost_fork_write_never_implies_a_receipt_or_a_cancellation_fence() {
        use bijection_object_store::{Fault, Faulty, Memory};
        let key = ObjectKey::new("one").unwrap();
        let bytes = Bytes::from_static(b"content");
        let size = bytes.len() as u64;
        let expected = ExpectedObject { sha256: sha256(&bytes), length: Some(size) };
        for lost in 3..=6 {
            let schedule = std::iter::repeat_n(Fault::Pass, lost - 1).chain([Fault::LoseReply]);
            let backend = Arc::new(Faulty::new(Memory::new(), schedule));
            let provider = fork_provider(backend.clone());
            let token = provider.allocate_fork(&key, ForkUploadId(uuid::Uuid::from_u128(42)), size).await.unwrap();
            let result = provider.transfer_fork(&token, StagePayload(bytes.clone()), expected).await;
            assert!(result.unwrap_err().is_unknown_write());
            assert_eq!(backend.get("deployment/one").await.unwrap().is_some(), lost >= 5);
            let cancellation = provider.cancel_fork(&token).await.unwrap().open(&token, ()).unwrap();
            let probe = provider.completed_fork(&token, expected).await;
            if lost == 4 || lost == 5 {
                assert_eq!(cancellation, ForkCancellation::Unconfirmed);
                assert!(matches!(probe, Err(Error::Remote { .. })));
            } else {
                assert_eq!(cancellation, ForkCancellation::Fenced);
                assert_eq!(probe.unwrap().open(&token, expected).unwrap().is_some(), lost == 6);
            }
        }
    }

    #[tokio::test]
    async fn cancellation_between_ready_and_claim_fences_cached_bytes() {
        let store = bijection_object_store::Memory::new();
        let key = ObjectKey::new("one").unwrap();
        let bytes = Bytes::from_static(b"content");
        let expected = ExpectedObject { sha256: sha256(&bytes), length: Some(bytes.len() as u64) };
        let (ready, content) = StageContent::verified_fork(&key, StagePayload(bytes), expected).unwrap();
        let tag = store.put_if_none_match("stage", ready).await.unwrap();
        assert_eq!(revoke(&store, "stage", tag.clone()).await.unwrap(), AbortOutcome::Revoked);
        assert!(matches!(finish_stage(&store, "stage", &key, content, tag).await, Err(Error::RegisterChanged { .. })));
        assert!(store.get(key.as_str()).await.unwrap().is_none());
        assert_eq!(store.get("stage").await.unwrap().unwrap().0, Bytes::from_static(b"A"));
    }

    #[tokio::test]
    async fn one_part_publishes_the_original_buffer_and_all_sizes_require_an_absent_key() {
        let key = ObjectKey::new("one").unwrap();
        for size in [0, 1, PART_BYTES, PART_BYTES + 1] {
            let store = bijection_object_store::Memory::new();
            let bytes = Bytes::from(vec![9; size]);
            let (outcome, record) = publish_ready(&store, &key, StageContent::Read(bytes.clone())).await.unwrap();
            let CreateOutcome::Created(tag) = outcome else { panic!() };
            let (body, current) = store.get(key.as_str()).await.unwrap().unwrap();
            assert_eq!(body, bytes);
            if size > 0 && size <= PART_BYTES {
                assert_eq!(body.as_ptr(), bytes.as_ptr());
            }
            let receipt = published_receipt(&key, &record).unwrap().unwrap();
            assert_eq!(receipted(&receipt, &key, &body, current).unwrap().tag, tag);
            let (occupied, ended) = publish_ready(&store, &key, StageContent::Read(Bytes::from_static(b"rival"))).await.unwrap();
            assert_eq!(occupied, CreateOutcome::Occupied);
            assert_eq!(ended, Bytes::from_static(b"A"));
            assert_eq!(store.get(key.as_str()).await.unwrap(), Some((bytes, tag)));
        }
    }

    #[tokio::test]
    async fn a_lost_single_part_reply_stays_unknown_without_a_second_send() {
        use bijection_object_store::{Fault, Faulty, Memory};
        let store = Faulty::new(Memory::new(), [Fault::LoseReply]);
        let key = ObjectKey::new("one").unwrap();
        let bytes = Bytes::from_static(b"published");
        assert!(publish_ready(&store, &key, StageContent::Read(bytes.clone())).await.unwrap_err().is_unknown_write());
        assert_eq!(store.get(key.as_str()).await.unwrap().unwrap().0, bytes);
    }

    #[test]
    fn a_receipt_binds_all_digest_and_tag_bytes() {
        let key = ObjectKey::new("one").unwrap();
        let mut bytes = vec![b'C'];
        bytes.extend_from_slice(&[7; 31]);
        assert!(matches!(published_receipt(&key, &bytes), Err(Error::InvalidInventory { .. })));
        bytes.push(7);
        assert!(published_receipt(&key, &bytes).unwrap().unwrap().tag.is_empty());
        bytes.extend_from_slice(b"version");
        let receipt = published_receipt(&key, &bytes).unwrap().unwrap();
        assert!(provider_w47_step::field_matches(receipt.digest, &[7; 32]));
        assert!(!provider_w47_step::field_matches(receipt.digest, &[8; 32]));
        assert!(provider_w47_step::field_matches(receipt.tag, b"version"));
        assert!(!provider_w47_step::field_matches(receipt.tag, b"versio"));
    }

    #[test]
    fn only_a_single_pending_marker_reports_an_unfinished_claim() {
        let key = ObjectKey::new("one").unwrap();
        assert!(matches!(published_receipt(&key, b"P"), Err(Error::Remote { .. })));
        assert!(published_receipt(&key, b"Px").unwrap().is_none());
        assert!(published_receipt(&key, b"").unwrap().is_none());
        assert!(matches!(published_receipt(&key, b"C"), Err(Error::InvalidInventory { .. })));
        assert!(matches!(provider_w47_step::abort_action(Some(b'P')), AbortAction::Unconfirmed));
        assert!(matches!(provider_w47_step::abort_action(None), AbortAction::Unconfirmed));
    }

    #[tokio::test]
    async fn unversioned_retirement_is_scoped_and_repeatable() {
        let backend = Arc::new(bijection_object_store::Memory::new());
        let provider = Provider::remote(Storage::Unversioned(backend.clone()), Some(ObjectKey::new("deployment").unwrap()),
            IoRegion::new(rtdb_effects::system::monotonic()), rtdb_effects::system::entropy(), NamespaceId::from_probe("test"), "memory",
            "none".into(), crate::StageExpiry { observed: "test".into(), max_age: std::time::Duration::from_secs(60) });
        let key = ObjectKey::new("immutable/one").unwrap();
        let other = ObjectKey::new("immutable/one-more").unwrap();
        for name in [&key, &other] {
            provider.create(name, Bytes::from_static(b"bytes")).await.unwrap();
        }
        for _ in 0..2 {
            assert_eq!(provider.erase(&key).await.unwrap(), EraseOutcome::Settled);
        }
        assert!(backend.get("deployment/immutable/one").await.unwrap().is_none());
        assert!(backend.get("deployment/immutable/one-more").await.unwrap().is_some());
    }

    #[tokio::test]
    async fn upload_fence_and_receipt_survive_reopening_the_driver() {
        let backend = Arc::new(bijection_object_store::Memory::new());
        let open = || Provider::remote(Storage::Unversioned(backend.clone()), Some(ObjectKey::new("deployment").unwrap()),
            IoRegion::new(rtdb_effects::system::monotonic()), rtdb_effects::system::entropy(), NamespaceId::from_probe("test"), "memory",
            "none".into(), crate::StageExpiry { observed: "test".into(), max_age: std::time::Duration::from_secs(60) });
        let key = ObjectKey::new("immutable/one").unwrap();
        let bytes = Bytes::from_static(b"one");
        let revoked = open().stage(&key, StagePayload(bytes.clone())).await.unwrap();
        assert_eq!(open().abort(&revoked).await.unwrap(), AbortOutcome::Revoked);
        assert!(open().complete(&revoked).await.is_err());
        let upload = open().stage(&key, StagePayload(bytes.clone())).await.unwrap();
        let CreateOutcome::Created(tag) = open().complete(&upload).await.unwrap() else { panic!() };
        assert_eq!(open().completed(&upload).await.unwrap().unwrap().tag, tag);
        assert!(open().completed(&revoked).await.unwrap().is_none());
        assert_eq!(backend.get("deployment/immutable/one").await.unwrap().unwrap().0, bytes);
    }

    #[tokio::test]
    async fn abort_of_a_published_stage_reads_its_receipt_once_and_checks_the_current_target() {
        use bijection_object_store::{Fault, Faulty, Memory};
        let schedule = std::iter::repeat_n(Fault::Pass, 7).chain([Fault::Refuse]);
        let backend = Arc::new(Faulty::new(Memory::new(), schedule));
        let provider = Provider::remote(Storage::Unversioned(backend.clone()), None,
            IoRegion::new(rtdb_effects::system::monotonic()), rtdb_effects::system::entropy(), NamespaceId::from_probe("test"), "memory",
            "none".into(), crate::StageExpiry { observed: "test".into(), max_age: std::time::Duration::from_secs(60) });
        let key = ObjectKey::new("one").unwrap();
        let bytes = Bytes::from_static(b"content");
        let token = provider.stage(&key, StagePayload(bytes.clone())).await.unwrap();
        let CreateOutcome::Created(tag) = provider.complete(&token).await.unwrap() else { panic!() };
        let AbortOutcome::AlreadyEnded { completed: Some(meta) } = provider.abort(&token).await.unwrap() else { panic!() };
        assert_eq!(meta.tag, tag);
        assert_eq!(meta.sha256, Some(sha256(&bytes)));
        assert!(matches!(backend.get(key.as_str()).await, Err(RegisterError::Busy)));
        backend.put(key.as_str(), bytes).await.unwrap();
        assert_eq!(provider.abort(&token).await.unwrap(), AbortOutcome::AlreadyEnded { completed: None });
    }

    #[test]
    fn register_refusals_do_not_erase_write_uncertainty() {
        let key = "registers/one";
        assert!(failure(key, RegisterError::Ambiguous).is_unknown_write());
        assert!(matches!(failure(key, RegisterError::Busy), Error::IoLaneFull));
        let denied = RegisterError::Denied { operation: ObjectOperation::Put, object: key.into() };
        assert!(matches!(failure(key, denied), Error::PermissionDenied { key: name, .. } if name == key));
    }

    #[tokio::test]
    async fn replace_transfers_the_admitted_tag_to_the_single_conditional_send() {
        use futures::future::BoxFuture;
        struct EchoCondition;
        impl Objects for EchoCondition {
            fn get<'a>(&'a self, _: &'a str) -> BoxFuture<'a, std::result::Result<Option<(Bytes, Tag)>, RegisterError>> {
                panic!("unexpected read")
            }
            fn put_if<'a>(
                &'a self, key: &'a str, bytes: Bytes, condition: Condition,
            ) -> BoxFuture<'a, std::result::Result<Tag, RegisterError>> {
                assert_eq!(key, "registers/one");
                assert_eq!(bytes, Bytes::from_static(b"second"));
                let Condition::Matches(tag) = condition else { panic!("missing condition") };
                Box::pin(async move { Ok(tag) })
            }
        }
        let tag = Tag("version".into());
        let address = tag.0.as_ptr();
        let key = ObjectKey::new("registers/one").unwrap();
        let outcome = replace(&EchoCondition, &key, tag, Bytes::from_static(b"second")).await.unwrap();
        let ReplaceOutcome::Replaced(echo) = outcome else { panic!("lost condition") };
        assert_eq!(echo.0.as_ptr(), address);
    }

    #[tokio::test]
    async fn lost_create_receipt_is_unknown_even_when_the_bytes_landed() {
        use bijection_object_store::{Fault, Faulty, Memory};
        let store = Faulty::new(Memory::default(), [Fault::LoseReply]);
        let key = ObjectKey::new("one").unwrap();
        let bytes = Bytes::from_static(b"body");
        assert!(create(&store, &key, bytes.clone()).await.unwrap_err().is_unknown_write());
        assert_eq!(store.get(key.as_str()).await.unwrap().unwrap().0, bytes);
    }
}
