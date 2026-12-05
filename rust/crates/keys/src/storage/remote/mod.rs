//! Shared object transport and publication for the remote provider adapters.

use rtdb_store::ObjectStore as _;
use crate::storage::object_store::{ScanFetch, ScanSink};
use crate::storage::ReservedReads;
use crate::storage::ledger::{LEDGER_KEY, Ledger, StoreLedgerRevision};
use rtdb_types::kernel::Settled;
use rtdb_store::{ObjectObservation, ObjectRead, ObservedRead, Condition, PutOutcome, Tag, TaggedRead, StoredObject};
use rtdb_types::store::{Error, ObjectKey, Result};
use crate::storage::{IoRegion, ObjectStore, ReadReservation, RetainedBytes};
use async_trait::async_trait;
use crate::storage::provider_publication::ProviderPublication as _;
use bytes::Bytes;
use futures::TryStreamExt;
use object_store::{
    Attribute, GetOptions, GetResult, ObjectMeta, ObjectStore as ProviderStore, ObjectStoreExt,
    PutMode, PutOptions, UpdateVersion,
    list::{PaginatedListOptions, PaginatedListStore},
    path::Path,
};
use rtdb_types::{
    PhysicalObjectPublication, PhysicalObjectVersion, S3ObjectNamespace, TerminalObjectPublication,
};
use std::{ops::Range, sync::Arc};
use tokio::io::{AsyncReadExt, AsyncSeekExt};

use rtdb_store::strong_entity_tag;

use crate::storage::{publication_log::PublicationLog, valid_object_version};

#[path = "remote_catalog.rs"]
mod catalog;
#[path = "remote_ledger.rs"]
mod ledger_exchange;

pub const S3_RETIREMENT_ATTRIBUTE: &str = "rtdb-retirement";


/// A provider may still be copying when its completion can no longer be established.
#[derive(Debug, thiserror::Error)]
#[error("copy outcome is unknown: {0}")]
pub struct CopyOutcomeUnknown(pub &'static str);

fn copy_outcome_unknown(mut error: &(dyn std::error::Error + 'static)) -> bool {
    loop {
        if error.is::<CopyOutcomeUnknown>() { return true; }
        let Some(source) = error.source() else { return false };
        error = source;
    }
}

/// Converts the provider's relative, percent-encoded path to an object key.
pub fn decode_provider_key(relative: &str) -> Result<ObjectKey> {
    let decoded = relative.split('/')
        .map(|part| percent_encoding::percent_decode_str(part).decode_utf8().map(|part| part.into_owned()))
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|_| Error::InvalidKey(relative.into()))?.join("/");
    ObjectKey::new(decoded)
}

/// The provider path of a logical key: each segment percent-encoded, as `decode_provider_key` reverses.
pub fn provider_path(key: &str) -> Result<Path> { Ok(Path::from(key)) }

/// The result of this specific conditional publication.
#[derive(Debug, PartialEq, Eq)]
pub enum PublicationResult {
    Published { version: Option<String>, etag: Option<String> },
    Conflict,
}

/// Deletes an object using the provider's conditional delete operation.
#[async_trait]
pub trait TaggedDelete: Send + Sync {
    async fn delete_tagged(&self, path: &Path, tag: &Tag) -> Result<bool>;
}

/// A provider with a durable, independently abortable upload capability.
#[async_trait]
pub trait PublicationUploads: Send + Sync {
    /// Confirms that completed uploads will have immutable provider version IDs.
    async fn require_versioned(&self) -> Result<()> {
        Err(Error::Closed("The publication provider does not confirm immutable versions".into()))
    }
    /// Reserves an empty upload for a provider-encoded key.
    async fn reserve(&self, path: &Path, attempt: uuid::Uuid) -> Result<String>;
    /// Makes the upload visible only if no object already holds that key.
    async fn complete(&self, path: &Path, upload: &str, bytes: Bytes) -> Result<PublicationResult>;
    /// Cancels this upload and confirms that it retains no parts.
    async fn abort(&self, path: &Path, upload: &str) -> Result<()>;
    /// Resolves an exact attempt's completed version after the caller drains its upload.
    /// `None` confirms absence. An indeterminate outcome returns an error.
    async fn completed_version(&self, _path: &Path, _attempt: uuid::Uuid) -> Result<Option<String>> {
        Err(Error::Closed("The publication provider does not identify completed attempts".into()))
    }
}

/// Confirms physical settlement of a permanently closed allocation in this provider storage.
#[async_trait]
pub trait ExactAllocationDeletion: Send + Sync {
    /// The path is encoded for the provider and scoped to the store's configured prefix.
    /// Return an error if any retained version can still be read or the outcome is uncertain.
    async fn erase(&self, key: &ObjectKey, path: &Path) -> Result<Settled>;
}

/// Provider inventory used to settle exactly the Classic publication selected by a grant.
#[async_trait]
pub trait ClassicVersionRetirement: Send + Sync {
    async fn available(&self, key: &ObjectKey, version: &PhysicalObjectVersion) -> Result<bool>;
    async fn erase(&self, key: &ObjectKey, version: &PhysicalObjectVersion) -> Result<()>;
    async fn require_never_versioned(&self, key: &ObjectKey) -> Result<()>;
    async fn settle_staging_upload(&self, upload: uuid::Uuid, version: Option<&str>) -> Result<()>;
}

#[derive(Clone)]
pub struct RemoteStore {
    objects: Arc<RemoteObjects>,
    io: Arc<IoRegion>,
    cell: bool,
    version_namespace: Option<Arc<S3ObjectNamespace>>,
    terminal_allocation: Option<uuid::Uuid>,
    catalog: Option<Arc<catalog::CatalogLedger>>,
    classic_versions: Option<Arc<dyn ClassicVersionRetirement>>,
    allocation_deletion: Option<Arc<dyn ExactAllocationDeletion>>,
}

impl RemoteStore {
    /// Opens an independent I/O region; the owner calls `close_and_wait` before runtime shutdown.
    /// The prefix scopes keys to one configured database partition and storage generation.
    pub fn new(client: Arc<dyn ProviderStore>, prefix: Option<ObjectKey>) -> Self {
        Self::new_in(client, prefix, IoRegion::new())
    }

    /// Uses the owner's I/O region, which must be closed and joined after all store consumers finish.
    /// Every admitted operation remains owned through caller cancellation, including publication cleanup.
    pub fn new_in(
        client: Arc<dyn ProviderStore>,
        prefix: Option<ObjectKey>,
        io: Arc<IoRegion>,
    ) -> Self {
        Self {
            objects: Arc::new(RemoteObjects {
                client,
                path_prefix: prefix.map_or_else(String::new, |prefix| format!("{prefix}/")),
                registers: None,
                uploads: None,
                hide_tombstones: false,
                ledger_listing: None,
            }),
            io,
            cell: false,
            version_namespace: None,
            terminal_allocation: None,
            catalog: None,
            classic_versions: None,
            allocation_deletion: None,
        }
    }

    /// S3 register prefixes are literal prefixes. A configured slash is kept as part of the prefix.
    pub fn new_registers(
        client: Arc<dyn ProviderStore>, listing: Arc<dyn PaginatedListStore>, path_prefix: String,
        tagged_delete: Arc<dyn TaggedDelete>,
    ) -> Self {
        let mut store = Self::new(client, None);
        let objects = Arc::make_mut(&mut store.objects);
        objects.path_prefix = path_prefix;
        objects.registers = Some(RegisterProtocol { listing, delete: tagged_delete });
        store
    }

    pub fn new_classic_s3(client: Arc<dyn ProviderStore>, prefix: ObjectKey, io: Arc<IoRegion>) -> Self {
        Self::new_in(client, Some(prefix), io)
    }

    /// Cell storage publishes a final object with one conditional provider
    /// write for untracked cell operations.
    pub fn new_single_put(
        client: Arc<dyn ProviderStore>,
        prefix: ObjectKey,
        io: Arc<IoRegion>,
    ) -> Self {
        Self {
            objects: Arc::new(RemoteObjects {
                client,
                path_prefix: format!("{prefix}/"),
                registers: None,
                uploads: None,
                hide_tombstones: true,
                ledger_listing: None,
            }),
            io,
            cell: true,
            version_namespace: None,
            terminal_allocation: None,
            catalog: None,
            classic_versions: None,
            allocation_deletion: None,
        }
    }

    /// Opens a cell store with abortable, logged publication.
    pub fn new_managed(
        client: Arc<dyn ProviderStore>,
        prefix: ObjectKey,
        io: Arc<IoRegion>,
        uploads: Arc<dyn PublicationUploads>,
    ) -> Self {
        let objects = Arc::new(RemoteObjects {
            client,
            path_prefix: format!("{prefix}/"),
            registers: None,
            uploads: Some(uploads),
            hide_tombstones: true,
            ledger_listing: None,
        });
        Self { objects, io, cell: true, version_namespace: None, terminal_allocation: None, catalog: None, classic_versions: None, allocation_deletion: None }
    }

    pub fn with_catalog_ledger(mut self) -> Result<Self> {
        let key = ObjectKey::new("catalog-ledger")?;
        let path = self.objects.path_for(&format!(".tmp/{key}"))?;
        self.catalog = Some(catalog::CatalogLedger::new(Arc::clone(&self.objects.client), key, path));
        Ok(self)
    }

    pub fn reclamation_ledger(&self) -> rtdb_types::Result<crate::storage::ledger::Ledger> {
        let key = LEDGER_KEY;
        let path = self.objects.path_for(&format!(".tmp/{key}"))?;
        let exchange = ledger_exchange::ObjectLedgerExchange::new(self.objects.client.clone(), path, ObjectKey::new(key)?);
        Ok(Ledger::remote(Arc::new(exchange), self.io.clone()))
    }

    /// Supplies server-side offset pagination for the same provider allocation.
    pub fn with_ledger_listing(mut self, listing: Arc<dyn PaginatedListStore>) -> Self {
        Arc::make_mut(&mut self.objects).ledger_listing = Some(listing);
        self
    }

    /// Enables version observations for a store backed by the specified S3 namespace.
    pub fn with_s3_versioning(mut self, namespace: S3ObjectNamespace) -> Self {
        self.version_namespace = Some(Arc::new(namespace));
        self
    }

    pub fn with_classic_versions(mut self, inventory: Arc<dyn ClassicVersionRetirement>) -> Self {
        self.classic_versions = Some(inventory);
        self
    }

    /// The deletion provider must use the same physical namespace as this store.
    pub fn with_exact_allocation_deletion(
        mut self,
        provider: Arc<dyn ExactAllocationDeletion>,
    ) -> Self {
        self.allocation_deletion = Some(provider);
        self
    }

    pub fn s3_namespace(&self) -> Option<&S3ObjectNamespace> { self.version_namespace.as_deref() }

    pub fn s3_object_key(&self, key: &ObjectKey) -> Option<String> {
        self.s3_namespace()?;
        Some(self.objects.path(key).ok()?.to_string())
    }

    pub fn with_terminal_allocation(mut self, allocation: uuid::Uuid) -> Self {
        self.terminal_allocation = Some(allocation);
        self
    }

    /// Rejects new requests and waits for admitted operations, including requests whose callers were cancelled.
    /// This closes the complete shared region when the store was opened with `new_in`.
    pub async fn close_and_wait(&self) { self.io.close_and_wait().await; }

    /// Copies between explicit roots backed by the same provider client.
    /// Distinct client instances are rejected before I/O, even when they name the same bucket.
    /// The provider must support conditional copy; existing destinations are accepted only when their bytes match.
    /// Missing sources return MissingObject, different destination bytes return ConflictingObject, and a closed region returns Closed.
    /// Provider authorization failures return PermissionDenied; a panicking provider task returns Task.
    /// Incompatible clients, unsupported copy operations and provider failures return Remote; a failed request may have published the destination.
    /// Both regions retain admitted work until provider completion, even if the caller cancels.
    pub async fn copy_to(&self, source: &ObjectKey, destination: &RemoteStore, key: &ObjectKey) -> Result<()> {
        if !Arc::ptr_eq(&self.objects.client, &destination.objects.client) {
            return Err(Error::Remote { key: key.to_string(), message: "object copy requires a shared provider client".into() });
        }
        let admission = self.io.admit_read(self.objects.clone(), source.clone())?
            .and(destination.io.admit()?);
        let (objects, destination_objects, source, key) = (Arc::clone(&self.objects), Arc::clone(&destination.objects), source.clone(), key.clone());
        if destination.cell {
            let io = destination.io.clone();
            return IoRegion::run_async_admitted(admission, async move {
                let bytes = objects.get(&source).await?;
                destination_objects.put(&key, bytes, Some(&io)).await.map(drop)
            }).await;
        }
        IoRegion::run_async_admitted(admission, async move { objects.copy_to(&source, &destination_objects, &key).await }).await
    }

    async fn read_published_scan_range(
        &self, key: &ObjectKey, version: Option<&str>, length: u64, range: Range<u64>, reservation: ReadReservation,
    ) -> Result<RetainedBytes> {
        reservation.check_range(&range)?;
        if range.end > length {
            return Err(Error::InvalidRange { key: key.to_string(), start: range.start, end: range.end, length });
        }
        if range.is_empty() { return reservation.finish(Bytes::new()); }
        self.io.read_async_sized(reservation.length() as u64, self.objects.clone(), (key.clone(), range, version.map(str::to_owned)), move |objects, (key, range, version)| async move {
            let response = objects.published_scan_response(&key, version, length, range).await?;
            let mismatch = || Error::Remote { key: key.to_string(), message: "provider returned a different published object range".into() };
            let bytes = collect_exact_body(response, &key, reservation.length(), mismatch).await?;
            reservation.finish(bytes)
        }).await
    }

    async fn put_conditional(&self, key: &ObjectKey, bytes: Bytes, condition: Condition) -> Result<PutOutcome> {
        if self.cell && condition != Condition::AbsentOrIdentical {
            return Err(Error::Closed("Cell storage requires its publication log".into()));
        }
        let (objects, key) = (Arc::clone(&self.objects), key.clone());
        let io = self.io.clone();
        let cell = self.cell;
        let namespace = self.version_namespace.clone();
        let terminal_allocation = self.terminal_allocation;
        self.io.run_async_sized(bytes.len() as u64, async move {
            let result = match condition {
                Condition::AbsentOrIdentical => objects.put(&key, bytes, cell.then_some(io.as_ref())).await,
                Condition::Absent => objects.create(&key, bytes).await,
                Condition::Matches(tag) => objects.put_mode(&key, bytes, PutMode::Update(UpdateVersion {
                    e_tag: tag.entity_tag().map(str::to_owned), version: tag.generation().map(str::to_owned),
                })).await,
            };
            let published = match result {
                Ok(published) => published,
                Err(Error::ConflictingObject(_)) => return Ok(PutOutcome::Conflict),
                Err(error) => return Err(error),
            };
            let tag = publication_tag(&key, &objects.path(&key)?, published, namespace.as_deref(), terminal_allocation)?;
            Ok(PutOutcome::Applied(tag))
        }).await
    }

    async fn read_tagged_current(&self, key: &ObjectKey, known: Option<&Tag>) -> Result<TaggedRead> {
        let known = known.cloned();
        let namespace = self.version_namespace.clone();
        let terminal_allocation = self.terminal_allocation;
        self.io.read_async(self.objects.clone(), key.clone(), move |objects, key| async move {
            let if_none_match = known.as_ref()
                .filter(|tag| objects.registers.is_some() || tag.generation().is_none())
                .and_then(Tag::entity_tag).map(str::to_owned);
            let options = GetOptions { if_none_match, ..Default::default() };
            let response = match objects.get_tagged_response(&key, options).await? {
                TaggedResponse::Missing => return Ok(TaggedRead::Missing),
                TaggedResponse::Unchanged => return Ok(TaggedRead::Unchanged),
                TaggedResponse::Current(response) => response,
            };
            let published = ProviderPublication { etag: response.meta.e_tag.clone(), version: response.meta.version.clone() };
            let tag = publication_tag(&key, &objects.path(&key)?, published, namespace.as_deref(), terminal_allocation)?;
            if known.as_ref() == Some(&tag) { return Ok(TaggedRead::Unchanged); }
            let bytes = response.bytes().await.map_err(|error| provider_error(&key, error))?;
            Ok(TaggedRead::Changed(bytes, tag))
        }).await
    }
}

#[async_trait]
impl crate::storage::provider_publication::ProviderPublication for RemoteStore {
    fn s3_publication_address(&self, key: &ObjectKey) -> Option<(S3ObjectNamespace, String)> {
        Some((self.s3_namespace()?.clone(), self.objects.path(key).ok()?.to_string()))
    }
    async fn retirement_version(&self, key: &ObjectKey) -> Result<Option<PhysicalObjectVersion>> {
        let Some(namespace) = self.version_namespace.clone() else { return Ok(None); };
        self.io.read_async(self.objects.clone(), key.clone(), move |objects, key| async move {
            let path = objects.path(&key)?;
            let metadata = match objects.metadata(&key).await {
                Ok(metadata) => metadata,
                Err(Error::MissingObject(_)) => return Ok(None),
                Err(error) => return Err(error),
            };
            Ok(physical_version(Some(namespace.as_ref()), &path, metadata.version))
        }).await
    }
    async fn retirement_publication(&self, key: &ObjectKey) -> Result<Option<PhysicalObjectPublication>> {
        let Some(allocation) = self.terminal_allocation else {
            return Ok(self.retirement_version(key).await?.map(PhysicalObjectPublication::Version));
        };
        let Some(namespace) = self.version_namespace.clone() else { return Ok(None); };
        self.io.read_async(self.objects.clone(), key.clone(), move |objects, key| async move {
            let metadata = match objects.metadata(&key).await {
                Ok(metadata) => metadata,
                Err(Error::MissingObject(_)) => return Ok(None),
                Err(error) => return Err(error),
            };
            Ok(observed_terminal(&namespace, &objects.path(&key)?, allocation, metadata.version.as_deref(), metadata.e_tag))
        }).await
    }
}

impl RemoteStore {
    async fn provider_whole(&self, key: &ObjectKey) -> Result<Bytes> {
        self.io.read_async(self.objects.clone(), key.clone(), move |objects, key| async move { objects.get(&key).await }).await
    }
    async fn observe_exact(&self, key: &ObjectKey, length: usize) -> Result<ObjectObservation<Bytes>> {
        let namespace = self.version_namespace.clone();
        self.io.read_async_sized(length as u64, self.objects.clone(), (key.clone(), length), move |objects, (key, length)| async move { objects.observe_exact(&key, length, namespace.as_deref()).await }).await
    }
    async fn provider_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<Bytes> {
        let bytes = range.end.saturating_sub(range.start);
        self.io.read_async_sized(bytes, self.objects.clone(), (key.clone(), range), |objects, (key, range)| async move { objects.get_range(&key, range).await }).await
    }
    async fn observe_provider_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<ObjectObservation<Bytes>> {
        let Some(namespace) = self.version_namespace.clone() else {
            return Ok(ObjectObservation { value: self.provider_range(key, range).await?, version: None });
        };
        if range.start >= range.end {
            let observed = self.observe_head(key).await?;
            if range.start == range.end && range.end <= observed.value.size {
                return Ok(ObjectObservation { value: Bytes::new(), version: observed.version });
            }
            return Err(Error::InvalidRange { key: key.to_string(), start: range.start, end: range.end, length: observed.value.size });
        }
        let bytes = range.end - range.start;
        self.io.read_async_sized(bytes, self.objects.clone(), (key.clone(), range), move |objects, (key, range)| async move {
            let path = objects.path(&key)?;
            let length = usize::try_from(range.end - range.start)
                .map_err(|_| Error::Task("The reserved provider range exceeds addressable memory".into()))?;
            let mut check_tombstone = false;
            let response = async {
                let response = objects.read(&key, GetOptions::new().with_range(Some(range.clone()))).await
                    .inspect_err(|error| check_tombstone = objects.hide_tombstones && !matches!(error, Error::MissingObject(_)))?;
                if response.range != range || response.meta.size < range.end {
                    return Err(Error::InvalidRange { key: key.to_string(), start: range.start, end: range.end, length: response.meta.size });
                }
                let version = physical_version(Some(&namespace), &path, response.meta.version.clone());
                let value = collect_exact_body(response, &key, length, || Error::Remote {
                    key: key.to_string(), message: "provider returned a different byte range length".into(),
                }).await?;
                Ok(ObjectObservation { value, version })
            }.await;
            if check_tombstone && matches!(objects.metadata(&key).await, Err(Error::MissingObject(_))) {
                return Err(Error::MissingObject(key.to_string()));
            }
            response
        }).await
    }
}

#[async_trait]
impl rtdb_store::ObjectStore for RemoteStore {

    async fn head(&self, key: &ObjectKey) -> Result<StoredObject> {
        self.io.read_async(self.objects.clone(), key.clone(), move |objects, key| async move { objects.head(&key).await }).await
    }
    async fn observe_head(&self, key: &ObjectKey) -> Result<ObjectObservation<StoredObject>> {
        let namespace = self.version_namespace.clone();
        self.io.read_async(self.objects.clone(), key.clone(), move |objects, key| async move {
            let path = objects.path(&key)?;
            let metadata = objects.metadata(&key).await?;
            Ok(ObjectObservation {
                version: physical_version(namespace.as_deref(), &path, metadata.version),
                value: StoredObject { key, size: metadata.size },
            })
        }).await
    }
    /// A provider has no cache to bypass, and the catalog digest is checked by the sealing layer above, which holds
    /// the read tiers: every whole read is one provider read.
    async fn read_object(&self, key: &ObjectKey, read: ObjectRead<'_>) -> Result<Bytes> {
        match read {
            ObjectRead::Whole | ObjectRead::Sealed(_) | ObjectRead::Fresh => self.provider_whole(key).await,
            ObjectRead::Expecting(sha256) => rtdb_store::read_expecting(self, key, sha256).await,
            ObjectRead::FreshExact(length) => Ok(self.observe_exact(key, length).await?.value),
            ObjectRead::Range(range) => self.provider_range(key, range).await,
        }
    }
    async fn observe_object(&self, key: &ObjectKey, read: ObservedRead) -> Result<ObjectObservation<Bytes>> {
        match read {
            ObservedRead::Exact(length) => self.observe_exact(key, length).await,
            ObservedRead::Range(range) => self.observe_provider_range(key, range).await,
        }
    }
    async fn get_tail(&self, key: &ObjectKey, length: u64) -> Result<(u64, Bytes)> {
        self.io.read_async_sized(length, self.objects.clone(), (key.clone(), length), |objects, (key, length)| async move { objects.get_tail(&key, length).await }).await
    }
    async fn get_tagged(&self, key: &ObjectKey) -> Result<Option<(Bytes, Tag)>> {
        Ok(match self.read_tagged_current(key, None).await? {
            TaggedRead::Missing => None,
            TaggedRead::Changed(bytes, tag) => Some((bytes, tag)),
            TaggedRead::Unchanged => unreachable!("an unconditional read cannot be unchanged"),
        })
    }

    async fn read_tagged(&self, key: &ObjectKey, known: &Tag) -> Result<TaggedRead> {
        self.read_tagged_current(key, Some(known)).await
    }

    async fn put_if(&self, key: &ObjectKey, bytes: Bytes, condition: Condition) -> Result<PutOutcome> {
        self.put_conditional(key, bytes, condition).await
    }
    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<bool> {
        let delete = self.objects.registers.as_ref().map(|registers| registers.delete.clone())
            .ok_or_else(|| Error::Closed("The store does not support conditional deletion".into()))?;
        let (path, tag) = (self.objects.path(key)?, tag.clone());
        self.io.run_async(async move { delete.delete_tagged(&path, &tag).await }).await
    }

    async fn put_file(&self, key: &ObjectKey, source: &std::path::Path) -> Result<()> {
        self.put_file_with_publication(key, source).await.map(drop)
    }
    async fn put_file_with_publication(&self, key: &ObjectKey, source: &std::path::Path) -> Result<Option<PhysicalObjectPublication>> {
        if self.cell {
            return Err(Error::Remote { key: key.to_string(), message: "Cell writes must supply the final sealed bytes".into() });
        }
        let admission = self.io.admit_scheduled(0).await?;
        let input = std::fs::File::open(source).map_err(|error| Error::io(source, error))?;
        let (objects, key, source, namespace) = (Arc::clone(&self.objects), key.clone(), source.to_owned(), self.version_namespace.clone());
        let inventory = self.classic_versions.clone();
        IoRegion::run_async_admitted(admission, async move {
            let publication = objects.put_opened_file(
                &key, tokio::fs::File::from_std(input), &source, inventory.as_deref(), namespace.is_some(),
            ).await?;
            Ok(physical_version(namespace.as_deref(), &objects.path(&key)?, publication.and_then(|object| object.version))
                .map(PhysicalObjectPublication::Version))
        }).await
    }
    async fn copy(&self, source: &ObjectKey, destination: &ObjectKey) -> Result<()> { self.copy_to(source, self, destination).await }
    async fn list(&self, directory: Option<&ObjectKey>) -> Result<Vec<StoredObject>> {
        self.io.read_async(self.objects.clone(), directory.cloned(), |objects, directory| async move { objects.list(directory.as_ref()).await }).await
    }
    async fn list_page(&self, directory: &ObjectKey, after: Option<&ObjectKey>, limit: usize) -> Result<Vec<StoredObject>> {
        if self.objects.registers.is_none() && (!self.cell || self.version_namespace.is_none()) {
            return Ok(self.list(Some(directory)).await?.into_iter()
                .filter(|object| after.is_none_or(|after| &object.key > after)).take(limit).collect());
        }
        let args = (directory.clone(), after.cloned());
        self.io.read_async(self.objects.clone(), args, move |objects, (directory, after)| async move {
            objects.list_bounded(Some(&directory), after.as_ref(), limit).await
        }).await
    }

    async fn delete(&self, key: &ObjectKey) -> Result<()> {
        if self.cell {
            return Err(Error::Remote { key: key.to_string(), message: "Cell storage requires provider retirement authority".into() });
        }
        let (objects, key) = (Arc::clone(&self.objects), key.clone());
        self.io.run_async(async move { objects.delete(&key).await }).await
    }
}

#[async_trait]
impl ObjectStore for RemoteStore {
    fn search_staging(&self) -> Option<&dyn crate::storage::search_staging::SearchStaging> { Some(self) }
    fn provider_publication(&self) -> Option<&dyn crate::storage::provider_publication::ProviderPublication> { Some(self) }
    fn catalog_authority(&self) -> Option<&dyn crate::storage::catalog_authority::CatalogAuthority> { Some(self) }
    fn reserved_reads(&self) -> &dyn ReservedReads { self }
    fn into_reserved_reads(self: std::sync::Arc<Self>) -> std::sync::Arc<dyn ReservedReads> { self }
    fn retirement(&self) -> Option<&dyn crate::storage::retirement::Retirement> { Some(self) }

    fn has_provider_admission(&self) -> bool { self.io.has_provider_admission() }

    async fn latest_ledger_revision(&self, base: &ObjectKey) -> Result<Option<u64>> {
        self.io
            .read_async(
                self.objects.clone(),
                base.clone(),
                |objects, base| async move { objects.latest_ledger_revision(&base).await },
            )
            .await
    }
    async fn put_unit(&self, name: &crate::UnitName, _form: rtdb_columnar::page_layout::ObjectForm, bytes: Bytes) -> rtdb_types::store::Result<crate::storage::StoredUnit> { crate::storage::raw_unit::put(self, name, bytes).await }
    async fn put_unit_file(&self, name: &crate::UnitName, _form: rtdb_columnar::page_layout::ObjectForm, source: &std::path::Path) -> rtdb_types::store::Result<crate::storage::StoredUnit> { crate::storage::raw_unit::put_file(self, name, source).await }
}

impl crate::storage::search_staging::SearchStaging for RemoteStore {
    fn requires_search_publication(&self) -> bool { self.catalog.is_some() && self.classic_versions.is_some() }
}

#[async_trait::async_trait]
impl crate::storage::catalog_authority::CatalogAuthority for RemoteStore {
    fn defers_trie_releases(&self) -> bool { self.catalog.is_some() }
    async fn advance_catalog_floor(&self, cut: rtdb_types::CatalogCut) -> rtdb_types::Result<bool> {
        let Some(ledger) = self.catalog.clone() else { return Ok(true); };
        self.io.run_async(async move { Ok(ledger.advance(cut).await) }).await?
    }
}

#[async_trait::async_trait]
impl ReservedReads for RemoteStore {
    fn permits_shared_read_cache(&self) -> bool { true }
    async fn get_reserved_range(&self, key: &ObjectKey, range: Range<u64>, reservation: ReadReservation) -> Result<RetainedBytes> {
        reservation.check_range(&range)?;
        let bytes = range.end - range.start;
        self.io.read_async_sized(bytes, self.objects.clone(), (key.clone(), range), move |objects, (key, range)| async move { reservation.finish(objects.get_range(&key, range).await?) }).await
    }
    async fn get_reserved_versioned_scan_range(
        &self, key: &ObjectKey, version: &PhysicalObjectVersion, length: u64, range: Range<u64>,
        reservation: ReadReservation,
    ) -> Result<RetainedBytes> {
        if !self.s3_publication_address(key).is_some_and(|(namespace, key)| namespace == version.namespace && key == version.key) {
            return Err(Error::Remote { key: key.to_string(), message: "published object address differs from the store".into() });
        }
        self.read_published_scan_range(key, Some(&version.version), length, range, reservation).await
    }
    async fn get_reserved_scan_range_with_length(
        &self, key: &ObjectKey, length: u64, range: Range<u64>, reservation: ReadReservation,
    ) -> Result<RetainedBytes> {
        self.read_published_scan_range(key, None, length, range, reservation).await
    }
    async fn get_reserved_scan_chunks(&self, fetch: ScanFetch, mut publish: ScanSink) -> Result<()> {
        fetch.validate()?;
        let ScanFetch { key, length, version, range, ends, reservation } = fetch;
        if let Some(version) = &version
            && !self.s3_publication_address(&key).is_some_and(|(namespace, path)| {
                namespace == version.namespace && path == version.key
            })
        {
            return Err(Error::Remote { key: key.to_string(), message: "published object address differs from the store".into() });
        }
        if range.is_empty() { return Ok(()); }
        let version = version.map(|version| version.version);
        let bytes = range.end - range.start;
        self.io.read_async_sized(bytes, self.objects.clone(), (key, range, version), move |objects, (key, range, version)| async move {
            let response = objects.published_scan_response(&key, version, length, range.clone()).await?;
            let mut body = response.into_stream();
            let mismatch = || Error::Remote { key: key.to_string(), message: "provider returned a different scan body length".into() };
            let mut ends = ends.into_iter();
            let mut start = range.start;
            let mut end = ends.next().expect("validated nonempty inventory");
            let mut frame = Vec::with_capacity((end - start) as usize);
            while let Some(chunk) = body.try_next().await.map_err(|error| provider_error(&key, error))? {
                let mut chunk = chunk.as_ref();
                let received = start + frame.len() as u64;
                if chunk.len() as u64 > range.end - received { return Err(mismatch()); }
                while !chunk.is_empty() {
                    let remaining = (end - start) as usize - frame.len();
                    let length = remaining.min(chunk.len());
                    frame.extend_from_slice(&chunk[..length]);
                    chunk = &chunk[length..];
                    if frame.len() as u64 == end - start && end < range.end {
                        let bytes = reservation.retain_part(Bytes::from(frame))?;
                        publish(start..end, bytes)?;
                        start = end;
                        end = ends.next().expect("validated scan boundaries");
                        frame = Vec::with_capacity((end - start) as usize);
                    }
                }
            }
            if end != range.end || frame.len() as u64 != end - start { return Err(mismatch()); }
            publish(start..end, reservation.retain_part(Bytes::from(frame))?)
        }).await
    }
}

#[async_trait]
impl crate::storage::retirement::Retirement for RemoteStore {
    fn ledger(&self) -> rtdb_types::Result<Ledger> {
        self.reclamation_ledger()
    }

    async fn delete_versions(&self, key: &ObjectKey, observer: crate::storage::retirement::DeletionObserver) -> Result<Settled> {
        if self.cell {
            return Err(Error::Closed("Cell storage requires provider retirement authority".into()));
        }
        let path = self.objects.path(key)?;
        let key = key.clone();
        let provider = self.allocation_deletion.clone().ok_or_else(|| {
            Error::Closed("The remote store has no exact allocation deletion provider".into())
        })?;
        self.io
            .run_async(async move {
                let outcome = provider.erase(&key, &path).await?;
                observer(outcome);
                Ok(outcome)
            })
            .await
    }
}

#[derive(Clone)]
struct RemoteObjects {
    client: Arc<dyn ProviderStore>,
    path_prefix: String,
    registers: Option<RegisterProtocol>,
    uploads: Option<Arc<dyn PublicationUploads>>,
    hide_tombstones: bool,
    ledger_listing: Option<Arc<dyn PaginatedListStore>>,
}

#[derive(Clone)]
struct RegisterProtocol {
    listing: Arc<dyn PaginatedListStore>,
    delete: Arc<dyn TaggedDelete>,
}

impl RemoteObjects {
    async fn latest_ledger_revision(&self, base: &ObjectKey) -> Result<Option<u64>> {
        let directory = self.path(base)?;
        let Some(listing) = &self.ledger_listing else {
            let mut revisions = self.client.list(Some(&directory));
            let mut latest = None;
            while let Some(object) = revisions
                .try_next()
                .await
                .map_err(|error| provider_error(base, error))?
            {
                latest = latest.max(StoreLedgerRevision::parse(
                    directory.as_ref(),
                    object.location.as_ref(),
                ));
            }
            return Ok(latest);
        };
        let Some(mut latest) =
            Self::ledger_revision_after(listing.as_ref(), base, &directory, 0).await?
        else {
            return Ok(None);
        };

        // Seek ahead by increasing distances, then narrow the first empty range.
        let mut step = 1u64;
        let mut bound = loop {
            if latest == u64::MAX {
                return Ok(Some(latest));
            }
            let candidate = latest.saturating_add(step);
            let Some(revision) =
                Self::ledger_revision_after(listing.as_ref(), base, &directory, candidate - 1)
                    .await?
            else {
                break candidate;
            };
            latest = revision;
            step = step.saturating_mul(2);
        };
        while bound - latest > 1 {
            let candidate = latest + (bound - latest) / 2;
            match Self::ledger_revision_after(listing.as_ref(), base, &directory, candidate - 1)
                .await?
            {
                Some(revision) if revision >= bound => return Ok(Some(revision)),
                Some(revision) => latest = revision,
                None => bound = candidate,
            }
        }
        Ok(Some(latest))
    }

    async fn ledger_revision_after(
        listing: &dyn PaginatedListStore,
        base: &ObjectKey,
        directory: &Path,
        after: u64,
    ) -> Result<Option<u64>> {
        let prefix = format!("{directory}/");
        let invalid = || Error::Remote {
            key: base.to_string(),
            message: "The provider returned an invalid ledger revision".into(),
        };
        let page = listing
            .list_paginated(
                Some(&prefix),
                PaginatedListOptions {
                    offset: Some(format!("{prefix}{after:016x}")),
                    max_keys: Some(1),
                    ..Default::default()
                },
            )
            .await
            .map_err(|error| provider_error(base, error))?;
        match page.result.objects.as_slice() {
            [object] => StoreLedgerRevision::parse(directory.as_ref(), object.location.as_ref())
                .filter(|&revision| revision > after)
                .map(Some)
                .ok_or_else(invalid),
            [] if page.page_token.is_none() => Ok(None),
            _ => Err(invalid()),
        }
    }

    async fn published_scan_response(&self, key: &ObjectKey, version: Option<String>, length: u64, range: Range<u64>) -> Result<GetResult> {
        let options = GetOptions::new().with_range(Some(range.clone())).with_version(version.clone());
        let response = match self.read(key, options).await {
            Err(Error::PermissionDenied { .. }) if version.is_some() => {
                self.read(key, GetOptions::new().with_range(Some(range.clone()))).await?
            }
            response => response?,
        };
        if response.range != range || response.meta.size != length
            || version.as_ref().is_some_and(|version| response.meta.version.as_ref() != Some(version))
        {
            return Err(Error::Remote { key: key.to_string(), message: "provider returned a different published object range".into() });
        }
        Ok(response)
    }

    async fn copy_to(&self, source: &ObjectKey, destination: &RemoteObjects, key: &ObjectKey) -> Result<()> {
        match self.client.copy_if_not_exists(&self.path(source)?, &destination.path(key)?).await {
            Ok(()) => Ok(()),
            Err(object_store::Error::AlreadyExists { .. } | object_store::Error::Precondition { .. }) => {
                let length = self.head(source).await?.size;
                if destination.head(key).await?.size != length { return Err(Error::ConflictingObject(key.to_string())); }
                let mut offset = 0;
                while offset < length {
                    let end = offset.saturating_add(1024 * 1024).min(length);
                    let source_bytes = self.get_range(source, offset..end).await?;
                    let destination_bytes = destination.get_range(key, offset..end).await?;
                    if source_bytes != destination_bytes { return Err(Error::ConflictingObject(key.to_string())); }
                    offset = end;
                }
                Ok(())
            }
            Err(error @ object_store::Error::NotFound { .. }) => Err(provider_error(source, error)),
            Err(error) => Err(provider_error(key, error)),
        }
    }

    fn path(&self, key: &ObjectKey) -> Result<Path> {
        self.path_for(key.as_str())
    }

    fn path_for(&self, relative: &str) -> Result<Path> {
        provider_path(&format!("{}{relative}", self.path_prefix))
    }

    async fn compare_file(&self, key: &ObjectKey, file: &mut tokio::fs::File, source: &std::path::Path,
        length: u64) -> Result<ProviderPublication> {
        let conflict = || Error::ConflictingObject(key.to_string());
        let object = self.read(key, GetOptions::default()).await?;
        if object.meta.size != length || object.range != (0..length) { return Err(conflict()); }
        let publication = ProviderPublication { version: object.meta.version.clone(), etag: object.meta.e_tag.clone() };
        file.rewind().await.map_err(|error| Error::io(source, error))?;
        let mut stream = object.into_stream();
        let mut remaining = length;
        let mut buffer = vec![0; length.clamp(1, 1024 * 1024) as usize];
        while let Some(bytes) = stream.try_next().await.map_err(|error| provider_error(key, error))? {
            if bytes.len() as u64 > remaining { return Err(conflict()); }
            for chunk in bytes.chunks(buffer.len()) {
                file.read_exact(&mut buffer[..chunk.len()]).await.map_err(|error| Error::io(source, error))?;
                if chunk != &buffer[..chunk.len()] { return Err(conflict()); }
            }
            remaining -= bytes.len() as u64;
        }
        if remaining != 0 { return Err(conflict()); }
        Ok(publication)
    }
}

fn observed_terminal(namespace: &S3ObjectNamespace, path: &Path, allocation: uuid::Uuid,
    version: Option<&str>, etag: Option<String>) -> Option<PhysicalObjectPublication> {
    if version.is_some_and(|version| version != "null") { return None; }
    let etag = etag.filter(|etag| strong_entity_tag(etag))?;
    Some(PhysicalObjectPublication::Terminal(TerminalObjectPublication {
        namespace: namespace.clone(), key: path.to_string(), allocation, etag,
    }))
}

fn physical_version(namespace: Option<&S3ObjectNamespace>, path: &Path, version: Option<String>) -> Option<PhysicalObjectVersion> {
    let namespace = namespace?;
    let version = version.filter(|version| valid_object_version(version.as_bytes()))?;
    Some(PhysicalObjectVersion { namespace: namespace.clone(), key: path.to_string(), version })
}

fn publication_attribute() -> Attribute { Attribute::Metadata("rtdb-publication".into()) }

struct ProviderPublication {
    version: Option<String>,
    etag: Option<String>,
}

fn publication_tag(
    key: &ObjectKey, path: &Path, published: ProviderPublication, namespace: Option<&S3ObjectNamespace>,
    terminal_allocation: Option<uuid::Uuid>,
) -> Result<Tag> {
    let tag = Tag::provider(published.etag.clone(), published.version.clone()).ok_or_else(|| Error::Remote {
        key: key.to_string(), message: "The object provider returned neither an entity tag nor a generation".into(),
    })?;
    let publication = match (namespace, terminal_allocation) {
        (Some(namespace), Some(allocation)) => {
            if published.version.as_deref().is_some_and(|version| version != "null") {
                return Err(Error::Remote { key: key.to_string(), message: "A terminal publication returned a provider version".into() });
            }
            let etag = published.etag.filter(|etag| strong_entity_tag(etag)).ok_or_else(|| Error::Remote {
                key: key.to_string(), message: "A terminal publication requires a strong entity tag".into(),
            })?;
            Some(PhysicalObjectPublication::Terminal(TerminalObjectPublication {
                namespace: namespace.clone(), key: path.to_string(), allocation, etag,
            }))
        }
        (namespace, None) => physical_version(namespace, path, published.version).map(PhysicalObjectPublication::Version),
        (None, Some(_)) => unreachable!("a terminal allocation has an S3 namespace"),
    };
    Ok(tag.with_publication(publication))
}

pub(crate) fn provider_error(key: &ObjectKey, error: object_store::Error) -> Error {
    let mut cause = std::error::Error::source(&error);
    while let Some(source) = cause {
        if matches!(source.downcast_ref::<Error>(), Some(Error::IoLaneFull)) { return Error::IoLaneFull; }
        cause = source.source();
    }
    match error {
        object_store::Error::NotFound { .. } => Error::MissingObject(key.to_string()),
        error @ object_store::Error::PermissionDenied { .. } => Error::PermissionDenied { key: key.to_string(), message: error.to_string() },
        error => Error::Remote { key: key.to_string(), message: error.to_string() },
    }
}

/// Reject an oversized response before copying it into the reserved body buffer.
async fn collect_exact_body(object: GetResult, key: &ObjectKey, length: usize, wrong_size: impl Fn() -> Error) -> Result<Bytes> {
    let mut stream = object.into_stream();
    let first = stream.try_next().await.map_err(|error| provider_error(key, error))?.unwrap_or_default();
    if first.len() > length { return Err(wrong_size()); }
    if first.len() == length {
        while let Some(chunk) = stream.try_next().await.map_err(|error| provider_error(key, error))? {
            if !chunk.is_empty() { return Err(wrong_size()); }
        }
        return Ok(first);
    }
    let mut bytes = Vec::with_capacity(length);
    bytes.extend_from_slice(&first);
    drop(first);
    while let Some(chunk) = stream.try_next().await.map_err(|error| provider_error(key, error))? {
        if chunk.len() > length - bytes.len() { return Err(wrong_size()); }
        bytes.extend_from_slice(&chunk);
    }
    if bytes.len() != length { return Err(wrong_size()); }
    Ok(bytes.into())
}

enum TaggedResponse {
    Missing,
    Unchanged,
    Current(GetResult),
}

impl RemoteObjects {
    async fn get_tagged_response(&self, key: &ObjectKey, options: GetOptions) -> Result<TaggedResponse> {
        let path = self.path(key)?;
        match self.client.get_opts(&path, options).await {
            Ok(response) if self.is_tombstone(&response) => Ok(TaggedResponse::Missing),
            Ok(response) => Ok(TaggedResponse::Current(response)),
            Err(object_store::Error::NotFound { .. }) => Ok(TaggedResponse::Missing),
            Err(object_store::Error::NotModified { .. }) => Ok(TaggedResponse::Unchanged),
            Err(error @ object_store::Error::PermissionDenied { .. }) => {
                // A prefix-scoped S3 role can get 403 for a missing register.
                if let Some(registers) = &self.registers {
                    let options = PaginatedListOptions { max_keys: Some(1), ..Default::default() };
                    if registers.listing.list_paginated(Some(path.as_ref()), options).await.is_ok_and(|page| {
                        page.result.objects.first().is_none_or(|object| object.location != path)
                    }) {
                        return Ok(TaggedResponse::Missing);
                    }
                }
                Err(provider_error(key, error))
            }
            Err(error) => Err(provider_error(key, error)),
        }
    }

    async fn read(&self, key: &ObjectKey, options: GetOptions) -> Result<GetResult> {
        let response = self.client.get_opts(&self.path(key)?, options).await.map_err(|error| provider_error(key, error))?;
        if self.is_tombstone(&response) {
            return Err(Error::MissingObject(key.to_string()));
        }
        Ok(response)
    }

    fn is_tombstone(&self, response: &GetResult) -> bool {
        self.hide_tombstones && response.meta.size == 0
            && response.attributes.get(&Attribute::Metadata(S3_RETIREMENT_ATTRIBUTE.into()))
                .and_then(|value| uuid::Uuid::parse_str(value.as_ref()).ok()).is_some_and(|token| !token.is_nil())
    }

    async fn metadata(&self, key: &ObjectKey) -> Result<ObjectMeta> {
        if self.hide_tombstones {
            return Ok(self.read(key, GetOptions { head: true, ..GetOptions::default() }).await?.meta);
        }
        self.client.head(&self.path(key)?).await.map_err(|error| provider_error(key, error))
    }

    async fn head(&self, key: &ObjectKey) -> Result<StoredObject> {
        let metadata = self.metadata(key).await?;
        Ok(StoredObject { key: key.clone(), size: metadata.size })
    }

    async fn get(&self, key: &ObjectKey) -> Result<Bytes> {
        self.read(key, GetOptions::default()).await?.bytes().await.map_err(|error| provider_error(key, error))
    }

    async fn observe_exact(&self, key: &ObjectKey, length: usize, namespace: Option<&S3ObjectNamespace>) -> Result<ObjectObservation<Bytes>> {
        let path = self.path(key)?;
        let object = self.read(key, GetOptions::default()).await?;
        let wrong_size = || rtdb_store::wrong_size(key, length);
        if object.meta.size != length as u64 || object.range != (0..length as u64) {
            return Err(wrong_size());
        }
        let version = physical_version(namespace, &path, object.meta.version.clone());
        let value = collect_exact_body(object, key, length, wrong_size).await?;
        Ok(ObjectObservation { value, version })
    }

    async fn get_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<Bytes> {
        if range.start >= range.end {
            let length = self.head(key).await?.size;
            if range.start > range.end || range.end > length {
                return Err(Error::InvalidRange { key: key.to_string(), start: range.start, end: range.end, length });
            }
            return Ok(Bytes::new());
        }
        match self.read_range(key, range.clone()).await {
            Err(Error::MissingObject(missing)) => Err(Error::MissingObject(missing)),
            Err(error) => match self.head(key).await {
                Err(Error::MissingObject(missing)) => Err(Error::MissingObject(missing)),
                Ok(object) if range.end > object.size => {
                    Err(Error::InvalidRange { key: key.to_string(), start: range.start, end: range.end, length: object.size })
                }
                _ if matches!(error, Error::InvalidRange { .. }) => {
                    Err(Error::Remote { key: key.to_string(), message: "provider returned a different byte range".into() })
                }
                _ => Err(error),
            },
            bytes => bytes,
        }
    }

    /// One suffix request answers both the size and the tail; a provider that refuses it is asked for the size first.
    async fn get_tail(&self, key: &ObjectKey, length: u64) -> Result<(u64, Bytes)> {
        let suffix = if length == 0 { None } else {
            Some(async {
                let response = self.read(key, GetOptions::new().with_range(Some(object_store::GetRange::Suffix(length)))).await?;
                let size = response.meta.size;
                let expected = size.saturating_sub(length)..size;
                if response.range != expected {
                    return Err(Error::Remote { key: key.to_string(), message: "provider returned a different byte range".into() });
                }
                let bytes = collect_exact_body(response, key, (expected.end - expected.start) as usize, || Error::Remote {
                    key: key.to_string(), message: "provider returned an incomplete byte range".into(),
                }).await?;
                Ok((size, bytes))
            }.await)
        };
        match suffix {
            Some(Ok(tail)) => Ok(tail),
            Some(Err(Error::MissingObject(missing))) => Err(Error::MissingObject(missing)),
            _ => {
                let size = self.head(key).await?.size;
                Ok((size, self.get_range(key, size.saturating_sub(length)..size).await?))
            }
        }
    }

    async fn read_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<Bytes> {
        let response = self.read(key, GetOptions::new().with_range(Some(range.clone()))).await?;
        if response.range != range || response.meta.size < range.end {
            return Err(Error::InvalidRange { key: key.to_string(), start: range.start, end: range.end, length: response.meta.size });
        }
        let length = usize::try_from(range.end - range.start)
            .map_err(|_| Error::Task("The provider range exceeds addressable memory".into()))?;
        collect_exact_body(response, key, length, || Error::Remote {
            key: key.to_string(), message: "provider returned an incomplete byte range".into(),
        }).await
    }

    async fn put(
        &self,
        key: &ObjectKey,
        bytes: Bytes,
        authority: Option<&IoRegion>,
    ) -> Result<ProviderPublication> {
        if let Some(db_log) = authority.and_then(IoRegion::publication_log) {
            return self.put_logged(key, bytes, db_log).await;
        }
        match self.create(key, bytes.clone()).await {
            Err(Error::ConflictingObject(_)) => self.compare_existing(key, bytes).await,
            result => result,
        }
    }

    async fn create(&self, key: &ObjectKey, bytes: Bytes) -> Result<ProviderPublication> {
        self.put_mode(key, bytes, PutMode::Create).await
    }

    async fn put_mode(&self, key: &ObjectKey, bytes: Bytes, mode: PutMode) -> Result<ProviderPublication> {
        let update = matches!(&mode, PutMode::Update(_));
        let options = PutOptions { mode, ..Default::default() };
        match self.client.put_opts(&self.path(key)?, bytes.into(), options).await {
            Ok(written) => Ok(ProviderPublication { version: written.version, etag: written.e_tag }),
            Err(object_store::Error::AlreadyExists { .. } | object_store::Error::Precondition { .. }) => {
                Err(Error::ConflictingObject(key.to_string()))
            }
            Err(object_store::Error::NotFound { .. }) if update => Err(Error::ConflictingObject(key.to_string())),
            Err(error) => Err(provider_error(key, error)),
        }
    }

    async fn put_logged(&self, key: &ObjectKey, bytes: Bytes, db_log: &dyn PublicationLog) -> Result<ProviderPublication> {
        let uploads = self.uploads.as_ref().ok_or_else(|| Error::Remote {
            key: key.to_string(), message: "The cell store has no abortable publication capability".into(),
        })?;
        let unit = db_log.unit_attempt(key, &bytes).await?;
        let attempt = unit.unwrap_or_else(uuid::Uuid::new_v4);
        let path = self.path(key)?;
        if let Some(unit) = unit
            && let Some(chosen) = db_log.active_unit_upload(key, unit).await?
        {
            return match self.publication_confirmed(key, unit).await? {
                PublicationResult::Published { version, etag } => {
                    db_log.unit_outcome(key, unit, &chosen, true).await?;
                    Ok(ProviderPublication { version, etag })
                }
                PublicationResult::Conflict => Err(Error::Closed("The original serving upload still owns this attempt".into())),
            };
        }
        let upload = uploads.reserve(&path, attempt).await?;
        if let Err(error) = db_log.admit(key, attempt, &upload).await {
            uploads.abort(&path, &upload).await?;
            db_log.settle(key, attempt, &upload, false).await?;
            return Err(error);
        }

        let result = uploads.complete(&path, &upload, bytes.clone()).await;
        if !matches!(&result, Ok(PublicationResult::Published { .. })) {
            // A conflict leaves uploaded parts behind. An uncertain
            // completion must also be fenced before clearing the admission.
            uploads.abort(&path, &upload).await?;
        }
        let rejected = matches!(result, Ok(PublicationResult::Conflict));
        let selected = match result {
            Ok(PublicationResult::Published { version, etag }) => Ok(ProviderPublication { version, etag }),
            Ok(PublicationResult::Conflict) => self.compare_existing(key, bytes).await,
            Err(error) => {
                match self.publication_confirmed(key, attempt).await {
                    Ok(PublicationResult::Published { version, etag }) => Ok(ProviderPublication { version, etag }),
                    _ => Err(error),
                }
            }
        };
        if let Some(unit) = unit {
            if selected.is_ok() || rejected {
                if matches!(self.publication_confirmed(key, unit).await?, PublicationResult::Published { .. }) {
                    db_log.unit_outcome(key, unit, &upload, true).await?;
                } else if rejected {
                    db_log.unit_outcome(key, unit, &upload, false).await?;
                }
            }
        } else {
            db_log.settle(key, attempt, &upload, true).await?;
        }
        selected
    }

    async fn compare_existing(&self, key: &ObjectKey, bytes: Bytes) -> Result<ProviderPublication> {
        let object = match self.client.get(&self.path(key)?).await {
            Ok(object) => object,
            Err(object_store::Error::NotFound { .. }) => return Err(Error::ConflictingObject(key.to_string())),
            Err(error) => return Err(provider_error(key, error)),
        };
        let version = object.meta.version.clone();
        let etag = object.meta.e_tag.clone();
        if self.is_tombstone(&object) || object.bytes().await.map_err(|error| provider_error(key, error))? != bytes {
            return Err(Error::ConflictingObject(key.to_string()));
        }
        Ok(ProviderPublication { version, etag })
    }

    async fn publication_confirmed(&self, key: &ObjectKey, attempt: uuid::Uuid) -> Result<PublicationResult> {
        match self.client.get_opts(&self.path(key)?, GetOptions::new().with_head(true)).await {
            Ok(object) => {
                let expected = attempt.to_string();
                if object.attributes.get(&publication_attribute())
                    .is_some_and(|receipt| receipt.as_ref() == expected.as_str())
                {
                    Ok(PublicationResult::Published { version: object.meta.version, etag: object.meta.e_tag })
                } else {
                    Ok(PublicationResult::Conflict)
                }
            }
            Err(object_store::Error::NotFound { .. }) => Ok(PublicationResult::Conflict),
            Err(error) => Err(provider_error(key, error)),
        }
    }

    async fn put_opened_file(&self, key: &ObjectKey, mut input: tokio::fs::File, source: &std::path::Path,
        inventory: Option<&dyn ClassicVersionRetirement>, bind_publication: bool) -> Result<Option<ProviderPublication>> {
        let length = input.metadata().await.map_err(|error| Error::io(source, error))?.len();
        match self.head(key).await {
            Ok(_) => return self.compare_file(key, &mut input, source, length).await.map(Some),
            Err(Error::MissingObject(_)) => (),
            Err(error) => return Err(error),
        }
        if length == 0 { return self.put(key, Bytes::new(), None).await.map(Some); }
        let upload_id = uuid::Uuid::new_v4();
        let temporary = format!(".tmp/upload-{upload_id}");
        let temporary = self.path_for(&temporary)?;
        let mut upload = self.client.put_multipart(&temporary).await.map_err(|error| provider_error(key, error))?;
        let uploaded: Result<Option<String>> = async {
            let mut remaining = length;
            while remaining != 0 {
                let count = remaining.min(5 * 1024 * 1024) as usize;
                let mut bytes = vec![0u8; count];
                input.read_exact(&mut bytes).await.map_err(|error| Error::io(source, error))?;
                upload.put_part(Bytes::from(bytes).into()).await.map_err(|error| provider_error(key, error))?;
                remaining -= count as u64;
            }
            let published = upload.complete().await.map_err(|error| provider_error(key, error))?;
            Ok(published.version)
        }.await;
        let version = match uploaded {
            Ok(version) => version,
            Err(error) => {
                if let Err(cleanup) = upload.abort().await {
                    return Err(Error::MultipartAbort { upload: Box::new(error), abort: Box::new(provider_error(key, cleanup)) });
                }
                return Err(error);
            }
        };
        let published = match self.client.copy_if_not_exists(&temporary, &self.path(key)?).await {
            Ok(()) if !bind_publication => Ok(None),
            Ok(()) | Err(object_store::Error::AlreadyExists { .. } | object_store::Error::Precondition { .. }) => {
                // The conditional copy returns no destination version.
                self.compare_file(key, &mut input, source, length).await.map(Some)
            }
            // A pending copy still depends on its private source.
            Err(error) if copy_outcome_unknown(&error) => return Err(provider_error(key, error)),
            Err(error) => Err(provider_error(key, error)),
        };
        let cleanup = match inventory {
            Some(inventory) => inventory.settle_staging_upload(upload_id, version.as_deref()).await,
            None => self.client.delete(&temporary).await.map_err(|error| provider_error(key, error)),
        };
        let publication = published?;
        cleanup?;
        Ok(publication)
    }

    async fn list(&self, directory: Option<&ObjectKey>) -> Result<Vec<StoredObject>> {
        self.list_bounded(directory, None, usize::MAX).await
    }

    async fn list_bounded(&self, directory: Option<&ObjectKey>, after: Option<&ObjectKey>, limit: usize) -> Result<Vec<StoredObject>> {
        if let Some(registers) = &self.registers {
            return self.list_registers(registers.listing.as_ref(), directory, after, limit).await;
        }
        let namespace = (!self.path_prefix.is_empty()).then(|| provider_path(self.path_prefix.trim_end_matches('/'))).transpose()?;
        let path = directory.map(|key| self.path(key)).transpose()?.or_else(|| namespace.clone());
        let prefix = namespace.map(|path| format!("{path}/"));
        let mut stream = match after {
            Some(after) => self.client.list_with_offset(path.as_ref(), &self.path(after)?),
            None => self.client.list(path.as_ref()),
        };
        let mut result = Vec::new();
        while result.len() < limit {
            let Some(metadata) = stream.try_next().await.map_err(|error| {
            let key = directory.map(ToString::to_string).unwrap_or_default();
            match error {
                error @ object_store::Error::PermissionDenied { .. } => Error::PermissionDenied { key, message: error.to_string() },
                error => Error::Remote { key, message: error.to_string() },
            }
        })? else { break };
            let relative = match &prefix {
                Some(prefix) => {
                    let Some(relative) = metadata.location.as_ref().strip_prefix(prefix) else { continue };
                    relative
                }
                None => metadata.location.as_ref(),
            };
            if relative.split('/').any(|part| part == ".tmp") { continue; }
            let key = decode_provider_key(relative)?;
            if directory.is_some_and(|directory| !key.is_under(directory)) { continue; }
            if self.hide_tombstones && metadata.size == 0 {
                match self.metadata(&key).await {
                    Err(Error::MissingObject(_)) => continue,
                    Err(error) => return Err(error),
                    Ok(current) => {
                        result.push(StoredObject { key, size: current.size });
                        continue;
                    }
                }
            }
            result.push(StoredObject { key, size: metadata.size });
        }
        result.sort_by(|left, right| left.key.cmp(&right.key));
        Ok(result)
    }

    async fn list_registers(
        &self, listing: &dyn PaginatedListStore, directory: Option<&ObjectKey>, after: Option<&ObjectKey>, limit: usize,
    ) -> Result<Vec<StoredObject>> {
        let base = provider_path(self.path_prefix.trim_end_matches('/'))?;
        let prefix = directory.map(|directory| self.path(directory).map(|path| format!("{path}/"))).transpose()?
            .unwrap_or_else(|| if self.path_prefix.ends_with('/') { format!("{base}/") } else { base.to_string() });
        let offset = after.map(|after| self.path(after).map(|path| path.to_string())).transpose()?;
        let mut page_token = None;
        let mut result = Vec::new();
        let base = if self.path_prefix.ends_with('/') { format!("{base}/") } else { base.to_string() };
        while result.len() < limit {
            let options = PaginatedListOptions {
                offset: if page_token.is_none() { offset.clone() } else { None },
                page_token: page_token.take(),
                max_keys: Some((limit - result.len()).min(1_000)),
                ..Default::default()
            };
            let page = listing.list_paginated(Some(&prefix), options).await.map_err(|error| {
                let key = directory.map_or_else(|| prefix.clone(), ToString::to_string);
                match error {
                    error @ object_store::Error::PermissionDenied { .. } => Error::PermissionDenied { key, message: error.to_string() },
                    error => Error::Remote { key, message: error.to_string() },
                }
            })?;
            for object in page.result.objects {
                let Some(relative) = object.location.as_ref().strip_prefix(&base) else { continue; };
                let key = decode_provider_key(relative)?;
                result.push(StoredObject { key, size: object.size });
            }
            page_token = page.page_token;
            if page_token.is_none() { break; }
        }
        result.sort_by(|left, right| left.key.cmp(&right.key));
        result.truncate(limit);
        Ok(result)
    }

    async fn delete(&self, key: &ObjectKey) -> Result<()> {
        match self.client.delete(&self.path(key)?).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(error) => Err(provider_error(key, error)),
        }
    }
}

#[cfg(test)]
mod tests {
    use rtdb_store::ObjectStore as _;
    #[test]
    fn terminal_retirement_observes_only_unversioned_objects_with_a_strong_tag() {
        let namespace = S3ObjectNamespace { bucket: "cell".into(), endpoint: None, region: None };
        let path = Path::from("partitions/docs/search-runs/file");
        let allocation = uuid::Uuid::from_u128(4);
        let tag = || Some(r#""etag""#.to_owned());
        assert!(observed_terminal(&namespace, &path, allocation, Some("version"), tag()).is_none());
        assert!(observed_terminal(&namespace, &path, allocation, None, Some(r#"W/"etag""#.into())).is_none());
        let Some(PhysicalObjectPublication::Terminal(publication)) = observed_terminal(&namespace, &path, allocation, Some("null"), tag()) else {
            panic!("expected terminal publication evidence");
        };
        assert_eq!(publication.allocation, allocation);
        assert_eq!(publication.key, path.as_ref());
        assert_eq!(publication.etag, r#""etag""#);
    }

    use super::*;

    #[test]
    fn provider_permission_denial_retains_the_requested_object_identity() {
        let key = ObjectKey::new("tables/foo/meta/l01-rc-b00.arrow").unwrap();
        let error = object_store::Error::PermissionDenied {
            path: "configured-prefix/tables/foo/meta/l01-rc-b00.arrow".into(),
            source: Box::new(std::io::Error::new(std::io::ErrorKind::PermissionDenied, "injected provider denial")),
        };
        let error = provider_error(&key, error);
        assert!(matches!(&error, Error::PermissionDenied { key: actual, .. } if actual == key.as_str()));
        let anomaly = rtdb_types::Anomaly::from(error);
        assert_eq!(anomaly.category, rtdb_types::AnomalyCategory::Forbidden);
        assert_eq!(anomaly.code, "rtdb.storage/permission-denied");
        assert_eq!(anomaly.context["key"], key.as_str());
        assert!(anomaly.message.as_deref().is_some_and(|message| message.contains("injected provider denial")));
    }

    #[test]
    fn permission_words_in_generic_provider_errors_are_not_denials() {
        let key = ObjectKey::new("object").unwrap();
        let error = object_store::Error::Generic {
            store: "test", source: Box::new(std::io::Error::other("403 AccessDenied PermissionDenied")),
        };
        assert!(matches!(provider_error(&key, error), Error::Remote { .. }));
    }

    #[tokio::test]
    async fn a_listed_key_is_the_key_that_was_put_whatever_the_provider_encodes() {
        let store = RemoteStore::new_in(Arc::new(object_store::memory::InMemory::new()), Some(ObjectKey::new("cell").unwrap()), crate::storage::IoRegion::new());
        for name in ["~packs/b00.pack", "tables/public$orders/data/l00-rc-b00.arrow", "notes/50%/a b"] {
            store.put(&ObjectKey::new(name).unwrap(), bytes::Bytes::from_static(b"x")).await.unwrap();
        }
        let listed: Vec<String> = store.list(None).await.unwrap().into_iter().map(|object| object.key.as_str().to_owned()).collect();
        assert_eq!(listed, ["notes/50%/a b", "tables/public$orders/data/l00-rc-b00.arrow", "~packs/b00.pack"]);
        for name in &listed { store.read_object(&ObjectKey::new(name.clone()).unwrap(), ObjectRead::Whole).await.unwrap(); }
        assert_eq!(store.list(Some(&ObjectKey::new("~packs").unwrap())).await.unwrap().len(), 1, "and a listing under one finds it");
    }
    #[tokio::test]
    async fn a_cell_store_refuses_path_deletion() {
        let provider = Arc::new(object_store::memory::InMemory::new());
        let root = ObjectKey::new("cell").unwrap();
        let cell = RemoteStore::new_single_put(provider.clone(), root.clone(), IoRegion::new());
        let ordinary = RemoteStore::new(provider, Some(root));
        let key = ObjectKey::new("data/retained").unwrap();
        cell.put(&key, Bytes::from_static(b"owned")).await.unwrap();

        assert!(matches!(cell.delete(&key).await, Err(Error::Remote { .. })));
        assert_eq!(ordinary.read_object(&key, ObjectRead::Whole).await.unwrap(), Bytes::from_static(b"owned"));
        ordinary.delete(&key).await.unwrap();
        assert!(matches!(cell.head(&key).await, Err(Error::MissingObject(_))));
    }

    #[tokio::test]
    async fn only_serving_reads_hide_retirement_tombstones() {
        let provider = Arc::new(object_store::memory::InMemory::new());
        let root = ObjectKey::new("cell").unwrap();
        let serving = RemoteStore::new_single_put(provider.clone(), root.clone(), IoRegion::new())
            .with_s3_versioning(S3ObjectNamespace { bucket: "bucket".into(), endpoint: None, region: None });
        let ordinary = RemoteStore::new(provider.clone(), Some(root));
        let retired = ObjectKey::new("~packs/b01.pack").unwrap();
        let empty = ObjectKey::new("data/empty").unwrap();
        let mut attrs = object_store::Attributes::new();
        attrs.insert(Attribute::Metadata(S3_RETIREMENT_ATTRIBUTE.into()), uuid::Uuid::new_v4().simple().to_string().into());
        provider.put_opts(&Path::from(format!("cell/{retired}")), Bytes::new().into(),
            PutOptions { attributes: attrs, ..PutOptions::default() }).await.unwrap();
        serving.put(&empty, Bytes::new()).await.unwrap();
        assert!(matches!(serving.head(&retired).await, Err(Error::MissingObject(_))));
        assert!(matches!(serving.read_object(&retired, ObjectRead::Whole).await, Err(Error::MissingObject(_))));
        assert!(matches!(serving.read_object(&retired, ObjectRead::FreshExact(0)).await, Err(Error::MissingObject(_))));
        assert!(matches!(serving.observe_object(&retired, ObservedRead::Range(0..1)).await, Err(Error::MissingObject(_))));
        assert_eq!(serving.list(None).await.unwrap(), [StoredObject { key: empty, size: 0 }]);
        assert_eq!(ordinary.head(&retired).await.unwrap().size, 0);
        for bytes in [Bytes::from_static(b"late write"), Bytes::new()] {
            assert!(matches!(serving.put(&retired, bytes).await, Err(Error::ConflictingObject(_))));
        }
    }

}
