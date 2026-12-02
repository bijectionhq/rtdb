//! A provider seen through the disk cache: reads of its immutable objects are served from kept blocks, and changes to them invalidate those blocks.

use std::{fs, ops::Range, path::Path, sync::Arc};

use async_trait::async_trait;
use bytes::Bytes;

use super::{DiskCache, cache_closed};
use crate::{Error, FrameRange, IoRegion, ObjectKey, ObjectStore, ReadReservation, Result, RetainedBytes, StoredObject, object_store::ScanRange};

/// Removing an object invalidates its blocks before the provider call, so that a crash between the two cannot leave them recoverable,
/// and again after it, for blocks a read kept meanwhile.
pub(super) struct CachedStore { cache: Arc<DiskCache>, namespace: ObjectKey, remote: Arc<dyn ObjectStore>, io: Arc<IoRegion> }
struct OwnedRead(RetainedBytes);
impl AsRef<[u8]> for OwnedRead { fn as_ref(&self) -> &[u8] { self.0.as_slice() } }

impl CachedStore {
    pub fn new(cache: Arc<DiskCache>, namespace: ObjectKey, remote: Arc<dyn ObjectStore>, io: Arc<IoRegion>) -> Self { Self { cache, namespace, remote, io } }

    /// The cache's key for `key`: the store's namespace, then the key.
    fn key(&self, key: &ObjectKey) -> Result<ObjectKey> { ObjectKey::new(format!("{}/{key}", self.namespace)) }

    fn admit_read(&self, key: &ObjectKey, version: Option<&rtdb_types::PhysicalObjectVersion>)
        -> Result<(ObjectKey, crate::io_region::IoAdmission)> {
        let mut cache_key = self.key(key)?;
        if let Some(version) = version { cache_key = super::versioned_key(&cache_key, version)?; }
        let scope = self.io.admit_read(self.cache.clone(), cache_key.clone())?;
        Ok((cache_key, self.cache.operations.admit()?.and(scope)))
    }

    async fn read(&self, key: &ObjectKey, length: Option<u64>, range: Range<u64>, reservation: ReadReservation,
        version: Option<&rtdb_types::PhysicalObjectVersion>, exact: Option<crate::ReadPriority>) -> Result<RetainedBytes> {
        let (cache_key, admission) = self.admit_read(key, version)?;
        let size = match length {
            Some(length) => length,
            None => self.cache.size(self.remote.as_ref(), key, &cache_key).await?,
        };
        self.cache.read(&self.remote, key, &cache_key, size, range, reservation, admission, length.is_some(), version,
            exact.is_some(), exact.unwrap_or(crate::ReadPriority::Interactive)).await
    }

    fn scan_ranges(self: Arc<Self>, read: crate::object_store::ScanRead)
        -> Result<futures::stream::BoxStream<'static, Result<RetainedBytes>>> {
        use futures::StreamExt;
        if self.cache.keeping.is_none() || !self.remote.supports_scan_ranges(&read.key) {
            return Ok(futures::stream::iter(read.ranges).then(move |ScanRange { range, reservation, .. }| {
                let store = Arc::clone(&self);
                let key = read.key.clone();
                let version = read.version.clone();
                async move { store.read(&key, Some(read.length), range, reservation, version.as_ref(), None).await }
            }).boxed());
        }
        let (key, admission) = self.admit_read(&read.key, read.version.as_ref())?;
        for ScanRange { range, reservation, .. } in &read.ranges {
            reservation.check_range(range)?;
            if range.end > read.length {
                return Err(crate::Error::InvalidRange { key: read.key.to_string(), start: range.start, end: range.end, length: read.length });
            }
        }
        let object = Arc::new(super::ranges::ScanObject {
            priority: read.priority, key, remote_key: read.key, length: read.length, version: read.version, remote: Arc::clone(&self.remote),
            query_memory: read.query_memory, exact: false,
            frames: read.ranges.iter().filter_map(|entry| entry.digest.map(|digest| FrameRange { range: entry.range.clone(), digest })).collect(),
        });
        let ranges = read.ranges.iter().map(|entry| entry.range.clone()).collect::<Vec<_>>();
        let parts = self.cache.plan_ranges(&object, &ranges, &admission)?;
        let reads = read.ranges.into_iter().map(|ScanRange { range, reservation, .. }| {
            let parts = parts.iter().filter(|part| part.overlaps(&range)).cloned().collect::<Vec<_>>();
            (range, reservation, parts)
        }).collect::<Vec<_>>();
        Ok(futures::stream::iter(reads).then(move |(range, reservation, parts)| {
            let cache = Arc::clone(&self.cache);
            let object = Arc::clone(&object);
            let admission = admission.clone();
            async move { cache.read_scan_range(object, range, reservation, admission, parts).await }
        }).boxed())
    }
}

#[async_trait]
#[async_trait]
impl ObjectStore for CachedStore {
    fn open_reclamation_ledger(
        &self,
        database: crate::reclaim::kernel::Incarnation,
        cipher: Arc<crate::sealing::cipher::Cipher>,
    ) -> rtdb_types::Result<crate::reclaim::ledger::ReclamationLedger> {
        self.remote.open_reclamation_ledger(database, cipher)
    }

    fn protects_replay(&self) -> bool { self.remote.protects_replay() }

    async fn protect_replay_object(&self, key: &ObjectKey) -> Result<()> {
        self.remote.protect_replay_object(key).await
    }
    fn s3_publication_address(&self, key: &ObjectKey) -> Option<(rtdb_types::S3ObjectNamespace, String)> {
        self.remote.s3_publication_address(key)
    }
    fn permits_shared_read_cache(&self) -> bool { self.remote.permits_shared_read_cache() }
    fn apple_sync(&self) -> crate::AppleSync { self.remote.apple_sync() }
    fn local_maintenance_store(&self) -> Option<&crate::LocalStore> { self.remote.local_maintenance_store() }
    fn index_page_lifecycle(&self) -> Option<&dyn crate::object_store::IndexPageLifecycle> {
        self.remote.index_page_lifecycle()
    }
    async fn admit_catalog(
        &self, cut: Option<rtdb_types::CatalogCut>, checkpoint: Option<rtdb_types::CatalogCheckpoint>,
    ) -> rtdb_types::Result<Option<Arc<dyn Send + Sync>>> {
        self.remote.admit_catalog(cut, checkpoint).await
    }
    fn defers_trie_releases(&self) -> bool { self.remote.defers_trie_releases() }
    fn releases_receipt_l0(&self) -> bool { self.remote.releases_receipt_l0() }
    async fn advance_catalog_floor(&self, installed: rtdb_types::CatalogCut) -> rtdb_types::Result<bool> {
        self.remote.advance_catalog_floor(installed).await
    }
    async fn release_trie_files(&self, receipt: &ObjectKey, contents: Bytes) -> rtdb_types::Result<bool> {
        self.remote.release_trie_files(receipt, contents).await
    }
    async fn close_classic_trie_admission(&self, cut: rtdb_types::CatalogCut, paths: &[Option<&str>]) -> rtdb_types::Result<Vec<bool>> {
        self.remote.close_classic_trie_admission(cut, paths).await
    }
    async fn classic_trie_retirement_ready(&self, key: &ObjectKey, version: Option<&rtdb_types::PhysicalObjectVersion>)
        -> rtdb_types::Result<bool> {
        self.remote.classic_trie_retirement_ready(key, version).await
    }
    async fn settle_classic_trie(&self, key: &ObjectKey, version: Option<&rtdb_types::PhysicalObjectVersion>)
        -> rtdb_types::Result<()> {
        let _scope = self.io.admit()?;
        let _operation = self.cache.operations.admit()?;
        self.cache.invalidate(&self.key(key)?)?;
        self.remote.settle_classic_trie(key, version).await?;
        self.cache.invalidate(&self.key(key)?)?;
        Ok(())
    }
    fn supports_directory_page_release(&self) -> bool { self.remote.supports_directory_page_release() }
    async fn release_entity_directory_page(&self, key: &ObjectKey, cut: Option<rtdb_types::CatalogCut>) -> rtdb_types::Result<bool> {
        let _scope = self.io.admit()?;
        let _operation = self.cache.operations.admit()?;
        self.cache.invalidate(&self.key(key)?)?;
        if !self.remote.release_entity_directory_page(key, cut).await? { return Ok(false); }
        self.cache.invalidate(&self.key(key)?)?;
        Ok(true)
    }
    async fn release_entity_directory_pages(&self, keys: &[ObjectKey], cut: Option<rtdb_types::CatalogCut>) -> rtdb_types::Result<usize> {
        let _scope = self.io.admit()?;
        let _operation = self.cache.operations.admit()?;
        for key in keys { self.cache.invalidate(&self.key(key)?)?; }
        let released = self.remote.release_entity_directory_pages(keys, cut).await?;
        for key in &keys[..released] { self.cache.invalidate(&self.key(key)?)?; }
        Ok(released)
    }

    async fn search_staging_owner(&self) -> rtdb_types::Result<Option<rtdb_format::search_manifest::SearchStagingOwner>> {
        self.remote.search_staging_owner().await
    }
    async fn search_staging_drained(&self, owner: rtdb_format::search_manifest::SearchStagingOwner) -> rtdb_types::Result<bool> {
        self.remote.search_staging_drained(owner).await
    }
    fn requires_search_publication(&self) -> bool { self.remote.requires_search_publication() }
    fn releases_exact_search_runs(&self) -> bool { self.remote.releases_exact_search_runs() }
    async fn permits_search_release(&self, key: &ObjectKey, publication: Option<&rtdb_format::log::proto::PublishedObjectVersion>,
        cut: Option<rtdb_types::CatalogCut>) -> rtdb_types::Result<bool> {
        let _scope = self.io.admit()?;
        self.remote.permits_search_release(key, publication, cut).await
    }
    async fn permits_search_tombstone_prune(&self, key: &ObjectKey, publication: Option<&rtdb_format::log::proto::PublishedObjectVersion>,
        checkpoint: rtdb_types::BlockIndex, cut: rtdb_types::CatalogCut) -> rtdb_types::Result<bool> {
        let _scope = self.io.admit()?;
        self.remote.permits_search_tombstone_prune(key, publication, checkpoint, cut).await
    }
    async fn release_search_run(&self, key: &ObjectKey, publication: Option<&rtdb_format::log::proto::PublishedObjectVersion>,
        cut: Option<rtdb_types::CatalogCut>) -> rtdb_types::Result<bool> {
        let _scope = self.io.admit()?;
        let _operation = self.cache.operations.admit()?;
        self.cache.invalidate(&self.key(key)?)?;
        if !self.remote.release_search_run(key, publication, cut).await? { return Ok(false); }
        self.cache.invalidate(&self.key(key)?)?;
        Ok(true)
    }

    async fn head(&self, key: &ObjectKey) -> Result<StoredObject> {
        let _scope = self.io.admit_read(self.cache.clone(), self.key(key)?)?;
        let _operation = self.cache.operations.admit()?;
        Ok(StoredObject { key: key.clone(), size: self.cache.size(self.remote.as_ref(), key, &self.key(key)?).await? })
    }
    async fn head_fresh(&self, key: &ObjectKey) -> Result<StoredObject> {
        let _scope = self.io.admit_read(self.cache.clone(), self.key(key)?)?;
        let _operation = self.cache.operations.admit()?;
        self.cache.transfer(self.remote.as_ref(), 0, self.remote.head_fresh(key)).await
    }
    async fn observe_head(&self, key: &ObjectKey) -> Result<crate::ObjectObservation<StoredObject>> {
        self.remote.observe_head(key).await
    }
    async fn observe_heads(&self, keys: &[ObjectKey]) -> Result<std::collections::BTreeMap<ObjectKey, crate::ObjectObservation<StoredObject>>> {
        self.remote.observe_heads(keys).await
    }
    async fn observe_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<crate::ObjectObservation<Bytes>> {
        self.remote.observe_range(key, range).await
    }
    async fn retirement_version(&self, key: &ObjectKey) -> Result<Option<rtdb_types::PhysicalObjectVersion>> {
        let _scope = self.io.admit_read(self.cache.clone(), self.key(key)?)?;
        let _operation = self.cache.operations.admit()?;
        self.cache.cancellation.run_until_cancelled(self.remote.retirement_version(key)).await.ok_or_else(cache_closed)?
    }
    async fn retirement_publication(&self, key: &ObjectKey) -> Result<Option<rtdb_types::PhysicalObjectPublication>> {
        let _scope = self.io.admit_read(self.cache.clone(), self.key(key)?)?;
        let _operation = self.cache.operations.admit()?;
        self.cache.cancellation.run_until_cancelled(self.remote.retirement_publication(key)).await.ok_or_else(cache_closed)?
    }
    async fn get(&self, key: &ObjectKey) -> Result<Bytes> {
        self.get_range(key, 0..self.head(key).await?.size).await
    }
    async fn get_fresh(&self, key: &ObjectKey) -> Result<Bytes> {
        let _scope = self.io.admit_read(self.cache.clone(), self.key(key)?)?;
        let _operation = self.cache.operations.admit()?;
        self.cache.transfer(self.remote.as_ref(), 0, self.remote.get_fresh(key)).await
    }
    async fn get_fresh_exact(&self, key: &ObjectKey, length: usize) -> Result<Bytes> {
        let _scope = self.io.admit_read(self.cache.clone(), self.key(key)?)?;
        let _operation = self.cache.operations.admit()?;
        self.cache.transfer(self.remote.as_ref(), length, self.remote.get_fresh_exact(key, length)).await
    }
    async fn observe_fresh_exact(&self, key: &ObjectKey, length: usize) -> Result<crate::ObjectObservation<Bytes>> {
        let _scope = self.io.admit_read(self.cache.clone(), self.key(key)?)?;
        let _operation = self.cache.operations.admit()?;
        self.cache.transfer(self.remote.as_ref(), length, self.remote.observe_fresh_exact(key, length)).await
    }
    async fn get_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<Bytes> {
        let length = usize::try_from(range.end.checked_sub(range.start).ok_or_else(|| Error::InvalidRange { key: key.to_string(), start: range.start, end: range.end, length: 0 })?)
            .map_err(|error| Error::Task(error.to_string()))?;
        let reservation = ReadReservation::new(length, self.cache.reserve(length)?);
        self.get_reserved_range(key, range, reservation).await.map(|bytes| Bytes::from_owner(OwnedRead(bytes)))
    }
    async fn get_reserved_range(&self, key: &ObjectKey, range: Range<u64>, reservation: ReadReservation) -> Result<RetainedBytes> {
        self.read(key, None, range, reservation, None, None).await
    }
    async fn get_reserved_object(&self, key: &ObjectKey, reservation: ReadReservation) -> Result<RetainedBytes> {
        self.read(key, None, 0..reservation.length() as u64, reservation, None, None).await
    }
    async fn get_tail(&self, key: &ObjectKey, length: u64) -> Result<(u64, Bytes)> {
        let size = self.head(key).await?.size;
        Ok((size, self.get_range(key, size.saturating_sub(length)..size).await?))
    }
    fn supports_scan_ranges(&self, key: &ObjectKey) -> bool { self.remote.supports_scan_ranges(key) }
    fn supports_observed_scan_ranges(&self, key: &ObjectKey) -> bool { self.remote.supports_observed_scan_ranges(key) }
    fn keeps_scan_ranges(&self, key: &ObjectKey) -> bool { self.cache.keeping.is_some() && self.remote.supports_scan_ranges(key) }
    async fn get_reserved_scan_range(&self, key: &ObjectKey, range: Range<u64>, reservation: ReadReservation) -> Result<RetainedBytes> {
        self.read(key, None, range, reservation, None, None).await
    }
    async fn get_reserved_scan_range_with_length(
        &self, key: &ObjectKey, length: u64, range: Range<u64>, reservation: ReadReservation,
    ) -> Result<RetainedBytes> {
        self.read(key, Some(length), range, reservation, None, None).await
    }
    async fn get_reserved_versioned_scan_range(
        &self, key: &ObjectKey, version: &rtdb_types::PhysicalObjectVersion, length: u64,
        range: Range<u64>, reservation: ReadReservation,
    ) -> Result<RetainedBytes> {
        self.read(key, Some(length), range, reservation, Some(version), None).await
    }
    async fn get_reserved_exact_scan_range(
        &self, key: &ObjectKey, length: u64, version: Option<&rtdb_types::PhysicalObjectVersion>,
        range: Range<u64>, reservation: ReadReservation, priority: crate::ReadPriority,
    ) -> Result<RetainedBytes> {
        self.read(key, Some(length), range, reservation, version, Some(priority)).await
    }
    fn get_reserved_scan_ranges(self: Arc<Self>, read: crate::object_store::ScanRead)
        -> futures::stream::BoxStream<'static, Result<RetainedBytes>> {
        use futures::{StreamExt, TryStreamExt};
        futures::stream::once(async move { self.scan_ranges(read) }).try_flatten().boxed()
    }
    async fn put(&self, key: &ObjectKey, bytes: Bytes) -> Result<()> {
        let _scope = self.io.admit()?;
        let _operation = self.cache.operations.admit()?;
        let length = bytes.len() as u64;
        self.remote.put(key, bytes).await?;
        self.cache.wrote(length);
        Ok(())
    }
    async fn create_allocated(
        &self,
        allocation: crate::reclaim::allocate::ReservedAllocation,
        bytes: Bytes,
    ) -> Result<Option<rtdb_types::PhysicalObjectPublication>> {
        let _scope = self.io.admit()?;
        let _operation = self.cache.operations.admit()?;
        let length = bytes.len() as u64;
        let publication = self.remote.create_allocated(allocation, bytes).await?;
        self.cache.wrote(length);
        Ok(publication)
    }
    async fn put_with_publication(&self, key: &ObjectKey, bytes: Bytes) -> Result<Option<rtdb_types::PhysicalObjectPublication>> {
        let _scope = self.io.admit()?;
        let _operation = self.cache.operations.admit()?;
        let length = bytes.len() as u64;
        let publication = self.remote.put_with_publication(key, bytes).await?;
        self.cache.wrote(length);
        Ok(publication)
    }
    async fn put_file(&self, key: &ObjectKey, source: &Path) -> Result<()> {
        self.put_file_with_publication(key, source).await.map(drop)
    }
    async fn put_file_with_publication(&self, key: &ObjectKey, source: &Path) -> Result<Option<rtdb_types::PhysicalObjectPublication>> {
        let _scope = self.io.admit()?;
        let _operation = self.cache.operations.admit()?;
        let written = self.remote.put_file_with_publication(key, source).await?;
        self.cache.wrote(fs::metadata(source).map_err(|error| Error::io(source, error))?.len());
        if let Err(error) = self.cache.warm(&self.key(key)?, source).await { tracing::debug!("Disk cache kept no copy of the upload of {key}: {error}"); }
        Ok(written)
    }
    async fn list(&self, directory: Option<&ObjectKey>) -> Result<Vec<StoredObject>> { let _scope = self.io.admit_read(self.cache.clone(), (self.namespace.clone(), directory.cloned()))?; let _operation = self.cache.operations.admit()?; self.cache.cancellation.run_until_cancelled(self.remote.list(directory)).await.ok_or_else(cache_closed)? }
    async fn delete(&self, key: &ObjectKey) -> Result<()> {
        let _scope = self.io.admit()?;
        let _operation = self.cache.operations.admit()?;
        self.cache.invalidate(&self.key(key)?)?;
        self.remote.delete(key).await?;
        self.cache.invalidate(&self.key(key)?)
    }
    async fn delete_granted(
        &self,
        deletion: crate::reclaim::deletion::GrantedDeletion,
    ) -> Result<crate::reclaim::deletion::ConfirmedDeletion> {
        let _scope = self.io.admit()?;
        let _operation = self.cache.operations.admit()?;
        let key = self.key(deletion.key())?;
        self.cache.invalidate(&key)?;
        let outcome = self.remote.delete_granted(deletion).await?;
        self.cache.invalidate(&key)?;
        Ok(outcome)
    }
    async fn reclaim_unreachable_object(&self, key: &ObjectKey) -> Result<bool> {
        let _scope = self.io.admit()?;
        let _operation = self.cache.operations.admit()?;
        self.cache.invalidate(&self.key(key)?)?;
        if !self.remote.reclaim_unreachable_object(key).await? {
            return Ok(false);
        }
        self.cache.invalidate(&self.key(key)?)?;
        Ok(true)
    }
    fn queues_offloaded_payload_reclamation(&self) -> bool { self.remote.queues_offloaded_payload_reclamation() }
    async fn collect_recovery_file(&self, key: &ObjectKey) -> rtdb_types::Result<()> {
        let _scope = self.io.admit()?;
        let _operation = self.cache.operations.admit()?;
        self.cache.invalidate(&self.key(key)?)?;
        self.remote.collect_recovery_file(key).await?;
        self.cache.invalidate(&self.key(key)?).map_err(Into::into)
    }
    async fn forget(&self, key: &ObjectKey) -> Result<()> { let _scope = self.io.admit()?; self.cache.invalidate(&self.key(key)?) }
    async fn copy(&self, source: &ObjectKey, destination: &ObjectKey) -> Result<()> { let _scope = self.io.admit()?; let _operation = self.cache.operations.admit()?; self.remote.copy(source, destination).await }
}
