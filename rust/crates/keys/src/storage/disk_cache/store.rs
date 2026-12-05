//! A provider seen through the disk cache: reads of its immutable objects are served from kept blocks, and changes to them invalidate those blocks.

use rtdb_store::ObjectStore as _;
use std::{fs, ops::Range, path::Path, sync::Arc};

use async_trait::async_trait;
use bytes::Bytes;

use super::{DiskCache, cache_closed};
use rtdb_store::{FrameRange, ObjectRead, ObservedRead, StoredObject};
use rtdb_types::store::{Error, ObjectKey, Result};
use crate::storage::{IoRegion, ObjectStore, ReadReservation, RetainedBytes, object_store::ScanRange};
use crate::storage::ReservedReads;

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
        -> Result<(ObjectKey, crate::storage::io_region::IoAdmission)> {
        let mut cache_key = self.key(key)?;
        if let Some(version) = version { cache_key = super::versioned_key(&cache_key, version)?; }
        let scope = self.io.admit_read(self.cache.clone(), cache_key.clone())?;
        Ok((cache_key, self.cache.operations.admit()?.and(scope)))
    }

    async fn read(&self, key: &ObjectKey, length: Option<u64>, range: Range<u64>, reservation: ReadReservation,
        version: Option<&rtdb_types::PhysicalObjectVersion>, exact: Option<crate::storage::ReadPriority>) -> Result<RetainedBytes> {
        let (cache_key, admission) = self.admit_read(key, version)?;
        let size = match length {
            Some(length) => length,
            None => self.cache.size(self.remote.as_ref(), key, &cache_key).await?,
        };
        self.cache.read(super::CacheRead {
            remote: &self.remote, remote_key: key, key: &cache_key, size, range, reservation, admission, known_length: length.is_some(),
            version, exact,
        }).await
    }

    async fn cached_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<Bytes> {
        let length = usize::try_from(range.end.checked_sub(range.start).ok_or_else(|| Error::InvalidRange { key: key.to_string(), start: range.start, end: range.end, length: 0 })?)
            .map_err(|error| Error::Task(error.to_string()))?;
        let reservation = ReadReservation::new(length, self.cache.reserve(length)?);
        self.get_reserved_range(key, range, reservation).await.map(|bytes| Bytes::from_owner(OwnedRead(bytes)))
    }

    fn scan_ranges(self: Arc<Self>, read: crate::storage::object_store::ScanRead)
        -> Result<futures::stream::BoxStream<'static, Result<RetainedBytes>>> {
        use futures::StreamExt;
        if self.cache.keeping.is_none() || !self.remote.reserved_reads().supports_scan_ranges(&read.key) {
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
                return Err(rtdb_types::store::Error::InvalidRange { key: read.key.to_string(), start: range.start, end: range.end, length: read.length });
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
impl rtdb_store::ObjectStore for CachedStore {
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
    async fn observe_head(&self, key: &ObjectKey) -> Result<rtdb_store::ObjectObservation<StoredObject>> {
        self.remote.observe_head(key).await
    }
    /// An observed range reads the provider directly; an observed exact read is admitted like a fresh one.
    async fn observe_object(&self, key: &ObjectKey, read: ObservedRead) -> Result<rtdb_store::ObjectObservation<Bytes>> {
        match read {
            ObservedRead::Range(range) => self.remote.observe_object(key, ObservedRead::Range(range)).await,
            ObservedRead::Exact(length) => {
                let _scope = self.io.admit_read(self.cache.clone(), self.key(key)?)?;
                let _operation = self.cache.operations.admit()?;
                self.cache.transfer(self.remote.as_ref(), length, self.remote.observe_object(key, ObservedRead::Exact(length))).await
            }
        }
    }
    /// The read tiers' cached provider: [`crate::storage::unit_store::UnitStore`] checks what a sealed read returns
    /// against the catalog digest and drops a copy that does not match.
    async fn read_object(&self, key: &ObjectKey, read: ObjectRead<'_>) -> Result<Bytes> {
        match read {
            ObjectRead::Whole | ObjectRead::Sealed(_) => self.cached_range(key, 0..self.head(key).await?.size).await,
            ObjectRead::Expecting(sha256) => rtdb_store::read_expecting(self, key, sha256).await,
            ObjectRead::Range(range) => self.cached_range(key, range).await,
            ObjectRead::Fresh => {
                let _scope = self.io.admit_read(self.cache.clone(), self.key(key)?)?;
                let _operation = self.cache.operations.admit()?;
                self.cache.transfer(self.remote.as_ref(), 0, self.remote.read_object(key, ObjectRead::Fresh)).await
            }
            ObjectRead::FreshExact(length) => {
                let _scope = self.io.admit_read(self.cache.clone(), self.key(key)?)?;
                let _operation = self.cache.operations.admit()?;
                self.cache.transfer(self.remote.as_ref(), length, self.remote.read_object(key, ObjectRead::FreshExact(length))).await
            }
        }
    }
    async fn get_tail(&self, key: &ObjectKey, length: u64) -> Result<(u64, Bytes)> {
        let size = self.head(key).await?.size;
        Ok((size, self.cached_range(key, size.saturating_sub(length)..size).await?))
    }
    async fn get_tagged(&self, key: &ObjectKey) -> Result<Option<(Bytes, rtdb_store::Tag)>> {
        let _scope = self.io.admit_read(self.cache.clone(), self.key(key)?)?;
        let _operation = self.cache.operations.admit()?;
        self.remote.get_tagged(key).await
    }
    async fn put_if(&self, key: &ObjectKey, bytes: Bytes, condition: rtdb_store::Condition)
        -> Result<rtdb_store::PutOutcome> {
        let _scope = self.io.admit()?;
        let _operation = self.cache.operations.admit()?;
        let replacing = matches!(&condition, rtdb_store::Condition::Matches(_));
        let cache_key = self.key(key)?;
        if replacing { self.cache.invalidate(&cache_key)?; }
        let length = bytes.len() as u64;
        let result = self.remote.put_if(key, bytes, condition).await;
        if replacing { self.cache.invalidate(&cache_key)?; }
        if matches!(&result, Ok(rtdb_store::PutOutcome::Applied(_))) { self.cache.wrote(length); }
        result
    }
    async fn delete_tagged(&self, key: &ObjectKey, tag: &rtdb_store::Tag) -> Result<bool> {
        let _scope = self.io.admit()?;
        let _operation = self.cache.operations.admit()?;
        let cache_key = self.key(key)?;
        self.cache.invalidate(&cache_key)?;
        let result = self.remote.delete_tagged(key, tag).await;
        self.cache.invalidate(&cache_key)?;
        result
    }
    async fn put_file(&self, key: &ObjectKey, source: &Path) -> Result<()> {
        self.put_file_with_publication(key, source).await.map(drop)
    }
    async fn put_file_with_publication(&self, key: &ObjectKey, source: &Path) -> Result<Option<rtdb_types::PhysicalObjectPublication>> {
        let _scope = self.io.admit()?;
        let _operation = self.cache.operations.admit()?;
        let written = self.remote.put_file_with_publication(key, source).await?;
        self.cache.wrote(fs::metadata(source).map_err(|error| Error::io(source, error))?.len());
        if let Err(error) = self.cache.warm(&self.key(key)?, source).await { tracing::debug!(target: "rtdb_cache::disk_cache::store", "Disk cache kept no copy of the upload of {key}: {error}"); }
        Ok(written)
    }
    async fn list(&self, directory: Option<&ObjectKey>) -> Result<Vec<StoredObject>> { let _scope = self.io.admit_read(self.cache.clone(), (self.namespace.clone(), directory.cloned()))?; let _operation = self.cache.operations.admit()?; self.cache.cancellation.run_until_cancelled(self.remote.list(directory)).await.ok_or_else(cache_closed)? }
    async fn list_page(&self, directory: &ObjectKey, after: Option<&ObjectKey>, limit: usize) -> Result<Vec<StoredObject>> {
        let _scope = self.io.admit_read(self.cache.clone(), (self.namespace.clone(), Some(directory.clone())))?;
        let _operation = self.cache.operations.admit()?;
        self.cache.cancellation.run_until_cancelled(self.remote.list_page(directory, after, limit)).await.ok_or_else(cache_closed)?
    }

    async fn delete(&self, key: &ObjectKey) -> Result<()> {
        let _scope = self.io.admit()?;
        let _operation = self.cache.operations.admit()?;
        self.cache.invalidate(&self.key(key)?)?;
        self.remote.delete(key).await?;
        self.cache.invalidate(&self.key(key)?)
    }
    async fn copy(&self, source: &ObjectKey, destination: &ObjectKey) -> Result<()> { let _scope = self.io.admit()?; let _operation = self.cache.operations.admit()?; self.remote.copy(source, destination).await }
}

#[async_trait]
impl ObjectStore for CachedStore {
    fn search_staging(&self) -> Option<&dyn crate::storage::search_staging::SearchStaging> { Some(self) }
    fn provider_publication(&self) -> Option<&dyn crate::storage::provider_publication::ProviderPublication> { Some(self) }
    fn catalog_authority(&self) -> Option<&dyn crate::storage::catalog_authority::CatalogAuthority> { Some(self) }
    fn reserved_reads(&self) -> &dyn ReservedReads { self }
    fn into_reserved_reads(self: std::sync::Arc<Self>) -> std::sync::Arc<dyn ReservedReads> { self }
    fn retirement(&self) -> Option<&dyn crate::storage::retirement::Retirement> { Some(self) }
    fn apple_sync(&self) -> crate::storage::AppleSync { self.remote.apple_sync() }
    async fn recovery_hold(&self) -> rtdb_types::Result<Option<Arc<dyn Send + Sync>>> {
        self.remote.recovery_hold().await
    }
    async fn put_unit(&self, name: &crate::UnitName, _form: rtdb_columnar::page_layout::ObjectForm, bytes: Bytes) -> rtdb_types::store::Result<crate::storage::StoredUnit> { crate::storage::raw_unit::put(self, name, bytes).await }
    async fn put_unit_file(&self, name: &crate::UnitName, _form: rtdb_columnar::page_layout::ObjectForm, source: &std::path::Path) -> rtdb_types::store::Result<crate::storage::StoredUnit> { crate::storage::raw_unit::put_file(self, name, source).await }
    async fn forget(&self, key: &ObjectKey) -> Result<()> { let _scope = self.io.admit()?; self.cache.invalidate(&self.key(key)?) }
}

#[async_trait]
impl crate::storage::provider_publication::ProviderPublication for CachedStore {
    fn s3_publication_address(&self, key: &ObjectKey) -> Option<(rtdb_types::S3ObjectNamespace, String)> {
        crate::storage::provider_publication::of(&*self.remote).s3_publication_address(key)
    }
    async fn retirement_version(&self, key: &ObjectKey) -> Result<Option<rtdb_types::PhysicalObjectVersion>> {
        let _scope = self.io.admit_read(self.cache.clone(), self.key(key)?)?;
        let _operation = self.cache.operations.admit()?;
        let remote = crate::storage::provider_publication::of(&*self.remote);
        self.cache.cancellation.run_until_cancelled(remote.retirement_version(key)).await.ok_or_else(cache_closed)?
    }
    async fn retirement_publication(&self, key: &ObjectKey) -> Result<Option<rtdb_types::PhysicalObjectPublication>> {
        let _scope = self.io.admit_read(self.cache.clone(), self.key(key)?)?;
        let _operation = self.cache.operations.admit()?;
        let remote = crate::storage::provider_publication::of(&*self.remote);
        self.cache.cancellation.run_until_cancelled(remote.retirement_publication(key)).await.ok_or_else(cache_closed)?
    }
}

#[async_trait::async_trait]
impl crate::storage::search_staging::SearchStaging for CachedStore {
    async fn search_staging_owner(&self) -> rtdb_types::Result<Option<rtdb_types::search_staging::SearchStagingOwner>> {
        crate::storage::search_staging::of(&*self.remote).search_staging_owner().await
    }
    fn requires_search_publication(&self) -> bool { crate::storage::search_staging::of(&*self.remote).requires_search_publication() }
}

#[async_trait::async_trait]
impl crate::storage::catalog_authority::CatalogAuthority for CachedStore {
    async fn admit_catalog(
        &self, cut: Option<rtdb_types::CatalogCut>, checkpoint: Option<rtdb_types::CatalogCheckpoint>,
    ) -> rtdb_types::Result<Option<Arc<dyn Send + Sync>>> {
        crate::storage::catalog_authority::of(&*self.remote).admit_catalog(cut, checkpoint).await
    }
    fn defers_trie_releases(&self) -> bool { crate::storage::catalog_authority::of(&*self.remote).defers_trie_releases() }
    async fn advance_catalog_floor(&self, installed: rtdb_types::CatalogCut) -> rtdb_types::Result<bool> {
        crate::storage::catalog_authority::of(&*self.remote).advance_catalog_floor(installed).await
    }
}

#[async_trait::async_trait]
impl ReservedReads for CachedStore {
    fn supports_scan_ranges(&self, key: &ObjectKey) -> bool { self.remote.reserved_reads().supports_scan_ranges(key) }
    fn keeps_scan_ranges(&self, key: &ObjectKey) -> bool { self.cache.keeping.is_some() && self.remote.reserved_reads().supports_scan_ranges(key) }
    fn permits_shared_read_cache(&self) -> bool { self.remote.reserved_reads().permits_shared_read_cache() }
    async fn get_reserved_range(&self, key: &ObjectKey, range: Range<u64>, reservation: ReadReservation) -> Result<RetainedBytes> {
        self.read(key, None, range, reservation, None, None).await
    }
    async fn get_reserved_object(&self, key: &ObjectKey, reservation: ReadReservation) -> Result<RetainedBytes> {
        self.read(key, None, 0..reservation.length() as u64, reservation, None, None).await
    }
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
        range: Range<u64>, reservation: ReadReservation, priority: crate::storage::ReadPriority,
    ) -> Result<RetainedBytes> {
        self.read(key, Some(length), range, reservation, version, Some(priority)).await
    }
    fn get_reserved_scan_ranges(self: Arc<Self>, read: crate::storage::object_store::ScanRead)
        -> futures::stream::BoxStream<'static, Result<RetainedBytes>> {
        use futures::{StreamExt, TryStreamExt};
        futures::stream::once(async move { self.scan_ranges(read) }).try_flatten().boxed()
    }
}

#[async_trait]
impl crate::storage::retirement::Retirement for CachedStore {
    fn ledger(&self) -> rtdb_types::Result<crate::storage::ledger::Ledger> {
        crate::storage::retirement::of(self.remote.as_ref()).ledger()
    }

    async fn delete_versions(&self, key: &ObjectKey, observer: crate::storage::retirement::DeletionObserver) -> Result<rtdb_types::kernel::Settled> {
        let _scope = self.io.admit()?;
        let _operation = self.cache.operations.admit()?;
        let cache_key = self.key(key)?;
        self.cache.invalidate(&cache_key)?;
        let outcome = crate::storage::retirement::of(self.remote.as_ref()).delete_versions(key, observer).await?;
        self.cache.invalidate(&cache_key)?;
        Ok(outcome)
    }

    async fn reclaim_unreachable_object(&self, key: &ObjectKey) -> Result<bool> {
        let _scope = self.io.admit()?;
        let _operation = self.cache.operations.admit()?;
        self.cache.invalidate(&self.key(key)?)?;
        if !crate::storage::retirement::of(self.remote.as_ref()).reclaim_unreachable_object(key).await? {
            return Ok(false);
        }
        self.cache.invalidate(&self.key(key)?)?;
        Ok(true)
    }
}
