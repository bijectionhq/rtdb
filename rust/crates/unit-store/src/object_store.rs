use std::{io::{Read, Seek, SeekFrom}, ops::Range, path::Path, sync::Arc};

use async_trait::async_trait;
use bytes::Bytes;
use rtdb_columnar::page_layout::ObjectForm;
use crate::unit_name::UnitName;
use rtdb_blob::{error::Error, key::ObjectKey, error::Result};

use crate::ReservedReads;

/// What a unit write stored: the SHA-256 digest of the bytes stored, the plaintext length readers address, and the
/// publication keyring object those bytes are sealed as, which is `None` for a store that does not seal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StoredUnit {
    pub sha256: [u8; 32],
    pub length: u64,
    pub sealed: Option<SealedPages>,
}

/// The keyring object a unit is sealed as, and its page count: page `p` is that object's leaf `p`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SealedPages {
    pub seal: rtdb_budget::kernel::UnitSeal,
    pub pages: u32,
}

/// The retained and temporary buffers of an object read, excluding provider transport metadata.
pub struct ObjectReadAllocation {
    pub retained_bytes: usize,
    pub scratch_bytes: usize,
}

pub(crate) fn reserve_read(length: usize, allocation: ObjectReadAllocation, reserve: impl Fn(usize) -> Result<Arc<rtdb_budget::memory::MemoryReservation>>) -> Result<ReadReservation> {
    let retained = reserve(allocation.retained_bytes)?;
    let scratch = (allocation.scratch_bytes > 0).then(|| reserve(allocation.scratch_bytes)).transpose()?;
    Ok(ReadReservation::funded(length, retained, scratch))
}

pub struct ReadReservation {
    length: usize,
    retention: Arc<dyn Send + Sync>,
    retained_bytes: usize,
    scratch: Option<(usize, Arc<rtdb_budget::memory::MemoryReservation>)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadPriority {
    Interactive,
    Scan,
}

pub struct ScanRange {
    pub range: Range<u64>,
    pub reservation: ReadReservation,
    pub digest: Option<[u8; 32]>,
}

pub struct ScanRead {
    pub priority: ReadPriority,
    pub key: ObjectKey,
    pub length: u64,
    pub version: Option<rtdb_value::position::PhysicalObjectVersion>,
    pub ranges: Vec<ScanRange>,
    pub query_memory: Option<Arc<rtdb_budget::memory::MemoryBudget>>,
}

pub type ScanSink = Box<dyn FnMut(Range<u64>, RetainedBytes) -> Result<()> + Send>;

pub struct ScanFetch {
    pub key: ObjectKey,
    pub length: u64,
    pub version: Option<rtdb_value::position::PhysicalObjectVersion>,
    pub range: Range<u64>,
    pub ends: Vec<u64>,
    pub reservation: ReadReservation,
}

impl ScanFetch {
    pub fn validate(&self) -> Result<()> {
        self.reservation.check_range(&self.range)?;
        if self.range.end > self.length {
            return Err(Error::InvalidRange { key: self.key.to_string(), start: self.range.start, end: self.range.end, length: self.length });
        }
        let mut start = self.range.start;
        for end in &self.ends {
            if *end <= start || *end > self.range.end {
                return Err(Error::Task("Scan fetch has an invalid frame boundary".into()));
            }
            start = *end;
        }
        if start != self.range.end { return Err(Error::Task("Scan fetch does not cover its range".into())); }
        Ok(())
    }
}

impl ReadReservation {
    /// `retention` must hold the memory charge for `length` bytes until it is dropped.
    pub fn new<T: Send + Sync + 'static>(length: usize, retention: T) -> Self {
        Self { length, retention: Arc::new(retention), retained_bytes: 0, scratch: None }
    }

    /// Holds separate budget reservations for the returned bytes and temporary buffers.
    pub fn funded(length: usize, retained: Arc<rtdb_budget::memory::MemoryReservation>, scratch: Option<Arc<rtdb_budget::memory::MemoryReservation>>) -> Self {
        let retained_bytes = retained.bytes();
        let scratch = scratch.map(|charge| (charge.bytes(), charge));
        Self { length, retention: retained, retained_bytes, scratch }
    }

    pub fn covers(&self, allocation: &ObjectReadAllocation) -> bool {
        self.retained_bytes >= allocation.retained_bytes
            && self.scratch.as_ref().map_or(0, |(bytes, _)| *bytes) >= allocation.scratch_bytes
    }

    /// Funds a nested read by sharing this scratch charge.
    /// Its bytes and any provider work must finish before the same capacity funds another read.
    pub(crate) fn scratch_read(&self, length: usize, allocation: ObjectReadAllocation) -> Result<Self> {
        let required = allocation.retained_bytes.checked_add(allocation.scratch_bytes)
            .filter(|_| allocation.retained_bytes >= length);
        let (_, charge) = self.scratch.as_ref().filter(|(bytes, _)| required.is_some_and(|required| required <= *bytes))
            .ok_or_else(|| Error::Closed("Nested read exceeds its scratch reservation".into()))?;
        let scratch = (allocation.scratch_bytes > 0).then(|| (allocation.scratch_bytes, Arc::clone(charge)));
        Ok(Self { length, retention: Arc::clone(charge) as Arc<dyn Send + Sync>, retained_bytes: allocation.retained_bytes, scratch })
    }

    /// Admits an independent nested read in the same budget as this read's scratch.
    pub(crate) fn try_fund_additional_read(&self, length: usize, allocation: ObjectReadAllocation) -> Option<Self> {
        if allocation.retained_bytes < length { return None; }
        let (_, prior) = self.scratch.as_ref()?;
        let budget = prior.budget();
        let retained = budget.try_reserve(allocation.retained_bytes)?;
        let scratch = budget.try_reserve(allocation.scratch_bytes)?;
        Some(Self::funded(length, retained, Some(scratch)))
    }

    /// Transfers scratch capacity to a nested read whose bytes are temporary to this read.
    pub(crate) fn take_scratch_read(&mut self, length: usize, allocation: ObjectReadAllocation) -> Result<Self> {
        let read = self.scratch_read(length, allocation)?;
        self.scratch.take();
        Ok(read)
    }

    pub fn length(&self) -> usize { self.length }

    pub fn check_range(&self, range: &Range<u64>) -> Result<()> {
        if range.end.checked_sub(range.start) != Some(self.length as u64) {
            return Err(Error::Task("reserved read range does not match its allocation reservation".into()));
        }
        Ok(())
    }

    /// Attaches this reservation's retained and scratch charges to `ctx` so provider tasks
    /// admitted with the returned context keep the allocation alive until drain.
    pub fn read_context(&self, ctx: &crate::ReadContext) -> crate::ReadContext {
        let owner: Arc<dyn Send + Sync> = match &self.scratch {
            Some((_, scratch)) => Arc::new((Arc::clone(&self.retention), Arc::clone(scratch))),
            None => Arc::clone(&self.retention),
        };
        ctx.clone().with_retained_owner(owner)
    }

    pub fn retain_part(&self, bytes: Bytes) -> Result<RetainedBytes> {
        if bytes.len() > self.length { return Err(Error::Task("Reservation cannot retain this scan part".into())); }
        Ok(RetainedBytes { bytes, _retention: Arc::clone(&self.retention) })
    }

    /// Transfers the charge to the completed allocation; mismatched byte counts are rejected.
    pub fn finish(self, bytes: Bytes) -> Result<RetainedBytes> {
        if bytes.len() != self.length { return Err(Error::Task("reserved read returned a different byte count".into())); }
        Ok(RetainedBytes { bytes, _retention: self.retention })
    }

    /// Like `finish`, for bytes that hold a charge of their own: the result keeps both.
    pub(crate) fn finish_sharing(self, bytes: RetainedBytes) -> Result<RetainedBytes> {
        if bytes.len() != self.length { return Err(Error::Task("reserved read returned a different byte count".into())); }
        Ok(RetainedBytes { bytes: bytes.bytes, _retention: Arc::new((self.retention, bytes._retention)) })
    }
}

pub struct RetainedBytes {
    bytes: Bytes,
    _retention: Arc<dyn Send + Sync>,
}

impl AsRef<[u8]> for RetainedBytes {
    fn as_ref(&self) -> &[u8] { self.as_slice() }
}

impl RetainedBytes {
    pub fn as_slice(&self) -> &[u8] { &self.bytes }
    pub fn len(&self) -> usize { self.bytes.len() }
    pub fn is_empty(&self) -> bool { self.bytes.is_empty() }
    /// Another handle on the same bytes, which keeps their charge while either lives.
    pub fn share(&self) -> Self { Self { bytes: self.bytes.clone(), _retention: Arc::clone(&self._retention) } }
    /// Part of the bytes, keeping the charge of all of them.
    pub fn slice(&self, range: Range<usize>) -> Self { Self { bytes: self.bytes.slice(range), _retention: Arc::clone(&self._retention) } }
    pub(crate) fn discard_prefix(mut self, bytes: usize) -> Self {
        self.bytes = self.bytes.slice(bytes..);
        self
    }
}

#[async_trait]
pub trait ObjectStore: ReservedReads {
    /// Publishes the unit `name`: a data file, catalog page or derived artefact, laid out in pages as `form` declares.
    /// A sealing store seals it first; a leaf stores the bytes as given.
    async fn put_unit(&self, name: &UnitName, form: ObjectForm, bytes: Bytes) -> Result<StoredUnit>;
    async fn put_unit_file(&self, name: &UnitName, form: ObjectForm, source: &Path) -> Result<StoredUnit>;
    async fn put_unit_scratch(&self, name: &UnitName, form: ObjectForm, source: &rtdb_scratch::ScratchFile) -> Result<StoredUnit> {
        let bytes = source.read_all().map_err(|error| Error::io(source.path(), error))?;
        self.put_unit(name, form, Bytes::from(bytes)).await
    }
    /// Returns a view of this unit store whose reads run under `source` instead of task-locals
    /// (Pass G §3.2).
    fn bind_unit_read_context(&self, _source: &crate::ReadContextSource) -> Option<Arc<dyn ObjectStore>> {
        None
    }
}

/// Returns `store` bound to an explicit [`crate::ReadContext`], or `store` unchanged if the leaf
/// does not use an [`crate::IoRegion`] or [`rtdb_blob::BlobStore`].
pub fn with_read_context(store: &Arc<dyn ObjectStore>, ctx: &crate::ReadContext) -> Arc<dyn ObjectStore> {
    with_read_context_source(store, &crate::ReadContextSource::fixed(ctx.clone()))
}

/// Returns `store` bound to an explicit [`crate::ReadContextSource`].
pub fn with_read_context_source(
    store: &Arc<dyn ObjectStore>,
    source: &crate::ReadContextSource,
) -> Arc<dyn ObjectStore> {
    store.bind_unit_read_context(source).unwrap_or_else(|| Arc::clone(store))
}

#[async_trait]
impl ObjectStore for ForkStagedObjectStore {
    async fn put_unit(&self, name: &UnitName, form: ObjectForm, bytes: Bytes) -> Result<StoredUnit> {
        self.inner.put_unit(name, form, bytes).await
    }
    async fn put_unit_file(&self, name: &UnitName, form: ObjectForm, source: &Path) -> Result<StoredUnit> {
        self.inner.put_unit_file(name, form, source).await
    }
    async fn put_unit_scratch(&self, name: &UnitName, form: ObjectForm, source: &rtdb_scratch::ScratchFile) -> Result<StoredUnit> {
        self.inner.put_unit_scratch(name, form, source).await
    }
    fn bind_unit_read_context(&self, source: &crate::ReadContextSource) -> Option<Arc<dyn ObjectStore>> {
        let inner = self.inner.bind_unit_read_context(source)?;
        Some(Self::new(inner, self.staging.clone()))
    }
}

/// Wraps an [`ObjectStore`] so every legacy upload forwards an explicit fork-staging context
/// instead of reading a task-local (Pass G §3.2, §6).
pub struct ForkStagedObjectStore {
    inner: Arc<dyn ObjectStore>,
    staging: rtdb_store::directory::registers::fork_staging::WritingForkStaging,
}

impl ForkStagedObjectStore {
    pub fn new(
        inner: Arc<dyn ObjectStore>,
        staging: rtdb_store::directory::registers::fork_staging::WritingForkStaging,
    ) -> Arc<dyn ObjectStore> {
        Arc::new(Self { inner, staging })
    }

    fn resolve<'a>(&'a self, staging: rtdb_store::UploadStaging<'a>) -> rtdb_store::UploadStaging<'a> {
        match staging {
            rtdb_store::UploadStaging::Fork(staging) => rtdb_store::UploadStaging::Fork(staging),
            rtdb_store::UploadStaging::Plain => rtdb_store::UploadStaging::Fork(&self.staging),
        }
    }
}

#[async_trait]
impl rtdb_store::ObjectStore for ForkStagedObjectStore {
    async fn head(&self, key: &ObjectKey) -> Result<rtdb_store::StoredObject> { self.inner.head(key).await }
    async fn head_fresh(&self, key: &ObjectKey) -> Result<rtdb_store::StoredObject> { self.inner.head_fresh(key).await }
    async fn observe_head(&self, key: &ObjectKey) -> Result<rtdb_store::ObjectObservation<rtdb_store::StoredObject>> { self.inner.observe_head(key).await }
    async fn read_object(&self, key: &ObjectKey, read: rtdb_store::ObjectRead<'_>) -> Result<Bytes> { self.inner.read_object(key, read).await }
    async fn observe_object(&self, key: &ObjectKey, read: rtdb_store::ObservedRead) -> Result<rtdb_store::ObjectObservation<Bytes>> { self.inner.observe_object(key, read).await }
    async fn get_tail(&self, key: &ObjectKey, length: u64) -> Result<(u64, Bytes)> { self.inner.get_tail(key, length).await }
    async fn get_tagged(&self, key: &ObjectKey) -> Result<Option<(Bytes, rtdb_store::Tag)>> { self.inner.get_tagged(key).await }
    async fn read_tagged(&self, key: &ObjectKey, known: &rtdb_store::Tag) -> Result<rtdb_store::TaggedRead> { self.inner.read_tagged(key, known).await }
    async fn put_if(&self, key: &ObjectKey, bytes: Bytes, condition: rtdb_store::Condition, staging: rtdb_store::UploadStaging<'_>) -> Result<rtdb_store::PutOutcome> {
        self.inner.put_if(key, bytes, condition, self.resolve(staging)).await
    }
    async fn settle_fork_upload(&self, upload: &rtdb_store::fork_upload::ForkUpload) -> Result<rtdb_store::fork_upload::UploadOutcome> {
        self.inner.settle_fork_upload(upload).await
    }
    async fn delete_tagged(&self, key: &ObjectKey, tag: &rtdb_store::Tag) -> Result<bool> { self.inner.delete_tagged(key, tag).await }
    async fn put_file(&self, key: &ObjectKey, source: &Path, staging: rtdb_store::UploadStaging<'_>) -> Result<()> {
        self.inner.put_file(key, source, self.resolve(staging)).await
    }
    async fn put_file_with_publication(&self, key: &ObjectKey, source: &Path, staging: rtdb_store::UploadStaging<'_>) -> Result<Option<rtdb_value::position::PhysicalObjectPublication>> {
        self.inner.put_file_with_publication(key, source, self.resolve(staging)).await
    }
    async fn list(&self, directory: Option<&ObjectKey>) -> Result<Vec<rtdb_store::StoredObject>> { self.inner.list(directory).await }
    async fn list_page(&self, directory: &ObjectKey, after: Option<&ObjectKey>, limit: usize) -> Result<Vec<rtdb_store::StoredObject>> { self.inner.list_page(directory, after, limit).await }
    async fn delete(&self, key: &ObjectKey) -> Result<()> { self.inner.delete(key).await }
    async fn copy(&self, source: &ObjectKey, destination: &ObjectKey) -> Result<()> { self.inner.copy(source, destination).await }
    fn bind_read_context(&self, source: &crate::ReadContextSource) -> Option<Arc<dyn rtdb_store::ObjectStore>> {
        let inner = self.inner.bind_unit_read_context(source)?;
        Some(Self::new(inner, self.staging.clone()))
    }
}

#[async_trait]
impl ReservedReads for ForkStagedObjectStore {
    async fn prefetch_sealed(&self, key: &ObjectKey, expected: &rtdb_store::ExpectedObject) -> Result<()> { self.inner.prefetch_sealed(key, expected).await }
    async fn forget(&self, key: &ObjectKey) -> Result<()> { self.inner.forget(key).await }
    async fn local_file(&self, key: &ObjectKey) -> Result<Option<LocalFile>> { self.inner.local_file(key).await }
    fn permits_shared_read_cache(&self) -> bool { self.inner.permits_shared_read_cache() }
    fn supports_scan_ranges(&self, key: &ObjectKey) -> bool { self.inner.supports_scan_ranges(key) }
    fn authenticated_scan_alignment(&self, key: &ObjectKey) -> Option<u64> { self.inner.authenticated_scan_alignment(key) }
    fn keeps_scan_ranges(&self, key: &ObjectKey) -> bool { self.inner.keeps_scan_ranges(key) }
    async fn get_reserved_range(&self, key: &ObjectKey, range: Range<u64>, reservation: ReadReservation) -> Result<RetainedBytes> {
        self.inner.get_reserved_range(key, range, reservation).await
    }
    fn whole_object_allocation(&self, key: &ObjectKey, length: usize) -> Result<ObjectReadAllocation> { self.inner.whole_object_allocation(key, length) }
    fn exact_object_allocation(&self, key: &ObjectKey, length: usize) -> Result<ObjectReadAllocation> { self.inner.exact_object_allocation(key, length) }
    async fn get_reserved_object(&self, key: &ObjectKey, reservation: ReadReservation) -> Result<RetainedBytes> {
        self.inner.get_reserved_object(key, reservation).await
    }
    fn scan_range_allocation(&self, key: &ObjectKey, length: usize) -> Result<ObjectReadAllocation> { self.inner.scan_range_allocation(key, length) }
    async fn get_reserved_scan_range(&self, key: &ObjectKey, range: Range<u64>, reservation: ReadReservation) -> Result<RetainedBytes> {
        self.inner.get_reserved_scan_range(key, range, reservation).await
    }
    async fn get_reserved_scan_range_with_length(&self, key: &ObjectKey, length: u64, range: Range<u64>, reservation: ReadReservation) -> Result<RetainedBytes> {
        self.inner.get_reserved_scan_range_with_length(key, length, range, reservation).await
    }
    async fn get_reserved_versioned_scan_range(
        &self, key: &ObjectKey, version: &rtdb_value::position::PhysicalObjectVersion, length: u64,
        range: Range<u64>, reservation: ReadReservation,
    ) -> Result<RetainedBytes> {
        self.inner.get_reserved_versioned_scan_range(key, version, length, range, reservation).await
    }
    async fn get_reserved_exact_scan_range(
        &self, key: &ObjectKey, length: u64, version: Option<&rtdb_value::position::PhysicalObjectVersion>,
        range: Range<u64>, reservation: ReadReservation, priority: ReadPriority,
    ) -> Result<RetainedBytes> {
        self.inner.get_reserved_exact_scan_range(key, length, version, range, reservation, priority).await
    }
    async fn get_reserved_scan_chunks(&self, fetch: ScanFetch, publish: ScanSink) -> Result<()> {
        self.inner.get_reserved_scan_chunks(fetch, publish).await
    }
}

#[async_trait]
impl rtdb_store::OpaqueUnitWriter for dyn ObjectStore + '_ {
    async fn put_opaque_unit(&self, key: ObjectKey, bytes: Bytes) -> Result<[u8; 32]> {
        Ok(self.put_unit(&UnitName::new(key)?, ObjectForm::Opaque, bytes).await?.sha256)
    }
}

pub fn checked_range(key: &ObjectKey, range: Range<u64>, length: u64) -> Result<Range<usize>> {
    if range.start > range.end || range.end > length || range.end > usize::MAX as u64 {
        return Err(Error::InvalidRange {
            key: key.to_string(), start: range.start, end: range.end, length,
        });
    }
    Ok(range.start as usize..range.end as usize)
}

/// An object's bytes held open on this node's disk: a window of an open file, which keeps its contents through a concurrent delete.
pub struct LocalFile { file: std::fs::File, window: Range<u64> }

impl LocalFile {
    /// An open window of a published immutable object.
    ///
    /// # Safety
    /// The file must remain immutable for the lifetime of the handle and any maps made from it.
    /// The window must lie within the file.
    pub unsafe fn from_immutable(file: std::fs::File, window: Range<u64>) -> Self {
        Self { file, window }
    }

    pub fn len(&self) -> u64 { self.window.end - self.window.start }

    pub fn is_empty(&self) -> bool { self.window.is_empty() }

    /// Maps the object's bytes.
    pub fn map(&self) -> std::io::Result<memmap2::Mmap> {
        self.map_range(0..self.len())
    }

    fn map_range(&self, range: Range<u64>) -> std::io::Result<memmap2::Mmap> {
        let length = range.end.checked_sub(range.start)
            .filter(|_| range.end <= self.len())
            .and_then(|length| usize::try_from(length).ok())
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidInput, "mapping outside a local object"))?;
        // SAFETY: published objects are immutable, and this handle keeps the file alive.
        unsafe { memmap2::MmapOptions::new().offset(self.window.start + range.start).len(length).map(&self.file) }
    }

    /// Reads the object from its start, with a position of its own.
    pub fn into_reader(self) -> LocalFileReader { LocalFileReader { local: self, position: 0 } }

    fn read_at(&self, buf: &mut [u8], position: u64) -> std::io::Result<usize> {
        let remaining = self.len().saturating_sub(position);
        let count = buf.len().min(usize::try_from(remaining).unwrap_or(usize::MAX));
        if count == 0 { return Ok(0); }
        #[cfg(unix)]
        return std::os::unix::fs::FileExt::read_at(&self.file, &mut buf[..count], self.window.start + position);
        #[cfg(windows)]
        return std::os::windows::fs::FileExt::seek_read(&self.file, &mut buf[..count], self.window.start + position);
    }
}

/// A local object read through `Read` and `Seek`, relative to the object's own start.
pub struct LocalFileReader { local: LocalFile, position: u64 }

impl LocalFileReader {
    /// Maps the given object-relative range under an existing reservation without moving the cursor.
    pub fn map_reserved_range(&self, range: Range<u64>, reservation: ReadReservation) -> std::io::Result<RetainedBytes> {
        let io_error = std::io::Error::other;
        reservation.check_range(&range).map_err(io_error)?;
        reservation.finish(Bytes::from_owner(self.local.map_range(range)?)).map_err(io_error)
    }
}

impl Read for LocalFileReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let count = self.local.read_at(buf, self.position)?;
        self.position += count as u64;
        Ok(count)
    }
}

impl Seek for LocalFileReader {
    fn seek(&mut self, position: SeekFrom) -> std::io::Result<u64> {
        let target = match position {
            SeekFrom::Start(offset) => Some(offset),
            SeekFrom::End(offset) => self.local.len().checked_add_signed(offset),
            SeekFrom::Current(offset) => self.position.checked_add_signed(offset),
        };
        self.position = target.ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidInput, "seek before the start of a local object"))?;
        Ok(self.position)
    }
}
