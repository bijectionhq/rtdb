use std::{io::{Read, Seek, SeekFrom}, ops::Range, path::Path, sync::Arc};

use async_trait::async_trait;
use bytes::Bytes;
use rtdb_columnar::page_layout::ObjectForm;
use crate::UnitName;
use rtdb_store::ExpectedObject;
use rtdb_types::store::{Error, ObjectKey, Result};

use crate::storage::{AppleSync, ReservedReads, ledger::StoreLedgerRevision};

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
    pub seal: rtdb_types::kernel::UnitSeal,
    pub pages: u32,
}

/// The retained and temporary buffers of an object read, excluding provider transport metadata.
pub struct ObjectReadAllocation {
    pub retained_bytes: usize,
    pub scratch_bytes: usize,
}

pub fn reserve_read(length: usize, allocation: ObjectReadAllocation, reserve: impl Fn(usize) -> Result<Arc<rtdb_types::MemoryReservation>>) -> Result<ReadReservation> {
    let retained = reserve(allocation.retained_bytes)?;
    let scratch = (allocation.scratch_bytes > 0).then(|| reserve(allocation.scratch_bytes)).transpose()?;
    Ok(ReadReservation::funded(length, retained, scratch))
}

pub struct ReadReservation {
    length: usize,
    retention: Arc<dyn Send + Sync>,
    retained_bytes: usize,
    scratch: Option<(usize, Arc<rtdb_types::MemoryReservation>)>,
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
    pub version: Option<rtdb_types::PhysicalObjectVersion>,
    pub ranges: Vec<ScanRange>,
    pub query_memory: Option<Arc<rtdb_types::MemoryBudget>>,
}

pub type ScanSink = Box<dyn FnMut(Range<u64>, RetainedBytes) -> Result<()> + Send>;

pub struct ScanFetch {
    pub key: ObjectKey,
    pub length: u64,
    pub version: Option<rtdb_types::PhysicalObjectVersion>,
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
    pub fn funded(length: usize, retained: Arc<rtdb_types::MemoryReservation>, scratch: Option<Arc<rtdb_types::MemoryReservation>>) -> Self {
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
    pub fn scratch_read(&self, length: usize, allocation: ObjectReadAllocation) -> Result<Self> {
        let required = allocation.retained_bytes.checked_add(allocation.scratch_bytes)
            .filter(|_| allocation.retained_bytes >= length);
        let (_, charge) = self.scratch.as_ref().filter(|(bytes, _)| required.is_some_and(|required| required <= *bytes))
            .ok_or_else(|| Error::Closed("Nested read exceeds its scratch reservation".into()))?;
        let scratch = (allocation.scratch_bytes > 0).then(|| (allocation.scratch_bytes, Arc::clone(charge)));
        Ok(Self { length, retention: Arc::clone(charge) as Arc<dyn Send + Sync>, retained_bytes: allocation.retained_bytes, scratch })
    }

    /// Admits an independent nested read in the same budget as this read's scratch.
    pub fn try_fund_additional_read(&self, length: usize, allocation: ObjectReadAllocation) -> Option<Self> {
        if allocation.retained_bytes < length { return None; }
        let (_, prior) = self.scratch.as_ref()?;
        let budget = prior.budget();
        let retained = budget.try_reserve(allocation.retained_bytes)?;
        let scratch = budget.try_reserve(allocation.scratch_bytes)?;
        Some(Self::funded(length, retained, Some(scratch)))
    }

    /// Transfers scratch capacity to a nested read whose bytes are temporary to this read.
    pub fn take_scratch_read(&mut self, length: usize, allocation: ObjectReadAllocation) -> Result<Self> {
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

    /// Keeps output and temporary charges alive in provider tasks admitted while polling this read.
    pub async fn retaining_io<T>(&self, work: impl std::future::Future<Output = T>) -> T {
        let owner: Arc<dyn Send + Sync> = match &self.scratch {
            Some((_, scratch)) => Arc::new((Arc::clone(&self.retention), Arc::clone(scratch))),
            None => Arc::clone(&self.retention),
        };
        crate::storage::IoRegion::retaining(owner, work).await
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
    pub fn finish_sharing(self, bytes: RetainedBytes) -> Result<RetainedBytes> {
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
    pub fn discard_prefix(mut self, bytes: usize) -> Self {
        self.bytes = self.bytes.slice(bytes..);
        self
    }
}

#[async_trait]
pub trait ObjectStore: rtdb_store::ObjectStore {
    /// Whether physical transfers already acquire provider capacity.
    fn has_provider_admission(&self) -> bool { false }
    /// The durability policy used for local filesystem syncs on Apple platforms.
    fn apple_sync(&self) -> AppleSync { AppleSync::Full }
    /// Retains local recovery media while startup opens its checkpoint and replica cursor.
    async fn recovery_hold(&self) -> rtdb_types::Result<Option<Arc<dyn Send + Sync>>> { Ok(None) }
    /// This store's part in physical reclamation; `None` reclaims nothing.
    fn retirement(&self) -> Option<&dyn crate::storage::retirement::Retirement> { None }
    fn local_erasure_custody(&self) -> Option<&Arc<crate::storage::sealing::LocalErasureCustody>> { None }
    async fn require_erasure_catalog(&self, _cut: Option<rtdb_types::CatalogCut>) -> rtdb_types::Result<()> { Ok(()) }
    /// Published checkpoint files survive a process restart on the same storage.
    fn syncs_checkpoints(&self) -> bool { false }
    /// This store's part in the catalog's lifetime; `None` grants no custody and releases at once.
    fn catalog_authority(&self) -> Option<&dyn crate::storage::catalog_authority::CatalogAuthority> { None }
    /// This store's part in search; `None` stages nothing.
    fn search_staging(&self) -> Option<&dyn crate::storage::search_staging::SearchStaging> { None }
    /// This store's provider publications; `None` publishes no provider version.
    fn provider_publication(&self) -> Option<&dyn crate::storage::provider_publication::ProviderPublication> { None }
    /// Fills this node's cache with `key` from a zone peer where the cache holds none of it, before a read that
    /// will read the whole object in ranges. Only a copy whose stored bytes match `expected` is kept; a store with no
    /// such tiers does nothing.
    async fn prefetch_sealed(&self, _key: &ObjectKey, _expected: &ExpectedObject) -> Result<()> { Ok(()) }
    /// This store's reads into memory the caller has already charged.
    fn reserved_reads(&self) -> &dyn ReservedReads;
    fn into_reserved_reads(self: Arc<Self>) -> Arc<dyn ReservedReads>;
    async fn latest_ledger_revision(&self, base: &ObjectKey) -> Result<Option<u64>> {
        Ok(self
            .list(Some(base))
            .await?
            .iter()
            .filter_map(|object| StoreLedgerRevision::parse(base.as_str(), object.key.as_str()))
            .max())
    }
    /// Publishes the unit `name`: a data file, catalog page or derived artefact, laid out in pages as `form` declares.
    /// A sealing store seals it first; a leaf stores the bytes as given, through [`crate::storage::raw_unit`].
    async fn put_unit(&self, name: &UnitName, form: ObjectForm, bytes: Bytes) -> Result<StoredUnit>;
    async fn put_unit_file(&self, name: &UnitName, form: ObjectForm, source: &Path) -> Result<StoredUnit>;
    /// Drops any copy of the object held on this node, leaving the remote object untouched.
    async fn forget(&self, _key: &ObjectKey) -> Result<()> { Ok(()) }
    /// The object as a file on this node's disk, for a reader that maps it rather than holding its bytes; `None` where the store keeps no local file.
    async fn local_file(&self, _key: &ObjectKey) -> Result<Option<LocalFile>> { Ok(None) }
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
