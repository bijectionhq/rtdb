use crate::reclaim::{
    Settled,
    deletion::{ConfirmedDeletion, GrantedDeletion},
    kernel::DatabaseId,
    ledger::{Ledger, ReclamationLedger, StoreLedgerRevision},
};
use crate::sealing::{cipher::Cipher, unit_store::UnitName};
use crate::{AppleSync, Error, IoRegion, ReservedReads, Result};
use async_trait::async_trait;
use rtdb_format::page_layout::ObjectForm;
use bytes::Bytes;
use parking_lot::RwLock;
use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom, Write};
use std::ops::Range;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, OnceLock};

/// The key home's top-level directory. No data-store key names it, so no store, read tier, replica, peer or disk
/// cache can be handed key material.
pub const KEY_HOME_PREFIX: &str = "keys";

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct ObjectKey(String);

impl ObjectKey {
    pub fn new(key: impl Into<String>) -> Result<Self> {
        let key = key.into();
        if key.is_empty() || key.contains('\\') || key.contains('\0')
            || key.split('/').any(|part| part.is_empty() || part == "." || part == "..")
            || Path::new(&key).components().any(|component| !matches!(component, Component::Normal(_)))
            || key.split('/').any(|part| part == ".tmp")
            || key.split('/').next() == Some(KEY_HOME_PREFIX)
        {
            return Err(Error::InvalidKey(key));
        }
        Ok(Self(key))
    }

    pub fn as_str(&self) -> &str { &self.0 }

    pub fn is_under(&self, directory: &ObjectKey) -> bool {
        self == directory || self.0.strip_prefix(&directory.0).is_some_and(|suffix| suffix.starts_with('/'))
    }
}

impl std::fmt::Display for ObjectKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { self.0.fmt(f) }
}

/// What a write requires of the object its key holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Precondition {
    /// The key holds no object: a claim, which a second writer loses even with the same bytes.
    Absent,
    /// The key holds no object or exactly these bytes: an immutable publication, which a retry repeats.
    AbsentOrIdentical,
}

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

impl StoredUnit {
    /// The publication record of what the unit is sealed under.
    pub fn sealed_under(&self) -> Option<rtdb_format::log::proto::publication::SealedUnder> {
        rtdb_format::sealed_under(self.sealed.map(|sealed| (sealed.seal, sealed.pages)))
    }
}

pub(crate) fn sha256(bytes: &[u8]) -> [u8; 32] {
    let mut digest = [0; 32];
    digest.copy_from_slice(ring::digest::digest(&ring::digest::SHA256, bytes).as_ref());
    digest
}

/// What a catalog records of a published object: the digest of its bytes as stored and, where it records it, its
/// plaintext length.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExpectedObject {
    pub sha256: [u8; 32],
    pub length: Option<u64>,
}

pub(crate) fn digest_mismatch(key: &ObjectKey) -> Error {
    Error::CorruptUnit { key: key.to_string(), reason: "the object does not match the digest its reader expects".into() }
}

pub(crate) fn file_sha256(path: &Path) -> Result<([u8; 32], u64)> {
    let mut file = File::open(path).map_err(|error| Error::io(path, error))?;
    let mut context = ring::digest::Context::new(&ring::digest::SHA256);
    let mut buffer = vec![0; 1 << 20];
    let mut length = 0;
    loop {
        let read = file.read(&mut buffer).map_err(|error| Error::io(path, error))?;
        if read == 0 { break; }
        context.update(&buffer[..read]);
        length += read as u64;
    }
    let mut digest = [0; 32];
    digest.copy_from_slice(context.finish().as_ref());
    Ok((digest, length))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredObject {
    pub key: ObjectKey,
    pub size: u64,
}

pub fn strong_entity_tag(tag: &str) -> bool {
    tag.strip_prefix('"').and_then(|tag| tag.strip_suffix('"')).is_some_and(|value| {
        !value.is_empty() && value != "*"
            && value.bytes().all(|byte| byte.is_ascii_graphic() && !matches!(byte, b'"' | b'\\' | b','))
    })
}

/// Metadata or bytes and the physical version named by the same provider response.
pub struct ObjectObservation<T> {
    pub value: T,
    pub version: Option<rtdb_types::PhysicalObjectVersion>,
}

/// Reads the provider's current hold on a specific physical version.
#[async_trait]
pub trait ObjectVersionHold: Send + Sync {
    async fn require_held(&self, key: &ObjectKey, version: &rtdb_types::PhysicalObjectVersion)
        -> rtdb_types::Result<()>;

    /// Observes length, physical version and active hold in the same provider response.
    async fn observe_held_current(&self, key: &ObjectKey)
        -> rtdb_types::Result<(u64, rtdb_types::PhysicalObjectVersion)>;
}

/// The retained and temporary buffers of an object read, excluding provider transport metadata.
pub struct ObjectReadAllocation {
    pub retained_bytes: usize,
    pub scratch_bytes: usize,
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

#[derive(Clone, Debug)]
pub struct FrameRange {
    pub range: Range<u64>,
    pub digest: [u8; 32],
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
    pub query_memory: Option<Arc<rtdb_columnar::MemoryBudget>>,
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
        crate::IoRegion::retaining(owner, work).await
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
    pub(crate) fn share(&self) -> Self { Self { bytes: self.bytes.clone(), _retention: Arc::clone(&self._retention) } }
    /// Part of the bytes, keeping the charge of all of them.
    pub(crate) fn slice(&self, range: Range<usize>) -> Self { Self { bytes: self.bytes.slice(range), _retention: Arc::clone(&self._retention) } }
    pub(crate) fn discard_prefix(mut self, bytes: usize) -> Self {
        self.bytes = self.bytes.slice(bytes..);
        self
    }
}

#[async_trait]
pub trait ObjectStore: Send + Sync {
    /// Whether physical transfers already acquire provider capacity.
    fn has_provider_admission(&self) -> bool { false }
    /// The durability policy used for local filesystem syncs on Apple platforms.
    fn apple_sync(&self) -> AppleSync {
        self.local_maintenance_store().map_or(AppleSync::Full, LocalStore::apple_sync)
    }
    fn local_maintenance_store(&self) -> Option<&LocalStore> { None }
    /// This store's part in physical reclamation; `None` reclaims nothing.
    fn reclamation(&self) -> Option<&dyn crate::reclaim::Reclamation> { None }
    fn local_erasure_custody(&self) -> Option<&Arc<crate::sealing::LocalErasureCustody>> { None }
    async fn require_erasure_catalog(&self, _cut: Option<rtdb_types::CatalogCut>) -> rtdb_types::Result<()> { Ok(()) }
    /// Published checkpoint files survive a process restart on the same storage.
    fn syncs_checkpoints(&self) -> bool { false }
    /// This store's part in the catalog's lifetime; `None` grants no custody and releases at once.
    fn catalog_authority(&self) -> Option<&dyn crate::catalog_authority::CatalogAuthority> { None }
    /// This store's part in search; `None` stages nothing.
    fn search_staging(&self) -> Option<&dyn crate::search_staging::SearchStaging> { None }
    /// This store's provider publications; `None` publishes no provider version.
    fn provider_publication(&self) -> Option<&dyn crate::provider_publication::ProviderPublication> { None }
    async fn head(&self, key: &ObjectKey) -> Result<StoredObject>;
    /// Reads current metadata for the key from the backing provider.
    /// The default is suitable when `head` already obtains current provider metadata.
    /// Store wrappers must forward this request to the wrapped store's `head_fresh`.
    /// A missing key returns `Error::MissingObject`.
    async fn head_fresh(&self, key: &ObjectKey) -> Result<StoredObject> { self.head(key).await }
    /// A fresh metadata read, with a provider version when the store can observe one.
    async fn observe_head(&self, key: &ObjectKey) -> Result<ObjectObservation<StoredObject>> {
        Ok(ObjectObservation { value: self.head_fresh(key).await?, version: None })
    }
    /// Reads an object's bytes as `read` asks; see [`ObjectRead`] for what each variant may be served from.
    async fn read_object(&self, key: &ObjectKey, read: ObjectRead<'_>) -> Result<Bytes>;
    /// Reads bytes with the physical version from the response supplying them, where the store can identify it.
    async fn observe_object(&self, key: &ObjectKey, read: ObservedRead) -> Result<ObjectObservation<Bytes>> {
        unobserved(self, key, read).await
    }
    /// Shims while callers move to [`ObjectStore::read_object`]; removed once none remain.
    async fn get(&self, key: &ObjectKey) -> Result<Bytes> { self.read_object(key, ObjectRead::Whole).await }
    async fn get_expecting(&self, key: &ObjectKey, sha256: &[u8; 32]) -> Result<Bytes> { self.read_object(key, ObjectRead::Expecting(sha256)).await }
    async fn get_expecting_sealed(&self, key: &ObjectKey, expected: &ExpectedObject) -> Result<Bytes> { self.read_object(key, ObjectRead::Sealed(expected)).await }
    async fn get_fresh(&self, key: &ObjectKey) -> Result<Bytes> { self.read_object(key, ObjectRead::Fresh).await }
    async fn get_fresh_exact(&self, key: &ObjectKey, length: usize) -> Result<Bytes> { self.read_object(key, ObjectRead::FreshExact(length)).await }
    async fn observe_fresh_exact(&self, key: &ObjectKey, length: usize) -> Result<ObjectObservation<Bytes>> { self.observe_object(key, ObservedRead::Exact(length)).await }
    async fn get_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<Bytes> { self.read_object(key, ObjectRead::Range(range)).await }
    async fn observe_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<ObjectObservation<Bytes>> { self.observe_object(key, ObservedRead::Range(range)).await }
    /// Fills this node's cache with `key` from a zone peer where the cache holds none of it, before a read that
    /// will read the whole object in ranges. Only a copy whose stored bytes match `expected` is kept; a store with no
    /// such tiers does nothing.
    async fn prefetch_sealed(&self, _key: &ObjectKey, _expected: &ExpectedObject) -> Result<()> { Ok(()) }
    /// This store's reads into memory the caller has already charged.
    fn reserved_reads(&self) -> &dyn ReservedReads;
    fn into_reserved_reads(self: Arc<Self>) -> Arc<dyn ReservedReads>;
    /// The object's size and its last `length` bytes, or all of it where it is shorter.
    /// A provider that can answer both in one request overrides this; the default asks for the size first.
    async fn get_tail(&self, key: &ObjectKey, length: u64) -> Result<(u64, Bytes)> {
        let size = self.head(key).await?.size;
        Ok((size, self.read_object(key, ObjectRead::Range(size.saturating_sub(length)..size)).await?))
    }

    /// Writes `bytes` at `key` if the key's current object meets `precondition`; a key that fails it reports
    /// [`Error::ConflictingObject`]. Returns the provider version of the object the key now holds, where it has one.
    async fn write(&self, key: &ObjectKey, bytes: Bytes, precondition: Precondition)
        -> Result<Option<rtdb_types::PhysicalObjectPublication>>;
    /// Publishes an immutable object, accepting an identical existing object as a completed retry.
    async fn put(&self, key: &ObjectKey, bytes: Bytes) -> Result<()> {
        self.write(key, bytes, Precondition::AbsentOrIdentical).await.map(drop)
    }
    async fn latest_ledger_revision(&self, base: &ObjectKey) -> Result<Option<u64>> {
        Ok(self
            .list(Some(base))
            .await?
            .iter()
            .filter_map(|object| StoreLedgerRevision::parse(base.as_str(), object.key.as_str()))
            .max())
    }
    async fn put_file(&self, key: &ObjectKey, source: &Path) -> Result<()>;
    async fn put_file_with_publication(&self, key: &ObjectKey, source: &Path) -> Result<Option<rtdb_types::PhysicalObjectPublication>> {
        self.put_file(key, source).await?;
        Ok(None)
    }
    /// Publishes the unit `name`: a data file, catalog page or derived artefact, laid out in pages as `form` declares.
    /// A sealing store seals it first; a leaf stores the bytes as given, through [`crate::raw_unit`].
    async fn put_unit(&self, name: &UnitName, form: ObjectForm, bytes: Bytes) -> Result<StoredUnit>;
    async fn put_unit_file(&self, name: &UnitName, form: ObjectForm, source: &Path) -> Result<StoredUnit>;
    /// Returns the object names reported under a directory, ordered lexicographically.
    /// A listing may observe concurrent writes or deletions while enumerating the names.
    async fn list(&self, directory: Option<&ObjectKey>) -> Result<Vec<StoredObject>>;
    async fn delete(&self, key: &ObjectKey) -> Result<()>;
    /// Drops any copy of the object held on this node, leaving the remote object untouched.
    async fn forget(&self, _key: &ObjectKey) -> Result<()> { Ok(()) }
    /// The object as a file on this node's disk, for a reader that maps it rather than holding its bytes; `None` where the store keeps no local file.
    async fn local_file(&self, _key: &ObjectKey) -> Result<Option<LocalFile>> { Ok(None) }

    async fn copy(&self, source: &ObjectKey, destination: &ObjectKey) -> Result<()> {
        self.put(destination, self.read_object(source, ObjectRead::Whole).await?).await
    }
}

/// One read of an object's bytes, and the tiers it may be served from.
/// A cached read may be served by any tier the store reads through; a fresh read bypasses every node-local cache and
/// leaves no durable copy behind. A digest check names a cached read: a fresh read has no copy to doubt.
#[derive(Clone, Debug)]
pub enum ObjectRead<'a> {
    /// The whole object, cached.
    Whole,
    /// The whole object, cached, whose bytes as this store returns them hash to the digest.
    /// A store that reads through a cache discards a cached or peer-served copy that does not match and reads the
    /// provider; only a read that names its digest may be served by a peer.
    Expecting(&'a [u8; 32]),
    /// The whole object, cached, whose bytes as stored, before any opening, hash to the digest a catalog entry records.
    /// A store that reads through tiers checks the stored bytes before it opens them, wherever they come from, and drops
    /// a copy that does not match for the next tier; a store that checks nothing says why at its `read_object`.
    Sealed(&'a ExpectedObject),
    /// Exactly the half-open byte range, cached; an unavailable range is an error.
    Range(Range<u64>),
    /// The whole object, without creating or trusting a node-local durable cache copy.
    /// A wrapper forwards it across any cache boundary.
    Fresh,
    /// A fresh read of an immutable object that must be exactly `length` bytes.
    /// Providers with response metadata can validate the size and read the body in one operation.
    FreshExact(usize),
}

/// A read whose response names the physical version that supplied its bytes.
#[derive(Clone, Debug)]
pub enum ObservedRead {
    /// Exactly the expected full object length.
    Exact(usize),
    /// Exactly the half-open range.
    Range(Range<u64>),
}

/// [`ObjectRead::Expecting`] for a store whose tiers check no digest: a whole read, checked here.
pub async fn read_expecting<S: ObjectStore + ?Sized>(store: &S, key: &ObjectKey, sha256: &[u8; 32]) -> Result<Bytes> {
    let bytes = store.read_object(key, ObjectRead::Whole).await?;
    if self::sha256(&bytes) != *sha256 { return Err(digest_mismatch(key)); }
    Ok(bytes)
}

/// [`ObjectRead::FreshExact`] for a store whose provider cannot check the size in the same response.
pub async fn read_fresh_exact<S: ObjectStore + ?Sized>(store: &S, key: &ObjectKey, length: usize) -> Result<Bytes> {
    if store.head_fresh(key).await?.size != length as u64 {
        return Err(wrong_size(key, length));
    }
    let bytes = store.read_object(key, ObjectRead::Fresh).await?;
    if bytes.len() != length { return Err(wrong_size(key, length)); }
    Ok(bytes)
}

/// An [`ObservedRead`] for a store that can identify no physical version: the matching [`ObjectRead`], unversioned.
pub async fn unobserved<S: ObjectStore + ?Sized>(store: &S, key: &ObjectKey, read: ObservedRead) -> Result<ObjectObservation<Bytes>> {
    let value = match read {
        ObservedRead::Exact(length) => store.read_object(key, ObjectRead::FreshExact(length)).await?,
        ObservedRead::Range(range) => store.read_object(key, ObjectRead::Range(range)).await?,
    };
    Ok(ObjectObservation { value, version: None })
}

pub(crate) fn wrong_size(key: &ObjectKey, length: usize) -> Error {
    Error::ImmutableLength { key: key.to_string(), length }
}

#[derive(Default)]
pub struct MemoryStore {
    objects: RwLock<BTreeMap<ObjectKey, Bytes>>,
    reclamation: OnceLock<Ledger>,
}

fn checked_range(key: &ObjectKey, range: Range<u64>, length: u64) -> Result<Range<usize>> {
    if range.start > range.end || range.end > length || range.end > usize::MAX as u64 {
        return Err(Error::InvalidRange {
            key: key.to_string(), start: range.start, end: range.end, length,
        });
    }
    Ok(range.start as usize..range.end as usize)
}

#[async_trait]
impl ObjectStore for MemoryStore {
    fn search_staging(&self) -> Option<&dyn crate::search_staging::SearchStaging> { Some(self) }
    fn reserved_reads(&self) -> &dyn ReservedReads { self }
    fn into_reserved_reads(self: std::sync::Arc<Self>) -> std::sync::Arc<dyn ReservedReads> { self }
    fn reclamation(&self) -> Option<&dyn crate::reclaim::Reclamation> { Some(self) }
    async fn head(&self, key: &ObjectKey) -> Result<StoredObject> {
        let objects = self.objects.read();
        let bytes = objects.get(key).ok_or_else(|| Error::MissingObject(key.to_string()))?;
        Ok(StoredObject { key: key.clone(), size: bytes.len() as u64 })
    }

    /// Memory has no cache to bypass, and the catalog digest is checked by the sealing layer above, which holds the
    /// read tiers: every whole read returns the stored bytes.
    async fn read_object(&self, key: &ObjectKey, read: ObjectRead<'_>) -> Result<Bytes> {
        let bytes = self.objects.read().get(key).cloned().ok_or_else(|| Error::MissingObject(key.to_string()))?;
        match read {
            ObjectRead::Whole | ObjectRead::Sealed(_) | ObjectRead::Fresh => Ok(bytes),
            ObjectRead::Expecting(sha256) => {
                if self::sha256(&bytes) != *sha256 { return Err(digest_mismatch(key)); }
                Ok(bytes)
            }
            ObjectRead::FreshExact(length) => {
                if bytes.len() != length { return Err(wrong_size(key, length)); }
                Ok(bytes)
            }
            ObjectRead::Range(range) => Ok(bytes.slice(checked_range(key, range, bytes.len() as u64)?)),
        }
    }

    async fn write(&self, key: &ObjectKey, bytes: Bytes, precondition: Precondition)
        -> Result<Option<rtdb_types::PhysicalObjectPublication>> {
        let mut objects = self.objects.write();
        match (objects.get(key), precondition) {
            (Some(existing), Precondition::AbsentOrIdentical) if existing == &bytes => Ok(None),
            (Some(_), _) => Err(Error::ConflictingObject(key.to_string())),
            (None, _) => { objects.insert(key.clone(), bytes); Ok(None) }
        }
    }

    async fn latest_ledger_revision(&self, base: &ObjectKey) -> Result<Option<u64>> {
        let first = ObjectKey::new(format!("{base}/0000000000000000"))?;
        let last = ObjectKey::new(format!("{base}/ffffffffffffffff"))?;
        Ok(self
            .objects
            .read()
            .range(first..=last)
            .rev()
            .find_map(|(key, _)| StoreLedgerRevision::parse(base.as_str(), key.as_str())))
    }

    async fn put_file(&self, key: &ObjectKey, source: &Path) -> Result<()> {
        let bytes = tokio::fs::read(source).await.map_err(|error| Error::io(source, error))?;
        self.put(key, Bytes::from(bytes)).await
    }
    async fn put_unit(&self, name: &UnitName, _form: ObjectForm, bytes: Bytes) -> Result<StoredUnit> { crate::raw_unit::put(self, name, bytes).await }
    async fn put_unit_file(&self, name: &UnitName, _form: ObjectForm, source: &Path) -> Result<StoredUnit> { crate::raw_unit::put_file(self, name, source).await }

    async fn list(&self, directory: Option<&ObjectKey>) -> Result<Vec<StoredObject>> {
        Ok(self.objects.read().iter()
            .filter(|(key, _)| directory.is_none_or(|directory| key.is_under(directory)))
            .map(|(key, value)| StoredObject { key: key.clone(), size: value.len() as u64 }).collect())
    }

    async fn delete(&self, key: &ObjectKey) -> Result<()> {
        self.objects.write().remove(key);
        Ok(())
    }
}

#[async_trait::async_trait]
impl crate::search_staging::SearchStaging for MemoryStore {
    async fn search_staging_owner(&self) -> rtdb_types::Result<Option<rtdb_format::search_manifest::SearchStagingOwner>> { Ok(None) }
}

impl ReservedReads for MemoryStore {
    // The map hands readers owned bytes before the atomic removal.
    fn permits_shared_read_cache(&self) -> bool { true }
}

#[async_trait]
impl crate::reclaim::Reclamation for MemoryStore {
    fn open_ledger(
        &self,
        database: DatabaseId,
        cipher: Arc<Cipher>,
    ) -> rtdb_types::Result<ReclamationLedger> {
        let ledger = self.reclamation.get_or_init(Ledger::memory).clone();
        Ok(ReclamationLedger::new(ledger, database, cipher))
    }

    async fn reclaim_unreachable_object(&self, key: &ObjectKey) -> Result<bool> {
        self.delete(key).await?;
        Ok(true)
    }
    async fn delete_granted(&self, deletion: GrantedDeletion) -> Result<ConfirmedDeletion> {
        let key = deletion.key();
        let outcome = if self.objects.write().remove(key).is_some() {
            Settled::Deleted
        } else {
            Settled::ConclusivelyAbsent
        };
        Ok(deletion.confirm(outcome))
    }
}

/// An object's bytes held open on this node's disk: a window of an open file, which keeps its contents through a concurrent delete.
pub struct LocalFile { file: std::fs::File, window: Range<u64> }

impl LocalFile {
    /// The whole of an object file.
    pub(crate) fn whole(file: std::fs::File) -> std::io::Result<Self> {
        let length = file.metadata()?.len();
        Ok(Self { file, window: 0..length })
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

pub struct LocalStore {
    root: Arc<PathBuf>,
    io: Arc<IoRegion>,
    catalog: Option<Arc<crate::local_catalog::LocalCatalogLedger>>,
    mapped: Arc<parking_lot::Mutex<MappedObjects>>,
    segments: Arc<crate::segments::Segments>,
    apple_sync: AppleSync,
}

/// The mappings of every local store on one root, so that removing an object through any of them releases its mapping.
fn root_mappings(root: &Path) -> Arc<parking_lot::Mutex<MappedObjects>> {
    static ROOTS: std::sync::LazyLock<parking_lot::Mutex<HashMap<PathBuf, std::sync::Weak<parking_lot::Mutex<MappedObjects>>>>> =
        std::sync::LazyLock::new(Default::default);
    let mut roots = ROOTS.lock();
    roots.retain(|_, mapped| mapped.strong_count() > 0);
    if let Some(mapped) = roots.get(root).and_then(std::sync::Weak::upgrade) { return mapped; }
    let mapped = Arc::default();
    roots.insert(root.to_path_buf(), Arc::downgrade(&mapped));
    mapped
}

/// How many local objects stay mapped for scan reads at once.
const MAPPED_OBJECT_LIMIT: usize = 512;

/// Read-only mappings of local objects, shared between scan reads so that a read does not open and map its file again.
/// Every use compares the file's identity with the mapped one, so a removed or replaced object is never read through an older mapping.
/// The mappings are not charged to a memory budget: they are read-only and file-backed, so their resident pages are clean
/// page cache that the kernel reclaims under pressure without writeback and shares with every other reader of the file,
/// whereas a budget bounds the allocations the kernel cannot take back.
/// What a mapping does hold is address space and, once its file is removed, that file's disk blocks, which is what
/// `MAPPED_OBJECT_LIMIT` and the sweep bound.
#[derive(Default)]
struct MappedObjects {
    entries: HashMap<PathBuf, MappedObject>,
    clock: u64,
    swept: Option<tokio::time::Instant>,
}

/// The least time between two checks of every mapped object's file.
const MAPPED_OBJECT_SWEEP: std::time::Duration = std::time::Duration::from_secs(1);

struct MappedObject {
    map: Arc<memmap2::Mmap>,
    identity: FileIdentity,
    used: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct FileIdentity {
    device: u64,
    inode: u64,
    length: u64,
    modified: Option<std::time::SystemTime>,
}

impl FileIdentity {
    fn of(metadata: &fs::Metadata) -> Self {
        #[cfg(unix)]
        let (device, inode) = { use std::os::unix::fs::MetadataExt; (metadata.dev(), metadata.ino()) };
        #[cfg(not(unix))]
        let (device, inode) = (0, 0);
        Self { device, inode, length: metadata.len(), modified: metadata.modified().ok() }
    }
}

impl MappedObjects {
    fn evict(&mut self, path: &Path) -> Option<MappedObject> { self.entries.remove(path) }

    fn get(&mut self, path: &Path, identity: FileIdentity) -> Option<Arc<memmap2::Mmap>> {
        self.clock += 1;
        let clock = self.clock;
        let entry = self.entries.get_mut(path)?;
        if entry.identity != identity { return None; }
        entry.used = clock;
        Some(Arc::clone(&entry.map))
    }
}

/// A slice of a shared object mapping.
struct MappedSlice {
    map: Arc<memmap2::Mmap>,
    range: Range<usize>,
}

impl AsRef<[u8]> for MappedSlice {
    fn as_ref(&self) -> &[u8] { &self.map[self.range.clone()] }
}

/// The object's current mapping and length; an empty object has no mapping.
fn mapped_object(mapped: &parking_lot::Mutex<MappedObjects>, path: &Path, key: &ObjectKey)
    -> Result<(Option<Arc<memmap2::Mmap>>, u64)> {
    let metadata = match fs::metadata(path) {
        Ok(metadata) => metadata,
        Err(error) => {
            let evicted = mapped.lock().entries.remove(path);
            drop(evicted);
            return Err(if error.kind() == std::io::ErrorKind::NotFound { Error::MissingObject(key.to_string()) } else { Error::io(path, error) });
        }
    };
    let identity = FileIdentity::of(&metadata);
    if identity.length == 0 { return Ok((None, 0)); }
    let hit = mapped.lock().get(path, identity);
    sweep_mappings(mapped);
    if let Some(map) = hit { return Ok((Some(map), identity.length)); }

    let file = open_object(path, key)?;
    let opened = FileIdentity::of(&file.metadata().map_err(|error| Error::io(path, error))?);
    if opened.length == 0 { return Ok((None, 0)); }
    // SAFETY: object files are published atomically and never modified in place; a replacement is a new file with its own identity.
    let map = Arc::new(unsafe { memmap2::Mmap::map(&file) }.map_err(|error| Error::io(path, error))?);
    remember_mapping(mapped, path, opened, Arc::clone(&map));
    Ok((Some(map), opened.length))
}

/// Releases, at most once per sweep interval, the mappings whose files were removed or replaced outside this store.
fn sweep_mappings(mapped: &parking_lot::Mutex<MappedObjects>) {
    let held: Vec<(PathBuf, FileIdentity)> = {
        let mut objects = mapped.lock();
        let due = objects.swept.is_none_or(|swept| swept.elapsed() >= MAPPED_OBJECT_SWEEP);
        if due { objects.swept = Some(tokio::time::Instant::now()); }
        if due { objects.entries.iter().map(|(path, entry)| (path.clone(), entry.identity)).collect() } else { Vec::new() }
    };
    if held.is_empty() { return; }
    let stale: Vec<PathBuf> = held.into_iter()
        .filter(|(path, identity)| fs::metadata(path).map_or(true, |metadata| FileIdentity::of(&metadata) != *identity))
        .map(|(path, _)| path).collect();
    let evicted: Vec<MappedObject> = {
        let mut objects = mapped.lock();
        stale.iter().filter_map(|path| objects.evict(path)).collect()
    };
    drop(evicted);
}

fn remember_mapping(mapped: &parking_lot::Mutex<MappedObjects>, path: &Path, identity: FileIdentity, map: Arc<memmap2::Mmap>) {
    let mut evicted = Vec::new();
    {
        let mut objects = mapped.lock();
        while objects.entries.len() >= MAPPED_OBJECT_LIMIT {
            let Some(oldest) = objects.entries.iter().min_by_key(|(_, entry)| entry.used).map(|(path, _)| path.clone()) else { break; };
            if let Some(entry) = objects.entries.remove(&oldest) { evicted.push(entry); }
        }
        objects.clock += 1;
        let used = objects.clock;
        evicted.extend(objects.entries.insert(path.to_path_buf(), MappedObject { map, identity, used }));
    }
    // Unmapping happens outside the lock.
    drop(evicted);
}

struct AdmittedFile {
    file: LocalFileReader,
    _admission: crate::io_region::IoAdmission,
}

/// Reads a checkpoint's immutable files on one admitted blocking worker.
pub struct LocalCheckpointReader<'a> {
    root: &'a Path,
    io: &'a IoRegion,
    segments: &'a crate::segments::Segments,
    lease: Option<&'a crate::ReadLease>,
}

impl LocalCheckpointReader<'_> {
    pub fn read(&self, key: &ObjectKey, memory: &Arc<rtdb_types::MemoryBudget>)
        -> rtdb_types::Result<RetainedBytes> {
        let _admission = self.io.admit()?;
        if let Some(lease) = self.lease { lease.check()?; }
        if let Some(member) = self.segments.open(key)? {
            let length = usize::try_from(member.len())
                .map_err(|_| Error::Task(format!("Checkpoint object {key} exceeds addressable memory")))?;
            let reservation = ReadReservation::funded(length, memory.reserve(length)?, None);
            let bytes = match self.lease {
                Some(lease) => lease.classify(member.read(key))?,
                None => member.read(key)?,
            };
            return Ok(reservation.finish(bytes)?);
        }
        let path = self.root.join(key.as_str());
        let opened = open_object(&path, key);
        let mut file = match self.lease {
            Some(lease) => lease.classify(opened)?,
            None => opened?,
        };
        let length = usize::try_from(file.metadata().map_err(|error| Error::io(&path, error))?.len())
            .map_err(|_| Error::Task(format!("Checkpoint object {key} exceeds addressable memory")))?;
        let reservation = ReadReservation::funded(length, memory.reserve(length)?, None);
        let bytes = read_local_exact(&mut file, &path, key, length)?;
        Ok(reservation.finish(bytes)?)
    }
}

impl LocalStore {
    pub fn root(&self) -> &Path { &self.root }

    pub(crate) fn io_region(&self) -> &Arc<IoRegion> { &self.io }

    /// Admits scratch writes for a local checkpoint until the batch finishes or is dropped.
    /// Returns no batch when the platform or descriptor limit precludes staging.
    pub async fn begin_checkpoint_publication(&self, terminal_name: fn(&str) -> bool) -> Result<Option<crate::LocalPublicationBatch<'_>>> {
        crate::LocalPublicationBatch::open(self, false, terminal_name).await
    }

    /// Admits a batch whose staged objects are published together as segment files.
    /// With `checkpoint-bench`, `RTDB_BENCH_SEGMENT_WRITEV=false` selects streaming writes for buffered members.
    /// `RTDB_BENCH_SEGMENT_PUBLISHERS` limits concurrent segment publications per process in that build.
    pub async fn begin_segment_publication(&self, terminal_name: fn(&str) -> bool) -> Result<Option<crate::LocalPublicationBatch<'_>>> {
        crate::LocalPublicationBatch::open(self, true, terminal_name).await
    }

    /// Reads a published local checkpoint under the caller's current recovery view.
    pub async fn read_checkpoint<T: Send + 'static>(
        &self, read: impl FnOnce(LocalCheckpointReader<'_>) -> rtdb_types::Result<T> + Send + 'static,
    ) -> rtdb_types::Result<T> {
        let io = self.io.clone();
        let segments = Arc::clone(&self.segments);
        let lease = IoRegion::current_read_lease();
        self.io.read(self.root.clone(), (), move |root, _| {
            Ok(read(LocalCheckpointReader { root, io: &io, segments: &segments, lease: lease.as_deref() }))
        }).await?
    }

    /// Opens a store with an independent I/O region; its owner calls `close_and_wait` before runtime shutdown.
    pub fn open(root: impl AsRef<Path>) -> Result<Self> {
        Self::open_in(root, IoRegion::new())
    }
    /// Shares a caller-owned I/O region with sibling stores; closing the region closes admission for every sibling.
    pub fn open_in(root: impl AsRef<Path>, io: Arc<IoRegion>) -> Result<Self> {
        let selected = Arc::new(root.as_ref().to_path_buf());
        let _operation = io.admit_read(selected.clone(), ())?;
        let root = selected.as_path();
        fs::create_dir_all(root).map_err(|err| Error::io(root, err))?;
        let root = fs::canonicalize(root).map_err(|err| Error::io(root, err))?;
        let mapped = root_mappings(&root);
        let segments = crate::segments::root_segments(&root);
        Ok(Self { root: Arc::new(root), io, catalog: None, mapped, segments, apple_sync: AppleSync::Full })
    }
    /// Selects the Apple platform sync policy for this store's durable file and directory flushes.
    pub fn with_apple_sync(mut self, apple_sync: AppleSync) -> Self {
        self.apple_sync = apple_sync;
        if let Some(catalog) = &self.catalog {
            self.catalog = Some(Arc::new(catalog.with_apple_sync(apple_sync)));
        }
        self
    }
    /// The durability policy used for local filesystem syncs on Apple platforms.
    pub fn apple_sync(&self) -> AppleSync { self.apple_sync }
    pub(crate) fn segments(&self) -> &Arc<crate::segments::Segments> { &self.segments }
    /// Joins the retirement and erasure ledger on a shared local filesystem.
    pub fn with_catalog_ledger(mut self, replica_epoch: rtdb_types::StorageEpoch, terminal_name: fn(&str) -> bool) -> Self {
        self.catalog = Some(Arc::new(crate::local_catalog::LocalCatalogLedger::new(self.root.clone(), replica_epoch, self.apple_sync, terminal_name)));
        self
    }
    /// Synchronizes an existing immutable object and its directory entries through the storage root.
    pub async fn sync_existing(&self, key: &ObjectKey) -> Result<()> {
        let apple_sync = self.apple_sync;
        let segments = Arc::clone(&self.segments);
        self.io.read(self.root.clone(), key.clone(), move |root, key| {
            check_key(key)?;
            let (path, file) = match segments.open(key)? {
                Some(member) => (member.path, member.file),
                None => { let path = root.join(key.as_str()); let file = open_object(&path, key)?; (path, file) }
            };
            crate::sync_file(&file, apple_sync).map_err(|error| Error::io(&path, error))?;
            sync_parents(&path, root, apple_sync)
        }).await
    }

    /// Retains local recovery media while startup opens its checkpoint and replica cursor.
    pub async fn hold_recovery_open(&self) -> rtdb_types::Result<Arc<dyn Send + Sync>> {
        let ledger = self.catalog.as_ref().ok_or_else(|| rtdb_types::Anomaly::unsupported(
            "rtdb.storage/recovery-hold", "This store has no local catalog ledger"))?.clone();
        Ok(Arc::new(self.io.read(ledger, "recovery-open", |ledger, _| Ok(ledger.hold_recovery_open())).await??))
    }

    /// Acquires exclusive recovery custody, or returns `None` while the gate is held.
    /// The last guard clone releases custody on drop.
    pub async fn try_lock_recovery_deletion(&self) -> rtdb_types::Result<Option<Arc<dyn Send + Sync>>> {
        let ledger = self.catalog.as_ref().ok_or_else(|| rtdb_types::Anomaly::unsupported(
            "rtdb.storage/recovery-hold", "This store has no local catalog ledger"))?.clone();
        let gate = self.io.read(ledger, "recovery-open", |ledger, _| Ok(ledger.try_lock_recovery_deletion())).await??;
        Ok(gate.map(|gate| Arc::new(gate) as Arc<dyn Send + Sync>))
    }

    /// Installs the erasure floor at `cut`; a catalog captured before it is refused from then on.
    pub async fn close_erasure_catalog(&self, cut: rtdb_types::CatalogCut) -> rtdb_types::Result<()> {
        let ledger = self.catalog.clone().ok_or_else(|| rtdb_types::Anomaly::unsupported(
            "rtdb.storage/erasure-catalog", "This store has no local catalog ledger"))?;
        self.io.read(ledger, cut, |ledger, &cut| Ok(ledger.close_erasure_admission(cut))).await?
    }

    pub async fn require_erasure_catalog(&self, cut: Option<rtdb_types::CatalogCut>) -> rtdb_types::Result<()> {
        let ledger = self.catalog.clone().ok_or_else(|| rtdb_types::Anomaly::unsupported(
            "rtdb.storage/erasure-catalog", "This store has no local catalog ledger"))?;
        self.io.read(ledger, cut, |ledger, &cut| Ok(ledger.require_erasure_admission(cut))).await?
    }

    pub async fn verifies_erasure_catalog(&self, cut: rtdb_types::CatalogCut) -> rtdb_types::Result<bool> {
        let ledger = self.catalog.clone().ok_or_else(|| rtdb_types::Anomaly::unsupported(
            "rtdb.storage/erasure-catalog", "This store has no local catalog ledger"))?;
        self.io.read(ledger, cut, |ledger, &cut| Ok(ledger.verifies_erasure_admission(cut))).await?
    }

    /// Rejects new work and joins this store's I/O region, including cancelled callers' blocking work.
    pub async fn close_and_wait(&self) { self.io.close_and_wait().await; }

    fn path(&self, key: &ObjectKey) -> PathBuf { self.root.join(key.as_str()) }

    #[cfg(test)]
    /// Durably writes `objects` as the segment `name` and registers its members.
    /// A key already stored with different bytes, as a file of its own or in another segment, is a conflict.
    pub(crate) async fn install_segment(&self, objects: BTreeMap<String, Bytes>) -> Result<()> {
        let root = Arc::clone(&self.root);
        let segments = Arc::clone(&self.segments);
        let apple_sync = self.apple_sync;
        self.io.run(move || {
            for (key, bytes) in &objects {
                let key = ObjectKey::new(key.clone())?;
                if let Some(member) = segments.open(&key)? { same_member_bytes(&member, &key, bytes)?; continue; }
                match fs::read(root.join(key.as_str())) {
                    Ok(existing) if existing != bytes.as_ref() => return Err(Error::ConflictingObject(key.to_string())),
                    Ok(_) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(Error::io(&root.join(key.as_str()), error)),
                }
            }
            let (encoded, index) = crate::pack::encode_pack(&objects, Vec::new(), 0);
            let directory = segments.directory();
            fs::create_dir_all(&directory).map_err(|error| Error::io(&directory, error))?;
            let temp_dir = root.join(".tmp");
            fs::create_dir_all(&temp_dir).map_err(|error| Error::io(&temp_dir, error))?;
            let mut upload = tempfile::NamedTempFile::new_in(&temp_dir).map_err(|error| Error::io(&temp_dir, error))?;
            upload.write_all(&encoded).map_err(|error| Error::io(upload.path(), error))?;
            crate::sync_file(upload.as_file(), apple_sync).map_err(|error| Error::io(upload.path(), error))?;
            let path = crate::segments::SegmentFile::first(&directory);
            upload.persist_noclobber(&path).map_err(|error| Error::io(&path, error.error))?;
            sync_publication_parents(&path, &root, apple_sync)?;
            segments.install(&[(path, index)])
        }).await
    }

    /// Copies to an explicit destination store, including a different filesystem root.
    /// Publication is immutable and accepts identical retries; both I/O regions retain admitted work through cancellation.
    /// Missing sources return MissingObject, different destination bytes return ConflictingObject, and either closed region returns Closed.
    /// An I/O or synchronization error can occur after the destination has been published.
    pub async fn copy_to(&self, source: &ObjectKey, destination: &LocalStore, key: &ObjectKey) -> Result<()> {
        check_key(source)?;
        let admission = self.io.admit_read(self.root.clone(), source.clone())?;
        let local = match self.segments.open(source)? {
            Some(member) => LocalFile { file: member.file, window: member.window },
            None => {
                let path = self.path(source);
                LocalFile::whole(open_object(&path, source)?).map_err(|error| Error::io(&path, error))?
            }
        };
        destination.publish_file(key, AdmittedFile { file: local.into_reader(), _admission: admission }).await
    }

    async fn publish_bytes(&self, key: &ObjectKey, bytes: Bytes, precondition: Precondition) -> Result<()> {
        let (root, path, key) = (self.root.clone(), self.path(key), key.clone());
        let catalog = self.catalog.clone();
        let apple_sync = self.apple_sync;
        let segments = Arc::clone(&self.segments);
        self.io
            .run_sized(bytes.len() as u64, move || {
                check_key(&key)?;
                if let Some(member) = segments.open(&key)? {
                    return match precondition {
                        Precondition::Absent => Err(Error::ConflictingObject(key.to_string())),
                        Precondition::AbsentOrIdentical => same_member_bytes(&member, &key, &bytes),
                    };
                }
                let parent = path
                    .parent()
                    .ok_or_else(|| Error::InvalidKey(key.to_string()))?;
                fs::create_dir_all(parent).map_err(|error| Error::io(parent, error))?;
                let temp_dir = root.join(".tmp");
                fs::create_dir_all(&temp_dir).map_err(|error| Error::io(&temp_dir, error))?;
                let mut upload = tempfile::NamedTempFile::new_in(&temp_dir)
                    .map_err(|error| Error::io(&temp_dir, error))?;
                upload
                    .write_all(&bytes)
                    .map_err(|error| Error::io(upload.path(), error))?;
                crate::sync_file(upload.as_file(), apple_sync)
                    .map_err(|error| Error::io(upload.path(), error))?;
                let _gate = match catalog.as_ref() {
                    Some(catalog) => catalog.publication_gate(&key)?,
                    None => None,
                };
                match upload.persist_noclobber(&path) {
                    Ok(_) => (),
                    Err(error) if error.error.kind() == std::io::ErrorKind::AlreadyExists => {
                        if precondition == Precondition::Absent {
                            return Err(Error::ConflictingObject(key.to_string()));
                        }
                        let existing = fs::read(&path).map_err(|error| Error::io(&path, error))?;
                        if existing.as_slice() != bytes.as_ref() {
                            return Err(Error::ConflictingObject(key.to_string()));
                        }
                    }
                    Err(error) => return Err(Error::io(&path, error.error)),
                }
                sync_publication_parents(&path, &root, apple_sync)
            })
            .await
    }

    async fn remove_in_region<T: Send + 'static>(
        &self,
        key: ObjectKey,
        confirmed: impl FnOnce() -> T + Send + 'static,
    ) -> Result<T> {
        check_key(&key)?;
        let path = self.path(&key);
        let root = self.root.clone();
        let mapped = Arc::clone(&self.mapped);
        let apple_sync = self.apple_sync;
        let segments = Arc::clone(&self.segments);
        self.io
            .run(move || {
                remove_object(&segments, &root, &key, &path, &mapped, apple_sync)?;
                Ok(confirmed())
            })
            .await
    }

    async fn publish_file(&self, key: &ObjectKey, input: AdmittedFile) -> Result<()> {
        let (root, path, key) = (Arc::clone(&self.root), self.path(key), key.clone());
        let catalog = self.catalog.clone();
        let apple_sync = self.apple_sync;
        let segments = Arc::clone(&self.segments);
        self.io.run(move || {
            let mut input = input;
            check_key(&key)?;
            if let Some(member) = segments.open(&key)? {
                return if member.same_as(&mut input.file)? { Ok(()) } else { Err(Error::ConflictingObject(key.to_string())) };
            }
            let parent = path.parent().ok_or_else(|| Error::InvalidKey(key.to_string()))?;
            fs::create_dir_all(parent).map_err(|error| Error::io(parent, error))?;
            let temp_dir = root.join(".tmp");
            fs::create_dir_all(&temp_dir).map_err(|error| Error::io(&temp_dir, error))?;
            let mut upload = tempfile::NamedTempFile::new_in(&temp_dir).map_err(|error| Error::io(&temp_dir, error))?;
            std::io::copy(&mut input.file, &mut upload).map_err(|error| Error::io(upload.path(), error))?;
            crate::sync_file(upload.as_file(), apple_sync).map_err(|error| Error::io(upload.path(), error))?;
            let _gate = match catalog.as_ref() {
                Some(catalog) => catalog.publication_gate(&key)?,
                None => None,
            };
            install_local_file(upload, &path, &key)?;
            sync_publication_parents(&path, &root, apple_sync)
        }).await
    }
}

fn open_object(path: &Path, key: &ObjectKey) -> Result<File> {
    File::open(path).map_err(|error| {
        if error.kind() == std::io::ErrorKind::NotFound { Error::MissingObject(key.to_string()) }
        else { Error::io(path, error) }
    })
}

fn read_local_exact(file: &mut File, path: &Path, key: &ObjectKey, length: usize) -> Result<Bytes> {
    let mut bytes = vec![0; length];
    file.read_exact(&mut bytes).map_err(|error| Error::io(path, error))?;
    if file.read(&mut [0]).map_err(|error| Error::io(path, error))? != 0 {
        return Err(wrong_size(key, length));
    }
    Ok(Bytes::from(bytes))
}

fn sync_directory(path: &Path, apple_sync: AppleSync) -> Result<()> {
    crate::sync_directory(path, apple_sync).map_err(|error| Error::io(path, error))
}

fn sync_parents(path: &Path, root: &Path, apple_sync: AppleSync) -> Result<()> {
    let mut current = path.parent().ok_or_else(|| Error::InvalidKey(path.display().to_string()))?;
    loop {
        sync_directory(current, apple_sync)?;
        if current == root { return Ok(()); }
        current = current.parent().ok_or_else(|| Error::InvalidKey(path.display().to_string()))?;
    }
}

pub(crate) fn sync_publication_parents(path: &Path, root: &Path, apple_sync: AppleSync) -> Result<()> {
    #[cfg(target_vendor = "apple")]
    if apple_sync == AppleSync::Full && try_sync_publication_volume(path, root)? {
        return Ok(());
    }
    sync_parents(path, root, apple_sync)
}

#[cfg(target_vendor = "apple")]
fn try_sync_publication_volume(path: &Path, root: &Path) -> Result<bool> {
    use std::os::unix::fs::MetadataExt;

    let root_directory = rtdb_directory::open_for_sync(root).map_err(|error| Error::io(root, error))?;
    let device = root_directory.metadata().map_err(|error| Error::io(root, error))?.dev();
    for parent in path.ancestors().skip(1).take_while(|parent| *parent != root) {
        let directory = rtdb_directory::open_for_sync(parent).map_err(|error| Error::io(parent, error))?;
        if directory.metadata().map_err(|error| Error::io(parent, error))?.dev() != device {
            return Ok(false);
        }
        crate::sync_file(&directory, AppleSync::Fsync).map_err(|error| Error::io(parent, error))?;
    }
    // F_FULLFSYNC flushes the device cache, including the preceding fsyncs on this device.
    Ok(crate::durability::unsupported_full_sync(&root_directory).map_err(|error| Error::io(root, error))?.is_none())
}

pub(crate) fn install_local_file(upload: tempfile::NamedTempFile, path: &Path, key: &ObjectKey) -> Result<()> {
    match upload.persist_noclobber(path) {
        Ok(_) => Ok(()),
        Err(error) if error.error.kind() == std::io::ErrorKind::AlreadyExists => {
            if equal_local_files(path, error.file.path())? { Ok(()) } else { Err(Error::ConflictingObject(key.to_string())) }
        }
        Err(error) => Err(Error::io(path, error.error)),
    }
}

pub(crate) fn equal_local_files(left: &Path, right: &Path) -> Result<bool> {
    let mut left_file = File::open(left).map_err(|error| Error::io(left, error))?;
    let mut right_file = File::open(right).map_err(|error| Error::io(right, error))?;
    let length = left_file.metadata().map_err(|error| Error::io(left, error))?.len();
    if length != right_file.metadata().map_err(|error| Error::io(right, error))?.len() { return Ok(false); }
    let mut left_bytes = [0u8; 64 * 1024];
    let mut right_bytes = [0u8; 64 * 1024];
    let mut remaining = length;
    while remaining != 0 {
        let count = remaining.min(left_bytes.len() as u64) as usize;
        left_file.read_exact(&mut left_bytes[..count]).map_err(|error| Error::io(left, error))?;
        right_file.read_exact(&mut right_bytes[..count]).map_err(|error| Error::io(right, error))?;
        if left_bytes[..count] != right_bytes[..count] { return Ok(false); }
        remaining -= count as u64;
    }
    Ok(true)
}

fn read_local_range(path: &Path, key: &ObjectKey, range: Range<u64>) -> Result<Bytes> {
    let mut file = open_object(path, key)?;
    let length = file.metadata().map_err(|error| Error::io(path, error))?.len();
    let slice = checked_range(key, range.clone(), length)?;
    file.seek(SeekFrom::Start(range.start)).map_err(|error| Error::io(path, error))?;
    let mut bytes = vec![0; slice.len()];
    file.read_exact(&mut bytes).map_err(|error| Error::io(path, error))?;
    Ok(Bytes::from(bytes))
}

impl LocalStore {
    async fn read_whole(&self, key: &ObjectKey) -> Result<Bytes> {
        let segments = Arc::clone(&self.segments);
        self.io.read(self.root.clone(), key.clone(), move |root, key| {
            check_key(key)?;
            if let Some(member) = segments.open(key)? { return member.read(key); }
            let path = root.join(key.as_str());
            let mut file = open_object(&path, key)?;
            let mut bytes = Vec::new();
            file.read_to_end(&mut bytes).map_err(|error| Error::io(&path, error))?;
            Ok(Bytes::from(bytes))
        }).await
    }

    async fn read_exact(&self, key: &ObjectKey, length: usize) -> Result<Bytes> {
        let segments = Arc::clone(&self.segments);
        self.io.read_sized(length as u64, self.root.clone(), key.clone(), move |root, key| {
            check_key(key)?;
            if let Some(member) = segments.open(key)? {
                if member.len() != length as u64 { return Err(wrong_size(key, length)); }
                return member.read(key);
            }
            let path = root.join(key.as_str());
            let mut file = open_object(&path, key)?;
            if file.metadata().map_err(|error| Error::io(&path, error))?.len() != length as u64 {
                return Err(wrong_size(key, length));
            }
            read_local_exact(&mut file, &path, key, length)
        }).await
    }

    async fn read_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<Bytes> {
        let segments = Arc::clone(&self.segments);
        let bytes = range.end.saturating_sub(range.start);
        self.io.read_sized(bytes, self.root.clone(), (key.clone(), range), move |root, (key, range)| {
            check_key(key)?;
            if let Some(member) = segments.open(key)? { return member.read_range(key, range.clone()); }
            read_local_range(&root.join(key.as_str()), key, range.clone())
        }).await
    }
}

#[async_trait]
impl ObjectStore for LocalStore {
    fn search_staging(&self) -> Option<&dyn crate::search_staging::SearchStaging> { Some(self) }
    fn catalog_authority(&self) -> Option<&dyn crate::catalog_authority::CatalogAuthority> { Some(self) }
    fn reserved_reads(&self) -> &dyn ReservedReads { self }
    fn into_reserved_reads(self: std::sync::Arc<Self>) -> std::sync::Arc<dyn ReservedReads> { self }
    fn reclamation(&self) -> Option<&dyn crate::reclaim::Reclamation> { Some(self) }
    fn apple_sync(&self) -> AppleSync { self.apple_sync }
    fn local_maintenance_store(&self) -> Option<&LocalStore> { Some(self) }
    fn syncs_checkpoints(&self) -> bool { true }

    async fn head(&self, key: &ObjectKey) -> Result<StoredObject> {
        let segments = Arc::clone(&self.segments);
        self.io.read(self.root.clone(), key.clone(), move |root, key| {
            check_key(key)?;
            if let Some(size) = segments.with_member(key, |member| Ok(member.len()))? { return Ok(StoredObject { key: key.clone(), size }); }
            let path = root.join(key.as_str());
            let size = fs::metadata(&path).map_err(|error| {
                if error.kind() == std::io::ErrorKind::NotFound { Error::MissingObject(key.to_string()) } else { Error::io(&path, error) }
            })?.len();
            Ok(StoredObject { key: key.clone(), size })
        }).await
    }

    /// A local disk has no cache to bypass, and the catalog digest is checked by the sealing layer above, which holds
    /// the read tiers: every whole read returns the stored bytes.
    async fn read_object(&self, key: &ObjectKey, read: ObjectRead<'_>) -> Result<Bytes> {
        match read {
            ObjectRead::Whole | ObjectRead::Sealed(_) | ObjectRead::Fresh => self.read_whole(key).await,
            ObjectRead::Expecting(sha256) => read_expecting(self, key, sha256).await,
            ObjectRead::FreshExact(length) => self.read_exact(key, length).await,
            ObjectRead::Range(range) => self.read_range(key, range).await,
        }
    }

    async fn write(&self, key: &ObjectKey, bytes: Bytes, precondition: Precondition)
        -> Result<Option<rtdb_types::PhysicalObjectPublication>> {
        self.publish_bytes(key, bytes, precondition).await?;
        Ok(None)
    }

    async fn put_file(&self, key: &ObjectKey, source: &Path) -> Result<()> {
        let admission = self.io.admit_read(self.root.clone(), source.to_path_buf())?;
        let file = File::open(source).map_err(|error| Error::io(source, error))?;
        let local = LocalFile::whole(file).map_err(|error| Error::io(source, error))?;
        self.publish_file(key, AdmittedFile { file: local.into_reader(), _admission: admission }).await
    }
    async fn put_unit(&self, name: &UnitName, _form: ObjectForm, bytes: Bytes) -> Result<StoredUnit> { crate::raw_unit::put(self, name, bytes).await }
    async fn put_unit_file(&self, name: &UnitName, _form: ObjectForm, source: &Path) -> Result<StoredUnit> { crate::raw_unit::put_file(self, name, source).await }

    async fn copy(&self, source: &ObjectKey, destination: &ObjectKey) -> Result<()> {
        self.copy_to(source, self, destination).await
    }

    async fn list(&self, directory: Option<&ObjectKey>) -> Result<Vec<StoredObject>> {
        let segments = Arc::clone(&self.segments);
        if let Some(directory) = directory { check_key(directory)?; }
        self.io.read(self.root.clone(), directory.cloned(), move |root, directory| {
            fn visit(root: &Path, path: &Path, result: &mut Vec<StoredObject>) -> Result<()> {
                let metadata = match fs::symlink_metadata(path) {
                    Ok(metadata) => metadata,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
                    Err(error) => return Err(Error::io(path, error)),
                };
                if metadata.is_symlink() {
                    return Err(Error::InvalidKey(path.display().to_string()));
                }
                if metadata.is_file() {
                    let relative = path.strip_prefix(root).map_err(|_| Error::InvalidKey(path.display().to_string()))?;
                    let key = ObjectKey::new(relative.to_str().ok_or_else(|| Error::InvalidKey(relative.display().to_string()))?)?;
                    result.push(StoredObject { key, size: metadata.len() });
                } else if metadata.is_dir() {
                    for entry in fs::read_dir(path).map_err(|error| Error::io(path, error))? {
                        let entry = entry.map_err(|error| Error::io(path, error))?;
                        let segments = path == root && entry.file_name() == crate::segments::SEGMENT_DIRECTORY;
                        if entry.file_name() != ".tmp" && !segments { visit(root, &entry.path(), result)?; }
                    }
                }
                Ok(())
            }
            let start = directory.as_ref().map_or_else(|| root.clone(), |key| root.join(key.as_str()));
            let mut result = Vec::new();
            visit(root, &start, &mut result)?;
            for (key, size) in segments.list(directory.as_ref())? {
                result.push(StoredObject { key, size });
            }
            result.sort_by(|a, b| a.key.cmp(&b.key));
            Ok(result)
        }).await
    }

    /// A local object is never rewritten under its key, and an open file outlives a delete, so the file is the object for as long as it is held.
    async fn local_file(&self, key: &ObjectKey) -> Result<Option<LocalFile>> {
        let segments = Arc::clone(&self.segments);
        self.io.read(self.root.clone(), key.clone(), move |root, key| {
            check_key(key)?;
            if let Some(member) = segments.open(key)? { return Ok(Some(LocalFile { file: member.file, window: member.window })); }
            let path = root.join(key.as_str());
            Ok(Some(LocalFile::whole(open_object(&path, key)?).map_err(|error| Error::io(&path, error))?))
        }).await
    }

    async fn delete(&self, key: &ObjectKey) -> Result<()> {
        self.remove_in_region(key.clone(), || ()).await
    }

    async fn forget(&self, key: &ObjectKey) -> Result<()> {
        check_key(key)?;
        if self.segments.holds(key)? { return Ok(()); }
        let evicted = self.mapped.lock().evict(&self.path(key));
        drop(evicted);
        Ok(())
    }
}

#[async_trait::async_trait]
impl crate::search_staging::SearchStaging for LocalStore {
    async fn search_staging_owner(&self) -> rtdb_types::Result<Option<rtdb_format::search_manifest::SearchStagingOwner>> {
        use rtdb_format::search_manifest::SearchStagingOwner;
        let ledger = self.catalog.clone().ok_or_else(crate::search_staging::unsupported_search_staging)?;
        let attachment = self.io.read(ledger, (), |ledger, _| ledger.search_attachment()).await?;
        Ok(Some(SearchStagingOwner::Local { attachment }))
    }
}

#[async_trait::async_trait]
impl crate::catalog_authority::CatalogAuthority for LocalStore {
    fn defers_trie_releases(&self) -> bool { self.catalog.is_some() }
    async fn advance_catalog_floor(
        &self,
        installed: rtdb_types::CatalogCut,
    ) -> rtdb_types::Result<bool> {
        let Some(ledger) = self.catalog.clone() else {
            return Ok(true);
        };
        self.io
            .read(ledger, installed, |ledger, &cut| {
                Ok(ledger
                    .close_admission(cut, &[None])
                    .map(|admitted| admitted[0]))
            })
            .await?
    }
}

#[async_trait::async_trait]
impl ReservedReads for LocalStore {
    // An opened immutable inode survives unlink. An unopened one retries the new replay base.
    fn permits_shared_read_cache(&self) -> bool { true }
    async fn get_reserved_range(&self, key: &ObjectKey, range: Range<u64>, reservation: ReadReservation) -> Result<RetainedBytes> {
        reservation.check_range(&range)?;
        let segments = Arc::clone(&self.segments);
        let bytes = range.end - range.start;
        self.io.read_sized(bytes, self.root.clone(), (key.clone(), range), move |root, (key, range)| {
            check_key(key)?;
            if let Some(member) = segments.open(key)? { return reservation.finish(member.read_range(key, range.clone())?); }
            reservation.finish(read_local_range(&root.join(key.as_str()), key, range.clone())?)
        }).await
    }
    async fn get_reserved_scan_range(&self, key: &ObjectKey, range: Range<u64>, reservation: ReadReservation) -> Result<RetainedBytes> {
        reservation.check_range(&range)?;
        let mapped = Arc::clone(&self.mapped);
        let segments = Arc::clone(&self.segments);
        self.io.read(self.root.clone(), (key.clone(), range), move |root, (key, range)| {
            check_key(key)?;
            let member = segments.with_member(key, |member| {
                let within = checked_range(key, range.clone(), member.len())?;
                let (map, _) = mapped_object(&mapped, &member.segment.path, key)?;
                let start = member.entry.offset as usize;
                Ok((map, start + within.start..start + within.end))
            })?;
            let (map, range) = match member {
                Some(mapped) => mapped,
                None => {
                    let (map, length) = mapped_object(&mapped, &root.join(key.as_str()), key)?;
                    (map, checked_range(key, range.clone(), length)?)
                }
            };
            match map {
                Some(map) if !range.is_empty() => reservation.finish(Bytes::from_owner(MappedSlice { map, range })),
                _ => reservation.finish(Bytes::new()),
            }
        }).await
    }
}

#[async_trait]
impl crate::reclaim::Reclamation for LocalStore {
    async fn reclaim_unreachable_object(&self, key: &ObjectKey) -> Result<bool> {
        self.delete(key).await?;
        Ok(true)
    }
    fn open_ledger(
        &self,
        database: DatabaseId,
        cipher: Arc<Cipher>,
    ) -> rtdb_types::Result<ReclamationLedger> {
        Ok(ReclamationLedger::new(Ledger::local(self), database, cipher))
    }
    async fn delete_granted(&self, deletion: GrantedDeletion) -> Result<ConfirmedDeletion> {
        let key = deletion.key().clone();
        self.remove_in_region(key, move || deletion.confirm(Settled::Deleted)).await
    }
}

/// Removes an object, whether a segment member or a file of its own.
fn remove_object(segments: &crate::segments::Segments, root: &Path, key: &ObjectKey, path: &Path,
    mapped: &parking_lot::Mutex<MappedObjects>, apple_sync: AppleSync) -> Result<()> {
    let scratch = root.join(".tmp");
    if segments.remove(key, &scratch, apple_sync, |segment| remove_local_object(root, segment, mapped, apple_sync))? { return Ok(()); }
    remove_local_object(root, path, mapped, apple_sync)
}

/// Refuses a key inside the segment directory, which names segment files rather than objects.
fn check_key(key: &ObjectKey) -> Result<()> {
    if crate::segments::reserved(key) { return Err(Error::InvalidKey(key.to_string())); }
    Ok(())
}

/// An immutable write to a segment member's key succeeds only with the member's own bytes.
fn same_member_bytes(member: &crate::segments::OpenedMember, key: &ObjectKey, bytes: &[u8]) -> Result<()> {
    if member.len() != bytes.len() as u64 || !member.same_as(&mut &bytes[..])? { return Err(Error::ConflictingObject(key.to_string())); }
    Ok(())
}

fn remove_local_object(root: &Path, path: &Path, mapped: &parking_lot::Mutex<MappedObjects>, apple_sync: AppleSync) -> Result<()> {
    // A mapping keeps a removed file's space allocated, so it goes with the file;
    // the second eviction catches a read that mapped the file again before the unlink.
    let evicted = mapped.lock().evict(path);
    drop(evicted);
    let removed = fs::remove_file(path);
    let evicted = mapped.lock().evict(path);
    drop(evicted);
    match removed {
        Ok(()) => (),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
        Err(error) => return Err(Error::io(path, error)),
    }
    // A retry can observe an unlink whose parent was not flushed.
    // If a containing directory is also absent, confirm its removal.
    let mut parent = path.parent().ok_or_else(|| Error::InvalidKey(path.display().to_string()))?;
    loop {
        match crate::sync_directory(parent, apple_sync) {
            Ok(()) => return Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound && parent != root => {
                parent = parent.parent().ok_or_else(|| Error::InvalidKey(path.display().to_string()))?;
            }
            Err(error) => return Err(Error::io(parent, error)),
        }
    }
}

#[cfg(test)]
mod mapping_tests {
    use super::*;

    #[test]
    fn no_object_key_names_the_key_home_so_no_replica_peer_or_disk_cache_can_route_one() {
        for key in ["keys", "keys/d/lineage/00", "keys/cell/db/00000000000000000000000000000001/seg/00000000000000000000000000000001"] {
            assert!(matches!(ObjectKey::new(key), Err(Error::InvalidKey(_))), "{key}");
        }
        assert!(ObjectKey::new("tables/keys/data").is_ok(), "only the top-level directory is the key home's");
    }

    #[tokio::test]
    async fn a_claim_loses_to_the_same_bytes_where_a_publication_retries_over_them() {
        let location = tempfile::tempdir().unwrap();
        let local = LocalStore::open(location.path()).unwrap();
        let memory = MemoryStore::default();
        for store in [&local as &dyn ObjectStore, &memory] {
            let key = ObjectKey::new("tables/t/data/claimed.arrow").unwrap();
            store.write(&key, Bytes::from_static(b"one"), Precondition::Absent).await.unwrap();
            assert!(matches!(store.write(&key, Bytes::from_static(b"one"), Precondition::Absent).await, Err(Error::ConflictingObject(_))));
            store.write(&key, Bytes::from_static(b"one"), Precondition::AbsentOrIdentical).await.unwrap();
            assert!(matches!(store.write(&key, Bytes::from_static(b"two"), Precondition::AbsentOrIdentical).await, Err(Error::ConflictingObject(_))));
            assert_eq!(store.read_object(&key, ObjectRead::Whole).await.unwrap().as_ref(), b"one");
        }
        local.close_and_wait().await;
    }

    #[tokio::test]
    async fn local_stores_carry_independent_apple_sync_policies() {
        let first_dir = tempfile::tempdir().unwrap();
        let second_dir = tempfile::tempdir().unwrap();
        let full = LocalStore::open(first_dir.path()).unwrap();
        let fsync = LocalStore::open(second_dir.path()).unwrap().with_apple_sync(AppleSync::Fsync);
        assert_eq!(full.apple_sync(), AppleSync::Full);
        assert_eq!(fsync.apple_sync(), AppleSync::Fsync);
        let key = ObjectKey::new("tables/t/data/entry.arrow").unwrap();
        full.put(&key, Bytes::from_static(b"full")).await.unwrap();
        fsync.put(&key, Bytes::from_static(b"fsync")).await.unwrap();
        assert_eq!(full.read_object(&key, ObjectRead::Whole).await.unwrap().as_ref(), b"full");
        assert_eq!(fsync.read_object(&key, ObjectRead::Whole).await.unwrap().as_ref(), b"fsync");
        full.close_and_wait().await;
        fsync.close_and_wait().await;
    }

    #[tokio::test]
    async fn a_local_file_reads_and_seeks_relative_to_its_object() {
        let location = tempfile::tempdir().unwrap();
        let store = LocalStore::open(location.path()).unwrap();
        let key = ObjectKey::new("tables/t/data/entry.arrow").unwrap();
        store.put(&key, Bytes::from_static(b"0123456789")).await.unwrap();
        let local = store.local_file(&key).await.unwrap().unwrap();
        assert_eq!(local.len(), 10);
        assert_eq!(&local.map().unwrap()[..], b"0123456789");
        let mut reader = local.into_reader();
        assert_eq!(reader.seek(SeekFrom::End(-3)).unwrap(), 7);
        let mut tail = Vec::new();
        reader.read_to_end(&mut tail).unwrap();
        assert_eq!(tail, b"789");
        assert_eq!(reader.seek(SeekFrom::Current(-10)).unwrap(), 0);
        assert!(reader.seek(SeekFrom::Current(-1)).is_err());
        store.close_and_wait().await;
    }

    fn members(entries: &[(&str, &'static [u8])]) -> BTreeMap<String, Bytes> {
        entries.iter().map(|(key, bytes)| (key.to_string(), Bytes::from_static(bytes))).collect()
    }

    #[tokio::test]
    async fn segment_members_read_like_objects_of_their_own() {
        let location = tempfile::tempdir().unwrap();
        let store = LocalStore::open(location.path()).unwrap();
        let loose = ObjectKey::new("tables/t/data/loose.arrow").unwrap();
        store.put(&loose, Bytes::from_static(b"loose")).await.unwrap();
        store.install_segment(members(&[("tables/t/data/l00-b01.arrow", b"0123456789"), ("blocks/b01.binpb", b"root")])).await.unwrap();
        let data = ObjectKey::new("tables/t/data/l00-b01.arrow").unwrap();
        let root = ObjectKey::new("blocks/b01.binpb").unwrap();

        assert_eq!(store.head(&data).await.unwrap().size, 10);
        assert_eq!(store.read_object(&root, ObjectRead::Whole).await.unwrap().as_ref(), b"root");
        assert_eq!(store.read_object(&data, ObjectRead::FreshExact(10)).await.unwrap().as_ref(), b"0123456789");
        assert!(store.read_object(&data, ObjectRead::FreshExact(9)).await.is_err());
        assert_eq!(store.read_object(&data, ObjectRead::Range(2..5)).await.unwrap().as_ref(), b"234");
        assert!(matches!(store.read_object(&data, ObjectRead::Range(8..11)).await, Err(Error::InvalidRange { .. })));
        let scanned = store.reserved_reads().get_reserved_scan_range(&data, 7..10, ReadReservation::new(3, ())).await.unwrap();
        assert_eq!(scanned.as_slice(), b"789");
        let mut tail = Vec::new();
        let mut reader = store.local_file(&data).await.unwrap().unwrap().into_reader();
        reader.seek(SeekFrom::End(-4)).unwrap();
        reader.read_to_end(&mut tail).unwrap();
        assert_eq!(tail, b"6789");
        let checkpoint = store.read_checkpoint(move |reader| {
            Ok(reader.read(&root, &rtdb_types::MemoryBudget::new(1 << 10))?.as_slice().to_vec())
        }).await.unwrap();
        assert_eq!(checkpoint, b"root");

        let listed: Vec<_> = store.list(None).await.unwrap().into_iter().map(|object| (object.key.to_string(), object.size)).collect();
        assert_eq!(listed, vec![
            ("blocks/b01.binpb".to_owned(), 4),
            ("tables/t/data/l00-b01.arrow".to_owned(), 10),
            ("tables/t/data/loose.arrow".to_owned(), 5),
        ]);
        let tables = store.list(Some(&ObjectKey::new("tables/t").unwrap())).await.unwrap();
        assert_eq!(tables.len(), 2, "a listing under a directory takes only that directory's members");
        store.close_and_wait().await;
    }

    #[tokio::test]
    async fn a_segment_member_keeps_its_bytes_against_later_writes() {
        let location = tempfile::tempdir().unwrap();
        let store = LocalStore::open(location.path()).unwrap();
        store.install_segment(members(&[("blocks/b01.binpb", b"root")])).await.unwrap();
        let root = ObjectKey::new("blocks/b01.binpb").unwrap();
        store.put(&root, Bytes::from_static(b"root")).await.unwrap();
        assert!(matches!(store.put(&root, Bytes::from_static(b"other")).await, Err(Error::ConflictingObject(_))));
        assert!(matches!(store.put(&ObjectKey::new("~segments/b02.seg").unwrap(), Bytes::from_static(b"x")).await, Err(Error::InvalidKey(_))));
        assert!(matches!(store.install_segment(members(&[("blocks/b01.binpb", b"other")])).await, Err(Error::ConflictingObject(_))));
        let loose = ObjectKey::new("blocks/b03.binpb").unwrap();
        store.put(&loose, Bytes::from_static(b"loose")).await.unwrap();
        assert!(matches!(store.install_segment(members(&[("blocks/b03.binpb", b"other")])).await, Err(Error::ConflictingObject(_))));
        assert_eq!(store.read_object(&root, ObjectRead::Whole).await.unwrap().as_ref(), b"root");

        let copy = tempfile::tempdir().unwrap();
        let destination = LocalStore::open(copy.path()).unwrap();
        store.copy_to(&root, &destination, &root).await.unwrap();
        assert_eq!(destination.read_object(&root, ObjectRead::Whole).await.unwrap().as_ref(), b"root");
        store.close_and_wait().await;
        destination.close_and_wait().await;
    }

    fn segment_files(root: &Path) -> Vec<PathBuf> {
        let mut files: Vec<_> = fs::read_dir(root.join("~segments")).map(|entries| entries.map(|entry| entry.unwrap().path())
            .filter(|path| path.extension().is_some_and(|extension| extension == "seg")).collect()).unwrap_or_default();
        files.sort();
        files
    }

    #[tokio::test]
    async fn a_deleted_member_leaves_the_disk_and_stays_deleted() {
        let location = tempfile::tempdir().unwrap();
        let (data, root) = (ObjectKey::new("tables/t/data/l00-b01.arrow").unwrap(), ObjectKey::new("blocks/b01.binpb").unwrap());
        {
            let store = LocalStore::open(location.path()).unwrap();
            store.install_segment(members(&[(data.as_str(), b"data-bytes"), (root.as_str(), b"erased-root-bytes")])).await.unwrap();
            drop(store.reserved_reads().get_reserved_scan_range(&data, 0..4, ReadReservation::new(4, ())).await.unwrap());
            store.delete(&root).await.unwrap();
            assert!(matches!(store.read_object(&root, ObjectRead::Whole).await, Err(Error::MissingObject(_))));
            assert_eq!(store.read_object(&data, ObjectRead::Whole).await.unwrap().as_ref(), b"data-bytes");
            store.close_and_wait().await;
        }
        let files = segment_files(location.path());
        assert_eq!(files.len(), 1, "the rewrite replaces its segment");
        assert!(files[0].to_str().unwrap().ends_with("-0000000000000001.seg"));
        let on_disk = fs::read(&files[0]).unwrap();
        assert!(!on_disk.windows(17).any(|window| window == b"erased-root-bytes"), "a deleted member's bytes leave the disk");

        let store = LocalStore::open(location.path()).unwrap();
        assert!(matches!(store.head(&root).await, Err(Error::MissingObject(_))), "a deleted member stays deleted after a restart");
        assert_eq!(store.read_object(&data, ObjectRead::Whole).await.unwrap().as_ref(), b"data-bytes");
        store.delete(&data).await.unwrap();
        assert!(segment_files(location.path()).is_empty(), "the last member's removal deletes the segment");
        assert!(store.mapped.lock().entries.is_empty(), "removed segments release their mappings");
        assert!(store.list(None).await.unwrap().is_empty());
        store.close_and_wait().await;
    }

    fn write_segment(root: &Path, name: &str, objects: &[(&str, &'static [u8])]) {
        let directory = root.join("~segments");
        fs::create_dir_all(&directory).unwrap();
        let (encoded, _) = crate::pack::encode_pack(&members(objects), Vec::new(), 0);
        fs::write(directory.join(name), encoded).unwrap();
    }

    #[tokio::test]
    async fn a_restart_keeps_one_writer_for_each_key_and_drops_superseded_segments() {
        let location = tempfile::tempdir().unwrap();
        let root = location.path();
        write_segment(root, "aaaa-0000000000000000.seg", &[("blocks/b01.binpb", b"root"), ("blocks/b02.binpb", b"two")]);
        write_segment(root, "bbbb-0000000000000000.seg", &[("blocks/b01.binpb", b"root"), ("blocks/b04.binpb", b"four")]);
        write_segment(root, "cccc-0000000000000000.seg", &[("blocks/b03.binpb", b"stale")]);
        write_segment(root, "cccc-0000000000000001.seg", &[("blocks/b03.binpb", b"three")]);
        write_segment(root, "dddd-0000000000000000.seg", &[("blocks/b02.binpb", b"two")]);
        let store = LocalStore::open(root).unwrap();
        assert_eq!(store.read_object(&ObjectKey::new("blocks/b03.binpb").unwrap(), ObjectRead::Whole).await.unwrap().as_ref(), b"three");
        assert_eq!(store.list(None).await.unwrap().len(), 4);
        let names: Vec<_> = segment_files(root).iter().map(|path| path.file_name().unwrap().to_str().unwrap().to_owned()).collect();
        assert_eq!(names, vec!["aaaa-0000000000000000.seg", "bbbb-0000000000000001.seg", "cccc-0000000000000001.seg"],
            "a segment sharing keys is rewritten without them or removed, and an earlier generation is removed");
        store.delete(&ObjectKey::new("blocks/b01.binpb").unwrap()).await.unwrap();
        assert_eq!(store.read_object(&ObjectKey::new("blocks/b04.binpb").unwrap(), ObjectRead::Whole).await.unwrap().as_ref(), b"four");
        store.close_and_wait().await;
        drop(store);
        let reopened = LocalStore::open(root).unwrap();
        assert!(matches!(reopened.head(&ObjectKey::new("blocks/b01.binpb").unwrap()).await, Err(Error::MissingObject(_))),
            "a deleted key has no second copy to come back from");
        reopened.close_and_wait().await;
    }

    #[tokio::test]
    async fn segments_holding_different_bytes_for_one_key_are_refused() {
        let location = tempfile::tempdir().unwrap();
        write_segment(location.path(), "aaaa-0000000000000000.seg", &[("blocks/b01.binpb", b"root")]);
        write_segment(location.path(), "bbbb-0000000000000000.seg", &[("blocks/b01.binpb", b"other")]);
        let store = LocalStore::open(location.path()).unwrap();
        assert!(matches!(store.read_object(&ObjectKey::new("blocks/b01.binpb").unwrap(), ObjectRead::Whole).await, Err(Error::Task(_))));
        assert_eq!(segment_files(location.path()).len(), 2, "nothing is removed when the copies disagree");
        store.close_and_wait().await;
    }

    #[tokio::test]
    async fn a_rewrite_replaces_a_generation_that_failed_before_registration() {
        let location = tempfile::tempdir().unwrap();
        write_segment(location.path(), "aaaa-0000000000000000.seg", &[("blocks/b01.binpb", b"root"), ("blocks/b02.binpb", b"two")]);
        fs::write(location.path().join("~segments/aaaa-0000000000000001.seg"), b"torn").unwrap();
        let store = LocalStore::open(location.path()).unwrap();
        store.delete(&ObjectKey::new("blocks/b01.binpb").unwrap()).await.unwrap();
        assert_eq!(store.read_object(&ObjectKey::new("blocks/b02.binpb").unwrap(), ObjectRead::Whole).await.unwrap().as_ref(), b"two");
        store.close_and_wait().await;
    }

    #[tokio::test]
    async fn segment_files_are_not_objects() {
        let location = tempfile::tempdir().unwrap();
        let store = LocalStore::open(location.path()).unwrap();
        store.install_segment(members(&[("blocks/b01.binpb", b"root")])).await.unwrap();
        let file = ObjectKey::new(format!("~segments/{}", segment_files(location.path())[0].file_name().unwrap().to_str().unwrap())).unwrap();
        assert!(matches!(store.read_object(&file, ObjectRead::Whole).await, Err(Error::InvalidKey(_))));
        assert!(matches!(store.head(&file).await, Err(Error::InvalidKey(_))));
        assert!(matches!(store.delete(&file).await, Err(Error::InvalidKey(_))));
        assert!(matches!(store.list(Some(&ObjectKey::new("~segments").unwrap())).await, Err(Error::InvalidKey(_))));
        let nested = ObjectKey::new("tables/t/~segments/kept.arrow").unwrap();
        store.put(&nested, Bytes::from_static(b"nested")).await.unwrap();
        assert_eq!(store.list(Some(&ObjectKey::new("tables").unwrap())).await.unwrap().len(), 1, "only the root's segment directory is hidden");
        store.close_and_wait().await;
    }

    #[tokio::test]
    async fn a_segment_that_does_not_decode_holds_no_members() {
        let location = tempfile::tempdir().unwrap();
        fs::create_dir_all(location.path().join("~segments")).unwrap();
        let (encoded, _) = crate::pack::encode_pack(&members(&[("blocks/b01.binpb", b"root")]), Vec::new(), 0);
        fs::write(location.path().join("~segments/b01-0000000000000000.seg"), &encoded[..encoded.len() - 3]).unwrap();
        let store = LocalStore::open(location.path()).unwrap();
        assert!(matches!(store.read_object(&ObjectKey::new("blocks/b01.binpb").unwrap(), ObjectRead::Whole).await, Err(Error::MissingObject(_))));
        assert!(store.list(None).await.unwrap().is_empty());
        store.close_and_wait().await;
    }

    #[tokio::test]
    async fn removing_an_object_releases_its_mapping() {
        let location = tempfile::tempdir().unwrap();
        let store = Arc::new(LocalStore::open(location.path()).unwrap());
        let pool = crate::cache::BufferPool::new(store.clone(), 1 << 20);
        let (kept, removed) = (ObjectKey::new("tables/t/data/kept.arrow").unwrap(), ObjectKey::new("tables/t/data/removed.arrow").unwrap());
        for key in [&kept, &removed] {
            store.put(key, Bytes::from_static(b"page bytes")).await.unwrap();
            drop(pool.get_scan_range(key, 0..4).await.unwrap());
        }
        assert_eq!(store.mapped.lock().entries.len(), 2);
        store.delete(&removed).await.unwrap();
        assert!(store.mapped.lock().entries.keys().all(|path| path.ends_with("kept.arrow")));
        let sibling = LocalStore::open(location.path()).unwrap();
        sibling.delete(&kept).await.unwrap();
        assert!(store.mapped.lock().entries.is_empty(), "a store on the same root releases the mapping");
    }

    async fn memory_store_with_ten_bytes() -> (MemoryStore, ObjectKey) {
        let store = MemoryStore::default();
        let key = ObjectKey::new("object").unwrap();
        store.put(&key, Bytes::from_static(b"0123456789")).await.unwrap();
        (store, key)
    }

    #[tokio::test]
    async fn a_memory_store_serves_cached_and_fresh_reads_from_its_one_copy() {
        let (store, key) = memory_store_with_ten_bytes().await;
        assert_eq!(store.read_object(&key, ObjectRead::Whole).await.unwrap().as_ref(), b"0123456789");
        assert_eq!(store.read_object(&key, ObjectRead::Fresh).await.unwrap().as_ref(), b"0123456789");
        assert_eq!(store.read_object(&key, ObjectRead::FreshExact(10)).await.unwrap().as_ref(), b"0123456789");
        assert!(matches!(store.read_object(&key, ObjectRead::FreshExact(9)).await, Err(Error::ImmutableLength { .. })));
        assert!(matches!(store.read_object(&ObjectKey::new("absent").unwrap(), ObjectRead::Fresh).await, Err(Error::MissingObject(_))));
    }

    #[tokio::test]
    async fn a_memory_store_ranged_read_returns_exactly_its_range() {
        let (store, key) = memory_store_with_ten_bytes().await;
        assert_eq!(store.read_object(&key, ObjectRead::Range(2..5)).await.unwrap().as_ref(), b"234");
        assert!(store.read_object(&key, ObjectRead::Range(10..10)).await.unwrap().is_empty());
        assert!(matches!(store.read_object(&key, ObjectRead::Range(8..11)).await, Err(Error::InvalidRange { .. })));
    }

    #[tokio::test]
    async fn a_memory_store_observed_read_returns_its_bytes_and_no_version() {
        let (store, key) = memory_store_with_ten_bytes().await;
        let exact = store.observe_object(&key, ObservedRead::Exact(10)).await.unwrap();
        assert_eq!((exact.value.as_ref(), exact.version), (&b"0123456789"[..], None));
        let range = store.observe_object(&key, ObservedRead::Range(2..5)).await.unwrap();
        assert_eq!((range.value.as_ref(), range.version), (&b"234"[..], None));
        assert!(matches!(store.observe_object(&key, ObservedRead::Exact(9)).await, Err(Error::ImmutableLength { .. })));
    }

    #[tokio::test]
    async fn a_memory_store_digest_read_refuses_bytes_that_do_not_match() {
        let (store, key) = memory_store_with_ten_bytes().await;
        assert_eq!(store.read_object(&key, ObjectRead::Expecting(&sha256(b"0123456789"))).await.unwrap().as_ref(), b"0123456789");
        assert!(matches!(store.read_object(&key, ObjectRead::Expecting(&[0; 32])).await, Err(Error::CorruptUnit { .. })));
        let sealed = ExpectedObject { sha256: [0; 32], length: None };
        assert_eq!(store.read_object(&key, ObjectRead::Sealed(&sealed)).await.unwrap().as_ref(), b"0123456789", "a provider leaves the sealed digest to the sealing layer");
    }
}
