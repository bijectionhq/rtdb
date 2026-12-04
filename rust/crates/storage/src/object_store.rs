use crate::reclaim::allocate::ReservedAllocation;
use crate::reclaim::{
    Settled,
    deletion::{ConfirmedDeletion, GrantedDeletion},
    kernel::DatabaseId,
    ledger::{Ledger, ReclamationLedger, StoreLedgerRevision},
};
use crate::sealing::cipher::Cipher;
use crate::{AppleSync, Error, IoRegion, Result};
use async_trait::async_trait;
use rtdb_format::page_layout::ObjectForm;
use bytes::Bytes;
use parking_lot::RwLock;
use std::collections::{BTreeMap, BTreeSet, HashMap};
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

pub enum DrainedSearchUpload {
    Present(StoredObject),
    Absent,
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

/// A derived ordered index's published page namespace.
#[derive(Clone, Copy)]
pub struct IndexPageScope<'a> {
    pub index: &'a ObjectKey,
    pub generation: u64,
}

/// The hosted store's authority over indexed page copies and their retirement.
/// A retained permit covers decoded pages and provider requests spawned while
/// holding it. The retirement operation records the obligation before returning.
#[async_trait]
pub trait IndexPageLifecycle: Send + Sync {
    async fn retain(&self, scope: IndexPageScope<'_>) -> Result<Arc<dyn Send + Sync>>;
    async fn retire_before(&self, scope: IndexPageScope<'_>) -> Result<()>;
    async fn retire_dropped(&self, active: &BTreeSet<ObjectKey>, through: i64) -> Result<()>;
}

pub enum ColumnNullness<'a> {
    All,
    None,
    Bitmap(&'a [u8]),
}

#[derive(Clone)]
pub struct ScanProjection {
    pub key: ObjectKey,
    pub directory: Arc<rtdb_format::page_directory::PageDirectory>,
    pub decoder: Arc<rtdb_format::ipc::PageDecoder>,
}

#[derive(Clone)]
pub struct PointProjection {
    pub scan: ScanProjection,
    pub values: Arc<rtdb_format::ipc::PointValueIndex>,
    pub columns: Vec<String>,
    pub length: u64,
}

impl ColumnNullness<'_> {
    pub fn is_present(&self, row: usize) -> bool {
        match self {
            Self::All => true,
            Self::None => false,
            Self::Bitmap(bytes) => bytes.get(row / 8).is_some_and(|byte| byte & (1 << (row % 8)) != 0),
        }
    }
}

#[async_trait]
pub trait ObjectStore: Send + Sync {
    /// Whether this namespace supplies independent copies of Multi replay dependencies.
    fn protects_replay(&self) -> bool { false }
    /// Ensure this exact dependency has enough durable copies for publication.
    async fn protect_replay_object(&self, _key: &ObjectKey) -> Result<()> { Ok(()) }
    /// Identifies a loose allocation by the S3 address this owner will use,
    /// including for names reserved before the first provider write.
    fn s3_publication_address(&self, _key: &ObjectKey) -> Option<(rtdb_types::S3ObjectNamespace, String)> { None }
    /// Resolves the provider address selected by the current held storage view.
    async fn replica_publication_address(&self, key: &ObjectKey) -> Result<Option<(rtdb_types::S3ObjectNamespace, String)>> {
        let observed = self.observe_head(key).await?;
        Ok(observed.version.map(|version| (version.namespace, version.key))
            .or_else(|| self.s3_publication_address(key)))
    }
    /// Whether returned bytes may be reused across reads without returning to this owner.
    fn permits_shared_read_cache(&self) -> bool { false }
    /// Whether physical transfers already acquire provider capacity.
    fn has_provider_admission(&self) -> bool { false }
    /// The durability policy used for local filesystem syncs on Apple platforms.
    fn apple_sync(&self) -> AppleSync {
        self.local_maintenance_store().map_or(AppleSync::Full, LocalStore::apple_sync)
    }
    fn local_maintenance_store(&self) -> Option<&LocalStore> { None }
    /// Constructs a handle for this store's physical reclamation ledger.
    /// The caller supplies the authoritative database id and stable ledger cipher.
    /// Reads authenticate existing revisions. Initialization binds an empty ledger to that pair.
    fn open_reclamation_ledger(
        &self,
        _database: DatabaseId,
        _cipher: Arc<Cipher>,
    ) -> rtdb_types::Result<ReclamationLedger> {
        Err(rtdb_types::Anomaly::unsupported(
            "rtdb.storage/reclaim-ledger",
            "The storage residence does not provide a reclamation ledger",
        ))
    }
    /// Exposes checkpoint staging when writes can use the local store's own admission.
    fn checkpoint_publication_store(&self) -> Option<&LocalStore> { None }
    fn local_erasure_custody(&self) -> Option<&Arc<crate::sealing::LocalErasureCustody>> { None }
    fn local_classic_key_slots(&self) -> Option<&dyn crate::sealing::ObjectCipher> { None }
    async fn require_erasure_catalog(&self, _cut: Option<rtdb_types::CatalogCut>) -> rtdb_types::Result<()> { Ok(()) }
    /// Resolves the single payload named by an authenticated replica delivery.
    async fn read_replica_payload(&self, _custody: &crate::log::ReplicaObjectCustody,
        _memory: &Arc<rtdb_columnar::MemoryBudget>) -> Result<crate::log::ReplicaPayload> {
        Err(Error::Task("The store has no installed replica payload broker".into()))
    }
    /// Published checkpoint files survive a process restart on the same storage.
    fn syncs_checkpoints(&self) -> bool { false }
    fn index_page_lifecycle(&self) -> Option<&dyn IndexPageLifecycle> { None }
    /// Opens the storage projection owned by an exact log snapshot hold.
    async fn open_log_snapshot(
        &self, _authority: Arc<dyn std::any::Any + Send + Sync>,
    ) -> rtdb_types::Result<Arc<dyn ObjectStore>> {
        Err(rtdb_types::Anomaly::unsupported("rtdb.storage/snapshot-custody",
            "The storage provider cannot open the log's exact snapshot"))
    }
    /// Bounds SQL execution and transport even if the answer uses only in-memory rows.
    async fn catalog_delivery_lease(&self) -> rtdb_types::Result<Option<Arc<crate::ReadLease>>> {
        Ok(None)
    }
    /// Admits one read of a captured catalog where the storage owner grants per-read custody: a hosted log's
    /// protected snapshot and the erasure custody its plaintext delivery holds. The returned value keeps that custody
    /// while it lives.
    /// Every other store returns `None` and keeps no reader state: a superseded file stays readable for the
    /// garbage-collection window (the newest blocks to keep and the garbage lifetime), and a read of a catalog older than
    /// that window may find its files gone, as in XTDB.
    async fn admit_catalog(
        &self, _cut: Option<rtdb_types::CatalogCut>, _checkpoint: Option<rtdb_types::CatalogCheckpoint>,
    ) -> rtdb_types::Result<Option<Arc<dyn Send + Sync>>> {
        Ok(None)
    }
    /// Admits a catalog captured by the active transaction resolver.
    async fn admit_writer_catalog(
        &self, cut: Option<rtdb_types::CatalogCut>, checkpoint: Option<rtdb_types::CatalogCheckpoint>,
    ) -> rtdb_types::Result<Option<Arc<dyn Send + Sync>>> {
        self.admit_catalog(cut, checkpoint).await
    }
    /// Whether physical trie retirement belongs to a coordinated storage authority.
    fn defers_trie_releases(&self) -> bool { false }
    /// The custodian can settle covered receipt L0 after releasing its recovery dependencies.
    fn releases_receipt_l0(&self) -> bool { false }
    /// Records an installed retirement with its storage authority before its files are released.
    /// Readers never hold it back: the retirement was selected from tries superseded before the garbage-as-of horizon.
    /// Returns false only while the authority cannot record it yet and expects the caller to retry.
    async fn advance_catalog_floor(&self, _installed: rtdb_types::CatalogCut) -> rtdb_types::Result<bool> {
        Ok(true)
    }
    /// Returns the writer registration that owns a staged search run in this residence.
    /// `Ok(None)` is reserved for volatile storage whose runs disappear with the store.
    /// Stores without a staging owner or volatile lifetime return `Unsupported`.
    async fn search_staging_owner(&self) -> rtdb_types::Result<Option<rtdb_format::search_manifest::SearchStagingOwner>> {
        Err(unsupported_search_staging())
    }
    /// Checks that the staged writer was superseded and its provider work drained.
    async fn search_staging_drained(&self, _owner: rtdb_format::search_manifest::SearchStagingOwner)
        -> rtdb_types::Result<bool> { Ok(false) }
    async fn head_drained_search_upload(&self, key: &ObjectKey, owner: rtdb_format::search_manifest::SearchStagingOwner)
        -> rtdb_types::Result<Option<DrainedSearchUpload>> {
        if !self.search_staging_drained(owner).await? { return Ok(None); }
        let body = match self.head_fresh(key).await {
            Ok(object) => DrainedSearchUpload::Present(object),
            Err(Error::MissingObject(_)) => DrainedSearchUpload::Absent,
            Err(error) => return Err(error.into()),
        };
        Ok(Some(body))
    }
    fn requires_search_publication(&self) -> bool { false }
    /// Whether installed search-run retirement uses the exact publication grant.
    fn releases_exact_search_runs(&self) -> bool { false }
    /// Checks storage-side dependencies before attempting to release a retired search run.
    async fn permits_search_release(&self, _key: &ObjectKey, _publication: Option<&rtdb_format::log::proto::PublishedObjectVersion>,
        _cut: Option<rtdb_types::CatalogCut>) -> rtdb_types::Result<bool> { Ok(true) }
    /// Checks that the retirement is recorded before a search tombstone is pruned; `checkpoint` is the `through` of the
    /// oldest retained root.
    /// On Classic local storage the caller holds the exclusive recovery gate during this check and durable publication.
    async fn permits_search_tombstone_prune(&self, key: &ObjectKey, publication: Option<&rtdb_format::log::proto::PublishedObjectVersion>,
        _checkpoint: rtdb_types::kernel::Pos, cut: rtdb_types::CatalogCut) -> rtdb_types::Result<bool> {
        if self.defers_trie_releases() {
            if self.local_maintenance_store().is_none() || !self.advance_catalog_floor(cut).await? { return Ok(false); }
        }
        self.permits_search_release(key, publication, Some(cut)).await
    }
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
    /// Observes every logical key from storage, sharing evidence for members of one physical publication.
    async fn observe_heads(&self, keys: &[ObjectKey]) -> Result<BTreeMap<ObjectKey, ObjectObservation<StoredObject>>> {
        let mut observed = BTreeMap::new();
        for key in keys { observed.insert(key.clone(), self.observe_head(key).await?); }
        Ok(observed)
    }
    /// Observes the current provider version of a loose object owned by this store.
    /// Missing, inherited, packed or unversioned objects return no evidence.
    async fn retirement_version(&self, _key: &ObjectKey) -> Result<Option<rtdb_types::PhysicalObjectVersion>> {
        Ok(None)
    }
    async fn retirement_publication(&self, key: &ObjectKey) -> Result<Option<rtdb_types::PhysicalObjectPublication>> {
        Ok(self.retirement_version(key).await?.map(rtdb_types::PhysicalObjectPublication::Version))
    }
    async fn get(&self, key: &ObjectKey) -> Result<Bytes>;
    /// [`ObjectStore::get`] of an object whose bytes, as this store returns them, hash to `sha256`.
    /// A store that reads through a cache discards a cached or peer-served copy that does not match and reads the
    /// provider; only a read that names its digest may be served by a peer.
    async fn get_expecting(&self, key: &ObjectKey, sha256: &[u8; 32]) -> Result<Bytes> {
        let bytes = self.get(key).await?;
        if self::sha256(&bytes) != *sha256 { return Err(digest_mismatch(key)); }
        Ok(bytes)
    }
    /// [`ObjectStore::get`] of an object whose bytes as stored, before any opening, hash to `sha256`: the digest a
    /// catalog entry records for a published object. A store that reads through tiers checks the stored bytes before
    /// it opens them, wherever they come from, and drops a copy that does not match for the next tier.
    /// Every store decides: a wrapper passes it to the store it wraps, and a store that checks nothing says why.
    async fn get_expecting_sealed(&self, key: &ObjectKey, expected: &ExpectedObject) -> Result<Bytes>;
    /// Fills this node's cache with `key` from a zone peer where the cache holds none of it, before a read that
    /// will read the whole object in ranges. Only a copy whose stored bytes match `expected` is kept; a store with no
    /// such tiers does nothing.
    async fn prefetch_sealed(&self, _key: &ObjectKey, _expected: &ExpectedObject) -> Result<()> { Ok(()) }
    /// Reads without creating or trusting a node-local durable cache copy.
    /// Store wrappers must forward this request across any cache boundary.
    async fn get_fresh(&self, key: &ObjectKey) -> Result<Bytes> { self.get(key).await }
    /// Reads an immutable object of the expected size without creating a durable cache entry.
    /// Providers with response metadata can validate the size and read the body in one operation.
    async fn get_fresh_exact(&self, key: &ObjectKey, length: usize) -> Result<Bytes> {
        if self.head_fresh(key).await?.size != length as u64 {
            return Err(wrong_size(key, length));
        }
        let bytes = self.get_fresh(key).await?;
        if bytes.len() != length { return Err(wrong_size(key, length)); }
        Ok(bytes)
    }
    /// Reads exactly the expected full object length and returns the physical version from
    /// the response supplying the bytes when the provider can identify that version.
    async fn observe_fresh_exact(&self, key: &ObjectKey, length: usize) -> Result<ObjectObservation<Bytes>> {
        Ok(ObjectObservation { value: self.get_fresh_exact(key, length).await?, version: None })
    }
    /// Returns exactly the half-open byte range; an unavailable range is an error.
    async fn get_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<Bytes>;
    /// Reads the exact range and carries the physical version from this read, when available.
    async fn observe_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<ObjectObservation<Bytes>> {
        Ok(ObjectObservation { value: self.get_range(key, range).await?, version: None })
    }
    /// Whether a scan can read a slice without repeatedly loading the whole object.
    fn supports_scan_ranges(&self, _key: &ObjectKey) -> bool { true }
    fn authenticated_scan_alignment(&self, _key: &ObjectKey) -> Option<u64> { None }
    fn scan_column_nullness(&self, _key: &ObjectKey, _page: usize, _column: &str) -> Option<(usize, ColumnNullness<'_>)> { None }
    fn scan_projection(&self, _key: &ObjectKey, _columns: &[String]) -> Option<ScanProjection> { None }
    fn point_projection(&self, _key: &ObjectKey, _columns: &[String]) -> Option<PointProjection> { None }
    /// Whether a codec can read bounded, format-aligned ranges through `observe_range`.
    fn supports_observed_scan_ranges(&self, key: &ObjectKey) -> bool { self.supports_scan_ranges(key) }
    /// Whether this node keeps the scan ranges it reads of `key`, so that reading one again needs no provider request.
    /// A reader of such an object can read it in windows rather than spilling it to a file of its own.
    fn keeps_scan_ranges(&self, _key: &ObjectKey) -> bool { false }
    /// Retains the allocation charge during the read and with the returned bytes.
    /// Implementations that offload work beyond this future must move the reservation into that work.
    async fn get_reserved_range(&self, key: &ObjectKey, range: Range<u64>, reservation: ReadReservation) -> Result<RetainedBytes> {
        reservation.check_range(&range)?;
        reservation.finish(self.get_range(key, range).await?)
    }
    /// How much storage the pool must admit before reading the object body.
    fn whole_object_allocation(&self, _key: &ObjectKey, length: usize) -> Result<ObjectReadAllocation> {
        Ok(ObjectReadAllocation { retained_bytes: length, scratch_bytes: 0 })
    }
    /// How much storage an exact whole-object read must admit before reading the body.
    fn exact_object_allocation(&self, key: &ObjectKey, length: usize) -> Result<ObjectReadAllocation> {
        self.whole_object_allocation(key, length)
    }
    /// Reads a whole immutable object of the reserved length.
    async fn get_reserved_object(&self, key: &ObjectKey, reservation: ReadReservation) -> Result<RetainedBytes> {
        self.get_reserved_range(key, 0..reservation.length() as u64, reservation).await
    }
    /// The object's size and its last `length` bytes, or all of it where it is shorter.
    /// A provider that can answer both in one request overrides this; the default asks for the size first.
    async fn get_tail(&self, key: &ObjectKey, length: u64) -> Result<(u64, Bytes)> {
        let size = self.head(key).await?.size;
        Ok((size, self.get_range(key, size.saturating_sub(length)..size).await?))
    }
    /// Charges any expanded storage window needed for a scan's requested plaintext bytes.
    fn scan_range_allocation(&self, _key: &ObjectKey, length: usize) -> Result<ObjectReadAllocation> {
        Ok(ObjectReadAllocation { retained_bytes: length, scratch_bytes: 0 })
    }
    /// Reads part of an object without filling a whole-object disk cache on a miss.
    async fn get_reserved_scan_range(&self, key: &ObjectKey, range: Range<u64>, reservation: ReadReservation) -> Result<RetainedBytes> {
        self.get_reserved_range(key, range, reservation).await
    }
    async fn get_reserved_scan_range_with_length(
        &self, key: &ObjectKey, length: u64, range: Range<u64>, reservation: ReadReservation,
    ) -> Result<RetainedBytes> {
        if range.start > range.end || range.end > length {
            return Err(Error::InvalidRange { key: key.to_string(), start: range.start, end: range.end, length });
        }
        self.get_reserved_scan_range(key, range, reservation).await
    }
    async fn get_reserved_versioned_scan_range(
        &self, key: &ObjectKey, version: &rtdb_types::PhysicalObjectVersion, length: u64,
        range: Range<u64>, reservation: ReadReservation,
    ) -> Result<RetainedBytes> {
        reservation.check_range(&range)?;
        if range.end > length {
            return Err(Error::InvalidRange { key: key.to_string(), start: range.start, end: range.end, length });
        }
        let observed = reservation.retaining_io(self.observe_range(key, range)).await?;
        if observed.version.as_ref() != Some(version) {
            return Err(Error::Remote { key: key.to_string(), message: "read did not supply the published object version".into() });
        }
        reservation.finish(observed.value)
    }
    /// Reads exactly the requested provider extent while allowing reuse of cached coverage.
    async fn get_reserved_exact_scan_range(
        &self, key: &ObjectKey, length: u64, version: Option<&rtdb_types::PhysicalObjectVersion>,
        range: Range<u64>, reservation: ReadReservation, _priority: ReadPriority,
    ) -> Result<RetainedBytes> {
        match version {
            Some(version) => self.get_reserved_versioned_scan_range(key, version, length, range, reservation).await,
            None => self.get_reserved_scan_range_with_length(key, length, range, reservation).await,
        }
    }
    async fn get_reserved_scan_chunks(&self, fetch: ScanFetch, mut publish: ScanSink) -> Result<()> {
        fetch.validate()?;
        let ScanFetch { key, length, version, range, ends, reservation } = fetch;
        let bytes = match version {
            Some(version) => self.get_reserved_versioned_scan_range(&key, &version, length, range.clone(), reservation).await?,
            None => self.get_reserved_scan_range_with_length(&key, length, range.clone(), reservation).await?,
        };
        if bytes.len() as u64 != range.end - range.start {
            return Err(Error::Task("Scan fetch returned a different byte count".into()));
        }
        let mut start = range.start;
        for end in ends {
            publish(start..end, bytes.slice((start - range.start) as usize..(end - range.start) as usize))?;
            start = end;
        }
        Ok(())
    }

    fn get_reserved_scan_ranges(self: Arc<Self>, read: ScanRead) -> futures::stream::BoxStream<'static, Result<RetainedBytes>>
    where Self: 'static {
        use futures::StreamExt;
        futures::stream::iter(read.ranges).then(move |ScanRange { range, reservation, .. }| {
            let key = read.key.clone();
            let version = read.version.clone();
            let store = Arc::clone(&self);
            async move {
                store.get_reserved_exact_scan_range(&key, read.length, version.as_ref(), range, reservation, read.priority).await
            }
        }).boxed()
    }
    /// Publishes an immutable object, accepting an identical existing object as a completed retry.
    async fn put(&self, key: &ObjectKey, bytes: Bytes) -> Result<()>;
    /// Claims a ledger revision slot exclusively.
    async fn create_ledger_revision(
        &self,
        _revision: &StoreLedgerRevision,
        _bytes: Bytes,
    ) -> Result<()> {
        Err(Error::Closed(
            "The store has no create-only ledger revision path".into(),
        ))
    }
    async fn latest_ledger_revision(&self, base: &ObjectKey) -> Result<Option<u64>> {
        Ok(self
            .list(Some(base))
            .await?
            .iter()
            .filter_map(|object| StoreLedgerRevision::parse(base.as_str(), object.key.as_str()))
            .max())
    }
    /// Publishes a fresh allocation, returning a conflict if the name exists.
    async fn create_allocated(
        &self,
        _allocation: ReservedAllocation,
        _bytes: Bytes,
    ) -> Result<Option<rtdb_types::PhysicalObjectPublication>> {
        Err(Error::Closed(
            "The store has no create-only allocation path".into(),
        ))
    }
    async fn put_file(&self, key: &ObjectKey, source: &Path) -> Result<()>;
    /// Publishes from a private file descriptor without requiring a plaintext path.
    async fn put_private_file(&self, _key: &ObjectKey, _source: File, _with_publication: bool)
        -> Result<Option<rtdb_types::PhysicalObjectPublication>> {
        Err(Error::Closed("The store has no private file publication".into()))
    }
    /// Returns the identity from the successful write or from the read that verified an identical existing object.
    async fn put_with_publication(&self, key: &ObjectKey, bytes: Bytes) -> Result<Option<rtdb_types::PhysicalObjectPublication>> {
        self.put(key, bytes).await?;
        Ok(None)
    }
    async fn put_file_with_publication(&self, key: &ObjectKey, source: &Path) -> Result<Option<rtdb_types::PhysicalObjectPublication>> {
        self.put_file(key, source).await?;
        Ok(None)
    }
    /// Publishes a unit: a data file, catalog page or derived artefact, which a sealing store seals first, laid out in
    /// pages as `form` declares. A plain `put` or `put_file` of a unit lays it out as [`ObjectForm::Opaque`].
    async fn put_unit(&self, key: &ObjectKey, _form: ObjectForm, bytes: Bytes) -> Result<StoredUnit> {
        let stored = StoredUnit { sha256: sha256(&bytes), length: bytes.len() as u64, sealed: None };
        self.put(key, bytes).await?;
        Ok(stored)
    }
    async fn put_unit_file(&self, key: &ObjectKey, _form: ObjectForm, source: &Path) -> Result<StoredUnit> {
        let path = source.to_path_buf();
        let (sha256, length) = tokio::task::spawn_blocking(move || file_sha256(&path)).await
            .map_err(|error| Error::Task(error.to_string()))??;
        self.put_file(key, source).await?;
        Ok(StoredUnit { sha256, length, sealed: None })
    }
    /// Returns the object names reported under a directory, ordered lexicographically.
    /// A listing may observe concurrent writes or deletions while enumerating the names.
    async fn list(&self, directory: Option<&ObjectKey>) -> Result<Vec<StoredObject>>;
    async fn delete(&self, key: &ObjectKey) -> Result<()>;
    /// Deletes the granted address and reports the confirmed provider outcome.
    async fn delete_granted(&self, _deletion: GrantedDeletion) -> Result<ConfirmedDeletion> {
        Err(Error::Closed(
            "The store has no reclamation provider".into(),
        ))
    }
    /// Whether block collection may submit offloaded payloads for deferred reclamation.
    fn queues_offloaded_payload_reclamation(&self) -> bool { false }
    /// Reclaims an unreachable immutable object in a residence with local settlement.
    /// A false result leaves the collector's obligation pending.
    async fn reclaim_unreachable_object(&self, _key: &ObjectKey) -> Result<bool> {
        Ok(false)
    }
    /// Drops any copy of the object held on this node, leaving the remote object untouched.
    async fn forget(&self, _key: &ObjectKey) -> Result<()> { Ok(()) }
    /// The object as a file on this node's disk, for a reader that maps it rather than holding its bytes; `None` where the store keeps no local file.
    async fn local_file(&self, _key: &ObjectKey) -> Result<Option<LocalFile>> { Ok(None) }
    /// Opens an existing local copy while leaving storage untouched on a cache miss.
    async fn cached_local_file(&self, key: &ObjectKey) -> Result<Option<LocalFile>> { self.local_file(key).await }

    async fn copy(&self, source: &ObjectKey, destination: &ObjectKey) -> Result<()> {
        self.put(destination, self.get(source).await?).await
    }
}

pub(crate) fn wrong_size(key: &ObjectKey, length: usize) -> Error {
    Error::ImmutableLength { key: key.to_string(), length }
}

/// Returns the unsupported anomaly for a store attachment with no recoverable search staging owner.
pub fn unsupported_search_staging() -> rtdb_types::Anomaly {
    rtdb_types::Anomaly::unsupported("rtdb.storage/search-staging-unsupported", "This store has no recoverable search staging owner")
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

impl MemoryStore {
    fn create_object(&self, key: ObjectKey, bytes: Bytes) -> Result<()> {
        let mut objects = self.objects.write();
        match objects.entry(key) {
            std::collections::btree_map::Entry::Vacant(slot) => {
                slot.insert(bytes);
                Ok(())
            }
            std::collections::btree_map::Entry::Occupied(slot) => {
                Err(Error::ConflictingObject(slot.key().to_string()))
            }
        }
    }
}

#[async_trait]
impl ObjectStore for MemoryStore {
    /// The catalog digest is checked by the sealing layer above, which holds the read tiers; a provider returns what
    /// `get` does.
    async fn get_expecting_sealed(&self, key: &ObjectKey, _expected: &ExpectedObject) -> Result<Bytes> { self.get(key).await }
    fn open_reclamation_ledger(
        &self,
        database: DatabaseId,
        cipher: Arc<Cipher>,
    ) -> rtdb_types::Result<ReclamationLedger> {
        let ledger = self.reclamation.get_or_init(Ledger::memory).clone();
        Ok(ReclamationLedger::new(ledger, database, cipher))
    }

    // The map hands readers owned bytes before the atomic removal.
    async fn reclaim_unreachable_object(&self, key: &ObjectKey) -> Result<bool> {
        self.delete(key).await?;
        Ok(true)
    }
    fn permits_shared_read_cache(&self) -> bool { true }
    async fn search_staging_owner(&self) -> rtdb_types::Result<Option<rtdb_format::search_manifest::SearchStagingOwner>> { Ok(None) }
    async fn head(&self, key: &ObjectKey) -> Result<StoredObject> {
        let objects = self.objects.read();
        let bytes = objects.get(key).ok_or_else(|| Error::MissingObject(key.to_string()))?;
        Ok(StoredObject { key: key.clone(), size: bytes.len() as u64 })
    }

    async fn get(&self, key: &ObjectKey) -> Result<Bytes> {
        self.objects.read().get(key).cloned().ok_or_else(|| Error::MissingObject(key.to_string()))
    }

    async fn get_fresh_exact(&self, key: &ObjectKey, length: usize) -> Result<Bytes> {
        let bytes = self.get(key).await?;
        if bytes.len() != length { return Err(wrong_size(key, length)); }
        Ok(bytes)
    }

    async fn get_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<Bytes> {
        let bytes = self.get(key).await?;
        Ok(bytes.slice(checked_range(key, range, bytes.len() as u64)?))
    }

    async fn put(&self, key: &ObjectKey, bytes: Bytes) -> Result<()> {
        let mut objects = self.objects.write();
        match objects.get(key) {
            Some(existing) if existing != &bytes => Err(Error::ConflictingObject(key.to_string())),
            Some(_) => Ok(()),
            None => { objects.insert(key.clone(), bytes); Ok(()) }
        }
    }

    async fn create_ledger_revision(
        &self,
        revision: &StoreLedgerRevision,
        bytes: Bytes,
    ) -> Result<()> {
        self.create_object(revision.key().clone(), bytes)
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

    async fn create_allocated(
        &self,
        allocation: ReservedAllocation,
        bytes: Bytes,
    ) -> Result<Option<rtdb_types::PhysicalObjectPublication>> {
        self.create_object(ObjectKey::new(allocation.name().to_string())?, bytes)?;
        Ok(None)
    }

    async fn put_file(&self, key: &ObjectKey, source: &Path) -> Result<()> {
        let bytes = tokio::fs::read(source).await.map_err(|error| Error::io(source, error))?;
        self.put(key, Bytes::from(bytes)).await
    }

    async fn list(&self, directory: Option<&ObjectKey>) -> Result<Vec<StoredObject>> {
        Ok(self.objects.read().iter()
            .filter(|(key, _)| directory.is_none_or(|directory| key.is_under(directory)))
            .map(|(key, value)| StoredObject { key: key.clone(), size: value.len() as u64 }).collect())
    }

    async fn delete(&self, key: &ObjectKey) -> Result<()> {
        self.objects.write().remove(key);
        Ok(())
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
    swept: Option<std::time::Instant>,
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
        if due { objects.swept = Some(std::time::Instant::now()); }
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum WriteMode {
    Create,
    ImmutableRetry,
}

impl LocalStore {
    pub fn root(&self) -> &Path { &self.root }

    pub(crate) fn io_region(&self) -> &Arc<IoRegion> { &self.io }

    /// Admits scratch writes for a local checkpoint until the batch finishes or is dropped.
    /// Returns no batch when the platform or descriptor limit precludes staging.
    pub async fn begin_checkpoint_publication(&self) -> Result<Option<crate::LocalPublicationBatch<'_>>> {
        crate::LocalPublicationBatch::open(self, false).await
    }

    /// Admits a batch whose staged objects are published together as segment files.
    /// With `checkpoint-bench`, `RTDB_BENCH_SEGMENT_WRITEV=false` selects streaming writes for buffered members.
    /// `RTDB_BENCH_SEGMENT_PUBLISHERS` limits concurrent segment publications per process in that build.
    pub async fn begin_segment_publication(&self) -> Result<Option<crate::LocalPublicationBatch<'_>>> {
        crate::LocalPublicationBatch::open(self, true).await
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
    pub fn with_catalog_ledger(mut self, replica_epoch: rtdb_types::StorageEpoch) -> Self {
        self.catalog = Some(Arc::new(crate::local_catalog::LocalCatalogLedger::new(self.root.clone(), replica_epoch, self.apple_sync)));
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

    async fn publish_bytes(&self, key: &ObjectKey, bytes: Bytes, mode: WriteMode) -> Result<()> {
        let (root, path, key) = (self.root.clone(), self.path(key), key.clone());
        let catalog = self.catalog.clone();
        let apple_sync = self.apple_sync;
        let segments = Arc::clone(&self.segments);
        self.io
            .run_sized(bytes.len() as u64, move || {
                check_key(&key)?;
                if let Some(member) = segments.open(&key)? {
                    return match mode {
                        WriteMode::Create => Err(Error::ConflictingObject(key.to_string())),
                        WriteMode::ImmutableRetry => same_member_bytes(&member, &key, &bytes),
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
                        if mode == WriteMode::Create {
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

    let root_directory = rtdb_types::directory_io::open_for_sync(root).map_err(|error| Error::io(root, error))?;
    let device = root_directory.metadata().map_err(|error| Error::io(root, error))?.dev();
    for parent in path.ancestors().skip(1).take_while(|parent| *parent != root) {
        let directory = rtdb_types::directory_io::open_for_sync(parent).map_err(|error| Error::io(parent, error))?;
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

#[async_trait]
impl ObjectStore for LocalStore {
    /// The catalog digest is checked by the sealing layer above, which holds the read tiers; a provider returns what
    /// `get` does.
    async fn get_expecting_sealed(&self, key: &ObjectKey, _expected: &ExpectedObject) -> Result<Bytes> { self.get(key).await }
    // An opened immutable inode survives unlink. An unopened one retries the new replay base.
    async fn reclaim_unreachable_object(&self, key: &ObjectKey) -> Result<bool> {
        self.delete(key).await?;
        Ok(true)
    }
    fn permits_shared_read_cache(&self) -> bool { true }
    fn apple_sync(&self) -> AppleSync { self.apple_sync }
    fn local_maintenance_store(&self) -> Option<&LocalStore> { Some(self) }
    fn open_reclamation_ledger(
        &self,
        database: DatabaseId,
        cipher: Arc<Cipher>,
    ) -> rtdb_types::Result<ReclamationLedger> {
        Ok(ReclamationLedger::new(Ledger::local(self), database, cipher))
    }
    fn checkpoint_publication_store(&self) -> Option<&LocalStore> { Some(self) }
    fn syncs_checkpoints(&self) -> bool { true }

    fn defers_trie_releases(&self) -> bool { self.catalog.is_some() }
    fn releases_receipt_l0(&self) -> bool { self.catalog.is_some() }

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

    async fn search_staging_owner(&self) -> rtdb_types::Result<Option<rtdb_format::search_manifest::SearchStagingOwner>> {
        use rtdb_format::search_manifest::SearchStagingOwner;
        let ledger = self.catalog.clone().ok_or_else(unsupported_search_staging)?;
        let attachment = self.io.read(ledger, (), |ledger, _| ledger.search_attachment()).await?;
        Ok(Some(SearchStagingOwner::Local { attachment }))
    }

    async fn search_staging_drained(&self, owner: rtdb_format::search_manifest::SearchStagingOwner)
        -> rtdb_types::Result<bool> {
        let (Some(ledger), rtdb_format::search_manifest::SearchStagingOwner::Local { attachment }) = (self.catalog.clone(), owner)
            else { return Ok(false); };
        Ok(self.io.read(ledger, attachment, |ledger, &attachment| ledger.search_drained(attachment)).await?)
    }

    fn releases_exact_search_runs(&self) -> bool { self.catalog.is_some() }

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

    async fn get(&self, key: &ObjectKey) -> Result<Bytes> {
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

    async fn get_fresh_exact(&self, key: &ObjectKey, length: usize) -> Result<Bytes> {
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

    async fn get_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<Bytes> {
        let segments = Arc::clone(&self.segments);
        let bytes = range.end.saturating_sub(range.start);
        self.io.read_sized(bytes, self.root.clone(), (key.clone(), range), move |root, (key, range)| {
            check_key(key)?;
            if let Some(member) = segments.open(key)? { return member.read_range(key, range.clone()); }
            read_local_range(&root.join(key.as_str()), key, range.clone())
        }).await
    }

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

    async fn put(&self, key: &ObjectKey, bytes: Bytes) -> Result<()> {
        self.publish_bytes(key, bytes, WriteMode::ImmutableRetry)
            .await
    }

    async fn create_ledger_revision(
        &self,
        revision: &StoreLedgerRevision,
        bytes: Bytes,
    ) -> Result<()> {
        self.publish_bytes(revision.key(), bytes, WriteMode::Create)
            .await
    }

    async fn create_allocated(
        &self,
        allocation: ReservedAllocation,
        bytes: Bytes,
    ) -> Result<Option<rtdb_types::PhysicalObjectPublication>> {
        self.publish_bytes(&ObjectKey::new(allocation.name().to_string())?, bytes, WriteMode::Create)
            .await?;
        Ok(None)
    }

    async fn put_file(&self, key: &ObjectKey, source: &Path) -> Result<()> {
        let admission = self.io.admit_read(self.root.clone(), source.to_path_buf())?;
        let file = File::open(source).map_err(|error| Error::io(source, error))?;
        let local = LocalFile::whole(file).map_err(|error| Error::io(source, error))?;
        self.publish_file(key, AdmittedFile { file: local.into_reader(), _admission: admission }).await
    }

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

    async fn delete_granted(&self, deletion: GrantedDeletion) -> Result<ConfirmedDeletion> {
        let key = deletion.key().clone();
        self.remove_in_region(key, move || deletion.confirm(Settled::Deleted)).await
    }

    async fn forget(&self, key: &ObjectKey) -> Result<()> {
        check_key(key)?;
        if self.segments.holds(key)? { return Ok(()); }
        let evicted = self.mapped.lock().evict(&self.path(key));
        drop(evicted);
        Ok(())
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
        for key in ["keys", "keys/d/lineage/00", "keys/cell/logkeeper/p/epoch/1"] {
            assert!(matches!(ObjectKey::new(key), Err(Error::InvalidKey(_))), "{key}");
        }
        assert!(ObjectKey::new("tables/keys/data").is_ok(), "only the top-level directory is the key home's");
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
        assert_eq!(full.get(&key).await.unwrap().as_ref(), b"full");
        assert_eq!(fsync.get(&key).await.unwrap().as_ref(), b"fsync");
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
        assert_eq!(store.get(&root).await.unwrap().as_ref(), b"root");
        assert_eq!(store.get_fresh_exact(&data, 10).await.unwrap().as_ref(), b"0123456789");
        assert!(store.get_fresh_exact(&data, 9).await.is_err());
        assert_eq!(store.get_range(&data, 2..5).await.unwrap().as_ref(), b"234");
        assert!(matches!(store.get_range(&data, 8..11).await, Err(Error::InvalidRange { .. })));
        let scanned = store.get_reserved_scan_range(&data, 7..10, ReadReservation::new(3, ())).await.unwrap();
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
        assert_eq!(store.get(&root).await.unwrap().as_ref(), b"root");

        let copy = tempfile::tempdir().unwrap();
        let destination = LocalStore::open(copy.path()).unwrap();
        store.copy_to(&root, &destination, &root).await.unwrap();
        assert_eq!(destination.get(&root).await.unwrap().as_ref(), b"root");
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
            drop(store.get_reserved_scan_range(&data, 0..4, ReadReservation::new(4, ())).await.unwrap());
            store.delete(&root).await.unwrap();
            assert!(matches!(store.get(&root).await, Err(Error::MissingObject(_))));
            assert_eq!(store.get(&data).await.unwrap().as_ref(), b"data-bytes");
            store.close_and_wait().await;
        }
        let files = segment_files(location.path());
        assert_eq!(files.len(), 1, "the rewrite replaces its segment");
        assert!(files[0].to_str().unwrap().ends_with("-0000000000000001.seg"));
        let on_disk = fs::read(&files[0]).unwrap();
        assert!(!on_disk.windows(17).any(|window| window == b"erased-root-bytes"), "a deleted member's bytes leave the disk");

        let store = LocalStore::open(location.path()).unwrap();
        assert!(matches!(store.head(&root).await, Err(Error::MissingObject(_))), "a deleted member stays deleted after a restart");
        assert_eq!(store.get(&data).await.unwrap().as_ref(), b"data-bytes");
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
        assert_eq!(store.get(&ObjectKey::new("blocks/b03.binpb").unwrap()).await.unwrap().as_ref(), b"three");
        assert_eq!(store.list(None).await.unwrap().len(), 4);
        let names: Vec<_> = segment_files(root).iter().map(|path| path.file_name().unwrap().to_str().unwrap().to_owned()).collect();
        assert_eq!(names, vec!["aaaa-0000000000000000.seg", "bbbb-0000000000000001.seg", "cccc-0000000000000001.seg"],
            "a segment sharing keys is rewritten without them or removed, and an earlier generation is removed");
        store.delete(&ObjectKey::new("blocks/b01.binpb").unwrap()).await.unwrap();
        assert_eq!(store.get(&ObjectKey::new("blocks/b04.binpb").unwrap()).await.unwrap().as_ref(), b"four");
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
        assert!(matches!(store.get(&ObjectKey::new("blocks/b01.binpb").unwrap()).await, Err(Error::Task(_))));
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
        assert_eq!(store.get(&ObjectKey::new("blocks/b02.binpb").unwrap()).await.unwrap().as_ref(), b"two");
        store.close_and_wait().await;
    }

    #[tokio::test]
    async fn segment_files_are_not_objects() {
        let location = tempfile::tempdir().unwrap();
        let store = LocalStore::open(location.path()).unwrap();
        store.install_segment(members(&[("blocks/b01.binpb", b"root")])).await.unwrap();
        let file = ObjectKey::new(format!("~segments/{}", segment_files(location.path())[0].file_name().unwrap().to_str().unwrap())).unwrap();
        assert!(matches!(store.get(&file).await, Err(Error::InvalidKey(_))));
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
        assert!(matches!(store.get(&ObjectKey::new("blocks/b01.binpb").unwrap()).await, Err(Error::MissingObject(_))));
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
}
