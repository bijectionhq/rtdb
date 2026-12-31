//! Persisted trie pages and metadata read through a funded storage view.
#![allow(clippy::disallowed_types, reason = "Allocations are counted once each and summed, and a sum does not depend on the walk.")]

use rtdb_value::error::public;
use std::{collections::{BTreeMap, BTreeSet}, io::Cursor, sync::{Arc, OnceLock}};

use super::{last_below::{LastBelow, Parts}, page_choice::{self, IdSummary, PageSeen}, page_routes::Routes, read_ahead::ReadAhead};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reader_step;
use arrow_buffer::Buffer;
use bytes::Bytes;
use futures::stream::{FuturesOrdered, StreamExt};
use rtdb_columnar::{FundedBatch, FundedColumn, from_field};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::{
    batch::EventBatch,
    ipc::{PageDecoder, PageProjection},
    keyed_page::KeyedPage,
    metadata::{MetadataFile, MetadataNode, OpenedPointDirectory, StoredIndex, UnrootedIndex, unrooted},
    page_directory::PageDirectory,
    page_times::PageTimes,
    run_index::{Membership, PointDirectory, PointNode},
    zone_map::{CompiledZoneMapQuery, PageZoneMap, ZoneMapDecision, ZoneMapFilter, ZoneMapQuery},
};
use rtdb_ipc::{arrow_tail::{TAIL_BYTES, TailFault, footer_place}, inspect_file_reserved};
use rtdb_format_keys::table_keys::TableSlug;
use rtdb_unit_contract::key::ObjectKey;
use rtdb_unit_store::{cache::{BufferPool, CacheLease}, decoded_page::{CachedEventPage, ResidentKeyedMetadata, ResidentMembershipBlock, ResidentPage, ResidentPointDirectory}, damaged::StoredKind, unit_store::UnitStore};

use rtdb_storage_encoding::{time::EventOp, id::Iid};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};

use rtdb_catalog::CatalogTrie;
use rtdb_format::{metadata::iid_path::path_too_long, page_walk::{self, IndexOps, Kind as NodeKind}};
use rtdb_storage_encoding::byte_sum::ByteSum;
use crate::live::IndexBatch;

/// Default number of persisted pages prefetched concurrently ahead of the active page.
pub const DEFAULT_PREFETCH_LOOKAHEAD_PAGES: usize = 6;

/// Default maximum in-flight byte budget per scan for async cold-tier lookahead prefetching (16 MiB).
pub const DEFAULT_PREFETCH_MAX_IN_FLIGHT_BYTES: usize = 16 << 20;

/// Configuration for bounded async parallel cold-tier lookahead prefetching.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PrefetchConfig {
    /// Maximum number of pages fetched concurrently (`1` = serial, default = `6`).
    pub lookahead_pages: usize,
    /// Upper bound on estimated in-flight bytes across prefetched pages (also capped by available `MemoryBudget`).
    pub max_in_flight_bytes: usize,
}

impl Default for PrefetchConfig {
    fn default() -> Self {
        Self {
            lookahead_pages: DEFAULT_PREFETCH_LOOKAHEAD_PAGES,
            max_in_flight_bytes: DEFAULT_PREFETCH_MAX_IN_FLIGHT_BYTES,
        }
    }
}

impl PrefetchConfig {
    /// Serial (no lookahead) configuration for single-page fetches or comparisons.
    pub const fn serial() -> Self {
        Self {
            lookahead_pages: 1,
            max_in_flight_bytes: usize::MAX,
        }
    }

    pub const fn with_max_in_flight_bytes(mut self, max_in_flight_bytes: usize) -> Self {
        self.max_in_flight_bytes = max_in_flight_bytes;
        self
    }

    pub(crate) fn normalized_lookahead(self) -> usize {
        reader_step::normalized_lookahead(self.lookahead_pages)
    }
}

/// Refuses a page that has something beside its rows, except for a read that no state of a page may stop: that of an erase,
/// which clears it. A merge does not read here.
pub fn refuse_uncleared(rows_only: bool, memory: &MemoryBudget) -> Result<()> {
    if rows_only || memory.may_go_beyond() { return Ok(()); }
    Err(crate::errors::UNCLEARED_PAGE.because("A stored page has bytes under a null or beside its rows"))
}

fn event_batch_iids_sorted(events: &EventBatch) -> bool {
    use arrow_array::Array as _;
    let Ok(iids) = events.iids() else {
        return false;
    };
    match iids {
        rtdb_columnar::IidView::Plain(values) => {
            let offset = values.offset();
            let len = values.len();
            let Some(raw) = values.value_data().get(offset * 16..(offset + len) * 16) else { return false };
            let (keys, tail) = raw.as_chunks::<16>();
            tail.is_empty() && keys.is_sorted()
        }
        _ => false,
    }
}

/// The first and second eight bytes of a digest, as little-endian words.
fn digest_words(digest: &[u8; 32]) -> (u64, u64) {
    let (mut first, mut second) = ([0; 8], [0; 8]);
    first.copy_from_slice(&digest[..8]);
    second.copy_from_slice(&digest[8..16]);
    (u64::from_le_bytes(first), u64::from_le_bytes(second))
}

fn metadata_cache_fingerprint(object_digest: &[u8; 32], length: u64) -> u64 {
    // Domain tag 0x04 distinguishes decoded trie metadata from data pages (0x01/0x02) and index sections (0x03).
    // Exact collision resistance is enforced by full 32-byte `object_digest` + `length` checks in `get_decoded`.
    let (a, b) = digest_words(object_digest);
    a.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ b.rotate_left(17) ^ length.wrapping_mul(0xbf58_476d_1ce4_e5b9) ^ 0x0404_0404_0404_0404
}

fn point_directory_cache_fingerprint(object_digest: &[u8; 32], length: u64, prefix_length: u32) -> u64 {
    // Domain tag 0x06 distinguishes compact run-index point directories.
    // Exact collision resistance is enforced by full 32-byte `object_digest`, `length`, and `prefix_length`.
    let (a, b) = digest_words(object_digest);
    a.wrapping_mul(0x9e37_79b9_7f4a_7c15)
        ^ b.rotate_left(29)
        ^ length.wrapping_mul(0xbf58_476d_1ce4_e5b9)
        ^ u64::from(prefix_length).rotate_left(11)
        ^ 0x0606_0606_0606_0606
}

/// Returns `(fill_generation, leases)` covering every flushed trie's metadata and data units
/// currently resident in `storage`'s decoded cache under live [`rtdb_unit_store::cache::DecodedLease`]s.
/// Returns `None` if any trie lacks a live cached metadata lease or (for non-empty tries) a live
/// cached data-page lease, or if a cache invalidation raced during inspection.
pub fn resident_trie_leases(
    storage: &BufferPool,
    tries: &[&CatalogTrie],
) -> Option<(u64, Vec<(ObjectKey, rtdb_unit_store::cache::DecodedLease)>)> {
    let generation = storage.budget().fill_generation();
    let full = PreparedProjection::new(DataProjection::Full);
    let id_col = ["_id".to_owned()];
    let id_only = PreparedProjection::new(DataProjection::PutColumns(&id_col));
    let mut leases = Vec::with_capacity(tries.len().saturating_mul(2));
    for trie in tries {
        let cached_meta = resident_meta_entry(storage, trie)?;
        leases.push((trie.metadata_key(), cached_meta.lease.clone()));
        if !cached_meta.pages.is_empty() {
            leases.push((trie.data_key(), resident_data_lease(storage, trie, &cached_meta.pages, full, id_only)?));
        }
    }
    (storage.budget().fill_generation() == generation).then_some((generation, leases))
}

fn resident_meta_entry(storage: &BufferPool, trie: &CatalogTrie) -> Option<Arc<ResidentKeyedMetadata>> {
    let meta_key = trie.metadata_key();
    let meta_digest = trie.metadata_file.expected.as_ref()?.sha256;
    let meta_length = trie.metadata_file_size?;
    let meta_fp = metadata_cache_fingerprint(&meta_digest, meta_length);
    storage.get_decoded::<ResidentKeyedMetadata>(&meta_key, 0, meta_fp, |cached| {
        cached.lease.admits(storage, &meta_key) && cached.object_digest == meta_digest && cached.length == meta_length
    })
}

fn resident_data_lease(
    storage: &BufferPool, trie: &CatalogTrie, pages: &[KeyedPage],
    full: PreparedProjection<'_>, id_only: PreparedProjection<'_>,
) -> Option<rtdb_unit_store::cache::DecodedLease> {
    let data_key = trie.data_key();
    let data_digest = trie.data.expected.as_ref()?.sha256;
    pages.iter().find_map(|page| {
        resident_page_lease(storage, &data_key, page.page, data_digest, full)
            .or_else(|| resident_page_lease(storage, &data_key, page.page, data_digest, id_only))
    })
}

fn resident_page_lease(
    storage: &BufferPool, key: &ObjectKey, page: usize, digest: [u8; 32], proj: PreparedProjection<'_>,
) -> Option<rtdb_unit_store::cache::DecodedLease> {
    storage.get_decoded::<ResidentPage>(key, page, proj.fp, |cached| {
        cached.lease.admits(storage, key) && cached.projection == proj.identity && cached.object == Some(digest)
    }).map(|cached| cached.lease.clone())
}

fn membership_cache_fingerprint(object_digest: &[u8; 32], page: usize, range: &std::ops::Range<u64>) -> u64 {
    // Domain tag 0x05 distinguishes verified IID membership blocks.
    // Exact collision resistance is enforced by full 32-byte `object_digest` + `range` checks in `get_decoded`.
    let (a, b) = digest_words(object_digest);
    a.wrapping_mul(0x9e37_79b9_7f4a_7c15)
        ^ b.rotate_left(23)
        ^ (page as u64).wrapping_mul(0x94d0_49bb_1331_11eb)
        ^ range.start.rotate_left(7)
        ^ range.end.rotate_right(13)
        ^ 0x0505_0505_0505_0505
}

fn projection_fingerprint(kind_tag: u8, columns: Option<&[String]>) -> [u8; 32] {
    use sha2::{Digest, Sha256};

    let mut hasher = Sha256::new();
    hasher.update([kind_tag]);
    if let Some(cols) = columns {
        hasher.update((cols.len() as u64).to_le_bytes());
        for col in cols {
            hasher.update((col.len() as u64).to_le_bytes());
            hasher.update(col.as_bytes());
        }
    }
    hasher.finalize().into()
}

fn data_projection_fingerprint(projection: DataProjection<'_>) -> [u8; 32] {
    match projection {
        DataProjection::Full => projection_fingerprint(0x01, None),
        DataProjection::PutColumns(columns) => projection_fingerprint(0x02, Some(columns)),
    }
}

/// The refusal of a stored data file `key` that differs from what is recorded of it.
fn damaged_file(key: &ObjectKey, message: impl std::fmt::Display) -> Anomaly {
    crate::errors::CORRUPT_DATA_FILE.because(message).with_context("key", key.to_string().into())
}

fn invalid(code: rtdb_value::error::Code, message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(code, message.to_string())
}

/// The refusal for a persisted data file `key` whose leading bytes name no format ([`rtdb_format::detect_format`]).
fn unrecognized_magic(key: &ObjectKey) -> Anomaly {
    damaged_file(key, "Persisted event data file has unrecognized leading magic (expected ARROW1 or PAR1)")
}

/// One persisted object and its funded page layout for the life of a read.
pub struct PageReader {
    storage: Arc<BufferPool>,
    key: ObjectKey,
    published_size: Option<u64>,
    /// What the descriptor records of the object as it is stored. Never set for a page view, which no stored digest covers.
    published: Option<rtdb_blob::ExpectedObject>,
    known_format: Option<rtdb_format_keys::DataFormat>,
    opened: Option<OpenedLayout>,
    #[cfg(feature = "parquet")]
    parquet: Option<OpenedParquet>,
    /// The leaves of the file's metadata where it records no page directory, as that of a Parquet file.
    leaves: Option<usize>,
}

#[cfg(feature = "parquet")]
struct OpenedParquet {
    file: Arc<rtdb_format::parquet::ParquetEventFile>,
    _opening: Arc<MemoryReservation>,
}

pub struct OpenedLayout {
    pub layout: Arc<CachedLayout>,
    _opening: Arc<MemoryReservation>,
}

#[derive(Clone, Copy)]
pub enum DataProjection<'a> {
    Full,
    PutColumns(&'a [String]),
}

/// Precomputed projection identity avoiding repeated SHA-256 hashing across pages of one scan.
#[derive(Clone, Copy)]
pub(crate) struct PreparedProjection<'a> {
    projection: DataProjection<'a>,
    identity: [u8; 32],
    fp: u64,
}

impl<'a> PreparedProjection<'a> {
    pub(crate) fn new(projection: DataProjection<'a>) -> Self {
        let identity = data_projection_fingerprint(projection);
        let (fp, _) = digest_words(&identity);
        Self { projection, identity, fp }
    }
}

/// Counters tracking O(1) zone-map page pruning before page fetches/decodes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ZoneMapPruningStats {
    pub pages_considered: u64,
    pub pages_skipped: u64,
    pub pages_skipped_empty: u64,
    pub pages_skipped_label: u64,
    pub pages_skipped_valid_time: u64,
    pub pages_skipped_erased: u64,
    pub pages_decoded: u64,
}

impl ZoneMapPruningStats {
    pub fn record_decision(&mut self, decision: ZoneMapDecision) {
        self.pages_considered = reader_step::count_page(self.pages_considered);
        match decision {
            ZoneMapDecision::MayMatch => {}
            ZoneMapDecision::SkipEmpty => {
                self.pages_skipped = reader_step::count_page(self.pages_skipped);
                self.pages_skipped_empty = reader_step::count_page(self.pages_skipped_empty);
            }
            ZoneMapDecision::SkipOutOfScope => {
                self.pages_skipped = reader_step::count_page(self.pages_skipped);
                self.pages_skipped_label = reader_step::count_page(self.pages_skipped_label);
            }
            ZoneMapDecision::SkipValidTime => {
                self.pages_skipped = reader_step::count_page(self.pages_skipped);
                self.pages_skipped_valid_time = reader_step::count_page(self.pages_skipped_valid_time);
            }
            ZoneMapDecision::SkipAllErased => {
                self.pages_skipped = reader_step::count_page(self.pages_skipped);
                self.pages_skipped_erased = reader_step::count_page(self.pages_skipped_erased);
            }
        }
    }

    pub fn record_decoded(&mut self) {
        self.pages_decoded = reader_step::count_page(self.pages_decoded);
    }
}

impl PageReader {
    pub fn storage(&self) -> &BufferPool { &self.storage }
    pub fn key(&self) -> &ObjectKey { &self.key }
    pub fn opened(&self) -> Option<&OpenedLayout> { self.opened.as_ref() }
    pub fn directory(&self) -> Option<&Arc<PageDirectory>> {
        self.opened.as_ref().and_then(|opened| opened.layout.directory.as_ref())
    }
    pub fn zone_map(&self, page: usize) -> Option<&PageZoneMap> {
        self.directory().and_then(|dir| dir.zone_map(page))
    }
    pub fn zone_map_salt(&self) -> Option<&[u8; 32]> {
        self.directory().and_then(|dir| dir.zone_map_salt())
    }
    pub fn evaluate_zone_map(&self, page: usize, filter: &ZoneMapFilter<'_>) -> ZoneMapDecision {
        self.directory()
            .map_or(ZoneMapDecision::MayMatch, |dir| dir.evaluate_zone_map(page, filter))
    }
    pub fn compile_zone_map_query(&self, query: &ZoneMapQuery) -> Option<CompiledZoneMapQuery> {
        self.directory().and_then(|dir| dir.compile_zone_map_query(query))
    }
    pub fn evaluate_compiled_zone_map_query(
        &self,
        page: usize,
        compiled: &CompiledZoneMapQuery,
    ) -> ZoneMapDecision {
        self.directory().map_or(ZoneMapDecision::MayMatch, |dir| {
            dir.evaluate_compiled_zone_map_query(page, compiled)
        })
    }
    pub fn clear_layout(&mut self) {
        self.opened = None;
        #[cfg(feature = "parquet")]
        { self.parquet = None; }
    }

    /// Immediately purges every cached decoded page for `key` across all projections in `storage`.
    pub fn invalidate_decoded_unit(storage: &BufferPool, key: &ObjectKey) -> usize {
        storage.budget().invalidate_decoded_unit(key)
    }

    /// Immediately purges every cached decoded page for this reader's unit across all projections.
    pub fn invalidate_decoded(&self) -> usize {
        self.storage.budget().invalidate_decoded_unit(&self.key)
    }

    /// Total cold Arrow IPC / Zstd page decodes executed across `storage`'s cache budget.
    pub fn page_decodes(storage: &BufferPool) -> u64 {
        storage.budget().page_decodes()
    }

    /// Estimated wire/in-flight byte size of `page` used for lookahead prefetch backpressure.
    pub(crate) fn estimated_page_bytes(&self, page: usize) -> usize {
        let range = self.opened.as_ref().and_then(|opened| opened.layout.decoder.page_range(page).ok());
        reader_step::wire_estimate(range.map(|range| (range.start, range.end)))
    }

    pub fn new(storage: &Arc<BufferPool>, key: ObjectKey) -> Self {
        let known_format = rtdb_format_keys::DataFormat::from_key(key.as_str());
        Self {
            storage: Arc::clone(storage), key, published_size: None, published: None, known_format, opened: None, leaves: None,
            #[cfg(feature = "parquet")]
            parquet: None,
        }
    }

    pub fn for_trie(storage: &Arc<BufferPool>, trie: &CatalogTrie) -> Result<Self> {
        let mut reader = Self::new(storage, trie.data_key());
        reader.known_format = trie.data_format.or(reader.known_format);
        reader.published = trie.data_object();
        reader.published_size = Some(u64::try_from(trie.data_file_size).map_err(|error| invalid(crate::errors::FILE_SIZE, error))?);
        if reader_step::trie_inferred_arrow(reader.known_format.is_some(), u32::try_from(trie.key.level()).unwrap_or(u32::MAX), trie.run_index.is_some()) {
            reader.known_format = Some(rtdb_format_keys::DataFormat::ArrowIpc);
        }
        Ok(reader)
    }

    fn published_digest(&self) -> Option<[u8; 32]> { self.published.map(|object| object.sha256) }

    fn parquet_open(&self) -> bool {
        #[cfg(feature = "parquet")]
        { self.parquet.is_some() }
        #[cfg(not(feature = "parquet"))]
        { false }
    }

    /// Detects whether this persisted data file is Arrow IPC or Apache Parquet.
    /// Already-opened Arrow directories, L0/warm Arrow tries, and explicit `.arrow`/`.parquet` keys
    /// resolve with zero I/O; content-addressed `~objects/...` cold runs peek the leading 6-byte magic and
    /// decide by [`rtdb_format::detect_format`]: a file shorter than four bytes or with an unknown magic is
    /// refused, never read as Arrow.
    pub async fn detect_format(&self, memory: &Arc<MemoryBudget>) -> Result<rtdb_format_keys::DataFormat> {
        #[cfg(test)]
        FORMAT_DETECTIONS.with(|calls| calls.set(calls.get() + 1));
        let size = self.probe_file_size().await?;
        match reader_step::format_probe_action(self.opened.is_some(), self.parquet_open(), self.known_format.is_some(), size) {
            reader_step::FormatProbeAction::ArrowOpened => Ok(rtdb_format_keys::DataFormat::ArrowIpc),
            reader_step::FormatProbeAction::ParquetOpened => Ok(rtdb_format_keys::DataFormat::Parquet),
            reader_step::FormatProbeAction::Known => self.known_format.ok_or_else(|| unrecognized_magic(&self.key)),
            reader_step::FormatProbeAction::TooShort => Err(unrecognized_magic(&self.key)),
            reader_step::FormatProbeAction::PeekMagic => {
                let prefix = self.read_range(0..reader_step::magic_prefix_len(size), memory).await?;
                rtdb_format::detect_format(prefix.as_slice()).ok_or_else(|| unrecognized_magic(&self.key))
            }
        }
    }

    async fn probe_file_size(&self) -> Result<u64> {
        if self.opened.is_some() || self.parquet_open() || self.known_format.is_some() {
            return Ok(0);
        }
        match self.published_size {
            Some(size) => Ok(size),
            None => Ok(self.storage.scan_length(&self.key).await?),
        }
    }

    /// Returns `true` iff this persisted data file is encoded as Apache Parquet (`PAR1`).
    pub async fn is_parquet_data(&self, memory: &Arc<MemoryBudget>) -> Result<bool> {
        Ok(self.detect_format(memory).await? == rtdb_format_keys::DataFormat::Parquet)
    }

    /// Opens and caches this reader's Parquet file iff its data is encoded as Apache Parquet (`PAR1`).
    /// Returns `Ok(None)` for Arrow IPC data files without reading their body.
    #[cfg(feature = "parquet")]
    pub async fn ensure_parquet(
        &mut self,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Option<Arc<rtdb_format::parquet::ParquetEventFile>>> {
        match reader_step::parquet_ensure_action(self.parquet_open(), self.opened.is_some()) {
            reader_step::ParquetEnsureAction::AlreadyOpen => Ok(self.parquet.as_ref().map(|o| Arc::clone(&o.file))),
            reader_step::ParquetEnsureAction::SkipArrow => Ok(None),
            reader_step::ParquetEnsureAction::Detect => self.open_detected_parquet(memory).await,
        }
    }

    #[cfg(feature = "parquet")]
    async fn open_detected_parquet(
        &mut self, memory: &Arc<MemoryBudget>,
    ) -> Result<Option<Arc<rtdb_format::parquet::ParquetEventFile>>> {
        let format = self.detect_format(memory).await?;
        self.known_format = Some(format);
        if format != rtdb_format_keys::DataFormat::Parquet {
            return Ok(None);
        }
        let (event_file, opening) = self.open_event_file(memory).await?;
        let rtdb_format::EventFile::Parquet(file) = event_file else {
            return Ok(None);
        };
        let file = Arc::new(file);
        self.parquet = Some(OpenedParquet { file: Arc::clone(&file), _opening: opening });
        Ok(Some(file))
    }

    #[cfg(feature = "parquet")]
    fn decode_parquet_page(
        &self,
        parquet: &rtdb_format::parquet::ParquetEventFile,
        page: usize,
        memory: &Arc<MemoryBudget>,
        projection: DataProjection<'_>,
    ) -> Result<(arrow_array::RecordBatch, Arc<MemoryReservation>)> {
        let decoded = match projection {
            DataProjection::Full => parquet.read_row_group_reserved(page, None, true, memory),
            DataProjection::PutColumns(columns) => parquet.read_row_group_reserved(page, Some(columns), false, memory),
        }.map_err(|error| self.told(error))?;
        self.storage.record_page_decode();
        Ok(decoded)
    }

    /// Opens this persisted data file through [`BufferPool`] as a unified [`rtdb_format::EventFile`]
    /// (Arrow IPC or Apache Parquet) under `memory`.
    ///
    /// The whole object is read here, so it is held to the digest its descriptor records. A Parquet file has no page
    /// directory, and this is the check its pages rest on. Where its metadata was opened, it has a leaf for each page.
    pub async fn open_event_file(
        &self,
        memory: &Arc<MemoryBudget>,
    ) -> Result<(rtdb_format::EventFile, Arc<MemoryReservation>)> {
        self.load_event_file(memory).await.map_err(|error| self.told(error))
    }

    async fn load_event_file(&self, memory: &Arc<MemoryBudget>) -> Result<(rtdb_format::EventFile, Arc<MemoryReservation>)> {
        let lease = match (self.published_size, &self.published) {
            (Some(length), Some(expected)) => {
                let size = usize::try_from(length).map_err(|error| invalid(crate::errors::FILE_SIZE, error))?;
                self.storage.get_sealed_exact_or(&self.key, expected, size, memory).await?
            }
            (Some(length), None) => self.storage.scan_known_range(&self.key, length, 0..length, memory).await?,
            (None, _) => self.storage.get_or(&self.key, memory).await?,
        };
        let format = rtdb_format::detect_format(lease.as_slice()).ok_or_else(|| unrecognized_magic(&self.key))?;
        match format {
            rtdb_format_keys::DataFormat::ArrowIpc => {
                rtdb_catalog::io::open_event_input_with_format(
                    Cursor::new(lease),
                    rtdb_format_keys::DataFormat::ArrowIpc,
                    memory,
                )
            }
            #[cfg(not(feature = "parquet"))]
            rtdb_format_keys::DataFormat::Parquet => Err(Anomaly::from_code(rtdb_format::errors::PARQUET_UNSUPPORTED, "This reader has no Parquet decoder")),
            #[cfg(feature = "parquet")]
            rtdb_format_keys::DataFormat::Parquet => {
                let (file, reservation) = rtdb_format::parquet::ParquetEventFile::from_bytes_reserved(
                    Bytes::from_owner(lease),
                    memory,
                )?;
                if let Some(leaves) = self.leaves { self.require_leaf_per_page(leaves, file.page_count())?; }
                Ok((rtdb_format::EventFile::Parquet(file), reservation))
            }
        }
    }

    /// The error of this data file for what `message` says of its stored bytes. It names the file and is told once.
    pub fn damaged(&self, message: impl std::fmt::Display) -> Anomaly { self.told(damaged_file(&self.key, message)) }

    /// `error` of a read of this data file, told to an operator where it says that the file is damaged.
    pub fn told(&self, error: Anomaly) -> Anomaly { data_told(self.storage.object_store(), &self.key, error) }

    /// A page of this data file as events.
    pub fn events(&self, page: arrow_array::RecordBatch) -> Result<EventBatch> { EventBatch::new(page).map_err(|error| self.told(error)) }

    fn require_leaf_per_page(&self, leaves: usize, pages: usize) -> Result<()> {
        rtdb_format::metadata::require_leaf_per_page(leaves, pages)
            .map_err(|error| self.told(error))
    }

    fn with_page_directory(
        mut self, key: &ObjectKey, index: StoredPages<'_>, required: bool, memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let mut query_charge = None;
        let reserve = |bound: usize| -> Result<Arc<MemoryReservation>> {
            let opening = memory.reserve(bound)?;
            query_charge = Some(Arc::clone(&opening));
            Ok(opening)
        };
        let directory = match index {
            StoredPages::Whole(file) => file.page_directory(reserve),
            StoredPages::Unrooted(index) => index.page_directory(reserve),
        };
        let Some((directory, decoder)) = directory.map_err(|error| metadata_told(self.storage.object_store(), key, error))? else {
            if required { return Err(self.damaged("Published trie lacks its page directory")); }
            return Ok(self);
        };
        let file_size = directory.file_size();
        self.check_directory_length(file_size)?;
        let layout = Arc::new(CachedLayout {
            decoder: Arc::new(decoder), file_size, builder_bound: OnceLock::new(), _reservation: Arc::clone(directory.reservation()),
            _dictionaries: Vec::new(), directory: Some(Arc::new(directory)),
        });
        self.opened = Some(OpenedLayout {
            layout, _opening: query_charge.ok_or_else(|| invalid(crate::errors::PAGE_DIRECTORY, "A page directory reserved no memory for its layout"))?,
        });
        Ok(self)
    }

    pub fn with_point_directory(mut self, point: &PointDirectory, opening: Arc<MemoryReservation>) -> Result<Self> {
        let file_size = point.pages.file_size();
        self.check_directory_length(file_size)?;
        let layout = Arc::new(CachedLayout {
            decoder: Arc::clone(&point.decoder), file_size, builder_bound: OnceLock::new(),
            _reservation: Arc::clone(point.reservation()), _dictionaries: Vec::new(), directory: Some(Arc::clone(&point.pages)),
        });
        self.opened = Some(OpenedLayout { layout, _opening: opening });
        Ok(self)
    }

    pub fn with_metadata(self, metadata: &OpenedTrieMetadata, required: bool, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let mut file = self.with_every_page(metadata, required, memory)?;
        if metadata.point.is_some() { return Ok(file); }
        let leaves = metadata.file.leaf_count();
        match file.opened.as_ref().map(|opened| opened.layout.decoder.page_count()) {
            Some(pages) => file.require_leaf_per_page(leaves, pages)?,
            None => file.leaves = Some(leaves),
        }
        Ok(file)
    }

    /// As [`Self::with_metadata`], for whoever reads each page by its place in the file and asks no leaf where a row is.
    fn with_every_page(self, metadata: &OpenedTrieMetadata, required: bool, memory: &Arc<MemoryBudget>) -> Result<Self> {
        match &metadata.point {
            Some(point) => self.with_point_directory(&point.directory, Arc::clone(&point.reservation)),
            None => self.with_page_directory(&metadata.key, StoredPages::Whole(&metadata.file), required, memory),
        }
    }

    fn check_directory_length(&self, file_size: u64) -> Result<()> {
        if !reader_step::directory_length_valid(self.published_size, file_size) {
            return Err(self.damaged("Page directory differs from the published data length"));
        }
        Ok(())
    }

    pub async fn read_page(&self, page: usize, memory: &Arc<MemoryBudget>) -> Result<CacheLease> {
        let opened = self.open_layout_held()?;
        let range = opened.layout.decoder.page_range(page)?;
        let bytes = match self.storage.scan_known_range(&self.key, opened.layout.file_size, range, memory).await {
            Ok(bytes) => bytes,
            Err(error) => {
                let anomaly: Anomaly = error.into();
                if anomaly.has_detail(public::KEY_LOST) {
                    self.invalidate_decoded();
                }
                return Err(anomaly);
            }
        };
        opened.layout.verify_page(page, &bytes).map_err(|error| self.told(error))?;
        Ok(bytes)
    }

    pub async fn open(&mut self, memory: &Arc<MemoryBudget>) -> Result<&OpenedLayout> {
        if self.opened.is_none() {
            #[cfg(not(feature = "parquet"))]
            if self.is_parquet_data(memory).await? {
                return Err(Anomaly::from_code(rtdb_format::errors::PARQUET_UNSUPPORTED, "This reader has no Parquet decoder"));
            }
            let (layout, opening) = self.open_layout(memory).await.map_err(|error| self.told(error))?;
            self.opened = Some(OpenedLayout { layout, _opening: opening });
        }
        self.open_layout_held()
    }

    fn open_layout_held(&self) -> Result<&OpenedLayout> {
        self.opened.as_ref().ok_or_else(|| invalid(crate::errors::PAGE_DIRECTORY, "A page was read before its data file was opened"))
    }

    pub async fn page_rows(&mut self, page: usize, memory: &Arc<MemoryBudget>) -> Result<usize> {
        #[cfg(feature = "parquet")]
        if let Some(parquet) = self.ensure_parquet(memory).await? {
            return parquet.page_rows(page);
        }
        self.open(memory).await?;
        let opened = self.open_layout_held()?;
        self.opened_page_rows(page, memory, &opened.layout.decoder).await
    }

    async fn opened_page_rows(&self, page: usize, memory: &Arc<MemoryBudget>, decoder: &PageDecoder) -> Result<usize> {
        let metadata = self.read_range(decoder.page_metadata_range(page)?, memory).await?;
        decoder.page_rows(page, metadata.as_slice()).map_err(|error| self.told(error))
    }

    pub async fn decode_event_page(
        &mut self, page: usize, memory: &Arc<MemoryBudget>, projection: DataProjection<'_>, include_builder_bound: bool,
    ) -> Result<(arrow_array::RecordBatch, Arc<MemoryReservation>)> {
        self.storage.record_batch_requested();
        #[cfg(feature = "parquet")]
        if let Some(parquet) = self.ensure_parquet(memory).await? {
            return self.decode_parquet_page(&parquet, page, memory, projection);
        }
        self.open(memory).await?;
        self.decode_opened_event_page(page, memory, projection, include_builder_bound).await
    }

    async fn decode_entry(
        &self, page: usize, memory: &Arc<MemoryBudget>, projection: DataProjection<'_>,
        include_builder_bound: bool, wire: Option<CacheLease>,
    ) -> Result<(Arc<CachedEventPage>, Arc<MemoryReservation>)> {
        self.decode_entry_prepared(page, memory, PreparedProjection::new(projection), include_builder_bound, wire).await
    }

    async fn decode_entry_prepared(
        &self, page: usize, memory: &Arc<MemoryBudget>, prepared: PreparedProjection<'_>,
        include_builder_bound: bool, wire: Option<CacheLease>,
    ) -> Result<(Arc<CachedEventPage>, Arc<MemoryReservation>)> {
        self.load_where_it_fits(page, memory, prepared, include_builder_bound, wire).await.map_err(|error| self.told(error))
    }

    /// The page held in `memory`. An erase goes through one page after another, so a page that does not fit beside what its reads
    /// hold already is held alone.
    async fn load_where_it_fits(
        &self, page: usize, memory: &Arc<MemoryBudget>, prepared: PreparedProjection<'_>,
        include_builder_bound: bool, wire: Option<CacheLease>,
    ) -> Result<(Arc<CachedEventPage>, Arc<MemoryReservation>)> {
        match self.load_entry(page, memory, prepared, include_builder_bound, wire).await {
            Err(refused) if refused.code == rtdb_budget::errors::ERASE_READS_TOO_LONG => match memory.pages_of_erase()? {
                Some(pages) => self.load_entry(page, &pages, prepared, include_builder_bound, None).await,
                None => Err(refused),
            },
            read => read,
        }
    }

    async fn load_entry(
        &self, page: usize, memory: &Arc<MemoryBudget>, prepared: PreparedProjection<'_>,
        include_builder_bound: bool, wire: Option<CacheLease>,
    ) -> Result<(Arc<CachedEventPage>, Arc<MemoryReservation>)> {
        let layout = &self.open_layout_held()?.layout;
        let digest = layout.directory.as_ref().map(|directory| directory.digest(page)).transpose()?;
        if let Some(bytes) = &wire { layout.verify_page(page, bytes)?; }
        // The small fingerprint selects a candidate only. Bind the complete projection,
        // published object and page commitment before considering it a hit.
        let reusable = reader_step::page_cache_reusable(digest.is_some(), self.published_digest().is_some());
        if reusable && let Some(hit) = self.lookup_cached_page(layout, page, memory, prepared, digest, include_builder_bound)? {
            return Ok(hit);
        }
        let bytes = match wire { Some(bytes) => bytes, None => self.read_page(page, memory).await? };
        self.decode_and_publish_page(layout, page, memory, prepared, include_builder_bound, reusable, digest, bytes)
    }

    fn lookup_cached_page(
        &self, layout: &CachedLayout, page: usize, memory: &Arc<MemoryBudget>, prepared: PreparedProjection<'_>,
        digest: Option<[u8; 32]>, include_builder_bound: bool,
    ) -> Result<Option<(Arc<CachedEventPage>, Arc<MemoryReservation>)>> {
        let Some(cached) = self.storage.get_decoded::<ResidentPage>(&self.key, page, prepared.fp, |cached| {
            cached.lease.admits(&self.storage, &self.key)
                && cached.projection == prepared.identity && cached.digest == digest
                && cached.object == self.published_digest()
        }) else {
            return Ok(None);
        };
        self.storage.record_decoded_hit();
        refuse_uncleared(cached.entry.rows_only, memory)?;
        let bound = layout.with_builder_bound(cached.bound, include_builder_bound)?;
        Ok(Some((Arc::clone(&cached.entry), memory.reserve(bound)?)))
    }

    #[allow(clippy::too_many_arguments)]
    fn decode_and_publish_page(
        &self, layout: &CachedLayout, page: usize, memory: &Arc<MemoryBudget>, prepared: PreparedProjection<'_>,
        include_builder_bound: bool, reusable: bool, digest: Option<[u8; 32]>, bytes: CacheLease,
    ) -> Result<(Arc<CachedEventPage>, Arc<MemoryReservation>)> {
        let reader = &layout.decoder;
        let lease = bytes.decoded_lease().cloned();
        let base = reader.page_bound(page, bytes.as_slice())?;
        let charged = memory.reserve(layout.with_builder_bound(base, include_builder_bound)?)?;
        let owned = own_or_borrow_page(reader, page, bytes, reader_step::cache_owns_buffer(reusable, lease.is_some()))?;
        let batch = decode_with_projection(reader, page, owned, prepared.projection)?;
        self.storage.record_page_decode();
        let rows_only = rtdb_columnar::page_holds_only_rows(&batch)?;
        refuse_uncleared(rows_only, memory)?;
        let size_bytes = decoded_page_size_bytes(&batch);
        let entry = build_cached_event_page(batch, rows_only);
        if let Some(lease) = lease.filter(|_| reusable) {
            self.publish_cached_page(page, prepared, digest, base, size_bytes, &entry, lease);
        }
        Ok((entry, charged))
    }

    #[allow(clippy::too_many_arguments)]
    fn publish_cached_page(
        &self, page: usize, prepared: PreparedProjection<'_>, digest: Option<[u8; 32]>,
        base: usize, size_bytes: usize, entry: &Arc<CachedEventPage>, lease: rtdb_unit_store::cache::DecodedLease,
    ) {
        lease.publish(&self.storage, &self.key, || {
            let resident = Arc::new(ResidentPage {
                entry: Arc::clone(entry), lease: lease.clone(), projection: prepared.identity,
                object: self.published_digest(), digest, bound: base,
            });
            self.storage.insert_decoded(self.key.clone(), page, prepared.fp, resident, size_bytes);
        });
    }

    pub async fn decode_opened_event_page(
        &self, page: usize, memory: &Arc<MemoryBudget>, projection: DataProjection<'_>, include_builder_bound: bool,
    ) -> Result<(arrow_array::RecordBatch, Arc<MemoryReservation>)> {
        let (entry, charged) = self.decode_entry(page, memory, projection, include_builder_bound, None).await?;
        Ok((entry.batch.as_ref().clone(), charged))
    }

    /// Decodes an already-opened event page as `Arc<EventBatch>`, serving hot pages via O(1) `Arc::clone`.
    pub async fn decode_opened_event_batch(
        &self, page: usize, memory: &Arc<MemoryBudget>, projection: DataProjection<'_>, include_builder_bound: bool,
    ) -> Result<(Arc<EventBatch>, Arc<MemoryReservation>)> {
        self.admit_event_batch(page, memory, projection, include_builder_bound).await
    }

    async fn admit_event_batch(
        &self, page: usize, memory: &Arc<MemoryBudget>, projection: DataProjection<'_>,
        include_builder_bound: bool,
    ) -> Result<(Arc<EventBatch>, Arc<MemoryReservation>)> {
        let (events, _, charged) = self
            .admit_event_batch_with_order(page, memory, projection, include_builder_bound)
            .await?;
        Ok((events, charged))
    }

    async fn admit_event_batch_with_order(
        &self, page: usize, memory: &Arc<MemoryBudget>, projection: DataProjection<'_>,
        include_builder_bound: bool,
    ) -> Result<(Arc<EventBatch>, bool, Arc<MemoryReservation>)> {
        self.admit_event_batch_prepared(page, memory, PreparedProjection::new(projection), include_builder_bound).await
    }

    async fn admit_event_batch_prepared(
        &self, page: usize, memory: &Arc<MemoryBudget>, prepared: PreparedProjection<'_>,
        include_builder_bound: bool,
    ) -> Result<(Arc<EventBatch>, bool, Arc<MemoryReservation>)> {
        #[cfg(feature = "parquet")]
        if let Some(opened) = &self.parquet {
            let (batch, charged) = self.decode_parquet_page(&opened.file, page, memory, prepared.projection)?;
            let built = Arc::new(self.events(batch)?);
            let sorted = event_batch_iids_sorted(&built);
            return Ok((built, sorted, charged));
        }
        let (entry, charged) = self.decode_entry_prepared(page, memory, prepared, include_builder_bound, None).await?;
        let (events, iids_sorted) = match &entry.events {
            Some(events) => (Arc::clone(events), entry.iids_sorted),
            None => {
                let built = Arc::new(self.events(entry.batch.as_ref().clone())?);
                let sorted = event_batch_iids_sorted(&built);
                (built, sorted)
            }
        };
        Ok((events, iids_sorted, charged))
    }

    /// Decodes an event page bypassing the decoded hot-batch cache so erasure audits verify live keys.
    /// Only an erase reads here, so a page that has something beside its rows is not refused: the erase clears it.
    async fn decode_event_page_uncached(
        &mut self, page: usize, memory: &Arc<MemoryBudget>, projection: DataProjection<'_>, include_builder_bound: bool,
    ) -> Result<(arrow_array::RecordBatch, Arc<MemoryReservation>)> {
        self.load_event_page(page, memory, projection, include_builder_bound).await.map_err(|error| self.told(error))
    }

    async fn load_event_page(
        &mut self, page: usize, memory: &Arc<MemoryBudget>, projection: DataProjection<'_>, include_builder_bound: bool,
    ) -> Result<(arrow_array::RecordBatch, Arc<MemoryReservation>)> {
        self.storage.record_batch_requested();
        self.open(memory).await?;
        let opened = self.open_layout_held()?;
        let reader = &opened.layout.decoder;
        let bytes = self.read_page(page, memory).await?;
        let bound = opened.layout.page_decode_bound(page, &bytes, include_builder_bound)?;
        let charged = memory.reserve(bound)?;
        let bytes = page_buffer(reader, page, bytes)?;
        let batch = match projection {
            DataProjection::Full => reader.decode_page(page, bytes)?,
            DataProjection::PutColumns(columns) => reader.decode_event_page(page, bytes, columns)?,
        };
        self.storage.record_page_decode();
        Ok((batch, charged))
    }

    pub async fn decode_scan_page(
        &mut self, page: usize, memory: &Arc<MemoryBudget>, wire: Option<CacheLease>, put_columns: impl FnOnce() -> Vec<String>,
    ) -> Result<Arc<IndexBatch>> {
        self.load_scan_page(page, memory, wire, put_columns).await.map_err(|error| self.told(error))
    }

    async fn load_scan_page(
        &mut self, page: usize, memory: &Arc<MemoryBudget>, wire: Option<CacheLease>, put_columns: impl FnOnce() -> Vec<String>,
    ) -> Result<Arc<IndexBatch>> {
        self.storage.record_batch_requested();
        #[cfg(feature = "parquet")]
        if let Some(parquet) = self.ensure_parquet(memory).await? {
            let selected = put_columns();
            let (batch, charged) = self.decode_parquet_page(&parquet, page, memory, DataProjection::PutColumns(&selected))?;
            return IndexBatch::from_funded(FundedBatch::admit_transport(batch, charged, None)?, memory);
        }
        self.open(memory).await?;
        let selected = put_columns();
        let narrow = self.open_layout_held()?.layout.decoder.narrow_put_projection(&selected);
        let Some(projection) = narrow else {
            let (entry, charged) = self.decode_entry(page, memory, DataProjection::Full, true, wire).await?;
            return IndexBatch::from_funded(FundedBatch::admit_transport(entry.batch.as_ref().clone(), charged, None)?, memory);
        };
        self.decode_narrow_scan_page(page, memory, wire, projection).await
    }

    async fn decode_narrow_scan_page(
        &self, page: usize, memory: &Arc<MemoryBudget>, wire: Option<CacheLease>, projection: PageProjection<'_>,
    ) -> Result<Arc<IndexBatch>> {
        let opened = self.open_layout_held()?;
        let wire = match wire {
            Some(wire) => { opened.layout.verify_page(page, &wire)?; wire }
            None => self.read_page(page, memory).await?,
        };
        let (batch, charged) = self.decode_or_fallback_projected(opened, page, wire, projection, memory)?;
        refuse_uncleared(rtdb_columnar::page_holds_only_rows(&batch)?, memory)?;
        IndexBatch::from_funded(FundedBatch::admit_transport(batch, charged, None)?, memory)
    }

    fn decode_or_fallback_projected(
        &self, opened: &OpenedLayout, page: usize, wire: CacheLease, projection: PageProjection<'_>, memory: &Arc<MemoryBudget>,
    ) -> Result<(arrow_array::RecordBatch, Arc<MemoryReservation>)> {
        let reader = &opened.layout.decoder;
        let bound = opened.layout.page_decode_bound(page, &wire, true)?;
        let decoded = if let Some(projected) = decode_projected_page(reader, page, &wire, projection, memory)? {
            projected
        } else {
            let charged = memory.reserve(bound)?;
            (reader.decode_page(page, page_buffer(reader, page, wire)?)?, charged)
        };
        self.storage.record_page_decode();
        Ok(decoded)
    }

    pub async fn decode_iid_page(&mut self, page: usize, memory: &Arc<MemoryBudget>, expected_metadata: &[u8]) -> Result<(arrow_array::RecordBatch, Arc<MemoryReservation>)> {
        self.load_iid_page(page, memory, expected_metadata).await.map_err(|error| self.told(error))
    }

    async fn load_iid_page(&mut self, page: usize, memory: &Arc<MemoryBudget>, expected_metadata: &[u8]) -> Result<(arrow_array::RecordBatch, Arc<MemoryReservation>)> {
        self.storage.record_batch_requested();
        self.open(memory).await?;
        let opened = self.open_layout_held()?;
        let reader = &opened.layout.decoder;
        let wire = self.read_page(page, memory).await?;
        if !wire.as_slice().starts_with(expected_metadata) {
            return Err(invalid(crate::errors::PAGE_METADATA, "Arrow page header changed after row admission"));
        }
        if let Some(projected) = decode_projected_page(reader, page, &wire, PageProjection::Iid, memory)? {
            return Ok(projected);
        }

        let bound = reader.full_page_decode_bound(page, wire.as_slice())?;
        let charge = memory.reserve(bound)?;
        let batch = reader.decode_page(page, Buffer::from(Bytes::from_owner(wire)))?;
        Ok((batch, charge))
    }

    pub async fn read_range(&self, range: std::ops::Range<u64>, memory: &Arc<MemoryBudget>) -> Result<CacheLease> {
        let length = self.published_size
            .or_else(|| self.opened.as_ref().map(|opened| opened.layout.file_size));
        Ok(match length {
            Some(length) => self.storage.scan_range_with_length(&self.key, length, range, memory).await?,
            None => self.storage.scan_range(&self.key, range, memory).await?,
        })
    }

    async fn open_layout(&self, memory: &Arc<MemoryBudget>) -> Result<(Arc<CachedLayout>, Arc<MemoryReservation>)> {
        let file_size = match self.published_size {
            Some(size) => size,
            None => self.storage.scan_length(&self.key).await?,
        };
        let tail = file_size.checked_sub(TAIL_BYTES as u64).ok_or_else(|| self.damaged(TailFault::Short))?;
        let trailer = self.read_range(tail..file_size, memory).await?;
        let trailer: [u8; TAIL_BYTES] = trailer.as_slice().try_into().map_err(|_| self.damaged("Arrow footer trailer is truncated"))?;
        let footer = footer_place(file_size, trailer).map_err(|error| self.damaged(error))?;
        let bytes = self.read_range(footer.clone(), memory).await?;
        let length = bytes.as_slice().len();
        let bound = ByteSum::of(length).times(16).plus(65_536).get()
            .ok_or_else(|| invalid(crate::errors::FILE_LAYOUT_SIZE, "Arrow footer allocation exceeds addressable memory"))?;
        let opening = memory.reserve(bound)?;
        let mut decoder = PageDecoder::from_footer(bytes.as_slice(), footer.start, None)?;
        let mut dictionaries = Vec::new();
        for index in 0..decoder.dictionary_count() {
            let bytes = self.read_range(decoder.dictionary_range(index)?, memory).await?;
            let bound = decoder.dictionary_bound(index, bytes.as_slice())?;
            dictionaries.push(memory.reserve(bound)?);
            // The layout outlives this read, so a dictionary does not keep the rest of a whole object.
            let owned = if bytes.is_partial_allocation() { decoder.own_dictionary(index, bytes.as_slice())? } else { Buffer::from(Bytes::from_owner(bytes)) };
            decoder.load_dictionary(index, owned)?;
        }
        let layout = Arc::new(CachedLayout {
            decoder: Arc::new(decoder), file_size, builder_bound: OnceLock::new(), _reservation: Arc::clone(&opening), _dictionaries: dictionaries, directory: None,
        });
        Ok((layout, opening))
    }
}

fn own_or_borrow_page(reader: &PageDecoder, page: usize, bytes: CacheLease, own: bool) -> Result<Buffer> {
    if own {
        let copy = reader.own_page(page, bytes.as_slice())?;
        drop(bytes);
        Ok(copy)
    } else {
        page_buffer(reader, page, bytes)
    }
}

fn decode_with_projection(
    reader: &PageDecoder, page: usize, owned: Buffer, projection: DataProjection<'_>,
) -> Result<arrow_array::RecordBatch> {
    match projection {
        DataProjection::Full => reader.decode_page(page, owned),
        DataProjection::PutColumns(columns) => reader.decode_event_page(page, owned, columns),
    }
}

fn decoded_page_size_bytes(batch: &arrow_array::RecordBatch) -> usize {
    reader_step::decoded_charge(
        unique_batch_memory_size(batch), std::mem::size_of::<ResidentPage>(), std::mem::size_of::<EventBatch>(),
    )
}

fn build_cached_event_page(batch: arrow_array::RecordBatch, rows_only: bool) -> Arc<CachedEventPage> {
    let events = EventBatch::new(batch.clone()).ok().map(Arc::new);
    let iids_sorted = events.as_deref().is_some_and(event_batch_iids_sorted);
    Arc::new(CachedEventPage { batch: Arc::new(batch), events, iids_sorted, rows_only })
}

pub fn point_cancelled() -> Anomaly { Anomaly::from_code(crate::errors::QUERY_CANCELLED, "Primary point read cancelled") }

fn decode_projected_page(
    reader: &PageDecoder, page: usize, wire: &CacheLease, projection: PageProjection<'_>, memory: &Arc<MemoryBudget>,
) -> Result<Option<(arrow_array::RecordBatch, Arc<MemoryReservation>)>> {
    let Some((mut batch, charge)) = reader.decode_projected_page_reserved(page, wire.clone(), projection, |bound| {
        memory.reserve(bound)
    })? else { return Ok(None); };
    if reader_step::projected_needs_rebind(
        matches!(projection, PageProjection::PutColumns(_)), batch.get_array_memory_size(), charge.bytes(),
    ) {
        // Arrow reports the wire owner's full capacity on each slice, even though the lease already funds it.
        let columns = batch.columns().iter().map(|array| {
            Ok(Arc::clone(FundedColumn::admit_transport(Arc::clone(array), Arc::clone(&charge), None)?.array()))
        }).collect::<Result<Vec<_>>>()?;
        batch = arrow_array::RecordBatch::try_new(batch.schema(), columns).map_err(|error| invalid(crate::errors::PAGE_SIZE, error))?;
    }
    Ok(Some((batch, charge)))
}

pub(super) async fn next_prefetched<F: std::future::Future>(
    cancellation: &tokio_util::sync::CancellationToken, pending: &mut FuturesOrdered<F>,
) -> Result<Option<F::Output>> {
    use futures::future::{Either, select};
    let cancelled = cancellation.cancelled();
    futures::pin_mut!(cancelled);
    match select(cancelled, pending.next()).await {
        Either::Right((item, _)) if !cancellation.is_cancelled() => Ok(item),
        _ => Err(point_cancelled()),
    }
}

/// What a scan may still take of `memory`. Its reservations check the shared limits themselves.
pub(super) fn memory_left(memory: &MemoryBudget) -> usize {
    reader_step::prefetch_room(memory.limit_bytes(), memory.used_bytes())
}

/// Bounded async parallel lookahead prefetcher over an already-opened [`PageReader`].
///
/// Uses [`FuturesOrdered`] to fetch up to `prefetch.lookahead_pages` pages concurrently while
/// strictly preserving deterministic page order, bounding in-flight bytes against both
/// `prefetch.max_in_flight_bytes` and available [`MemoryBudget`], and cancelling/dropping all
/// unconsumed prefetch futures immediately on early exit or cancellation.
async fn visit_opened_pages_prefetched<M>(
    file: &PageReader,
    pages: impl IntoIterator<Item = (usize, M)>,
    memory: &Arc<MemoryBudget>,
    cancellation: &tokio_util::sync::CancellationToken,
    projection: DataProjection<'_>,
    prefetch: PrefetchConfig,
    mut on_page: impl FnMut(usize, M, Arc<EventBatch>) -> Result<()>,
) -> Result<()> {
    let lookahead = prefetch.normalized_lookahead();
    let mut pending = pages.into_iter().peekable();
    let mut in_flight = FuturesOrdered::new();
    let mut ahead = ReadAhead::new(prefetch.max_in_flight_bytes);

    loop {
        if cancellation.is_cancelled() { return Err(point_cancelled()); }
        while let Some((page, meta, place)) = next_prefetch_slot(file, &mut pending, &mut ahead, lookahead, memory, !in_flight.is_empty()) {
            in_flight.push_back(async move {
                let decoded = file.decode_opened_event_batch(page, memory, projection, true).await;
                (page, meta, place, decoded)
            });
        }
        let Some((page, meta, place, decoded)) = next_prefetched(cancellation, &mut in_flight).await? else { break; };
        ahead.end(place);
        let (events, _charge) = decoded?;
        on_page(page, meta, events)?;
    }
    Ok(())
}

fn next_prefetch_slot<M, I: Iterator<Item = (usize, M)>>(
    file: &PageReader, pending: &mut std::iter::Peekable<I>, ahead: &mut ReadAhead,
    lookahead: usize, memory: &MemoryBudget, has_in_flight: bool,
) -> Option<(usize, M, super::read_ahead::PageAhead)> {
    let &(page, _) = pending.peek()?;
    let place = ahead.start(lookahead, memory_left(memory), file.estimated_page_bytes(page))?;
    let (page, meta) = pending.next()?;
    file.storage().record_batch_requested();
    if has_in_flight { file.storage().record_lookahead(); }
    Some((page, meta, place))
}

#[doc(hidden)]
pub async fn visit_full_trie_events(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cancellation: &tokio_util::sync::CancellationToken,
    _slug: &TableSlug, trie: &CatalogTrie, visit: impl FnMut(&EventBatch) -> Result<()>,
) -> Result<()> {
    visit_trie_events_as(storage, memory, cancellation, trie, DataProjection::Full, visit).await
}

async fn visit_trie_events_as(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cancellation: &tokio_util::sync::CancellationToken,
    trie: &CatalogTrie, projection: DataProjection<'_>, mut visit: impl FnMut(&EventBatch) -> Result<()>,
) -> Result<()> {
    let file = PageReader::for_trie(storage, trie)?;
    if file.is_parquet_data(memory).await? {
        let (mut event_file, _opening) = file.open_event_file(memory).await?;
        for page in 0..event_file.page_count() {
            if cancellation.is_cancelled() { return Err(point_cancelled()); }
            match projection {
                DataProjection::Full => {
                    let funded = rtdb_catalog::io::read_event_page(&mut event_file, page, memory).map_err(|error| file.told(error))?;
                    let events = file.events(funded.as_record_batch().clone())?;
                    visit(&events)?;
                }
                DataProjection::PutColumns(columns) => {
                    let (batch, _charge) = event_file.read_event_page_reserved(page, columns, memory).map_err(|error| file.told(error))?;
                    let events = file.events(batch)?;
                    visit(&events)?;
                }
            }
        }
        return Ok(());
    }
    let metadata = read_metadata(storage, trie.metadata_key(), Some(trie), memory).await?;
    let mut file = file.with_metadata(&metadata, trie.metadata_file_size.is_some(), memory)?;
    let pages = file.open(memory).await?.layout.decoder.page_count();
    visit_opened_pages_prefetched(
        &file,
        (0..pages).map(|page| (page, ())),
        memory,
        cancellation,
        projection,
        PrefetchConfig::default(),
        |_page, (), events| visit(events.as_ref()),
    ).await
}

/// The metadata of a trie as it is stored. Only an erase and its search see one without a root ([`read_index`]).
enum OpenedIndex {
    Rooted(OpenedTrieMetadata),
    Unrooted(UnrootedIndex, Arc<MemoryReservation>),
}

/// Where a stored index records the places of the pages.
enum StoredPages<'a> {
    Whole(&'a MetadataFile),
    Unrooted(&'a UnrootedIndex),
}

pub struct OpenedTrieMetadata {
    key: ObjectKey,
    length: u64,
    pub file: Arc<MetadataFile>,
    point: Option<OpenedPointDirectory>,
    _reservation: Arc<MemoryReservation>,
}

impl OpenedTrieMetadata {
    pub fn into_parts(self) -> (Arc<MetadataFile>, Option<OpenedPointDirectory>, Arc<MemoryReservation>) {
        (self.file, self.point, self._reservation)
    }
}

/// `error` of a read of the data file `key`, told to an operator where it says that the file is damaged. Bytes that do not
/// decode are damage here, because the file is stored.
pub fn data_told(store: &UnitStore, key: &ObjectKey, error: Anomaly) -> Anomaly {
    lost(key, store.damaged_objects().found(key, StoredKind::DataFile, crate::errors::CORRUPT_DATA_FILE.stored(error)))
}

/// `error` of a read of `key`, naming that file where its bytes can no longer be read. The key in the context of a lost
/// key is that of the unit below a page view.
fn lost(key: &ObjectKey, error: Anomaly) -> Anomaly {
    if !matches!(error.code.detail, Some(public::KEY_LOST | public::CORRUPT_OBJECT)) { return error; }
    error.with_context(crate::errors::LOST_FILE, key.to_string().into())
}

/// The same for the metadata file `key`.
pub fn metadata_told(store: &UnitStore, key: &ObjectKey, error: Anomaly) -> Anomaly {
    lost(key, store.damaged_objects().found(key, StoredKind::Metadata, rtdb_format::errors::CORRUPT_TRIE_METADATA.stored(error)))
}

pub async fn read_point_directory(
    storage: &Arc<BufferPool>, key: &ObjectKey, trie: Option<&CatalogTrie>, memory: &Arc<MemoryBudget>,
) -> Result<Option<(Arc<PointDirectory>, Arc<MemoryReservation>)>> {
    load_point_directory(storage, key, trie, memory).await.map_err(|error| metadata_told(storage.object_store(), key, error))
}

async fn load_point_directory(
    storage: &Arc<BufferPool>, key: &ObjectKey, trie: Option<&CatalogTrie>, memory: &Arc<MemoryBudget>,
) -> Result<Option<(Arc<PointDirectory>, Arc<MemoryReservation>)>> {
    let Some((index, length)) = trie.and_then(|trie| trie.run_index.zip(trie.metadata_file_size)) else { return Ok(None); };
    index.validate_length(length)?;
    let meta_digest = trie.and_then(|trie| trie.metadata_file.expected.as_ref().map(|expected| expected.sha256));
    if let Some(hit) = lookup_point_directory(storage, key, meta_digest, length, index.prefix_length, memory)? {
        return Ok(Some(hit));
    }
    let bytes = read_point_prefix_bytes(storage, key, length, index.prefix_length, memory).await?;
    index.verify_prefix(bytes.as_slice(), length)?;
    let bound = PointDirectory::allocation_bound(bytes.as_slice())?;
    let charge = memory.reserve(bound)?;
    let point = decode_and_cache_point_directory(storage, key, meta_digest, length, index.prefix_length, bound, bytes, &charge)?;
    Ok(Some((point, charge)))
}

fn lookup_point_directory(
    storage: &BufferPool, key: &ObjectKey, meta_digest: Option<[u8; 32]>, length: u64,
    prefix_length: u32, memory: &Arc<MemoryBudget>,
) -> Result<Option<(Arc<PointDirectory>, Arc<MemoryReservation>)>> {
    let Some(digest) = meta_digest else { return Ok(None); };
    let fp = point_directory_cache_fingerprint(&digest, length, prefix_length);
    let Some(cached) = storage.get_decoded::<ResidentPointDirectory>(key, 0, fp, |cached| {
        cached.lease.admits(storage, key)
            && cached.object_digest == digest
            && cached.length == length && cached.prefix_length == prefix_length
    }) else {
        return Ok(None);
    };
    storage.record_decoded_hit();
    Ok(Some((Arc::clone(&cached.point), memory.reserve(cached.charge_bytes)?)))
}

async fn read_point_prefix_bytes(
    storage: &BufferPool, key: &ObjectKey, length: u64, prefix_length: u32, memory: &Arc<MemoryBudget>,
) -> Result<CacheLease> {
    match storage.scan_known_range(key, length, 0..u64::from(prefix_length), memory).await {
        Ok(bytes) => Ok(bytes),
        Err(error) => {
            let anomaly: Anomaly = error.into();
            if anomaly.has_detail(public::KEY_LOST) {
                storage.budget().invalidate_decoded_unit(key);
            }
            Err(anomaly)
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn decode_and_cache_point_directory(
    storage: &BufferPool, key: &ObjectKey, meta_digest: Option<[u8; 32]>, length: u64,
    prefix_length: u32, bound: usize, bytes: CacheLease, charge: &Arc<MemoryReservation>,
) -> Result<Arc<PointDirectory>> {
    let decoded_lease = bytes.decoded_lease().cloned();
    let cache_limit = storage.budget().decoded_cache().max_bytes();
    let cache_bytes = reader_step::metadata_charge_bytes(bound, 1, std::mem::size_of::<ResidentPointDirectory>());
    if reader_step::point_cache_admitted(cache_limit, cache_bytes, meta_digest.is_some(), decoded_lease.is_some())
        && let Some((digest, decoded_lease)) = meta_digest.zip(decoded_lease)
    {
        return cache_point_directory(storage, key, digest, length, prefix_length, bound, cache_bytes, bytes, decoded_lease);
    }
    let point = Arc::new(PointDirectory::decode(bytes.as_slice(), Arc::clone(charge))?);
    point.statistics_offset(length)?;
    Ok(point)
}

#[allow(clippy::too_many_arguments)]
fn cache_point_directory(
    storage: &BufferPool, key: &ObjectKey, digest: [u8; 32], length: u64, prefix_length: u32,
    bound: usize, cache_bytes: usize, bytes: CacheLease, decoded_lease: rtdb_unit_store::cache::DecodedLease,
) -> Result<Arc<PointDirectory>> {
    let owned_budget = MemoryBudget::new(bound);
    let owned_charge = owned_budget.reserve(bound)?;
    let point = Arc::new(PointDirectory::decode(bytes.as_slice(), owned_charge)?);
    point.statistics_offset(length)?;
    drop(bytes);
    let fp = point_directory_cache_fingerprint(&digest, length, prefix_length);
    decoded_lease.publish(storage, key, || {
        let resident = Arc::new(ResidentPointDirectory {
            point: Arc::clone(&point), lease: decoded_lease.clone(), object_digest: digest,
            length, prefix_length, charge_bytes: bound,
        });
        storage.insert_decoded(key.clone(), 0, fp, resident, cache_bytes);
    });
    Ok(point)
}

/// The metadata file `key`, for whoever asks its index which pages can hold a row. An index that does not lead to every row
/// of `trie` is refused.
pub async fn read_metadata(storage: &Arc<BufferPool>, key: ObjectKey, trie: Option<&CatalogTrie>,
    memory: &Arc<MemoryBudget>) -> Result<OpenedTrieMetadata> {
    let whole = match load_index(storage, &key, trie, memory).await {
        Ok(OpenedIndex::Rooted(metadata)) => require_every_row(&metadata.file, trie).map(|()| metadata),
        Ok(OpenedIndex::Unrooted(..)) => Err(unrooted()),
        Err(error) => Err(error),
    };
    whole.map_err(|error| metadata_told(storage.object_store(), &key, error))
}

/// The metadata file `key`, whatever its index leads to, for an erase and its search. They read every page where the index
/// does not say which hold a row.
async fn read_index(storage: &Arc<BufferPool>, key: &ObjectKey, trie: &CatalogTrie, memory: &Arc<MemoryBudget>) -> Result<OpenedIndex> {
    let index = load_index(storage, key, Some(trie), memory).await.map_err(|error| metadata_told(storage.object_store(), key, error))?;
    if matches!(index, OpenedIndex::Unrooted(..)) { let _told = metadata_told(storage.object_store(), key, unrooted()); }
    Ok(index)
}

/// Refuses an index whose leaves hold another number of rows than the catalog records of `trie`. A reader would find nothing
/// in the pages that such an index leaves out.
fn require_every_row(metadata: &MetadataFile, trie: Option<&CatalogTrie>) -> Result<()> {
    let count = |rows: i64| u64::try_from(rows).map_err(|error| rtdb_format::errors::CORRUPT_TRIE_METADATA.because(error));
    let mut leaves = Vec::new();
    for node in metadata.nodes() {
        let MetadataNode::Leaf { columns, .. } = node else { continue };
        leaves.push(columns.statistics()?.rows().map(count).transpose()?);
    }
    let recorded = trie.and_then(|trie| trie.metadata.as_ref()).and_then(|metadata| metadata.row_count).map(count).transpose()?;
    if super::page_routes::leads_to_every_row(&leaves, recorded) { return Ok(()); }
    Err(rtdb_format::errors::CORRUPT_TRIE_METADATA.because("The page index of a trie does not lead to every row of its data file"))
}

async fn load_index(storage: &Arc<BufferPool>, key: &ObjectKey, trie: Option<&CatalogTrie>,
    memory: &Arc<MemoryBudget>) -> Result<OpenedIndex> {
    let length = trie.and_then(|trie| trie.metadata_file_size);
    let index = trie.and_then(|trie| trie.run_index.as_ref());
    let (lease, cache_owned) = read_index_lease(storage, key, length, trie.and_then(CatalogTrie::metadata_object), memory).await?;
    let measured = lease.as_slice().len() as u64;
    let mut cursor = Cursor::new(lease);
    if index.is_some() || MetadataFile::has_point_prefix(&mut cursor)? {
        let opened = MetadataFile::read_with_directory_cache(cursor, index.zip(length), memory, |_| None)?;
        return Ok(OpenedIndex::Rooted(OpenedTrieMetadata {
            key: key.clone(), length: measured, file: Arc::new(opened.file), point: opened.point, _reservation: opened.reservation,
        }));
    }
    decode_arrow_index(key, measured, cursor, cache_owned, memory)
}

async fn read_index_lease(
    storage: &BufferPool, key: &ObjectKey, length: Option<u64>, expected: Option<rtdb_blob::ExpectedObject>,
    memory: &Arc<MemoryBudget>,
) -> Result<(CacheLease, bool)> {
    match (length, expected) {
        (Some(length), Some(expected)) => {
            let size = usize::try_from(length).map_err(|_| invalid(crate::errors::PAGE_METADATA,
                "Published metadata length exceeds the address space"))?;
            Ok((storage.get_sealed_exact_or(key, &expected, size, memory).await?, false))
        }
        (Some(length), None) => Ok((storage.scan_known_range(key, length, 0..length, memory).await?, false)),
        (None, _) => match storage.get(key).await {
            Ok(lease) => Ok((lease, true)),
            Err(rtdb_unit_contract::error::Error::MemoryLimit { .. }) => Ok((storage.get_or(key, memory).await?, false)),
            Err(error) => Err(error.into()),
        },
    }
}

fn decode_arrow_index(
    key: &ObjectKey, measured: u64, mut cursor: Cursor<CacheLease>, cache_owned: bool, memory: &Arc<MemoryBudget>,
) -> Result<OpenedIndex> {
    let layout = inspect_file_reserved(&mut cursor, |bytes| memory.reserve(bytes))?;
    let reservation = memory.reserve(layout.full_allocation_bound()?)?;
    let file = if cache_owned {
        rtdb_format::ipc::ArrowFile::from_inspected_buffer(Buffer::from(Bytes::from_owner(cursor.into_inner())), None, layout)?
    } else {
        rtdb_format::ipc::ArrowFile::from_inspected_reader(cursor, None, layout)?
    };
    match MetadataFile::read_index(file)? {
        StoredIndex::Rooted(file) => Ok(OpenedIndex::Rooted(OpenedTrieMetadata {
            key: key.clone(), length: measured, file: Arc::new(file), point: None, _reservation: reservation,
        })),
        StoredIndex::Unrooted(index) => Ok(OpenedIndex::Unrooted(index, reservation)),
    }
}

enum PointRoute<'a> {
    Nil,
    IidBranch(&'a [Option<usize>]),
    RecencyBranch(&'a [(Timestamp, usize)]),
    Leaf,
}

impl<'a> From<&'a PointNode> for PointRoute<'a> {
    fn from(node: &'a PointNode) -> Self {
        match node {
            PointNode::Nil => Self::Nil,
            PointNode::IidBranch(children) => Self::IidBranch(children),
            PointNode::RecencyBranch(children) => Self::RecencyBranch(children),
            PointNode::Leaf { .. } => Self::Leaf,
        }
    }
}

impl<'a> From<&'a MetadataNode> for PointRoute<'a> {
    fn from(node: &'a MetadataNode) -> Self {
        match node {
            MetadataNode::Nil => Self::Nil,
            MetadataNode::IidBranch(children) => Self::IidBranch(children),
            MetadataNode::RecencyBranch(children) => Self::RecencyBranch(children),
            MetadataNode::Leaf { .. } => Self::Leaf,
        }
    }
}

/// The page index of one trie, from its compact directory or from its whole metadata.
enum Topology<'a> {
    Compact(&'a [PointNode]),
    Full(&'a [MetadataNode]),
}

impl<'a> Topology<'a> {
    /// The root is the last node.
    fn root(&self) -> Option<usize> {
        match self {
            Self::Compact(nodes) => nodes.len(),
            Self::Full(nodes) => nodes.len(),
        }.checked_sub(1)
    }

    #[allow(clippy::indexing_slicing, reason = "Opening either index refuses a child that names no node, and the root is the last node.")]
    fn route(&self, node: usize) -> PointRoute<'a> {
        match self {
            Self::Compact(nodes) => PointRoute::from(&nodes[node]),
            Self::Full(nodes) => PointRoute::from(&nodes[node]),
        }
    }

    /// The data page of the leaf `node` with the rows recorded of it. `None` for any other node.
    fn published_page(&self, node: usize) -> Result<Option<(usize, Option<usize>)>> {
        Ok(match self {
            Self::Compact(nodes) => match nodes.get(node) {
                Some(PointNode::Leaf { page, rows }) => Some((*page, Some(*rows))),
                _ => None,
            },
            Self::Full(nodes) => match nodes.get(node) {
                Some(MetadataNode::Leaf { data_page_index, columns }) => {
                    let rows = columns.statistics()?.rows().map(usize::try_from).transpose()
                        .map_err(|error| rtdb_format::errors::CORRUPT_TRIE_METADATA.because(error))?;
                    Some((*data_page_index, rows))
                }
                _ => None,
            },
        })
    }
    /// Both decoders refuse a child that does not come before its parent (`OneParent::adopt`).
    fn kind(&self, node: usize) -> NodeKind {
        match self.route(node) {
            PointRoute::Nil => NodeKind::Nil,
            PointRoute::Leaf => NodeKind::Leaf,
            PointRoute::IidBranch(_) => NodeKind::Digits,
            PointRoute::RecencyBranch(_) => NodeKind::Dates,
        }
    }

    fn fan(&self, node: usize) -> usize {
        match self.route(node) {
            PointRoute::Nil | PointRoute::Leaf => 0,
            PointRoute::IidBranch(children) => children.len(),
            PointRoute::RecencyBranch(children) => children.len(),
        }
    }

    #[allow(clippy::indexing_slicing, reason = "The walk asks only for slots below `fan`.")]
    fn child(&self, node: usize, slot: usize) -> Option<usize> {
        match self.route(node) {
            PointRoute::Nil | PointRoute::Leaf => None,
            PointRoute::IidBranch(children) => children[slot],
            PointRoute::RecencyBranch(children) => Some(children[slot].1),
        }
    }
}

/// Only the routed leaf's sorted keys are opened. The topology and the block are
/// authenticated under the same metadata object, including on a successor view.
struct MembershipReader {
    key: ObjectKey,
    length: u64,
    point: Arc<PointDirectory>,
    meta_digest: Option<[u8; 32]>,
}

impl MembershipReader {
    fn new(key: ObjectKey, length: u64, point: &Arc<PointDirectory>, meta_digest: Option<[u8; 32]>) -> Option<Self> {
        point.has_membership().then(|| Self { key, length, point: Arc::clone(point), meta_digest })
    }

    fn block(&self, page: usize) -> Result<&rtdb_format::run_index::IidBlock> {
        self.point.iid_block(page)?.ok_or_else(|| invalid(crate::errors::PAGE_METADATA, "A point directory lacks the membership block of a leaf"))
    }

    async fn admits(
        &self, storage: &BufferPool, memory: &Arc<MemoryBudget>, page: usize,
        matches: impl FnOnce(&Membership<'_>) -> bool,
    ) -> Result<bool> {
        let block = self.block(page)?;
        let range = block.range();
        if range.is_empty() { return Ok(matches(&block.verify(&[])?)); }
        let lease = storage.scan_known_range(&self.key, self.length, range, memory).await?;
        Ok(matches(&block.verify(lease.as_slice())?))
    }

    async fn admits_points(
        &self, storage: &BufferPool, memory: &Arc<MemoryBudget>, page: usize, keys: &[Iid],
    ) -> Result<bool> {
        self.admits_keys(storage, memory, page, |block_keys| rtdb_format::intersects_iids(block_keys, keys)).await
    }

    async fn admits_keys(
        &self, storage: &BufferPool, memory: &Arc<MemoryBudget>, page: usize,
        mut matches: impl FnMut(&[[u8; 16]]) -> bool,
    ) -> Result<bool> {
        let block = self.block(page)?;
        let range = block.range();
        if range.is_empty() {
            let _ = block.verify(&[])?;
            return Ok(matches(&[]));
        }
        if let Some(digest) = self.meta_digest {
            return self.admits_cached_keys(storage, memory, page, block, range, digest, matches).await;
        }
        let lease = self.read_membership_range(storage, range, memory).await?;
        let _ = block.verify(lease.as_slice())?;
        let (chunks, _) = lease.as_slice().as_chunks::<16>();
        Ok(matches(chunks))
    }

    #[allow(clippy::too_many_arguments)]
    async fn admits_cached_keys(
        &self, storage: &BufferPool, memory: &Arc<MemoryBudget>, page: usize,
        block: &rtdb_format::run_index::IidBlock, range: std::ops::Range<u64>, digest: [u8; 32],
        mut matches: impl FnMut(&[[u8; 16]]) -> bool,
    ) -> Result<bool> {
        let fp = membership_cache_fingerprint(&digest, page, &range);
        if let Some(cached) = self.lookup_cached_membership_block(storage, memory, page, &range, digest, fp)? {
            return Ok(matches(&cached.keys));
        }
        let lease = self.read_membership_range(storage, range.clone(), memory).await?;
        let decoded_lease = lease.decoded_lease().cloned();
        let _ = block.verify(lease.as_slice())?;
        let (chunks, _) = lease.as_slice().as_chunks::<16>();
        let hit = matches(chunks);
        if let Some(decoded_lease) = decoded_lease {
            self.publish_membership_block(storage, page, fp, range, digest, lease, decoded_lease);
        }
        Ok(hit)
    }

    #[allow(clippy::too_many_arguments)]
    fn lookup_cached_membership_block(
        &self, storage: &BufferPool, memory: &Arc<MemoryBudget>, page: usize,
        range: &std::ops::Range<u64>, digest: [u8; 32], fp: u64,
    ) -> Result<Option<Arc<ResidentMembershipBlock>>> {
        let Some(cached) = storage.get_decoded::<ResidentMembershipBlock>(&self.key, page, fp, |cached| {
            reader_step::membership_hit(
                cached.lease.admits(storage, &self.key), cached.object_digest == digest,
                (cached.range.start, cached.range.end), (range.start, range.end),
            )
        }) else {
            return Ok(None);
        };
        storage.record_decoded_hit();
        let _charge = memory.reserve(reader_step::membership_bytes(cached.keys.len()))?;
        Ok(Some(cached))
    }

    async fn read_membership_range(
        &self, storage: &BufferPool, range: std::ops::Range<u64>, memory: &Arc<MemoryBudget>,
    ) -> Result<CacheLease> {
        match storage.scan_known_range(&self.key, self.length, range, memory).await {
            Ok(lease) => Ok(lease),
            Err(error) => {
                let anomaly: Anomaly = error.into();
                if anomaly.has_detail(public::KEY_LOST) {
                    storage.budget().invalidate_decoded_unit(&self.key);
                }
                Err(metadata_told(storage.object_store(), &self.key, anomaly))
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn publish_membership_block(
        &self, storage: &BufferPool, page: usize, fp: u64, range: std::ops::Range<u64>,
        digest: [u8; 32], lease: CacheLease, decoded_lease: rtdb_unit_store::cache::DecodedLease,
    ) {
        let (chunks, tail) = lease.as_slice().as_chunks::<16>();
        if !reader_step::complete_membership(tail.len()) { return; }
        let owned: Arc<[[u8; 16]]> = Arc::from(chunks);
        let size_bytes = reader_step::metadata_charge_bytes(
            reader_step::membership_bytes(owned.len()), 1, std::mem::size_of::<ResidentMembershipBlock>(),
        );
        drop(lease);
        decoded_lease.publish(storage, &self.key, || {
            let resident = Arc::new(ResidentMembershipBlock {
                keys: Arc::clone(&owned), range: range.clone(), lease: decoded_lease.clone(), object_digest: digest,
            });
            storage.insert_decoded(self.key.clone(), page, fp, resident, size_bytes);
        });
    }
}

pub struct RoutedPages {
    membership: Option<MembershipReader>,
    pub file: PageReader,
    /// Each data page whose metadata path an admitted IID range meets, with that path's IID bounds and its published row count.
    pub pages: BTreeMap<usize, ((Iid, Iid), Option<usize>)>,
    pub(super) branch_depth: usize,
    _compact: Option<(Arc<PointDirectory>, Arc<MemoryReservation>)>,
    _full: Option<OpenedTrieMetadata>,
}

impl RoutedPages {
    /// Only nomination may exclude pages by put keys. Deletes and predecessor slices in the
    /// history pass follow their IID even when the page contains no keys at all.
    pub(super) async fn retain_feed_keys(
        &mut self, trie: &CatalogTrie, memory: &Arc<MemoryBudget>, keys: &[(&[u8], &[u8])],
    ) -> Result<()> {
        if reader_step::skip_feed_keys(self.pages.len(), keys) { return Ok(()); }
        let loaded = self.load_feed_metadata(trie, memory).await?;
        let metadata = self._full.as_ref().or(loaded.as_ref()).ok_or_else(|| self.file.damaged("Missing metadata"))?;
        let _scratch = memory.reserve(reader_step::feed_scratch(self.pages.len()))?;
        let mut admitted = BTreeMap::new();
        for node in metadata.file.nodes() {
            let MetadataNode::Leaf { data_page_index, columns } = node else { continue };
            if !self.pages.contains_key(data_page_index) { continue; }
            let stats = columns.statistics()?;
            let possible = page_choice::keys_meet(stats.root_column("_id").and_then(|column| column.byte_bounds()), keys);
            let seen = admitted.entry(*data_page_index).or_insert(false);
            *seen = reader_step::include_leaf(*seen, possible);
        }
        self.pages.retain(|page, _| reader_step::keep_feed_page(admitted.get(page).copied()));
        Ok(())
    }

    async fn load_feed_metadata(&self, trie: &CatalogTrie, memory: &Arc<MemoryBudget>) -> Result<Option<OpenedTrieMetadata>> {
        if self._full.is_some() { return Ok(None); }
        Ok(Some(read_metadata(&self.file.storage, trie.metadata_key(), Some(trie), memory).await?))
    }

    /// Reduce a point selection using complete physical membership before any data page reads.
    /// A legacy route without exact blocks keeps all its pages.
    pub async fn retain_matching(
        &mut self, memory: &Arc<MemoryBudget>, check: impl Fn() -> Result<()>,
        mut matches: impl FnMut(&Membership<'_>) -> bool,
    ) -> Result<()> {
        let Some(reader) = &self.membership else { return Ok(()); };
        for (page, bounds) in std::mem::take(&mut self.pages) {
            check()?;
            if reader.admits(self.file.storage(), memory, page, &mut matches).await? {
                self.pages.insert(page, bounds);
            }
        }
        check()
    }

    /// Cached variant of [`Self::retain_matching`] backed by [`ResidentMembershipBlock`].
    async fn retain_matching_keys(
        &mut self, memory: &Arc<MemoryBudget>, check: impl Fn() -> Result<()>,
        mut matches: impl FnMut(&[[u8; 16]]) -> bool,
    ) -> Result<()> {
        let Some(reader) = &self.membership else { return Ok(()); };
        for (page, bounds) in std::mem::take(&mut self.pages) {
            check()?;
            if reader.admits_keys(self.file.storage(), memory, page, &mut matches).await? {
                self.pages.insert(page, bounds);
            }
        }
        check()
    }

    /// Leaves the pages that may hold a row of `iids`, which `learning` observes. A file without membership blocks keeps its
    /// pages and teaches nothing here.
    pub(super) async fn retain_points(
        &mut self, memory: &Arc<MemoryBudget>, check: impl Fn() -> Result<()>, iids: &[Iid],
        learning: Option<super::point_routes::Learning>,
    ) -> Result<Option<super::point_routes::Learning>> {
        if self.membership.is_none() { return Ok(None); }
        let mut learning = learning;
        self.retain_matching_keys(memory, check, |keys| {
            if let Some(route) = &mut learning { route.observe_keys(keys); }
            rtdb_format::intersects_iids(keys, iids)
        }).await?;
        Ok(learning)
    }

    /// Decodes a routed page whole, and says whether its rows are in the order of their ids.
    pub(super) async fn routed_page(
        &mut self, page: usize, memory: &Arc<MemoryBudget>,
    ) -> Result<(Arc<EventBatch>, bool, Arc<MemoryReservation>)> {
        let (_, rows) = *self.pages.get(&page).ok_or_else(|| self.file.damaged("A read asks for a page that was not routed"))?;
        #[cfg(feature = "parquet")]
        self.file.ensure_parquet(memory).await?;
        if !self.file.parquet_open() { self.file.open(memory).await?; }
        self.file.storage().record_batch_requested();
        let read = self.file.admit_event_batch_with_order(page, memory, DataProjection::Full, true).await?;
        self.file.storage().record_page_visit(|| read.0.arrow().get_array_memory_size());
        if !reader_step::routed_row_count_matches(rows, read.0.len()) {
            return Err(self.file.damaged("Data page differs from its published row count"));
        }
        Ok(read)
    }

    /// Prunes routed pages in O(1) using `RTDBDIR3` per-page zone maps BEFORE fetching or decoding any page.
    /// Legacy tries without zone maps retain every routed page with zero false negatives.
    /// Returns the number of pages skipped.
    pub fn prune_by_zone_map(
        &mut self,
        filter: &ZoneMapFilter<'_>,
        mut stats: Option<&mut ZoneMapPruningStats>,
    ) -> usize {
        let mut skipped = 0usize;
        for (page, bounds) in std::mem::take(&mut self.pages) {
            let decision = self.file.evaluate_zone_map(page, filter);
            if let Some(s) = stats.as_deref_mut() {
                s.record_decision(decision);
            }
            if decision.may_match() {
                self.pages.insert(page, bounds);
            } else {
                skipped += 1;
            }
        }
        skipped
    }
}

/// The pages of `trie` whose paths `admits`. An index without a root is refused, because it would answer "no page" for a file
/// that can hold rows.
pub async fn route_pages(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, check_cancelled: impl Fn() -> Result<()>,
    _slug: &TableSlug, trie: &CatalogTrie, admits: impl Fn(Iid, Iid) -> bool,
) -> Result<RoutedPages> {
    let routed = find_routes(storage, memory, check_cancelled, trie, admits).await?.for_reader().ok_or_else(|| no_root(storage, trie))?;
    if let Some(full) = &routed._full {
        require_every_row(&full.file, Some(trie)).map_err(|error| metadata_told(storage.object_store(), &full.key, error))?;
    }
    Ok(routed)
}

/// The refusal of a page index without a root, told to an operator at its first time.
fn no_root(storage: &BufferPool, trie: &CatalogTrie) -> Anomaly {
    metadata_told(storage.object_store(), &trie.metadata_key(), unrooted())
}

/// As [`route_pages`], with an index that has no root as its own case. It is the only one that is [`Routes::Unknown`] here.
async fn find_routes(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, check_cancelled: impl Fn() -> Result<()>,
    trie: &CatalogTrie, admits: impl Fn(Iid, Iid) -> bool,
) -> Result<Routes<RoutedPages>> {
    storage.record_file_route();
    let metadata_key = trie.metadata_key();
    let Some((file, compact, full)) = open_route_sources(storage, &metadata_key, trie, memory).await? else {
        return Ok(Routes::Unknown);
    };
    let point = route_point_dir(compact.as_ref(), full.as_ref());
    let topology = route_topology(point, full.as_ref());
    let Some(root) = topology.root() else { return Ok(Routes::Unknown) };
    let (pages, branch_depth) = walk_route_leaves(&topology, root, check_cancelled, admits)?;
    let membership = build_route_membership(point, metadata_key, trie, full.as_ref());
    Ok(Routes::To(RoutedPages { membership, file, pages, branch_depth, _compact: compact, _full: full }))
}

type RouteSources = (PageReader, Option<(Arc<PointDirectory>, Arc<MemoryReservation>)>, Option<OpenedTrieMetadata>);

async fn open_route_sources(
    storage: &Arc<BufferPool>, metadata_key: &ObjectKey, trie: &CatalogTrie, memory: &Arc<MemoryBudget>,
) -> Result<Option<RouteSources>> {
    let mut file = PageReader::for_trie(storage, trie)?;
    let compact = read_point_directory(storage, metadata_key, Some(trie), memory).await?;
    let full = match &compact {
        Some((point, charge)) => { file = file.with_point_directory(point, Arc::clone(charge))?; None }
        None => {
            let OpenedIndex::Rooted(metadata) = read_index(storage, metadata_key, trie, memory).await? else { return Ok(None); };
            let required = reader_step::requires_page_directory(trie.metadata_file_size.is_some(), file.is_parquet_data(memory).await?);
            file = file.with_metadata(&metadata, required, memory)?;
            Some(metadata)
        }
    };
    Ok(Some((file, compact, full)))
}

fn route_point_dir<'a>(
    compact: Option<&'a (Arc<PointDirectory>, Arc<MemoryReservation>)>, full: Option<&'a OpenedTrieMetadata>,
) -> Option<&'a Arc<PointDirectory>> {
    compact.map(|(point, _)| point).or_else(|| full.and_then(|full| full.point.as_ref()).map(|point| &point.directory))
}

fn route_topology<'a>(point: Option<&'a Arc<PointDirectory>>, full: Option<&'a OpenedTrieMetadata>) -> Topology<'a> {
    match (point, full) {
        (Some(point), _) => Topology::Compact(point.nodes()),
        (None, Some(full)) => Topology::Full(full.file.nodes()),
        (None, None) => Topology::Full(&[]),
    }
}

fn walk_route_leaves(
    topology: &Topology<'_>, root: usize, check_cancelled: impl Fn() -> Result<()>, admits: impl Fn(Iid, Iid) -> bool,
) -> Result<(BTreeMap<usize, ((Iid, Iid), Option<usize>)>, usize)> {
    let mut pages = BTreeMap::new();
    let ops = IndexOps {
        kind: |node| topology.kind(node),
        fan: |node| topology.fan(node),
        child: |node, slot| topology.child(node, slot),
    };
    let page_walk::Reached { leaves, depth } = page_walk::walk(
        ops, root, |lower, upper| admits(*lower, *upper), check_cancelled, path_too_long,
    )?;
    for (leaf, bounds) in leaves {
        if let Some((page, rows)) = topology.published_page(leaf)? { pages.entry(page).or_insert((bounds, rows)); }
    }
    Ok((pages, depth))
}

fn build_route_membership(
    point: Option<&Arc<PointDirectory>>, metadata_key: ObjectKey, trie: &CatalogTrie, full: Option<&OpenedTrieMetadata>,
) -> Option<MembershipReader> {
    let point = point?;
    let length = trie.metadata_file_size.or_else(|| full.map(|metadata| metadata.length))?;
    let digest = trie.metadata_file.expected.as_ref().map(|expected| expected.sha256);
    MembershipReader::new(metadata_key, length, point, digest)
}

/// `file`, the Arrow data file of `trie`, opened for an erase to read every page of.
///
/// Its pages are held to the digests its metadata records, as every read of the file holds them. An erase must also reach
/// a file whose metadata key is punctured. That file is read by its own footer, and what its pages rest on then is that
/// each opens only under its object's name, its place in it and its key.
async fn every_page_of(file: PageReader, trie: &CatalogTrie, memory: &Arc<MemoryBudget>) -> Result<PageReader> {
    let key = trie.metadata_key();
    let required = trie.metadata_file_size.is_some();
    match read_index(&file.storage, &key, trie, memory).await {
        Ok(OpenedIndex::Rooted(metadata)) => file.with_every_page(&metadata, required, memory),
        Ok(OpenedIndex::Unrooted(index, _held)) => file.with_page_directory(&key, StoredPages::Unrooted(&index), required, memory),
        Err(error) if error.code == rtdb_unit_contract::error::UNIT_UNREADABLE => Ok(file),
        Err(error) => Err(error),
    }
}

/// What reading one persisted trie's data pages for an erase's subjects found, page by page (IDEAL §6.2).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ErasedPages {
    /// The plaintext range of each page holding a version of a subject its erase covers, by page index.
    pub holding: BTreeMap<usize, std::ops::Range<u64>>,
    /// The pages read whole.
    pub read: usize,
    /// The pages that did not open because their keys are punctured.
    pub sealed_off: usize,
}

/// The pages of one persisted trie's data object holding a version of one of `iids` ordered at or below `t_e` and the
/// ordinal `iids` gives its erase there. With `routed`, only the pages its page index routes a subject to are read;
/// without, every page is read. A file whose metadata no longer opens is still read ([`every_page_of`]), and so is one whose
/// page index has no root, which an operator is told. A page that does not open because its key is punctured is counted, not
/// read; a data file whose footer does not open holds no page that opens.
#[doc(hidden)]
pub async fn erased_pages_of(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cancellation: &tokio_util::sync::CancellationToken,
    _slug: &TableSlug, trie: &CatalogTrie, subjects: &rtdb_fold_core::erasure::ErasedSubjects, table: &rtdb_storage_encoding::id::TableRef,
    routed: bool,
) -> Result<ErasedPages> {
    let Some(iids) = subjects.reach(table) else { return Ok(ErasedPages::default()) };
    let reader = PageReader::for_trie(storage, trie)?;
    let Some(parquet) = try_detect_parquet_readable(&reader, memory).await? else { return Ok(ErasedPages::default()) };
    let (mut file, routes) = resolve_erased_routes(storage, memory, cancellation, trie, &iids, reader, parquet, routed).await?;
    let Some((mut cold, count)) = open_erased_source(&mut file, memory, parquet).await? else { return Ok(ErasedPages::default()) };
    let mut found = ErasedPages::default();
    for page in routes.for_erase(count) {
        if cancellation.is_cancelled() { return Err(point_cancelled()); }
        scan_erased_page(&mut file, &mut cold, page, memory, subjects, table, &mut found).await?;
    }
    Ok(found)
}

fn is_unit_unreadable(error: &Anomaly) -> bool { error.code == rtdb_unit_contract::error::UNIT_UNREADABLE }

async fn try_detect_parquet_readable(reader: &PageReader, memory: &Arc<MemoryBudget>) -> Result<Option<bool>> {
    match reader.is_parquet_data(memory).await {
        Ok(value) => Ok(Some(value)),
        Err(error) if is_unit_unreadable(&error) => Ok(None),
        Err(error) => Err(error),
    }
}

#[allow(clippy::too_many_arguments)]
async fn resolve_erased_routes(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cancellation: &tokio_util::sync::CancellationToken,
    trie: &CatalogTrie, iids: &BTreeMap<Iid, u64>, reader: PageReader, parquet: bool, routed: bool,
) -> Result<(PageReader, Routes<Vec<usize>>)> {
    match reader_step::erased_route_mode(parquet, routed) {
        reader_step::ErasedRouteMode::ParquetAll => Ok((reader, Routes::Unknown)),
        reader_step::ErasedRouteMode::UnroutedAll => Ok((every_page_of(reader, trie, memory).await?, Routes::Unknown)),
        reader_step::ErasedRouteMode::RoutedIndex => route_erased_index(storage, memory, cancellation, trie, iids, reader).await,
    }
}

async fn route_erased_index(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cancellation: &tokio_util::sync::CancellationToken,
    trie: &CatalogTrie, iids: &BTreeMap<Iid, u64>, reader: PageReader,
) -> Result<(PageReader, Routes<Vec<usize>>)> {
    let check = || if cancellation.is_cancelled() { Err(point_cancelled()) } else { Ok(()) };
    match find_routes(storage, memory, check, trie, |lo, hi| lo <= hi && iids.range(lo..=hi).next().is_some()).await {
        Ok(Routes::To(RoutedPages { file, pages, .. })) => Ok((file, Routes::To(pages.into_keys().collect()))),
        Ok(Routes::Unknown) => Ok((every_page_of(reader, trie, memory).await?, Routes::Unknown)),
        Err(error) => Err(error),
    }
}

async fn open_erased_source(
    file: &mut PageReader, memory: &Arc<MemoryBudget>, parquet: bool,
) -> Result<Option<(Option<(rtdb_format::EventFile, Arc<MemoryReservation>)>, usize)>> {
    if parquet {
        return match file.open_event_file(memory).await {
            Ok((events, res)) => { let count = events.page_count(); Ok(Some((Some((events, res)), count))) }
            Err(error) if is_unit_unreadable(&error) => Ok(None),
            Err(error) => Err(error),
        };
    }
    match file.open(memory).await {
        Ok(opened) => Ok(Some((None, opened.layout.decoder.page_count()))),
        Err(error) if is_unit_unreadable(&error) => Ok(None),
        Err(error) => Err(error),
    }
}

async fn scan_erased_page(
    file: &mut PageReader, cold: &mut Option<(rtdb_format::EventFile, Arc<MemoryReservation>)>,
    page: usize, memory: &Arc<MemoryBudget>, subjects: &rtdb_fold_core::erasure::ErasedSubjects,
    table: &rtdb_storage_encoding::id::TableRef, found: &mut ErasedPages,
) -> Result<()> {
    let Some((batch, _charge)) = decode_erased_page_batch(file, cold, page, &[], memory).await? else {
        found.sealed_off += 1;
        return Ok(());
    };
    found.read += 1;
    let events = file.events(batch)?;
    if page_holds_erased_row(&events, subjects, table)? {
        let range = match cold {
            Some((ev, _)) => ev.page_range(page)?,
            None => file.open(memory).await?.layout.decoder.page_range(page)?,
        };
        found.holding.insert(page, range);
    }
    Ok(())
}

async fn decode_erased_page_batch(
    file: &mut PageReader, cold: &mut Option<(rtdb_format::EventFile, Arc<MemoryReservation>)>,
    page: usize, columns: &[String], memory: &Arc<MemoryBudget>,
) -> Result<Option<(arrow_array::RecordBatch, Arc<MemoryReservation>)>> {
    if let Some((events, _)) = cold {
        return Ok(Some(events.read_event_page_reserved(page, columns, memory).map_err(|error| file.told(error))?));
    }
    match file.decode_event_page_uncached(page, memory, DataProjection::PutColumns(columns), true).await {
        Ok(decoded) => Ok(Some(decoded)),
        Err(error) if is_unit_unreadable(&error) => Ok(None),
        Err(error) => Err(error),
    }
}

fn page_holds_erased_row(
    events: &EventBatch, subjects: &rtdb_fold_core::erasure::ErasedSubjects, table: &rtdb_storage_encoding::id::TableRef,
) -> Result<bool> {
    use rtdb_fold_core::erasure::Slot;
    let page_iids = events.iids()?;
    for row in 0..events.len() {
        let header = events.header(row)?;
        let slot = match subjects.slot(table, page_iids.get(row)?, header.system_from, header.version().transaction_version().0, header.ordinal()) {
            Some(Slot::Erased) => reader_step::EraseSlotKind::Erased,
            Some(Slot::Tombstone) => reader_step::EraseSlotKind::Tombstone,
            None => reader_step::EraseSlotKind::None,
        };
        if reader_step::erased_row_held(slot, header.op == EventOp::Erase, header.op == EventOp::Delete, events.holds_evidence(row)) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// A stored row whose units cannot be read. A search by unit cannot tell whether the row is one that it looks for.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct UnreadRow {
    /// Where its data file holds the row.
    pub page: usize,
    pub row: usize,
    pub iid: Iid,
    pub version: rtdb_fold_core::erasure::EraseMark,
}

#[doc(hidden)]
pub struct HeldVersions {
    pub versions: BTreeMap<Iid, BTreeSet<rtdb_fold_core::erasure::EraseMark>>,
    pub pages: usize,
    /// The rows of the pages read that the search could not judge. It goes on past them, so one damaged row does not keep the
    /// others from being found. Whoever takes the file for searched has to answer for these.
    pub unread: BTreeSet<UnreadRow>,
    _memory: Arc<MemoryReservation>,
    _absorbed: Vec<Arc<MemoryReservation>>,
}

impl HeldVersions {
    fn none(memory: &Arc<MemoryBudget>) -> Result<Self> {
        Ok(Self { versions: BTreeMap::new(), pages: 0, unread: BTreeSet::new(), _memory: memory.reserve(0)?, _absorbed: Vec::new() })
    }

    /// Adds the versions of `other` that `keep` admits, with the charge it holds for them.
    pub fn absorb(&mut self, other: Self, keep: impl Fn(&rtdb_fold_core::erasure::EraseMark) -> bool) {
        self.pages += other.pages;
        self.unread.extend(other.unread);
        for (iid, mut versions) in other.versions {
            versions.retain(&keep);
            if !versions.is_empty() { self.versions.entry(iid).or_default().extend(versions); }
        }
        self._absorbed.push(other._memory);
        self._absorbed.extend(other._absorbed);
    }
}

/// The exact versions of this physical file that carry one of `units`: a held copy's or a row's attachment, or the unit a
/// posting of a typed table's `units` index starts with.
/// Reads through the chosen data view, also where its metadata key is punctured ([`every_page_of`]). A page is
/// skipped by its zone map, which a merge builds from the same `erasure_units_of` that selects a version here. It records
/// no unit for a posting, so every page of postings is read. Under a `cap` only the versions that it shows are answered.
#[doc(hidden)]
pub async fn held_versions_of(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, _slug: &TableSlug, trie: &CatalogTrie,
    table: &rtdb_storage_encoding::id::TableRef, units: &[[u8; 32]], cap: Option<rtdb_catalog::ForkCap>,
) -> Result<HeldVersions> {
    if units.is_empty() { return HeldVersions::none(memory); }
    let wanted: BTreeSet<_> = units.iter().collect();
    let mode = reader_step::held_version_mode(rtdb_domain::typed_tables::is_units(table));
    let posting = matches!(mode, reader_step::HeldVersionMode::PostingId);
    let selected: &[&str] = if posting { &[rtdb_schema::model::ID] } else { rtdb_domain::typed_tables::unit_columns(table) };
    let columns: Vec<_> = selected.iter().map(|column| (*column).to_owned()).collect();
    let puts_alone = pages_of_puts(storage, memory, trie).await?;
    let skips = |file: &PageReader, page: usize| skip_units_page(posting, file, page, units);
    versions_where(storage, memory, trie, &columns, skips, |page, events, row| {
        held_version_matches(trie, table, memory, &wanted, &puts_alone, posting, cap, page, events, row)
    }).await
}

fn skip_units_page(posting: bool, file: &PageReader, page: usize, units: &[[u8; 32]]) -> bool {
    !posting && matches!((file.zone_map(page), file.zone_map_salt()),
        (Some(zm), Some(salt)) if !zm.may_contain_any_erasure_unit(salt, units))
}

#[allow(clippy::too_many_arguments)]
fn held_version_matches(
    trie: &CatalogTrie, table: &rtdb_storage_encoding::id::TableRef, memory: &Arc<MemoryBudget>,
    wanted: &BTreeSet<&[u8; 32]>, puts_alone: &BTreeSet<usize>, posting: bool,
    cap: Option<rtdb_catalog::ForkCap>, page: usize, events: &EventBatch, row: usize,
) -> Result<bool> {
    let header = events.header(row)?;
    if puts_alone.contains(&page) && header.op != EventOp::Put {
        return Err(damaged_file(&trie.data_key(), format!("Page {page} holds a row without an image, and its leaf counts none")));
    }
    if row_hidden_by_cap(cap, &header) { return Ok(false); }
    let event = events.borrow_event(row)?;
    if posting {
        Ok(rtdb_catalog::posting_unit_of(table, &event, memory)?.is_some_and(|unit| wanted.contains(&unit.0)))
    } else {
        Ok(rtdb_catalog::erasure_units_of(table, &event, memory)?.iter().any(|unit| wanted.contains(&unit.0)))
    }
}

fn row_hidden_by_cap(cap: Option<rtdb_catalog::ForkCap>, header: &rtdb_storage_encoding::time::EventHeader) -> bool {
    let Some(cap) = cap else { return false; };
    let version = header.version().transaction_version().0;
    let (from, to) = (header.valid_time.lower().0, header.valid_time.upper().0);
    cap.leaves(false, header.system_from, Some(version), from, to).is_none()
}

/// The pages of a file that hold puts alone, by the metadata: their leaves count as many ids as rows. Empty where the
/// metadata does not open.
async fn pages_of_puts(storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, trie: &CatalogTrie) -> Result<BTreeSet<usize>> {
    let mut puts_alone = BTreeMap::<usize, bool>::new();
    match read_index(storage, &trie.metadata_key(), trie, memory).await {
        Ok(OpenedIndex::Unrooted(..)) => {}
        Ok(OpenedIndex::Rooted(metadata)) => collect_puts_only_pages(&metadata.file, &mut puts_alone)?,
        Err(error) if is_unit_unreadable(&error) => {}
        Err(error) => return Err(error),
    }
    Ok(puts_alone.into_iter().filter_map(|(page, whole)| whole.then_some(page)).collect())
}

fn collect_puts_only_pages(file: &MetadataFile, puts_alone: &mut BTreeMap<usize, bool>) -> Result<()> {
    for node in file.nodes() {
        let MetadataNode::Leaf { data_page_index, columns } = node else { continue };
        let stats = columns.statistics()?;
        let ids = stats.root_column("_id").and_then(|c| c.count()).and_then(|c| u64::try_from(c).ok());
        let sys = stats.root_column("_system_from").and_then(|c| c.count()).and_then(|c| u64::try_from(c).ok());
        *puts_alone.entry(*data_page_index).or_insert(true) &= reader_step::page_is_puts_only(ids, sys);
    }
    Ok(())
}

/// The versions of this physical file that hold no image: each delete, each erase and each redacted assertion, whoever
/// left it. An index section names only versions that a put wrote, so one that names a version found here outlived its row.
///
/// A page that holds puts alone is skipped. [`held_versions_of`] holds each page that it reads to what is recorded of it
/// here.
#[doc(hidden)]
pub async fn emptied_versions_of(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, trie: &CatalogTrie,
) -> Result<HeldVersions> {
    let puts_alone = pages_of_puts(storage, memory, trie).await?;
    versions_where(
        storage, memory, trie, &[], |_, page| puts_alone.contains(&page),
        |_, events, row| Ok(events.header(row)?.op != EventOp::Put),
    ).await
}

/// The versions of this physical file that `chosen` admits, read from each page that opens and that `skips` leaves. A row that
/// `chosen` refuses as damaged is answered beside them.
async fn versions_where(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, trie: &CatalogTrie, columns: &[String],
    skips: impl Fn(&PageReader, usize) -> bool, chosen: impl Fn(usize, &EventBatch, usize) -> Result<bool>,
) -> Result<HeldVersions> {
    let mut found = HeldVersions::none(memory)?;
    let mut file = PageReader::for_trie(storage, trie)?;
    let Some(parquet) = try_detect_parquet_readable(&file, memory).await? else { return Ok(found); };
    if !parquet { file = every_page_of(file, trie, memory).await?; }
    let Some((mut cold, count)) = open_erased_source(&mut file, memory, parquet).await? else { return Ok(found); };
    for page in 0..count {
        if skips(&file, page) { continue; }
        found.pages += 1;
        let Some((batch, _charge)) = decode_erased_page_batch(&mut file, &mut cold, page, columns, memory).await? else { continue; };
        collect_page_versions(&file.events(batch)?, page, &chosen, &mut found)?;
    }
    Ok(found)
}

fn collect_page_versions(
    events: &EventBatch, page: usize, chosen: &impl Fn(usize, &EventBatch, usize) -> Result<bool>,
    found: &mut HeldVersions,
) -> Result<()> {
    use rtdb_fold_core::erasure::EraseMark;
    for row in 0..events.len() {
        let judged = rtdb_catalog::readable(chosen(page, events, row))?;
        if judged == Some(false) { continue; }
        let header = events.header(row)?;
        let charge = Arc::get_mut(&mut found._memory)
            .ok_or_else(|| invalid(crate::errors::PAGE_METADATA, "An erase selection shares its charge before it is whole"))?;
        charge.extend(128)?;
        let version = EraseMark {
            time: header.system_from, version: header.version().transaction_version().0, ordinal: header.ordinal(),
        };
        if judged.is_some() { found.versions.entry(header.iid).or_default().insert(version); }
        else { found.unread.insert(UnreadRow { page, row, iid: header.iid, version }); }
    }
    Ok(())
}

/// The selected events and their documents in one persisted trie, in the trie's order.
#[doc(hidden)]
pub async fn trie_events_in(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cancellation: &tokio_util::sync::CancellationToken,
    slug: &TableSlug, trie: &CatalogTrie, selected: super::read_set::EventSelection<'_>, put_columns: Option<&[String]>,
    visit: impl FnMut(super::StoredEvent) -> Result<()> + Send,
) -> Result<()> {
    let routed = route_pages(storage, memory, || if cancellation.is_cancelled() { Err(point_cancelled()) } else { Ok(()) }, slug, trie, |first, last| selected.meets(first, last)).await?;
    visit_routed(routed, memory, cancellation, selected, put_columns, None, visit).await
}

/// As [`trie_events_in`], with each row as it lies in its page.
pub(super) async fn trie_rows_in(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cancellation: &tokio_util::sync::CancellationToken,
    slug: &TableSlug, trie: &CatalogTrie, selected: super::read_set::EventSelection<'_>,
    visit: impl FnMut(&EventBatch, usize) -> Result<()> + Send,
) -> Result<()> {
    let routed = route_pages(storage, memory, || if cancellation.is_cancelled() { Err(point_cancelled()) } else { Ok(()) }, slug, trie, |first, last| selected.meets(first, last)).await?;
    visit_routed_rows(routed, memory, cancellation, selected, None, None, None, None, PrefetchConfig::default(), visit).await
}

/// The newer rows of an id that a page of a level 0 file showed so far. Rows of one id lie together, the newest first.
#[derive(Default)]
struct NewerOfRow(Option<(Iid, Timestamp, bool)>);

impl NewerOfRow {
    /// Whether a merge may leave the next row of the page out, because it shows at no time, a newer row has its system time, or
    /// a newer row erased its id.
    fn may_take(&mut self, next: &rtdb_storage_encoding::time::EventHeader) -> bool {
        let (same_iid, prev_erased, prev_same_time) = match self.0 {
            Some((iid, at, erased)) if iid == next.iid => (true, erased, at == next.system_from),
            _ => (false, false, false),
        };
        self.0 = Some((next.iid, next.system_from, (same_iid && prev_erased) || next.op == EventOp::Erase));
        reader_step::merge_row_taken(same_iid, prev_erased, prev_same_time, next.valid_time.is_empty(), next.system_from == Timestamp::MAX)
    }
}

#[doc(hidden)]
pub async fn first_refused_row(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, slug: &TableSlug, trie: &CatalogTrie, table: &rtdb_storage_encoding::id::TableRef,
    erased: &rtdb_fold_core::erasure::LineageErasures, indexed: bool, dropped_below: Option<rtdb_storage_encoding::coord::Version>,
) -> Result<Option<(usize, Iid, Option<String>)>> {
    let routed = route_pages(storage, memory, || Ok(()), slug, trie, |_, _| true).await?;
    let columns: Vec<_> = rtdb_domain::typed_tables::unit_columns(table).iter().map(|column| (*column).to_owned()).collect();
    let mut found = None;
    let cancellation = tokio_util::sync::CancellationToken::new();
    visit_routed_pages(routed, memory, &cancellation, (!indexed).then_some(&columns[..]), None, PrefetchConfig::default(), |page, events| {
        if found.is_none() {
            found = first_refused_in_page(page, events, memory, trie, table, erased, indexed, dropped_below)?;
        }
        Ok(())
    }).await?;
    Ok(found)
}

#[allow(clippy::too_many_arguments)]
fn first_refused_in_page(
    page: usize, events: &EventBatch, memory: &Arc<MemoryBudget>, trie: &CatalogTrie,
    table: &rtdb_storage_encoding::id::TableRef, erased: &rtdb_fold_core::erasure::LineageErasures,
    indexed: bool, dropped_below: Option<rtdb_storage_encoding::coord::Version>,
) -> Result<Option<(usize, Iid, Option<String>)>> {
    use rtdb_format::event::EncodedEvent as _;
    let _rows = memory.reserve(events.len().saturating_mul(size_of::<rtdb_format::event::PageEvent>()))?;
    let mut newer = NewerOfRow::default();
    for event in events.page_events()? {
        if rtdb_catalog::readable(rtdb_catalog::erasure_units_of(table, &event, memory))?.is_none() {
            return Ok(Some((page, event.iid, None)));
        }
        if skip_refused_event(trie, table, erased, indexed, dropped_below, &mut newer, &event, memory)? { continue; }
        if let Some(column) = event.unread_column(memory)? {
            return Ok(Some((page, event.iid, Some(column.to_owned()))));
        }
    }
    Ok(None)
}

#[allow(clippy::too_many_arguments)]
fn skip_refused_event(
    trie: &CatalogTrie, table: &rtdb_storage_encoding::id::TableRef, erased: &rtdb_fold_core::erasure::LineageErasures,
    indexed: bool, dropped_below: Option<rtdb_storage_encoding::coord::Version>, newer: &mut NewerOfRow,
    event: &rtdb_format::event::PageEvent, memory: &Arc<MemoryBudget>,
) -> Result<bool> {
    use rtdb_format::event::EncodedEvent;
    let header = event.header();
    let cap_hides = trie.fork_cap.is_some_and(|cap| cap.hides(&header));
    let below_drop = header.position.is_some() && dropped_below.is_some_and(|b| header.version().transaction_version() < b);
    let l0_taken = trie.key.level() == 0 && newer.may_take(&header);
    if reader_step::refused_row_skip(indexed, cap_hides, below_drop, l0_taken, true) { return Ok(true); }
    let mask = crate::erasure::page_event_mask(erased, table, event, memory)?;
    Ok(reader_step::refused_row_skip(indexed, cap_hides, below_drop, l0_taken, matches!(mask, rtdb_fold_core::erasure::EventMask::Retain)))
}

/// Zone-map-pruned variant of [`trie_events_in`]: skips unreadable/out-of-range/erased pages in O(1)
/// before fetching or decompressing their Arrow IPC frames, recording exact skip/decode counts in `stats`.
#[cfg(test)]
pub async fn trie_events_in_with_zone_map(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cancellation: &tokio_util::sync::CancellationToken,
    slug: &TableSlug, trie: &CatalogTrie, selected: super::read_set::EventSelection<'_>, put_columns: Option<&[String]>,
    filter: &ZoneMapFilter<'_>, stats: Option<&mut ZoneMapPruningStats>,
    visit: impl FnMut(super::StoredEvent) -> Result<()> + Send,
) -> Result<()> {
    trie_events_in_with_zone_map_prefetch(
        storage, memory, cancellation, slug, trie, selected, put_columns, filter, stats,
        PrefetchConfig::default(), visit,
    ).await
}

/// Zone-map-pruned variant of [`trie_events_in`] with explicit [`PrefetchConfig`].
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub async fn trie_events_in_with_zone_map_prefetch(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cancellation: &tokio_util::sync::CancellationToken,
    slug: &TableSlug, trie: &CatalogTrie, selected: super::read_set::EventSelection<'_>, put_columns: Option<&[String]>,
    filter: &ZoneMapFilter<'_>, stats: Option<&mut ZoneMapPruningStats>,
    prefetch: PrefetchConfig,
    visit: impl FnMut(super::StoredEvent) -> Result<()> + Send,
) -> Result<()> {
    let routed = route_pages(storage, memory, || if cancellation.is_cancelled() { Err(point_cancelled()) } else { Ok(()) }, slug, trie, |first, last| selected.meets(first, last)).await?;
    visit_routed_with_zone_map_prefetch(routed, memory, cancellation, selected, put_columns, None, Some(filter), stats, prefetch, visit).await
}

pub(super) async fn visit_routed(
    routed: RoutedPages, memory: &Arc<MemoryBudget>, cancellation: &tokio_util::sync::CancellationToken,
    selected: super::read_set::EventSelection<'_>, put_columns: Option<&[String]>,
    learning: Option<&mut super::point_routes::Learning>, visit: impl FnMut(super::StoredEvent) -> Result<()> + Send,
) -> Result<()> {
    visit_routed_with_zone_map_prefetch(routed, memory, cancellation, selected, put_columns, learning, None, None, PrefetchConfig::default(), visit).await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn visit_routed_with_zone_map_prefetch(
    routed: RoutedPages, memory: &Arc<MemoryBudget>, cancellation: &tokio_util::sync::CancellationToken,
    selected: super::read_set::EventSelection<'_>, put_columns: Option<&[String]>,
    learning: Option<&mut super::point_routes::Learning>,
    zone_map_filter: Option<&ZoneMapFilter<'_>>,
    stats: Option<&mut ZoneMapPruningStats>,
    prefetch: PrefetchConfig,
    mut visit: impl FnMut(super::StoredEvent) -> Result<()> + Send,
) -> Result<()> {
    visit_routed_rows(
        routed, memory, cancellation, selected, put_columns, learning, zone_map_filter, stats, prefetch,
        |events, row| visit(events.read_event(row)?),
    ).await
}

#[allow(clippy::too_many_arguments)]
pub(super) fn visit_routed_rows<'a>(
    routed: RoutedPages, memory: &'a Arc<MemoryBudget>, cancellation: &'a tokio_util::sync::CancellationToken,
    selected: super::read_set::EventSelection<'a>, put_columns: Option<&'a [String]>,
    mut learning: Option<&'a mut super::point_routes::Learning>,
    zone_map_filter: Option<&'a ZoneMapFilter<'a>>,
    mut stats: Option<&'a mut ZoneMapPruningStats>,
    prefetch: PrefetchConfig,
    mut visit: impl FnMut(&EventBatch, usize) -> Result<()> + Send + 'a,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>> {
    Box::pin(async move {
        let mut routed = routed;
        if let Some(filter) = zone_map_filter { routed.prune_by_zone_map(filter, stats.as_deref_mut()); }
        if reader_step::selection_uses_membership(selection_is_points(selected), routed.membership.is_some()) {
            retain_selected_membership(&mut routed, memory, cancellation, selected, learning.take()).await?;
        }
        visit_routed_pages(routed, memory, cancellation, put_columns, stats, prefetch, |page, events| {
            visit_matching_rows(page, events, selected, learning.as_deref_mut(), &mut visit)
        }).await
    })
}

fn selection_is_points(selected: super::read_set::EventSelection<'_>) -> bool {
    use super::read_set::EventSelection;
    match selected {
        EventSelection::Span(lo, hi) => lo == hi,
        EventSelection::Selected(_) => true,
        EventSelection::Intervals { iids, .. } => iids != [(Iid::MIN, Iid::MAX)],
    }
}

async fn retain_selected_membership(
    routed: &mut RoutedPages, memory: &Arc<MemoryBudget>, cancellation: &tokio_util::sync::CancellationToken,
    selected: super::read_set::EventSelection<'_>, mut evidence: Option<&mut super::point_routes::Learning>,
) -> Result<()> {
    let check = || if cancellation.is_cancelled() { Err(point_cancelled()) } else { Ok(()) };
    routed.retain_matching_keys(memory, check, |keys| {
        if let Some(route) = &mut evidence { route.observe_keys(keys); }
        membership_keys_match_selection(keys, selected)
    }).await
}

fn sorted_keys_meet(keys: &[[u8; 16]], lower: &[u8; 16], upper: &[u8; 16]) -> bool {
    let at = keys.partition_point(|key| key < lower);
    reader_step::block_meets(keys.get(at).map(|key| key <= upper))
}

fn membership_keys_match_selection(keys: &[[u8; 16]], selected: super::read_set::EventSelection<'_>) -> bool {
    use super::read_set::EventSelection;
    match selected {
        EventSelection::Span(lo, hi) => sorted_keys_meet(keys, &lo.0, &hi.0),
        EventSelection::Selected(iids) => rtdb_format::intersects_iids(keys, iids),
        EventSelection::Intervals { iids, .. } => iids.iter().any(|&(lo, hi)| sorted_keys_meet(keys, &lo.0, &hi.0)),
    }
}

fn visit_matching_rows(
    page: usize, events: &EventBatch, selected: super::read_set::EventSelection<'_>,
    mut learning: Option<&mut super::point_routes::Learning>, mut visit: impl FnMut(&EventBatch, usize) -> Result<()>,
) -> Result<()> {
    let iids = events.iids()?;
    for row in 0..events.len() {
        let iid = iids.get(row)?;
        if let Some(route) = &mut learning { route.observe(iid); }
        if selected.meets(iid, iid) { visit(events, row).map_err(|error| crate::unread_cell::on_page(error, page))?; }
    }
    Ok(())
}

/// Decodes the routed pages in their order, and reads ahead of `visit` where the file allows it.
pub(super) async fn visit_routed_pages(
    routed: RoutedPages, memory: &Arc<MemoryBudget>, cancellation: &tokio_util::sync::CancellationToken,
    put_columns: Option<&[String]>, mut stats: Option<&mut ZoneMapPruningStats>, prefetch: PrefetchConfig,
    mut visit: impl FnMut(usize, &EventBatch) -> Result<()>,
) -> Result<()> {
    let RoutedPages { mut file, pages, .. } = routed;
    if pages.is_empty() { return Ok(()); }
    if file.opened.is_none() && file.is_parquet_data(memory).await? {
        return visit_parquet_routed_pages(&file, pages, memory, cancellation, put_columns, stats, visit).await;
    }
    file.open(memory).await?;
    let projection = put_columns.map_or(DataProjection::Full, DataProjection::PutColumns);
    visit_opened_pages_prefetched(&file, pages.into_iter().map(|(p, (_, r))| (p, r)), memory, cancellation, projection, prefetch, |page, rows, events| {
        deliver_routed_page(&file, page, rows, &events, stats.as_deref_mut(), &mut visit)
    }).await
}

async fn visit_parquet_routed_pages(
    file: &PageReader, pages: BTreeMap<usize, ((Iid, Iid), Option<usize>)>, memory: &Arc<MemoryBudget>,
    cancellation: &tokio_util::sync::CancellationToken, put_columns: Option<&[String]>,
    mut stats: Option<&mut ZoneMapPruningStats>, mut visit: impl FnMut(usize, &EventBatch) -> Result<()>,
) -> Result<()> {
    let (mut event_file, _opening) = file.open_event_file(memory).await?;
    for (page, (_, rows)) in pages {
        if cancellation.is_cancelled() { return Err(point_cancelled()); }
        let (events, _funded, _charge) = read_parquet_routed_batch(file, &mut event_file, page, put_columns, memory)?;
        deliver_routed_page(file, page, rows, &events, stats.as_deref_mut(), &mut visit)?;
    }
    Ok(())
}

fn read_parquet_routed_batch(
    file: &PageReader, event_file: &mut rtdb_format::EventFile, page: usize,
    put_columns: Option<&[String]>, memory: &Arc<MemoryBudget>,
) -> Result<(EventBatch, Option<FundedBatch>, Option<Arc<MemoryReservation>>)> {
    match put_columns {
        Some(columns) => {
            let (batch, charge) = event_file.read_event_page_reserved(page, columns, memory).map_err(|error| file.told(error))?;
            Ok((file.events(batch)?, None, Some(charge)))
        }
        None => {
            let funded = rtdb_catalog::io::read_event_page(event_file, page, memory).map_err(|error| file.told(error))?;
            let events = file.events(funded.as_record_batch().clone())?;
            Ok((events, Some(funded), None))
        }
    }
}

fn deliver_routed_page(
    file: &PageReader, page: usize, rows: Option<usize>, events: &EventBatch,
    stats: Option<&mut ZoneMapPruningStats>, visit: &mut impl FnMut(usize, &EventBatch) -> Result<()>,
) -> Result<()> {
    file.storage().record_page_visit(|| events.arrow().get_array_memory_size());
    if let Some(s) = stats { s.record_decoded(); }
    if !reader_step::routed_row_count_matches(rows, events.len()) {
        return Err(file.damaged("Data page differs from its published row count"));
    }
    visit(page, events)
}

/// One persisted trie opened for a key-ordered read: each data page with the `_id` byte bounds and the IID bounds its
/// sealed metadata records, read one page at a time so that the pages of several tries interleave.
pub(crate) struct KeyedTrie {
    membership: Option<MembershipReader>,
    file: PageReader,
    pub(crate) pages: Arc<[KeyedPage]>,
    _metadata: OpenedTrieMetadata,
    /// The memory of `pages` where they are not the ones that the file's metadata holds.
    _shown: Option<Arc<MemoryReservation>>,
}

/// Widens the bounds of a page that several leaves route to, so that they hold every leaf's rows.
fn widen(page: &mut KeyedPage, other: &KeyedPage) {
    page.keys = rtdb_format::key_bound::joined(
        page.keys.take(), other.keys.as_ref().map(|(min, max)| (min.as_slice(), max.as_slice())),
    );
    page.iids = rtdb_format::page_ids::joined(page.iids, other.iids);
    page.times = page.times.joined(other.times);
    page.current_until = page_choice::joined_until(page.current_until.map(|until| until.0), other.current_until.map(|until| until.0)).map(Timestamp);
    page.names_keys |= other.names_keys;
}

/// What a read may choose `page` by. `file_until` is what the page's file says of the end of its versions
/// (`CatalogTrie::bounding_recency`).
pub(crate) fn page_seen(page: &KeyedPage, file_until: Option<Timestamp>) -> PageSeen<'_> {
    PageSeen {
        keys: page.keys.as_ref().map(|(min, max)| (min.as_slice(), max.as_slice())),
        iids: page.iids,
        times: page.times,
        until: page_choice::current_until(file_until.map(|until| until.0), page.current_until.map(|until| until.0)),
        names_keys: page.names_keys,
    }
}

/// For each node of the metadata, the instant from which no version below it is current: the least bound of the date
/// branches above it.
fn current_until(metadata: &MetadataFile) -> Vec<Option<Timestamp>> {
    let mut until: Vec<Option<Timestamp>> = vec![None; metadata.nodes().len()];
    // Every child stands before its parent, so a parent's own bound is known when its children take it.
    for (node, held) in metadata.nodes().iter().enumerate().rev() {
        let above = until.get(node).copied().flatten();
        match held {
            MetadataNode::Nil | MetadataNode::Leaf { .. } => {}
            MetadataNode::IidBranch(children) => for child in children.iter().flatten() {
                if let Some(until) = until.get_mut(*child) { *until = above; }
            },
            MetadataNode::RecencyBranch(children) => for (upper, child) in children {
                if let Some(until) = until.get_mut(*child) { *until = page_choice::current_until(Some(upper.0), above.map(|above| above.0)).map(Timestamp); }
            },
        }
    }
    until
}

fn extract_keyed_pages(metadata: &MetadataFile) -> Result<Arc<[KeyedPage]>> {
    let mut pages = BTreeMap::<usize, KeyedPage>::new();
    for (node, current_until) in metadata.nodes().iter().zip(current_until(metadata)) {
        let MetadataNode::Leaf { data_page_index, columns } = node else { continue };
        let statistics = columns.statistics()?;
        let ids = statistics.root_column("_id");
        // Every page has the column of its row ids. A summary without it is one that this reader cannot read.
        let names_keys = match ids {
            Some(column) => IdSummary::Column(column.count()),
            None if statistics.root_column("_iid").is_some() => IdSummary::NoColumn,
            None => IdSummary::Unread,
        }.may_name();
        let keys = ids.and_then(|column| column.byte_bounds())
            .map(|(min, max)| (min.to_vec(), max.to_vec()));
        let iids = rtdb_format::page_ids::of_column(statistics.root_column("_iid").and_then(|column| column.byte_bounds()));
        let times = statistics.times();
        let times = PageTimes {
            min_system_from: times.least_system_from, max_system_from: times.most_system_from,
            valid: times.valid(),
        };
        let leaf = KeyedPage { page: *data_page_index, keys, iids, times, current_until, names_keys };
        pages.entry(*data_page_index).and_modify(|page| widen(page, &leaf)).or_insert(leaf);
    }
    Ok(pages.into_values().collect())
}

#[cfg(test)]
std::thread_local! {
    static FORMAT_DETECTIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl KeyedTrie {
    pub(crate) async fn open(
        storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, _slug: &TableSlug, trie: &CatalogTrie,
    ) -> Result<Self> {
        let meta_key = trie.metadata_key();
        let meta_digest = trie.metadata_file.expected.as_ref().map(|expected| expected.sha256);
        let file = PageReader::for_trie(storage, trie)?;
        if let (Some(digest), Some(length)) = (meta_digest, trie.metadata_file_size) {
            if let Some(cached) = open_cached_keyed_trie(storage, memory, &meta_key, digest, length, &file.key, file.published_digest(), file.known_format)? {
                return finish_cached_keyed_trie(file, meta_key, digest, cached, memory);
            }
            if reader_step::keyed_metadata_cacheable(storage.budget().decoded_cache().max_bytes(), usize::try_from(length).unwrap_or(usize::MAX)) {
                return decode_and_cache_keyed_trie(storage, memory, trie, meta_key, digest, length, file).await;
            }
        }
        open_uncached_keyed_trie(storage, memory, trie, meta_key, meta_digest, file).await
    }

    /// Leaves out the pages whose versions all begin after `cut`.
    pub(crate) fn show_at(&mut self, cut: Timestamp, memory: &Arc<MemoryBudget>) -> Result<()> {
        if self.pages.iter().all(|page| page.times.may_show_at(cut)) { return Ok(()); }
        let bytes = self.pages.iter().filter(|page| page.times.may_show_at(cut)).map(KeyedPage::memory_bytes).sum();
        self._shown = Some(memory.reserve(bytes)?);
        self.pages = rtdb_storage_encoding::rows::gather(self.pages.len(),
            |at| self.pages.get(at).filter(|page| page.times.may_show_at(cut)).cloned()).into();
        Ok(())
    }

    pub(super) async fn admits_points(&self, page: usize, keys: &[Iid], memory: &Arc<MemoryBudget>) -> Result<bool> {
        let Some(reader) = &self.membership else { return Ok(true); };
        reader.admits_points(self.file.storage(), memory, page, keys).await
    }

    pub(crate) async fn ensure_open(&mut self, memory: &Arc<MemoryBudget>) -> Result<()> {
        #[cfg(feature = "parquet")]
        if self.file.ensure_parquet(memory).await?.is_some() {
            return Ok(());
        }
        self.file.open(memory).await?;
        Ok(())
    }

    pub(crate) fn estimated_page_bytes(&self, page: usize) -> usize {
        self.file.estimated_page_bytes(page)
    }

    pub(crate) async fn event_page(
        &mut self, page: usize, memory: &Arc<MemoryBudget>, put_columns: Option<&[String]>,
    ) -> Result<(Arc<EventBatch>, Arc<MemoryReservation>)> {
        let (events, _, charge) = self.event_page_with_order(page, memory, put_columns).await?;
        Ok((events, charge))
    }

    pub(crate) async fn event_page_with_order(
        &mut self, page: usize, memory: &Arc<MemoryBudget>, put_columns: Option<&[String]>,
    ) -> Result<(Arc<EventBatch>, bool, Arc<MemoryReservation>)> {
        let projection = put_columns.map_or(DataProjection::Full, DataProjection::PutColumns);
        self.ensure_open(memory).await?;
        self.file.storage().record_batch_requested();
        self.file.admit_event_batch_with_order(page, memory, projection, true).await
    }

    /// Shared-reference variant of [`Self::event_page`] over an already-opened [`KeyedTrie`] for concurrent prefetching.
    pub(crate) async fn opened_event_batch(
        &self, page: usize, memory: &Arc<MemoryBudget>, put_columns: Option<&[String]>,
    ) -> Result<(Arc<EventBatch>, bool, Arc<MemoryReservation>)> {
        let projection = put_columns.map_or(DataProjection::Full, DataProjection::PutColumns);
        self.opened_event_batch_prepared(page, memory, PreparedProjection::new(projection)).await
    }

    pub(crate) async fn opened_event_batch_prepared(
        &self, page: usize, memory: &Arc<MemoryBudget>, prepared: PreparedProjection<'_>,
    ) -> Result<(Arc<EventBatch>, bool, Arc<MemoryReservation>)> {
        self.file.storage().record_batch_requested();
        self.file.admit_event_batch_prepared(page, memory, prepared, true).await
    }

    #[allow(dead_code)]
    pub(crate) fn evaluate_zone_map(&self, page: usize, filter: &ZoneMapFilter<'_>) -> ZoneMapDecision {
        self.file.evaluate_zone_map(page, filter)
    }

    pub(crate) fn compile_zone_map_query(&self, query: &ZoneMapQuery) -> Option<CompiledZoneMapQuery> {
        self.file.compile_zone_map_query(query)
    }

    pub(crate) fn evaluate_compiled_zone_map_query(
        &self,
        page: usize,
        compiled: &CompiledZoneMapQuery,
    ) -> ZoneMapDecision {
        self.file.evaluate_compiled_zone_map_query(page, compiled)
    }

    pub(crate) fn prune_by_zone_map(
        &mut self,
        filter: &ZoneMapFilter<'_>,
        mut stats: Option<&mut ZoneMapPruningStats>,
    ) -> usize {
        let before = self.pages.len();
        let mut kept = Vec::with_capacity(before);
        for page in self.pages.iter() {
            let decision = self.file.evaluate_zone_map(page.page, filter);
            if let Some(s) = stats.as_deref_mut() {
                s.record_decision(decision);
            }
            if decision.may_match() {
                kept.push(page.clone());
            }
        }
        let skipped = before - kept.len();
        self.pages = kept.into();
        skipped
    }
}

/// The event with the greatest IID at or below `target` in one persisted trie, reading pages from the highest down.
pub(crate) async fn trie_predecessor(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cancellation: &tokio_util::sync::CancellationToken,
    slug: &TableSlug, trie: &CatalogTrie, target: Iid,
) -> Result<Option<super::StoredEvent>> {
    let routed = route_pages(storage, memory, || if cancellation.is_cancelled() { Err(point_cancelled()) } else { Ok(()) }, slug, trie, |first, _| first <= target).await?;
    let RoutedPages { mut file, pages, .. } = routed;
    let mut pages: Vec<_> = pages.into_iter().map(|(page, ((lower, upper), _))| (lower, upper, page)).collect();
    pages.sort_unstable_by(|left, right| right.cmp(left));
    if pages.is_empty() { return Ok(None); }
    file.open(memory).await?;
    // Two pages of one path, which hold rows of other dates, may both hold a row below the target.
    let mut pages = Parts::of(pages.into_iter().map(|(_, upper, page)| (number(upper), page)).collect());
    let mut last = LastBelow::new(number(target));
    while let Some(page) = last.next(&mut pages) {
        if cancellation.is_cancelled() { return Err(point_cancelled()); }
        let (batch, _charge) = file.decode_event_page(page, memory, DataProjection::Full, true).await?;
        let events = file.events(batch)?;
        let iids = events.iids()?;
        let on_page = LastBelow::of_page(number(target), events.len(), |row| iids.get(row).map(number))?;
        if let Some((key, row)) = on_page.best { last.meet(key, || events.read_event(row))?; }
    }
    Ok(last.into_row())
}

/// An IID as the number that orders as it does.
pub(super) fn number(iid: Iid) -> u128 { u128::from_be_bytes(iid.0) }



pub fn unique_batch_memory_size(batch: &arrow_array::RecordBatch) -> usize {
    use std::collections::HashMap;

    let mut allocations = HashMap::<usize, usize>::new();
    let mut metadata_bytes = std::mem::size_of::<arrow_array::RecordBatch>();
    let mut stack: Vec<_> = batch.columns().iter().map(|c| c.to_data()).collect();
    while let Some(data) = stack.pop() {
        metadata_bytes = metadata_bytes.saturating_add(std::mem::size_of_val(&data));
        if let Some(nulls) = data.nulls() { record_unique_buffer(nulls.buffer(), &mut allocations); }
        for buf in data.buffers() { record_unique_buffer(buf, &mut allocations); }
        stack.extend(data.child_data().iter().cloned());
    }
    allocations.into_values().fold(metadata_bytes, usize::saturating_add)
}

fn record_unique_buffer(buf: &Buffer, allocations: &mut std::collections::HashMap<usize, usize>) {
    let size = reader_step::unique_buffer_size(buf.capacity(), buf.len());
    if size == 0 { return; }
    let base_ptr = buf.data_ptr().as_ptr() as usize;
    allocations.entry(base_ptr).and_modify(|existing| *existing = reader_step::unique_buffer_size(*existing, size)).or_insert(size);
}

#[allow(clippy::too_many_arguments)]
fn open_cached_keyed_trie(
    storage: &BufferPool, memory: &Arc<MemoryBudget>, meta_key: &ObjectKey, digest: [u8; 32], length: u64,
    data_key: &ObjectKey, data_digest: Option<[u8; 32]>, known_format: Option<rtdb_format_keys::DataFormat>,
) -> Result<Option<(Arc<ResidentKeyedMetadata>, Arc<MemoryReservation>)>> {
    let fp = metadata_cache_fingerprint(&digest, length);
    let Some(cached) = storage.get_decoded::<ResidentKeyedMetadata>(meta_key, 0, fp, |cached| {
        cached.lease.admits(storage, meta_key) && cached.object_digest == digest && cached.length == length
            && cached.data_key == *data_key && cached.data_digest == data_digest
            && known_format.is_none_or(|format| format == cached.data_format)
    }) else {
        return Ok(None);
    };
    storage.record_decoded_hit();
    let charge = memory.reserve(cached.charge_bytes)?;
    Ok(Some((cached, charge)))
}

fn finish_cached_keyed_trie(
    mut file: PageReader, meta_key: ObjectKey, digest: [u8; 32],
    (cached, caller_charge): (Arc<ResidentKeyedMetadata>, Arc<MemoryReservation>), memory: &Arc<MemoryBudget>,
) -> Result<KeyedTrie> {
    let opened_point = cached.point.as_ref().map(|dir| OpenedPointDirectory {
        directory: Arc::clone(dir), reservation: Arc::clone(&caller_charge),
    });
    let metadata = OpenedTrieMetadata {
        key: meta_key.clone(), length: cached.length, file: Arc::clone(&cached.file),
        point: opened_point, _reservation: caller_charge,
    };
    file.known_format = Some(cached.data_format);
    file = file.with_metadata(&metadata, cached.data_format == rtdb_format_keys::DataFormat::ArrowIpc, memory)?;
    let membership = cached.point.as_ref().and_then(|point| MembershipReader::new(meta_key, cached.length, point, Some(digest)));
    Ok(KeyedTrie { membership, file, pages: Arc::clone(&cached.pages), _metadata: metadata, _shown: None })
}

async fn decode_and_cache_keyed_trie(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, trie: &CatalogTrie,
    meta_key: ObjectKey, digest: [u8; 32], length: u64, mut file: PageReader,
) -> Result<KeyedTrie> {
    let lease = read_keyed_metadata_lease(storage, &meta_key, length, memory).await?;
    let decoded_lease = lease.decoded_lease().cloned();
    let decode_budget = memory.scope();
    let (file_meta, point_dir, decoded) = decode_keyed_metadata_file(storage, &meta_key, trie, length, lease, &decode_budget)?;
    let decoded_bytes = decode_budget.used_bytes();
    let pages = extract_keyed_pages(&file_meta)?;
    let pages_bytes: usize = pages.iter().map(KeyedPage::memory_bytes).sum();
    let charge_bytes = reader_step::metadata_charge_bytes(decoded_bytes, usize::try_from(length).unwrap_or(usize::MAX), pages_bytes);
    let backing: Vec<_> = decoded.into_iter().flatten().collect();
    let caller_charge = memory.reserve_with_backing(charge_bytes - decoded_bytes, backing.into_iter())?;
    let data_format = match file.known_format { Some(f) => f, None => file.detect_format(memory).await? };
    file.known_format = Some(data_format);
    if let Some(decoded_lease) = decoded_lease {
        publish_keyed_metadata(storage, &meta_key, digest, length, data_format, &file, &file_meta, point_dir.as_ref(), &pages, charge_bytes, decoded_lease);
    }
    build_opened_keyed_trie(file, meta_key, length, digest, data_format, file_meta, point_dir, pages, caller_charge, memory)
}

async fn read_keyed_metadata_lease(
    storage: &BufferPool, meta_key: &ObjectKey, length: u64, memory: &Arc<MemoryBudget>,
) -> Result<CacheLease> {
    match storage.scan_known_range(meta_key, length, 0..length, memory).await {
        Ok(lease) => Ok(lease),
        Err(error) => {
            let anomaly: Anomaly = error.into();
            if anomaly.has_detail(public::KEY_LOST) {
                storage.budget().invalidate_decoded_unit(meta_key);
            }
            Err(metadata_told(storage.object_store(), meta_key, anomaly))
        }
    }
}

type DecodedKeyedMetadata = (Arc<MetadataFile>, Option<Arc<PointDirectory>>, [Option<Arc<MemoryReservation>>; 2]);

fn decode_keyed_metadata_file(
    storage: &BufferPool, meta_key: &ObjectKey, trie: &CatalogTrie, length: u64,
    lease: CacheLease, decode_budget: &Arc<MemoryBudget>,
) -> Result<DecodedKeyedMetadata> {
    let index = trie.run_index.as_ref();
    let mut cursor = Cursor::new(lease);
    let told = |error| metadata_told(storage.object_store(), meta_key, error);
    let (file_meta, point_dir, decoded) = if index.is_some() || MetadataFile::has_point_prefix(&mut cursor)? {
        let opened = MetadataFile::read_with_directory_cache(cursor, index.zip(Some(length)), decode_budget, |_| None).map_err(told)?;
        let (point, point_charge) = opened.point.map(|point| (point.directory, point.reservation)).unzip();
        (Arc::new(opened.file), point, [Some(opened.reservation), point_charge])
    } else {
        let layout = inspect_file_reserved(&mut cursor, |bytes| decode_budget.reserve(bytes)).map_err(told)?;
        let reservation = decode_budget.reserve(layout.full_allocation_bound()?)?;
        let arrow_file = rtdb_format::ipc::ArrowFile::from_inspected_reader(cursor, None, layout).map_err(told)?;
        (Arc::new(MetadataFile::read_file(arrow_file).map_err(told)?), None, [Some(reservation), None])
    };
    require_every_row(&file_meta, Some(trie)).map_err(told)?;
    Ok((file_meta, point_dir, decoded))
}

#[allow(clippy::too_many_arguments)]
fn publish_keyed_metadata(
    storage: &BufferPool, meta_key: &ObjectKey, digest: [u8; 32], length: u64,
    data_format: rtdb_format_keys::DataFormat, file: &PageReader, file_meta: &Arc<MetadataFile>,
    point_dir: Option<&Arc<PointDirectory>>, pages: &Arc<[KeyedPage]>, charge_bytes: usize,
    decoded_lease: rtdb_unit_store::cache::DecodedLease,
) {
    let cache_limit = storage.budget().decoded_cache().max_bytes();
    let cache_bytes = reader_step::metadata_charge_bytes(charge_bytes, 1, std::mem::size_of::<ResidentKeyedMetadata>());
    if cache_bytes > cache_limit { return; }
    let fp = metadata_cache_fingerprint(&digest, length);
    decoded_lease.publish(storage, meta_key, || {
        let resident = Arc::new(ResidentKeyedMetadata {
            data_format, data_key: file.key.clone(), data_digest: file.published_digest(),
            file: Arc::clone(file_meta), point: point_dir.map(Arc::clone), pages: Arc::clone(pages),
            length, lease: decoded_lease.clone(), object_digest: digest, charge_bytes,
        });
        storage.insert_decoded(meta_key.clone(), 0, fp, resident, cache_bytes);
    });
}

#[allow(clippy::too_many_arguments)]
fn build_opened_keyed_trie(
    mut file: PageReader, meta_key: ObjectKey, length: u64, digest: [u8; 32],
    data_format: rtdb_format_keys::DataFormat, file_meta: Arc<MetadataFile>, point_dir: Option<Arc<PointDirectory>>,
    pages: Arc<[KeyedPage]>, caller_charge: Arc<MemoryReservation>, memory: &Arc<MemoryBudget>,
) -> Result<KeyedTrie> {
    let opened_point = point_dir.as_ref().map(|dir| OpenedPointDirectory {
        directory: Arc::clone(dir), reservation: Arc::clone(&caller_charge),
    });
    let metadata = OpenedTrieMetadata {
        key: meta_key.clone(), length, file: file_meta, point: opened_point, _reservation: caller_charge,
    };
    file = file.with_metadata(&metadata, data_format == rtdb_format_keys::DataFormat::ArrowIpc, memory)?;
    let membership = point_dir.as_ref().and_then(|point| MembershipReader::new(meta_key, length, point, Some(digest)));
    Ok(KeyedTrie { membership, file, pages, _metadata: metadata, _shown: None })
}

async fn open_uncached_keyed_trie(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, trie: &CatalogTrie,
    meta_key: ObjectKey, meta_digest: Option<[u8; 32]>, mut file: PageReader,
) -> Result<KeyedTrie> {
    let metadata = read_metadata(storage, meta_key.clone(), Some(trie), memory).await?;
    let pages = extract_keyed_pages(&metadata.file)?;
    let required = reader_step::requires_page_directory(trie.metadata_file_size.is_some(), file.is_parquet_data(memory).await?);
    file = file.with_metadata(&metadata, required, memory)?;
    let membership = metadata.point.as_ref()
        .and_then(|point| MembershipReader::new(meta_key, metadata.length, &point.directory, meta_digest));
    Ok(KeyedTrie { membership, file, pages, _metadata: metadata, _shown: None })
}

/// The bytes of `page` as its decoder takes them. [`PageDecoder::page_bound`] covers a copy.
pub fn page_buffer(decoder: &PageDecoder, page: usize, bytes: CacheLease) -> Result<Buffer> {
    // A cached page must release the rest of a whole object when the query is done reading it.
    if bytes.is_partial_allocation() { decoder.own_page(page, bytes.as_slice()) }
    else { Ok(Buffer::from(Bytes::from_owner(bytes))) }
}

pub struct CachedLayout {
    pub decoder: Arc<PageDecoder>,
    pub file_size: u64,
    builder_bound: OnceLock<Option<usize>>,
    _reservation: Arc<MemoryReservation>,
    _dictionaries: Vec<Arc<MemoryReservation>>,
    pub directory: Option<Arc<PageDirectory>>,
}

impl CachedLayout {
    #[cfg(any(test, feature = "test-support"))]
    pub fn cached_builder_bound(&self) -> Option<Option<usize>> { self.builder_bound.get().copied() }

    fn verify_page(&self, page: usize, bytes: &CacheLease) -> Result<()> {
        if let Some(directory) = &self.directory { directory.verify(page, bytes.as_slice())?; }
        Ok(())
    }

    pub fn page_decode_bound(&self, page: usize, wire: &CacheLease, include_builder_bound: bool) -> Result<usize> {
        let bound = self.decoder.page_bound(page, wire.as_slice())?;
        self.with_builder_bound(bound, include_builder_bound)
    }

    fn with_builder_bound(&self, bound: usize, include_builder_bound: bool) -> Result<usize> {
        // Arrow-only visitors can project a file whose full schema has no SQL builder layout.
        if !include_builder_bound {
            return Ok(bound);
        }
        match self.builder_bound.get_or_init(|| self.add_builder_bound(0).ok()) {
            Some(builder) => bound.checked_add(*builder)
                .ok_or_else(|| invalid(crate::errors::PAGE_SIZE, "Arrow schema allocation bound overflow")),
            // Preserve field error order relative to overflow for this page's starting bound.
            None => self.add_builder_bound(bound),
        }
    }

    #[doc(hidden)]
    pub fn add_builder_bound(&self, bound: usize) -> Result<usize> {
        self.decoder.schema().fields().iter().try_fold(bound, |bound, field| {
            let schema_bytes = ByteSum::of(from_field(field)?.retained_bytes()?).times(4).plus(4096);
            schema_bytes.plus(bound).get()
                .ok_or_else(|| invalid(crate::errors::PAGE_SIZE, "Arrow schema allocation bound overflow"))
        })
    }
}

#[cfg(test)]
pub(in crate::persisted) mod zone_map_tests {
    use super::*;

    #[test]
    fn page_charges_preserve_minimums_and_saturate_at_the_machine_limit() {
        use reader_step::{count_page, decoded_charge, membership_bytes, prefetch_room, wire_estimate};
        assert_eq!(wire_estimate(None), 65536);
        assert_eq!(wire_estimate(Some((9, 8))), 1);
        assert_eq!(wire_estimate(Some((8, 8))), 1);
        assert_eq!(wire_estimate(Some((8, 31))), 23);
        assert_eq!(prefetch_room(21, 12), 9);
        assert_eq!(prefetch_room(21, 22), 0);
        assert_eq!(decoded_charge(0, 5, 6), 12);
        assert_eq!(decoded_charge(usize::MAX - 2, 1, 2), usize::MAX);
        assert_eq!(membership_bytes(3), 48);
        assert_eq!(membership_bytes(usize::MAX), usize::MAX);
        assert_eq!(count_page(u64::MAX), u64::MAX);
    }

    #[test]
    fn membership_reuse_requires_the_lease_object_and_both_endpoints() {
        use reader_step::{complete_membership, membership_hit};
        let extent = (3, 19);
        assert!(membership_hit(true, true, extent, extent));
        assert!(!membership_hit(false, true, extent, extent));
        assert!(!membership_hit(true, false, extent, extent));
        assert!(!membership_hit(true, true, extent, (2, 19)));
        assert!(!membership_hit(true, true, extent, (3, 20)));
        assert!(complete_membership(0));
        assert!(!complete_membership(1));
    }

    #[test]
    fn feed_pruning_needs_a_bounded_request_and_evidence_from_every_leaf() {
        use reader_step::{feed_scratch, include_leaf, keep_feed_page, skip_feed_keys};
        let ends: &[(&[u8], &[u8])] = &[(b"", b"m"), (b"x", b""), (b"", b"")];
        assert!(skip_feed_keys(0, &[]));
        assert!(!skip_feed_keys(1, &[]));
        assert!(!skip_feed_keys(1, &ends[..2]));
        assert!(skip_feed_keys(1, ends));
        assert!(keep_feed_page(None));
        assert!(!keep_feed_page(Some(include_leaf(false, false))));
        assert!(keep_feed_page(Some(include_leaf(include_leaf(false, true), false))));
        assert_eq!(feed_scratch(2), 192);
        assert_eq!(feed_scratch(usize::MAX), usize::MAX);
    }

    #[test]
    fn a_merge_may_leave_out_a_row_behind_a_newer_one_of_its_time() {
        use rtdb_storage_encoding::time::EventHeader;
        use rtdb_value::time::Interval;
        let row = |id: u8, at: i64, op: EventOp| EventHeader {
            position: None, commit_position: 0, iid: Iid([id; 16]), system_from: Timestamp(at), valid_time: Interval::ALL, op,
        };
        let mut newer = NewerOfRow::default();
        let taken = [
            row(1, 30, EventOp::Put), row(1, 30, EventOp::Put), row(1, 20, EventOp::Put),
            row(2, 20, EventOp::Erase), row(2, 10, EventOp::Put), row(2, 5, EventOp::Put), row(3, 10, EventOp::Put),
        ].iter().map(|row| newer.may_take(row)).collect::<Vec<_>>();
        assert_eq!(taken, [false, true, false, false, true, true, false]);
    }

    #[tokio::test]
    async fn zone_map_pruning_skips_unreadable_and_out_of_window_pages_with_zero_decodes() {
        use rtdb_catalog::{proto::publication, sealed_under};
        use rtdb_format::{batch::build_event_batch, event::{StoredEvent, StoredOperation}, ipc::pages::ARROW_FILE, metadata::MetadataBuilder, zone_map::{ClosedUnitsFilter, ValidTimeRange, ZoneMapFilter, derive_zone_map_salt}};
        use rtdb_format_keys::table_keys::TrieKey;
        use rtdb_ipc::write_file;
        use rtdb_storage_encoding::zone_label::{label_bit, label_mask};
        use rtdb_unit_contract::unit_name::UnitName;
        use rtdb_storage_encoding::{id::StatsSeed, object::PhysicalObjectName, key_id::KeyId};
        use {rtdb_storage_encoding::{ordered::StructFields, value::Value}, rtdb_value::time::Interval};

        let store_backend = rtdb_unit_store::memory::writer();
        let storage = Arc::new(BufferPool::new(store_backend, 8 << 20, rtdb_effects::system::monotonic()));
        let memory = MemoryBudget::new(16 << 20);
        let cancel = tokio_util::sync::CancellationToken::new();
        let slug = TableSlug::for_oid(1);

        let make_ev = |id: u8, valid: (i64, i64), label: &[u8], unit: &[u8]| StoredEvent {
            position: None,
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: Iid([id; 16]),
            system_from: Timestamp(10),
            valid_time: Interval::new(Timestamp(valid.0), Timestamp(valid.1)).unwrap(),
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::Binary(vec![id])),
                ("label".into(), Value::Binary(label.to_vec())),
                ("_units".into(), Value::List(vec![Value::Binary(unit.to_vec())].into())),
            ])),
            recency: None,
        };
        let fields = StructFields::from([
            ("_id".into(), Value::Binary(Vec::new()).logical_type()),
            ("label".into(), Value::Binary(Vec::new()).logical_type()),
            ("_units".into(), Value::list(vec![Value::Binary(vec![1])]).logical_type()),
        ]);

        // 4 distinct pages with distinct IID buckets, labels, valid-time windows, and erasure units.
        let page_events = [
            vec![make_ev(0x10, (100, 200), b"tenant-a", b"unit-a")],
            vec![make_ev(0x50, (300, 400), b"tenant-b", b"unit-b")],
            vec![make_ev(0x90, (500, 600), b"tenant-c", b"unit-c")],
            vec![make_ev(0xD0, (700, 800), b"tenant-d", b"unit-d")],
        ];
        let batches: Vec<_> = page_events
            .iter()
            .map(|evs| build_event_batch(evs, Some(fields.clone()), None).unwrap())
            .collect();
        let data_bytes = write_file(&batches[0].schema(), &batches, &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();

        let unit_salt = [0x5A; 32];
        let zm_salt = derive_zone_map_salt(&unit_salt);

        let build_trie = |seq_base: u64, with_zone_maps: bool| {
            let storage = Arc::clone(&storage);
            let memory = Arc::clone(&memory);
            let data_bytes = data_bytes.clone();
            let batches = batches.clone();
            async move {
                let mut meta_builder = MetadataBuilder::new(false, false, StatsSeed::from_subkey(&[0u8; 32]));
                let leaves: Vec<usize> = batches.iter().map(|b| meta_builder.write_leaf(b).unwrap()).collect();
                meta_builder.write_iid_branch([Some(leaves[0]), Some(leaves[1]), Some(leaves[2]), Some(leaves[3])]).unwrap();
                let (metadata, _stats) = meta_builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
                let dir = if with_zone_maps {
                    PageDirectory::capture_bytes_with_zone_maps(&data_bytes, &unit_salt, Some("label"), &memory).unwrap()
                } else {
                    PageDirectory::capture_bytes(&data_bytes, &memory).unwrap()
                };
                let meta_bytes = metadata.with_page_directory(&dir).unwrap().write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();

                let producer: PhysicalObjectName = "~objects/00000000000040008000000000000001/00".parse().unwrap();
                let data_name = PhysicalObjectName { sequence: seq_base, ..producer };
                let meta_name = PhysicalObjectName { sequence: seq_base + 1, ..producer };
                let data_unit = UnitName::new(ObjectKey::new(data_name.to_string()).unwrap()).unwrap();
                let meta_unit = UnitName::new(ObjectKey::new(meta_name.to_string()).unwrap()).unwrap();
                let stored_data = storage.object_store().put_unit(&data_unit, &ARROW_FILE, data_bytes.into()).await.unwrap();
                let stored_meta = storage.object_store().put_unit(&meta_unit, &ARROW_FILE, meta_bytes.into()).await.unwrap();

                let desc = publication::File {
                    data: Some(publication::PhysicalObject {
                        name: Some(data_name.history_name().into()),
                        sha256: Some(stored_data.sha256.to_vec()),
                        length: Some(stored_data.length),
                        version: None,
                        sealed: sealed_under(stored_data.sealed.map(|s| (s.seal, s.pages))),
                    }),
                    metadata: Some(publication::PhysicalObject {
                        name: Some(meta_name.history_name().into()),
                        sha256: Some(stored_meta.sha256.to_vec()),
                        length: Some(stored_meta.length),
                        version: None,
                        sealed: sealed_under(stored_meta.sealed.map(|s| (s.seal, s.pages))),
                    }),
                    trie_key: Some(TrieKey::l0(rtdb_storage_encoding::coord::Version(1)).unwrap().to_string()),
                    ..Default::default()
                };
                CatalogTrie::published(&desc).unwrap()
            }
        };

        let trie_v3 = build_trie(10, true).await;
        let trie_v1 = build_trie(20, false).await;

        // 1. Unreadable scope (zero intersection) skips all 4 pages with 0 decodes!
        let mut stats = ZoneMapPruningStats::default();
        let mut seen = Vec::new();
        trie_events_in_with_zone_map(
            &storage, &memory, &cancel, &slug, &trie_v3,
            super::super::read_set::EventSelection::Span(Iid::MIN, Iid::MAX),
            None,
            &ZoneMapFilter::unrestricted().with_scope_mask(0),
            Some(&mut stats),
            |ev| { seen.push(ev.iid); Ok(()) },
        ).await.unwrap();
        assert!(seen.is_empty());
        assert_eq!(stats.pages_considered, 4);
        assert_eq!(stats.pages_skipped, 4);
        assert_eq!(stats.pages_skipped_label, 4);
        assert_eq!(stats.pages_decoded, 0);

        // 2. Single-label scope hits only matching page(s) and decodes zero unrelated pages.
        let mut stats = ZoneMapPruningStats::default();
        let mut seen = Vec::new();
        let scope_b = label_bit(&zm_salt, b"tenant-b");
        trie_events_in_with_zone_map(
            &storage, &memory, &cancel, &slug, &trie_v3,
            super::super::read_set::EventSelection::Span(Iid::MIN, Iid::MAX),
            None,
            &ZoneMapFilter::unrestricted().with_scope_mask(scope_b),
            Some(&mut stats),
            |ev| { seen.push(ev.iid); Ok(()) },
        ).await.unwrap();
        assert!(seen.contains(&Iid([0x50; 16])));
        assert_eq!(stats.pages_considered, 4);
        assert_eq!(stats.pages_skipped + stats.pages_decoded, 4);
        assert!(stats.pages_skipped_label >= 2);

        // 3. Valid-time window skips 3 out-of-window pages with exact 1 decode.
        let mut stats = ZoneMapPruningStats::default();
        let mut seen = Vec::new();
        trie_events_in_with_zone_map(
            &storage, &memory, &cancel, &slug, &trie_v3,
            super::super::read_set::EventSelection::Span(Iid::MIN, Iid::MAX),
            None,
            &ZoneMapFilter::unrestricted().with_valid_range(ValidTimeRange::half_open(520, 580).unwrap()),
            Some(&mut stats),
            |ev| { seen.push(ev.iid); Ok(()) },
        ).await.unwrap();
        assert_eq!(seen, vec![Iid([0x90; 16])]);
        assert_eq!(stats.pages_skipped_valid_time, 3);
        assert_eq!(stats.pages_decoded, 1);

        // 4. Closed erasure units skip 2 erased pages before decoding.
        let closed = [KeyId::of(b"unit-a").0, KeyId::of(b"unit-d").0];
        let mut stats = ZoneMapPruningStats::default();
        let mut seen = Vec::new();
        trie_events_in_with_zone_map(
            &storage, &memory, &cancel, &slug, &trie_v3,
            super::super::read_set::EventSelection::Span(Iid::MIN, Iid::MAX),
            None,
            &ZoneMapFilter::unrestricted().with_closed_units(ClosedUnitsFilter::empty().with_digests(&closed)),
            Some(&mut stats),
            |ev| { seen.push(ev.iid); Ok(()) },
        ).await.unwrap();
        assert_eq!(seen, vec![Iid([0x50; 16]), Iid([0x90; 16])]);
        assert_eq!(stats.pages_skipped_erased, 2);
        assert_eq!(stats.pages_decoded, 2);

        // 5. Legacy RTDBDIR1 trie without zone maps conservatively scans all 4 pages (zero false negatives).
        let mut stats = ZoneMapPruningStats::default();
        let mut seen = Vec::new();
        trie_events_in_with_zone_map(
            &storage, &memory, &cancel, &slug, &trie_v1,
            super::super::read_set::EventSelection::Span(Iid::MIN, Iid::MAX),
            None,
            &ZoneMapFilter::unrestricted().with_scope_mask(0).with_valid_range(ValidTimeRange::half_open(0, 1).unwrap()),
            Some(&mut stats),
            |ev| { seen.push(ev.iid); Ok(()) },
        ).await.unwrap();
        assert_eq!(seen.len(), 4);
        assert_eq!(stats.pages_skipped, 0);
        assert_eq!(stats.pages_decoded, 4);

        // 5b. KeyedTrie also prunes out-of-window pages via O(1) zone maps before decode.
        let mut keyed = KeyedTrie::open(&storage, &memory, &slug, &trie_v3).await.unwrap();
        let window_p2 = ZoneMapFilter::unrestricted().with_valid_range(ValidTimeRange::half_open(520, 580).unwrap());
        assert_eq!(keyed.evaluate_zone_map(0, &window_p2), ZoneMapDecision::SkipValidTime);
        let mut keyed_stats = ZoneMapPruningStats::default();
        let pruned_count = keyed.prune_by_zone_map(&window_p2, Some(&mut keyed_stats));
        assert_eq!(pruned_count, 3);
        assert_eq!(keyed.pages.len(), 1);
        assert_eq!(keyed.pages[0].page, 2);
        assert_eq!(keyed_stats.pages_skipped_valid_time, 3);

        // 6. Randomized zero-false-negative sweep over 60 queries against full scan.
        let all_labels: [&[u8]; 4] = [b"tenant-a", b"tenant-b", b"tenant-c", b"tenant-d"];
        let all_units: [[u8; 32]; 4] = [
            KeyId::of(b"unit-a").0,
            KeyId::of(b"unit-b").0,
            KeyId::of(b"unit-c").0,
            KeyId::of(b"unit-d").0,
        ];
        let mut seed: u64 = 0x1234_5678_9ABC_DEF0;
        let mut next = || {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            seed
        };
        let mut total_skipped = 0u64;
        for _ in 0..60 {
            let q_lo = (next() % 900) as i64;
            let q_hi = q_lo + (next() % 300) as i64 + 1;
            let q_range = ValidTimeRange::half_open(q_lo, q_hi).unwrap();
            let chosen_mask_bits = next() % 16;
            let chosen_labels: Vec<&[u8]> = (0..4)
                .filter(|&i| (chosen_mask_bits >> i) & 1 != 0)
                .map(|i| all_labels[i])
                .collect();
            let c_mask = label_mask(&zm_salt, chosen_labels.iter().copied());
            let closed_bits = next() % 16;
            let closed_u: Vec<[u8; 32]> = (0..4)
                .filter(|&i| (closed_bits >> i) & 1 != 0)
                .map(|i| all_units[i])
                .collect();

            let filter = ZoneMapFilter::unrestricted()
                .with_scope_mask(c_mask)
                .with_valid_range(q_range)
                .with_closed_units(ClosedUnitsFilter::empty().with_digests(&closed_u));

            let mut stats = ZoneMapPruningStats::default();
            let mut pruned_iids = BTreeSet::new();
            trie_events_in_with_zone_map(
                &storage, &memory, &cancel, &slug, &trie_v3,
                super::super::read_set::EventSelection::Span(Iid::MIN, Iid::MAX),
                None,
                &filter,
                Some(&mut stats),
                |ev| { pruned_iids.insert(ev.iid); Ok(()) },
            ).await.unwrap();
            total_skipped += stats.pages_skipped;

            // Every ground-truth matching row MUST appear in `pruned_iids`.
            for (idx, evs) in page_events.iter().enumerate() {
                let ev = &evs[0];
                let valid_ok = (q_range.from < ev.valid_time.upper().0 && ev.valid_time.lower().0 < q_range.to);
                let label_ok = chosen_labels.contains(&all_labels[idx]);
                let unit_open = !closed_u.contains(&all_units[idx]);
                if valid_ok && label_ok && unit_open {
                    assert!(pruned_iids.contains(&ev.iid), "FALSE NEGATIVE for page {idx}");
                }
            }
        }
        assert!(total_skipped > 0);
    }

    pub(in crate::persisted) struct DelayedCountingBlobStore {
        pub(in crate::persisted) inner: Arc<dyn rtdb_blob::BlobStore>,
        pub(in crate::persisted) data_key: ObjectKey,
        pub(in crate::persisted) delay: std::time::Duration,
        pub(in crate::persisted) data_reads: Arc<std::sync::atomic::AtomicU64>,
        pub(in crate::persisted) in_flight: Arc<std::sync::atomic::AtomicUsize>,
        pub(in crate::persisted) max_in_flight: Arc<std::sync::atomic::AtomicUsize>,
        pub(in crate::persisted) read_ranges: Arc<parking_lot::Mutex<Vec<std::ops::Range<u64>>>>,
    }

    #[async_trait::async_trait]
    impl rtdb_blob::BlobStore for DelayedCountingBlobStore {
        fn namespace(&self) -> &rtdb_blob::NamespaceId {
            self.inner.namespace()
        }

        async fn create(&self, key: &ObjectKey, bytes: Bytes) -> rtdb_unit_contract::error::Result<rtdb_blob::object::CreateOutcome> {
            self.inner.create(key, bytes).await
        }

        async fn replace(
            &self,
            key: &ObjectKey,
            tag: &rtdb_blob::Tag,
            bytes: Bytes,
        ) -> rtdb_unit_contract::error::Result<rtdb_blob::object::ReplaceOutcome> {
            self.inner.replace(key, tag, bytes).await
        }

        async fn delete_tagged(&self, key: &ObjectKey, tag: &rtdb_blob::Tag) -> rtdb_unit_contract::error::Result<rtdb_blob::DeleteOutcome> {
            self.inner.delete_tagged(key, tag).await
        }

        async fn read(
            &self,
            key: &ObjectKey,
            range: Option<std::ops::Range<u64>>,
            ctx: &rtdb_blob::io_region::ReadContext,
        ) -> rtdb_unit_contract::error::Result<Bytes> {
            if key.as_str().ends_with(self.data_key.as_str()) {
                if let Some(ref r) = range {
                    self.read_ranges.lock().push(r.clone());
                }
                self.data_reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let active = self.in_flight.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                self.max_in_flight.fetch_max(active, std::sync::atomic::Ordering::SeqCst);
                struct InFlightGuard(Arc<std::sync::atomic::AtomicUsize>);
                impl Drop for InFlightGuard {
                    fn drop(&mut self) {
                        self.0.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
                    }
                }
                let _guard = InFlightGuard(Arc::clone(&self.in_flight));
                if !self.delay.is_zero() {
                    rtdb_effects::system::monotonic().sleep(self.delay).await;
                }
                return self.inner.read(key, range, ctx).await;
            }
            self.inner.read(key, range, ctx).await
        }

        async fn head(
            &self,
            key: &ObjectKey,
            ctx: &rtdb_blob::io_region::ReadContext,
        ) -> rtdb_unit_contract::error::Result<rtdb_blob::object::BlobMeta> {
            self.inner.head(key, ctx).await
        }

        async fn get_tagged(
            &self,
            key: &ObjectKey,
            ctx: &rtdb_blob::io_region::ReadContext,
        ) -> rtdb_unit_contract::error::Result<Option<(Bytes, rtdb_blob::Tag)>> {
            self.inner.get_tagged(key, ctx).await
        }

        async fn list_page(
            &self,
            prefix: Option<&ObjectKey>,
            continuation: Option<&rtdb_blob::object::ListContinuation>,
            limit: usize,
            ctx: &rtdb_blob::io_region::ReadContext,
        ) -> rtdb_unit_contract::error::Result<rtdb_blob::object::ListPage> {
            self.inner.list_page(prefix, continuation, limit, ctx).await
        }

        async fn stage(
            &self,
            key: &ObjectKey,
            payload: rtdb_blob::object::StagePayload,
        ) -> rtdb_unit_contract::error::Result<rtdb_blob::object::UploadToken> {
            self.inner.stage(key, payload).await
        }

        async fn complete(
            &self,
            token: &rtdb_blob::object::UploadToken,
        ) -> rtdb_unit_contract::error::Result<rtdb_blob::object::CreateOutcome> {
            self.inner.complete(token).await
        }

        async fn abort(&self, token: &rtdb_blob::object::UploadToken) -> rtdb_unit_contract::error::Result<rtdb_blob::AbortOutcome> {
            self.inner.abort(token).await
        }

        async fn completed(
            &self,
            token: &rtdb_blob::object::UploadToken,
        ) -> rtdb_unit_contract::error::Result<Option<rtdb_blob::object::BlobMeta>> {
            self.inner.completed(token).await
        }
        fn certifies_tagged_absence(&self) -> bool { true }
    }

    #[tokio::test]
    async fn cancellation_releases_a_blocked_lookahead_without_a_storage_reply() {
        let cancel = tokio_util::sync::CancellationToken::new();
        let memory = MemoryBudget::new(64);
        let held = memory.reserve(64).unwrap();
        let mut pending = FuturesOrdered::new();
        pending.push_back(async move {
            let _held = held;
            futures::future::pending::<()>().await
        });
        {
            let next = next_prefetched(&cancel, &mut pending);
            futures::pin_mut!(next);
            assert!(futures::poll!(&mut next).is_pending());
            cancel.cancel();
            assert!(matches!(futures::poll!(&mut next), std::task::Poll::Ready(Err(_))));
        }
        drop(pending);
        assert_eq!(memory.used_bytes(), 0);
    }

    /// A file of one page, written as `data_bytes`, with its metadata.
    async fn published_page(
        units: &rtdb_unit_store::memory::MemoryUnits, batch: &arrow_array::RecordBatch, data_bytes: Vec<u8>, memory: &Arc<MemoryBudget>,
    ) -> (CatalogTrie, rtdb_unit_store::StoredUnit) {
        use rtdb_catalog::{proto::publication, sealed_under};
        use rtdb_format::{ipc::pages::ARROW_FILE, metadata::MetadataBuilder, page_directory::PageDirectory};
        use rtdb_format_keys::table_keys::TrieKey;
        use rtdb_unit_contract::unit_name::UnitName;
        use rtdb_storage_encoding::{id::StatsSeed, object::PhysicalObjectName};

        let mut meta_builder = MetadataBuilder::new(false, false, StatsSeed::from_subkey(&[0u8; 32]));
        let leaf = meta_builder.write_leaf(batch).unwrap();
        meta_builder.write_iid_branch([Some(leaf), None, None, None]).unwrap();
        let (metadata, _) = meta_builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
        let dir = PageDirectory::capture_bytes_with_zone_maps(&data_bytes, &[0x33; 32], None, memory).unwrap();
        let meta_bytes = metadata.with_page_directory(&dir).unwrap().write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        drop(dir);

        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000003/00".parse().unwrap();
        let data_name = PhysicalObjectName { sequence: 1, ..producer };
        let meta_name = PhysicalObjectName { sequence: 2, ..producer };
        let data_key = ObjectKey::new(data_name.to_string()).unwrap();
        let meta_key = ObjectKey::new(meta_name.to_string()).unwrap();
        let stored_data = units.writer().put_unit(&UnitName::new(data_key.clone()).unwrap(), &ARROW_FILE, data_bytes.into()).await.unwrap();
        let stored_meta = units.writer().put_unit(&UnitName::new(meta_key).unwrap(), &ARROW_FILE, meta_bytes.into()).await.unwrap();

        let trie = CatalogTrie::published(&publication::File {
            data: Some(publication::PhysicalObject {
                name: Some(data_name.history_name().into()),
                sha256: Some(stored_data.sha256.to_vec()),
                length: Some(stored_data.length),
                version: None,
                sealed: sealed_under(stored_data.sealed.map(|s| (s.seal, s.pages))),
            }),
            metadata: Some(publication::PhysicalObject {
                name: Some(meta_name.history_name().into()),
                sha256: Some(stored_meta.sha256.to_vec()),
                length: Some(stored_meta.length),
                version: None,
                sealed: sealed_under(stored_meta.sealed.map(|s| (s.seal, s.pages))),
            }),
            trie_key: Some(TrieKey::l0(rtdb_storage_encoding::coord::Version(1)).unwrap().to_string()),
            ..Default::default()
        }).unwrap();
        (trie, stored_data)
    }

    /// A sum with a null left its other operand in the file, as our writers did before they cleared their pages.
    #[tokio::test]
    async fn a_page_with_a_value_under_a_null_refuses_a_query_and_no_erase() {
        use rtdb_format::{batch::build_event_batch, event::{StoredEvent, StoredOperation}};
        use rtdb_ipc::write_file;
        use {rtdb_storage_encoding::{ordered::StructFields, value::Value}, rtdb_value::time::Interval};

        const NEXT: i64 = 0x1122_3344_5566_7788;
        let memory = MemoryBudget::new(16 << 20);
        let cancel = tokio_util::sync::CancellationToken::new();
        let slug = TableSlug::for_oid(7);
        let event = |id: u8, sum: Value| StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([id; 16]),
            system_from: Timestamp(10), valid_time: Interval::new(Timestamp(100), Timestamp(200)).unwrap(),
            operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::Binary(vec![id])), ("sum".into(), sum)])),
            recency: None,
        };
        let fields = StructFields::from([
            ("_id".into(), Value::Binary(Vec::new()).logical_type()),
            ("sum".into(), rtdb_storage_encoding::logical::LogicalType::Maybe(Box::new(Value::I64(0).logical_type()))),
        ]);
        let batch = build_event_batch(&[event(1, Value::Null), event(2, Value::I64(NEXT))], Some(fields), None).unwrap();
        let clear = write_file(&batch.schema(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        let slots = [0, NEXT].map(i64::to_le_bytes).concat();
        let slot = clear.windows(slots.len()).position(|window| window == slots).unwrap();
        for hidden in [0u8, 9] {
            let mut data = clear.clone();
            data[slot] = hidden;
            let units = rtdb_unit_store::memory::MemoryUnits::new();
            let (trie, _) = published_page(&units, &batch, data, &memory).await;
            let storage = Arc::new(BufferPool::new(Arc::new(units.reader(|inner| inner)), 16 << 20, rtdb_effects::system::monotonic()));
            let mut file = route_pages(&storage, &memory, || Ok(()), &slug, &trie, |_, _| true).await.unwrap().file;
            let refused = (hidden != 0).then(|| crate::errors::UNCLEARED_PAGE.code());
            for _ in 0..2 {
                let scanned = visit_full_trie_events(&storage, &memory, &cancel, &slug, &trie, |_| Ok(())).await;
                assert_eq!(scanned.err().map(|error| error.code), refused);
                let indexed = file.decode_scan_page(0, &memory, None, || vec!["_id".into(), "sum".into()]).await;
                assert_eq!(indexed.err().map(|error| error.code), refused);
                // The erase leaves the page in the cache, where the next query is refused as well.
                let erase = memory.overdraft();
                file.decode_opened_event_batch(0, &erase, DataProjection::Full, true).await.unwrap();
                file.decode_event_page_uncached(0, &memory, DataProjection::Full, true).await.unwrap();
            }
            file.decode_scan_page(0, &memory, None, || vec!["_id".into()]).await.unwrap();
        }
        assert_eq!(memory.used_bytes(), 0);
    }

    #[tokio::test]
    async fn repeated_scans_hit_decoded_cache_with_one_decode_and_purge_on_erasure() {
        use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

        use rtdb_format::{batch::build_event_batch, event::{StoredEvent, StoredOperation}};
        use rtdb_ipc::write_file;
        use rtdb_unit_store::memory::MemoryUnits;
        use {rtdb_storage_encoding::{ordered::StructFields, value::Value}, rtdb_value::time::Interval};

        let units = MemoryUnits::new();
        let memory = MemoryBudget::new(16 << 20);
        let cancel = tokio_util::sync::CancellationToken::new();
        let slug = TableSlug::for_oid(7);

        let fields = StructFields::from([
            ("_id".into(), Value::Binary(Vec::new()).logical_type()),
            ("payload".into(), Value::Binary(Vec::new()).logical_type()),
        ]);
        let ev = StoredEvent {
            position: None,
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: Iid([0x22; 16]),
            system_from: Timestamp(10),
            valid_time: Interval::new(Timestamp(100), Timestamp(200)).unwrap(),
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::Binary(b"hot-key".to_vec())),
                ("payload".into(), Value::Binary(vec![0xAB; 512])),
            ])),
            recency: None,
        };
        let batch = build_event_batch(&[ev], Some(fields), None).unwrap();
        let data_bytes = write_file(&batch.schema(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();

        let (trie, stored_data) = published_page(&units, &batch, data_bytes, &memory).await;
        let data_key = trie.data_key();

        let data_reads = Arc::new(AtomicU64::new(0));
        let reader_store = Arc::new(units.reader(|inner| {
            Arc::new(DelayedCountingBlobStore {
                inner,
                data_key: data_key.clone(),
                delay: std::time::Duration::ZERO,
                data_reads: Arc::clone(&data_reads),
                in_flight: Arc::new(AtomicUsize::new(0)),
                max_in_flight: Arc::new(AtomicUsize::new(0)),
                read_ranges: Arc::new(parking_lot::Mutex::new(Vec::new())),
            })
        }));
        let storage = Arc::new(BufferPool::new(reader_store, 16 << 20, rtdb_effects::system::monotonic()));

        // 5 identical full scans over the hot persisted page must perform exactly 1 decode and 0 extra blob reads on scans 2..=5!
        let mut reads_after_first = 0u64;
        for scan_idx in 0..5 {
            let mut seen = Vec::new();
            trie_events_in(
                &storage, &memory, &cancel, &slug, &trie,
                super::super::read_set::EventSelection::Span(Iid::MIN, Iid::MAX),
                None,
                |event| { seen.push(event); Ok(()) },
            ).await.unwrap();
            assert_eq!(seen.len(), 1);
            let StoredOperation::Put(cells) = &seen[0].operation else { panic!("expected put") };
            assert!(cells.contains_key("payload"));
            if scan_idx == 0 {
                reads_after_first = data_reads.load(Ordering::SeqCst);
                assert!(reads_after_first > 0, "cold scan 1 must read from object storage");
            }
        }
        assert_eq!(PageReader::page_decodes(&storage), 1, "5 identical scans must decode only once");
        assert_eq!(data_reads.load(Ordering::SeqCst), reads_after_first, "scans 2..=5 must not hit object storage");
        let stats = storage.budget().decoded_cache_stats();
        assert_eq!(stats.misses, 1);
        assert_eq!(stats.hits, 4);
        assert!(stats.resident_bytes > 0);
        assert_eq!(memory.used_bytes(), 0, "query memory must be completely released after scans");

        {
            let mut file = route_pages(&storage, &memory, || Ok(()), &slug, &trie, |_, _| true).await.unwrap().file;
            let reads = data_reads.load(Ordering::SeqCst);
            file.admit_event_batch(0, &memory, DataProjection::Full, true).await.unwrap();
            assert_eq!(reads, data_reads.load(Ordering::SeqCst));
            let tiny = MemoryBudget::new(1);
            assert!(file.decode_opened_event_batch(0, &tiny, DataProjection::Full, true).await.is_err());
            assert_eq!(tiny.used_bytes(), 0);
            let erase = MemoryBudget::new(0).overdraft();
            let held = erase.reserve(rtdb_budget::memory::ERASE_READ_BYTES).unwrap();
            let (_, large) = file.decode_opened_event_batch(0, &erase, DataProjection::Full, true).await.unwrap();
            assert!(large.bytes() > 0 && erase.used_bytes() == held.bytes(), "an erase that holds all it may still goes through a page");
            drop((held, large));
            let (_, base) = file.decode_opened_event_batch(0, &memory, DataProjection::Full, false).await.unwrap();
            let (_, built) = file.decode_opened_event_batch(0, &memory, DataProjection::Full, true).await.unwrap();
            assert!(built.bytes() > base.bytes() && base.bytes() > 0);
            file.decode_scan_page(0, &memory, None, || vec!["_id".into(), "payload".into()]).await.unwrap();
            assert_eq!(PageReader::page_decodes(&storage), 1);

            // A pool for another store cannot borrow a page through a shared budget,
            // even with the same published descriptor and already-opened directory.
            let other = Arc::new(BufferPool::with_budget(
                rtdb_unit_store::memory::writer(), Arc::clone(storage.budget()),
            ));
            file.storage = other;
            assert!(file.decode_opened_event_batch(0, &memory, DataProjection::Full, true).await.is_err());
        }
        assert_eq!(memory.used_bytes(), 0);

        // A projected scan on the same page must not collide with the full decoded entry.
        let id_only = ["_id".to_owned()];
        for _ in 0..3 {
            let mut seen = Vec::new();
            trie_events_in(
                &storage, &memory, &cancel, &slug, &trie,
                super::super::read_set::EventSelection::Span(Iid::MIN, Iid::MAX),
                Some(&id_only),
                |event| { seen.push(event); Ok(()) },
            ).await.unwrap();
            assert_eq!(seen.len(), 1);
            let StoredOperation::Put(cells) = &seen[0].operation else { panic!("expected put") };
            assert!(cells.contains_key("_id"));
            assert!(!cells.contains_key("payload"), "projected scan must not collide with full cache entry");
        }
        assert_eq!(PageReader::page_decodes(&storage), 2);
        assert_eq!(storage.budget().decoded_cache_stats().entry_count, 2);

        // Cryptographic erasure invalidation immediately purges BOTH full and projected cached entries and releases MemoryBudget.
        let purged = PageReader::invalidate_decoded_unit(&storage, &trie.data_key());
        assert_eq!(purged, 2);
        let after_erase = storage.budget().decoded_cache_stats();
        assert_eq!(after_erase.resident_bytes, 0);
        assert_eq!(after_erase.entry_count, 0);
        assert_eq!(after_erase.erasure_invalidations, 2);
        assert_eq!(storage.retained_bytes(), 0);

        // A subsequent scan must miss and re-decode because no erased rows survive in the hot cache.
        trie_events_in(
            &storage, &memory, &cancel, &slug, &trie,
            super::super::read_set::EventSelection::Span(Iid::MIN, Iid::MAX),
            None,
            |_| Ok(()),
        ).await.unwrap();
        assert_eq!(PageReader::page_decodes(&storage), 3);

        let file = route_pages(&storage, &memory, || Ok(()), &slug, &trie, |_, _| true).await.unwrap().file;
        let wire = file.read_page(0, &memory).await.unwrap();
        let late = wire.decoded_lease().unwrap();
        units.writer().puncture_object(&data_key, stored_data.sealed.unwrap().seal).await.unwrap();
        assert_eq!(storage.budget().decoded_cache_stats().entry_count, 0);
        late.publish(&storage, &data_key, || panic!("a revoked lease admitted a late fill"));
        assert!(file.decode_opened_event_batch(0, &memory, DataProjection::Full, true).await.is_err());
    }

    #[tokio::test]
    async fn bounded_async_prefetch_accelerates_cold_multi_page_scans_and_respects_zone_maps_limit_and_backpressure() {
        use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
        use std::time::{Duration, Instant};

        use rtdb_catalog::{proto::publication, sealed_under};
        use rtdb_format::{batch::build_event_batch, event::{StoredEvent, StoredOperation}, ipc::pages::ARROW_FILE, metadata::MetadataBuilder, page_directory::PageDirectory, zone_map::{ValidTimeRange, ZoneMapFilter}};
        use rtdb_format_keys::table_keys::TrieKey;
        use rtdb_ipc::write_file;
        use rtdb_unit_store::memory::MemoryUnits;
        use rtdb_unit_contract::unit_name::UnitName;
        use rtdb_storage_encoding::{id::StatsSeed, object::PhysicalObjectName};
        use {rtdb_storage_encoding::{ordered::StructFields, value::Value}, rtdb_value::time::Interval};

        const NUM_PAGES: usize = 16;
        const PAGE_DELAY: Duration = Duration::from_millis(10);

        let units = MemoryUnits::new();
        let memory = MemoryBudget::new(32 << 20);
        let slug = TableSlug::for_oid(9);
        let fields = StructFields::from([
            ("_id".into(), Value::Binary(Vec::new()).logical_type()),
            ("seq".into(), Value::I64(0).logical_type()),
        ]);

        let mut batches = Vec::with_capacity(NUM_PAGES);
        for p in 0..NUM_PAGES {
            let mut iid_bytes = [0u8; 16];
            iid_bytes[0] = (p as u8) << 4;
            iid_bytes[15] = p as u8;
            let lo = (p as i64) * 100 + 10;
            let hi = lo + 50;
            let ev = StoredEvent {
                position: None,
                origin: None,
                commit_position: 0,
                entity_key: None,
                iid: Iid(iid_bytes),
                system_from: Timestamp(10),
                valid_time: Interval::new(Timestamp(lo), Timestamp(hi)).unwrap(),
                operation: StoredOperation::Put(StructFields::from([
                    ("_id".into(), Value::Binary(format!("k-{p:02}").into_bytes())),
                    ("seq".into(), Value::I64(p as i64)),
                ])),
                recency: None,
            };
            batches.push(build_event_batch(&[ev], Some(fields.clone()), None).unwrap());
        }
        let data_bytes = write_file(&batches[0].schema(), &batches, &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();

        let mut meta_builder = MetadataBuilder::new(false, false, StatsSeed::from_subkey(&[0u8; 32]));
        let leaves: Vec<usize> = batches.iter().map(|b| meta_builder.write_leaf(b).unwrap()).collect();
        // Two-level 4-way IID branch tree for all 16 leaves (4 groups of 4 leaves).
        let mut sub_branches = [None; 4];
        for g in 0..4usize {
            let children = [
                Some(leaves[g * 4]),
                Some(leaves[g * 4 + 1]),
                Some(leaves[g * 4 + 2]),
                Some(leaves[g * 4 + 3]),
            ];
            sub_branches[g] = Some(meta_builder.write_iid_branch(children).unwrap());
        }
        meta_builder.write_iid_branch(sub_branches).unwrap();
        let (metadata, _) = meta_builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
        let dir = PageDirectory::capture_bytes_with_zone_maps(&data_bytes, &[0x77; 32], None, &memory).unwrap();
        let meta_bytes = metadata.with_page_directory(&dir).unwrap().write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();

        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000004/00".parse().unwrap();
        let data_name = PhysicalObjectName { sequence: 1, ..producer };
        let meta_name = PhysicalObjectName { sequence: 2, ..producer };
        let data_key = ObjectKey::new(data_name.to_string()).unwrap();
        let meta_key = ObjectKey::new(meta_name.to_string()).unwrap();
        let stored_data = units.writer().put_unit(&UnitName::new(data_key.clone()).unwrap(), &ARROW_FILE, data_bytes.into()).await.unwrap();
        let stored_meta = units.writer().put_unit(&UnitName::new(meta_key).unwrap(), &ARROW_FILE, meta_bytes.into()).await.unwrap();

        let trie = CatalogTrie::published(&publication::File {
            data: Some(publication::PhysicalObject {
                name: Some(data_name.history_name().into()),
                sha256: Some(stored_data.sha256.to_vec()),
                length: Some(stored_data.length),
                version: None,
                sealed: sealed_under(stored_data.sealed.map(|s| (s.seal, s.pages))),
            }),
            metadata: Some(publication::PhysicalObject {
                name: Some(meta_name.history_name().into()),
                sha256: Some(stored_meta.sha256.to_vec()),
                length: Some(stored_meta.length),
                version: None,
                sealed: sealed_under(stored_meta.sealed.map(|s| (s.seal, s.pages))),
            }),
            trie_key: Some(TrieKey::l0(rtdb_storage_encoding::coord::Version(1)).unwrap().to_string()),
            ..Default::default()
        }).unwrap();

        let make_delayed_pool = || {
            let data_reads = Arc::new(AtomicU64::new(0));
            let in_flight = Arc::new(AtomicUsize::new(0));
            let max_in_flight = Arc::new(AtomicUsize::new(0));
            let read_ranges = Arc::new(parking_lot::Mutex::new(Vec::new()));
            let store = Arc::new(units.reader(|inner| {
                Arc::new(DelayedCountingBlobStore {
                    inner,
                    data_key: data_key.clone(),
                    delay: PAGE_DELAY,
                    data_reads: Arc::clone(&data_reads),
                    in_flight: Arc::clone(&in_flight),
                    max_in_flight: Arc::clone(&max_in_flight),
                    read_ranges: Arc::clone(&read_ranges),
                })
            }));
            let pool = Arc::new(BufferPool::new(store, 16 << 20, rtdb_effects::system::monotonic()));
            (pool, data_reads, max_in_flight, read_ranges)
        };

        // 1. Serial baseline over 16 pages x 10ms.
        let (serial_pool, serial_reads, serial_max_conc, _) = make_delayed_pool();
        let cancel = tokio_util::sync::CancellationToken::new();
        let mut serial_iids = Vec::new();
        let t0 = Instant::now();
        trie_events_in_with_zone_map_prefetch(
            &serial_pool, &memory, &cancel, &slug, &trie,
            super::super::read_set::EventSelection::Span(Iid::MIN, Iid::MAX),
            None,
            &ZoneMapFilter::unrestricted(),
            None,
            PrefetchConfig::serial(),
            |ev| { serial_iids.push(ev.iid); Ok(()) },
        ).await.unwrap();
        let serial_elapsed = t0.elapsed();
        assert_eq!(serial_iids.len(), NUM_PAGES);
        let serial_total_reads = serial_reads.load(Ordering::SeqCst);
        assert!(serial_total_reads >= NUM_PAGES as u64 && serial_total_reads.is_multiple_of(NUM_PAGES as u64));
        let reads_per_page = serial_total_reads / NUM_PAGES as u64;
        assert_eq!(serial_max_conc.load(Ordering::SeqCst), 1);

        // 2. Bounded parallel lookahead prefetch (default lookahead = 6): >= 3x faster & identical deterministic row order!
        let (prefetch_pool, prefetch_reads, prefetch_max_conc, _) = make_delayed_pool();
        let mut prefetch_iids = Vec::new();
        let t1 = Instant::now();
        trie_events_in_with_zone_map_prefetch(
            &prefetch_pool, &memory, &cancel, &slug, &trie,
            super::super::read_set::EventSelection::Span(Iid::MIN, Iid::MAX),
            None,
            &ZoneMapFilter::unrestricted(),
            None,
            PrefetchConfig::default(),
            |ev| { prefetch_iids.push(ev.iid); Ok(()) },
        ).await.unwrap();
        let prefetch_elapsed = t1.elapsed();
        assert_eq!(prefetch_iids, serial_iids, "prefetched scan must preserve exact deterministic row order");
        assert_eq!(prefetch_reads.load(Ordering::SeqCst), serial_total_reads);
        let peak = prefetch_max_conc.load(Ordering::SeqCst);
        assert!(peak >= 4 && peak <= DEFAULT_PREFETCH_LOOKAHEAD_PAGES, "expected bounded concurrency in 4..=6, got {peak}");
        assert!(
            serial_elapsed >= prefetch_elapsed.saturating_mul(3),
            "expected >= 3x speedup: serial={serial_elapsed:?}, prefetch={prefetch_elapsed:?}",
        );

        // 3. Zone-map pruning integration: 12 pruned pages get ZERO prefetches!
        let (pruned_pool, pruned_reads, _, _) = make_delayed_pool();
        let mut pruned_stats = ZoneMapPruningStats::default();
        let mut pruned_iids = Vec::new();
        // Valid-time window [410, 760) overlaps ONLY pages 4, 5, 6, 7.
        let window = ZoneMapFilter::unrestricted().with_valid_range(ValidTimeRange::half_open(410, 760).unwrap());
        trie_events_in_with_zone_map_prefetch(
            &pruned_pool, &memory, &cancel, &slug, &trie,
            super::super::read_set::EventSelection::Span(Iid::MIN, Iid::MAX),
            None,
            &window,
            Some(&mut pruned_stats),
            PrefetchConfig::default(),
            |ev| { pruned_iids.push(ev.iid); Ok(()) },
        ).await.unwrap();
        assert_eq!(pruned_iids, serial_iids[4..8]);
        assert_eq!(pruned_stats.pages_skipped_valid_time, 12);
        assert_eq!(pruned_stats.pages_decoded, 4);
        assert_eq!(pruned_reads.load(Ordering::SeqCst), 4 * reads_per_page, "pruned pages must NEVER be prefetched");

        // 4. Early LIMIT 1 cancellation stops promptly and never prefetches pages past the lookahead window!
        let (limit_pool, limit_reads, _, _) = make_delayed_pool();
        let limit_cancel = tokio_util::sync::CancellationToken::new();
        let mut got = Vec::new();
        let t_limit = Instant::now();
        let res = trie_events_in_with_zone_map_prefetch(
            &limit_pool, &memory, &limit_cancel, &slug, &trie,
            super::super::read_set::EventSelection::Span(Iid::MIN, Iid::MAX),
            None,
            &ZoneMapFilter::unrestricted(),
            None,
            PrefetchConfig::default(),
            |ev| {
                got.push(ev.iid);
                limit_cancel.cancel();
                Ok(())
            },
        ).await;
        let limit_elapsed = t_limit.elapsed();
        assert!(res.is_err());
        assert_eq!(got, vec![serial_iids[0]]);
        assert!(
            limit_reads.load(Ordering::SeqCst) <= DEFAULT_PREFETCH_LOOKAHEAD_PAGES as u64 * reads_per_page,
            "early exit must not prefetch past lookahead window (got {} reads)",
            limit_reads.load(Ordering::SeqCst),
        );
        assert!(
            limit_elapsed < serial_elapsed / 2,
            "early LIMIT exit must stop promptly: limit={limit_elapsed:?}, serial={serial_elapsed:?}",
        );

        // 5. Strict max_in_flight_bytes backpressure caps concurrency to 1 when budget is tight.
        let (bp_pool, bp_reads, bp_max_conc, _) = make_delayed_pool();
        let mut bp_iids = Vec::new();
        trie_events_in_with_zone_map_prefetch(
            &bp_pool, &memory, &cancel, &slug, &trie,
            super::super::read_set::EventSelection::Span(Iid::MIN, Iid::MAX),
            None,
            &ZoneMapFilter::unrestricted(),
            None,
            PrefetchConfig::default().with_max_in_flight_bytes(1),
            |ev| { bp_iids.push(ev.iid); Ok(()) },
        ).await.unwrap();
        assert_eq!(bp_iids, serial_iids);
        assert_eq!(bp_reads.load(Ordering::SeqCst), serial_total_reads);
        assert_eq!(bp_max_conc.load(Ordering::SeqCst), 1, "tight max_in_flight_bytes must cap concurrency to 1");
    }

    #[tokio::test]
    async fn decoded_batch_cache_accounts_unique_buffers_without_multi_column_bloat() {
        use rtdb_unit_contract::key::ObjectKey;
        use rtdb_catalog::{CatalogTrie, proto::publication, sealed_under};
        use rtdb_format::{batch::build_event_batch, event::{StoredEvent, StoredOperation}, ipc::pages::ARROW_FILE, metadata::MetadataBuilder, page_directory::PageDirectory};
        use rtdb_format_keys::table_keys::TrieKey;
        use rtdb_ipc::write_file;
        use rtdb_unit_store::cache::BufferPool;
        use rtdb_unit_contract::unit_name::UnitName;
        use rtdb_storage_encoding::{coord::Version, id::{Iid, StatsSeed}, object::PhysicalObjectName};
        use {rtdb_storage_encoding::{ordered::StructFields, value::Value}, rtdb_value::{time::Interval, timestamp::Timestamp}};

        const NUM_PAGES: usize = 16;
        const ROWS_PER_PAGE: usize = 32;
        const EXTRA_COLS: usize = 20;

        let mut fields = StructFields::from([("_id".into(), Value::Binary(Vec::new()).logical_type())]);
        for c in 0..EXTRA_COLS {
            fields.insert(format!("c{c:02}"), Value::Utf8(String::new()).logical_type());
        }

        let mut batches = Vec::with_capacity(NUM_PAGES);
        for p in 0..NUM_PAGES {
            let mut events = Vec::with_capacity(ROWS_PER_PAGE);
            for r in 0..ROWS_PER_PAGE {
                let mut doc = StructFields::from([("_id".into(), Value::Binary(format!("k-{p:02}-{r:03}").into_bytes()))]);
                for c in 0..EXTRA_COLS {
                    doc.insert(format!("c{c:02}"), Value::Utf8(format!("payload-{p:02}-{r:03}-{c:02}-abcdefgh")));
                }
                let mut iid_bytes = [0u8; 16];
                iid_bytes[0] = p as u8;
                iid_bytes[1] = r as u8;
                events.push(StoredEvent {
                    position: None,
                    origin: None,
                    commit_position: 0,
                    entity_key: None,
                    iid: Iid(iid_bytes),
                    system_from: Timestamp(10),
                    valid_time: Interval::new(Timestamp(100), Timestamp(200)).unwrap(),
                    operation: StoredOperation::Put(doc),
                    recency: None,
                });
            }
            batches.push(build_event_batch(&events, Some(fields.clone()), None).unwrap());
        }

        let data_bytes = write_file(&batches[0].schema(), &batches, &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        let raw_data_len = data_bytes.len();
        let memory = MemoryBudget::new(32 << 20);
        let dir = PageDirectory::capture_bytes_with_zone_maps(&data_bytes, &[0x33; 32], None, &memory).unwrap();

        let mut meta_builder = MetadataBuilder::new(false, false, StatsSeed::from_subkey(&[0u8; 32]));
        let leaves: Vec<usize> = batches.iter().map(|b| meta_builder.write_leaf(b).unwrap()).collect();
        let mut sub_branches = [None; 4];
        for g in 0..4usize {
            sub_branches[g] = Some(meta_builder.write_iid_branch([
                Some(leaves[g * 4]),
                Some(leaves[g * 4 + 1]),
                Some(leaves[g * 4 + 2]),
                Some(leaves[g * 4 + 3]),
            ]).unwrap());
        }
        meta_builder.write_iid_branch(sub_branches).unwrap();
        let (metadata, _) = meta_builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
        let (meta_bytes, run_index) = metadata.write_run_index(&dir, Vec::new(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();

        let store = rtdb_unit_store::memory::writer();
        // Size the buffer pool generously enough for 2x raw file size, but far below 15-25x bloat!
        let pool_budget = (raw_data_len * 8).max(4 << 20);
        let pool = Arc::new(BufferPool::new(store, pool_budget, rtdb_effects::system::monotonic()));

        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000019/00".parse().unwrap();
        let data_name = PhysicalObjectName { sequence: 1, ..producer };
        let meta_name = PhysicalObjectName { sequence: 2, ..producer };
        let data_unit = UnitName::new(ObjectKey::new(data_name.to_string()).unwrap()).unwrap();
        let meta_unit = UnitName::new(ObjectKey::new(meta_name.to_string()).unwrap()).unwrap();
        let stored_data = pool.object_store().put_unit(&data_unit, &ARROW_FILE, data_bytes.into()).await.unwrap();
        let stored_meta = pool.object_store().put_unit(&meta_unit, &rtdb_storage_encoding::page_layout::FIXED, meta_bytes.into()).await.unwrap();

        let trie = CatalogTrie::published(&publication::File {
            data: Some(publication::PhysicalObject {
                name: Some(data_name.history_name().into()),
                sha256: Some(stored_data.sha256.to_vec()),
                length: Some(stored_data.length),
                version: None,
                sealed: sealed_under(stored_data.sealed.map(|s| (s.seal, s.pages))),
            }),
            metadata: Some(publication::PhysicalObject {
                name: Some(meta_name.history_name().into()),
                sha256: Some(stored_meta.sha256.to_vec()),
                length: Some(stored_meta.length),
                version: None,
                sealed: sealed_under(stored_meta.sealed.map(|s| (s.seal, s.pages))),
            }),
            trie_key: Some(TrieKey::l0(Version(1)).unwrap().to_string()),
            run_index: Some(run_index.into()),
            ..Default::default()
        }).unwrap();

        let slug = rtdb_format_keys::table_keys::TableSlug::recorded("wide_cache_test").unwrap();
        // The caller's budget funds the decode: one with room for the stored bytes alone refuses, and caches nothing.
        let tight = MemoryBudget::new(usize::try_from(stored_meta.length).unwrap());
        assert!(KeyedTrie::open(&pool, &tight, &slug, &trie).await.is_err());
        assert_eq!(tight.used_bytes(), 0);
        assert_eq!(pool.budget().decoded_cache_stats().entry_count, 0);
        let keyed = KeyedTrie::open(&pool, &memory, &slug, &trie).await.unwrap();
        let mut keyed = keyed;
        keyed.ensure_open(&memory).await.unwrap();
        let metadata = pool.budget().decoded_cache_stats();
        assert_eq!(metadata.entry_count, 1);

        for p in 0..NUM_PAGES {
            let (_batch, _, _res) = keyed.opened_event_batch(p, &memory, None).await.unwrap();
        }
        let stats = pool.budget().decoded_cache_stats();
        assert_eq!(stats.entry_count, NUM_PAGES + 1, "all {NUM_PAGES} wide pages plus trie metadata must remain resident without eviction");
        assert_eq!(stats.evictions, 0, "modest budget must not LRU-thrash 16 wide pages");
        let page_bytes = stats.resident_bytes - metadata.resident_bytes;
        assert!(
            page_bytes <= raw_data_len * 2,
            "the event pages are charged {page_bytes} bytes for a file of {raw_data_len}, and the metadata {}",
            metadata.resident_bytes,
        );
        // The metadata is charged the bound that its decode reserved, not what it holds.
        assert!(
            metadata.resident_bytes <= usize::try_from(stored_meta.length).unwrap() * 16 + (128 << 10),
            "the metadata is charged {} bytes for {} stored ones",
            metadata.resident_bytes,
            stored_meta.length,
        );

        let decodes_after_warm = PageReader::page_decodes(&pool);
        for p in 0..NUM_PAGES {
            let (_batch, _, _res) = keyed.opened_event_batch(p, &memory, None).await.unwrap();
        }
        assert_eq!(
            PageReader::page_decodes(&pool),
            decodes_after_warm,
            "repeat pass over all 16 pages must hit DecodedBatchCache with 0 re-decodes",
        );
        assert_eq!(pool.budget().decoded_cache_stats().hits, NUM_PAGES as u64);

        // Repeat KeyedTrie::open + membership probes must hit DecodedBatchCache with 0 blob misses and purge on erasure.
        let sample_iid = {
            let mut b = [0u8; 16];
            b[0] = 0;
            b[1] = 0;
            Iid(b)
        };
        let absent_iid = Iid([0xff; 16]);
        assert!(keyed.admits_points(0, &[sample_iid], &memory).await.unwrap());
        assert!(!keyed.admits_points(0, &[absent_iid], &memory).await.unwrap());

        let misses_before_warm_meta = pool.budget().misses();
        let hits_before_warm_meta = pool.budget().decoded_cache_stats().hits;
        let reopened = KeyedTrie::open(&pool, &memory, &slug, &trie).await.unwrap();
        assert!(reopened.admits_points(0, &[sample_iid], &memory).await.unwrap());
        assert!(!reopened.admits_points(0, &[absent_iid], &memory).await.unwrap());
        assert_eq!(pool.budget().misses(), misses_before_warm_meta, "warm metadata + membership hits must incur 0 blob misses");
        assert!(pool.budget().decoded_cache_stats().hits > hits_before_warm_meta);

        let meta_key = trie.metadata_key();
        let data_key = trie.data_key();
        assert!(pool.budget().invalidate_decoded_unit(&meta_key) >= 1);
        assert_eq!(pool.budget().invalidate_decoded_unit(&data_key), NUM_PAGES);
        let after_purge = pool.budget().decoded_cache_stats();
        assert_eq!(after_purge.entry_count, 0);
        assert_eq!(after_purge.resident_bytes, 0);
    }

    async fn sealed_parquet_fixture() -> (Arc<BufferPool>, Arc<MemoryBudget>, rtdb_catalog::proto::publication::File) {
        sealed_parquet_fixture_with_leaves(2).await
    }

    /// A Parquet file of two pages whose metadata has `leaves` leaves.
    async fn sealed_parquet_fixture_with_leaves(
        leaves: usize,
    ) -> (Arc<BufferPool>, Arc<MemoryBudget>, rtdb_catalog::proto::publication::File) {
        use rtdb_catalog::proto::publication;
        use rtdb_format::{batch::build_event_batch, event::{StoredEvent, StoredOperation}, metadata::MetadataBuilder, PARQUET_FILE, parquet::{ParquetWriteOptions, write_parquet_pages}};
        use rtdb_format_keys::table_keys::TrieKey;
        use rtdb_unit_contract::unit_name::UnitName;
        use rtdb_storage_encoding::{coord::Version, id::StatsSeed, object::PhysicalObjectName};
        use {rtdb_storage_encoding::{
            calendar::CivilDate,
            logical::{LogicalType, ScalarType},
            ordered::StructFields,
            value::Value,
}, rtdb_value::time::Interval};

        let fields = StructFields::from([
            ("_id".into(), LogicalType::Scalar(ScalarType::I64)),
            ("label".into(), LogicalType::Scalar(ScalarType::Utf8)),
        ]);
        let make_event = |id: u8, text: &str| StoredEvent {
            position: None,
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: Iid([id; 16]),
            system_from: Timestamp(100),
            valid_time: Interval::ALL,
            recency: Some(Timestamp(200)),
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::I64(i64::from(id))),
                ("label".into(), Value::Utf8(text.into())),
            ])),
        };
        let b0 = build_event_batch(&[make_event(0x10, "cold-a")], Some(fields.clone()), None).unwrap();
        let b1 = build_event_batch(&[make_event(0x50, "cold-b")], Some(fields), None).unwrap();

        let parquet_bytes = write_parquet_pages(
            b0.schema_ref(),
            [&b0, &b1],
            ParquetWriteOptions::indexed_cold(),
            &rtdb_budget::memory::MemoryBudget::new(1 << 30),
        )
        .unwrap();

        let mut meta_builder = MetadataBuilder::new(true, true, StatsSeed::from_subkey(&[1u8; 32]));
        let l0 = meta_builder.write_leaf(&b0).unwrap();
        let l1 = (leaves == 2).then(|| meta_builder.write_leaf(&b1).unwrap());
        meta_builder.write_iid_branch([Some(l0), l1, None, None]).unwrap();
        let (metadata, _) = meta_builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
        let budget = rtdb_budget::memory::MemoryBudget::new(1 << 30);
        // No writer makes an index without a root, so its stored form is made by hand.
        let meta_bytes = if leaves == 0 {
            let empty = arrow_array::RecordBatch::new_empty(Arc::clone(metadata.schema()));
            rtdb_ipc::write_file_pages(metadata.schema(), [&empty], &budget).unwrap()
        } else {
            metadata.write(&budget).unwrap()
        };

        let store = rtdb_unit_store::memory::writer();
        let pool = Arc::new(BufferPool::new(store, 8 << 20, rtdb_effects::system::monotonic()));
        let memory = MemoryBudget::new(16 << 20);

        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000029/00".parse().unwrap();
        let data_name = PhysicalObjectName { sequence: 1, ..producer };
        let meta_name = PhysicalObjectName { sequence: 2, ..producer };
        let data_unit = UnitName::new(ObjectKey::new(data_name.to_string()).unwrap()).unwrap();
        let meta_unit = UnitName::new(ObjectKey::new(meta_name.to_string()).unwrap()).unwrap();
        let stored_data = pool.object_store().put_unit(&data_unit, &PARQUET_FILE, parquet_bytes.into()).await.unwrap();
        let stored_meta = pool.object_store().put_unit(&meta_unit, &rtdb_storage_encoding::page_layout::FIXED, meta_bytes.into()).await.unwrap();

        let trie_key = TrieKey::new(2, Some(CivilDate::from_epoch_day(10).unwrap()), vec![], Version(5)).unwrap();
        let descriptor = publication::File {
            data: Some(publication::PhysicalObject {
                name: Some(data_name.history_name().into()),
                sha256: Some(stored_data.sha256.to_vec()),
                length: Some(stored_data.length),
                sealed: rtdb_catalog::sealed_under(stored_data.sealed.map(|s| (s.seal, s.pages))),
                version: None,
            }),
            metadata: Some(publication::PhysicalObject {
                name: Some(meta_name.history_name().into()),
                sha256: Some(stored_meta.sha256.to_vec()),
                length: Some(stored_meta.length),
                sealed: rtdb_catalog::sealed_under(stored_meta.sealed.map(|s| (s.seal, s.pages))),
                version: None,
            }),
            trie_key: Some(trie_key.to_string()),
            ..Default::default()
        };
        (pool, memory, descriptor)
    }

    #[tokio::test]
    async fn warm_keyed_open_reuses_tagged_and_detected_parquet_without_reads() {
        use rtdb_format_keys::DataFormat;
        let slug = TableSlug::recorded("public$cold").unwrap();
        for tagged in [true, false] {
            let (pool, memory, mut descriptor) = sealed_parquet_fixture().await;
            if tagged {
                let mut metadata = rtdb_format::trie::proto::TrieMetadata::default();
                metadata.record_format(DataFormat::Parquet);
                descriptor.summary.get_or_insert_default().metadata = Some(metadata);
            }
            let trie = CatalogTrie::published(&descriptor).unwrap();
            assert_eq!(trie.data_format, tagged.then_some(DataFormat::Parquet));
            FORMAT_DETECTIONS.set(0);
            let first = KeyedTrie::open(&pool, &memory, &slug, &trie).await.unwrap();
            assert_eq!(first.file.known_format, Some(DataFormat::Parquet));
            assert_eq!(FORMAT_DETECTIONS.get(), usize::from(!tagged));
            let misses = pool.budget().misses();
            let hits = pool.budget().decoded_cache_stats().hits;
            FORMAT_DETECTIONS.set(0);
            let warm = KeyedTrie::open(&pool, &memory, &slug, &trie).await.unwrap();
            assert_eq!(warm.file.known_format, Some(DataFormat::Parquet));
            assert_eq!(FORMAT_DETECTIONS.get(), 0);
            assert_eq!(pool.budget().misses(), misses);
            assert_eq!(pool.budget().decoded_cache_stats().hits, hits + 1);
        }
    }

    #[tokio::test]
    async fn a_parquet_file_that_is_not_the_published_one_is_refused() {
        let (pool, memory, mut descriptor) = sealed_parquet_fixture().await;
        descriptor.data.as_mut().unwrap().sha256 = Some(vec![7; 32]);
        let trie = CatalogTrie::published(&descriptor).unwrap();
        assert!(PageReader::for_trie(&pool, &trie).unwrap().open_event_file(&memory).await.is_err());
        let slug = TableSlug::recorded("public$cold").unwrap();
        let cancel = tokio_util::sync::CancellationToken::new();
        let visited = visit_full_trie_events(&pool, &memory, &cancel, &slug, &trie, |_| panic!("a page of it was read")).await;
        assert!(visited.is_err());
    }

    #[tokio::test]
    async fn a_data_file_of_another_length_than_its_directory_records_is_a_corrupt_object() {
        let (pool, _, descriptor) = sealed_parquet_fixture().await;
        let trie = CatalogTrie::published(&descriptor).unwrap();
        let reader = PageReader::for_trie(&pool, &trie).unwrap();
        let length = reader.published_size.unwrap();
        reader.check_directory_length(length).unwrap();
        let refused = reader.check_directory_length(length + 1).unwrap_err();
        assert!(refused.has_detail(public::CORRUPT_OBJECT));
        assert_eq!(refused.context.get("key"), Some(&trie.data_key().to_string().into()));
    }

    #[tokio::test]
    async fn a_parquet_file_with_a_page_that_its_metadata_leaves_out_is_a_corrupt_object() {
        let (pool, memory, descriptor) = sealed_parquet_fixture_with_leaves(1).await;
        let trie = CatalogTrie::published(&descriptor).unwrap();
        let slug = TableSlug::recorded("public$cold").unwrap();
        let mut keyed = KeyedTrie::open(&pool, &memory, &slug, &trie).await.unwrap();
        let mut routed = route_pages(&pool, &memory, || Ok(()), &slug, &trie, |_, _| true).await.unwrap();
        for refused in [keyed.ensure_open(&memory).await.unwrap_err(), routed.file.page_rows(0, &memory).await.unwrap_err()] {
            assert!(refused.has_detail(public::CORRUPT_OBJECT));
            assert_eq!(refused.context.get("page"), Some(&1usize.into()));
            assert_eq!(refused.context.get("key"), Some(&trie.data_key().to_string().into()));
        }
    }

    #[tokio::test]
    async fn an_index_without_a_root_is_refused_and_told_once() {
        let (pool, memory, descriptor) = sealed_parquet_fixture_with_leaves(0).await;
        let recorder = Arc::new(rtdb_observe::recording::IncidentRecorder::default());
        let store = pool.object_store().as_ref().clone().with_damage_told_to(recorder.clone());
        let pool = Arc::new(BufferPool::new(Arc::new(store), 8 << 20, rtdb_effects::system::monotonic()));
        let trie = CatalogTrie::published(&descriptor).unwrap();
        let slug = TableSlug::recorded("public$cold").unwrap();
        for _ in 0..2 {
            let refused = route_pages(&pool, &memory, || Ok(()), &slug, &trie, |_, _| true).await.err().unwrap();
            assert!(refused.has_detail(public::CORRUPT_OBJECT));
            assert_eq!(refused.context.get("key"), Some(&trie.metadata_key().to_string().into()));
            assert!(KeyedTrie::open(&pool, &memory, &slug, &trie).await.err().unwrap().has_detail(public::CORRUPT_OBJECT));
            assert!(read_metadata(&pool, trie.metadata_key(), Some(&trie), &memory).await.is_err());
        }
        assert_eq!(recorder.take().len(), 1);
    }

    #[tokio::test]
    async fn an_index_that_leads_to_fewer_rows_than_the_catalog_records_is_refused_before_the_data_is_opened() {
        let (pool, memory, mut descriptor) = sealed_parquet_fixture_with_leaves(1).await;
        let rows = |rows| Some(rtdb_format::trie::proto::TrieMetadata { row_count: Some(rows), ..Default::default() });
        let slug = TableSlug::recorded("public$cold").unwrap();
        descriptor.summary.get_or_insert_default().metadata = rows(2);
        let trie = CatalogTrie::published(&descriptor).unwrap();
        assert!(KeyedTrie::open(&pool, &memory, &slug, &trie).await.err().unwrap().has_detail(public::CORRUPT_OBJECT));
        assert!(route_pages(&pool, &memory, || Ok(()), &slug, &trie, |_, _| false).await.is_err());
        descriptor.summary.get_or_insert_default().metadata = rows(1);
        let trie = CatalogTrie::published(&descriptor).unwrap();
        KeyedTrie::open(&pool, &memory, &slug, &trie).await.unwrap();
    }

    #[tokio::test]
    async fn many_reads_of_a_damaged_file_raise_one_incident() {
        let (pool, memory, descriptor) = sealed_parquet_fixture_with_leaves(1).await;
        let recorder = Arc::new(rtdb_observe::recording::IncidentRecorder::default());
        let store = pool.object_store().as_ref().clone().with_damage_told_to(recorder.clone());
        let pool = Arc::new(BufferPool::new(Arc::new(store), 8 << 20, rtdb_effects::system::monotonic()));
        let trie = CatalogTrie::published(&descriptor).unwrap();
        let slug = TableSlug::recorded("public$cold").unwrap();
        for _ in 0..2 {
            let mut routed = route_pages(&pool, &memory, || Ok(()), &slug, &trie, |_, _| true).await.unwrap();
            routed.file.page_rows(0, &memory).await.unwrap_err();
        }
        let told = recorder.take();
        assert_eq!(told.len(), 1);
        assert!(told[0].detail.contains(trie.data_key().as_str()), "{}", told[0].detail);
    }

    #[tokio::test]
    async fn a_stored_arrow_file_whose_footer_does_not_decode_is_a_corrupt_object() {
        use rtdb_unit_contract::unit_name::UnitName;
        use rtdb_storage_encoding::object::PhysicalObjectName;
        let (pool, memory, _) = sealed_parquet_fixture().await;
        let bytes = [b"ARROW1\0\0".as_slice(), &[0xff; 8], &8i32.to_le_bytes(), b"ARROW1"].concat();
        let name: PhysicalObjectName = "~objects/00000000000040008000000000000031/01".parse().unwrap();
        let key = ObjectKey::new(name.to_string()).unwrap();
        pool.object_store().put_unit(&UnitName::new(key.clone()).unwrap(), &rtdb_storage_encoding::page_layout::FIXED, bytes.into()).await.unwrap();
        let refused = PageReader::new(&pool, key.clone()).open(&memory).await.err().unwrap();
        assert_eq!(refused.code, crate::errors::CORRUPT_DATA_FILE.code());
        assert_eq!(refused.context.get("key"), Some(&key.to_string().into()));
    }

    #[tokio::test]
    async fn sealed_parquet_cold_run_reads_through_buffer_pool_and_page_reader() {
        use rtdb_format_keys::DataFormat;
        let (pool, memory, descriptor) = sealed_parquet_fixture().await;
        let trie = CatalogTrie::published(&descriptor).unwrap();
        let reader = PageReader::for_trie(&pool, &trie).unwrap();
        assert_eq!(reader.detect_format(&memory).await.unwrap(), DataFormat::Parquet);
        let (event_file, _res) = reader.open_event_file(&memory).await.unwrap();
        assert_eq!(event_file.format(), DataFormat::Parquet);
        assert_eq!(event_file.page_count(), 2);

        let slug = TableSlug::recorded("public$cold").unwrap();
        let cancel = tokio_util::sync::CancellationToken::new();
        let mut visited_iids = Vec::new();
        visit_full_trie_events(&pool, &memory, &cancel, &slug, &trie, |batch| {
            for row in 0..batch.len() {
                visited_iids.push(batch.read_event(row)?.iid);
            }
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(visited_iids, vec![Iid([0x10; 16]), Iid([0x50; 16])]);

        let routed = route_pages(&pool, &memory, || Ok(()), &slug, &trie, |_, _| true).await.unwrap();
        assert!(routed.pages.values().all(|(_, rows)| *rows == Some(1)), "the leaves record the rows of their pages");
        let mut routed_iids = Vec::new();
        visit_routed(
            routed,
            &memory,
            &cancel,
            crate::persisted::read_set::EventSelection::Span(Iid::MIN, Iid::MAX),
            Some(&["label".to_string()]),
            None,
            |event| {
                routed_iids.push(event.iid);
                Ok(())
            },
        )
        .await
        .unwrap();
        assert_eq!(routed_iids, vec![Iid([0x10; 16]), Iid([0x50; 16])]);
    }
}

