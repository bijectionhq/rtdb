//! Persisted trie pages and metadata read through a funded storage view.

use rtdb_value::error::public;
use std::{collections::{BTreeMap, BTreeSet}, io::Cursor, sync::{Arc, OnceLock, Weak}};

use super::{last_below::{LastBelow, Parts}, page_choice::{self, IdSummary, PageSeen}, page_routes::Routes, read_ahead::ReadAhead};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reader_step;
mod scan_metadata;
pub use scan_metadata::{read_query_metadata, read_scan_directory};
use reader_step::ProjectionKind;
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
    run_index::{PointDirectory, PointNode},
    zone_map::{CompiledZoneMapQuery, PageZoneMap, ZoneMapDecision, ZoneMapFilter, ZoneMapQuery},
};
use rtdb_ipc::{arrow_tail::{TAIL_BYTES, TailFault, footer_place}, inspect_file_reserved};
use rtdb_format_keys::table_keys::TableSlug;
use rtdb_unit_contract::key::ObjectKey;
use rtdb_unit_store::{cache::{BufferPool, CacheLease}, decoded_page::{CachedEventPage, EmbeddedDirectory, ResidentKeyedMetadata, ResidentMembershipBlock, ResidentPage, ResidentPointDirectory}, damaged::StoredKind, unit_store::UnitStore};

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
fn refuse_uncleared(rows_only: bool, memory: &MemoryBudget) -> Result<()> {
    if rows_only || memory.may_go_beyond() { return Ok(()); }
    Err(crate::errors::UNCLEARED_PAGE.because("A stored page has bytes under a null or beside its rows"))
}

fn event_batch_iids_sorted(events: &EventBatch) -> bool {
    events.iids().ok().and_then(|view| view.plain_keys()).is_some_and(|keys| keys.is_sorted())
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

fn projection_fingerprint(kind: ProjectionKind, columns: Option<&[String]>) -> [u8; 32] {
    use sha2::{Digest, Sha256};

    let mut hasher = Sha256::new();
    hasher.update([reader_step::projection_tag(kind)]);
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
    static FULL: OnceLock<[u8; 32]> = OnceLock::new();
    match projection {
        DataProjection::Full => *FULL.get_or_init(|| projection_fingerprint(ProjectionKind::Full, None)),
        DataProjection::PutColumns(columns) => projection_fingerprint(ProjectionKind::PointColumns, Some(columns)),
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
    scan: OnceLock<([u8; 32], bool)>,
}

impl OpenedLayout {
    /// Read-ahead and decode see the same schema and normally the same scan for this opening.
    fn narrows(&self, scan: &ScanProjection) -> bool {
        let check = || matches!(self.layout.decoder.narrow_put_projection(scan.columns()), Some(PageProjection::PutColumns(_)));
        let (identity, narrow) = self.scan.get_or_init(|| (scan.identity, check()));
        if *identity == scan.identity { *narrow } else { check() }
    }
}

/// Put fields and their exact scan-cache identity, shared by every file of a partition.
#[derive(Debug)]
pub struct ScanProjection {
    columns: Vec<String>,
    identity: [u8; 32],
}

impl ScanProjection {
    pub fn new(columns: Vec<String>) -> Self {
        let identity = projection_fingerprint(ProjectionKind::ScanColumns, Some(&columns));
        Self { columns, identity }
    }

    pub fn columns(&self) -> &[String] { &self.columns }
}

#[derive(Clone, Copy)]
pub enum DataProjection<'a> {
    Full,
    PutColumns(&'a [String]),
}

/// One decoded page held against the current read, including the verified order
/// of its IID column. A point pass may keep the allocation for later gathering.
pub struct AdmittedPage {
    events: Arc<EventBatch>,
    iids_sorted: bool,
    charge: Arc<MemoryReservation>,
    // A point probe only pays for headers when it elects to gather the page.
    page: Weak<CachedEventPage>,
}

impl AdmittedPage {
    pub fn events(&self) -> &EventBatch { &self.events }
    pub fn charge(&self) -> &MemoryReservation { &self.charge }

    pub fn ordered_iids(&self) -> Option<&[[u8; 16]]> {
        reader_step::searchable_keys(self.iids_sorted, self.events.iids().ok()?.plain_keys())
    }

    fn into_events(self) -> (Arc<EventBatch>, bool, Arc<MemoryReservation>) {
        (self.events, self.iids_sorted, self.charge)
    }

    pub fn into_index_batch(self) -> Result<Arc<IndexBatch>> {
        let budget = Arc::clone(self.charge.budget());
        if let Some(page) = self.page.upgrade() {
            return IndexBatch::from_page(&page, self.charge, &budget, None);
        }
        IndexBatch::from_funded(FundedBatch::admit_transport(self.events.arrow().clone(), self.charge, None)?, &budget)
    }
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

    /// The selected decode bound excludes the separately funded wire bytes.
    /// Keep it distinct from the full decode bound used by point visitors.
    fn narrow_scan(scan: &'a ScanProjection) -> Self {
        let (fp, _) = digest_words(&scan.identity);
        Self { projection: DataProjection::PutColumns(scan.columns()), identity: scan.identity, fp }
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

mod decoding {
    use super::*;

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

        pub(super) fn published_digest(&self) -> Option<[u8; 32]> { self.published.map(|object| object.sha256) }

        pub(super) fn parquet_open(&self) -> bool {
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

        pub(super) fn with_page_directory(
            self, key: &ObjectKey, index: StoredPages<'_>, required: bool, memory: &Arc<MemoryBudget>,
        ) -> Result<Self> {
            let embedded = match index {
                StoredPages::Whole(metadata) => metadata.embedded.as_deref(),
                StoredPages::Unrooted(_) => None,
            };
            if let Some((pages, decoder)) = embedded.and_then(OnceLock::get) {
                return self.with_directory(pages, decoder, memory.reserve(pages.reservation().bytes())?);
            }
            let mut query_charge = None;
            let reserve = |bound: usize| -> Result<Arc<MemoryReservation>> {
                let opening = memory.reserve(bound)?;
                let charge = if embedded.is_some() { MemoryBudget::new(bound).reserve(bound)? } else { Arc::clone(&opening) };
                query_charge = Some(opening);
                Ok(charge)
            };
            let directory = match index {
                StoredPages::Whole(metadata) => metadata.file.page_directory(reserve),
                StoredPages::Unrooted(index) => index.page_directory(reserve),
            };
            let Some((directory, decoder)) = directory.map_err(|error| metadata_told(self.storage.object_store(), key, error))? else {
                if required { return Err(self.damaged("Published trie lacks its page directory")); }
                return Ok(self);
            };
            let opening = query_charge.ok_or_else(|| invalid(crate::errors::PAGE_DIRECTORY, "A page directory reserved no memory for its layout"))?;
            let decoded = (Arc::new(directory), Arc::new(decoder));
            let (pages, decoder) = match embedded {
                Some(slot) => slot.get_or_init(|| decoded),
                None => &decoded,
            };
            self.with_directory(pages, decoder, opening)
        }

        pub fn with_point_directory(self, point: &PointDirectory, opening: Arc<MemoryReservation>) -> Result<Self> {
            self.with_directory(&point.pages, &point.decoder, opening)
        }

        fn with_directory(mut self, pages: &Arc<PageDirectory>, decoder: &Arc<PageDecoder>, opening: Arc<MemoryReservation>) -> Result<Self> {
            let file_size = pages.file_size();
            self.check_directory_length(file_size)?;
            let layout = Arc::new(CachedLayout {
                decoder: Arc::clone(decoder), file_size, builder_bound: OnceLock::new(),
                _reservation: Arc::clone(pages.reservation()), _dictionaries: Vec::new(), directory: Some(Arc::clone(pages)),
            });
            self.opened = Some(OpenedLayout { layout, _opening: opening, scan: OnceLock::new() });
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
        pub(super) fn with_every_page(self, metadata: &OpenedTrieMetadata, required: bool, memory: &Arc<MemoryBudget>) -> Result<Self> {
            match &metadata.point {
                Some(point) => self.with_point_directory(&point.directory, Arc::clone(&point.reservation)),
                None => self.with_page_directory(&metadata.key, StoredPages::Whole(metadata), required, memory),
            }
        }

        pub(super) fn check_directory_length(&self, file_size: u64) -> Result<()> {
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
                self.opened = Some(OpenedLayout { layout, _opening: opening, scan: OnceLock::new() });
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
            let Some((cached, _held)) = self.resident_page(page, prepared, digest) else { return Ok(None); };
            refuse_uncleared(cached.entry.rows_only, memory)?;
            let bound = layout.with_builder_bound(cached.bound, include_builder_bound)?;
            Ok(Some((Arc::clone(&cached.entry), memory.reserve(bound)?)))
        }

        fn resident_page(
            &self, page: usize, prepared: PreparedProjection<'_>, digest: Option<[u8; 32]>,
        ) -> Option<(Arc<ResidentPage>, Arc<MemoryReservation>)> {
            let held = self.storage.get_decoded_held::<ResidentPage>(&self.key, page, prepared.fp, |cached| {
                reader_step::resident_page_hit(
                    cached.lease.admits(&self.storage, &self.key),
                    cached.projection == prepared.identity,
                    cached.digest == digest,
                    cached.object == self.published_digest(),
                )
            })?;
            self.storage.record_decoded_hit();
            Some(held)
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
            let own = reader_step::cache_owns_buffer(reusable, lease.is_some());
            let batch = if own && let DataProjection::PutColumns(columns) = prepared.projection
                && let Some(batch) = reader.decode_owned_projected_page(page, bytes.as_slice(), PageProjection::PutColumns(columns))?
            {
                drop(bytes);
                batch
            } else {
                let owned = own_or_borrow_page(reader, page, bytes, own)?;
                decode_with_projection(reader, page, owned, prepared.projection)?
            };
            self.storage.record_page_decode();
            let rows_only = rtdb_columnar::page_holds_only_rows(&batch)?;
            refuse_uncleared(rows_only, memory)?;
            let entry = build_cached_event_page(batch, rows_only);
            if let Some(lease) = lease.filter(|_| reusable) {
                let size_bytes = decoded_page_size_bytes(&entry.batch);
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

        pub(super) async fn admit_event_batch(
            &self, page: usize, memory: &Arc<MemoryBudget>, projection: DataProjection<'_>,
            include_builder_bound: bool,
        ) -> Result<(Arc<EventBatch>, Arc<MemoryReservation>)> {
            let (events, _, charged) = self
                .admit_event_batch_with_order(page, memory, projection, include_builder_bound)
                .await?;
            Ok((events, charged))
        }

        pub(super) async fn admit_event_batch_with_order(
            &self, page: usize, memory: &Arc<MemoryBudget>, projection: DataProjection<'_>,
            include_builder_bound: bool,
        ) -> Result<(Arc<EventBatch>, bool, Arc<MemoryReservation>)> {
            self.admit_page(page, memory, PreparedProjection::new(projection), include_builder_bound).await.map(AdmittedPage::into_events)
        }

        /// Read the requested cells of a point page in an already opened file.
        pub async fn point_page(&self, page: usize, memory: &Arc<MemoryBudget>, columns: &[String]) -> Result<AdmittedPage> {
            self.storage.record_batch_requested();
            tracing::debug!(target: "rtdb::query::point", extent = %self.key(), page, ?columns, "Read point event page");
            self.admit_page(page, memory, PreparedProjection::new(DataProjection::PutColumns(columns)), true).await
        }

        pub(super) async fn admit_page(
            &self, page: usize, memory: &Arc<MemoryBudget>, prepared: PreparedProjection<'_>,
            include_builder_bound: bool,
        ) -> Result<AdmittedPage> {
            #[cfg(feature = "parquet")]
            if let Some(opened) = &self.parquet {
                let (batch, charged) = self.decode_parquet_page(&opened.file, page, memory, prepared.projection)?;
                let built = Arc::new(self.events(batch)?);
                let sorted = event_batch_iids_sorted(&built);
                return Ok(AdmittedPage { events: built, iids_sorted: sorted, charge: charged, page: Weak::new() });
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
            Ok(AdmittedPage { events, iids_sorted, charge: charged, page: Arc::downgrade(&entry) })
        }

        /// Decodes an event page bypassing the decoded hot-batch cache so erasure audits verify live keys.
        /// Only an erase reads here, so a page that has something beside its rows is not refused: the erase clears it.
        pub(super) async fn decode_event_page_uncached(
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

        /// A resident candidate can stop prefetch. Actual reads must still check
        /// the projection, object and page digests, lease and reader's budget.
        pub fn scan_cache_hint(&self, scan: &ScanProjection) -> impl Fn(usize) -> bool {
            let fp = self.opened().and_then(|opened| {
                if !reader_step::page_cache_reusable(opened.layout.directory.is_some(), self.published_digest().is_some()) {
                    return None;
                }
                let prepared = if opened.narrows(scan) {
                    PreparedProjection::narrow_scan(scan)
                } else {
                    PreparedProjection::new(DataProjection::Full)
                };
                Some(prepared.fp)
            });
            move |page| fp.is_some_and(|fp| self.storage.may_have_decoded(&self.key, page, fp))
        }

        pub async fn decode_scan_page(
            &mut self, page: usize, memory: &Arc<MemoryBudget>, wire: Option<CacheLease>, scan: &ScanProjection,
        ) -> Result<Arc<IndexBatch>> {
            self.load_scan_page(page, memory, wire, scan).await.map_err(|error| self.told(error))
        }

        async fn load_scan_page(
            &mut self, page: usize, memory: &Arc<MemoryBudget>, wire: Option<CacheLease>, scan: &ScanProjection,
        ) -> Result<Arc<IndexBatch>> {
            self.storage.record_batch_requested();
            #[cfg(feature = "parquet")]
            if let Some(parquet) = self.ensure_parquet(memory).await? {
                let (batch, charged) = self.decode_parquet_page(&parquet, page, memory, DataProjection::PutColumns(scan.columns()))?;
                return IndexBatch::from_funded(FundedBatch::admit_transport(batch, charged, None)?, memory);
            }
            self.open(memory).await?;
            if !self.open_layout_held()?.narrows(scan) {
                let (entry, charged) = self.decode_entry(page, memory, DataProjection::Full, true, wire).await?;
                return IndexBatch::from_page(&entry, charged, memory, None);
            }
            self.decode_narrow_scan_page(page, memory, wire, scan).await
        }

        async fn decode_narrow_scan_page(
            &self, page: usize, memory: &Arc<MemoryBudget>, wire: Option<CacheLease>, scan: &ScanProjection,
        ) -> Result<Arc<IndexBatch>> {
            let layout = &self.open_layout_held()?.layout;
            let digest = layout.directory.as_ref().map(|directory| directory.digest(page)).transpose()?;
            if let Some(bytes) = &wire { layout.verify_page(page, bytes)?; }
            let reusable = reader_step::page_cache_reusable(digest.is_some(), self.published_digest().is_some());
            let prepared = PreparedProjection::narrow_scan(scan);
            if reusable && let Some((cached, backing)) = self.resident_page(page, prepared, digest) {
                refuse_uncleared(cached.entry.rows_only, memory)?;
                let charge = memory.reserve(cached.bound)?;
                return IndexBatch::from_page(&cached.entry, charge, memory, Some(backing));
            }

            let wire = match wire { Some(bytes) => bytes, None => self.read_page(page, memory).await? };
            let reader = &layout.decoder;
            let selection = PageProjection::PutColumns(scan.columns());
            // A cache entry cannot retain the caller's wire lease or a column
            // rebound to its budget. Pack only the kept buffers into an
            // independently funded block when it fits. The query still pays the
            // selected decode bound.
            let lease = wire.decoded_lease().filter(|_| reusable).cloned();
            if let Some(lease) = lease
                && let Some((batch, charged, credit)) = reader.decode_owned_projected_page_reserved(
                    page, wire.as_slice(), selection,
                    |packed| self.reserve_scan_copy(packed),
                    |bytes| memory.reserve(bytes),
                )?
            {
                drop(wire);
                self.storage.record_page_decode();
                let rows_only = rtdb_columnar::page_holds_only_rows(&batch)?;
                refuse_uncleared(rows_only, memory)?;
                let entry = build_cached_event_page(batch, rows_only);
                let size = decoded_page_size_bytes(&entry.batch);
                self.publish_cached_page(page, prepared, digest, charged.bytes(), size, &entry, lease);
                return IndexBatch::from_page(&entry, charged, memory, Some(credit));
            }
            let projected = decode_projected_page(reader, page, &wire, selection, memory)?;
            let (batch, charged) = if let Some(projected) = projected {
                projected
            } else {
                let bound = layout.page_decode_bound(page, &wire, true)?;
                let charged = memory.reserve(bound)?;
                (reader.decode_page(page, page_buffer(reader, page, wire)?)?, charged)
            };
            self.storage.record_page_decode();
            refuse_uncleared(rtdb_columnar::page_holds_only_rows(&batch)?, memory)?;
            IndexBatch::from_funded(FundedBatch::admit_transport(batch, charged, None)?, memory)
        }

        fn reserve_scan_copy(&self, length: usize) -> Option<Arc<MemoryReservation>> {
            let bytes = rtdb_ipc::allocation::buffer_allocation(length)?.max(1);
            let cache = self.storage.budget();
            if !reader_step::scan_copy_fits(bytes, cache.decoded_cache().max_bytes()) { return None; }
            cache.memory().try_reserve(bytes)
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
        use std::mem::size_of;
        reader_step::decoded_charge(
            unique_batch_memory_size(batch), size_of::<ResidentPage>(), size_of::<EventBatch>(),
        )
        .saturating_add(size_of::<CachedEventPage>())
        .saturating_add(size_of::<rtdb_unit_store::decoded_page::CachedPageSummary>())
    }

    fn build_cached_event_page(batch: arrow_array::RecordBatch, rows_only: bool) -> Arc<CachedEventPage> {
        let events = EventBatch::new(batch.clone()).ok().map(Arc::new);
        let iids_sorted = events.as_deref().is_some_and(event_batch_iids_sorted);
        Arc::new(CachedEventPage { batch: Arc::new(batch), events, iids_sorted, summary: OnceLock::new(), rows_only })
    }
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
    mut on_page: impl FnMut(usize, M, &AdmittedPage) -> Result<()>,
) -> Result<()> {
    let lookahead = prefetch.normalized_lookahead();
    let mut pending = pages.into_iter().peekable();
    let mut in_flight = FuturesOrdered::new();
    let mut ahead = ReadAhead::new(prefetch.max_in_flight_bytes);
    let prepared = PreparedProjection::new(projection);

    loop {
        if cancellation.is_cancelled() { return Err(point_cancelled()); }
        while let Some((page, meta, place)) = next_prefetch_slot(file, &mut pending, &mut ahead, lookahead, memory, !in_flight.is_empty()) {
            in_flight.push_back(async move {
                let decoded = file.admit_page(page, memory, prepared, true).await;
                (page, meta, place, decoded)
            });
        }
        let Some((page, meta, place, decoded)) = next_prefetched(cancellation, &mut in_flight).await? else { break; };
        ahead.end(place);
        let admitted = decoded?;
        on_page(page, meta, &admitted)?;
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
        |_page, (), admitted| visit(admitted.events()),
    ).await
}

/// The metadata of a trie as it is stored. Only an erase and its search see one without a root ([`read_index`]).
enum OpenedIndex {
    Rooted(OpenedTrieMetadata),
    Unrooted(UnrootedIndex, Arc<MemoryReservation>),
}

/// Where a stored index records the places of the pages.
enum StoredPages<'a> {
    Whole(&'a OpenedTrieMetadata),
    Unrooted(&'a UnrootedIndex),
}

pub struct OpenedTrieMetadata {
    key: ObjectKey,
    length: u64,
    pub file: Arc<MetadataFile>,
    point: Option<OpenedPointDirectory>,
    embedded: Option<Arc<EmbeddedDirectory>>,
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

use point_directory::load_point_directory;

mod point_directory {
    use super::*;

    pub(super) async fn load_point_directory(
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

use metadata_index::{read_index, require_every_row, load_index};

mod metadata_index {
    use super::*;

    /// The metadata file `key`, whatever its index leads to, for an erase and its search. They read every page where the index
    /// does not say which hold a row.
    pub(super) async fn read_index(storage: &Arc<BufferPool>, key: &ObjectKey, trie: &CatalogTrie, memory: &Arc<MemoryBudget>) -> Result<OpenedIndex> {
        let index = load_index(storage, key, Some(trie), memory).await.map_err(|error| metadata_told(storage.object_store(), key, error))?;
        if matches!(index, OpenedIndex::Unrooted(..)) { let _told = metadata_told(storage.object_store(), key, unrooted()); }
        Ok(index)
    }

    /// Refuses an index whose leaves hold another number of rows than the catalog records of `trie`. A reader would find nothing
    /// in the pages that such an index leaves out.
    pub(super) fn require_every_row(metadata: &MetadataFile, trie: Option<&CatalogTrie>) -> Result<()> {
        let count = |rows: i64| u64::try_from(rows).map_err(|error| rtdb_format::errors::CORRUPT_TRIE_METADATA.because(error));
        let mut leaves = Vec::new();
        for node in metadata.nodes() {
            let MetadataNode::Leaf { columns, .. } = node else { continue };
            leaves.push(columns.statistics()?.rows().map(count).transpose()?);
        }
        let recorded = trie.and_then(|trie| trie.metadata.as_ref()).and_then(|metadata| metadata.row_count).map(count).transpose()?;
        if super::super::page_routes::leads_to_every_row(&leaves, recorded) { return Ok(()); }
        Err(rtdb_format::errors::CORRUPT_TRIE_METADATA.because("The page index of a trie does not lead to every row of its data file"))
    }

    pub(super) async fn load_index(storage: &Arc<BufferPool>, key: &ObjectKey, trie: Option<&CatalogTrie>,
        memory: &Arc<MemoryBudget>) -> Result<OpenedIndex> {
        let length = trie.and_then(|trie| trie.metadata_file_size);
        let index = trie.and_then(|trie| trie.run_index.as_ref());
        let (lease, cache_owned) = read_index_lease(storage, key, length, trie.and_then(CatalogTrie::metadata_object), memory).await?;
        let measured = lease.as_slice().len() as u64;
        let mut cursor = Cursor::new(lease);
        if index.is_some() || MetadataFile::has_point_prefix(&mut cursor)? {
            let opened = MetadataFile::read_with_directory_cache(cursor, index.zip(length), memory, |_| None)?;
            return Ok(OpenedIndex::Rooted(OpenedTrieMetadata {
                key: key.clone(), length: measured, file: Arc::new(opened.file), point: opened.point, embedded: None, _reservation: opened.reservation,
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
        let mut reservation = memory.reserve(layout.full_allocation_bound()?)?;
        let file = if cache_owned {
            rtdb_format::ipc::ArrowFile::from_inspected_buffer(Buffer::from(Bytes::from_owner(cursor.into_inner())), None, layout)?
        } else {
            rtdb_format::ipc::ArrowFile::from_inspected_reader(cursor, None, layout)?
        };
        match MetadataFile::read_index(file)? {
            StoredIndex::Rooted(file) => {
                rtdb_ipc::funded::sole_grant(&mut reservation)?.settle_to(file.stored_bytes())?;
                Ok(OpenedIndex::Rooted(OpenedTrieMetadata {
                    key: key.clone(), length: measured, file: Arc::new(file), point: None, embedded: None, _reservation: reservation,
                }))
            }
            StoredIndex::Unrooted(index) => Ok(OpenedIndex::Unrooted(index, reservation)),
        }
    }
}

/// Borrowed topology for traversal, with either the physical count or the full leaf statistics.
pub enum PageRoute<'a> {
    Nil,
    IidBranch(&'a [Option<usize>]),
    RecencyBranch(&'a [(Timestamp, usize)]),
    Counted { page: usize, rows: usize },
    Leaf { page: usize, columns: &'a rtdb_format::metadata::LeafColumns },
}

impl<'a> From<&'a PointNode> for PageRoute<'a> {
    fn from(node: &'a PointNode) -> Self {
        match node {
            PointNode::Nil => Self::Nil,
            PointNode::IidBranch(children) => Self::IidBranch(children),
            PointNode::RecencyBranch(children) => Self::RecencyBranch(children),
            PointNode::Leaf { page, rows } => Self::Counted { page: *page, rows: *rows },
        }
    }
}

impl<'a> From<&'a MetadataNode> for PageRoute<'a> {
    fn from(node: &'a MetadataNode) -> Self {
        match node {
            MetadataNode::Nil => Self::Nil,
            MetadataNode::IidBranch(children) => Self::IidBranch(children),
            MetadataNode::RecencyBranch(children) => Self::RecencyBranch(children),
            MetadataNode::Leaf { data_page_index, columns } => Self::Leaf { page: *data_page_index, columns },
        }
    }
}

/// The page index of one trie, from its compact directory or from its whole metadata.
enum Topology<'a> {
    Compact(&'a [PointNode]),
    Full(&'a [MetadataNode]),
}

mod topology {
    use super::*;

    impl<'a> Topology<'a> {
        /// The root is the last node.
        pub(super) fn root(&self) -> Option<usize> {
            match self {
                Self::Compact(nodes) => nodes.len(),
                Self::Full(nodes) => nodes.len(),
            }.checked_sub(1)
        }

        #[allow(clippy::indexing_slicing, reason = "Opening either index refuses a child that names no node, and the root is the last node.")]
        pub(super) fn route(&self, node: usize) -> PageRoute<'a> {
            match self {
                Self::Compact(nodes) => PageRoute::from(&nodes[node]),
                Self::Full(nodes) => PageRoute::from(&nodes[node]),
            }
        }

        /// The data page of the leaf `node` with the rows recorded of it. `None` for any other node.
        pub(super) fn published_page(&self, node: usize) -> Result<Option<(usize, Option<usize>)>> {
            let route = match self {
                Self::Compact(nodes) => nodes.get(node).map(PageRoute::from),
                Self::Full(nodes) => nodes.get(node).map(PageRoute::from),
            };
            Ok(match route {
                Some(PageRoute::Counted { page, rows }) => Some((page, Some(rows))),
                Some(PageRoute::Leaf { page, columns }) => {
                    let rows = columns.statistics()?.rows().map(usize::try_from).transpose()
                        .map_err(|error| rtdb_format::errors::CORRUPT_TRIE_METADATA.because(error))?;
                    Some((page, rows))
                }
                _ => None,
            })
        }
        /// Both decoders refuse a child that does not come before its parent (`OneParent::adopt`).
        pub(super) fn kind(&self, node: usize) -> NodeKind {
            match self.route(node) {
                PageRoute::Nil => NodeKind::Nil,
                PageRoute::Leaf { .. } | PageRoute::Counted { .. } => NodeKind::Leaf,
                PageRoute::IidBranch(_) => NodeKind::Digits,
                PageRoute::RecencyBranch(_) => NodeKind::Dates,
            }
        }

        pub(super) fn fan(&self, node: usize) -> usize {
            match self.route(node) {
                PageRoute::Nil | PageRoute::Leaf { .. } | PageRoute::Counted { .. } => 0,
                PageRoute::IidBranch(children) => children.len(),
                PageRoute::RecencyBranch(children) => children.len(),
            }
        }

        #[allow(clippy::indexing_slicing, reason = "The walk asks only for slots below `fan`.")]
        pub(super) fn child(&self, node: usize, slot: usize) -> Option<usize> {
            match self.route(node) {
                PageRoute::Nil | PageRoute::Leaf { .. } | PageRoute::Counted { .. } => None,
                PageRoute::IidBranch(children) => children[slot],
                PageRoute::RecencyBranch(children) => Some(children[slot].1),
            }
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

mod membership {
    use super::*;

    impl MembershipReader {
        pub(super) fn new(key: ObjectKey, length: u64, point: &Arc<PointDirectory>, meta_digest: Option<[u8; 32]>) -> Option<Self> {
            point.has_membership().then(|| Self { key, length, point: Arc::clone(point), meta_digest })
        }

        pub(super) fn block(&self, page: usize) -> Result<&rtdb_format::run_index::IidBlock> {
            self.point.iid_block(page)?.ok_or_else(|| invalid(crate::errors::PAGE_METADATA, "A point directory lacks the membership block of a leaf"))
        }

        pub(super) async fn admits_points(
            &self, storage: &BufferPool, memory: &Arc<MemoryBudget>, page: usize, keys: &[Iid],
        ) -> Result<bool> {
            self.admits_keys(storage, memory, page, |block_keys| rtdb_format::intersects_iids(block_keys, keys)).await
        }

        pub(super) async fn admits_keys(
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
            if let Some((cached, _charge)) = self.lookup_cached_membership_block(storage, memory, page, &range, digest, fp)? {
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
        ) -> Result<Option<(Arc<ResidentMembershipBlock>, Arc<MemoryReservation>)>> {
            let Some(cached) = storage.get_decoded::<ResidentMembershipBlock>(&self.key, page, fp, |cached| {
                reader_step::membership_hit(
                    cached.lease.admits(storage, &self.key), cached.object_digest == digest,
                    (cached.range.start, cached.range.end), (range.start, range.end),
                )
            }) else {
                return Ok(None);
            };
            storage.record_decoded_hit();
            let charge = memory.reserve(reader_step::membership_bytes(cached.keys.len()))?;
            Ok(Some((cached, charge)))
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

mod routing {
    use super::*;

    impl RoutedPages {
        /// Only nomination may exclude pages by put keys. Deletes and predecessor slices in the
        /// history pass follow their IID even when the page contains no keys at all.
        pub(in crate::persisted) async fn retain_feed_keys(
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

        /// Offer the routed path bounds and an exact probe without exposing the block's stored identities.
        /// A route without physical membership keeps all its pages.
        pub async fn retain_matching(
            &mut self, memory: &Arc<MemoryBudget>, check: impl Fn() -> Result<()>,
            mut matches: impl FnMut((Iid, Iid), &dyn Fn(Iid) -> bool) -> bool,
        ) -> Result<()> {
            self.retain_matching_keys(memory, check, |bounds, keys| {
                matches(bounds, &|iid| rtdb_format::intersects_iids(keys, std::slice::from_ref(&iid)))
            }).await
        }

        /// Keep the query's charge until the visitor has finished with the verified block.
        pub(super) async fn retain_matching_keys(
            &mut self, memory: &Arc<MemoryBudget>, check: impl Fn() -> Result<()>,
            mut matches: impl FnMut((Iid, Iid), &[[u8; 16]]) -> bool,
        ) -> Result<()> {
            let Some(reader) = &self.membership else { return Ok(()); };
            for (page, bounds) in std::mem::take(&mut self.pages) {
                check()?;
                if reader.admits_keys(self.file.storage(), memory, page, |keys| matches(bounds.0, keys)).await? {
                    self.pages.insert(page, bounds);
                }
            }
            check()
        }

        /// Leaves the pages that may hold a row of `iids`, which `learning` observes. A file without membership blocks keeps its
        /// pages and teaches nothing here.
        pub(in crate::persisted) async fn retain_points(
            &mut self, memory: &Arc<MemoryBudget>, check: impl Fn() -> Result<()>, iids: &[Iid],
            learning: Option<super::super::point_routes::Learning>,
        ) -> Result<Option<super::super::point_routes::Learning>> {
            if self.membership.is_none() { return Ok(None); }
            let mut learning = learning;
            self.retain_matching_keys(memory, check, |_, keys| {
                if let Some(route) = &mut learning { route.observe_keys(keys); }
                rtdb_format::intersects_iids(keys, iids)
            }).await?;
            Ok(learning)
        }

        /// Decodes a routed page whole, and says whether its rows are in the order of their ids.
        pub(in crate::persisted) async fn routed_page(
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
            let before = self.pages.len();
            let file = &self.file;
            self.pages.retain(|&page, _| {
                let decision = file.evaluate_zone_map(page, filter);
                if let Some(s) = stats.as_deref_mut() {
                    s.record_decision(decision);
                }
                decision.may_match()
            });
            before - self.pages.len()
        }
    }
}

/// The pages of `trie` whose paths `admits`. An index without a root is refused, because it would answer "no page" for a file
/// that can hold rows.
pub async fn route_pages(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, check_cancelled: impl Fn() -> Result<()>,
    _slug: &TableSlug, trie: &CatalogTrie, admits: impl Fn(Iid, Iid) -> bool,
) -> Result<RoutedPages> {
    find_routes(storage, memory, check_cancelled, trie, Routing::Read, admits).await?.for_reader().ok_or_else(|| no_root(storage, trie))
}

enum Routing { Read, Erase }

/// The refusal of a page index without a root, told to an operator at its first time.
fn no_root(storage: &BufferPool, trie: &CatalogTrie) -> Anomaly {
    metadata_told(storage.object_store(), &trie.metadata_key(), unrooted())
}

/// As [`route_pages`], with an index that has no root as its own case. It is the only one that is [`Routes::Unknown`] here.
async fn find_routes(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, check_cancelled: impl Fn() -> Result<()>,
    trie: &CatalogTrie, routing: Routing, admits: impl Fn(Iid, Iid) -> bool,
) -> Result<Routes<RoutedPages>> {
    storage.record_file_route();
    let metadata_key = trie.metadata_key();
    let Some((file, compact, full)) = open_route_sources(storage, &metadata_key, trie, routing, memory).await? else {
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
    storage: &Arc<BufferPool>, metadata_key: &ObjectKey, trie: &CatalogTrie, routing: Routing, memory: &Arc<MemoryBudget>,
) -> Result<Option<RouteSources>> {
    let mut file = PageReader::for_trie(storage, trie)?;
    let compact = read_point_directory(storage, metadata_key, Some(trie), memory).await?;
    let full = match &compact {
        Some((point, charge)) => { file = file.with_point_directory(point, Arc::clone(charge))?; None }
        None => {
            let metadata = match routing {
                Routing::Read => read_query_metadata(storage, trie, memory).await?,
                Routing::Erase => match read_index(storage, metadata_key, trie, memory).await? {
                    OpenedIndex::Rooted(metadata) => metadata,
                    OpenedIndex::Unrooted(..) => return Ok(None),
                },
            };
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
    match find_routes(storage, memory, check, trie, Routing::Erase, |lo, hi| lo <= hi && iids.range(lo..=hi).next().is_some()).await {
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
    visit_routed_pages(routed, memory, &cancellation, (!indexed).then_some(&columns[..]), None, PrefetchConfig::default(), |position, events| {
        if found.is_none() {
            found = first_refused_in_page(position.page, events, memory, trie, table, erased, indexed, dropped_below)?;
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

pub(super) use routed_visits::{ordered_span, visit_routed, visit_routed_pages, visit_routed_rows, visit_routed_with_zone_map_prefetch};

mod routed_visits {
    use super::*;
    use rtdb_storage_encoding::algebra::cut;

    pub(in crate::persisted) struct RoutedPosition<'a> {
        pub(super) page: usize,
        ordered_iids: Option<&'a [[u8; 16]]>,
    }

    pub(in crate::persisted) async fn visit_routed(
        routed: RoutedPages, memory: &Arc<MemoryBudget>, cancellation: &tokio_util::sync::CancellationToken,
        selected: super::super::read_set::EventSelection<'_>, put_columns: Option<&[String]>,
        learning: Option<&mut super::super::point_routes::Learning>, visit: impl FnMut(super::super::StoredEvent) -> Result<()> + Send,
    ) -> Result<()> {
        visit_routed_with_zone_map_prefetch(routed, memory, cancellation, selected, put_columns, learning, None, None, PrefetchConfig::default(), visit).await
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::persisted) async fn visit_routed_with_zone_map_prefetch(
        routed: RoutedPages, memory: &Arc<MemoryBudget>, cancellation: &tokio_util::sync::CancellationToken,
        selected: super::super::read_set::EventSelection<'_>, put_columns: Option<&[String]>,
        learning: Option<&mut super::super::point_routes::Learning>,
        zone_map_filter: Option<&ZoneMapFilter<'_>>,
        stats: Option<&mut ZoneMapPruningStats>,
        prefetch: PrefetchConfig,
        mut visit: impl FnMut(super::super::StoredEvent) -> Result<()> + Send,
    ) -> Result<()> {
        visit_routed_rows(
            routed, memory, cancellation, selected, put_columns, learning, zone_map_filter, stats, prefetch,
            |events, row| visit(events.read_event(row)?),
        ).await
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::persisted) fn visit_routed_rows<'a>(
        routed: RoutedPages, memory: &'a Arc<MemoryBudget>, cancellation: &'a tokio_util::sync::CancellationToken,
        selected: super::super::read_set::EventSelection<'a>, put_columns: Option<&'a [String]>,
        mut learning: Option<&'a mut super::super::point_routes::Learning>,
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
            visit_routed_pages(routed, memory, cancellation, put_columns, stats, prefetch, |position, events| {
                visit_matching_rows(position, events, selected, learning.as_deref_mut(), &mut visit)
            }).await
        })
    }

    fn selection_is_points(selected: super::super::read_set::EventSelection<'_>) -> bool {
        use super::super::read_set::EventSelection;
        match selected {
            EventSelection::Span(lo, hi) => lo == hi,
            EventSelection::Selected(_) => true,
            EventSelection::Intervals { iids, .. } => iids != [(Iid::MIN, Iid::MAX)],
        }
    }

    async fn retain_selected_membership(
        routed: &mut RoutedPages, memory: &Arc<MemoryBudget>, cancellation: &tokio_util::sync::CancellationToken,
        selected: super::super::read_set::EventSelection<'_>, mut evidence: Option<&mut super::super::point_routes::Learning>,
    ) -> Result<()> {
        let check = || if cancellation.is_cancelled() { Err(point_cancelled()) } else { Ok(()) };
        routed.retain_matching_keys(memory, check, |_, keys| {
            if let Some(route) = &mut evidence { route.observe_keys(keys); }
            membership_keys_match_selection(keys, selected)
        }).await
    }

    fn sorted_keys_meet(keys: &[[u8; 16]], lower: &[u8; 16], upper: &[u8; 16]) -> bool {
        let at = keys.partition_point(|key| key < lower);
        reader_step::block_meets(keys.get(at).map(|key| key <= upper))
    }

    fn membership_keys_match_selection(keys: &[[u8; 16]], selected: super::super::read_set::EventSelection<'_>) -> bool {
        use super::super::read_set::EventSelection;
        match selected {
            EventSelection::Span(lo, hi) => sorted_keys_meet(keys, &lo.0, &hi.0),
            EventSelection::Selected(iids) => rtdb_format::intersects_iids(keys, iids),
            EventSelection::Intervals { iids, .. } => iids.iter().any(|&(lo, hi)| sorted_keys_meet(keys, &lo.0, &hi.0)),
        }
    }

    pub(in crate::persisted) fn ordered_span(keys: &[[u8; 16]], from: usize, lower: Iid, upper: Iid) -> std::ops::Range<usize> {
        let start = if keys.get(from).is_some_and(|key| *key < lower.0) {
            cut::partition_within(keys, from, keys.len(), |key| *key < lower.0)
        } else { from };
        let end = if keys.last().is_some_and(|key| *key > upper.0) {
            cut::partition_within(keys, start, keys.len(), |key| *key <= upper.0)
        } else { keys.len() };
        start..end
    }

    /// Restrict the search to this page's actual keys. A repeated probe still visits each version once.
    fn visit_ordered_rows(
        keys: &[[u8; 16]], selected: super::super::read_set::EventSelection<'_>,
        mut visit: impl FnMut(usize) -> Result<()>,
    ) -> Result<()> {
        use super::super::read_set::EventSelection;
        let (Some(&first), Some(&last)) = (keys.first(), keys.last()) else { return Ok(()); };
        match selected {
            EventSelection::Span(lo, hi) => return ordered_span(keys, 0, lo, hi).try_for_each(visit),
            EventSelection::Selected(probes) => {
                let (start, end) = rtdb_format::page_ids::selected_on(probes, Some((Iid(first), Iid(last))));
                if let Some(local) = probes.get(start..end) && local.len() <= keys.len() {
                    let unique = local.chunk_by(|a, b| a == b).filter_map(|run| run.first());
                    for (_, row) in rtdb_format::matching_iid_rows(keys, unique) { visit(row)?; }
                    return Ok(());
                }
            }
            EventSelection::Intervals { iids, .. } => {
                let start = cut::partition_point(iids, |(_, hi)| hi.0 < first);
                let end = cut::partition_within(iids, start, iids.len(), |(lo, _)| lo.0 <= last);
                if let Some(local) = iids.get(start..end) && local.len() <= keys.len() {
                    let mut from = 0;
                    for &(lo, hi) in local {
                        let rows = ordered_span(keys, from, lo, hi);
                        from = rows.end;
                        for row in rows { visit(row)?; }
                    }
                    return Ok(());
                }
            }
        }
        // When the page is the smaller input, probe the selection from its rows.
        for (row, &key) in keys.iter().enumerate() {
            if selected.meets(Iid(key), Iid(key)) { visit(row)?; }
        }
        Ok(())
    }

    fn visit_matching_rows(
        position: RoutedPosition<'_>, events: &EventBatch, selected: super::super::read_set::EventSelection<'_>,
        mut learning: Option<&mut super::super::point_routes::Learning>, mut visit: impl FnMut(&EventBatch, usize) -> Result<()>,
    ) -> Result<()> {
        let mut offer = |row| visit(events, row).map_err(|error| crate::unread_cell::on_page(error, position.page));
        // A learning pass must see the rejected identities too, in physical order.
        if learning.is_none() && let Some(keys) = position.ordered_iids.filter(|keys| keys.len() == events.len()) {
            return visit_ordered_rows(keys, selected, offer);
        }
        let iids = events.iids()?;
        for row in 0..events.len() {
            let iid = iids.get(row)?;
            if let Some(route) = &mut learning { route.observe(iid); }
            if selected.meets(iid, iid) { offer(row)?; }
        }
        Ok(())
    }

    /// Decodes the routed pages in their order, and reads ahead of `visit` where the file allows it.
    pub(in crate::persisted) async fn visit_routed_pages(
        routed: RoutedPages, memory: &Arc<MemoryBudget>, cancellation: &tokio_util::sync::CancellationToken,
        put_columns: Option<&[String]>, mut stats: Option<&mut ZoneMapPruningStats>, prefetch: PrefetchConfig,
        mut visit: impl FnMut(RoutedPosition<'_>, &EventBatch) -> Result<()>,
    ) -> Result<()> {
        let RoutedPages { mut file, pages, .. } = routed;
        if pages.is_empty() { return Ok(()); }
        if file.opened.is_none() && file.is_parquet_data(memory).await? {
            return visit_parquet_routed_pages(&file, pages, memory, cancellation, put_columns, stats, visit).await;
        }
        file.open(memory).await?;
        let projection = put_columns.map_or(DataProjection::Full, DataProjection::PutColumns);
        visit_opened_pages_prefetched(&file, pages.into_iter().map(|(p, (_, r))| (p, r)), memory, cancellation, projection, prefetch, |page, rows, admitted| {
            let position = RoutedPosition { page, ordered_iids: admitted.ordered_iids() };
            deliver_routed_page(&file, position, rows, admitted.events(), stats.as_deref_mut(), &mut visit)
        }).await
    }

    async fn visit_parquet_routed_pages(
        file: &PageReader, pages: BTreeMap<usize, ((Iid, Iid), Option<usize>)>, memory: &Arc<MemoryBudget>,
        cancellation: &tokio_util::sync::CancellationToken, put_columns: Option<&[String]>,
        mut stats: Option<&mut ZoneMapPruningStats>, mut visit: impl FnMut(RoutedPosition<'_>, &EventBatch) -> Result<()>,
    ) -> Result<()> {
        let (mut event_file, _opening) = file.open_event_file(memory).await?;
        for (page, (_, rows)) in pages {
            if cancellation.is_cancelled() { return Err(point_cancelled()); }
            let (events, _funded, _charge) = read_parquet_routed_batch(file, &mut event_file, page, put_columns, memory)?;
            let position = RoutedPosition { page, ordered_iids: None };
            deliver_routed_page(file, position, rows, &events, stats.as_deref_mut(), &mut visit)?;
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
        file: &PageReader, position: RoutedPosition<'_>, rows: Option<usize>, events: &EventBatch,
        stats: Option<&mut ZoneMapPruningStats>, visit: &mut impl FnMut(RoutedPosition<'_>, &EventBatch) -> Result<()>,
    ) -> Result<()> {
        file.storage().record_page_visit(|| events.arrow().get_array_memory_size());
        if let Some(s) = stats { s.record_decoded(); }
        if !reader_step::routed_row_count_matches(rows, events.len()) {
            return Err(file.damaged("Data page differs from its published row count"));
        }
        visit(position, events)
    }

    #[test]
    fn ordered_seeks_match_the_full_walk_including_repeated_probes_and_versions() {
        use super::super::read_set::EventSelection;
        let iid = |n| Iid([n; 16]);
        let keys = [0, 3, 3, 3, 7, 91, 91, 128, 234, 255].map(|n| iid(n).0);
        let probes = [0, 1, 3, 3, 9, 91, 255].map(iid);
        let dense = (0..=255).map(iid).collect::<Vec<_>>();
        let intervals = [(0, 0), (2, 3), (4, 5), (7, 9), (90, 92), (128, 233), (255, 255)]
            .map(|(a, b)| (iid(a), iid(b)));
        for start in 0..=keys.len() {
            for end in start..=keys.len() {
                let page = &keys[start..end];
                for selected in [
                    EventSelection::Span(Iid::MIN, Iid::MAX),
                    EventSelection::Span(iid(3), iid(91)),
                    EventSelection::Span(iid(3), iid(3)),
                    EventSelection::Span(iid(4), iid(6)),
                    EventSelection::Selected(&[]),
                    EventSelection::Selected(&probes),
                    EventSelection::Selected(&dense),
                    EventSelection::Intervals { iids: &intervals, keys: &[] },
                ] {
                    let expected: Vec<_> = page.iter().enumerate()
                        .filter_map(|(row, &key)| selected.meets(Iid(key), Iid(key)).then_some(row)).collect();
                    let mut found = Vec::new();
                    visit_ordered_rows(page, selected, |row| { found.push(row); Ok(()) }).unwrap();
                    assert_eq!(found, expected);
                }
            }
        }
        let mut seen = Vec::new();
        let failure = visit_ordered_rows(&keys, EventSelection::Selected(&probes), |row| {
            seen.push(row);
            if row == 2 { Err(point_cancelled()) } else { Ok(()) }
        }).unwrap_err();
        assert_eq!(failure.code, point_cancelled().code);
        assert_eq!(seen, [0, 1, 2]);
    }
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

mod keyed_reads {
    use super::*;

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

        pub(in crate::persisted) async fn admits_points(&self, page: usize, keys: &[Iid], memory: &Arc<MemoryBudget>) -> Result<bool> {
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
            self.file.admit_page(page, memory, prepared, true).await.map(AdmittedPage::into_events)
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



struct SeenBuffers {
    inline: [(usize, usize); 16],
    inline_len: usize,
    overflow: Vec<(usize, usize)>,
}

impl SeenBuffers {
    #[inline]
    fn new() -> Self {
        Self { inline: [(0, 0); 16], inline_len: 0, overflow: Vec::new() }
    }

    #[inline]
    fn record(&mut self, buf: &Buffer) {
        let size = reader_step::unique_buffer_size(buf.capacity(), buf.len());
        if size == 0 { return; }
        let base_ptr = buf.data_ptr().as_ptr() as usize;
        for entry in self.inline.iter_mut().take(self.inline_len) {
            if entry.0 == base_ptr {
                entry.1 = reader_step::unique_buffer_size(entry.1, size);
                return;
            }
        }
        if let Some(slot) = self.inline.get_mut(self.inline_len) {
            *slot = (base_ptr, size);
            self.inline_len += 1;
            return;
        }
        for entry in &mut self.overflow {
            if entry.0 == base_ptr {
                entry.1 = reader_step::unique_buffer_size(entry.1, size);
                return;
            }
        }
        self.overflow.push((base_ptr, size));
    }

    fn total_bytes(&self, metadata_bytes: usize) -> usize {
        let sum = self.inline.iter().take(self.inline_len)
            .fold(metadata_bytes, |acc, &(_, bytes)| acc.saturating_add(bytes));
        self.overflow.iter().fold(sum, |acc, &(_, bytes)| acc.saturating_add(bytes))
    }
}

pub fn unique_batch_memory_size(batch: &arrow_array::RecordBatch) -> usize {
    let mut seen = SeenBuffers::new();
    let mut metadata_bytes = std::mem::size_of::<arrow_array::RecordBatch>();
    let mut stack = Vec::new();
    for column in batch.columns() {
        stack.push(column.to_data());
        while let Some(data) = stack.pop() {
            metadata_bytes = metadata_bytes.saturating_add(std::mem::size_of_val(&data));
            if let Some(nulls) = data.nulls() { seen.record(nulls.buffer()); }
            for buf in data.buffers() { seen.record(buf); }
            let (_, _, _, _, _, children) = data.into_parts();
            stack.extend(children);
        }
    }
    seen.total_bytes(metadata_bytes)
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
        point: opened_point, embedded: None, _reservation: caller_charge,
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
        let mut reservation = decode_budget.reserve(layout.full_allocation_bound()?)?;
        let arrow_file = rtdb_format::ipc::ArrowFile::from_inspected_reader(cursor, None, layout).map_err(told)?;
        let file = MetadataFile::read_file(arrow_file).map_err(told)?;
        rtdb_ipc::funded::sole_grant(&mut reservation)?.settle_to(file.stored_bytes())?;
        (Arc::new(file), None, [Some(reservation), None])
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
        key: meta_key.clone(), length, file: file_meta, point: opened_point, embedded: None, _reservation: caller_charge,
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
fn page_buffer(decoder: &PageDecoder, page: usize, bytes: CacheLease) -> Result<Buffer> {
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
pub(in crate::persisted) mod zone_map_tests;

