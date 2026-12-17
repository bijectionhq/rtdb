//! Persisted trie pages and metadata read through a funded storage view.

use std::{collections::{BTreeMap, BTreeSet}, io::Cursor, sync::{Arc, OnceLock}};

use arrow_buffer::Buffer;
use bytes::Bytes;
use rtdb_columnar::{FundedBatch, FundedColumn, from_field};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::{
    batch::EventBatch,
    ipc::{PageDecoder, PageProjection, inspect_file_reserved},
    metadata::{MetadataFile, MetadataNode, OpenedPointDirectory},
    page_directory::PageDirectory,
    run_index::{Membership, PointDirectory, PointNode},
    zone_map::{
        ClosedUnitsFilter, CompiledZoneMapQuery, PageZoneMap, ValidTimeRange, ZoneMapDecision,
        ZoneMapFilter, ZoneMapQuery,
    },
};
use rtdb_format::table_keys::TableSlug;
pub use rtdb_blob::key::ObjectKey;
use rtdb_unit_store::cache::{BufferPool, CacheLease};

use rtdb_value::{error::{Anomaly, Result}, time::EventOp, id::Iid, timestamp::Timestamp};

use rtdb_catalog::CatalogTrie;
use rtdb_format::metadata::iid_path::path_range;
use crate::live::IndexBatch;

fn invalid(code: rtdb_value::error::Code, message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(code, message.to_string())
}

/// One persisted object and its funded page layout for the life of a read.
pub struct PageReader {
    storage: Arc<BufferPool>,
    key: ObjectKey,
    published_size: Option<u64>,
    opened: Option<OpenedLayout>,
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
        self.pages_considered = self.pages_considered.saturating_add(1);
        match decision {
            ZoneMapDecision::MayMatch => {}
            ZoneMapDecision::SkipEmpty => {
                self.pages_skipped = self.pages_skipped.saturating_add(1);
                self.pages_skipped_empty = self.pages_skipped_empty.saturating_add(1);
            }
            ZoneMapDecision::SkipLabelClearance => {
                self.pages_skipped = self.pages_skipped.saturating_add(1);
                self.pages_skipped_label = self.pages_skipped_label.saturating_add(1);
            }
            ZoneMapDecision::SkipValidTime => {
                self.pages_skipped = self.pages_skipped.saturating_add(1);
                self.pages_skipped_valid_time = self.pages_skipped_valid_time.saturating_add(1);
            }
            ZoneMapDecision::SkipAllErased => {
                self.pages_skipped = self.pages_skipped.saturating_add(1);
                self.pages_skipped_erased = self.pages_skipped_erased.saturating_add(1);
            }
        }
    }

    pub fn record_decoded(&mut self) {
        self.pages_decoded = self.pages_decoded.saturating_add(1);
    }
}

/// Evaluates whether a page with an optional [`PageDirectory`] may match the given IFC clearance,
/// valid-time window, and closed erasure units in O(1) time.
///
/// Conservatively returns `true` when `directory` is `None` or lacks `RTDBDIR3` zone maps.
pub fn may_match_zone_map(
    directory: Option<&PageDirectory>,
    page: usize,
    clearance_mask: Option<u64>,
    valid_range: Option<ValidTimeRange>,
    closed_units: &ClosedUnitsFilter<'_>,
) -> bool {
    let Some(directory) = directory else {
        return true;
    };
    let filter = ZoneMapFilter {
        clearance_mask,
        valid_range,
        closed_units: *closed_units,
    };
    directory.may_match_zone_map(page, &filter)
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
    pub fn evaluate_zone_map_query(&self, page: usize, query: &ZoneMapQuery) -> ZoneMapDecision {
        self.directory()
            .map_or(ZoneMapDecision::MayMatch, |dir| dir.evaluate_zone_map_query(page, query))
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
    pub fn may_match_zone_map(
        &self,
        page: usize,
        clearance_mask: Option<u64>,
        valid_range: Option<ValidTimeRange>,
        closed_units: &ClosedUnitsFilter<'_>,
    ) -> bool {
        may_match_zone_map(
            self.directory().map(Arc::as_ref),
            page,
            clearance_mask,
            valid_range,
            closed_units,
        )
    }
    pub fn clear_layout(&mut self) { self.opened = None; }

    pub fn new(storage: &Arc<BufferPool>, key: ObjectKey) -> Self {
        Self { storage: Arc::clone(storage), key, published_size: None, opened: None }
    }

    pub fn for_trie(storage: &Arc<BufferPool>, trie: &CatalogTrie) -> Result<Self> {
        let mut reader = Self::new(storage, trie.data_key());
        reader.published_size = Some(u64::try_from(trie.data_file_size).map_err(|error| invalid(crate::errors::FILE_SIZE, error))?);
        Ok(reader)
    }

    fn with_page_directory(
        mut self, metadata: &MetadataFile, required: bool, memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let mut query_charge = None;
        let Some((directory, decoder)) = metadata.page_directory(|bound| {
            let opening = memory.reserve(bound)?;
            query_charge = Some(Arc::clone(&opening));
            Ok(opening)
        })? else {
            if required { return Err(invalid(crate::errors::PAGE_DIRECTORY, "Published trie lacks its page directory")); }
            return Ok(self);
        };
        if metadata.nodes().iter().any(|node| {
            matches!(node, MetadataNode::Leaf { data_page_index, .. } if *data_page_index >= decoder.page_count())
        }) {
            return Err(invalid(crate::errors::PAGE_DIRECTORY, "Trie metadata names a page outside its directory"));
        }
        let file_size = directory.file_size();
        self.check_directory_length(file_size)?;
        let layout = Arc::new(CachedLayout {
            decoder: Arc::new(decoder), file_size, builder_bound: OnceLock::new(), _reservation: Arc::clone(directory.reservation()),
            _dictionaries: Vec::new(), directory: Some(Arc::new(directory)),
        });
        self.opened = Some(OpenedLayout {
            layout, _opening: query_charge.expect("the directory reserves its layout"),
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
        match &metadata.point {
            Some(point) => self.with_point_directory(&point.directory, Arc::clone(&point.reservation)),
            None => self.with_page_directory(&metadata.file, required, memory),
        }
    }

    fn check_directory_length(&self, file_size: u64) -> Result<()> {
        if self.published_size.is_some_and(|published| published != file_size) {
            return Err(invalid(crate::errors::PAGE_DIRECTORY, "Page directory differs from the published data length"));
        }
        Ok(())
    }

    pub async fn read_page(&self, page: usize, memory: &Arc<MemoryBudget>) -> Result<CacheLease> {
        let opened = self.opened.as_ref().expect("the data file is open");
        let range = opened.layout.decoder.page_range(page)?;
        let bytes = self.storage.scan_known_range(&self.key, opened.layout.file_size, range, memory).await?;
        opened.layout.verify_page(page, &bytes)?;
        Ok(bytes)
    }

    pub async fn open(&mut self, memory: &Arc<MemoryBudget>) -> Result<&OpenedLayout> {
        if self.opened.is_none() {
            let (layout, opening) = self.open_layout(memory).await?;
            self.opened = Some(OpenedLayout { layout, _opening: opening });
        }
        Ok(self.opened.as_ref().expect("the data file is open"))
    }

    pub async fn page_rows(&mut self, page: usize, memory: &Arc<MemoryBudget>) -> Result<usize> {
        self.open(memory).await?;
        let opened = self.opened.as_ref().expect("the data file is open");
        let decoder = &opened.layout.decoder;
        let metadata = self.read_range(decoder.page_metadata_range(page)?, memory).await?;
        decoder.page_rows(page, metadata.as_slice())
    }

    pub async fn decode_event_page(
        &mut self, page: usize, memory: &Arc<MemoryBudget>, projection: DataProjection<'_>, include_builder_bound: bool,
    ) -> Result<(arrow_array::RecordBatch, Arc<MemoryReservation>)> {
        self.storage.record_batch_requested();
        self.open(memory).await?;
        self.decode_opened_event_page(page, memory, projection, include_builder_bound).await
    }

    pub async fn decode_opened_event_page(
        &self, page: usize, memory: &Arc<MemoryBudget>, projection: DataProjection<'_>, include_builder_bound: bool,
    ) -> Result<(arrow_array::RecordBatch, Arc<MemoryReservation>)> {
        let opened = self.opened.as_ref().expect("the data file is open");
        let reader = &opened.layout.decoder;
        let bytes = self.read_page(page, memory).await?;
        let bound = opened.layout.page_decode_bound(page, &bytes, include_builder_bound)?;
        let charged = memory.reserve(bound)?;
        let bytes = page_buffer(bytes);
        let batch = match projection {
            DataProjection::Full => reader.decode_page(page, bytes)?,
            DataProjection::PutColumns(columns) => reader.decode_event_page(page, bytes, columns)?,
        };
        Ok((batch, charged))
    }

    pub async fn decode_scan_page(
        &mut self, page: usize, memory: &Arc<MemoryBudget>, wire: Option<CacheLease>, put_columns: impl FnOnce() -> Vec<String>,
    ) -> Result<Arc<IndexBatch>> {
        self.storage.record_batch_requested();
        self.open(memory).await?;
        let opened = self.opened.as_ref().expect("the data file is open");
        let reader = &opened.layout.decoder;
        let selected = put_columns();
        let wire = match wire {
            Some(wire) => {
                opened.layout.verify_page(page, &wire)?;
                wire
            }
            None => self.read_page(page, memory).await?,
        };
        let bound = opened.layout.page_decode_bound(page, &wire, true)?;
        let projected = match reader.narrow_put_projection(&selected) {
            Some(projection) => decode_projected_page(reader, page, &wire, projection, memory)?,
            None => None,
        };
        let (batch, charged) = if let Some(projected) = projected {
            projected
        } else {
            let charged = memory.reserve(bound)?;
            (reader.decode_page(page, page_buffer(wire))?, charged)
        };
        IndexBatch::from_funded(FundedBatch::admit_transport(batch, charged, None)?, memory)
    }

    pub async fn decode_iid_page(&mut self, page: usize, memory: &Arc<MemoryBudget>, expected_metadata: &[u8]) -> Result<(arrow_array::RecordBatch, Arc<MemoryReservation>)> {
        self.storage.record_batch_requested();
        self.open(memory).await?;
        let opened = self.opened.as_ref().expect("the data file is open");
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
        let tail = file_size.checked_sub(10).ok_or_else(|| invalid(crate::errors::FILE_SIZE, "Arrow file is shorter than its footer"))?;
        let trailer = self.read_range(tail..file_size, memory).await?;
        let length = arrow_footer_length(trailer.as_slice())?;
        let footer = tail.checked_sub(length as u64).ok_or_else(|| invalid(crate::errors::FILE_SIZE, "Arrow footer exceeds its file"))?;
        let bytes = self.read_range(footer..tail, memory).await?;
        let length = bytes.as_slice().len();
        let bound = length.checked_mul(16).and_then(|bytes| bytes.checked_add(65_536))
            .ok_or_else(|| invalid(crate::errors::FILE_LAYOUT_SIZE, "Arrow footer allocation exceeds addressable memory"))?;
        let opening = memory.reserve(bound)?;
        let mut decoder = PageDecoder::from_footer(bytes.as_slice(), footer, None)?;
        let mut dictionaries = Vec::new();
        for index in 0..decoder.dictionary_count() {
            let bytes = self.read_range(decoder.dictionary_range(index)?, memory).await?;
            let bound = decoder.dictionary_bound(index, bytes.as_slice())?;
            dictionaries.push(memory.reserve(bound)?);
            decoder.load_dictionary(index, page_buffer(bytes))?;
        }
        let layout = Arc::new(CachedLayout {
            decoder: Arc::new(decoder), file_size, builder_bound: OnceLock::new(), _reservation: Arc::clone(&opening), _dictionaries: dictionaries, directory: None,
        });
        Ok((layout, opening))
    }
}

pub fn point_cancelled() -> Anomaly { Anomaly::from_code(crate::errors::QUERY_CANCELLED, "Primary point read cancelled") }

pub fn arrow_footer_length(trailer: &[u8]) -> Result<usize> {
    let trailer = trailer.try_into().map_err(|_| invalid(crate::errors::FILE_SIZE, "Arrow footer trailer is truncated"))?;
    arrow_ipc::reader::read_footer_length(trailer).map_err(|error| invalid(crate::errors::FILE_SIZE, error))
}

fn decode_projected_page(
    reader: &PageDecoder, page: usize, wire: &CacheLease, projection: PageProjection<'_>, memory: &Arc<MemoryBudget>,
) -> Result<Option<(arrow_array::RecordBatch, Arc<MemoryReservation>)>> {
    let Some((mut batch, charge)) = reader.decode_projected_page_reserved(page, wire.clone(), projection, |bound| {
        memory.reserve(bound)
    })? else { return Ok(None); };
    if matches!(projection, PageProjection::PutColumns(_)) && batch.get_array_memory_size() > charge.bytes() {
        // Arrow reports the wire owner's full capacity on each slice, even though the lease already funds it.
        let columns = batch.columns().iter().map(|array| {
            Ok(Arc::clone(FundedColumn::admit_transport(Arc::clone(array), Arc::clone(&charge), None)?.array()))
        }).collect::<Result<Vec<_>>>()?;
        batch = arrow_array::RecordBatch::try_new(batch.schema(), columns).map_err(|error| invalid(crate::errors::PAGE_SIZE, error))?;
    }
    Ok(Some((batch, charge)))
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
    let mut file = PageReader::new(storage, trie.data_key());
    let pages = file.open(memory).await?.layout.decoder.page_count();
    for page in 0..pages {
        if cancellation.is_cancelled() { return Err(point_cancelled()); }
        let (batch, _charge) = file.decode_event_page(page, memory, projection, true).await?;
        visit(&EventBatch::new(batch)?)?;
    }
    Ok(())
}

pub struct OpenedTrieMetadata {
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

pub async fn read_point_directory(
    storage: &Arc<BufferPool>, key: &ObjectKey, trie: Option<&CatalogTrie>, memory: &Arc<MemoryBudget>,
) -> Result<Option<(Arc<PointDirectory>, Arc<MemoryReservation>)>> {
    let Some((index, length)) = trie.and_then(|trie| trie.run_index.zip(trie.metadata_file_size)) else { return Ok(None); };
    index.validate_length(length)?;
    let bound = PointDirectory::allocation_bound(index.prefix_length as usize)?;
    let charge = memory.reserve(bound)?;
    let bytes = storage.scan_known_range(key, length, 0..u64::from(index.prefix_length), memory).await?;
    index.verify_prefix(bytes.as_slice(), length)?;
    let point = Arc::new(PointDirectory::decode(bytes.as_slice(), Arc::clone(&charge))?);
    point.statistics_offset(length)?;
    Ok(Some((point, charge)))
}

pub async fn read_metadata(storage: &Arc<BufferPool>, key: ObjectKey, trie: Option<&CatalogTrie>,
    memory: &Arc<MemoryBudget>) -> Result<OpenedTrieMetadata> {
    let length = trie.and_then(|trie| trie.metadata_file_size);
    let index = trie.and_then(|trie| trie.run_index.as_ref());
    let (lease, cache_owned) = match length {
        Some(length) => (storage.scan_known_range(&key, length, 0..length, memory).await?, false),
        None => match storage.get(&key).await {
            Ok(lease) => (lease, true),
            Err(rtdb_blob::error::Error::MemoryLimit { .. }) => (storage.get_or(&key, memory).await?, false),
            Err(error) => return Err(error.into()),
        },
    };
    let measured = lease.as_slice().len() as u64;
    let mut cursor = Cursor::new(lease);
    let (metadata, point, reservation) = if index.is_some() || MetadataFile::has_point_prefix(&mut cursor)? {
        let opened = MetadataFile::read_with_directory_cache(cursor, index.zip(length), memory, |_| None)?;
        (opened.file, opened.point, opened.reservation)
    } else {
        let layout = inspect_file_reserved(&mut cursor, |bytes| memory.reserve(bytes))?;
        let reservation = memory.reserve(layout.full_allocation_bound()?)?;
        let file = if cache_owned {
            rtdb_format::ipc::ArrowFile::from_inspected_buffer(page_buffer(cursor.into_inner()), None, layout)?
        } else {
            rtdb_format::ipc::ArrowFile::from_inspected_reader(cursor, None, layout)?
        };
        (MetadataFile::read_file(file)?, None, reservation)
    };
    let metadata = Arc::new(metadata);
    Ok(OpenedTrieMetadata { length: measured, file: metadata, point, _reservation: reservation })
}

enum PointRoute<'a> {
    Nil,
    IidBranch(&'a [Option<usize>]),
    RecencyBranch(&'a [(Timestamp, usize)]),
    Leaf { page: usize, rows: Option<usize> },
}

impl<'a> From<&'a PointNode> for PointRoute<'a> {
    fn from(node: &'a PointNode) -> Self {
        match node {
            PointNode::Nil => Self::Nil,
            PointNode::IidBranch(children) => Self::IidBranch(children),
            PointNode::RecencyBranch(children) => Self::RecencyBranch(children),
            PointNode::Leaf { page, rows } => Self::Leaf { page: *page, rows: Some(*rows) },
        }
    }
}

impl<'a> From<&'a MetadataNode> for PointRoute<'a> {
    fn from(node: &'a MetadataNode) -> Self {
        match node {
            MetadataNode::Nil => Self::Nil,
            MetadataNode::IidBranch(children) => Self::IidBranch(children),
            MetadataNode::RecencyBranch(children) => Self::RecencyBranch(children),
            MetadataNode::Leaf { data_page_index, .. } => Self::Leaf { page: *data_page_index, rows: None },
        }
    }
}

/// Only the routed leaf's sorted keys are opened. The topology and the block are
/// authenticated under the same metadata object, including on a successor view.
struct MembershipReader {
    key: ObjectKey,
    length: u64,
    point: Arc<PointDirectory>,
}

impl MembershipReader {
    fn new(key: ObjectKey, length: u64, point: &Arc<PointDirectory>) -> Option<Self> {
        point.has_membership().then(|| Self { key, length, point: Arc::clone(point) })
    }

    async fn admits(
        &self, storage: &BufferPool, memory: &Arc<MemoryBudget>, page: usize,
        matches: impl FnOnce(&Membership<'_>) -> bool,
    ) -> Result<bool> {
        let block = self.point.iid_block(page)?.expect("v2 has a block for every leaf");
        let range = block.range();
        if range.is_empty() { return Ok(matches(&block.verify(&[])?)); }
        let lease = storage.scan_known_range(&self.key, self.length, range, memory).await?;
        Ok(matches(&block.verify(lease.as_slice())?))
    }
}

pub struct RoutedPages {
    membership: Option<MembershipReader>,
    pub file: PageReader,
    /// Each data page whose metadata path an admitted IID range meets, with that path's IID bounds and its published row count.
    pub pages: BTreeMap<usize, ((Iid, Iid), Option<usize>)>,
    /// Whether the trie's metadata holds a page index; without one, no page is routed and every page may hold any IID.
    indexed: bool,
    pub(super) branch_depth: usize,
    _compact: Option<(Arc<PointDirectory>, Arc<MemoryReservation>)>,
    _full: Option<OpenedTrieMetadata>,
}

impl RoutedPages {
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

    /// Prunes routed pages in O(1) using a salt-independent [`ZoneMapQuery`] compiled once
    /// against this run's `RTDBDIR3` `zone_map_salt`. Legacy runs without zone maps keep all pages.
    pub fn prune_by_zone_map_query(
        &mut self,
        query: &ZoneMapQuery,
        mut stats: Option<&mut ZoneMapPruningStats>,
    ) -> usize {
        let Some(compiled) = self.file.compile_zone_map_query(query) else {
            if let Some(s) = stats.as_deref_mut() {
                for _ in 0..self.pages.len() {
                    s.record_decision(ZoneMapDecision::MayMatch);
                }
            }
            return 0;
        };
        let mut skipped = 0usize;
        for (page, bounds) in std::mem::take(&mut self.pages) {
            let decision = self.file.evaluate_compiled_zone_map_query(page, &compiled);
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

    /// With no page index, every page may hold a matching IID.
    pub fn is_indexed(&self) -> bool { self.indexed }
}

pub async fn route_pages(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, check_cancelled: impl Fn() -> Result<()>,
    _slug: &TableSlug, trie: &CatalogTrie, admits: impl Fn(Iid, Iid) -> bool,
) -> Result<RoutedPages> {
    let metadata_key = trie.metadata_key();
    let mut file = PageReader::for_trie(storage, trie)?;
    let compact = read_point_directory(storage, &metadata_key, Some(trie), memory).await?;
    let full = match &compact {
        Some((point, charge)) => {
            file = file.with_point_directory(point, Arc::clone(charge))?;
            None
        }
        None => {
            let metadata = read_metadata(storage, metadata_key.clone(), Some(trie), memory).await?;
            file = file.with_metadata(&metadata, trie.metadata_file_size.is_some(), memory)?;
            Some(metadata)
        }
    };
    let point = compact.as_ref().map(|(point, _)| point).or_else(|| full.as_ref().and_then(|full| full.point.as_ref()).map(|point| &point.directory));
    let root = match point {
        Some(point) => point.root_index(),
        None => full.as_ref().and_then(|full| full.file.root_index()),
    };
    let mut pages = BTreeMap::new();
    let mut branch_depth = 0;
    let mut pending = root.map(|root| vec![(root, Vec::<u8>::new())]).unwrap_or_default();
    while let Some((node, path)) = pending.pop() {
        check_cancelled()?;
        let (lower, upper) = path_range(&path)?;
        if !admits(lower, upper) { continue; }
        let node = match point {
            Some(point) => PointRoute::from(&point.nodes()[node]),
            None => PointRoute::from(&full.as_ref().expect("legacy metadata is open").file.nodes()[node]),
        };
        match node {
            PointRoute::Nil => {}
            PointRoute::Leaf { page, rows } => { pages.entry(page).or_insert(((lower, upper), rows)); }
            PointRoute::IidBranch(children) => {
                branch_depth = branch_depth.max(path.len() + 1);
                for (bucket, child) in children.iter().enumerate() {
                    if let Some(child) = child { pending.push((*child, [path.as_slice(), &[bucket as u8]].concat())); }
                }
            },
            PointRoute::RecencyBranch(children) => for (_, child) in children { pending.push((*child, path.clone())); },
        }
    }
    let membership = point.and_then(|point| {
        let length = trie.metadata_file_size.or_else(|| full.as_ref().map(|metadata| metadata.length))?;
        MembershipReader::new(metadata_key, length, point)
    });
    Ok(RoutedPages { membership, file, pages, branch_depth, indexed: root.is_some(), _compact: compact, _full: full })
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
/// ordinal `iids` gives its erase there. With `routed`, only the pages its page index routes a subject to are read, or
/// every page of a trie without one; without, every page is read from the data file's footer alone, its metadata object
/// unread, so a file whose metadata no longer opens is still read. A page that does not open because its key is punctured is counted, not
/// read; a data file whose footer does not open holds no page that opens.
#[doc(hidden)]
pub async fn erased_pages_of(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cancellation: &tokio_util::sync::CancellationToken,
    slug: &TableSlug, trie: &CatalogTrie, subjects: &rtdb_fold_core::erasure::ErasedSubjects, table: &rtdb_value::id::TableRef,
    routed: bool,
) -> Result<ErasedPages> {
    use rtdb_fold_core::erasure::Slot;
    let Some(iids) = subjects.reach(table) else { return Ok(ErasedPages::default()) };
    let unreadable = |error: &rtdb_value::error::Anomaly| error.is(&rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::KeyLost));
    let (mut file, pages) = if routed {
        let RoutedPages { file, pages, indexed, .. } =
            route_pages(storage, memory, || if cancellation.is_cancelled() { Err(point_cancelled()) } else { Ok(()) }, slug, trie, |lower, upper| lower <= upper && iids.range(lower..=upper).next().is_some()).await?;
        (file, indexed.then(|| pages.into_keys().collect::<Vec<usize>>()))
    } else {
        (PageReader::for_trie(storage, trie)?, None)
    };
    let count = match file.open(memory).await {
        Ok(opened) => opened.layout.decoder.page_count(),
        Err(error) if unreadable(&error) => return Ok(ErasedPages::default()),
        Err(error) => return Err(error),
    };
    let mut found = ErasedPages::default();
    for page in pages.unwrap_or_else(|| (0..count).collect()) {
        if cancellation.is_cancelled() { return Err(point_cancelled()); }
        let (batch, _charge) = match file.decode_event_page(page, memory, DataProjection::PutColumns(&[]), true).await {
            Ok(decoded) => decoded,
            Err(error) if unreadable(&error) => { found.sealed_off += 1; continue; }
            Err(error) => return Err(error),
        };
        found.read += 1;
        let events = EventBatch::new(batch)?;
        let page_iids = events.iids()?;
        for row in 0..events.len() {
            let header = events.header(row)?;
            // The erase that masks a version is the marker every reader masks by, and carries no value of it; a version
            // an erase by unit named is held until it is a payload-free tombstone.
            let held = match subjects.slot(table, page_iids.get(row)?, header.system_from, header.version().transaction_version().0, header.ordinal()) {
                Some(Slot::Erased) => header.op != EventOp::Erase,
                Some(Slot::Tombstone) => header.op != EventOp::Erase && header.op != EventOp::Delete,
                None => false,
            };
            if held {
                let range = file.open(memory).await?.layout.decoder.page_range(page)?;
                found.holding.insert(page, range);
                break;
            }
        }
    }
    Ok(found)
}

#[doc(hidden)]
pub struct HeldVersions {
    pub versions: BTreeMap<Iid, BTreeSet<rtdb_fold_core::erasure::EraseMark>>,
    pub pages: usize,
    _memory: Arc<MemoryReservation>,
}

/// The exact held puts of this physical file that carry a closed hold or generation attachment.
/// Reads through the chosen data view without relying on its metadata key.
#[doc(hidden)]
pub async fn held_versions_of(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, _slug: &TableSlug, trie: &CatalogTrie,
    table: &rtdb_value::id::TableRef, units: &[[u8; 32]],
) -> Result<HeldVersions> {
    use rtdb_fold_core::erasure::EraseMark;
    use rtdb_value::error::{FaultKind, Kind};

    let mut found = HeldVersions { versions: BTreeMap::new(), pages: 0, _memory: memory.reserve(0)? };
    let columns: Vec<_> = rtdb_typed::erase::unit_columns(table).iter().map(|column| (*column).to_owned()).collect();
    let mut file = PageReader::for_trie(storage, trie)?;
    let count = match file.open(memory).await {
        Ok(opened) => opened.layout.decoder.page_count(),
        Err(error) if error.is(&Kind::Fault(FaultKind::KeyLost)) => return Ok(found),
        Err(error) => return Err(error),
    };
    for page in 0..count {
        if let (Some(zm), Some(salt)) = (file.zone_map(page), file.zone_map_salt()) {
            if !zm.may_contain_any_erasure_unit(salt, units) {
                continue;
            }
        }
        found.pages += 1;
        let (batch, _charge) = match file.decode_event_page(page, memory, DataProjection::PutColumns(&columns), true).await {
            Ok(decoded) => decoded,
            Err(error) if error.is(&Kind::Fault(FaultKind::KeyLost)) => continue,
            Err(error) => return Err(error),
        };
        let events = EventBatch::new(batch)?;
        for row in 0..events.len() {
            let event = events.borrow_event(row)?;
            if rtdb_catalog::erasure_units_of(table, &event, memory)?.iter().any(|unit| units.contains(&unit.0)) {
                let header = event.header();
                let charge = Arc::get_mut(&mut found._memory).expect("held selection owns its charge");
                charge.grow_to(charge.bytes().saturating_add(128))?;
                found.versions.entry(header.iid).or_default().insert(EraseMark {
                    time: header.system_from, version: header.version().transaction_version().0, ordinal: header.ordinal(),
                });
            }
        }
    }
    Ok(found)
}

/// The selected events and their documents in one persisted trie, in the trie's order.
#[doc(hidden)]
pub async fn trie_events_in(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cancellation: &tokio_util::sync::CancellationToken,
    slug: &TableSlug, trie: &CatalogTrie, selected: super::read_set::EventSelection<'_>, put_columns: Option<&[String]>,
    visit: impl FnMut(super::StoredEvent) -> Result<()>,
) -> Result<()> {
    let routed = route_pages(storage, memory, || if cancellation.is_cancelled() { Err(point_cancelled()) } else { Ok(()) }, slug, trie, |first, last| selected.meets(first, last)).await?;
    visit_routed(routed, memory, cancellation, selected, put_columns, None, visit).await
}

/// Zone-map-pruned variant of [`trie_events_in`]: skips unreadable/out-of-range/erased pages in O(1)
/// before fetching or decompressing their Arrow IPC frames, recording exact skip/decode counts in `stats`.
pub async fn trie_events_in_with_zone_map(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cancellation: &tokio_util::sync::CancellationToken,
    slug: &TableSlug, trie: &CatalogTrie, selected: super::read_set::EventSelection<'_>, put_columns: Option<&[String]>,
    filter: &ZoneMapFilter<'_>, stats: Option<&mut ZoneMapPruningStats>,
    visit: impl FnMut(super::StoredEvent) -> Result<()>,
) -> Result<()> {
    let routed = route_pages(storage, memory, || if cancellation.is_cancelled() { Err(point_cancelled()) } else { Ok(()) }, slug, trie, |first, last| selected.meets(first, last)).await?;
    visit_routed_with_zone_map(routed, memory, cancellation, selected, put_columns, None, Some(filter), stats, visit).await
}

/// Zone-map-pruned variant of [`trie_events_in`] using a salt-independent [`ZoneMapQuery`].
pub async fn trie_events_in_with_zone_map_query(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cancellation: &tokio_util::sync::CancellationToken,
    slug: &TableSlug, trie: &CatalogTrie, selected: super::read_set::EventSelection<'_>, put_columns: Option<&[String]>,
    query: &ZoneMapQuery, stats: Option<&mut ZoneMapPruningStats>,
    visit: impl FnMut(super::StoredEvent) -> Result<()>,
) -> Result<()> {
    let routed = route_pages(storage, memory, || if cancellation.is_cancelled() { Err(point_cancelled()) } else { Ok(()) }, slug, trie, |first, last| selected.meets(first, last)).await?;
    visit_routed_with_zone_map_query(routed, memory, cancellation, selected, put_columns, None, Some(query), stats, visit).await
}

pub(super) async fn visit_routed(
    routed: RoutedPages, memory: &Arc<MemoryBudget>, cancellation: &tokio_util::sync::CancellationToken,
    selected: super::read_set::EventSelection<'_>, put_columns: Option<&[String]>,
    learning: Option<&mut super::point_routes::Learning>, visit: impl FnMut(super::StoredEvent) -> Result<()>,
) -> Result<()> {
    visit_routed_with_zone_map(routed, memory, cancellation, selected, put_columns, learning, None, None, visit).await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn visit_routed_with_zone_map_query(
    mut routed: RoutedPages, memory: &Arc<MemoryBudget>, cancellation: &tokio_util::sync::CancellationToken,
    selected: super::read_set::EventSelection<'_>, put_columns: Option<&[String]>,
    learning: Option<&mut super::point_routes::Learning>,
    zone_map_query: Option<&ZoneMapQuery>,
    mut stats: Option<&mut ZoneMapPruningStats>,
    visit: impl FnMut(super::StoredEvent) -> Result<()>,
) -> Result<()> {
    if let Some(query) = zone_map_query {
        routed.prune_by_zone_map_query(query, stats.as_deref_mut());
    }
    visit_routed_with_zone_map(routed, memory, cancellation, selected, put_columns, learning, None, stats, visit).await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn visit_routed_with_zone_map(
    routed: RoutedPages, memory: &Arc<MemoryBudget>, cancellation: &tokio_util::sync::CancellationToken,
    selected: super::read_set::EventSelection<'_>, put_columns: Option<&[String]>,
    mut learning: Option<&mut super::point_routes::Learning>,
    zone_map_filter: Option<&ZoneMapFilter<'_>>,
    mut stats: Option<&mut ZoneMapPruningStats>,
    mut visit: impl FnMut(super::StoredEvent) -> Result<()>,
) -> Result<()> {
    use super::read_set::EventSelection;
    let mut routed = routed;
    if let Some(filter) = zone_map_filter {
        routed.prune_by_zone_map(filter, stats.as_deref_mut());
    }
    let points = match selected {
        EventSelection::Span(lo, hi) => lo == hi,
        EventSelection::Selected(_) => true,
    };
    if points && routed.membership.is_some() {
        let mut evidence = learning.take();
        let check = || if cancellation.is_cancelled() { Err(point_cancelled()) } else { Ok(()) };
        routed.retain_matching(memory, check, |block| {
            if let Some(route) = &mut evidence { route.observe_block(block); }
            match selected {
                EventSelection::Span(lo, hi) => block.meets(lo, hi),
                EventSelection::Selected(keys) => block.intersects(keys),
            }
        }).await?;
    }
    let RoutedPages { mut file, pages, .. } = routed;
    if pages.is_empty() { return Ok(()); }
    file.open(memory).await?;
    let projection = put_columns.map_or(DataProjection::Full, DataProjection::PutColumns);
    for (page, (_, rows)) in pages {
        if cancellation.is_cancelled() { return Err(point_cancelled()); }
        if let Some(s) = stats.as_deref_mut() {
            s.record_decoded();
        }
        let (batch, _charge) = file.decode_event_page(page, memory, projection, true).await?;
        let events = EventBatch::new(batch)?;
        if rows.is_some_and(|count| count != events.len()) {
            return Err(invalid(crate::errors::PAGE_DIRECTORY, "Data page differs from its published row count"));
        }
        let iids = events.iids()?;
        for row in 0..events.len() {
            let iid = iids.get(row)?;
            if let Some(route) = &mut learning { route.observe(iid); }
            if selected.meets(iid, iid) { visit(events.read_event(row)?)?; }
        }
    }
    Ok(())
}

/// The events of each page of one persisted trie whose leaf statistics `admits`, read from its sealed metadata: a read
/// selecting by a column's values rather than by IID decrypts the metadata and skips every page it rules out.
pub(crate) async fn trie_events_admitted(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cancellation: &tokio_util::sync::CancellationToken,
    _slug: &TableSlug, trie: &CatalogTrie, admits: impl Fn(&rtdb_format::metadata::LeafStatistics<'_>) -> bool,
    mut visit: impl FnMut(super::StoredEvent) -> Result<()>,
) -> Result<()> {
    let metadata = read_metadata(storage, trie.metadata_key(), Some(trie), memory).await?;
    let mut pages = BTreeSet::new();
    for node in metadata.file.nodes() {
        if let MetadataNode::Leaf { data_page_index, columns } = node && admits(&columns.statistics()?) {
            pages.insert(*data_page_index);
        }
    }
    if pages.is_empty() { return Ok(()); }
    let mut file = PageReader::for_trie(storage, trie)?.with_metadata(&metadata, trie.metadata_file_size.is_some(), memory)?;
    file.open(memory).await?;
    for page in pages {
        if cancellation.is_cancelled() { return Err(point_cancelled()); }
        let (batch, _charge) = file.decode_event_page(page, memory, DataProjection::Full, true).await?;
        let events = EventBatch::new(batch)?;
        for row in 0..events.len() { visit(events.read_event(row)?)?; }
    }
    Ok(())
}

/// One persisted trie opened for a key-ordered read: each data page with the `_id` byte bounds and the IID bounds its
/// sealed metadata records, read one page at a time so that the pages of several tries interleave.
pub(crate) struct KeyedTrie {
    membership: Option<MembershipReader>,
    file: PageReader,
    pub(crate) pages: Vec<KeyedPage>,
    _metadata: OpenedTrieMetadata,
}

/// One data page's bounds; `None` where its statistics record none, so that it may hold any key or any IID.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct KeyedPage {
    pub(crate) page: usize,
    pub(crate) keys: Option<(Vec<u8>, Vec<u8>)>,
    pub(crate) iids: Option<(Iid, Iid)>,
    pub(crate) max_system_from: Option<Timestamp>,
}

impl KeyedPage {
    /// The bounds of a page several leaves route to, which holds every leaf's rows.
    fn widen(&mut self, other: &KeyedPage) {
        self.keys = self.keys.take().zip(other.keys.clone())
            .map(|((min, max), (other_min, other_max))| (min.min(other_min), max.max(other_max)));
        self.iids = self.iids.zip(other.iids)
            .map(|((min, max), (other_min, other_max))| (min.min(other_min), max.max(other_max)));
        self.max_system_from = self.max_system_from.zip(other.max_system_from)
            .map(|(left, right)| left.max(right));
    }
}

impl KeyedTrie {
    pub(crate) async fn open(
        storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, _slug: &TableSlug, trie: &CatalogTrie,
    ) -> Result<Self> {
        let metadata = read_metadata(storage, trie.metadata_key(), Some(trie), memory).await?;
        let mut pages = BTreeMap::<usize, KeyedPage>::new();
        for node in metadata.file.nodes() {
            let MetadataNode::Leaf { data_page_index, columns } = node else { continue };
            let statistics = columns.statistics()?;
            let keys = statistics.root_column("_id").and_then(|column| column.byte_bounds())
                .map(|(min, max)| (min.to_vec(), max.to_vec()));
            let iids = statistics.root_column("_iid").and_then(|column| column.byte_bounds())
                .and_then(|(min, max)| Some((Iid(min.try_into().ok()?), Iid(max.try_into().ok()?))));
            let max_system_from = statistics.root_column("_system_from").and_then(|column| column.max_timestamp());
            let leaf = KeyedPage { page: *data_page_index, keys, iids, max_system_from };
            pages.entry(*data_page_index).and_modify(|page| page.widen(&leaf)).or_insert(leaf);
        }
        let file = PageReader::for_trie(storage, trie)?.with_metadata(&metadata, trie.metadata_file_size.is_some(), memory)?;
        let membership = metadata.point.as_ref()
            .and_then(|point| MembershipReader::new(trie.metadata_key(), metadata.length, &point.directory));
        Ok(Self { membership, file, pages: pages.into_values().collect(), _metadata: metadata })
    }

    pub(super) async fn admits_points(&self, page: usize, keys: &[Iid], memory: &Arc<MemoryBudget>) -> Result<bool> {
        let Some(reader) = &self.membership else { return Ok(true); };
        reader.admits(self.file.storage(), memory, page, |block| block.intersects(keys)).await
    }

    pub(crate) async fn page_rows(&mut self, page: usize, memory: &Arc<MemoryBudget>) -> Result<usize> {
        self.file.page_rows(page, memory).await
    }

    /// Every event of `page`, its documents narrowed to `put_columns` where given.
    pub(crate) async fn events(
        &mut self, page: usize, memory: &Arc<MemoryBudget>, put_columns: Option<&[String]>,
    ) -> Result<Vec<super::StoredEvent>> {
        let (events, _charge) = self.event_page(page, memory, put_columns).await?;
        (0..events.len()).map(|row| events.read_event(row)).collect()
    }

    pub(crate) async fn event_page(
        &mut self, page: usize, memory: &Arc<MemoryBudget>, put_columns: Option<&[String]>,
    ) -> Result<(EventBatch, Arc<MemoryReservation>)> {
        let projection = put_columns.map_or(DataProjection::Full, DataProjection::PutColumns);
        let (batch, charge) = self.file.decode_event_page(page, memory, projection, true).await?;
        Ok((EventBatch::new(batch)?, charge))
    }

    pub(crate) fn directory(&self) -> Option<&Arc<PageDirectory>> {
        self.file.opened().and_then(|opened| opened.layout.directory.as_ref())
    }

    #[allow(dead_code)]
    pub(crate) fn evaluate_zone_map(&self, page: usize, filter: &ZoneMapFilter<'_>) -> ZoneMapDecision {
        self.file.evaluate_zone_map(page, filter)
    }

    pub(crate) fn compile_zone_map_query(&self, query: &ZoneMapQuery) -> Option<CompiledZoneMapQuery> {
        self.file.compile_zone_map_query(query)
    }

    #[allow(dead_code)]
    pub(crate) fn evaluate_zone_map_query(&self, page: usize, query: &ZoneMapQuery) -> ZoneMapDecision {
        self.file.evaluate_zone_map_query(page, query)
    }

    pub(crate) fn evaluate_compiled_zone_map_query(
        &self,
        page: usize,
        compiled: &CompiledZoneMapQuery,
    ) -> ZoneMapDecision {
        self.file.evaluate_compiled_zone_map_query(page, compiled)
    }

    #[allow(dead_code)]
    pub(crate) fn prune_by_zone_map_query(
        &mut self,
        query: &ZoneMapQuery,
        mut stats: Option<&mut ZoneMapPruningStats>,
    ) -> usize {
        let Some(compiled) = self.file.compile_zone_map_query(query) else {
            if let Some(s) = stats.as_deref_mut() {
                for _ in 0..self.pages.len() {
                    s.record_decision(ZoneMapDecision::MayMatch);
                }
            }
            return 0;
        };
        let before = self.pages.len();
        let mut kept = Vec::with_capacity(before);
        for page in std::mem::take(&mut self.pages) {
            let decision = self.file.evaluate_compiled_zone_map_query(page.page, &compiled);
            if let Some(s) = stats.as_deref_mut() {
                s.record_decision(decision);
            }
            if decision.may_match() {
                kept.push(page);
            }
        }
        let skipped = before - kept.len();
        self.pages = kept;
        skipped
    }

    pub(crate) fn prune_by_zone_map(
        &mut self,
        filter: &ZoneMapFilter<'_>,
        mut stats: Option<&mut ZoneMapPruningStats>,
    ) -> usize {
        let before = self.pages.len();
        let mut kept = Vec::with_capacity(before);
        for page in std::mem::take(&mut self.pages) {
            let decision = self.file.evaluate_zone_map(page.page, filter);
            if let Some(s) = stats.as_deref_mut() {
                s.record_decision(decision);
            }
            if decision.may_match() {
                kept.push(page);
            }
        }
        let skipped = before - kept.len();
        self.pages = kept;
        skipped
    }
}

/// Zero-overhead audit sink trait for persisted and live row reads.
///
/// Normal reads instantiate [`NoAudit`], a zero-sized type with `ENABLED = false`, allowing LLVM
/// to eliminate all audit leaf hashing and proof capture at compile time.
pub trait AuditSink: Send {
    const ENABLED: bool;

    #[inline(always)]
    fn record_persisted_row(
        &mut self,
        _trie: &CatalogTrie,
        _directory: Option<&PageDirectory>,
        _page: usize,
        _row_index: u32,
        _header: rtdb_value::time::EventHeader,
        _page_leaves: &[rtdb_history::merkle::Hash],
    ) -> Result<()> {
        Ok(())
    }

    #[inline(always)]
    fn record_live_row(
        &mut self,
        _header: rtdb_value::time::EventHeader,
        _row_index: u32,
        _canonical_bytes: Vec<u8>,
    ) -> Result<()> {
        Ok(())
    }
}

/// Zero-sized no-op [`AuditSink`] used on all non-audited reads.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoAudit;

impl AuditSink for NoAudit {
    const ENABLED: bool = false;
}

/// Captured persisted-row proof material recorded by [`AuditCollector`] during an opt-in audited read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CapturedPersistedAudit {
    pub data_object: rtdb_value::object::ObjectName,
    pub page_index: u32,
    pub row_index: u32,
    pub proof_parts: rtdb_format::page_directory::PageAuditProofParts,
}

/// Captured live-row proof material recorded by [`AuditCollector`] during an opt-in audited read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CapturedLiveAudit {
    pub row_index: u32,
    pub canonical_bytes: Vec<u8>,
}

/// Audit sink active ONLY when `require_audit_proof = true`.
#[derive(Clone, Debug, Default)]
pub struct AuditCollector {
    pub persisted: BTreeMap<(Iid, u64, Timestamp), CapturedPersistedAudit>,
    pub live: BTreeMap<(Iid, u64, Timestamp), CapturedLiveAudit>,
}

impl AuditSink for AuditCollector {
    const ENABLED: bool = true;

    fn record_persisted_row(
        &mut self,
        trie: &CatalogTrie,
        directory: Option<&PageDirectory>,
        page: usize,
        row_index: u32,
        header: rtdb_value::time::EventHeader,
        page_leaves: &[rtdb_history::merkle::Hash],
    ) -> Result<()> {
        let Some(directory) = directory else { return Ok(()); };
        let Some(proof_parts) = directory.page_audit_proof(page, page_leaves, row_index)? else {
            return Ok(());
        };
        let page_index = u32::try_from(page)
            .map_err(|_| invalid(crate::errors::PAGE_DIRECTORY, "Audit page index exceeds u32"))?;
        let version = header.version().transaction_version().0.max(0) as u64;
        self.persisted.insert(
            (header.iid, version, header.system_from),
            CapturedPersistedAudit {
                data_object: trie.data.name,
                page_index,
                row_index,
                proof_parts,
            },
        );
        Ok(())
    }

    fn record_live_row(
        &mut self,
        header: rtdb_value::time::EventHeader,
        row_index: u32,
        canonical_bytes: Vec<u8>,
    ) -> Result<()> {
        let version = header.version().transaction_version().0.max(0) as u64;
        self.live.insert(
            (header.iid, version, header.system_from),
            CapturedLiveAudit { row_index, canonical_bytes },
        );
        Ok(())
    }
}

/// The event with the greatest IID at or below `target` in one persisted trie, reading pages from the highest down.
pub(crate) async fn trie_predecessor(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cancellation: &tokio_util::sync::CancellationToken,
    slug: &TableSlug, trie: &CatalogTrie, target: Iid,
) -> Result<Option<super::StoredEvent>> {
    let routed = route_pages(storage, memory, || if cancellation.is_cancelled() { Err(point_cancelled()) } else { Ok(()) }, slug, trie, |first, _| first <= target).await?;
    let RoutedPages { mut file, pages, .. } = routed;
    let mut pages: Vec<_> = pages.into_iter().map(|(page, ((lower, _), _))| (lower, page)).collect();
    pages.sort_unstable_by(|left, right| right.cmp(left));
    if pages.is_empty() { return Ok(None); }
    file.open(memory).await?;
    for (_, page) in pages {
        if cancellation.is_cancelled() { return Err(point_cancelled()); }
        let (batch, _charge) = file.decode_event_page(page, memory, DataProjection::Full, true).await?;
        let events = EventBatch::new(batch)?;
        let iids = events.iids()?;
        let mut best: Option<(Iid, usize)> = None;
        for row in 0..events.len() {
            let iid = iids.get(row)?;
            if iid <= target && best.is_none_or(|(found, _)| iid > found) { best = Some((iid, row)); }
        }
        if let Some((_, row)) = best { return events.read_event(row).map(Some); }
    }
    Ok(None)
}



pub fn page_buffer(bytes: CacheLease) -> Buffer {
    // A cached page must release the rest of a whole object when the query is done reading it.
    if bytes.is_partial_allocation() { Buffer::from(bytes.as_slice().to_vec()) }
    else { Buffer::from(Bytes::from_owner(bytes)) }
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
    pub fn cached_builder_bound(&self) -> Option<Option<usize>> { self.builder_bound.get().copied() }

    fn verify_page(&self, page: usize, bytes: &CacheLease) -> Result<()> {
        if let Some(directory) = &self.directory { directory.verify(page, bytes.as_slice())?; }
        Ok(())
    }

    pub fn page_decode_bound(&self, page: usize, wire: &CacheLease, include_builder_bound: bool) -> Result<usize> {
        let bound = self.decoder.page_bound(page, wire.as_slice())?;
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
            let schema_bytes = from_field(field)?
                .retained_bytes()?
                .checked_mul(4)
                .and_then(|bytes| bytes.checked_add(4096))
                .ok_or_else(|| invalid(crate::errors::PAGE_SIZE, "Arrow schema allocation bound overflow"))?;
            bound.checked_add(schema_bytes)
                .ok_or_else(|| invalid(crate::errors::PAGE_SIZE, "Arrow schema allocation bound overflow"))
        })
    }
}

#[cfg(test)]
mod audit_sink_tests {
    use super::*;

    #[test]
    fn no_audit_is_zero_sized_and_disabled() {
        assert_eq!(std::mem::size_of::<NoAudit>(), 0);
        assert!(!NoAudit::ENABLED);
        assert!(AuditCollector::ENABLED);
    }

    #[tokio::test]
    async fn zone_map_pruning_skips_unreadable_and_out_of_window_pages_with_zero_decodes() {
        use rtdb_catalog::{proto::publication, sealed_under};
        use rtdb_format::{
            batch::build_event_batch,
            event::{StoredEvent, StoredOperation},
            ipc::{pages::ARROW_FILE, write_file},
            metadata::MetadataBuilder,
            table_keys::TrieKey,
            zone_map::{ClosedUnitsFilter, ValidTimeRange, ZoneMapFilter, derive_zone_map_salt, label_bit, label_mask},
        };
        use rtdb_unit_store::unit_name::UnitName;
        use rtdb_value::{
            id::StatsSeed,
            object::PhysicalObjectName,
            ordered::StructFields,
            time::Interval,
            unit_digest::UnitDigest,
            value::Value,
        };

        let store_backend = rtdb_unit_store::memory::writer();
        let storage = Arc::new(BufferPool::new(store_backend, 8 << 20, rtdb_effects::system::monotonic()));
        let memory = MemoryBudget::new(16 << 20);
        let cancel = tokio_util::sync::CancellationToken::new();
        let slug = TableSlug::for_oid(1);

        let make_ev = |id: u8, valid: (i64, i64), label: &[u8], unit: &[u8]| StoredEvent {
            admission: None,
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
        let data_bytes = write_file(&batches[0].schema(), &batches).unwrap();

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
                let meta_bytes = metadata.with_page_directory(&dir).unwrap().write().unwrap();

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
                    trie_key: Some(TrieKey::l0(rtdb_value::coord::Version(1)).unwrap().to_string()),
                    ..Default::default()
                };
                CatalogTrie::published(&desc).unwrap()
            }
        };

        let trie_v3 = build_trie(10, true).await;
        let trie_v1 = build_trie(20, false).await;

        // 1. Unreadable clearance (zero intersection) skips all 4 pages with 0 decodes!
        let mut stats = ZoneMapPruningStats::default();
        let mut seen = Vec::new();
        trie_events_in_with_zone_map(
            &storage, &memory, &cancel, &slug, &trie_v3,
            super::super::read_set::EventSelection::Span(Iid::MIN, Iid::MAX),
            None,
            &ZoneMapFilter::unrestricted().with_clearance(0),
            Some(&mut stats),
            |ev| { seen.push(ev.iid); Ok(()) },
        ).await.unwrap();
        assert!(seen.is_empty());
        assert_eq!(stats.pages_considered, 4);
        assert_eq!(stats.pages_skipped, 4);
        assert_eq!(stats.pages_skipped_label, 4);
        assert_eq!(stats.pages_decoded, 0);

        // 2. Single-label clearance hits only matching page(s) and decodes zero unrelated pages.
        let mut stats = ZoneMapPruningStats::default();
        let mut seen = Vec::new();
        let clearance_b = label_bit(&zm_salt, b"tenant-b");
        trie_events_in_with_zone_map(
            &storage, &memory, &cancel, &slug, &trie_v3,
            super::super::read_set::EventSelection::Span(Iid::MIN, Iid::MAX),
            None,
            &ZoneMapFilter::unrestricted().with_clearance(clearance_b),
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
        let closed = [UnitDigest::of(b"unit-a").0, UnitDigest::of(b"unit-d").0];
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
            &ZoneMapFilter::unrestricted().with_clearance(0).with_valid_range(ValidTimeRange::half_open(0, 1).unwrap()),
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
            UnitDigest::of(b"unit-a").0,
            UnitDigest::of(b"unit-b").0,
            UnitDigest::of(b"unit-c").0,
            UnitDigest::of(b"unit-d").0,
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
                .with_clearance(c_mask)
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
                let valid_ok = q_range.intersects(ev.valid_time.lower().0, ev.valid_time.upper().0);
                let label_ok = chosen_labels.contains(&all_labels[idx]);
                let unit_open = !closed_u.contains(&all_units[idx]);
                if valid_ok && label_ok && unit_open {
                    assert!(pruned_iids.contains(&ev.iid), "FALSE NEGATIVE for page {idx}");
                }
            }
        }
        assert!(total_skipped > 0);
    }
}

