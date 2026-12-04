//! Persisted trie pages and metadata read through a funded storage view.

use std::{collections::{BTreeMap, BTreeSet}, io::Cursor, sync::{Arc, OnceLock}};

use arrow_buffer::Buffer;
use bytes::Bytes;
use rtdb_columnar::{MemoryBudget, MemoryReservation, OwnedBatch, estimate_builder_bytes, from_field};
use rtdb_format::{data::EventBatch, ipc::{PageDecoder, PageProjection, inspect_file_reserved}, metadata::{MetadataFile, MetadataNode, OpenedPointDirectory}, page_directory::PageDirectory, run_index::{PointDirectory, PointNode}};
use rtdb_types::object_keys::TableSlug;
use rtdb_storage::{FrameRange, ObjectKey, ReadPriority, cache::{BufferPool, CacheLease, Cached, View}};
use rtdb_types::{Anomaly, EventHeader, EventOp, Iid, Result, Timestamp};

use crate::{CatalogTrie, IndexBatch};

fn invalid(code: &str, message: impl std::fmt::Display) -> Anomaly {
    Anomaly::incorrect(format!("rtdb.query/{code}"), message.to_string())
}

/// One persisted object and its funded page layout for the life of a read.
pub struct PageReader {
    storage: Arc<BufferPool>,
    key: ObjectKey,
    published_size: Option<u64>,
    publication: Option<VersionedFile>,
    opened: Option<OpenedLayout>,
}

struct VersionedFile {
    version: rtdb_types::PhysicalObjectVersion,
    view_key: ObjectKey,
}

impl VersionedFile {
    fn for_key(storage: &BufferPool, key: &ObjectKey, published: Option<&rtdb_format::log::proto::PublishedObjectVersion>) -> Result<Option<Self>> {
        let Some(version) = published.and_then(|version| version.physical_version()) else { return Ok(None) };
        if !rtdb_storage::provider_publication::of(storage.object_store().as_ref()).s3_publication_address(key).is_some_and(|(namespace, key)| {
            namespace == version.namespace && key == version.key
        }) {
            return Ok(None);
        }
        Ok(Some(Self { view_key: storage.versioned_view_key(key, &version)?, version }))
    }
}

pub struct OpenedLayout {
    pub layout: Arc<CachedLayout>,
    _opening: Arc<MemoryReservation>,
    whole: Option<CacheLease>,
}

impl OpenedLayout {
    pub fn whole(&self) -> Option<&CacheLease> { self.whole.as_ref() }
}

#[derive(Clone, Copy)]
pub enum DataProjection<'a> {
    Full,
    PutColumns(&'a [String]),
}

impl PageReader {
    pub fn storage(&self) -> &BufferPool { &self.storage }
    pub fn key(&self) -> &ObjectKey { &self.key }
    pub fn opened(&self) -> Option<&OpenedLayout> { self.opened.as_ref() }
    pub fn clear_layout(&mut self) { self.opened = None; }
    pub fn version(&self) -> Option<&rtdb_types::PhysicalObjectVersion> {
        self.publication.as_ref().map(|file| &file.version)
    }

    pub fn new(storage: &Arc<BufferPool>, key: ObjectKey) -> Self {
        Self { storage: Arc::clone(storage), key, published_size: None, publication: None, opened: None }
    }

    pub fn for_trie(storage: &Arc<BufferPool>, slug: &TableSlug, trie: &CatalogTrie) -> Result<Self> {
        let mut reader = Self::new(storage, trie.data_key(slug)?);
        reader.publication = VersionedFile::for_key(storage, &reader.key, trie.published_files.as_ref().and_then(|files| files.data.as_ref()))?;
        reader.published_size = Some(u64::try_from(trie.data_file_size).map_err(|error| invalid("file-size", error))?);
        Ok(reader)
    }

    fn with_page_directory(
        mut self, metadata: &MetadataFile, required: bool, memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        if let Some(layout) = self.storage.view::<CachedLayout>(self.view_key(), View::Layout)
            && layout.directory.is_some()
        {
            self.check_directory_length(layout.file_size)?;
            let opening = memory.reserve(layout._reservation.bytes())?;
            self.opened = Some(OpenedLayout { layout, _opening: opening, whole: None });
            return Ok(self);
        }
        let mut query_charge = None;
        let mut shared = false;
        let Some((directory, decoder)) = metadata.page_directory(|bound| {
            let opening = memory.reserve(bound)?;
            let reservation = self.storage.admit(bound);
            shared = reservation.is_some();
            let reservation = reservation.unwrap_or_else(|| Arc::clone(&opening));
            query_charge = Some(opening);
            Ok(reservation)
        })? else {
            if required { return Err(invalid("page-directory", "Published trie lacks its page directory")); }
            return Ok(self);
        };
        if metadata.nodes().iter().any(|node| {
            matches!(node, MetadataNode::Leaf { data_page_index, .. } if *data_page_index >= decoder.page_count())
        }) {
            return Err(invalid("page-directory", "Trie metadata names a page outside its directory"));
        }
        let file_size = directory.file_size();
        self.check_directory_length(file_size)?;
        let layout = Arc::new(CachedLayout {
            decoder: Arc::new(decoder), file_size, builder_bound: OnceLock::new(), _reservation: Arc::clone(directory.reservation()),
            _dictionaries: Vec::new(), directory: Some(Arc::new(directory)),
        });
        if shared { self.storage.insert_view(self.view_key(), View::Layout, Arc::clone(&layout)); }
        self.opened = Some(OpenedLayout {
            layout, _opening: query_charge.expect("the directory reserves its layout"), whole: None,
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
        self.opened = Some(OpenedLayout { layout, _opening: opening, whole: None });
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
            return Err(invalid("page-directory", "Page directory differs from the published data length"));
        }
        Ok(())
    }

    pub async fn read_page(&self, page: usize, priority: ReadPriority, memory: &Arc<MemoryBudget>) -> Result<CacheLease> {
        let opened = self.opened.as_ref().expect("the data file is open");
        let range = opened.layout.decoder.page_range(page)?;
        let bytes = match &opened.whole {
            Some(whole) => self.read_range(Some(whole), range, memory).await?,
            None => {
                let version = self.publication.as_ref().map(|publication| &publication.version);
                if let Some(directory) = &opened.layout.directory {
                    let frame = FrameRange { range, digest: directory.digest(page)? };
                    self.storage.scan_frame(&self.key, opened.layout.file_size, version, frame, priority, memory).await?
                } else {
                    self.storage.scan_known_range(&self.key, opened.layout.file_size, version, range, priority, memory).await?
                }
            }
        };
        opened.layout.verify_page(page, &bytes)?;
        Ok(bytes)
    }

    pub fn view_key(&self) -> &ObjectKey {
        self.publication.as_ref().map_or(&self.key, |publication| &publication.view_key)
    }

    pub async fn open(&mut self, memory: &Arc<MemoryBudget>) -> Result<&OpenedLayout> {
        if self.opened.is_none() {
            let whole = if self.storage.object_store().reserved_reads().supports_scan_ranges(&self.key) {
                None
            } else {
                Some(match (&self.publication, self.published_size) {
                    (Some(publication), Some(size)) => self.storage.scan_versioned_range(
                        &self.key, &publication.version, size, 0..size, memory).await?,
                    _ => self.storage.get_or(&self.key, memory).await?,
                })
            };
            let (layout, opening) = self.open_layout(whole.as_ref(), memory).await?;
            self.opened = Some(OpenedLayout { layout, _opening: opening, whole });
        }
        Ok(self.opened.as_ref().expect("the data file is open"))
    }

    pub fn open_cached_layout(&mut self, memory: &Arc<MemoryBudget>) -> bool {
        if self.opened.is_some() { return true; }
        if !self.storage.object_store().reserved_reads().supports_scan_ranges(&self.key) { return false; }
        let Some(layout) = self.storage.view::<CachedLayout>(self.view_key(), View::Layout) else { return false; };
        let Some(opening) = memory.try_reserve(layout._reservation.bytes()) else { return false; };
        self.opened = Some(OpenedLayout { layout, _opening: opening, whole: None });
        true
    }

    pub async fn page_rows(&mut self, page: usize, memory: &Arc<MemoryBudget>) -> Result<usize> {
        self.open(memory).await?;
        let opened = self.opened.as_ref().expect("the data file is open");
        let decoder = &opened.layout.decoder;
        let metadata = self.read_range(opened.whole.as_ref(), decoder.page_metadata_range(page)?, memory).await?;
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
        let bytes = self.read_page(page, ReadPriority::Interactive, memory).await?;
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
    ) -> Result<(Arc<IndexBatch>, Option<Arc<MemoryReservation>>)> {
        self.storage.record_batch_requested();
        self.open(memory).await?;
        let opened = self.opened.as_ref().expect("the data file is open");
        let reader = &opened.layout.decoder;
        let selected = put_columns();
        if wire.is_none() && let Some(projection) = reader.narrow_put_projection(&selected)
            && let Some((batch, charged)) = self.project_scan_ranges(page, projection, memory).await?
        {
            return Ok((IndexBatch::from_owned(OwnedBatch::with_reservation(batch, charged)?)?, None));
        }
        let wire = match wire {
            Some(wire) => {
                opened.layout.verify_page(page, &wire)?;
                wire
            }
            None => self.read_page(page, ReadPriority::Scan, memory).await?,
        };
        let bound = opened.layout.page_decode_bound(page, &wire, true)?;
        let wire = match self.decode_admitted_page(page, wire, bound, memory)? {
            Ok((batch, charged)) => return Ok((batch, Some(charged))),
            Err(wire) => wire,
        };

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
        Ok((IndexBatch::from_owned(OwnedBatch::with_reservation(batch, charged)?)?, None))
    }

    pub async fn project_scan_ranges(
        &self, page: usize, projection: PageProjection<'_>, memory: &Arc<MemoryBudget>,
    ) -> Result<Option<(arrow_array::RecordBatch, Arc<MemoryReservation>)>> {
        let opened = self.opened.as_ref().expect("the data file is open");
        let Some(alignment) = self.projectable_alignment(page) else { return Ok(None); };
        let reader = &opened.layout.decoder;
        let page_range = reader.page_range(page)?;
        let metadata_range = reader.page_metadata_range(page)?;
        let metadata = self.read_range(None, metadata_range.clone(), memory).await?;
        let Some(plan) = reader.plan_projected_page(page, metadata.as_slice(), projection, memory)? else { return Ok(None); };
        let ranges = plan.ranges().cloned().collect::<Vec<_>>();
        let mut groups = Vec::<(std::ops::Range<u64>, std::ops::Range<usize>)>::new();
        for (index, range) in ranges.iter().enumerate() {
            if let Some((span, members)) = groups.last_mut()
                && span.end.div_ceil(alignment) >= range.start / alignment
                && span.start <= range.start
            {
                span.end = span.end.max(range.end);
                members.end = index + 1;
            } else {
                groups.push((range.clone(), index..index + 1));
            }
        }
        let frames = |range: &std::ops::Range<u64>| range.end.div_ceil(alignment) - range.start / alignment;
        let estimated = frames(&metadata_range) + groups.iter().map(|(range, _)| frames(range) + 1).sum::<u64>();
        if estimated >= frames(&page_range) { return Ok(None); }
        let Some(body_charge) = memory.try_reserve(plan.body_length()) else { return Ok(None); };
        let mut body = vec![0; plan.body_length()];
        for (range, members) in groups {
            let bytes = self.read_range(None, range.clone(), memory).await?;
            for index in members {
                let selected = &ranges[index];
                let start = usize::try_from(selected.start - range.start).map_err(|error| invalid("page-range", error))?;
                let end = usize::try_from(selected.end - range.start).map_err(|error| invalid("page-range", error))?;
                let buffer = bytes.as_slice().get(start..end).ok_or_else(|| invalid("page-range", "Projected range is short"))?;
                plan.copy_range(index, buffer, &mut body)?;
            }
        }
        let body = rtdb_columnar::retain_buffer(&Buffer::from_vec(body), &body_charge);
        let Some((batch, charge)) = plan.decode(body, memory)? else { return Ok(None); };
        let arrays = batch.columns().iter().map(|array| rtdb_columnar::retain_array(Arc::clone(array), &charge))
            .collect::<Result<Vec<_>>>()?;
        let batch = arrow_array::RecordBatch::try_new(batch.schema(), arrays).map_err(|error| invalid("page-size", error))?;
        Ok(Some((batch, charge)))
    }

    pub fn projectable_alignment(&self, page: usize) -> Option<u64> {
        let alignment = self.storage.object_store().reserved_reads().authenticated_scan_alignment(&self.key)?;
        let range = self.opened.as_ref()?.layout.decoder.page_range(page).ok()?;
        (range.end - range.start >= 4 * alignment).then_some(alignment)
    }

    pub fn prefers_projected_ranges(&self, page: usize, columns: &[String]) -> bool {
        self.projectable_alignment(page).is_some()
            && self.opened.as_ref().is_some_and(|opened| {
                opened.layout.decoder.narrow_put_projection(columns).is_some()
            })
    }

    /// Decodes the whole page against the pool's budget where both the pool and the query can hold it, and otherwise returns its bytes.
    pub fn decode_admitted_page(
        &self, page: usize, wire: CacheLease, bound: usize, memory: &Arc<MemoryBudget>,
    ) -> Result<std::result::Result<(Arc<IndexBatch>, Arc<MemoryReservation>), CacheLease>> {
        let reader = &self.opened.as_ref().expect("the data file is open").layout.decoder;
        let Some(reservation) = self.storage.admit(bound) else { return Ok(Err(wire)) };
        let range = reader.page_metadata_range(page)?;
        let end = usize::try_from(range.end - range.start).map_err(|error| invalid("page-metadata", error))?;
        let metadata = wire.as_slice().get(..end).ok_or_else(|| invalid("page-metadata", "Arrow page header exceeds its block"))?;
        let rows = reader.page_rows(page, metadata)?;
        let Some(headers) = self.storage.admit(IndexBatch::header_bytes(rows)?) else { return Ok(Err(wire)) };
        let Ok(charged) = memory.reserve(bound) else { return Ok(Err(wire)) };
        let batch = reader.decode_page(page, page_buffer(wire))?;
        let batch = IndexBatch::from_owned_with_headers(OwnedBatch::with_reservation(batch, reservation)?, headers)?;
        Ok(Ok((batch, charged)))
    }

    pub async fn decode_spatial_page(&mut self, page: usize, memory: &Arc<MemoryBudget>, projection: PageProjection<'_>, expected_metadata: Option<&[u8]>) -> Result<(arrow_array::RecordBatch, Arc<MemoryReservation>)> {
        self.storage.record_batch_requested();
        self.open(memory).await?;
        let opened = self.opened.as_ref().expect("the data file is open");
        let reader = &opened.layout.decoder;
        let wire = self.read_page(page, ReadPriority::Interactive, memory).await?;
        if expected_metadata.is_some_and(|metadata| !wire.as_slice().starts_with(metadata)) {
            return Err(invalid("page-metadata", "Arrow page header changed after row admission"));
        }
        if let Some(projected) = decode_projected_page(reader, page, &wire, projection, memory)? {
            return Ok(projected);
        }

        let bound = reader.full_page_decode_bound(page, wire.as_slice())?;
        let charge = memory.reserve(bound)?;
        let bytes = match projection {
            PageProjection::Iid => Buffer::from(Bytes::from_owner(wire)),
            PageProjection::PutColumns(_) => page_buffer(wire),
        };
        let batch = reader.decode_page(page, bytes)?;
        Ok((batch, charge))
    }

    pub async fn read_range(&self, whole: Option<&CacheLease>, range: std::ops::Range<u64>, memory: &Arc<MemoryBudget>) -> Result<CacheLease> {
        if let Some(whole) = whole {
            let start = usize::try_from(range.start).map_err(|error| invalid("page-range", error))?;
            let end = usize::try_from(range.end).map_err(|error| invalid("page-range", error))?;
            return Ok(whole.slice(start..end)?);
        }
        let length = self.published_size
            .or_else(|| self.opened.as_ref().map(|opened| opened.layout.file_size));
        Ok(match (length, &self.publication) {
            (Some(length), Some(publication)) => self.storage.scan_versioned_range(
                &self.key, &publication.version, length, range, memory).await?,
            (Some(length), None) => self.storage.scan_range_with_length(&self.key, length, range, memory).await?,
            (None, _) => self.storage.scan_range(&self.key, range, memory).await?,
        })
    }

    async fn open_layout(&self, whole: Option<&CacheLease>, memory: &Arc<MemoryBudget>) -> Result<(Arc<CachedLayout>, Arc<MemoryReservation>)> {
        if let Some(cached) = self.storage.view::<CachedLayout>(self.view_key(), View::Layout) {
            let opening = memory.reserve(cached._reservation.bytes())?;
            return Ok((cached, opening));
        }
        let file_size = match (whole, self.published_size) {
            (Some(bytes), _) => bytes.as_slice().len() as u64,
            (None, Some(size)) => size,
            (None, None) => self.storage.scan_length(&self.key).await?,
        };
        let tail = file_size.checked_sub(10).ok_or_else(|| invalid("file-size", "Arrow file is shorter than its footer"))?;
        let trailer = self.read_range(whole, tail..file_size, memory).await?;
        let length = arrow_footer_length(trailer.as_slice())?;
        let footer = tail.checked_sub(length as u64).ok_or_else(|| invalid("file-size", "Arrow footer exceeds its file"))?;
        let bytes = self.read_range(whole, footer..tail, memory).await?;
        let length = bytes.as_slice().len();
        let bound = length.checked_mul(16).and_then(|bytes| bytes.checked_add(65_536))
            .ok_or_else(|| invalid("file-layout-size", "Arrow footer allocation exceeds addressable memory"))?;
        let opening = memory.reserve(bound)?;
        let mut decoder = PageDecoder::from_footer(bytes.as_slice(), footer, None)?;
        let mut dictionaries = Vec::new();
        for index in 0..decoder.dictionary_count() {
            let bytes = self.read_range(whole, decoder.dictionary_range(index)?, memory).await?;
            let bound = decoder.dictionary_bound(index, bytes.as_slice())?;
            dictionaries.push(memory.reserve(bound)?);
            decoder.load_dictionary(index, page_buffer(bytes))?;
        }
        // Dictionary buffers are charged to this query. Cache only directories that do not retain those buffers.
        if dictionaries.is_empty() && let Some(reservation) = self.storage.admit(bound) {
            let layout = Arc::new(CachedLayout {
                decoder: Arc::new(decoder), file_size, builder_bound: OnceLock::new(), _reservation: reservation, _dictionaries: dictionaries, directory: None,
            });
            self.storage.insert_view(self.view_key(), View::Layout, Arc::clone(&layout));
            return Ok((layout, opening));
        }
        let layout = Arc::new(CachedLayout {
            decoder: Arc::new(decoder), file_size, builder_bound: OnceLock::new(), _reservation: Arc::clone(&opening), _dictionaries: dictionaries, directory: None,
        });
        Ok((layout, opening))
    }
}

pub fn arrow_footer_length(trailer: &[u8]) -> Result<usize> {
    let trailer = trailer.try_into().map_err(|_| invalid("file-size", "Arrow footer trailer is truncated"))?;
    arrow_ipc::reader::read_footer_length(trailer).map_err(|error| invalid("file-size", error))
}

fn decode_projected_page(
    reader: &PageDecoder, page: usize, wire: &CacheLease, projection: PageProjection<'_>, memory: &Arc<MemoryBudget>,
) -> Result<Option<(arrow_array::RecordBatch, Arc<MemoryReservation>)>> {
    let Some((mut batch, charge)) = reader.decode_projected_page_reserved(page, wire.clone(), projection, |bound| {
        memory.reserve(bound)
    })? else { return Ok(None); };
    if matches!(projection, PageProjection::PutColumns(_)) && batch.get_array_memory_size() > charge.bytes() {
        // Arrow reports the wire owner's full capacity on each slice, even though the lease already funds it.
        let columns = batch.columns().iter().map(|array| rtdb_columnar::retain_array(Arc::clone(array), &charge))
            .collect::<Result<Vec<_>>>()?;
        batch = arrow_array::RecordBatch::try_new(batch.schema(), columns).map_err(|error| invalid("page-size", error))?;
    }
    Ok(Some((batch, charge)))
}

#[doc(hidden)]
pub async fn visit_trie_events(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cancellation: &tokio_util::sync::CancellationToken,
    slug: &TableSlug, trie: &CatalogTrie, put_columns: &[String], visit: impl FnMut(&EventBatch) -> Result<()>,
) -> Result<()> {
    visit_trie_events_as(storage, memory, cancellation, slug, trie, DataProjection::PutColumns(put_columns), visit).await
}

#[doc(hidden)]
pub async fn visit_full_trie_events(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cancellation: &tokio_util::sync::CancellationToken,
    slug: &TableSlug, trie: &CatalogTrie, visit: impl FnMut(&EventBatch) -> Result<()>,
) -> Result<()> {
    visit_trie_events_as(storage, memory, cancellation, slug, trie, DataProjection::Full, visit).await
}

async fn visit_trie_events_as(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cancellation: &tokio_util::sync::CancellationToken,
    slug: &TableSlug, trie: &CatalogTrie, projection: DataProjection<'_>, mut visit: impl FnMut(&EventBatch) -> Result<()>,
) -> Result<()> {
    let mut file = PageReader::new(storage, trie.data_key(slug)?);
    let pages = file.open(memory).await?.layout.decoder.page_count();
    for page in 0..pages {
        if cancellation.is_cancelled() { return Err(point_cancelled()); }
        let (batch, _charge) = file.decode_event_page(page, memory, projection, true).await?;
        visit(&EventBatch::new(batch)?)?;
    }
    Ok(())
}

#[doc(hidden)]
pub async fn visit_projected_data_events(
    storage: &Arc<BufferPool>, key: &ObjectKey, memory: &Arc<MemoryBudget>, put_columns: &[String],
    check_cancelled: impl Fn() -> Result<()>, mut visit: impl FnMut(&EventBatch) -> Result<()>,
) -> Result<()> {
    check_cancelled()?;
    let mut file = PageReader::new(storage, key.clone());
    let pages = file.open(memory).await?.layout.decoder.page_count();
    for page in 0..pages {
        check_cancelled()?;
        let (batch, _charge) = file.decode_event_page(page, memory, DataProjection::PutColumns(put_columns), false).await?;
        check_cancelled()?;
        visit(&EventBatch::new(batch)?)?;
    }
    Ok(())
}

pub struct OpenedTrieMetadata {
    pub file: Arc<MetadataFile>,
    point: Option<OpenedPointDirectory>,
    _reservation: Arc<MemoryReservation>,
    pub key: ObjectKey,
    pub view: View,
}

fn metadata_publication(storage: &BufferPool, key: &ObjectKey, trie: Option<&CatalogTrie>) -> Result<Option<VersionedFile>> {
    let published = trie.and_then(|trie| trie.published_files.as_ref()).and_then(|files| files.metadata.as_ref());
    VersionedFile::for_key(storage, key, published)
}

pub async fn read_point_directory(
    storage: &Arc<BufferPool>, key: &ObjectKey, trie: Option<&CatalogTrie>, memory: &Arc<MemoryBudget>,
) -> Result<Option<(Arc<PointDirectory>, Arc<MemoryReservation>)>> {
    let Some((index, length)) = trie.and_then(|trie| trie.run_index.zip(trie.metadata_file_size)) else { return Ok(None); };
    index.validate_length(length)?;
    let publication = metadata_publication(storage, key, trie)?;
    let view_key = publication.as_ref().map_or(key, |publication| &publication.view_key);
    let view = View::PointIndex;
    if let Some(cached) = storage.view::<CachedPointIndex>(view_key, view) {
        let charge = memory.reserve(cached.0.reservation().bytes())?;
        return Ok(Some((Arc::clone(&cached.0), charge)));
    }
    if publication.is_none() && !storage.object_store().reserved_reads().supports_scan_ranges(key) { return Ok(None); }
    let bound = PointDirectory::allocation_bound(index.prefix_length as usize)?;
    let charge = memory.reserve(bound)?;
    let bytes = storage.scan_known_range(key, length, publication.as_ref().map(|file| &file.version), 0..u64::from(index.prefix_length),
        ReadPriority::Interactive, memory).await?;
    index.verify_prefix(bytes.as_slice(), length)?;
    let shared = storage.admit(bound);
    let point = Arc::new(PointDirectory::decode(bytes.as_slice(), shared.clone().unwrap_or_else(|| Arc::clone(&charge)))?);
    if shared.is_some() { storage.insert_view(view_key, view, Arc::new(CachedPointIndex(Arc::clone(&point)))); }
    Ok(Some((point, charge)))
}

pub async fn read_metadata(storage: &Arc<BufferPool>, key: ObjectKey, trie: Option<&CatalogTrie>, priority: ReadPriority,
    memory: &Arc<MemoryBudget>) -> Result<OpenedTrieMetadata> {
    let length = trie.and_then(|trie| trie.metadata_file_size);
    let index = trie.and_then(|trie| trie.run_index.as_ref());
    let publication = metadata_publication(storage, &key, trie)?;
    let view_key = publication.as_ref().map_or(&key, |publication| &publication.view_key);
    let view = index.map_or(View::File, |_| View::RunMetadata);
    if let Some(cached) = storage.view::<CachedMetadata>(view_key, view) {
        let point = cached.point.as_ref().map(|point| -> Result<_> {
            Ok(OpenedPointDirectory { directory: Arc::clone(point), reservation: memory.reserve(point.reservation().bytes())? })
        }).transpose()?;
        return Ok(OpenedTrieMetadata { file: Arc::clone(&cached.metadata), point,
            _reservation: memory.reserve(cached.bound)?, key: view_key.clone(), view });
    }
    let (lease, cache_owned) = match (length, &publication, index) {
        (Some(length), version, _) if version.is_some() || storage.object_store().reserved_reads().supports_scan_ranges(&key) => (
            storage.scan_known_range(&key, length, version.as_ref().map(|file| &file.version), 0..length, priority, memory).await?, false),
        (Some(length), _, Some(_)) => (
            storage.get_exact_or(&key, usize::try_from(length).map_err(|error| invalid("file-size", error))?, memory).await?, false),
        _ => match storage.get(&key).await {
            Ok(lease) => (lease, true),
            Err(rtdb_storage::Error::MemoryLimit { .. }) => (storage.get_or(&key, memory).await?, false),
            Err(error) => return Err(error.into()),
        },
    };
    let mut cursor = Cursor::new(lease);
    let (metadata, point, reservation, shareable) = if index.is_some() || MetadataFile::has_point_prefix(&mut cursor)? {
        let mut is_shared = false;
        let opened = MetadataFile::read_with_directory_cache(cursor, index.zip(length), memory, |bound| {
            let charge = storage.admit(bound);
            is_shared = charge.is_some();
            charge
        })?;
        if is_shared && let (Some(_), Some(point)) = (index, &opened.point) {
            storage.insert_view(view_key, View::PointIndex, Arc::new(CachedPointIndex(Arc::clone(&point.directory))));
        }
        (opened.file, opened.point, opened.reservation, is_shared)
    } else {
        let layout = inspect_file_reserved(&mut cursor, |bytes| memory.reserve(bytes))?;
        let reservation = memory.reserve(layout.full_allocation_bound()?)?;
        let file = if cache_owned {
            rtdb_format::ipc::ArrowFile::from_inspected_buffer(page_buffer(cursor.into_inner()), None, layout)?
        } else {
            rtdb_format::ipc::ArrowFile::from_inspected_reader(cursor, None, layout)?
        };
        (MetadataFile::read_file(file)?, None, reservation, true)
    };
    let metadata = Arc::new(metadata);
    if shareable && let Some(retained) = storage.admit(metadata.stored_bytes())
        && storage.insert_view(view_key, view, Arc::new(CachedMetadata {
            metadata: Arc::clone(&metadata), point: point.as_ref().map(|point| Arc::clone(&point.directory)), bound: reservation.bytes(), _reservation: retained,
        }))
        && cache_owned {
        storage.evict(&key);
    }
    Ok(OpenedTrieMetadata { file: metadata, point, _reservation: reservation, key: view_key.clone(), view })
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

pub struct RoutedPages {
    pub file: PageReader,
    /// Each data page whose metadata path an admitted IID range meets, with that path's IID bounds and its published row count.
    pub pages: BTreeMap<usize, ((Iid, Iid), Option<usize>)>,
    /// Whether the trie's metadata holds a page index; without one, no page is routed and every page may hold any IID.
    indexed: bool,
    _compact: Option<(Arc<PointDirectory>, Arc<MemoryReservation>)>,
    _full: Option<OpenedTrieMetadata>,
}

pub async fn route_pages(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cancellation: &tokio_util::sync::CancellationToken,
    slug: &TableSlug, trie: &CatalogTrie, admits: impl Fn(Iid, Iid) -> bool,
) -> Result<RoutedPages> {
    let metadata_key = trie.metadata_key(slug)?;
    let mut file = PageReader::for_trie(storage, slug, trie)?;
    let compact = read_point_directory(storage, &metadata_key, Some(trie), memory).await?;
    let full = match &compact {
        Some((point, charge)) => {
            file = file.with_point_directory(point, Arc::clone(charge))?;
            None
        }
        None => {
            let metadata = read_metadata(storage, metadata_key, Some(trie), ReadPriority::Interactive, memory).await?;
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
    let mut pending = root.map(|root| vec![(root, Vec::<u8>::new())]).unwrap_or_default();
    while let Some((node, path)) = pending.pop() {
        if cancellation.is_cancelled() { return Err(point_cancelled()); }
        let (lower, upper) = path_range(&path)?;
        if !admits(lower, upper) { continue; }
        let node = match point {
            Some(point) => PointRoute::from(&point.nodes()[node]),
            None => PointRoute::from(&full.as_ref().expect("legacy metadata is open").file.nodes()[node]),
        };
        match node {
            PointRoute::Nil => {}
            PointRoute::Leaf { page, rows } => { pages.entry(page).or_insert(((lower, upper), rows)); }
            PointRoute::IidBranch(children) => for (bucket, child) in children.iter().enumerate() {
                if let Some(child) = child { pending.push((*child, [path.as_slice(), &[bucket as u8]].concat())); }
            },
            PointRoute::RecencyBranch(children) => for (_, child) in children { pending.push((*child, path.clone())); },
        }
    }
    Ok(RoutedPages { file, pages, indexed: root.is_some(), _compact: compact, _full: full })
}

/// The header of every event of one persisted trie whose IID is among `iids`, reading only the pages its page index
/// routes one of them to, or every page of a trie without one. Returns the number of pages read.
#[doc(hidden)]
pub async fn visit_trie_headers_of(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cancellation: &tokio_util::sync::CancellationToken,
    slug: &TableSlug, trie: &CatalogTrie, iids: &BTreeSet<Iid>, mut visit: impl FnMut(EventHeader) -> Result<()>,
) -> Result<usize> {
    let routed = route_pages(storage, memory, cancellation, slug, trie, |lower, upper| lower <= upper && iids.range(lower..=upper).next().is_some()).await?;
    let RoutedPages { mut file, pages, indexed, .. } = routed;
    let count = file.open(memory).await?.layout.decoder.page_count();
    let pages: Vec<usize> = if indexed { pages.into_keys().collect() } else { (0..count).collect() };
    for &page in &pages {
        if cancellation.is_cancelled() { return Err(point_cancelled()); }
        let (batch, _charge) = file.decode_event_page(page, memory, DataProjection::PutColumns(&[]), true).await?;
        let events = EventBatch::new(batch)?;
        let page_iids = events.iids()?;
        for row in 0..events.len() {
            if iids.contains(&page_iids.get(row)?) { visit(events.header(row)?)?; }
        }
    }
    Ok(pages.len())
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
    slug: &TableSlug, trie: &CatalogTrie, iids: &BTreeMap<Iid, u64>, t_e: Timestamp, routed: bool,
) -> Result<ErasedPages> {
    let unreadable = |error: &rtdb_types::Anomaly| error.code == "rtdb/unit-unreadable";
    let (mut file, pages) = if routed {
        let RoutedPages { file, pages, indexed, .. } =
            route_pages(storage, memory, cancellation, slug, trie, |lower, upper| lower <= upper && iids.range(lower..=upper).next().is_some()).await?;
        (file, indexed.then(|| pages.into_keys().collect::<Vec<usize>>()))
    } else {
        (PageReader::for_trie(storage, slug, trie)?, None)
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
            // The erase that masks a version is the marker every reader masks by, and carries no value of it.
            let erased = iids.get(&page_iids.get(row)?)
                .is_some_and(|ordinal| (header.system_from, header.ordinal()) <= (t_e, *ordinal));
            if header.op != EventOp::Erase && erased {
                let range = file.open(memory).await?.layout.decoder.page_range(page)?;
                found.holding.insert(page, range);
                break;
            }
        }
    }
    Ok(found)
}

/// The iids of every entity that a put at or below `t_e` in `trie`'s data object holds under an `_id` `predicate`
/// matches, read page by page: what an erase job resolves a predicate to in a root it walks.
pub async fn predicate_iids_of(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cancellation: &tokio_util::sync::CancellationToken,
    slug: &TableSlug, trie: &CatalogTrie, predicate: &rtdb_types::ErasePredicate, t_e: Timestamp,
) -> Result<BTreeSet<Iid>> {
    let mut iids = BTreeSet::new();
    visit_trie_events(storage, memory, cancellation, slug, trie, &["_id".to_owned()], |events| {
        for row in 0..events.len() {
            let header = events.header(row)?;
            if header.op != EventOp::Put || header.system_from > t_e { continue; }
            let Some(id) = events.borrow_event(row)?.put_identity()? else { continue };
            let mut integer = [0; 8];
            let (tag, payload) = id.handle_parts(&mut integer);
            if predicate.matches_handle(&[&[tag][..], payload].concat()) {
                iids.insert(header.iid);
            }
        }
        Ok(())
    }).await?;
    Ok(iids)
}

/// The selected events and their documents in one persisted trie, in the trie's order.
#[doc(hidden)]
pub async fn trie_events_in(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cancellation: &tokio_util::sync::CancellationToken,
    slug: &TableSlug, trie: &CatalogTrie, selected: crate::read_set::EventSelection<'_>, put_columns: Option<&[String]>,
    mut visit: impl FnMut(crate::StoredEvent) -> Result<()>,
) -> Result<()> {
    let routed = route_pages(storage, memory, cancellation, slug, trie, |first, last| selected.meets(first, last)).await?;
    let RoutedPages { mut file, pages, .. } = routed;
    if pages.is_empty() { return Ok(()); }
    file.open(memory).await?;
    let projection = put_columns.map_or(DataProjection::Full, DataProjection::PutColumns);
    for page in pages.into_keys() {
        if cancellation.is_cancelled() { return Err(point_cancelled()); }
        // Range nominations need an identity column, so read its authenticated
        // buffers directly when the page projection can avoid whole frames.
        let (batch, _charge) = if let Some(columns) = put_columns
            && file.prefers_projected_ranges(page, columns)
            && let Some(decoded) = file.project_scan_ranges(page, PageProjection::PutColumns(columns), memory).await?
        {
            file.storage.record_batch_requested();
            decoded
        } else {
            file.decode_event_page(page, memory, projection, true).await?
        };
        let events = EventBatch::new(batch)?;
        let iids = events.iids()?;
        for row in 0..events.len() {
            let iid = iids.get(row)?;
            if selected.meets(iid, iid) { visit(events.read_event(row)?)?; }
        }
    }
    Ok(())
}

/// The events of each page of one persisted trie whose leaf statistics `admits`, read from its sealed metadata: a read
/// selecting by a column's values rather than by IID decrypts the metadata and skips every page it rules out.
pub(crate) async fn trie_events_admitted(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cancellation: &tokio_util::sync::CancellationToken,
    slug: &TableSlug, trie: &CatalogTrie, admits: impl Fn(&rtdb_format::metadata::LeafStatistics<'_>) -> bool,
    mut visit: impl FnMut(crate::StoredEvent) -> Result<()>,
) -> Result<()> {
    let metadata = read_metadata(storage, trie.metadata_key(slug)?, Some(trie), ReadPriority::Interactive, memory).await?;
    let mut pages = BTreeSet::new();
    for node in metadata.file.nodes() {
        if let MetadataNode::Leaf { data_page_index, columns } = node && admits(&columns.statistics()?) {
            pages.insert(*data_page_index);
        }
    }
    if pages.is_empty() { return Ok(()); }
    let mut file = PageReader::for_trie(storage, slug, trie)?.with_metadata(&metadata, trie.metadata_file_size.is_some(), memory)?;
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
}

impl KeyedPage {
    /// The bounds of a page several leaves route to, which holds every leaf's rows.
    fn widen(&mut self, other: &KeyedPage) {
        self.keys = self.keys.take().zip(other.keys.clone())
            .map(|((min, max), (other_min, other_max))| (min.min(other_min), max.max(other_max)));
        self.iids = self.iids.zip(other.iids)
            .map(|((min, max), (other_min, other_max))| (min.min(other_min), max.max(other_max)));
    }
}

impl KeyedTrie {
    pub(crate) async fn open(
        storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, slug: &TableSlug, trie: &CatalogTrie,
    ) -> Result<Self> {
        let metadata = read_metadata(storage, trie.metadata_key(slug)?, Some(trie), ReadPriority::Interactive, memory).await?;
        let mut pages = BTreeMap::<usize, KeyedPage>::new();
        for node in metadata.file.nodes() {
            let MetadataNode::Leaf { data_page_index, columns } = node else { continue };
            let statistics = columns.statistics()?;
            let keys = statistics.root_column("_id").and_then(|column| column.byte_bounds())
                .map(|(min, max)| (min.to_vec(), max.to_vec()));
            let iids = statistics.root_column("_iid").and_then(|column| column.byte_bounds())
                .and_then(|(min, max)| Some((Iid(min.try_into().ok()?), Iid(max.try_into().ok()?))));
            let leaf = KeyedPage { page: *data_page_index, keys, iids };
            pages.entry(*data_page_index).and_modify(|page| page.widen(&leaf)).or_insert(leaf);
        }
        let file = PageReader::for_trie(storage, slug, trie)?.with_metadata(&metadata, trie.metadata_file_size.is_some(), memory)?;
        Ok(Self { file, pages: pages.into_values().collect(), _metadata: metadata })
    }

    /// Every event of `page`, its documents narrowed to `put_columns` where given.
    pub(crate) async fn events(
        &mut self, page: usize, memory: &Arc<MemoryBudget>, put_columns: Option<&[String]>,
    ) -> Result<Vec<crate::StoredEvent>> {
        let projection = put_columns.map_or(DataProjection::Full, DataProjection::PutColumns);
        let (batch, _charge) = self.file.decode_event_page(page, memory, projection, true).await?;
        let events = EventBatch::new(batch)?;
        (0..events.len()).map(|row| events.read_event(row)).collect()
    }
}

/// The event with the greatest IID at or below `target` in one persisted trie, reading pages from the highest down.
pub(crate) async fn trie_predecessor(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cancellation: &tokio_util::sync::CancellationToken,
    slug: &TableSlug, trie: &CatalogTrie, target: Iid,
) -> Result<Option<crate::StoredEvent>> {
    let routed = route_pages(storage, memory, cancellation, slug, trie, |first, _| first <= target).await?;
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

pub fn point_cancelled() -> Anomaly { Anomaly::new(rtdb_types::AnomalyCategory::Interrupted, "rtdb.query/cancelled", "Primary point read cancelled") }

pub fn page_buffer(bytes: CacheLease) -> Buffer {
    // A cached page must release the rest of a whole object when the query is done reading it.
    if bytes.is_partial_allocation() { Buffer::from(bytes.as_slice().to_vec()) }
    else { Buffer::from(Bytes::from_owner(bytes)) }
}

/// Decoded trie metadata, shared by every scan of a storage: a trie file never changes once written, and a point
/// lookup otherwise spends most of its time decoding the same files again. A query still admits the decoded size of
/// every file it reads. Bounded by file count and decoded size.
/// A decoded trie metadata file, and the bound a query admits for it, as it would to decode it.
struct CachedPointIndex(Arc<PointDirectory>);
impl Cached for CachedPointIndex {}

struct CachedMetadata {
    metadata: Arc<MetadataFile>,
    point: Option<Arc<PointDirectory>>,
    bound: usize,
    _reservation: Arc<MemoryReservation>,
}
impl Cached for CachedMetadata { fn in_use(&self) -> bool { Arc::strong_count(&self.metadata) > 1 } }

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
                .ok_or_else(|| invalid("page-size", "Arrow schema allocation bound overflow")),
            // Preserve field error order relative to overflow for this page's starting bound.
            None => self.add_builder_bound(bound),
        }
    }

    #[doc(hidden)]
    pub fn add_builder_bound(&self, bound: usize) -> Result<usize> {
        self.decoder.schema().fields().iter().try_fold(bound, |bound, field| {
            bound.checked_add(estimate_builder_bytes(&from_field(field)?, &[])?)
                .ok_or_else(|| invalid("page-size", "Arrow schema allocation bound overflow"))
        })
    }
}

impl Cached for CachedLayout {}

fn invalid_iid_path() -> Anomaly { invalid("iid-path", "Trie path exceeds 64 base-four buckets") }
/// The `iid`s a file may hold: its partition's range, narrowed to the prefixes its summary records.
pub fn file_iid_range(trie: &CatalogTrie) -> Result<(Iid, Iid)> {
    let (lower, upper) = path_range(trie.key.part())?;
    let Some(prefixes) = trie.iids else { return Ok((lower, upper)) };
    let (first, last) = prefixes.bounds();
    Ok((lower.max(first), upper.min(last)))
}

pub fn path_range(path: &[u8]) -> Result<(Iid, Iid)> {
    if path.len() > MAX_IID_DEPTH || path.iter().any(|bucket| *bucket > 3) { return Err(invalid_iid_path()); }
    let mut lower = [0u8; 16];
    let mut upper = [u8::MAX; 16];
    for (depth, bucket) in path.iter().enumerate() {
        let shift = 6 - 2 * (depth % 4);
        lower[depth / 4] |= bucket << shift;
        upper[depth / 4] = (upper[depth / 4] & !(3 << shift)) | (bucket << shift);
    }
    Ok((Iid(lower), Iid(upper)))
}
pub const MAX_IID_DEPTH: usize = 64;

pub fn path_contains(part: &[u8], iid: Iid) -> bool {
    part.iter().enumerate().all(|(depth, digit)| (iid.0[depth / 4] >> (6 - 2 * (depth % 4))) & 3 == *digit)
}
