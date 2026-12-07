mod range_scan;

use std::sync::Arc;

use rtdb_read_tiers::cache::Cached;
use rtdb_unit_store::cache::BufferPool;
use rtdb_columnar::{IidView, OwnedBatch};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::data::EventBatch;
use rtdb_fold_persisted::persisted::{DataProjection, PageReader, RoutedPages, page_buffer, read_metadata, read_point_directory, route_pages, view_page};
use rtdb_fold_persisted::inventory::CatalogTrie;
use rtdb_fold_persisted::live::IndexBatch;
use rtdb_query_scan::{OpenedRange, RangeMetadata, POINT_READ_AHEAD_WORKSPACE, PointEvent, PointRead, PointRowRead, PointVisitor, ScanPage, ScanSource, check_page_order, visit_buffered_pages};
use rtdb_unit_store::ReadPriority;
use rtdb_observe::storage_trace::{self, QueryStage};

use crate::point_trace::PointSample;
use rtdb_blob::key::ObjectKey;
use {rtdb_value::{error::{Anomaly, AnomalyKind, Result}, time::EventOp, id::Iid}, rtdb_columnar::object_keys::{TableSlug, TrieKey}};

struct CachedPage(Arc<ScanPage>);

impl Cached for CachedPage {
    fn in_use(&self) -> bool { Arc::strong_count(&self.0.batch) > 1 }
}

struct IndexScanSource {
    storage: Arc<BufferPool>,
}

pub fn open_source(storage: &Arc<BufferPool>) -> Arc<dyn ScanSource> {
    Arc::new(IndexScanSource { storage: Arc::clone(storage) })
}

#[async_trait::async_trait]
impl ScanSource for IndexScanSource {
    fn cached_page(&self, key: &ObjectKey, page: usize) -> Option<Arc<ScanPage>> {
        self.storage.view::<CachedPage>(key, view_page(page)).map(|cached| Arc::clone(&cached.0))
    }

    fn cache_page(&self, key: &ObjectKey, page: usize, rows: Arc<ScanPage>) -> bool {
        self.storage.insert_view(key, view_page(page), Arc::new(CachedPage(rows)))
    }

    async fn point_events(&self, read: PointRead<'_>, visit: &mut PointVisitor<'_>) -> Result<Option<usize>> {
        let PointRead { slug, trie, keys, max_rows, read_ahead, reuse, memory, check_cancelled } = read;
        let routed = route_pages(&self.storage, memory, check_cancelled, slug, trie,
            |lower, upper| keys.is_none_or(|keys| keys.intersects(lower, upper))).await?;
        let RoutedPages { mut file, pages, .. } = routed;
        let point_iid = keys.filter(|keys| keys.len() == 1).and_then(|keys| keys.iter().next());
        let priority = if point_iid.is_some() && pages.len() == 1 { ReadPriority::Interactive } else { ReadPriority::Scan };
        let mut inspected = 0usize;
        let put_columns = reuse.map_or(&[][..], |reuse| reuse.put_columns());
        let mut visit_page = |page: usize, batch: &EventBatch, charge: Arc<MemoryReservation>, cached: Option<&ScanPage>| -> Result<bool> {
            let page = u32::try_from(page).map_err(|error| invalid("point-page", error))?;
            if batch.is_empty() { return Ok(true); }
            let (ordinals, filter) = match cached.zip(point_iid) {
                Some((cached, iid)) => (cached.point_ordinals(iid)?, None),
                None => (0..batch.len(), keys),
            };
            let iids = batch.iids()?;
            let mut matched_put = false;
            for row in ordinals {
                if let Some(filter) = filter
                    && !filter.contains(&iids.get(row)?) { continue; }
                let header = match cached { Some(cached) => cached.batch.header(row)?, None => batch.header(row)? };
                if trie.hides(&header) { continue; }
                matched_put |= header.op == EventOp::Put;
                let event = PointEvent { header, origin: batch.origin(row)?, page,
                    row: u32::try_from(row).map_err(|error| invalid("point-row", error))? };
                if !visit(event, batch.entity_key(row)?)? { return Ok(false); }
            }
            if matched_put && let Some(reuse) = reuse {
                reuse.keep((trie.key.clone(), page), batch, charge);
            }
            Ok(true)
        };
        if read_ahead && max_rows == usize::MAX && keys.is_some() && pages.len() > 1
            && let Ok(_buffering) = memory.reserve(POINT_READ_AHEAD_WORKSPACE)
            && file.open_cached_layout(memory)
        {
            let file = &file;
            let pages = &pages;
            let complete = visit_buffered_pages(pages.keys().copied(), |page| Box::pin(async move {
                check_cancelled()?;
                file.storage().record_batch_requested();
                if let Some(held) = self.cached_page(file.view_key(), page) {
                    return Ok((held.batch.view().clone(), memory.reserve(held.bound)?, Some(held)));
                }
                decode_point_page(self, file, page, pages[&page].0, put_columns, priority, memory).await
            }), |page, (batch, charge, held)| {
                check_cancelled()?;
                if pages[&page].1.is_some_and(|rows| rows != batch.len()) {
                    return Err(Anomaly::fault("rtdb.query/point-page-rows", "Primary page row count differs from its metadata"));
                }
                inspected = inspected.saturating_add(batch.len());
                visit_page(page, &batch, charge, held.as_deref())
            }).await?;
            return Ok(complete.then_some(inspected));
        }
        for (page, (bounds, published_rows)) in pages {
            check_cancelled()?;
            let remaining = max_rows - inspected;
            let mut held = self.cached_page(file.view_key(), page);
            let preflight_rows = match (published_rows, &held) {
                (Some(rows), _) => Some(rows),
                (None, Some(held)) => Some(held.batch.view().len()),
                (None, None) if max_rows != usize::MAX => Some(file.page_rows(page, memory).await?),
                (None, None) => None,
            };
            if let Some(rows) = preflight_rows {
                check_cancelled()?;
                if rows > remaining { return Ok(None); }
            }
            let (batch, charge) = match &held {
                Some(held) => {
                    file.storage().record_batch_requested();
                    (held.batch.view().clone(), memory.reserve(held.bound)?)
                }
                None => {
                    file.storage().record_batch_requested();
                    file.open(memory).await?;
                    let (batch, charge, decoded) = decode_point_page(self, &file, page, bounds, put_columns, priority, memory).await?;
                    held = decoded;
                    (batch, charge)
                }
            };
            let rows = batch.len();
            match preflight_rows {
                Some(expected) if rows != expected => {
                    return Err(Anomaly::fault("rtdb.query/point-page-rows", "Primary page row count differs from its metadata"));
                }
                Some(_) => {}
                None => {
                    if rows > remaining { return Ok(None); }
                }
            }
            inspected += rows;
            if !visit_page(page, &batch, charge, held.as_deref())? { return Ok(None); }
        }
        Ok(Some(inspected))
    }

    async fn point_rows(&self, read: PointRowRead<'_>, loaded: &mut Vec<((TrieKey, u32), Arc<IndexBatch>)>) -> Result<()> {
        let PointRowRead { slug, trie, pages, put_columns, memory, check_cancelled } = read;
        let reused_pages = loaded.len();
        let metadata_key = trie.metadata_key(slug)?;
        let mut file = PageReader::for_trie(&self.storage, slug, trie)?;
        file = match read_point_directory(&self.storage, &metadata_key, Some(trie), memory).await? {
            Some((point, charge)) => file.with_point_directory(&point, charge)?,
            None => {
                let metadata = read_metadata(&self.storage, metadata_key, Some(trie), ReadPriority::Interactive, memory).await?;
                file.with_metadata(&metadata, trie.metadata_file_size.is_some(), memory)?
            }
        };
        if pages.len() > 1 && memory.snapshot_budget().is_some()
            && let Ok(buffering) = memory.reserve(POINT_READ_AHEAD_WORKSPACE) && file.open_cached_layout(memory)
        {
            let opened_file = &file;
            let result = visit_buffered_pages(pages.iter().map(|page| *page as usize), |page| Box::pin(async move {
                opened_file.storage().record_batch_requested();
                if let Some(cached) = self.cached_page(opened_file.view_key(), page) {
                    return Ok(Arc::clone(&cached.batch));
                }
                let (batch, lease) = opened_file.decode_opened_event_page(page, memory, DataProjection::PutColumns(put_columns), true).await?;
                IndexBatch::from_owned(OwnedBatch::with_reservation(batch, lease)?)
            }), |page, batch| {
                check_cancelled()?;
                loaded.push(((trie.key.clone(), page as u32), batch));
                Ok(true)
            }).await;
            drop(buffering);
            match result {
                Err(error) if error.is(AnomalyKind::ResourceExhausted) => {
                    loaded.truncate(reused_pages);
                    file.clear_layout();
                }
                result => { result?; return Ok(()); }
            }
        }
        for &page in pages {
            let cached = (!memory.is_prepaid()).then(|| self.cached_page(file.view_key(), page as usize)).flatten();
            let batch = match cached {
                Some(cached) => {
                    file.storage().record_batch_requested();
                    Arc::clone(&cached.batch)
                }
                None => {
                    let (batch, lease) = file.decode_event_page(page as usize, memory, DataProjection::PutColumns(put_columns), true).await?;
                    IndexBatch::from_owned(OwnedBatch::with_reservation(batch, lease)?)?
                }
            };
            loaded.push(((trie.key.clone(), page), batch));
        }
        Ok(())
    }

    async fn open_range(
        &self, slug: &TableSlug, trie: &CatalogTrie, memory: &Arc<MemoryBudget>,
        admit: &mut (dyn FnMut(usize) -> Result<()> + Send),
    ) -> Result<OpenedRange> {
        let metadata = read_metadata(&self.storage, trie.metadata_key(slug)?, Some(trie), ReadPriority::Scan, memory).await?;
        // The scan admits the full file descriptor, including its cache identity.
        admit(std::mem::size_of::<(PageReader, (ObjectKey, View))>())?;
        let file = PageReader::for_trie(&self.storage, slug, trie)?
            .with_metadata(&metadata, trie.metadata_file_size.is_some(), memory)?;
        let (metadata, point, reservation) = metadata.into_parts();
        let metadata = RangeMetadata::new(metadata, point, reservation);
        Ok(OpenedRange { metadata, file: Box::new(range_scan::PrimaryRangeFile(file)) })
    }
}

/// A primary page for a point read, cached whole for later point reads and row loads where the pool admits it.
async fn decode_point_page(
    source: &dyn ScanSource, file: &PageReader, page: usize, (lower, upper): (Iid, Iid), put_columns: &[String],
    priority: ReadPriority, memory: &Arc<MemoryBudget>,
) -> Result<(EventBatch, Arc<MemoryReservation>, Option<Arc<ScanPage>>)> {
    let opened = file.opened().expect("the data file is open");
    let reader = &opened.layout.decoder;
    let trace = storage_trace::trace();
    let point_trace = trace.filter(|trace| trace.point_enabled());
    let read = point_trace.map(PointSample::start);
    let wire = file.read_page(page, priority, memory).await?;
    if let Some(read) = read { read.finish(QueryStage::ReadPage); }
    tracing::debug!(target: "rtdb::query::point", extent = %file.key(), page, columns = ?put_columns, "Read point event page");
    let decode = point_trace.map(PointSample::start);
    let authority = trace.filter(|trace| trace.authority_enabled())
        .map(|trace| (trace, file.storage().host_clock().steady_now()));
    let bound = opened.layout.page_decode_bound(page, &wire, true)?;
    let decoded = match file.decode_admitted_page(page, wire, bound, memory)? {
        Ok((batch, charged)) => {
            if batch.view().has_entity_keys() {
                return Ok((batch.view().clone(), charged, None));
            }
            check_page_order(&batch, lower, upper)?;
            let cached = Arc::new(ScanPage { batch, bound });
            source.cache_page(file.view_key(), page, Arc::clone(&cached));
            Ok((cached.batch.view().clone(), charged, Some(cached)))
        }
        Err(wire) => {
            let charged = memory.reserve(bound)?;
            let batch = reader.decode_event_page(page, page_buffer(wire), put_columns)?;
            Ok((EventBatch::new(batch)?, charged, None))
        }
    };
    if let Some(decode) = decode { decode.finish(QueryStage::DecodePage); }
    if let Some((trace, started)) = authority {
        let elapsed = file.storage().host_clock().steady_now().saturating_duration_since(started);
        trace.point_page_decode(elapsed.as_nanos() as u64, trace.point_now_ns());
    }
    decoded
}


fn invalid(code: &str, message: impl std::fmt::Display) -> Anomaly {
    Anomaly::incorrect(format!("rtdb.query/{code}"), message.to_string())
}

/// Visits pages up to the row limit and returns the number of rows visited.
/// `None` means the next page exceeded the limit after any earlier pages were visited.
#[doc(hidden)]
pub async fn visit_trie_iids(
    storage: &Arc<BufferPool>, slug: &TableSlug, trie: &CatalogTrie, limit: usize,
    memory: &Arc<MemoryBudget>, check_cancelled: impl Fn() -> Result<()>, mut visit: impl FnMut(Iid) -> Result<()>,
) -> Result<Option<usize>> {
    check_cancelled()?;
    let source = IndexScanSource { storage: Arc::clone(storage) };
    let mut file = PageReader::new(storage, trie.data_key(slug)?);
    let pages = file.open(memory).await?.layout.decoder.page_count();
    let mut rows = 0;
    for page in 0..pages {
        check_cancelled()?;
        if let Some(held) = source.cached_page(file.view_key(), page) {
            file.storage().record_batch_requested();
            let batch = held.batch.view();
            if batch.len() > limit - rows { return Ok(None); }
            visit_iids(&check_cancelled, batch.iids()?, &mut visit)?;
            rows += batch.len();
        } else {
            let opened = file.opened().expect("the data file is open");
            let decoder = &opened.layout.decoder;
            let metadata = file.read_range(opened.whole(), decoder.page_metadata_range(page)?, memory).await?;
            let page_rows = decoder.page_rows(page, metadata.as_slice())?;
            if page_rows > limit - rows { return Ok(None); }

            check_cancelled()?;
            let (batch, _charged) = file.decode_iid_page(page, memory, metadata.as_slice()).await?;
            let column = batch.column_by_name("_iid").ok_or_else(|| invalid("page-iid", "Arrow page has no IID field"))?;
            let iids = IidView::new(column.as_ref())?;
            if iids.len() != page_rows {
                return Err(invalid("page-rows", "Arrow IID count differs from the admitted page row count"));
            }
            visit_iids(&check_cancelled, iids, &mut visit)?;
            rows += page_rows;
        }
    }
    Ok(Some(rows))
}

/// Counts rows from persisted IPC message metadata, stopping above the requested limit.
#[doc(hidden)]
pub async fn trie_row_count_up_to(
    storage: &Arc<BufferPool>, slug: &TableSlug, trie: &CatalogTrie, limit: usize,
    memory: &Arc<MemoryBudget>, check_cancelled: impl Fn() -> Result<()>,
) -> Result<Option<usize>> {
    check_cancelled()?;
    let mut file = PageReader::new(storage, trie.data_key(slug)?);
    let pages = file.open(memory).await?.layout.decoder.page_count();
    let mut rows = 0usize;
    for page in 0..pages {
        check_cancelled()?;
        let page_rows = file.page_rows(page, memory).await?;
        if page_rows > limit - rows { return Ok(None); }
        rows += page_rows;
    }
    Ok(Some(rows))
}

fn visit_iids(check_cancelled: &impl Fn() -> Result<()>, iids: IidView<'_>, visit: &mut impl FnMut(Iid) -> Result<()>) -> Result<()> {
    for row in 0..iids.len() {
        if row % 1024 == 0 { check_cancelled()?; }
        visit(iids.get(row)?)?;
    }
    Ok(())
}
