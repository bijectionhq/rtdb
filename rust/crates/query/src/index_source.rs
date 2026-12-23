mod range_scan;

use std::sync::Arc;

use rtdb_unit_store::cache::BufferPool;
use rtdb_columnar::FundedBatch;
#[cfg(test)]
use {rtdb_columnar::IidView, rtdb_value::id::Iid};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::batch::EventBatch;
use rtdb_fold_persisted::persisted::{DataProjection, PageReader, RoutedPages, page_buffer, read_metadata, read_point_directory, route_pages};
use rtdb_catalog::CatalogTrie;
use rtdb_fold_persisted::live::IndexBatch;
use rtdb_query_scan::{OpenedRange, RangeMetadata, POINT_READ_AHEAD_WORKSPACE, PointEvent, PointRead, PointRowRead, PointVisitor, ScanSource, visit_buffered_pages};

use {rtdb_value::{error::{Anomaly, BusyKind, Kind, Result}, time::EventOp}, rtdb_format::table_keys::{TableSlug, TrieKey}};

struct IndexScanSource {
    storage: Arc<BufferPool>,
}

pub fn open_source(storage: &Arc<BufferPool>) -> Arc<dyn ScanSource> {
    Arc::new(IndexScanSource { storage: Arc::clone(storage) })
}

#[async_trait::async_trait]
impl ScanSource for IndexScanSource {
    async fn point_events(&self, read: PointRead<'_>, visit: &mut PointVisitor<'_>) -> Result<Option<usize>> {
        let PointRead { slug, trie, keys, max_rows, read_ahead, reuse, memory, check_cancelled } = read;
        let mut routed = route_pages(&self.storage, memory, check_cancelled, slug, trie,
            |lower, upper| keys.is_none_or(|keys| keys.intersects(lower, upper))).await?;
        if let Some(keys) = keys {
            routed.retain_matching(memory, check_cancelled, |block| keys.iter().any(|iid| block.contains(iid))).await?;
        }
        let RoutedPages { mut file, pages, .. } = routed;
        let mut inspected = 0usize;
        let put_columns = reuse.map_or(&[][..], |reuse| reuse.put_columns());
        let mut visit_page = |page: usize, batch: &EventBatch, charge: Arc<MemoryReservation>| -> Result<bool> {
            let page = u32::try_from(page).map_err(|error| invalid(crate::errors::POINT_PAGE, error))?;
            if batch.is_empty() { return Ok(true); }
            let (ordinals, filter) = (0..batch.len(), keys);
            let iids = batch.iids()?;
            let mut matched_put = false;
            for row in ordinals {
                if let Some(filter) = filter
                    && !filter.contains(&iids.get(row)?) { continue; }
                let header = batch.header(row)?;
                let Some(header) = trie.clip_header(header) else { continue; };
                matched_put |= header.op == EventOp::Put;
                let event = PointEvent { header, origin: batch.origin(row)?, page,
                    row: u32::try_from(row).map_err(|error| invalid(crate::errors::POINT_ROW, error))? };
                if !visit(event, batch.entity_key(row)?)? { return Ok(false); }
            }
            if matched_put && let Some(reuse) = reuse {
                reuse.keep((trie.key.clone(), page), batch, charge);
            }
            Ok(true)
        };
        if read_ahead && max_rows == usize::MAX && keys.is_some() && pages.len() > 1
            && let Ok(_buffering) = memory.reserve(POINT_READ_AHEAD_WORKSPACE)
            && file.opened().is_some()
        {
            let file = &file;
            let pages = &pages;
            let complete = visit_buffered_pages(pages.keys().copied(), |page| Box::pin(async move {
                check_cancelled()?;
                file.storage().record_batch_requested();
                decode_point_page(file, page, put_columns, memory).await
            }), |page, (batch, charge)| {
                check_cancelled()?;
                if pages.get(&page).and_then(|(_, rows)| *rows).is_some_and(|rows| rows != batch.len()) {
                    return Err(Anomaly::from_code(crate::errors::POINT_PAGE_ROWS, "Primary page row count differs from its metadata"));
                }
                inspected = inspected.saturating_add(batch.len());
                visit_page(page, &batch, charge)
            }).await?;
            return Ok(complete.then_some(inspected));
        }
        for (page, (_, published_rows)) in pages {
            check_cancelled()?;
            let remaining = max_rows - inspected;
            let preflight_rows = match published_rows {
                Some(rows) => Some(rows),
                None if max_rows != usize::MAX => Some(file.page_rows(page, memory).await?),
                None => None,
            };
            if let Some(rows) = preflight_rows {
                check_cancelled()?;
                if rows > remaining { return Ok(None); }
            }
            let (batch, charge) = if file.ensure_parquet(memory).await?.is_some() {
                let (record, charge) = file
                    .decode_event_page(page, memory, DataProjection::PutColumns(put_columns), true)
                    .await?;
                (EventBatch::new(record)?, charge)
            } else {
                file.storage().record_batch_requested();
                file.open(memory).await?;
                decode_point_page(&file, page, put_columns, memory).await?
            };
            let rows = batch.len();
            match preflight_rows {
                Some(expected) if rows != expected => {
                    return Err(Anomaly::from_code(crate::errors::POINT_PAGE_ROWS, "Primary page row count differs from its metadata"));
                }
                Some(_) => {}
                None => {
                    if rows > remaining { return Ok(None); }
                }
            }
            inspected += rows;
            if !visit_page(page, &batch, charge)? { return Ok(None); }
        }
        Ok(Some(inspected))
    }

    async fn point_rows(&self, read: PointRowRead<'_>, loaded: &mut Vec<((TrieKey, u32), Arc<IndexBatch>)>) -> Result<()> {
        let PointRowRead { trie, pages, put_columns, memory, check_cancelled, .. } = read;
        let reused_pages = loaded.len();
        let metadata_key = trie.metadata_key();
        let mut file = PageReader::for_trie(&self.storage, trie)?;
        file = match read_point_directory(&self.storage, &metadata_key, Some(trie), memory).await? {
            Some((point, charge)) => file.with_point_directory(&point, charge)?,
            None => {
                let metadata = read_metadata(&self.storage, metadata_key, Some(trie), memory).await?;
                let require_directory = trie.metadata_file_size.is_some() && !file.is_parquet_data(memory).await?;
                file.with_metadata(&metadata, require_directory, memory)?
            }
        };
        if pages.len() > 1 && memory.snapshot_budget().is_some()
            && let Ok(buffering) = memory.reserve(POINT_READ_AHEAD_WORKSPACE) && file.opened().is_some()
        {
            let opened_file = &file;
            let result = visit_buffered_pages(pages.iter().map(|page| *page as usize), |page| Box::pin(async move {
                opened_file.storage().record_batch_requested();
                let (batch, lease) = opened_file.decode_opened_event_page(page, memory, DataProjection::PutColumns(put_columns), true).await?;
                IndexBatch::from_funded(FundedBatch::admit_transport(batch, lease, None)?, memory)
            }), |page, batch| {
                check_cancelled()?;
                loaded.push(((trie.key.clone(), page as u32), batch));
                Ok(true)
            }).await;
            drop(buffering);
            match result {
                Err(error) if error.is(&Kind::Busy(BusyKind::ResourceExhausted)) => {
                    loaded.truncate(reused_pages);
                    file.clear_layout();
                }
                result => { result?; return Ok(()); }
            }
        }
        for &page in pages {
            let (batch, lease) = file.decode_event_page(page as usize, memory, DataProjection::PutColumns(put_columns), true).await?;
            let batch = IndexBatch::from_funded(FundedBatch::admit_transport(batch, lease, None)?, memory)?;
            loaded.push(((trie.key.clone(), page), batch));
        }
        Ok(())
    }

    async fn open_range(
        &self, _: &TableSlug, trie: &CatalogTrie, memory: &Arc<MemoryBudget>,
        admit: &mut (dyn FnMut(usize) -> Result<()> + Send),
    ) -> Result<OpenedRange> {
        let metadata = read_metadata(&self.storage, trie.metadata_key(), Some(trie), memory).await?;
        // The scan admits the full file descriptor.
        admit(std::mem::size_of::<PageReader>())?;
        let mut file = PageReader::for_trie(&self.storage, trie)?;
        let require_directory = trie.metadata_file_size.is_some() && !file.is_parquet_data(memory).await?;
        file = file.with_metadata(&metadata, require_directory, memory)?;
        let (metadata, point, reservation) = metadata.into_parts();
        let metadata = RangeMetadata::new(metadata, point, reservation);
        Ok(OpenedRange { metadata, file: Box::new(range_scan::PrimaryRangeFile(file)) })
    }
}

fn unopened() -> Anomaly { invalid(crate::errors::PAGE_ROWS, "A page is read before its data file is open") }

/// A primary page for a point read, decoded under the query's budget.
async fn decode_point_page(
    file: &PageReader, page: usize, put_columns: &[String], memory: &Arc<MemoryBudget>,
) -> Result<(EventBatch, Arc<MemoryReservation>)> {
    let opened = file.opened().ok_or_else(unopened)?;
    let reader = &opened.layout.decoder;
    let wire = file.read_page(page, memory).await?;
    tracing::debug!(target: "rtdb::query::point", extent = %file.key(), page, columns = ?put_columns, "Read point event page");
    let bound = opened.layout.page_decode_bound(page, &wire, true)?;
    let charged = memory.reserve(bound)?;
    let batch = reader.decode_event_page(page, page_buffer(wire), put_columns)?;
    Ok((EventBatch::new(batch)?, charged))
}

fn invalid(code: rtdb_value::error::Code, message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(code, message.to_string())
}

/// Visits pages up to the row limit and returns the number of rows visited.
/// `None` means the next page exceeded the limit after any earlier pages were visited.
#[doc(hidden)]
#[cfg(test)]
pub async fn visit_trie_iids(
    storage: &Arc<BufferPool>, trie: &CatalogTrie, limit: usize,
    memory: &Arc<MemoryBudget>, check_cancelled: impl Fn() -> Result<()>, mut visit: impl FnMut(Iid) -> Result<()>,
) -> Result<Option<usize>> {
    check_cancelled()?;
    let mut file = PageReader::new(storage, trie.data_key());
    let pages = file.open(memory).await?.layout.decoder.page_count();
    let mut rows = 0;
    for page in 0..pages {
        check_cancelled()?;
        {
            let opened = file.opened().ok_or_else(unopened)?;
            let decoder = &opened.layout.decoder;
            let metadata = file.read_range(decoder.page_metadata_range(page)?, memory).await?;
            let page_rows = decoder.page_rows(page, metadata.as_slice())?;
            if page_rows > limit - rows { return Ok(None); }

            check_cancelled()?;
            let (batch, _charged) = file.decode_iid_page(page, memory, metadata.as_slice()).await?;
            let column = batch.column_by_name("_iid").ok_or_else(|| invalid(crate::errors::PAGE_IID, "Arrow page has no IID field"))?;
            let iids = IidView::new(column.as_ref())?;
            if iids.len() != page_rows {
                return Err(invalid(crate::errors::PAGE_ROWS, "Arrow IID count differs from the admitted page row count"));
            }
            visit_iids(&check_cancelled, iids, &mut visit)?;
            rows += page_rows;
        }
    }
    Ok(Some(rows))
}

/// Counts rows from persisted IPC message metadata, stopping above the requested limit.
#[doc(hidden)]
#[cfg(test)]
pub async fn trie_row_count_up_to(
    storage: &Arc<BufferPool>, trie: &CatalogTrie, limit: usize,
    memory: &Arc<MemoryBudget>, check_cancelled: impl Fn() -> Result<()>,
) -> Result<Option<usize>> {
    check_cancelled()?;
    let mut file = PageReader::new(storage, trie.data_key());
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

#[cfg(test)]
fn visit_iids(check_cancelled: &impl Fn() -> Result<()>, iids: IidView<'_>, visit: &mut impl FnMut(Iid) -> Result<()>) -> Result<()> {
    for row in 0..iids.len() {
        if row % 1024 == 0 { check_cancelled()?; }
        visit(iids.get(row)?)?;
    }
    Ok(())
}
