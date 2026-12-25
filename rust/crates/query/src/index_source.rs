mod range_scan;

use crate::invalid;
use std::{cmp::Reverse, collections::BTreeMap, sync::Arc};

use rtdb_unit_store::cache::BufferPool;
use rtdb_columnar::FundedBatch;
#[cfg(test)]
use rtdb_columnar::IidView;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::{batch::EventBatch, metadata::MetadataNode, trie::TemporalSummary};
use rtdb_fold_persisted::persisted::{DataProjection, PageReader, RoutedPages, page_buffer, read_metadata, read_point_directory, refuse_uncleared, route_pages};
use rtdb_catalog::CatalogTrie;
use rtdb_fold_persisted::live::IndexBatch;
use rtdb_query_scan::{OpenedRange, RangeMetadata, POINT_READ_AHEAD_WORKSPACE, PointEvent, PointRead, PointRowRead, PointSettling, PointVisitor, ScanSource, SoughtPage, share_a_row, visit_buffered_pages};

use {rtdb_value::{error::{Anomaly, Result}, id::Iid, time::EventOp, timestamp::Timestamp}, rtdb_format::table_keys::{TableSlug, TrieKey}};

struct IndexScanSource {
    storage: Arc<BufferPool>,
}

pub fn open_source(storage: &Arc<BufferPool>) -> Arc<dyn ScanSource> {
    Arc::new(IndexScanSource { storage: Arc::clone(storage) })
}

#[async_trait::async_trait]
impl ScanSource for IndexScanSource {
    async fn point_events(&self, read: PointRead<'_>, visit: &mut PointVisitor<'_>) -> Result<Option<usize>> {
        let PointRead { slug, trie, keys, max_rows, read_ahead, reuse, settling, memory, check_cancelled } = read;
        let mut routed = route_pages(&self.storage, memory, check_cancelled, slug, trie,
            |lower, upper| keys.is_none_or(|keys| keys.intersects(lower, upper))).await?;
        // The rows that each page kept may hold, in the order of the pages. A file without membership blocks tells none.
        let mut held = Vec::new();
        if let Some(keys) = keys {
            routed.retain_matching(memory, check_cancelled, |block| {
                if settling.is_none() { return keys.iter().any(|iid| block.contains(iid)); }
                let found: Vec<Iid> = keys.iter().filter(|iid| block.contains(*iid)).collect();
                let holds = !found.is_empty();
                if holds { held.push(found); }
                holds
            }).await?;
        }
        let RoutedPages { mut file, pages, .. } = routed;
        let mut held = held.into_iter();
        let mut unread: Vec<SoughtPage> = pages.iter().map(|(&page, &((lower, upper), _))| SoughtPage {
            page,
            iids: settling.map_or_else(Vec::new, |rows| held.next().unwrap_or_else(|| rows.within(lower, upper))),
            newest: None,
        }).collect();
        if let Some(rows) = settling && share_a_row(&unread) {
            newest_first(&self.storage, trie, memory, rows, &mut unread).await?;
        }
        let mut rows = settling.cloned();
        let mut inspected = 0usize;
        let put_columns = reuse.map_or(&[][..], |reuse| reuse.put_columns());
        let mut visit_page = |page: usize, batch: &EventBatch, charge: Arc<MemoryReservation>, rows: &mut Option<PointSettling>| -> Result<bool> {
            let page = u32::try_from(page).map_err(|error| invalid(crate::errors::POINT_PAGE, error.to_string()))?;
            if batch.is_empty() { return Ok(true); }
            let iids = batch.iids()?;
            let mut asked = Vec::new();
            for row in 0..batch.len() {
                if let Some(keys) = keys
                    && !keys.contains(&iids.get(row)?) { continue; }
                let Some(header) = trie.clip_header(batch.header(row)?) else { continue; };
                asked.push((row, header));
            }
            if let Some(rows) = rows {
                for (_, header) in &asked { rows.offer(*header); }
                rows.settle()?;
                asked.retain(|(_, header)| rows.keeps(*header));
            }
            let mut matched_put = false;
            for (row, header) in asked {
                matched_put |= header.op == EventOp::Put;
                let event = PointEvent { header, origin: batch.origin(row)?, page,
                    row: u32::try_from(row).map_err(|error| invalid(crate::errors::POINT_ROW, error.to_string()))? };
                if !visit(event, batch.entity_key(row)?)? { return Ok(false); }
            }
            if matched_put && let Some(reuse) = reuse {
                reuse.keep((trie.key.clone(), page), batch, charge);
            }
            Ok(true)
        };
        loop {
            let round = match &rows {
                Some(rows) => rows.next_round(&mut unread),
                None => std::mem::take(&mut unread),
            };
            if round.is_empty() { return Ok(Some(inspected)); }
            if read_ahead && max_rows == usize::MAX && keys.is_some() && round.len() > 1
                && let Ok(_buffering) = memory.reserve(POINT_READ_AHEAD_WORKSPACE)
                && file.opened().is_some()
            {
                let file = &file;
                let complete = visit_buffered_pages(round.iter().map(|page| page.page), |page| Box::pin(async move {
                    check_cancelled()?;
                    file.storage().record_batch_requested();
                    decode_point_page(file, page, put_columns, memory).await
                }), |page, (batch, charge)| {
                    check_cancelled()?;
                    if pages.get(&page).and_then(|(_, rows)| *rows).is_some_and(|rows| rows != batch.len()) {
                        return Err(file.damaged("Data page differs from its published row count"));
                    }
                    inspected = inspected.saturating_add(batch.len());
                    visit_page(page, &batch, charge, &mut rows)
                }).await?;
                if !complete { return Ok(None); }
                continue;
            }
            for SoughtPage { page, .. } in round {
                check_cancelled()?;
                let remaining = max_rows - inspected;
                let preflight_rows = match pages.get(&page).and_then(|(_, rows)| *rows) {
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
                    (file.events(record)?, charge)
                } else {
                    file.storage().record_batch_requested();
                    file.open(memory).await?;
                    decode_point_page(&file, page, put_columns, memory).await?
                };
                let count = batch.len();
                match preflight_rows {
                    Some(expected) if count != expected => {
                        return Err(file.damaged("Data page differs from its published row count"));
                    }
                    Some(_) => {}
                    None => {
                        if count > remaining { return Ok(None); }
                    }
                }
                inspected += count;
                if !visit_page(page, &batch, charge, &mut rows)? { return Ok(None); }
            }
        }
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
                Err(error) if error.is_memory_exhausted() => {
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

/// Puts the page with the newest versions first and leaves out those that hold nothing that counts at the cut of `rows`.
async fn newest_first(
    storage: &Arc<BufferPool>, trie: &CatalogTrie, memory: &Arc<MemoryBudget>, rows: &PointSettling, pages: &mut Vec<SoughtPage>,
) -> Result<()> {
    let (metadata, _point, _charge) = read_metadata(storage, trie.metadata_key(), Some(trie), memory).await?.into_parts();
    let _scratch = memory.reserve(pages.len().saturating_mul(96))?;
    // One data page can have several leaves, and each of them must rule it out.
    let mut times = pages.iter().map(|page| (page.page, None)).collect::<BTreeMap<usize, Option<(bool, Option<Timestamp>)>>>();
    for node in metadata.nodes() {
        let MetadataNode::Leaf { data_page_index, columns } = node else { continue; };
        let Some(known) = times.get_mut(data_page_index) else { continue; };
        let leaf = TemporalSummary::of_leaf(&columns.statistics()?.times());
        let (admitted, newest) = (rows.admits(leaf), leaf.map(|leaf| leaf.max_system_from));
        *known = Some(match *known {
            Some((before, seen)) => (before || admitted, seen.zip(newest).map(|(seen, newest)| seen.max(newest))),
            None => (admitted, newest),
        });
    }
    pages.retain_mut(|page| match times.get(&page.page).copied().flatten() {
        Some((admitted, newest)) => { page.newest = newest; admitted }
        None => true,
    });
    pages.sort_by_key(|page| Reverse(page.newest.unwrap_or(Timestamp::MAX)));
    Ok(())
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
    let bound = opened.layout.page_decode_bound(page, &wire, true).map_err(|error| file.told(error))?;
    let charged = memory.reserve(bound)?;
    let batch = page_buffer(reader, page, wire).and_then(|wire| reader.decode_event_page(page, wire, put_columns))
        .and_then(|batch| {
            refuse_uncleared(rtdb_columnar::page_holds_only_rows(&batch)?, memory)?;
            Ok(batch)
        })
        .map_err(|error| file.told(error))?;
    Ok((file.events(batch)?, charged))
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
