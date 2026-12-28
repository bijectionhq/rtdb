#[path = "index_source_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod index_source_step;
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

use {rtdb_storage_encoding::{id::Iid, time::{EventHeader, EventOp}}, rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_format_keys::table_keys::{TableSlug, TrieKey}};

struct IndexScanSource {
    storage: Arc<BufferPool>,
}

pub fn open_source(storage: &Arc<BufferPool>) -> Arc<dyn ScanSource> {
    Arc::new(IndexScanSource { storage: Arc::clone(storage) })
}

type PageBounds = BTreeMap<usize, ((Iid, Iid), Option<usize>)>;
type LoadedPages = Vec<((TrieKey, u32), Arc<IndexBatch>)>;

/// The settlement and accounting shared by successive rounds of one point read.
struct PointPass<'a, 'p, 'v> {
    read: PointRead<'a>,
    pages: &'p PageBounds,
    visit: &'p mut PointVisitor<'v>,
    rows: Option<PointSettling>,
    inspected: usize,
}

impl PointPass<'_, '_, '_> {
    async fn read_round(&mut self, file: &mut PageReader, round: Vec<SoughtPage>) -> Result<bool> {
        let read = &self.read;
        if index_source_step::buffer_events(read.read_ahead, read.max_rows, read.keys.is_some(), round.len())
            && let Ok(_buffering) = read.memory.reserve(POINT_READ_AHEAD_WORKSPACE)
            && file.opened().is_some()
        {
            return self.buffered(file, &round).await;
        }
        for sought in round {
            if !self.serial_page(file, sought.page).await? { return Ok(false); }
        }
        Ok(true)
    }

    async fn buffered(&mut self, file: &PageReader, round: &[SoughtPage]) -> Result<bool> {
        let PointRead { check_cancelled, memory, reuse, .. } = self.read;
        let put_columns = reuse.map_or(&[][..], |reuse| reuse.put_columns());
        visit_buffered_pages(round.iter().map(|page| page.page), |page| Box::pin(async move {
            check_cancelled()?;
            file.storage().record_batch_requested();
            decode_point_page(file, page, put_columns, memory).await
        }), |page, (batch, charge)| {
            check_cancelled()?;
            let expected = self.pages.get(&page).and_then(|(_, rows)| *rows);
            self.accept(file, page, expected, batch, charge)
        }).await
    }

    async fn serial_page(&mut self, file: &mut PageReader, page: usize) -> Result<bool> {
        let PointRead { check_cancelled, memory, max_rows, reuse, .. } = self.read;
        check_cancelled()?;
        let mut expected = self.pages.get(&page).and_then(|(_, rows)| *rows);
        if index_source_step::requires_count(expected, max_rows) {
            expected = Some(file.page_rows(page, memory).await?);
        }
        if let Some(count) = expected {
            check_cancelled()?;
            if !index_source_step::within_limit(max_rows, self.inspected, count) { return Ok(false); }
        }
        let put_columns = reuse.map_or(&[][..], |reuse| reuse.put_columns());
        let (batch, charge) = serial_batch(file, page, put_columns, memory).await?;
        if expected.is_none() && !index_source_step::within_limit(max_rows, self.inspected, batch.len()) { return Ok(false); }
        self.accept(file, page, expected, batch, charge)
    }

    fn accept(
        &mut self, file: &PageReader, page: usize, expected: Option<usize>, batch: EventBatch, charge: Arc<MemoryReservation>,
    ) -> Result<bool> {
        if !index_source_step::count_matches(expected, batch.len()) {
            return Err(file.damaged("Data page differs from its published row count"));
        }
        self.inspected = index_source_step::inspected_rows(self.inspected, batch.len());
        let page = u32::try_from(page).map_err(|error| invalid(crate::errors::POINT_PAGE, error.to_string()))?;
        if batch.is_empty() { return Ok(true); }
        let asked = self.asked_rows(&batch)?;
        let mut matched_put = false;
        for (row, header) in asked {
            matched_put = index_source_step::matched_put(matched_put, header.op == EventOp::Put);
            let event = PointEvent { header, origin: batch.origin(row)?, page,
                row: u32::try_from(row).map_err(|error| invalid(crate::errors::POINT_ROW, error.to_string()))? };
            if !(self.visit)(event, batch.entity_key(row)?)? { return Ok(false); }
        }
        if let Some(reuse) = index_source_step::reuse_page(matched_put, self.read.reuse) {
            reuse.keep((self.read.trie.key.clone(), page), &batch, charge);
        }
        Ok(true)
    }

    fn asked_rows(&mut self, batch: &EventBatch) -> Result<Vec<(usize, EventHeader)>> {
        let iids = batch.iids()?;
        let mut asked = Vec::new();
        for row in 0..batch.len() {
            if let Some(keys) = self.read.keys && !keys.contains(&iids.get(row)?) { continue; }
            let Some(header) = self.read.trie.clip_header(batch.header(row)?) else { continue; };
            asked.push((row, header));
        }
        if let Some(rows) = &mut self.rows {
            for (_, header) in &asked { rows.offer(*header); }
            rows.settle()?;
            asked.retain(|(_, header)| rows.keeps(*header));
        }
        Ok(asked)
    }
}

async fn serial_batch(
    file: &mut PageReader, page: usize, put_columns: &[String], memory: &Arc<MemoryBudget>,
) -> Result<(EventBatch, Arc<MemoryReservation>)> {
    if file.ensure_parquet(memory).await?.is_some() {
        let (record, charge) = file.decode_event_page(page, memory, DataProjection::PutColumns(put_columns), true).await?;
        return Ok((file.events(record)?, charge));
    }
    file.storage().record_batch_requested();
    file.open(memory).await?;
    decode_point_page(file, page, put_columns, memory).await
}

async fn route_points(storage: &Arc<BufferPool>, read: &PointRead<'_>) -> Result<(RoutedPages, Vec<Vec<Iid>>)> {
    let PointRead { memory, check_cancelled, slug, trie, keys, settling, .. } = *read;
    let mut routed = route_pages(storage, memory, check_cancelled, slug, trie,
        |lower, upper| keys.is_none_or(|keys| keys.intersects(lower, upper))).await?;
    // Membership blocks give the rows in retained page order. Files without blocks tell none.
    let mut held = Vec::new();
    if let Some(keys) = keys {
        routed.retain_matching(memory, check_cancelled, |block| {
            if settling.is_none() { return keys.iter().any(|iid| block.contains(iid)); }
            let found: Vec<Iid> = keys.iter().filter(|iid| block.contains(*iid)).collect();
            let holds = index_source_step::holds_rows(found.len());
            if holds { held.push(found); }
            holds
        }).await?;
    }
    Ok((routed, held))
}

fn sought_pages(pages: &PageBounds, held: Vec<Vec<Iid>>, settling: Option<&PointSettling>) -> Vec<SoughtPage> {
    let mut held = held.into_iter();
    pages.iter().map(|(&page, &((lower, upper), _))| SoughtPage {
        page,
        iids: settling.map_or_else(Vec::new, |rows| held.next().unwrap_or_else(|| rows.within(lower, upper))),
        newest: None,
    }).collect()
}

async fn row_file(storage: &Arc<BufferPool>, read: &PointRowRead<'_>) -> Result<PageReader> {
    let PointRowRead { trie, memory, .. } = *read;
    let metadata_key = trie.metadata_key();
    let file = PageReader::for_trie(storage, trie)?;
    match read_point_directory(storage, &metadata_key, Some(trie), memory).await? {
        Some((point, charge)) => file.with_point_directory(&point, charge),
        None => {
            let metadata = read_metadata(storage, metadata_key, Some(trie), memory).await?;
            let require_directory = trie.metadata_file_size.is_some() && !file.is_parquet_data(memory).await?;
            file.with_metadata(&metadata, require_directory, memory)
        }
    }
}

async fn buffered_rows(file: &PageReader, read: &PointRowRead<'_>, loaded: &mut LoadedPages) -> Result<bool> {
    let PointRowRead { trie, pages, put_columns, memory, check_cancelled, .. } = *read;
    visit_buffered_pages(pages.iter().map(|page| *page as usize), |page| Box::pin(async move {
        file.storage().record_batch_requested();
        let (batch, lease) = file.decode_opened_event_page(page, memory, DataProjection::PutColumns(put_columns), true).await?;
        IndexBatch::from_funded(FundedBatch::admit_transport(batch, lease, None)?, memory)
    }), |page, batch| {
        check_cancelled()?;
        loaded.push(((trie.key.clone(), page as u32), batch));
        Ok(true)
    }).await
}

async fn try_buffered_rows(file: &mut PageReader, read: &PointRowRead<'_>, loaded: &mut LoadedPages) -> Result<bool> {
    if !index_source_step::buffer_rows(read.pages.len(), read.memory.snapshot_budget().is_some()) { return Ok(false); }
    let Ok(buffering) = read.memory.reserve(POINT_READ_AHEAD_WORKSPACE) else { return Ok(false); };
    if file.opened().is_none() { return Ok(false); }
    let reused = loaded.len();
    let result = buffered_rows(file, read, loaded).await;
    drop(buffering);
    if let Err(error) = result {
        let Some(keep) = index_source_step::retry_serial(error.is_memory_exhausted(), reused) else { return Err(error); };
        loaded.truncate(keep);
        file.clear_layout();
        return Ok(false);
    }
    Ok(true)
}

#[async_trait::async_trait]
impl ScanSource for IndexScanSource {
    async fn point_events(&self, read: PointRead<'_>, visit: &mut PointVisitor<'_>) -> Result<Option<usize>> {
        let (routed, held) = route_points(&self.storage, &read).await?;
        let RoutedPages { mut file, pages, .. } = routed;
        let mut unread = sought_pages(&pages, held, read.settling);
        if let Some(rows) = read.settling && share_a_row(&unread) {
            newest_first(&self.storage, read.trie, read.memory, rows, &mut unread).await?;
        }
        let rows = read.settling.cloned();
        let mut pass = PointPass { read, pages: &pages, visit, rows, inspected: 0 };
        loop {
            let round = match &pass.rows {
                Some(rows) => rows.next_round(&mut unread),
                None => std::mem::take(&mut unread),
            };
            if round.is_empty() { return Ok(Some(pass.inspected)); }
            if !pass.read_round(&mut file, round).await? { return Ok(None); }
        }
    }

    async fn point_rows(&self, read: PointRowRead<'_>, loaded: &mut Vec<((TrieKey, u32), Arc<IndexBatch>)>) -> Result<()> {
        let mut file = row_file(&self.storage, &read).await?;
        if try_buffered_rows(&mut file, &read, loaded).await? { return Ok(()); }
        let PointRowRead { trie, pages, put_columns, memory, .. } = read;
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
    let _scratch = memory.reserve(index_source_step::scratch_bytes(pages.len()))?;
    // One data page can have several leaves, and each of them must rule it out.
    let mut times = pages.iter().map(|page| (page.page, None)).collect::<BTreeMap<usize, Option<(bool, Option<i64>)>>>();
    for node in metadata.nodes() {
        let MetadataNode::Leaf { data_page_index, columns } = node else { continue; };
        let Some(known) = times.get_mut(data_page_index) else { continue; };
        let leaf = TemporalSummary::of_leaf(&columns.statistics()?.times());
        let observed = (rows.admits(leaf), leaf.map(|leaf| leaf.max_system_from.0));
        *known = Some(index_source_step::include_leaf(*known, observed));
    }
    pages.retain_mut(|page| match times.get(&page.page).copied().flatten() {
        Some((admitted, newest)) => { page.newest = newest.map(Timestamp); admitted }
        None => true,
    });
    pages.sort_by_key(|page| Reverse(index_source_step::sort_time(page.newest.map(|time| time.0))));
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
