use std::{collections::{BTreeMap, BTreeSet}, ops::Range, sync::Arc};

use arrow_buffer::Buffer;
use futures::{FutureExt, TryStreamExt};
use rtdb_catalog::CatalogTrie;
use rtdb_plan::IidScope;
use rtdb_query_scan::{PointPages, PointSettling};
use rtdb_format::entity_history::{self, HistoryPage, HistoryRange, HistoryRoot};
use rtdb_format::metadata::iid_path::path_contains;
use rtdb_format_keys::table_keys::TableSlug;
use rtdb_fold_persisted::live::{LiveTable, LocatedRows, RowSource};
use rtdb_unit_contract::key::ObjectKey;
use rtdb_unit_store::{
    cache::{BufferPool, CacheLease},
    decoded_page::{ResidentHistoryDirectory, ResidentHistoryPage},
};
use {rtdb_storage_encoding::{id::Iid, time::EventHeader}, rtdb_value::error::{Anomaly, Result}, rtdb_budget::memory::{MemoryBudget, MemoryReservation}};

use super::{LocatedHistoryEvent, PointRowLocation, ResolvedPointRow, ScanRequest, primary_point_events};

#[path = "entity_history_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod entity_history_step;
use entity_history_step as step;

pub(crate) struct HistoryObject<'a> {
    storage: &'a BufferPool,
    key: ObjectKey,
    file_size: u64,
    root_stats: Option<[u8; 44]>,
    memory: &'a Arc<MemoryBudget>,
}

impl<'a> HistoryObject<'a> {
    pub(crate) fn open(request: &ScanRequest<'a>, key: ObjectKey, file_size: u64, root_stats: Option<[u8; 44]>) -> Self {
        Self { storage: request.storage.as_ref(), key, file_size, root_stats, memory: request.memory }
    }

    pub(crate) async fn read(&self, range: Range<u64>) -> Result<CacheLease> {
        Ok(self.storage.scan_known_range(&self.key, self.file_size, range, self.memory).await?)
    }
}

fn history_cache_fingerprint(tag: u64, root_stats: &[u8; 44], range: &Range<u64>) -> u64 {
    let mut h = tag ^ range.start.rotate_left(17) ^ range.end.rotate_left(41);
    for chunk in root_stats.chunks_exact(8) {
        let word = u64::from_le_bytes(chunk.try_into().unwrap_or([0; 8]));
        h = h.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ word;
    }
    h
}

#[cfg(test)]
pub(crate) async fn table_point_rows(request: &ScanRequest<'_>, keys: &BTreeSet<Iid>) -> Result<Option<Vec<ResolvedPointRow>>> {
    table_point_rows_with_pages(request, keys, None).await
}

pub(crate) async fn table_point_rows_with_pages(
    request: &ScanRequest<'_>, keys: &BTreeSet<Iid>, pages: Option<&PointPages>,
) -> Result<Option<Vec<ResolvedPointRow>>> {
    let table = &request.scan.table.name.table;
    if !history_answers(request) { return Ok(None); }
    // Entity-history sidecars carry headers only. Resolve through the primary scan when it needs attachments.
    if !rtdb_fold_persisted::erasure::unit_mask_columns(request.snapshot.lineage_erasures(), table).is_empty() { return Ok(None); }
    let read_ahead = request.memory.snapshot_budget().is_some();
    let read = read_history(request, keys, read_ahead, pages).await;
    if !step::reads_again(ran_out(&read), read_ahead, pages.is_some()) { return leave_to_scan(read); }
    if let Some(pages) = pages { pages.clear(); }
    leave_to_scan(read_history(request, keys, false, None).await)
}

/// Whether the entity history holds every version that the read may ask for.
fn history_answers(request: &ScanRequest<'_>) -> bool {
    let table = &request.scan.table.name.table;
    let retired = rtdb_storage_encoding::id::TableRef::retired_owned_schema(&table.schema);
    step::answers(retired, request.bounds.system_time.is_point(), request.bounds.valid_time.is_point())
        && !rtdb_query_scan::cold_archive_overlaps_scan(
            request.snapshot, table, request.bounds, projects_temporal(request), request.scan.clamp_valid_time, false,
        )
}

fn projects_temporal(request: &ScanRequest<'_>) -> bool {
    request.scan.columns.iter().any(|field| {
        matches!(field.name.as_str(), "_valid_from" | "_valid_to" | "_system_from" | "_system_to")
    })
}

fn ran_out<T>(read: &Result<T>) -> bool {
    matches!(read, Err(error) if error.is_memory_exhausted())
}

/// Declines a read that ran out of memory: the scan gives the same answer and holds one task of rows at a time.
fn leave_to_scan<T>(read: Result<Option<T>>) -> Result<Option<T>> {
    if ran_out(&read) { Ok(None) } else { read }
}

type KeyedEvent = (LocatedHistoryEvent<()>, Option<Vec<u8>>);

/// The versions that one file holds of the rows asked, with the memory that they take.
struct FileRows {
    rows: Vec<KeyedEvent>,
    reservation: Arc<MemoryReservation>,
    key_bytes: usize,
}

impl FileRows {
    fn new(memory: &Arc<MemoryBudget>) -> Result<Self> {
        Ok(Self { rows: Vec::new(), reservation: memory.reserve(step::versions_charge(0, 0))?, key_bytes: 0 })
    }

    fn push(&mut self, event: LocatedHistoryEvent<()>, key: Option<&[u8]>) -> Result<bool> {
        self.key_bytes = step::sum(self.key_bytes, key.map_or(0, <[u8]>::len));
        charge_history(&mut self.reservation, step::sum(self.rows.len(), 1), self.key_bytes)?;
        self.rows.push((event, key.map(<[u8]>::to_vec)));
        Ok(true)
    }
}

/// The versions held of each row, with the memory that they take.
struct Gathered {
    charge: Arc<MemoryReservation>,
    histories: BTreeMap<Iid, Vec<LocatedHistoryEvent<()>>>,
    identities: BTreeMap<Iid, Option<Vec<u8>>>,
    count: usize,
    key_bytes: usize,
}

impl Gathered {
    fn new(memory: &Arc<MemoryBudget>, keys: usize) -> Result<Self> {
        let charge = memory.reserve(step::keys_charge(keys))?;
        Ok(Self { charge, histories: BTreeMap::new(), identities: BTreeMap::new(), count: 0, key_bytes: 0 })
    }

    fn charge(&mut self, rows: usize, key_bytes: usize) -> Result<()> {
        self.count = step::sum(self.count, rows);
        self.key_bytes = step::sum(self.key_bytes, key_bytes);
        charge_history(&mut self.charge, self.count, self.key_bytes)
    }

    fn charged(&mut self, read: Option<FileRows>) -> Result<Option<FileRows>> {
        if let Some(read) = &read { self.charge(read.rows.len(), read.key_bytes)?; }
        Ok(read)
    }

    /// Holds a live version. False where its row stands for two entities.
    fn take_live(&mut self, header: EventHeader, source: RowSource) -> Result<bool> {
        let batch = source.batch.view();
        let key = batch.entity_key(source.row)?;
        self.charge(1, key.map_or(0, <[u8]>::len))?;
        if !same_identity(&mut self.identities, header.iid, key.map(<[u8]>::to_vec)) { return Ok(false); }
        let origin = batch.origin(source.row)?;
        let event = LocatedHistoryEvent { header, origin, witness: None, location: PointRowLocation::Live(source) };
        rtdb_storage_encoding::rows::push_under(&mut self.histories, header.iid, event);
        Ok(true)
    }

    /// Holds a version of a file. False where its row stands for two entities.
    fn take(&mut self, (event, key): KeyedEvent) -> bool {
        let same = same_identity(&mut self.identities, event.header.iid, key);
        if same { rtdb_storage_encoding::rows::push_under(&mut self.histories, event.header.iid, event); }
        same
    }

    /// Settles the rows of one file, holds what the answer may still depend on and drops the rest.
    fn take_file(&mut self, settling: &mut PointSettling, read: FileRows) -> Result<bool> {
        for (row, _) in &read.rows { settling.offer(row.header); }
        settling.settle()?;
        for row in read.rows {
            if settling.keeps(row.0.header) && !self.take(row) { return Ok(false); }
        }
        self.drop_settled(settling);
        Ok(true)
    }

    /// Drops the versions that the answer no longer depends on.
    fn drop_settled(&mut self, settling: &PointSettling) {
        for events in self.histories.values_mut() { events.retain(|event| settling.keeps(event.header)); }
        self.count = self.histories.values().map(Vec::len).sum();
    }
}

/// Reads the versions of each key down to the one at which its read stops ([`PointSettling`]): the live ones, then the files,
/// the one written last first.
async fn read_history(
    request: &ScanRequest<'_>, keys: &BTreeSet<Iid>, read_ahead: bool, pages: Option<&PointPages>,
) -> Result<Option<Vec<ResolvedPointRow>>> {
    let mut gathered = Gathered::new(request.memory, keys.len())?;
    let files = last_written_first(request)?;
    let mut segments = request.snapshot.iter_segments(&request.scan.table.name.table).peekable();
    let ordered;
    let ids = if keys.len() == 1 && let Some(key) = keys.first() {
        std::slice::from_ref(key)
    } else {
        ordered = keys.iter().copied().collect::<Vec<_>>();
        ordered.as_slice()
    };
    let first = if let Some(segment) = segments.next() {
        if request.cancellation.is_cancelled() { return Err(cancelled()); }
        let positions = segment.batch_iid_rows(ids, request.memory)?;
        if files.is_empty() && segments.peek().is_none() && positions.iter().all(|(_, span)| span.len() <= 1) {
            return resolve_single_versions(request, segment, positions);
        }
        Some((segment, positions))
    } else { None };
    let Some(mut settling) = request.settling(keys)? else { return Ok(None); };
    if let Some((segment, positions)) = first
        && !gather_segment(request, segment, positions, &mut settling, &mut gathered)? { return Ok(None); }
    for segment in segments {
        if request.cancellation.is_cancelled() { return Err(cancelled()); }
        let positions = segment.batch_iid_rows(ids, request.memory)?;
        if !gather_segment(request, segment, positions, &mut settling, &mut gathered)? { return Ok(None); }
    }
    if !files.is_empty() && !gather_files(request, keys, files, read_ahead, pages, &mut settling, &mut gathered).await? {
        return Ok(None);
    }
    request.resolve_point(gathered.histories)
        .map(|rows| rows.map(|rows| rows.into_iter().map(|(row, _)| row).collect()))
}

type LiveSpans = Vec<(Option<Arc<LocatedRows>>, Range<usize>)>;

/// One segment, no files, at most one version per requested IID. In key order there is
/// nothing to merge, no other identity to compare and no stop position to retain.
#[allow(clippy::indexing_slicing, reason = "Each span from batch_iid_rows lies inside both vectors of its located leaf.")]
fn resolve_single_versions(
    request: &ScanRequest<'_>, segment: &LiveTable, positions: LiveSpans,
) -> Result<Option<Vec<ResolvedPointRow>>> {
    let basis = request.basis.temporal_basis(request.bounds.system_time.upper())?;
    let Some(mut resolver) = rtdb_query_scan::point_resolver(request.bounds, request.scan.clamp_valid_time, basis)?
        else { return Ok(None); };
    let mut visible = Vec::with_capacity(positions.len());
    for (rows, mut range) in positions {
        if request.cancellation.is_cancelled() { return Err(cancelled()); }
        let (Some(rows), Some(index)) = (rows, range.next()) else { continue; };
        let header = rows.headers()[index];
        if !request.snapshot.admits_event_position(&header) { continue; }
        let source = segment.row_at(rows.locations()[index])?;
        let origin = source.batch.view().origin(source.row)?;
        if let std::ops::ControlFlow::Break(Some(visibility)) = resolver.resolve(header)? {
            visible.push(ResolvedPointRow {
                version: header.version(), origin, location: PointRowLocation::Live(source), visibility,
            });
        }
    }
    Ok(Some(visible))
}

/// Settle one segment as a unit, then open only the surviving versions from the same leaf positions.
#[allow(clippy::indexing_slicing, reason = "Each span from batch_iid_rows lies inside both vectors of its located leaf.")]
fn gather_segment(
    request: &ScanRequest<'_>, segment: &LiveTable, positions: LiveSpans, settling: &mut PointSettling, gathered: &mut Gathered,
) -> Result<bool> {
    for (rows, range) in &positions {
        if request.cancellation.is_cancelled() { return Err(cancelled()); }
        let Some(rows) = rows else { continue; };
        for index in range.clone() { settling.offer(rows.headers()[index]); }
    }
    settling.settle()?;
    for (rows, range) in positions {
        if request.cancellation.is_cancelled() { return Err(cancelled()); }
        let Some(rows) = rows else { continue; };
        for index in range {
            let header = rows.headers()[index];
            if settling.keeps(header) && !gathered.take_live(header, segment.row_at(rows.locations()[index])?)? {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

/// Gathers the versions of the files, several files at a time. False where the entity history cannot answer.
async fn gather_files(
    request: &ScanRequest<'_>, keys: &BTreeSet<Iid>, files: Vec<&CatalogTrie>, read_ahead: bool, pages: Option<&PointPages>,
    settling: &mut PointSettling, gathered: &mut Gathered,
) -> Result<bool> {
    let mut sources = files.into_iter();
    let slug = request.snapshot.table_entry(&request.scan.table.name.table).map(|entry| &entry.slug);
    let mut reads = futures::stream::FuturesOrdered::new();
    loop {
        if !open_files(request, slug, keys, settling, &mut sources, read_ahead, pages, &mut reads) { return Ok(false); }
        let Some(read) = next_rows(&mut reads, read_ahead, gathered).await? else { return Ok(true); };
        if !gathered.take_file(settling, read)? { return Ok(false); }
    }
}

/// Opens files until as many are read as may be, or none is left. False where the table has files and no entry.
fn open_files<'f>(
    request: &'f ScanRequest<'_>, slug: Option<&'f TableSlug>, keys: &BTreeSet<Iid>, settling: &PointSettling,
    sources: &mut impl Iterator<Item = &'f CatalogTrie>, read_ahead: bool, pages: Option<&'f PointPages>,
    reads: &mut futures::stream::FuturesOrdered<futures::future::BoxFuture<'f, Result<FileRows>>>,
) -> bool {
    while step::opens_more(reads.len()) {
        let Some((trie, open)) = next_open(keys, settling, sources) else { break; };
        let within = settling.of_file(&open);
        let Some(slug) = slug else { return false; };
        reads.push_back(read_file(request, slug, trie, open, within, read_ahead, pages).boxed());
    }
    true
}

/// The rows of the file that was opened first, charged for. None once every file is read.
async fn next_rows<F: Future<Output = Result<FileRows>>>(
    reads: &mut futures::stream::FuturesOrdered<F>, read_ahead: bool, gathered: &mut Gathered,
) -> Result<Option<FileRows>> {
    let next = reads.try_next().await.and_then(|read| gathered.charged(read));
    if step::awaits_reads(read_ahead, ran_out(&next)) {
        while reads.try_next().await.transpose().is_some() {}
    }
    next
}

/// The files of the table. A file under a cap names no last position. It comes last and is always opened. Of two files with one
/// last position the one without a date comes first, since it holds the current versions.
fn last_written_first<'a>(request: &ScanRequest<'a>) -> Result<Vec<&'a CatalogTrie>> {
    let mut files = request.snapshot.trie_entries(&request.scan.table.name.table)?;
    files.sort_by_key(|trie| std::cmp::Reverse((trie.written_through(), trie.key.through(), trie.key.recency().is_none())));
    Ok(files)
}

/// The next file that may hold a version of a row whose read has not stopped, with those rows.
fn next_open<'a>(
    keys: &BTreeSet<Iid>, settling: &PointSettling, sources: &mut impl Iterator<Item = &'a CatalogTrie>,
) -> Option<(&'a CatalogTrie, BTreeSet<Iid>)> {
    sources.map(|trie| (trie, open_rows(keys, settling, trie))).find(|(_, open)| !open.is_empty())
}

fn open_rows(keys: &BTreeSet<Iid>, settling: &PointSettling, trie: &CatalogTrie) -> BTreeSet<Iid> {
    keys.iter().copied()
        .filter(|key| path_contains(trie.key.part(), *key) && settling.takes_file(*key, trie.written_through())).collect()
}

/// Reads the versions of the open rows in one file: from its entity history, or from the file itself where it has none.
async fn read_file(
    request: &ScanRequest<'_>, slug: &TableSlug, trie: &CatalogTrie, open: BTreeSet<Iid>, within: PointSettling,
    read_ahead: bool, pages: Option<&PointPages>,
) -> Result<FileRows> {
    if request.cancellation.is_cancelled() { return Err(cancelled()); }
    let mut found = FileRows::new(request.memory)?;
    if let Some(listed) = listed_ranges(request, slug, trie, &open).await? {
        read_ranges(request, trie, &listed, &open, &mut found).await?;
    } else {
        primary_point_events(request, slug, trie, Some(IidScope::Set(&open)), usize::MAX, read_ahead, pages, Some(&within),
            |event, key| found.push(event, key)).await?;
    }
    Ok(found)
}

/// The ranges of an entity history that hold the rows asked, with the memory of the directory that names them.
struct ListedRanges<'a> {
    file: HistoryObject<'a>,
    ranges: Vec<HistoryRange>,
    _directory: (Option<CacheLease>, Arc<MemoryReservation>),
}

/// The ranges of a directory that hold the rows asked, with what keeps the directory in memory.
type HeldRanges = (Vec<HistoryRange>, Option<CacheLease>, Arc<MemoryReservation>);

/// The entity history of a file, with the root of its directory. None where the file has none.
fn history_object<'a>(request: &ScanRequest<'a>, trie: &CatalogTrie) -> Result<Option<(HistoryObject<'a>, HistoryRoot)>> {
    let Some((record, object)) = trie.intrinsic_artefact(rtdb_catalog::derived::entity_history::DESCRIPTOR) else { return Ok(None); };
    let root = HistoryRoot::decode(record.stats(), record.file_size())?;
    let Ok(file_size) = u64::try_from(record.file_size()) else { return Ok(None); };
    Ok(Some((HistoryObject::open(request, object.key.clone(), file_size, record.stats().try_into().ok()), root)))
}

/// None where the file has no entity history, or where a row takes several of its ranges. The directory records no times, so
/// only the primary file tells which of them are newest.
async fn listed_ranges<'a>(
    request: &ScanRequest<'a>, slug: &TableSlug, trie: &CatalogTrie, open: &BTreeSet<Iid>,
) -> Result<Option<ListedRanges<'a>>> {
    let Some((file, root)) = history_object(request, trie)? else { return Ok(None); };
    let owner = entity_history::owner(slug, &trie.key);
    let (ranges, lease, reservation) = match file.root_stats {
        Some(stats) => cached_ranges(&file, root, owner, stats, open).await?,
        None => direct_ranges(&file, root, owner, open).await?,
    };
    if ranges_share_a_row(&ranges, open) { return Ok(None); }
    Ok(Some(ListedRanges { file, ranges, _directory: (lease, reservation) }))
}

fn open_ranges(ranges: &[HistoryRange], open: &BTreeSet<Iid>) -> Vec<HistoryRange> {
    ranges.iter().copied().filter(|range| open.range(range.first..=range.last).next().is_some()).collect()
}

/// Reads a directory that no root identifies in the cache.
async fn direct_ranges(file: &HistoryObject<'_>, root: HistoryRoot, owner: [u8; 32], open: &BTreeSet<Iid>) -> Result<HeldRanges> {
    let directory = file.read(root.range()).await?;
    let reservation = file.memory.reserve(step::directory_charge(directory.as_slice().len()))?;
    let ranges = entity_history::ranges(directory.as_slice(), root, owner, Some(open))?;
    Ok((ranges, Some(directory), reservation))
}

/// Takes the verified directory from the cache, or reads it and keeps it there.
async fn cached_ranges(
    file: &HistoryObject<'_>, root: HistoryRoot, owner: [u8; 32], stats: [u8; 44], open: &BTreeSet<Iid>,
) -> Result<HeldRanges> {
    let range = root.range();
    let fingerprint = history_cache_fingerprint(0x4844_4952, &stats, &range);
    let Some(cached) = resident_directory(file, fingerprint, &owner, &stats, &range) else {
        return filled_ranges(file, root, owner, stats, fingerprint, open).await;
    };
    file.storage.record_decoded_hit();
    let reservation = file.memory.reserve(step::directory_charge(cached.bytes_len))?;
    Ok((open_ranges(&cached.ranges, open), None, reservation))
}

fn resident_directory(
    file: &HistoryObject<'_>, fingerprint: u64, owner: &[u8; 32], stats: &[u8; 44], range: &Range<u64>,
) -> Option<Arc<ResidentHistoryDirectory>> {
    file.storage.get_decoded::<ResidentHistoryDirectory>(&file.key, usize::MAX, fingerprint, |cached| step::serves_directory(
        cached.lease.admits(file.storage, &file.key), cached.owner == *owner, cached.root_stats == *stats, cached.range == *range,
    ))
}

async fn filled_ranges(
    file: &HistoryObject<'_>, root: HistoryRoot, owner: [u8; 32], stats: [u8; 44], fingerprint: u64, open: &BTreeSet<Iid>,
) -> Result<HeldRanges> {
    let directory = file.read(root.range()).await?;
    let bytes_len = directory.as_slice().len();
    let reservation = file.memory.reserve(step::directory_charge(bytes_len))?;
    let ranges = entity_history::ranges(directory.as_slice(), root, owner, None)?;
    let matched = open_ranges(&ranges, open);
    if let Some(lease) = directory.decoded_lease().cloned() {
        publish_directory(file, fingerprint, ResidentHistoryDirectory {
            ranges: Arc::from(ranges), owner, root_stats: stats, range: root.range(), lease, bytes_len,
        });
    }
    Ok((matched, Some(directory), reservation))
}

fn publish_directory(file: &HistoryObject<'_>, fingerprint: u64, resident: ResidentHistoryDirectory) {
    let listed = resident.ranges.len().saturating_mul(std::mem::size_of::<HistoryRange>());
    let size_bytes = step::sum(listed, std::mem::size_of::<ResidentHistoryDirectory>());
    let lease = resident.lease.clone();
    lease.publish(file.storage, &file.key, || {
        file.storage.insert_decoded(file.key.clone(), usize::MAX, fingerprint, Arc::new(resident), size_bytes);
    });
}

async fn read_ranges(
    request: &ScanRequest<'_>, trie: &CatalogTrie, listed: &ListedRanges<'_>, open: &BTreeSet<Iid>, found: &mut FileRows,
) -> Result<()> {
    for range in &listed.ranges {
        if request.cancellation.is_cancelled() { return Err(cancelled()); }
        let (page, _decoded) = read_page(&listed.file, *range).await?;
        push_rows(trie, range, &page, open, found)?;
    }
    Ok(())
}

/// Holds the rows asked that a page tells, each clipped to what the file holds of it.
fn push_rows(
    trie: &CatalogTrie, range: &HistoryRange, page: &HistoryPage, open: &BTreeSet<Iid>, found: &mut FileRows,
) -> Result<()> {
    for row in page.rows(open) {
        let (header, origin) = page.event(row)?;
        let Some(header) = trie.clip_header(header) else { continue; };
        found.push(LocatedHistoryEvent { header, origin, witness: None,
            location: PointRowLocation::Persisted { trie: trie.key.clone(), page: range.page, row: range.first_row + row as u32 } },
            page.entity_key(row))?;
    }
    Ok(())
}

/// A page of history, with the memory that it takes.
type HeldPage = (Arc<HistoryPage>, Arc<MemoryReservation>);

async fn read_page(file: &HistoryObject<'_>, range: HistoryRange) -> Result<HeldPage> {
    match file.root_stats {
        Some(stats) => cached_page(file, range, stats).await,
        None => direct_page(file, range).await,
    }
}

/// Reads a page that no root identifies in the cache.
async fn direct_page(file: &HistoryObject<'_>, range: HistoryRange) -> Result<HeldPage> {
    let bytes = file.read(range.range()).await?;
    let decoded = file.memory.reserve(step::page_charge(bytes.as_slice().len()))?;
    Ok((Arc::new(range.read(page_buffer(bytes, false))?), decoded))
}

/// Takes the verified page from the cache, or reads it and keeps it there.
async fn cached_page(file: &HistoryObject<'_>, range: HistoryRange, stats: [u8; 44]) -> Result<HeldPage> {
    let bytes = range.range();
    let fingerprint = history_cache_fingerprint(0x4850_4147, &stats, &bytes);
    let Some(cached) = resident_page(file, range.page, fingerprint, &stats, &bytes) else {
        return filled_page(file, range, stats, fingerprint).await;
    };
    file.storage.record_decoded_hit();
    let decoded = file.memory.reserve(step::page_charge(cached.bytes_len))?;
    Ok((Arc::clone(&cached.page), decoded))
}

fn resident_page(
    file: &HistoryObject<'_>, page: u32, fingerprint: u64, stats: &[u8; 44], range: &Range<u64>,
) -> Option<Arc<ResidentHistoryPage>> {
    file.storage.get_decoded::<ResidentHistoryPage>(&file.key, page as usize, fingerprint, |cached| step::serves_page(
        cached.lease.admits(file.storage, &file.key), cached.root_stats == *stats, cached.range == *range,
    ))
}

async fn filled_page(file: &HistoryObject<'_>, range: HistoryRange, stats: [u8; 44], fingerprint: u64) -> Result<HeldPage> {
    let bytes = file.read(range.range()).await?;
    let bytes_len = bytes.as_slice().len();
    let decoded = file.memory.reserve(step::page_charge(bytes_len))?;
    let lease = bytes.decoded_lease().cloned();
    let page = Arc::new(range.read(page_buffer(bytes, lease.is_some()))?);
    if let Some(lease) = lease {
        let resident = ResidentHistoryPage { page: Arc::clone(&page), root_stats: stats, range: range.range(), lease, bytes_len };
        publish_page(file, range.page, fingerprint, resident);
    }
    Ok((page, decoded))
}

/// The bytes of a page. A page that the cache keeps owns a copy, so that it does not hold the lease of its source.
fn page_buffer(bytes: CacheLease, kept: bool) -> Buffer {
    if kept { Buffer::from_slice_ref(bytes.as_slice()) } else { Buffer::from(::bytes::Bytes::from_owner(bytes)) }
}

fn publish_page(file: &HistoryObject<'_>, page: u32, fingerprint: u64, resident: ResidentHistoryPage) {
    let size_bytes = step::sum(resident.bytes_len, std::mem::size_of::<ResidentHistoryPage>());
    let lease = resident.lease.clone();
    lease.publish(file.storage, &file.key, || {
        file.storage.insert_decoded(file.key.clone(), page as usize, fingerprint, Arc::new(resident), size_bytes);
    });
}

fn ranges_share_a_row(ranges: &[HistoryRange], keys: &BTreeSet<Iid>) -> bool {
    keys.iter().any(|key| ranges.iter().filter(|range| range.first <= *key && *key <= range.last).nth(1).is_some())
}

/// Two recorded keys behind one IID are distinct entities, which an IID-keyed history cannot separate.
fn same_identity(identities: &mut BTreeMap<Iid, Option<Vec<u8>>>, iid: Iid, key: Option<Vec<u8>>) -> bool {
    match identities.entry(iid) {
        std::collections::btree_map::Entry::Vacant(slot) => { slot.insert(key); true }
        std::collections::btree_map::Entry::Occupied(slot) => *slot.get() == key,
    }
}

pub(crate) fn charge_history(charge: &mut Arc<MemoryReservation>, count: usize, key_bytes: usize) -> Result<()> {
    let lease = crate::owned_charge(charge)?;
    if let Some(bytes) = step::grown(lease.bytes(), step::versions_charge(count, key_bytes)) { lease.cover(bytes)?; }
    Ok(())
}

pub(crate) fn cancelled() -> Anomaly { Anomaly::from_code(crate::errors::CANCELLED, "Entity history read cancelled") }
