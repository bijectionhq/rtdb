use std::{collections::{BTreeMap, BTreeSet}, ops::Range, sync::Arc};

use futures::{FutureExt, TryStreamExt};
use rtdb_catalog::CatalogTrie;
use rtdb_plan::IidScope;
use rtdb_query_scan::{PointPages, PointSettling};
use rtdb_format::entity_history::{self, HistoryRange, HistoryRoot};
use rtdb_format::metadata::iid_path::path_contains;
use rtdb_format_keys::table_keys::TableSlug;
use rtdb_fold_persisted::live::RowSource;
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
    let retired = rtdb_storage_encoding::id::TableRef::retired_owned_schema(&table.schema);
    if !step::answers(retired, request.bounds.system_time.is_point(), request.bounds.valid_time.is_point()) {
        return Ok(None);
    }
    if rtdb_query_scan::cold_archive_overlaps_scan(
        request.snapshot,
        table,
        request.bounds,
        projects_temporal(request),
        request.scan.clamp_valid_time,
        false,
    ) {
        return Ok(None);
    }
    // Entity-history sidecars carry headers only. Resolve through the primary scan when it needs attachments.
    if !rtdb_fold_persisted::erasure::unit_mask_columns(request.snapshot.lineage_erasures(), table).is_empty() {
        return Ok(None);
    }
    let read_ahead = request.memory.snapshot_budget().is_some();
    let read = read_history(request, keys, read_ahead, pages).await;
    if !step::reads_again(ran_out(&read), read_ahead, pages.is_some()) { return leave_to_scan(read); }
    if let Some(pages) = pages { pages.clear(); }
    leave_to_scan(read_history(request, keys, false, None).await)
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
        for events in self.histories.values_mut() { events.retain(|event| settling.keeps(event.header)); }
        self.count = self.histories.values().map(Vec::len).sum();
        Ok(true)
    }
}

/// Reads the versions of each key down to the one at which its read stops ([`PointSettling`]): the live ones, then the files,
/// the one written last first.
async fn read_history(
    request: &ScanRequest<'_>, keys: &BTreeSet<Iid>, read_ahead: bool, pages: Option<&PointPages>,
) -> Result<Option<Vec<ResolvedPointRow>>> {
    let Some(mut settling) = request.settling(keys)? else { return Ok(None); };
    let mut gathered = Gathered::new(request.memory, keys.len())?;
    if !gather_live(request, keys, &mut settling, &mut gathered)? { return Ok(None); }
    if !gather_files(request, keys, read_ahead, pages, &mut settling, &mut gathered).await? { return Ok(None); }
    request.resolve_point(gathered.histories)
        .map(|rows| rows.map(|rows| rows.into_iter().map(|(row, _)| row).collect()))
}

/// Gathers the live versions. False where the entity history cannot answer.
fn gather_live(
    request: &ScanRequest<'_>, keys: &BTreeSet<Iid>, settling: &mut PointSettling, gathered: &mut Gathered,
) -> Result<bool> {
    for segment in request.snapshot.iter_segments(&request.scan.table.name.table) {
        for &iid in keys {
            if request.cancellation.is_cancelled() { return Err(cancelled()); }
            for located in segment.iid_sources(iid, request.memory)? { settling.offer(located?.0); }
            settling.settle()?;
            for located in segment.iid_sources(iid, request.memory)? {
                let (header, source) = located?;
                if settling.keeps(header) && !gathered.take_live(header, source)? { return Ok(false); }
            }
        }
    }
    Ok(true)
}

/// Gathers the versions of the files, several files at a time. False where the entity history cannot answer.
async fn gather_files(
    request: &ScanRequest<'_>, keys: &BTreeSet<Iid>, read_ahead: bool, pages: Option<&PointPages>,
    settling: &mut PointSettling, gathered: &mut Gathered,
) -> Result<bool> {
    let entry = request.snapshot.table_entry(&request.scan.table.name.table);
    let mut sources = last_written_first(request)?.into_iter();
    let mut reads = futures::stream::FuturesOrdered::new();
    loop {
        while step::opens_more(reads.len()) {
            let Some((trie, open)) = next_open(keys, settling, &mut sources) else { break; };
            let within = settling.of_file(&open);
            let Some(table) = entry else { return Ok(false); };
            reads.push_back(read_file(request, &table.slug, trie, open, within, read_ahead, pages).boxed());
        }
        let Some(read) = next_rows(&mut reads, read_ahead, gathered).await? else { return Ok(true); };
        if !gathered.take_file(settling, read)? { return Ok(false); }
    }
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

/// None where the file has no entity history, or where a row takes several of its ranges. The directory records no times, so
/// only the primary file tells which of them are newest.
async fn listed_ranges<'a>(
    request: &ScanRequest<'a>, slug: &TableSlug, trie: &CatalogTrie, open: &BTreeSet<Iid>,
) -> Result<Option<ListedRanges<'a>>> {
    let Some((record, object)) = trie.intrinsic_artefact(rtdb_catalog::derived::entity_history::DESCRIPTOR) else { return Ok(None); };
    let root = HistoryRoot::decode(record.stats(), record.file_size())?;
    let Ok(file_size) = u64::try_from(record.file_size()) else { return Ok(None); };
    let root_stats: Option<[u8; 44]> = record.stats().try_into().ok();
    let file = HistoryObject::open(request, object.key.clone(), file_size, root_stats);
    let owner = entity_history::owner(slug, &trie.key);
    let root_range = root.range();
    let (ranges, directory_lease, reservation) = if let Some(stats) = root_stats {
        let fp = history_cache_fingerprint(0x4844_4952, &stats, &root_range);
        if let Some(cached) = file.storage.get_decoded::<ResidentHistoryDirectory>(&file.key, usize::MAX, fp, |cached| {
            cached.lease.admits(file.storage, &file.key)
                && cached.owner == owner
                && cached.root_stats == stats
                && cached.range == root_range
        }) {
            file.storage.record_decoded_hit();
            let reservation = request.memory.reserve(step::directory_charge(cached.bytes_len))?;
            let matched = cached.ranges.iter().copied()
                .filter(|r| open.range(r.first..=r.last).next().is_some())
                .collect();
            (matched, None, reservation)
        } else {
            let directory = file.read(root_range.clone()).await?;
            let bytes_len = directory.as_slice().len();
            let reservation = request.memory.reserve(step::directory_charge(bytes_len))?;
            let all_ranges = entity_history::ranges(directory.as_slice(), root, owner, None)?;
            let matched = all_ranges.iter().copied()
                .filter(|r| open.range(r.first..=r.last).next().is_some())
                .collect();
            if let Some(decoded_lease) = directory.decoded_lease().cloned() {
                let owned: Arc<[HistoryRange]> = Arc::from(all_ranges);
                let size_bytes = owned.len().saturating_mul(std::mem::size_of::<HistoryRange>())
                    .saturating_add(std::mem::size_of::<ResidentHistoryDirectory>());
                let key = file.key.clone();
                let storage = file.storage;
                decoded_lease.publish(storage, &key, || {
                    let resident = Arc::new(ResidentHistoryDirectory {
                        ranges: Arc::clone(&owned),
                        owner,
                        root_stats: stats,
                        range: root_range.clone(),
                        lease: decoded_lease.clone(),
                        bytes_len,
                    });
                    storage.insert_decoded(key.clone(), usize::MAX, fp, resident, size_bytes);
                });
            }
            (matched, Some(directory), reservation)
        }
    } else {
        let directory = file.read(root_range).await?;
        let reservation = request.memory.reserve(step::directory_charge(directory.as_slice().len()))?;
        let matched = entity_history::ranges(directory.as_slice(), root, owner, Some(open))?;
        (matched, Some(directory), reservation)
    };
    if ranges_share_a_row(&ranges, open) { return Ok(None); }
    Ok(Some(ListedRanges { file, ranges, _directory: (directory_lease, reservation) }))
}

async fn read_ranges(
    request: &ScanRequest<'_>, trie: &CatalogTrie, listed: &ListedRanges<'_>, open: &BTreeSet<Iid>, found: &mut FileRows,
) -> Result<()> {
    for range in &listed.ranges {
        if request.cancellation.is_cancelled() { return Err(cancelled()); }
        let byte_range = range.range();
        let (page, _decoded): (Arc<entity_history::HistoryPage>, Arc<MemoryReservation>) = if let Some(stats) = listed.file.root_stats {
            let fp = history_cache_fingerprint(0x4850_4147, &stats, &byte_range);
            if let Some(cached) = listed.file.storage.get_decoded::<ResidentHistoryPage>(&listed.file.key, range.page as usize, fp, |cached| {
                cached.lease.admits(listed.file.storage, &listed.file.key)
                    && cached.root_stats == stats
                    && cached.range == byte_range
            }) {
                listed.file.storage.record_decoded_hit();
                let decoded = request.memory.reserve(step::page_charge(cached.bytes_len))?;
                (Arc::clone(&cached.page), decoded)
            } else {
                let bytes = listed.file.read(byte_range.clone()).await?;
                let bytes_len = bytes.as_slice().len();
                let decoded = request.memory.reserve(step::page_charge(bytes_len))?;
                let decoded_lease = bytes.decoded_lease().cloned();
                let owned_buf = if decoded_lease.is_some() {
                    let buf = arrow_buffer::Buffer::from_slice_ref(bytes.as_slice());
                    drop(bytes);
                    buf
                } else {
                    arrow_buffer::Buffer::from(bytes::Bytes::from_owner(bytes))
                };
                let page = Arc::new(range.read(owned_buf)?);
                if let Some(decoded_lease) = decoded_lease {
                    let size_bytes = bytes_len.saturating_add(std::mem::size_of::<ResidentHistoryPage>());
                    let key = listed.file.key.clone();
                    let storage = listed.file.storage;
                    decoded_lease.publish(storage, &key, || {
                        let resident = Arc::new(ResidentHistoryPage {
                            page: Arc::clone(&page),
                            root_stats: stats,
                            range: byte_range.clone(),
                            lease: decoded_lease.clone(),
                            bytes_len,
                        });
                        storage.insert_decoded(key.clone(), range.page as usize, fp, resident, size_bytes);
                    });
                }
                (page, decoded)
            }
        } else {
            let bytes = listed.file.read(byte_range).await?;
            let decoded = request.memory.reserve(step::page_charge(bytes.as_slice().len()))?;
            let page = Arc::new(range.read(arrow_buffer::Buffer::from(bytes::Bytes::from_owner(bytes)))?);
            (page, decoded)
        };
        for row in page.rows(open) {
            let (header, origin) = page.event(row)?;
            let Some(header) = trie.clip_header(header) else { continue; };
            found.push(LocatedHistoryEvent { header, origin, witness: None,
                location: PointRowLocation::Persisted { trie: trie.key.clone(), page: range.page, row: range.first_row + row as u32 } },
                page.entity_key(row))?;
        }
    }
    Ok(())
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
