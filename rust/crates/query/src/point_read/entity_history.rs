use std::{collections::{BTreeMap, BTreeSet}, ops::Range, sync::Arc};

use futures::{FutureExt, TryStreamExt};
use rtdb_query_scan::{IidScope, PointSettling};
use rtdb_format::entity_history::{self, HistoryRange, HistoryRoot};
use rtdb_format::metadata::iid_path::path_contains;
use rtdb_blob::key::ObjectKey;
use rtdb_unit_store::cache::{BufferPool, CacheLease};
use {rtdb_value::{error::{Anomaly, Result}, id::Iid}, rtdb_budget::memory::MemoryBudget};

use super::{LocatedHistoryEvent, PointRowLocation, ResolvedPointRow, ScanRequest, primary_point_events};

pub(crate) struct HistoryObject<'a> {
    storage: &'a BufferPool,
    key: ObjectKey,
    memory: &'a Arc<MemoryBudget>,
}

impl<'a> HistoryObject<'a> {
    pub(crate) fn open(request: &ScanRequest<'a>, key: ObjectKey) -> Self {
        Self { storage: request.storage.as_ref(), key, memory: request.memory }
    }

    pub(crate) async fn read(&self, range: Range<u64>) -> Result<CacheLease> {
        Ok(self.storage.scan_range(&self.key, range, self.memory).await?)
    }
}

#[cfg(test)]
pub(crate) async fn table_point_rows(request: &ScanRequest<'_>, keys: &BTreeSet<Iid>) -> Result<Option<Vec<ResolvedPointRow>>> {
    table_point_rows_with_pages(request, keys, None).await
}

pub(crate) async fn table_point_rows_with_pages(
    request: &ScanRequest<'_>, keys: &BTreeSet<Iid>, pages: Option<&rtdb_query_scan::PointPages>,
) -> Result<Option<Vec<ResolvedPointRow>>> {
    let table = &request.scan.table.name.table;
    if rtdb_value::id::TableRef::retired_owned_schema(&table.schema)
        || !request.bounds.system_time.is_point() || !request.bounds.valid_time.is_point() {
        return Ok(None);
    }
    let projects_temporal = request.scan.columns.iter().any(|field| {
        matches!(field.name.as_str(), "_valid_from" | "_valid_to" | "_system_from" | "_system_to")
    });
    if rtdb_query_scan::cold_archive_overlaps_scan(
        request.snapshot,
        table,
        request.bounds,
        projects_temporal,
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
    let read = match read_history(request, keys, read_ahead, pages).await {
        Err(error) if (read_ahead || pages.is_some()) && error.is_memory_exhausted() => {
            if let Some(pages) = pages { pages.clear(); }
            read_history(request, keys, false, None).await
        }
        result => result,
    };
    match read {
        // The scan gives the same answer and holds one task of rows at a time.
        Err(error) if error.is_memory_exhausted() => Ok(None),
        result => result,
    }
}

/// Reads the versions of each key down to the one at which its read stops ([`PointSettling`]): the live ones, then the files,
/// the one written last first.
async fn read_history(
    request: &ScanRequest<'_>, keys: &BTreeSet<Iid>, read_ahead: bool, pages: Option<&rtdb_query_scan::PointPages>,
) -> Result<Option<Vec<ResolvedPointRow>>> {
    let table = &request.scan.table.name.table;
    let Some(mut settling) = request.settling(keys)? else { return Ok(None); };
    let mut charge = request.memory.reserve(4096usize.saturating_add(keys.len().saturating_mul(480)))?;
    let mut histories = BTreeMap::<Iid, Vec<LocatedHistoryEvent<()>>>::new();
    let mut count = 0usize;
    let mut retained_keys = 0usize;
    let mut identities = BTreeMap::<Iid, Option<Vec<u8>>>::new();
    for segment in request.snapshot.iter_segments(table) {
        for &iid in keys {
            if request.cancellation.is_cancelled() { return Err(cancelled()); }
            for located in segment.iid_sources(iid, request.memory)? { settling.offer(located?.0); }
            settling.settle()?;
            for located in segment.iid_sources(iid, request.memory)? {
                let (header, source) = located?;
                if !settling.keeps(header) { continue; }
                count = count.saturating_add(1);
                let batch = source.batch.view();
                let key = batch.entity_key(source.row)?;
                retained_keys = retained_keys.saturating_add(key.map_or(0, <[u8]>::len));
                charge_history(&mut charge, count, retained_keys)?;
                if !same_identity(&mut identities, header.iid, key.map(<[u8]>::to_vec)) { return Ok(None); }
                let origin = batch.origin(source.row)?;
                let event = LocatedHistoryEvent { header, origin, witness: None, location: PointRowLocation::Live(source) };
                rtdb_value::rows::push_under(&mut histories, iid, event);
            }
        }
    }
    let mut files = request.snapshot.trie_entries(table)?;
    // A file under a cap names no last position. It comes last and is always opened. Of two files with one last position the
    // one without a date comes first, since it holds the current versions.
    files.sort_by_key(|trie| std::cmp::Reverse((trie.written_through(), trie.key.through(), trie.key.recency().is_none())));
    let mut sources = files.into_iter();
    let entry = request.snapshot.table_entry(table);
    let mut reads = futures::stream::FuturesOrdered::new();
    loop {
        while reads.len() < 8 {
            let Some(trie) = sources.next() else { break; };
            let open: BTreeSet<Iid> = keys.iter().copied()
                .filter(|key| path_contains(trie.key.part(), *key) && settling.takes_file(*key, trie.written_through())).collect();
            if open.is_empty() { continue; }
            let within = settling.of_file(&open);
            let Some(table) = entry else { return Ok(None); };
            let record = trie.intrinsic_artefact(rtdb_catalog::derived::entity_history::DESCRIPTOR);
            reads.push_back(async move {
                if request.cancellation.is_cancelled() { return Err(cancelled()); }
                let mut rows = Vec::new();
                let mut reservation = request.memory.reserve(4096)?;
                let mut key_bytes = 0usize;
                let mut visit = |event, key: Option<&[u8]>| {
                    key_bytes = key_bytes.saturating_add(key.map_or(0, <[u8]>::len));
                    charge_history(&mut reservation, rows.len() + 1, key_bytes)?;
                    rows.push((event, key.map(<[u8]>::to_vec)));
                    Ok(true)
                };
                let Some((record, object)) = record else {
                    primary_point_events(request, &table.slug, trie, Some(IidScope::Set(&open)), usize::MAX, read_ahead, pages, Some(&within), visit).await?;
                    return Ok::<_, Anomaly>((rows, reservation, key_bytes));
                };
                let root = HistoryRoot::decode(record.stats(), record.file_size())?;
                let file = HistoryObject::open(request, object.key.clone());
                let directory = file.read(root.range()).await?;
                let _directory = request.memory.reserve(directory.as_slice().len().saturating_mul(2).saturating_add(4096))?;
                let ranges = entity_history::ranges(directory.as_slice(), root, entity_history::owner(&table.slug, &trie.key), Some(&open))?;
                // The directory records no times. Where a row takes several ranges, the primary file tells which are newest.
                if ranges_share_a_row(&ranges, &open) {
                    primary_point_events(request, &table.slug, trie, Some(IidScope::Set(&open)), usize::MAX, read_ahead, pages, Some(&within), visit).await?;
                    return Ok((rows, reservation, key_bytes));
                }
                for range in ranges {
                    if request.cancellation.is_cancelled() { return Err(cancelled()); }
                    let bytes = file.read(range.range()).await?;
                    let _decoded = request.memory.reserve(bytes.as_slice().len().saturating_mul(4).saturating_add(4096))?;
                    let page = range.read(arrow_buffer::Buffer::from(bytes::Bytes::from_owner(bytes)))?;
                    for row in page.rows(&open) {
                        let (header, origin) = page.event(row)?;
                        let Some(header) = trie.clip_header(header) else { continue; };
                        visit(LocatedHistoryEvent { header, origin, witness: None,
                            location: PointRowLocation::Persisted { trie: trie.key.clone(), page: range.page, row: range.first_row + row as u32 } },
                            page.entity_key(row))?;
                    }
                }
                Ok((rows, reservation, key_bytes))
            }.boxed());
        }
        let next = reads.try_next().await.and_then(|batch| {
            if let Some((rows, _, key_bytes)) = &batch {
                count = count.saturating_add(rows.len());
                retained_keys = retained_keys.saturating_add(*key_bytes);
                charge_history(&mut charge, count, retained_keys)?;
            }
            Ok(batch)
        });
        let Some((rows, _held, _)) = (match next {
            Err(error) if read_ahead && error.is_memory_exhausted() => {
                while reads.try_next().await.transpose().is_some() {}
                return Err(error);
            }
            result => result?,
        }) else { break; };
        for (row, _) in &rows { settling.offer(row.header); }
        settling.settle()?;
        for (row, key) in rows {
            if !settling.keeps(row.header) { continue; }
            if !same_identity(&mut identities, row.header.iid, key) { return Ok(None); }
            rtdb_value::rows::push_under(&mut histories, row.header.iid, row);
        }
        for events in histories.values_mut() { events.retain(|event| settling.keeps(event.header)); }
        count = histories.values().map(Vec::len).sum();
    }
    request.resolve_point(histories)
        .map(|rows| rows.map(|rows| rows.into_iter().map(|(row, _)| row).collect()))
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

pub(crate) fn charge_history(charge: &mut Arc<rtdb_budget::memory::MemoryReservation>, count: usize, key_bytes: usize) -> Result<()> {
    let lease = crate::owned_charge(charge)?;
    let needed = 4096usize.saturating_add(count.saturating_mul(384)).saturating_add(key_bytes);
    if needed > lease.bytes() { lease.cover(needed.max(lease.bytes().saturating_mul(2)))?; }
    Ok(())
}

pub(crate) fn cancelled() -> Anomaly { Anomaly::from_code(crate::errors::CANCELLED, "Entity history read cancelled") }
