use std::{collections::{BTreeMap, BTreeSet}, ops::Range, sync::Arc};

use futures::{FutureExt, TryStreamExt};
use rtdb_query_scan::IidScope;
use rtdb_format::entity_history::{self, HistoryRoot};
use rtdb_fold_persisted::catalog::TrieState;
use rtdb_format::metadata::iid_path::path_contains;
use rtdb_blob::key::ObjectKey;
use rtdb_unit_store::cache::{BufferPool, CacheLease};
use {rtdb_value::{error::{Anomaly, AnomalyCategory, BusyKind, Kind, Result}, id::Iid}, rtdb_budget::memory::MemoryBudget};

use crate::accelerate::{LocatedHistoryEvent, ResolvedSearchRow, ScanRequest, SearchRowLocation};

pub(crate) struct HistoryObject<'a> {
    storage: &'a BufferPool,
    key: ObjectKey,
    memory: &'a Arc<MemoryBudget>,
    full: Option<CacheLease>,
}

impl<'a> HistoryObject<'a> {
    pub(crate) async fn open(request: &ScanRequest<'a>, key: ObjectKey, size: i64) -> Result<Self> {
        let storage = request.storage.as_ref();
        let full = if storage.object_store().supports_scan_ranges(&key) {
            None
        } else {
            let size = usize::try_from(size).map_err(|error| Anomaly::fault("rtdb.query/history-length", error.to_string()))?;
            let body = storage.get_or(&key, request.memory).await?;
            if body.as_slice().len() != size {
                return Err(Anomaly::fault("rtdb.query/history-length", "Entity history length differs from its catalog receipt"));
            }
            Some(body)
        };
        Ok(Self { storage, key, memory: request.memory, full })
    }

    pub(crate) async fn read(&self, range: Range<u64>) -> Result<CacheLease> {
        if let Some(bytes) = &self.full {
            let range = usize::try_from(range.start).ok().zip(usize::try_from(range.end).ok()).map(|(start, end)| start..end)
                .ok_or_else(|| Anomaly::fault("rtdb.query/history-length", "Entity history range exceeds addressable memory"))?;
            return Ok(bytes.slice(range)?);
        }
        Ok(self.storage.scan_range(&self.key, range, self.memory).await?)
    }
}

#[cfg(test)]
pub(crate) async fn table_point_rows(request: &ScanRequest<'_>, keys: &BTreeSet<Iid>) -> Result<Option<Vec<ResolvedSearchRow>>> {
    table_point_rows_with_pages(request, keys, None).await
}

pub(crate) async fn table_point_rows_with_pages(
    request: &ScanRequest<'_>, keys: &BTreeSet<Iid>, pages: Option<&rtdb_query_scan::PointPages>,
) -> Result<Option<Vec<ResolvedSearchRow>>> {
    let table = &request.scan.table.name.table;
    if rtdb_value::id::TableRef::retired_owned_schema(&table.schema)
        || !request.bounds.system_time.is_point() || !request.bounds.valid_time.is_point() {
        return Ok(None);
    }
    let read_ahead = request.memory.snapshot_budget().is_some();
    match read_history(request, keys, read_ahead, pages).await {
        Err(error) if (read_ahead || pages.is_some()) && error.is(&Kind::Busy(BusyKind::ResourceExhausted)) => {
            if let Some(pages) = pages { pages.clear(); }
            read_history(request, keys, false, None).await
        }
        result => result,
    }
}

async fn read_history(
    request: &ScanRequest<'_>, keys: &BTreeSet<Iid>, read_ahead: bool, pages: Option<&rtdb_query_scan::PointPages>,
) -> Result<Option<Vec<ResolvedSearchRow>>> {
    let table = &request.scan.table.name.table;
    let mut charge = request.memory.reserve(4096usize.saturating_add(keys.len().saturating_mul(480)))?;
    let mut histories = BTreeMap::<Iid, Vec<LocatedHistoryEvent<()>>>::new();
    let mut sources = request.snapshot.trie_catalog().iter_tries(table).filter(|trie| trie.state == TrieState::Live
        && keys.iter().any(|key| path_contains(trie.key.part(), *key)));
    let entry = request.snapshot.table_entry(table);
    let mut reads = futures::stream::FuturesOrdered::new();
    let mut count = 0usize;
    let mut retained_keys = 0usize;
    let mut identities = BTreeMap::<Iid, Option<Vec<u8>>>::new();
    loop {
        while reads.len() < 8 {
            let Some(trie) = sources.next() else { break; };
            let Some(table) = entry else { return Ok(None); };
            let record = trie.intrinsic_artefact(rtdb_fold_persisted::derived::entity_history::DESCRIPTOR);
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
                let Some(record) = record else {
                    crate::scan::primary_point_events(request, &table.slug, trie, Some(IidScope::Set(keys)), usize::MAX, read_ahead, pages, visit).await?;
                    return Ok::<_, Anomaly>((rows, reservation, key_bytes));
                };
                let root = HistoryRoot::decode(record.stats(), record.file_size())?;
                let key = trie.artefact_key(&table.slug, record)?;
                let file = HistoryObject::open(request, key, record.file_size()).await?;
                let directory = file.read(root.range()).await?;
                let _directory = request.memory.reserve(directory.as_slice().len().saturating_mul(2).saturating_add(4096))?;
                let ranges = entity_history::ranges(directory.as_slice(), root, entity_history::owner(&table.slug, &trie.key), Some(keys))?;
                for range in ranges {
                    if request.cancellation.is_cancelled() { return Err(cancelled()); }
                    let bytes = file.read(range.range()).await?;
                    let _decoded = request.memory.reserve(bytes.as_slice().len().saturating_mul(4).saturating_add(4096))?;
                    let page = range.read(arrow_buffer::Buffer::from(bytes::Bytes::from_owner(bytes)))?;
                    for row in page.rows(keys) {
                        let (header, origin) = page.event(row)?;
                        if trie.hides(&header) { continue; }
                        visit(LocatedHistoryEvent { header, origin, witness: None,
                            location: SearchRowLocation::Persisted { trie: trie.key.clone(), page: range.page, row: range.first_row + row as u32 } },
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
            Err(error) if read_ahead && error.is(&Kind::Busy(BusyKind::ResourceExhausted)) => {
                while reads.try_next().await.transpose().is_some() {}
                return Err(error);
            }
            result => result?,
        }) else { break; };
        for (row, key) in rows {
            if !same_identity(&mut identities, row.header.iid, key) { return Ok(None); }
            histories.entry(row.header.iid).or_default().push(row);
        }
    }
    for segment in request.snapshot.iter_segments(table) {
        for &iid in keys {
            if request.cancellation.is_cancelled() { return Err(cancelled()); }
            for located in segment.iid_sources(iid, request.memory)? {
                let (header, source) = located?;
                count = count.saturating_add(1);
                let batch = source.batch.view();
                let key = batch.entity_key(source.row)?;
                retained_keys = retained_keys.saturating_add(key.map_or(0, <[u8]>::len));
                charge_history(&mut charge, count, retained_keys)?;
                if !same_identity(&mut identities, header.iid, key.map(<[u8]>::to_vec)) { return Ok(None); }
                let origin = batch.origin(source.row)?;
                histories.entry(iid).or_default().push(LocatedHistoryEvent { header, origin, witness: None, location: SearchRowLocation::Live(source) });
            }
        }
    }
    request.resolve_point(histories)
        .map(|rows| rows.map(|rows| rows.into_iter().map(|(row, _)| row).collect()))
}

/// Two recorded keys behind one IID are distinct entities, which an IID-keyed history cannot separate.
fn same_identity(identities: &mut BTreeMap<Iid, Option<Vec<u8>>>, iid: Iid, key: Option<Vec<u8>>) -> bool {
    match identities.entry(iid) {
        std::collections::btree_map::Entry::Vacant(slot) => { slot.insert(key); true }
        std::collections::btree_map::Entry::Occupied(slot) => *slot.get() == key,
    }
}

pub(crate) fn charge_history(charge: &mut Arc<rtdb_budget::memory::MemoryReservation>, count: usize, key_bytes: usize) -> Result<()> {
    let lease = Arc::get_mut(charge).expect("unpublished histories own their reservation");
    let needed = 4096usize.saturating_add(count.saturating_mul(384)).saturating_add(key_bytes);
    if needed > lease.bytes() { lease.grow_to(needed.max(lease.bytes().saturating_mul(2)))?; }
    Ok(())
}

pub(crate) fn cancelled() -> Anomaly { Anomaly::new(AnomalyCategory::Interrupted, "rtdb.query/cancelled", "Entity history read cancelled") }
