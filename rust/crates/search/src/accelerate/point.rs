use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use futures::{FutureExt, TryStreamExt};
use rtdb_format::entity_history::{self, HistoryRoot};
use rtdb_columnar::object_keys::TrieKey;
use rtdb_store::key::ObjectKey;
use rtdb_fold_persisted::inventory::TrieState;
use rtdb_fold_persisted::live::RowSource;
use rtdb_query::{LocatedHistoryEvent, ResolvedSearchRow, ScanRequest, SearchRowLocation};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::{Iid, TableRef}};

use super::{covers, search_cancelled, tree::RecordedTree};
use crate::{SearchDefinition, SearchRuntime, file::PACKED_FORMAT_VERSION};

pub(super) struct PackedVisibility {
    missing: Vec<TrieKey>,
    column: usize,
    enabled: bool,
    logical: bool,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum SearchWitness { Packed(usize, u32), Live(usize, usize), Logical(crate::file::TextRevision) }

impl SearchWitness {
    // Older live events can share temporal coordinates without an accepted event ID.
    pub(super) fn live(source: &RowSource) -> Self {
        Self::Live(Arc::as_ptr(&source.batch) as usize, source.row)
    }
}

#[cfg(test)]
#[test]
fn arrow_search_live_witness_distinguishes_primary_rows_with_the_same_version() {
    use rtdb_format::data::{StoredEvent, StoredOperation};
    use rtdb_value::{time::Interval, ordered::StructFields, timestamp::Timestamp, value::Value};

    let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let source = |text: &str| {
        let event = StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([1; 16]),
            system_from: Timestamp(1), valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(StructFields::from([("body".into(), Value::Utf8(text.into()))])) };
        RowSource { batch: rtdb_fold_persisted::live::IndexBatch::from_events(&[event], &StructFields::new(), &memory).unwrap(), row: 0 }
    };
    let earlier = source("invoice");
    let later = source("open");
    assert_eq!(earlier.header().unwrap().version(), later.header().unwrap().version());
    assert!(SearchWitness::live(&earlier) != SearchWitness::live(&later));
}

pub(super) struct ResolvedVersion {
    pub row: ResolvedSearchRow,
    pub witness: Option<SearchWitness>,
}

impl PackedVisibility {
    pub fn new(request: &ScanRequest<'_>, table: &TableRef, sources: &[RecordedTree], column: usize, logical: bool) -> Self {
        let indexed: BTreeSet<_> = sources.iter().filter(|source| source.pack.locator.format() >= PACKED_FORMAT_VERSION)
            .flat_map(|source| source.members.values()).collect();
        let earliest = request.bounds.valid_time.lower().0.min(request.bounds.system_time.lower().0);
        let missing = request.snapshot.trie_catalog().iter_tries(table)
            .filter(|entry| entry.state == TrieState::Live && !indexed.contains(&entry.key))
            .filter(|entry| entry.key.recency().is_none_or(|day| day.epoch_day().saturating_mul(86_400_000_000) > earliest))
            .map(|entry| entry.key.clone()).collect();
        let enabled = (!indexed.is_empty()
            || request.snapshot.serving_search::<crate::runtime::ServingPostings>().is_some());
        Self { missing, column, enabled, logical }
    }

    pub fn covers(&self, iid: Iid) -> bool {
        self.enabled && !self.missing.iter().any(|trie| covers(trie.part(), &iid.0))
    }

    pub async fn resolve(&self, runtime: &SearchRuntime, request: &ScanRequest<'_>, definition: &SearchDefinition,
        sources: &[RecordedTree], iids: &BTreeSet<Iid>) -> Result<Option<Vec<ResolvedVersion>>> {
        if let Some(rows) = rtdb_query::table_point_rows(request, iids).await? {
            let mut resolved = Vec::with_capacity(rows.len());
            let mut persisted = BTreeMap::<TrieKey, Vec<ResolvedSearchRow>>::new();
            for row in rows {
                match &row.location {
                    SearchRowLocation::Live(source) => {
                        let witness = Some(SearchWitness::live(source));
                        resolved.push(ResolvedVersion { row, witness });
                    }
                    SearchRowLocation::Persisted { trie, .. } if self.logical && row.origin.is_some() => {
                        persisted.entry(trie.clone()).or_default().push(row);
                    }
                    SearchRowLocation::Persisted { .. } => resolved.push(ResolvedVersion { row, witness: None }),
                }
            }
            for (trie, rows) in persisted {
                let witnesses = match self.forward_witnesses(request, definition, &trie, &rows).await {
                    Ok(found) => found,
                    Err(error) if error.category == AnomalyCategory::Interrupted => return Err(error),
                    Err(_) => BTreeMap::new(),
                };
                resolved.extend(rows.into_iter().map(|row| {
                    let witness = witnesses.get(&row.version.iid).copied().map(SearchWitness::Logical);
                    ResolvedVersion { row, witness }
                }));
            }
            return Ok(Some(resolved));
        }
        if !iids.iter().all(|&iid| self.covers(iid)) { return Ok(None); }
        let mut reservation = request.memory.reserve(4096usize.saturating_add(iids.len().saturating_mul(1024)))?;
        let mut reads = futures::stream::FuturesOrdered::new();
        let mut sources = sources.iter().enumerate().filter(|(_, source)| source.pack.locator.format() >= PACKED_FORMAT_VERSION);
        let mut histories = BTreeMap::<Iid, Vec<LocatedHistoryEvent<SearchWitness>>>::new();
        let mut event_count = 0usize;
        loop {
            while reads.len() < 8 {
                let Some((index, source)) = sources.next() else { break; };
                reads.push_back(async move {
                    let scope: BTreeSet<_> = iids.iter().filter(|iid| source.members.values().any(|trie| covers(trie.part(), &iid.0))).copied().collect();
                    let result = async {
                        if request.cancellation.is_cancelled() { return Err(search_cancelled()); }
                        if scope.is_empty() { return Ok(None); }
                        let file = source.open(runtime, request, definition).await?;
                        file.versions(&scope, self.column, request.memory).await.map(Some)
                    }.await;
                    if let Err(error) = &result { source.report(runtime, request, definition, error); }
                    result.map(|events| (index, source, events))
                }.boxed());
            }
            let Some((index, source, versions)) = reads.try_next().await? else { break; };
            let Some((iids, _decoded)) = versions else { continue; };
            for (iid, events) in iids {
                for event in events {
                    let Some(trie) = source.members.get(&event.member) else { continue; };
                    if !covers(trie.part(), &iid.0) {
                        return Err(Anomaly::fault("rtdb.search/visibility-member", "Search event lies outside its primary member"));
                    }
                    event_count += 1;
                    reserve_events(&mut reservation, event_count)?;
                    histories.entry(iid).or_default().push(LocatedHistoryEvent { header: event.header, origin: None,
                        location: SearchRowLocation::Persisted { trie: trie.clone(), page: event.page, row: event.row },
                        witness: if self.logical { event.revision.map(SearchWitness::Logical) }
                            else { event.document.map(|document| SearchWitness::Packed(index, document)) } });
                }
            }
        }
        for segment in request.snapshot.iter_segments(&definition.table) {
            for &iid in iids {
                if request.cancellation.is_cancelled() { return Err(search_cancelled()); }
                for row in segment.iid_sources(iid, request.memory)? {
                    let (header, source) = row?;
                    event_count += 1;
                    reserve_events(&mut reservation, event_count)?;
                    let origin = source.batch.view().origin(source.row)?;
                    let witness = Some(SearchWitness::live(&source));
                    histories.entry(iid).or_default().push(LocatedHistoryEvent { header, origin, location: SearchRowLocation::Live(source),
                        witness });
                }
            }
        }
        request.resolve_point(histories)
            .map(|resolved| resolved.map(|rows| rows.into_iter().map(|(row, witness)| ResolvedVersion { row, witness }).collect()))
    }
    async fn forward_witnesses(&self, request: &ScanRequest<'_>, definition: &SearchDefinition, trie: &TrieKey,
        rows: &[ResolvedSearchRow]) -> Result<BTreeMap<Iid, crate::file::TextRevision>> {
        let id = crate::lane::forward_id(definition);
        let catalog = request.snapshot.trie_catalog();
        let Some(record) = catalog.trie(&definition.table, trie)
            .and_then(|entry| entry.artefact(crate::lane::KIND, &id, definition.version)) else { return Ok(BTreeMap::new()); };
        let Some(table) = request.snapshot.table_entry(&definition.table) else { return Ok(BTreeMap::new()); };
        let root = HistoryRoot::decode(record.stats(), record.file_size())?;
        let key = ObjectKey::new(rtdb_format::artefact_keys::recorded_artefact_key(&table.slug, trie, record)?)?;
        let file = rtdb_query::HistoryObject::open(request, key, record.file_size()).await?;
        let bytes = file.read(root.range()).await?;
        let _directory = request.memory.reserve(bytes.as_slice().len().saturating_mul(2).saturating_add(4096))?;
        let credit = rtdb_budget::credit::Credit::new(request.memory);
        let _iids_charge = request.memory.reserve(rows.len().saturating_mul(std::mem::size_of::<Iid>().saturating_mul(2)))?;
        let iids = rows.iter().map(|row| row.version.iid).collect();
        let mut selected = rtdb_budget::credit::try_funded_vec_with_capacity(rows.len(), credit.allocator())?;
        for (ordinal, row) in rows.iter().enumerate() {
            if let SearchRowLocation::Persisted { page, row, .. } = row.location {
                rtdb_budget::credit::try_push(&mut selected, (page, row, ordinal))?;
            }
        }
        selected.sort_unstable();
        let ranges = entity_history::ranges(bytes.as_slice(), root, entity_history::forward_owner(&table.slug, trie, &id, definition.version), Some(&iids))?;
        let mut result = BTreeMap::new();
        let mut remaining = selected.as_mut_slice();
        for range in ranges {
            if request.cancellation.is_cancelled() { return Err(search_cancelled()); }
            let first = remaining.partition_point(|&(page, row, _)| (page, row) < (range.page, range.first_row));
            let last = remaining.partition_point(|&(page, row, _)| (page, row) < (range.page, range.first_row + range.rows));
            let (through_range, later) = remaining.split_at_mut(last);
            remaining = later;
            let selected = &mut through_range[first..];
            if selected.is_empty() { continue; }
            selected.sort_unstable_by_key(|&(_, _, ordinal)| ordinal);
            let bytes = file.read(range.range()).await?;
            let page = range.read_forward(arrow_buffer::Buffer::from(bytes::Bytes::from_owner(bytes)),
                definition.columns.len(), self.column, request.memory)?;
            for &(_, index, ordinal) in selected.iter() {
                let row = &rows[ordinal];
                let index = index - range.first_row;
                let iid = row.version.iid;
                if let Some(revision) = page.revision(index as usize, iid, row.origin.expect("stable forward event"))? {
                    result.insert(iid, revision);
                }
            }
        }
        Ok(result)
    }

}

fn reserve_events(reservation: &mut Arc<rtdb_budget::memory::MemoryReservation>, events: usize) -> Result<()> {
    if events % 64 == 1 {
        let bytes = 4096usize.saturating_add((events + 63).saturating_mul(384));
        let reservation = Arc::get_mut(reservation).expect("visibility planning owns its scratch");
        if reservation.bytes() < bytes { reservation.grow_to(bytes)?; }
    }
    Ok(())
}
