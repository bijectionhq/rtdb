//! The applied batches a change feed reads (bounded-writer-cutover §2.8): each batch's cut, from the engine's recent
//! batches or below them from `rtdb$batches`, and the rows it wrote, read from the live index and the files of the head's catalog under a stated byte budget.

use std::{collections::{BTreeMap, BTreeSet, VecDeque}, sync::Arc};

use rtdb_format::data::{StoredEvent, StoredOperation};
use rtdb_index::{
    head::{Cut, HeadState},
    store::{StoreReads, watch::{StoreWatchIndex, store_key}},
    visibility::written_basis,
};
use rtdb_query::ReadKey;
use rtdb_storage::cache::BufferPool;
use rtdb_temporal::time_map;
use rtdb_types::{EntityId, Iid, MemoryBudget, Result, TableRef, Timestamp, Value, kernel::Pos, rtdb_v1::Basis};
use rtdb_replication::ChangedBatch;
use tokio_util::sync::CancellationToken;

use super::reads;

static NO_BATCHES: VecDeque<ChangedBatch> = VecDeque::new();

/// The batches the engine recorded as it applied them, ascending; older batches are read from `rtdb$batches`.
#[derive(Clone, Copy)]
pub(crate) struct Recent<'a>(pub &'a VecDeque<ChangedBatch>);

impl Recent<'static> {
    pub(crate) fn none() -> Self { Self(&NO_BATCHES) }
}

impl Recent<'_> {
    fn batch(&self, position: u64) -> Option<&ChangedBatch> {
        let index = self.0.binary_search_by_key(&position, |batch| batch.cut.basis.position()).ok()?;
        self.0.get(index)
    }

    fn cuts(&self, position: u64) -> Option<(Cut, Cut)> { self.batch(position).map(|batch| (batch.cut, batch.previous)) }

    fn time(&self, position: u64) -> Option<Timestamp> {
        self.batch(position).map(|batch| batch.cut.system_time)
            .or_else(|| self.0.front().filter(|first| first.previous.basis.position() == position).map(|first| first.previous.system_time))
    }

    /// The last batch at or before `time`, when the recent batches reach back that far.
    fn at(&self, time: Timestamp) -> Option<u64> {
        if self.0.front().is_none_or(|first| time < first.cut.system_time) { return None; }
        let index = self.0.partition_point(|batch| batch.cut.system_time <= time);
        Some(self.0[index - 1].cut.basis.position())
    }
}

/// The bytes the rows, batch times and identities of one change read may hold; a read past it refuses `Overloaded`.
pub(crate) const CHANGE_READ_BYTES: u64 = 32 << 20;

/// One applied batch: its cut and the cut before it, both from `rtdb$batches`, and the rows it wrote.
pub(crate) struct AppliedBatch {
    pub cut: Cut,
    pub previous: Cut,
    pub writes: Vec<BatchWrite>,
}

pub(crate) struct BatchWrite {
    pub table: TableRef,
    pub id: EntityId,
    pub event: StoredEvent,
}

impl AppliedBatch {
    pub(crate) fn store_keys(&self) -> impl Iterator<Item = &[u8]> {
        self.writes.iter().filter_map(|write| store_key(&write.table, &write.id))
    }
}

/// The store keys each of `batches` touched, by position.
pub(crate) fn store_touches(batches: &[AppliedBatch]) -> StoreWatchIndex {
    let mut touches = StoreWatchIndex::default();
    for batch in batches {
        touches.record_group(batch.store_keys(), batch.cut.basis.position());
    }
    touches
}

/// The batches of `(after, upper]` that wrote to `tables`, or to any table outside `rtdb` when `tables` is empty,
/// ascending by position, under the read law: no version an erase or a revocation of the lineage hides is read, and a
/// read from before an erase whose ledger entry its masks do not hold yet refuses `rtdb/erasure-pending`. A read resuming after a batch a
/// restore undid refuses `rtdb/feed-restored`; a change page bounds `upper` and reports the marker by
/// `FoldMeta::feed_bound` before it reads.
pub(crate) async fn read(
    head: &HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, recent: Recent<'_>, tables: &BTreeSet<TableRef>,
    after: u64, upper: u64,
) -> Result<Vec<AppliedBatch>> {
    head.meta.check_feed_resume(after)?;
    let current = head.cut();
    let upper = upper.min(current.basis.position());
    if upper <= after {
        return Ok(Vec::new());
    }
    let window = Window {
        after,
        upper,
        from: match recent.time(after) {
            _ if after == 0 => Timestamp::MIN,
            Some(time) => time,
            None => reads::batch_time(head, storage, after).await?,
        },
        through: match recent.time(upper) {
            _ if upper == current.basis.position() => current.system_time,
            Some(time) => time,
            None => reads::batch_time(head, storage, upper).await?,
        },
    };
    let tables = if tables.is_empty() {
        head.snapshot.tables().into_iter().filter(|table| table.schema != time_map::SCHEMA).collect::<Vec<_>>()
    } else {
        tables.iter().cloned().collect()
    };
    let scanned = super::cut::Reads::Tables(tables.clone());
    let from = Cut { basis: Basis::new(current.basis.database_id(), after), system_time: window.from };
    super::cut::require_erasures_masked(head, from, &scanned).await?;
    let snapshot = super::cut::read(head, current, &scanned).await?;
    let erased = snapshot.lineage_erasures();
    let mut admission = reads::admission(CHANGE_READ_BYTES)?;
    let cancellation = CancellationToken::new();
    let mut placed = Vec::<(u64, TableRef, StoredEvent)>::new();
    let mut unplaced = Vec::<(TableRef, StoredEvent)>::new();
    for table in tables {
        let masks = erased.table(&table);
        let mut keep = |event: StoredEvent| -> Result<()> {
            if !matches!(event.operation, StoredOperation::Erase)
                && masks.is_some_and(|masks| masks.hides(event.iid, event.system_from, event.valid_time)) {
                return Ok(());
            }
            match recorded_position(&event) {
                Some(position) if position <= window.after || position > window.upper => return Ok(()),
                None if event.system_from <= window.from || event.system_from > window.through => return Ok(()),
                _ => {}
            }
            admission.charge(event_bytes(&event)?)?;
            match recorded_position(&event) {
                Some(position) => placed.push((position, table.clone(), event)),
                None => unplaced.push((table.clone(), event)),
            }
            Ok(())
        };
        for segment in snapshot.iter_segments(&table) {
            for row in segment.ordered_events()? {
                keep(row.source.event()?)?;
            }
        }
        let Some(entry) = snapshot.table_entry(&table) else { continue };
        for trie in snapshot.trie_entries_covering(&table, Pos(window.after), Pos(window.upper)) {
            rtdb_query::visit_full_trie_events(storage, memory, &cancellation, &entry.slug, trie, |events| {
                for row in 0..events.len() {
                    let event = events.read_event(row)?;
                    if trie.hides(&event.header()) { continue; }
                    keep(event)?;
                }
                Ok(())
            }).await?;
        }
    }
    // A version that records no position was written by the last batch at or before its system time.
    let mut placements = BTreeMap::<Timestamp, u64>::new();
    for (table, event) in unplaced {
        let position = match placements.get(&event.system_from) {
            Some(&position) => position,
            None => {
                let position = match recent.at(event.system_from) {
                    Some(position) => position,
                    None => reads::batch_written_at(head, storage, event.system_from).await?,
                };
                placements.insert(event.system_from, position);
                position
            }
        };
        placed.push((position, table, event));
    }
    let ids = identities(head, storage, &placed).await?;
    let mut by_batch = BTreeMap::<u64, Vec<BatchWrite>>::new();
    for (position, table, event) in placed {
        let Some(id) = ids.get(&(table.clone(), event.iid)).cloned() else { continue };
        by_batch.entry(position).or_default().push(BatchWrite { table, id, event });
    }
    let cuts = batch_cuts(head, storage, recent, by_batch.keys().copied()).await?;
    Ok(by_batch.into_iter().map(|(position, writes)| {
        let (cut, previous) = cuts[&position];
        AppliedBatch { cut, previous, writes }
    }).collect())
}

/// Each position's cut and the cut before it: from the recent batches, else from one read of `rtdb$batches`.
async fn batch_cuts(
    head: &HeadState, storage: &Arc<BufferPool>, recent: Recent<'_>, positions: impl Iterator<Item = u64>,
) -> Result<BTreeMap<u64, (Cut, Cut)>> {
    let (known, positions): (Vec<_>, Vec<_>) = positions.map(|position| (position, recent.cuts(position)))
        .partition(|(_, cuts)| cuts.is_some());
    let mut found = known.into_iter().filter_map(|(position, cuts)| Some((position, cuts?))).collect::<BTreeMap<_, _>>();
    let positions = positions.into_iter().map(|(position, _)| position).collect::<Vec<_>>();
    if positions.is_empty() { return Ok(found); }
    let keys = positions.iter()
        .flat_map(|&position| [position, position.saturating_sub(1)])
        .map(|pos| ReadKey::BatchTime { pos })
        .collect::<BTreeSet<_>>();
    let times = reads::read(head, storage, &keys, head.cut(), CHANGE_READ_BYTES).await?;
    let database_id = head.cut().basis.database_id();
    let cut = |position: u64| -> Result<Cut> {
        Ok(Cut { basis: Basis::new(database_id, position), system_time: times.batch_time(position)?.unwrap_or(Timestamp::MIN) })
    };
    for position in positions {
        found.insert(position, (cut(position)?, cut(position.saturating_sub(1))?));
    }
    Ok(found)
}

/// The `_id` of every entity in `written`: from the version itself, else from the entity's history at the head.
/// An entity no version names, such as one erased whole, has none and is left out.
async fn identities(
    head: &HeadState, storage: &Arc<BufferPool>, written: &[(u64, TableRef, StoredEvent)],
) -> Result<BTreeMap<(TableRef, Iid), EntityId>> {
    let mut ids = BTreeMap::new();
    let mut unnamed = BTreeSet::new();
    for (_, table, event) in written {
        match id_of(event) {
            Some(id) => { ids.insert((table.clone(), event.iid), id); }
            None => { unnamed.insert((table.clone(), event.iid)); }
        }
    }
    unnamed.retain(|entity| !ids.contains_key(entity));
    if unnamed.is_empty() {
        return Ok(ids);
    }
    let keys = unnamed.iter().map(|(table, iid)| ReadKey::Point { table: table.clone(), iid: *iid }).collect();
    let histories = reads::read(head, storage, &keys, head.cut(), CHANGE_READ_BYTES).await?;
    for (table, iid) in unnamed {
        if let Some(id) = histories.point(&table, iid)?.iter().find_map(id_of) {
            ids.insert((table, iid), id);
        }
    }
    Ok(ids)
}

fn id_of(event: &StoredEvent) -> Option<EntityId> {
    let StoredOperation::Put(cells) = &event.operation else { return None };
    cells.get("_id")?.owned_entity_id().ok()
}

/// The batches a version may belong to, in positions and, for a version that records none, in system time.
struct Window {
    after: u64,
    upper: u64,
    from: Timestamp,
    through: Timestamp,
}

fn recorded_position(event: &StoredEvent) -> Option<u64> {
    written_basis(event).map(Basis::position)
        .or_else(|| event.position.and_then(|position| u64::try_from(position.transaction.0).ok()))
}

const EVENT_OVERHEAD: u64 = 128;

fn event_bytes(event: &StoredEvent) -> Result<u64> {
    let document = match &event.operation {
        StoredOperation::Put(cells) => Value::document_retained_bytes(cells)?,
        StoredOperation::Delete | StoredOperation::Erase | StoredOperation::Redacted => 0,
    };
    let key = event.entity_key.as_ref().map_or(0, |key| key.len());
    Ok((document.saturating_add(key) as u64).saturating_add(EVENT_OVERHEAD))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn batch(position: u64, time: i64) -> ChangedBatch {
        let cut = |position: u64, time: i64| Cut { basis: Basis::new([7; 16], position), system_time: Timestamp(time) };
        ChangedBatch { cut: cut(position, time), previous: cut(position - 1, time - 10) }
    }

    /// A head at position 9 whose `docs` table has two flushed files, of the rows batches 1 and 2 wrote and of those
    /// batches 5 and 6 wrote, each flush published at the two positions after it, with the later file's data object deleted from the store both share.
    async fn head_without_the_later_docs_file() -> (HeadState, Arc<BufferPool>) {
        use rtdb_format::keys::published_object_key;
        use rtdb_index::{IndexBatch, LiveIndex, StagedWrite, TableCatalog, TableWrite, catalog::{BoundedCatalog, CatalogEvent, PageCache}, fold_meta::FoldMeta};
        use rtdb_storage::{MemoryStore, ObjectKey, ObjectStore};
        use rtdb_trie::TrieConfig;
        use rtdb_types::{Interval, StructFields, TransactionKey, TxId, kernel::DatabaseId};

        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let memory = MemoryBudget::new(1 << 22);
        let key = |tx: i64| TransactionKey { tx_id: TxId(tx), system_time: Timestamp(tx * 10) };
        let put = |tx: i64| {
            let event = StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid: rtdb_types::LineageKeys::for_tests().table(&docs()).of(&EntityId::Integer(tx)),
                system_from: Timestamp(tx * 10), valid_time: Interval::ALL,
                operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(tx))])), recency: None };
            let batch = IndexBatch::copy_events(&[event], &StructFields::new(), &memory).unwrap();
            BTreeMap::from([(docs(), TableWrite::new(StructFields::new(), Some(batch)))])
        };
        let frozen = |flushed: Option<TransactionKey>, txs: [i64; 2]| {
            let mut live = LiveIndex::new(flushed, TrieConfig::default());
            let mut previous = flushed;
            for tx in txs {
                live = live.apply(&StagedWrite::new(key(tx), previous, put(tx)).unwrap()).unwrap();
                previous = Some(key(tx));
            }
            live.freeze(key(txs[1])).unwrap()
        };
        let mut catalog = BoundedCatalog::empty(DatabaseId([1; 32]), TableCatalog::default().with_system_tables().unwrap().with_entries_for([docs()]).unwrap(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)));
        let stores = |_: &TableRef| Arc::clone(&store);
        for (at, record) in (3..).zip(rtdb_replication::flush_cut(&frozen(None, [1, 2]), Pos(2), &catalog, &stores, &memory, rtdb_types::StatsSeed::for_tests()).await.unwrap()) {
            catalog = catalog.step(Pos(at), &CatalogEvent::Publish(record)).unwrap();
        }
        let later = rtdb_replication::flush_cut(&frozen(Some(key(2)), [5, 6]), Pos(6), &catalog, &stores, &memory, rtdb_types::StatsSeed::for_tests()).await.unwrap();
        let data = later.iter().find(|record| catalog.published_table(record).unwrap() == &docs()).unwrap().publication().outputs[0].name;
        for (at, record) in (7..).zip(later) {
            catalog = catalog.step(Pos(at), &CatalogEvent::Publish(record)).unwrap();
        }
        store.delete(&ObjectKey::new(published_object_key(data).unwrap()).unwrap()).await.unwrap();
        let meta = FoldMeta::new([1; 16]).advance(Cut { basis: Basis::new([1; 16], 9), system_time: Timestamp(90) }).unwrap();
        let head = HeadState::from_parts(catalog, Arc::new(meta), LiveIndex::new(Some(key(6)), TrieConfig::default()), rtdb_types::LineageKeys::for_tests()).unwrap();
        (head, Arc::new(BufferPool::new(store, 1 << 20)))
    }

    fn docs() -> TableRef { TableRef::new("public", "docs") }

    /// A change page over a table no batch wrote, from the cap of a restore of the docs head back to batch 2 by the
    /// record at 10, which the head has folded, through `until`.
    async fn page_from_the_cap(until: u64) -> crate::serving::ChangePage {
        use crate::serving::{ChangeImages, ChangeOrder, ChangeSource, Changes, change_page};
        let (head, storage) = head_without_the_later_docs_file().await;
        let restore = rtdb_index::fold_meta::Restore { position: 2, cap: Timestamp(20), at: 10, through: 9, root: [9; 32], kept: None };
        let meta = head.meta.restored(restore).unwrap().advance(Cut { basis: Basis::new([1; 16], 10), system_time: Timestamp(100) }).unwrap();
        let head = HeadState { meta: Arc::new(meta), ..head };
        let memory = MemoryBudget::new(1 << 20);
        let source = ChangeSource { head: &head, storage: &storage, memory: &memory, floor: 0, generation: None, recent: Recent::none() };
        let request = Changes {
            tables: BTreeSet::from([TableRef::new("public", "untouched")]),
            after: Some(Basis::new([1; 16], 2)), until: Some(Basis::new([1; 16], until)),
            order: ChangeOrder::Ascending, images: ChangeImages::None, limit: 1, wait: std::time::Duration::ZERO,
        };
        change_page(source, &request).await.unwrap()
    }

    #[tokio::test]
    async fn a_change_page_from_the_cap_reports_the_marker_with_no_selected_batch_and_ending_exactly_at_the_record() {
        let mark = rtdb_index::fold_meta::RestoreMark { position: 2, cap: Timestamp(20), at: 10 };
        let page = page_from_the_cap(10).await;
        assert!(page.groups.is_empty(), "no batch past the record is selected");
        assert_eq!((page.restored, page.through.position()), (Some(mark), 10), "the marker comes with the page that crosses the record");
        let short = page_from_the_cap(5).await;
        assert_eq!((short.restored, short.through.position()), (Some(mark), 2),
            "a page that would end inside the undone interval carries the marker and stays at the cap");
    }

    #[tokio::test]
    async fn a_scoped_change_page_from_the_cap_with_the_record_past_the_head_advances_to_the_cap_with_the_marker() {
        use crate::serving::{ChangeImages, ChangeOrder, ChangeSource, Changes, ServingScope, reads::projected};
        let (head, storage) = head_without_the_later_docs_file().await;
        let restore = rtdb_index::fold_meta::Restore { position: 2, cap: Timestamp(20), at: 10, through: 9, root: [9; 32], kept: None };
        let head = HeadState { meta: Arc::new(head.meta.restored(restore).unwrap()), ..head };
        let memory = MemoryBudget::new(1 << 20);
        let labels = rtdb_types::rtdb_v1::LabelScope::default();
        let database_id = head.cut().basis.database_id();
        let cap = projected(&head, &storage, &memory, &labels,
            Cut { basis: Basis::new(database_id, 2), system_time: Timestamp(20) }).await.unwrap();
        let scope = ServingScope { labels, receipt_namespace: [0; 32], custody_evidence: true, hold: None };
        let source = ChangeSource { head: &head, storage: &storage, memory: &memory, floor: 0, generation: None, recent: Recent::none() };
        let request = Changes {
            tables: BTreeSet::new(), after: Some(cap), until: None,
            order: ChangeOrder::Ascending, images: ChangeImages::None, limit: 1, wait: std::time::Duration::ZERO,
        };
        let page = scope.changes(source, &request).await.unwrap();
        assert!(page.groups.is_empty(), "the head lies below the record, so no batch past it is read");
        assert_eq!(page.restored, Some(rtdb_index::fold_meta::RestoreMark { position: 2, cap: Timestamp(20), at: 10 }));
        assert_eq!(page.through, cap, "the reader stands at the cap with the marker, never inside the undone interval");
    }

    #[tokio::test]
    async fn a_projected_cursor_resolves_to_the_last_raw_position_it_names() {
        use crate::serving::reads::{projected, source_cut};
        let (head, storage) = head_without_the_later_docs_file().await;
        let restore = rtdb_index::fold_meta::Restore { position: 2, cap: Timestamp(20), at: 10, through: 9, root: [9; 32], kept: None };
        let head = HeadState { meta: Arc::new(head.meta.restored(restore).unwrap()), ..head };
        let memory = MemoryBudget::new(1 << 20);
        let labels = rtdb_types::rtdb_v1::LabelScope::default();
        let tip = head.cut();
        let cap = projected(&head, &storage, &memory, &labels,
            Cut { basis: Basis::new(tip.basis.database_id(), 2), system_time: Timestamp(20) }).await.unwrap();
        assert_eq!(projected(&head, &storage, &memory, &labels, tip).await.unwrap(), cap, "the scope sees no undone batch");
        let raw = source_cut(&head, &storage, &memory, &labels, cap).await.unwrap();
        assert_eq!(raw.basis, tip.basis, "the cursor stands past every batch it cannot see, not at the first raw cut");
    }

    #[tokio::test]
    async fn the_store_feeds_report_a_restore_to_a_cursor_at_its_cap_and_stop_a_page_from_below_at_the_cap() {
        use crate::serving::{StoreChanges, changed_store_keys, store_touches};
        let (head, storage) = head_without_the_later_docs_file().await;
        let restore = rtdb_index::fold_meta::Restore { position: 2, cap: Timestamp(20), at: 10, through: 9, root: [9; 32], kept: None };
        let head = HeadState { meta: Arc::new(head.meta.restored(restore).unwrap()), ..head };
        let memory = MemoryBudget::new(1 << 20);
        let mark = rtdb_index::fold_meta::RestoreMark { position: 2, cap: Timestamp(20), at: 10 };
        let tip = head.cut().basis;
        let at = |position| Basis::new(tip.database_id(), position);

        let touches = store_touches(&head, &storage, &memory, Recent::none(), at(2), tip).await.unwrap();
        assert_eq!((touches.restored, touches.through), (Some(mark), at(2)),
            "the record lies past the head, so the watch stays at the cap with the marker");
        let below = store_touches(&head, &storage, &memory, Recent::none(), at(1), tip).await.unwrap();
        assert_eq!((below.restored, below.through), (None, at(2)), "a watch from below the cap stops at the cap");

        let ranges = || vec![rtdb_index::store::KeyRange { start: b"a".to_vec(), end: Some(b"b".to_vec()) }];
        let from_cap = StoreChanges::new(ranges(), at(2), tip, None, 10).unwrap();
        let page = changed_store_keys(&head, &storage, &memory, Recent::none(), &from_cap, at(0)).await.unwrap();
        assert_eq!((page.restored, page.covered_through), (Some(mark), at(2)));
        let from_below = StoreChanges::new(ranges(), at(1), tip, None, 10).unwrap();
        let page = changed_store_keys(&head, &storage, &memory, Recent::none(), &from_below, at(0)).await.unwrap();
        assert_eq!((page.restored, page.covered_through), (None, at(2)), "a changed-keys page from below the cap ends at the cap");
        let continued = StoreChanges::new(ranges(), at(2), tip, Some(b"a".to_vec()), 10).unwrap();
        let page = changed_store_keys(&head, &storage, &memory, Recent::none(), &continued, at(0)).await.unwrap();
        assert_eq!((page.restored, page.covered_through), (Some(mark), at(2)),
            "a continuation into the undone interval gets the marker and restarts rather than refusing");
    }

    #[tokio::test]
    async fn applied_batches_are_read_without_opening_files_that_start_after_the_upper_bound() {
        let (head, storage) = head_without_the_later_docs_file().await;
        let batches = read(&head, &storage, &MemoryBudget::new(1 << 20), Recent::none(), &BTreeSet::from([docs()]), 0, 2).await.unwrap();
        assert_eq!(batches.iter().map(|batch| batch.cut.basis.position()).collect::<Vec<_>>(), vec![1, 2]);
        assert_eq!(batches.iter().map(|batch| batch.writes[0].id.clone()).collect::<Vec<_>>(), vec![EntityId::Integer(1), EntityId::Integer(2)]);
    }

    #[tokio::test]
    async fn a_version_is_placed_at_the_batch_that_wrote_it_not_at_a_later_record_sharing_its_time() {
        let (head, storage) = head_without_the_later_docs_file().await;
        assert_eq!(reads::batch_at(&head, &storage, Timestamp(20)).await.unwrap(), 4,
            "the catalog's publish records at 3 and 4 carry batch 2's time");
        assert_eq!(reads::batch_written_at(&head, &storage, Timestamp(20)).await.unwrap(), 2);
        assert_eq!(reads::batch_written_at(&head, &storage, Timestamp(10)).await.unwrap(), 1);
    }

    #[test]
    fn recent_batches_answer_only_the_positions_and_times_they_cover() {
        let batches = VecDeque::from([batch(5, 50), batch(6, 60), batch(7, 70)]);
        let recent = Recent(&batches);
        assert_eq!(recent.cuts(6).map(|(cut, previous)| (cut.system_time, previous.system_time)), Some((Timestamp(60), Timestamp(50))));
        assert_eq!(recent.cuts(4), None);
        assert_eq!(recent.time(4), Some(Timestamp(40)));
        assert_eq!(recent.time(3), None);
        assert_eq!(recent.at(Timestamp(65)), Some(6));
        assert_eq!(recent.at(Timestamp(70)), Some(7));
        assert_eq!(recent.at(Timestamp(49)), None);
        assert_eq!(Recent::none().at(Timestamp(65)), None);
    }
}
