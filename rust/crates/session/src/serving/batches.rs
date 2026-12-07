use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_format::data::{StoredEvent, StoredOperation};
use rtdb_fold_persisted::head::HeadState;
use rtdb_log::applied_cut::Cut;
use rtdb_unit_store::cache::BufferPool;
use rtdb_cell::database_handle::read_files::DatabaseFiles;
use {rtdb_value::{id::{EntityId, TableRef}, timestamp::Timestamp, value::Value, coord::Version, position::WireBasis as Basis}, rtdb_budget::memory::MemoryBudget};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{feeds::{ChangeSource, change_page}};
    use rtdb_cell::database_handle::retained_batches::read_applied_batches;
    use rtdb_store::ObjectStore as _;

    /// A head at position 9 whose `docs` table has two flushed files, of the rows batches 1 and 2 wrote and of those
    /// batches 5 and 6 wrote, each flush published at the two positions after it, with the later file's data object deleted from the store both share.
    async fn head_without_the_later_docs_file() -> (HeadState, DatabaseFiles) {
        use rtdb_columnar::object_keys::published_object_key;
        use rtdb_fold_persisted::pages::{BoundedCatalog, CatalogEvent, PageCache};
        use rtdb_fold_persisted::live::{LiveIndex, StagedWrite, TableWrite};
        use rtdb_fold_persisted::live::IndexBatch;
        use rtdb_fold_persisted::meta::FoldMeta;
        use rtdb_fold_persisted::table_catalog::TableCatalog;
        use rtdb_testkit::memory_store::MemoryStore;
        use rtdb_store::key::ObjectKey;
        use rtdb_unit_store::ObjectStore;
        use rtdb_format::trie::TrieConfig;
        use {rtdb_value::{time::Interval, ordered::StructFields, position::{TransactionKey, TxId}}, rtdb_budget::kernel::DatabaseId};

        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let memory = MemoryBudget::new(1 << 22);
        let key = |tx: i64| TransactionKey { tx_id: TxId(tx), system_time: Timestamp(tx * 10) };
        let put = |tx: i64| {
            let event = StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid: rtdb_testkit::keys::lineage_keys().table(&docs()).of(&EntityId::Integer(tx)),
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
        let mut catalog = BoundedCatalog::empty(DatabaseId([1; 32]), TableCatalog::default().with_system_tables().unwrap().with_entries_for([docs()]).unwrap(), store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
        let stores = |_: &TableRef| Arc::clone(&store);
        for (at, record) in (3..).zip(rtdb_writer::flush_cut::flush_cut(&frozen(None, [1, 2]), Version(2), &catalog, &stores, &memory, rtdb_testkit::keys::stats_seed()).await.unwrap()) {
            catalog = catalog.step(Version(at), &CatalogEvent::Publish(record)).unwrap();
        }
        let later = rtdb_writer::flush_cut::flush_cut(&frozen(Some(key(2)), [5, 6]), Version(6), &catalog, &stores, &memory, rtdb_testkit::keys::stats_seed()).await.unwrap();
        let data = later.iter().find(|record| catalog.published_table(record).unwrap() == &docs()).unwrap().publication().outputs[0].name;
        for (at, record) in (7..).zip(later) {
            catalog = catalog.step(Version(at), &CatalogEvent::Publish(record)).unwrap();
        }
        store.delete(&ObjectKey::new(published_object_key(data).unwrap()).unwrap()).await.unwrap();
        let meta = FoldMeta::new([1; 16]).advance(Cut { basis: Basis::new([1; 16], 9), system_time: Timestamp(90) }).unwrap();
        let head = HeadState::from_parts(catalog, Arc::new(meta), LiveIndex::new(Some(key(6)), TrieConfig::default()), rtdb_testkit::keys::lineage_keys()).unwrap();
        (head, Arc::new(BufferPool::new(store, 1 << 20, &rtdb_testkit::TestHostClock)).into())
    }

    fn docs() -> TableRef { TableRef::new("public", "docs") }

    /// A change page over a table no batch wrote, from the cap of a restore of the docs head back to batch 2 by the
    /// record at 10, which the head has folded, through `until`.
    async fn page_from_the_cap(until: u64) -> crate::feeds::ChangePage {
        use crate::{feeds::{ChangeImages, ChangeOrder, Changes}};
        let (head, storage) = head_without_the_later_docs_file().await;
        let restore = rtdb_fold_persisted::meta::Restore { position: 2, cap: Timestamp(20), at: 10, through: 9, root: [9; 32], kept: None, scope_change: None, previous_marker: None };
        let meta = head.meta.restored(restore).unwrap().advance(Cut { basis: Basis::new([1; 16], 10), system_time: Timestamp(100) }).unwrap();
        let head = rtdb_cell::database_handle::read_capture::CapturedHead::from(HeadState { meta: Arc::new(meta), ..head });
        let memory = MemoryBudget::new(1 << 20);
        let source = ChangeSource { head: &head, storage: &storage, memory: &memory, floor: 0, generation: None };
        let request = Changes {
            tables: BTreeSet::from([TableRef::new("public", "untouched")]),
            after: Some(Basis::new([1; 16], 2)), until: Some(Basis::new([1; 16], until)),
            order: ChangeOrder::Ascending, images: ChangeImages::None, limit: 1, wait: std::time::Duration::ZERO,
        };
        change_page(source, &request).await.unwrap()
    }

    #[tokio::test]
    async fn a_change_page_from_the_cap_reports_the_marker_with_no_selected_batch_and_ending_exactly_at_the_record() {
        let mark = rtdb_log::applied_cut::RestoreMark { position: 2, cap: Timestamp(20), at: 10 };
        let page = page_from_the_cap(10).await;
        assert!(page.groups.is_empty(), "no batch past the record is selected");
        assert_eq!((page.restored, page.through.position()), (Some(mark), 10), "the marker comes with the page that crosses the record");
        let short = page_from_the_cap(5).await;
        assert_eq!((short.restored, short.through.position()), (Some(mark), 2),
            "a page that would end inside the undone interval carries the marker and stays at the cap");
    }

    #[tokio::test]
    async fn a_scoped_change_page_from_the_cap_with_the_record_past_the_head_advances_to_the_cap_with_the_marker() {
        use crate::ServingScope;
        use crate::{feeds::{ChangeImages, ChangeOrder, Changes}};
        let (head, storage) = head_without_the_later_docs_file().await;
        let restore = rtdb_fold_persisted::meta::Restore { position: 2, cap: Timestamp(20), at: 10, through: 9, root: [9; 32], kept: None, scope_change: None, previous_marker: None };
        let head = rtdb_cell::database_handle::read_capture::CapturedHead::from(HeadState { meta: Arc::new(head.meta.restored(restore).unwrap()), ..head });
        let memory = MemoryBudget::new(1 << 20);
        let labels = rtdb_budget::kernel::LabelScope::default();
        let database_id = head.cut().basis.database_id();
        let cap = storage.projected(&head, &memory, &labels,
            Cut { basis: Basis::new(database_id, 2), system_time: Timestamp(20) }).await.unwrap();
        let scope = ServingScope { labels, receipt_namespace: [0; 32], custody_evidence: true, hold: None };
        let source = ChangeSource { head: &head, storage: &storage, memory: &memory, floor: 0, generation: None };
        let request = Changes {
            tables: BTreeSet::new(), after: Some(cap), until: None,
            order: ChangeOrder::Ascending, images: ChangeImages::None, limit: 1, wait: std::time::Duration::ZERO,
        };
        let page = scope.changes(source, &request).await.unwrap();
        assert!(page.groups.is_empty(), "the head lies below the record, so no batch past it is read");
        assert_eq!(page.restored, Some(rtdb_log::applied_cut::RestoreMark { position: 2, cap: Timestamp(20), at: 10 }));
        assert_eq!(page.through, cap, "the reader stands at the cap with the marker, never inside the undone interval");
    }

    #[tokio::test]
    async fn a_projected_cursor_resolves_to_the_last_raw_position_it_names() {
        let (head, storage) = head_without_the_later_docs_file().await;
        let restore = rtdb_fold_persisted::meta::Restore { position: 2, cap: Timestamp(20), at: 10, through: 9, root: [9; 32], kept: None, scope_change: None, previous_marker: None };
        let head = rtdb_cell::database_handle::read_capture::CapturedHead::from(HeadState { meta: Arc::new(head.meta.restored(restore).unwrap()), ..head });
        let memory = MemoryBudget::new(1 << 20);
        let labels = rtdb_budget::kernel::LabelScope::default();
        let tip = head.cut();
        let cap = storage.projected(&head, &memory, &labels,
            Cut { basis: Basis::new(tip.basis.database_id(), 2), system_time: Timestamp(20) }).await.unwrap();
        assert_eq!(storage.projected(&head, &memory, &labels, tip).await.unwrap(), cap, "the scope sees no undone batch");
        let raw = storage.source_cut(&head, &memory, &labels, cap).await.unwrap();
        assert_eq!(raw.basis, tip.basis, "the cursor stands past every batch it cannot see, not at the first raw cut");
    }

    #[tokio::test]
    async fn the_store_feeds_report_a_restore_to_a_cursor_at_its_cap_and_stop_a_page_from_below_at_the_cap() {
        use crate::feeds::changed_store_keys;
        use rtdb_cell::database_handle::store_reads::store_touches;
        use crate::feeds::StoreChanges;
        let (head, storage) = head_without_the_later_docs_file().await;
        let restore = rtdb_fold_persisted::meta::Restore { position: 2, cap: Timestamp(20), at: 10, through: 9, root: [9; 32], kept: None, scope_change: None, previous_marker: None };
        let head = rtdb_cell::database_handle::read_capture::CapturedHead::from(HeadState { meta: Arc::new(head.meta.restored(restore).unwrap()), ..head });
        let memory = MemoryBudget::new(1 << 20);
        let mark = rtdb_log::applied_cut::RestoreMark { position: 2, cap: Timestamp(20), at: 10 };
        let tip = head.cut().basis;
        let at = |position| Basis::new(tip.database_id(), position);

        let touches = store_touches(&head, &storage, &memory, at(2), tip).await.unwrap();
        assert_eq!((touches.restored, touches.through), (Some(mark), at(2)),
            "the record lies past the head, so the watch stays at the cap with the marker");
        let below = store_touches(&head, &storage, &memory, at(1), tip).await.unwrap();
        assert_eq!((below.restored, below.through), (None, at(2)), "a watch from below the cap stops at the cap");

        let ranges = || vec![rtdb_store::read::KeyRange { start: b"a".to_vec(), end: Some(b"b".to_vec()) }];
        let from_cap = StoreChanges::new(ranges(), at(2), tip, None, 10).unwrap();
        let page = changed_store_keys(&head, &storage, &memory, &from_cap, at(0)).await.unwrap();
        assert_eq!((page.restored, page.covered_through), (Some(mark), at(2)));
        let from_below = StoreChanges::new(ranges(), at(1), tip, None, 10).unwrap();
        let page = changed_store_keys(&head, &storage, &memory, &from_below, at(0)).await.unwrap();
        assert_eq!((page.restored, page.covered_through), (None, at(2)), "a changed-keys page from below the cap ends at the cap");
        let continued = StoreChanges::new(ranges(), at(2), tip, Some(b"a".to_vec()), 10).unwrap();
        let page = changed_store_keys(&head, &storage, &memory, &continued, at(0)).await.unwrap();
        assert_eq!((page.restored, page.covered_through), (Some(mark), at(2)),
            "a continuation into the undone interval gets the marker and restarts rather than refusing");
    }

    #[tokio::test]
    async fn applied_batches_are_read_without_opening_files_that_start_after_the_upper_bound() {
        let (head, storage) = head_without_the_later_docs_file().await;
        let batches = read_applied_batches(&head.clone().into(), &storage, &MemoryBudget::new(1 << 20), &BTreeSet::from([docs()]), 0, 2).await.unwrap();
        assert_eq!(batches.iter().map(|batch| batch.cut.basis.position()).collect::<Vec<_>>(), vec![1, 2]);
        assert_eq!(batches.iter().map(|batch| batch.writes[0].id.clone()).collect::<Vec<_>>(), vec![EntityId::Integer(1), EntityId::Integer(2)]);
    }

    #[tokio::test]
    async fn a_version_is_placed_at_the_batch_that_wrote_it_not_at_a_later_record_sharing_its_time() {
        let (head, storage) = head_without_the_later_docs_file().await;
        assert_eq!(storage.batch_at(&head.clone().into(), Timestamp(20)).await.unwrap(), 4,
            "the catalog's publish records at 3 and 4 carry batch 2's time");
        assert_eq!(storage.batch_written_at(&head.clone().into(), Timestamp(20)).await.unwrap(), 2);
        assert_eq!(storage.batch_written_at(&head.clone().into(), Timestamp(10)).await.unwrap(), 1);
    }
}
