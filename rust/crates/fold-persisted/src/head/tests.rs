use rtdb_store::ObjectRead;
use std::collections::BTreeMap;

use rtdb_budget::memory::MemoryBudget;
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_catalog::{PublishRecord, proto::publication};
use rtdb_format_keys::table_keys::TrieKey;
use {
    rtdb_storage_encoding::coord::Version,
    rtdb_storage_encoding::{id::EntityId, logical::{LogicalType, ScalarType}, ordered::StructFields, value::Value},
    rtdb_value::time::Interval,
    rtdb_storage_encoding::object::{ObjectName, ObjectRef},
    rtdb_catalog::publish::Publication,
};

use super::*;
use crate::live::{StagedWrite, TableWrite};
use crate::live::IndexBatch;

/// Publishes `bytes` as the unit `key`, sealed, and answers what was stored.
async fn put_unit(store: &Arc<UnitStore>, key: &rtdb_unit_contract::key::ObjectKey, bytes: bytes::Bytes) -> rtdb_unit_store::StoredUnit {
    let name = rtdb_unit_contract::unit_name::UnitName::new(key.clone()).unwrap();
    store.put_unit(&name, &rtdb_storage_encoding::page_layout::FIXED, bytes).await.unwrap()
}

fn docs() -> TableRef { TableRef::new("public", "docs") }
fn other() -> TableRef { TableRef::new("public", "other") }
fn registry() -> TableCatalog {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    empty(&store).catalog().table_catalog().with_entries_for([docs(), other()]).unwrap()
}

fn event(table: &TableRef, id: i64) -> StoredEvent {
    StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid: rtdb_keys::memory::lineage_keys().table(table).of(&EntityId::Integer(id)),
        system_from: Timestamp(id), valid_time: Interval::ALL,
        operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(id))])), recency: None }
}

fn put(live: &LiveIndex, table: &TableRef, id: i64, memory: &Arc<MemoryBudget>) -> LiveIndex {
    let batch = IndexBatch::copy_events(&[event(table, id)], &StructFields::new(), memory).unwrap();
    let key = TransactionKey { tx_id: TxId(id), system_time: Timestamp(id) };
    let staged = StagedWrite::new(key, live.latest_completed_tx(), BTreeMap::from([(table.clone(), TableWrite::new(StructFields::new(), Some(batch)))])).unwrap();
    live.apply(&staged).unwrap()
}

/// The `Publish` of `table`'s level-0 file `seq` holding the rows of `(0, hi]`.
fn flush(table: TableRef, hi: u64, seq: u64) -> CatalogEvent {
    let (output, descriptor) = file(hi, seq);
    let publication = Publication { table_oid: registry().entry(&table).unwrap().oid, base: rtdb_storage_encoding::coord::Lsn(0), inputs: vec![], tail: Some((Version(0), Version(hi))), outputs: vec![output],
        absorbs_erase: None, horizon: None };
    CatalogEvent::Publish(PublishRecord::fixture(&publication, vec![descriptor]).unwrap())
}

fn file(hi: u64, seq: u64) -> (ObjectRef, publication::File) {
    let output = ObjectRef { name: allocated(seq), digest: [seq as u8; 32] };
    let descriptor = publication::File {
        data: Some(publication::PhysicalObject { sealed: None, name: Some(output.name.into()), sha256: Some(output.digest.to_vec()), length: Some(64), version: None }),
        metadata: Some(publication::PhysicalObject { sealed: None,
            name: Some(ObjectName { seq: seq + 100, ..output.name }.into()),
            sha256: Some(vec![1; 32]),
            length: Some(32),
            version: None,
        }),
        trie_key: Some(TrieKey::l0(Version(hi)).unwrap().to_string()),
        ..Default::default()
    };
    (output, descriptor)
}

fn empty(store: &Arc<UnitStore>) -> HeadState { empty_with(store, PageCache::new(MemoryBudget::new(1 << 20))) }

fn empty_with(store: &Arc<UnitStore>, cache: Arc<PageCache>) -> HeadState {
    HeadState::empty(SpaceId([3; 32]), DbHead::genesis([1; 16]), store, cache, TrieConfig::default(), rtdb_keys::memory::lineage_keys())
}

#[test]
fn attaching_an_erasure_reader_reuses_owned_rows_and_detaches_shared_ones() {
    use rtdb_erase_ledger::erase_ledger::ErasureReader;
    use rtdb_fold_core::erasure::LedgerMark;

    let store = rtdb_unit_store::memory::writer();
    let reader = || Arc::new(ErasureReader::new(Arc::clone(&store), "test".into(), uuid::Uuid::nil(), None));
    let head = empty(&store).with_lineage_erasures(masks_of(&[]));
    let rows = Arc::as_ptr(&head.rows);
    let first = reader();
    let original = Arc::downgrade(&first);
    let head = head.with_erasure_reader(first, Arc::new(LedgerMark::empty()));
    assert_eq!(Arc::as_ptr(&head.rows), rows);

    let copy = head.clone().with_erasure_reader(reader(), Arc::new(LedgerMark::empty()));
    assert!(!Arc::ptr_eq(&head.rows, &copy.rows));
    assert!(Arc::ptr_eq(head.snapshot().lineage_erasures(), copy.snapshot().lineage_erasures()));
    assert!(original.upgrade().is_some());
    drop(head);
    assert!(original.upgrade().is_none());
}

#[test]
fn an_aligned_head_with_no_owner_roots_holds_the_full_history() {
    let store = rtdb_unit_store::memory::writer();
    assert!(empty(&store).holds_full_history());
}

fn flushed_head(store: &Arc<UnitStore>) -> (HeadState, HeadState) {
    let memory = MemoryBudget::new(1 << 24);
    let live = put(&put(&LiveIndex::new(None, TrieConfig::default()), &docs(), 1, &memory), &other(), 2, &memory).seal();
    let empty = empty(store);
    let registered = empty.catalog().with_allocations_of(&registry()).unwrap();
    let head = HeadState::from_parts(registered, Arc::clone(&empty.meta), live, rtdb_keys::memory::lineage_keys()).unwrap();
    let first = head.step(Version(3), &flush(docs(), 2, 10)).unwrap();
    (first.clone(), first.step(Version(4), &flush(other(), 2, 11)).unwrap())
}

#[test]
fn write_candidates_follow_live_absorbed_and_private_rows_independently() {
    let store = rtdb_unit_store::memory::writer();
    let (first, both) = flushed_head(&store);
    for head in [&first, &both] {
        assert!(head.may_have_written_since(&other(), Version(1)));
        assert!(!head.may_have_written_since(&other(), Version(2)));
        assert!(head.may_have_written_since(&docs(), Version(1)));
        assert!(!head.may_have_written_since(&docs(), Version(2)));
    }
    let memory = MemoryBudget::new(1 << 20);
    let live = put(both.live(), &other(), 3, &memory);
    let segments = BTreeMap::from([(other(), Arc::clone(live.tables().get(&other()).unwrap()))]);
    let snapshot = both.snapshot().with_transaction_segments(live.latest_completed_tx().unwrap(), &segments).unwrap();
    let staged = both.clone().with_snapshot(snapshot);
    assert!(Arc::ptr_eq(both.catalog(), staged.catalog()));
    assert!(staged.may_have_written_since(&other(), Version(2)));
    assert!(!staged.may_have_written_since(&docs(), Version(2)));
}

#[test]
fn refreshing_statistics_preserves_staged_index_declarations() {
    let store = rtdb_unit_store::memory::writer();
    let (_, head) = flushed_head(&store);
    let declaration = rtdb_schema_vocab::index_declaration::IndexDeclaration {
        table: docs(),
        name: "body_search".into(),
        kind: rtdb_schema_vocab::index_declaration::KindId::literal("search"),
        columns: vec!["body".into()],
        partition_columns: Vec::new(),
        generation: 7,
        spec: br#"{"analyzer":"simple","history":false}"#.to_vec(),
    };
    let snapshot = head.snapshot().with_index_declaration(declaration.clone()).unwrap();
    let staged = head.with_snapshot(snapshot).captured_at(Version(7), Some(None)).unwrap();
    assert!(!staged.snapshot().column_sketches(&docs()).unwrap().is_empty());
    let tables = staged.catalog().table_catalog().without_sketches(&docs());
    let refreshed = staged.with_statistics_of(staged.catalog().with_table_catalog(Arc::new(tables)).unwrap());
    assert_eq!(refreshed.applied_version(), Version(7));
    assert_eq!(refreshed.basis_head(), staged.basis_head());
    assert!(refreshed.snapshot().column_sketches(&docs()).unwrap().is_empty());
    assert_eq!(refreshed.snapshot().table_catalog().index_declaration(&docs(), "body_search"), Some(&declaration));
}

#[test]
fn a_flush_is_visible_to_scans_and_each_table_leaves_the_live_index_with_its_own_file() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let (first, both) = flushed_head(&store);
    assert_eq!(first.snapshot().trie_entries(&docs()).unwrap().len(), 1);
    assert_eq!(first.live().row_count(), 1, "the other table's rows stay live until its own Publish is folded");
    assert_eq!(first.live().table_segments(&docs()).count(), 0, "a published row is in its file alone");
    assert_eq!(first.live().table_segments(&other()).count(), 1);
    assert_eq!(first.live().flushed(), None, "the clock waits for the whole group");
    assert_eq!(first.live().batches().len(), 2);
    assert_eq!(both.snapshot().trie_entries(&docs()).unwrap().len(), 1);
    assert_eq!(both.snapshot().trie_entries(&other()).unwrap().len(), 1);
    assert_eq!(both.live().row_count(), 0);
    assert_eq!(both.live().flushed().map(|key| key.tx_id), Some(TxId(2)));
}

/// A writer stopped after one of two tables. The next one writes again and cuts there: its cut holds the new row of the
/// published table and not the row that the table's file has.
#[test]
fn a_cut_after_part_of_a_group_freezes_no_published_row() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let memory = MemoryBudget::new(1 << 24);
    let (first, _) = flushed_head(&store);
    let live = put(first.live(), &docs(), 5, &memory).seal_merged().unwrap();
    let hi = TransactionKey { tx_id: TxId(5), system_time: Timestamp(5) };
    let frozen = live.freeze(hi).unwrap();
    let rows = frozen.tables().map(|(table, rows)| {
        let ids = rows.batches().flat_map(|batch| batch.headers()).map(|row| row.system_from.0).collect::<Vec<_>>();
        (table.clone(), ids)
    }).collect::<BTreeMap<_, _>>();
    assert_eq!(rows, BTreeMap::from([(docs(), vec![5]), (other(), vec![2])]));
    let tail = |table: &TableRef| live.tail_tables(table, TxId(5)).iter().map(|rows| rows.row_count()).sum::<u32>();
    assert_eq!((tail(&docs()), tail(&other())), (1, 1), "the statistics count the rows that the new file holds");
}

#[test]
fn a_tables_rows_leave_alone_at_a_whole_segment_of_their_own_database() {
    let memory = MemoryBudget::new(1 << 24);
    let (own, foreign) = (DatabaseId([1; 16]), DatabaseId([2; 16]));
    let new = LiveIndex::new(None, TrieConfig::default());
    let open = put(&put(&put(&new, &docs(), 1, &memory), &other(), 2, &memory), &docs(), 3, &memory);
    let split = table_leaving(own, Some(2), 2).unwrap();
    assert!(open.leave_table(own, &docs(), &split).is_err(), "the row at 3 is in no file");
    let whole = table_leaving(own, Some(3), 3).unwrap();
    assert!(open.leave_table(foreign, &docs(), &whole).is_err());
    let later = put(&open.seal(), &docs(), 4, &memory);
    let left = later.leave_table(own, &docs(), &whole).unwrap().expect("the file holds two rows");
    let rows = |live: &LiveIndex, table| live.table_segments(&table).map(|segment| segment.row_count()).sum::<u32>();
    assert_eq!((left.row_count(), rows(&left, docs()), rows(&left, other())), (2, 1, 1));
    assert!(left.leave_table(own, &docs(), &whole).unwrap().is_none(), "rows leave once");
}

/// `flush_cut` publishes the batch-time table first. A log whose group lacks that row must not lose the times: no
/// file holds them. They stay readable, they keep a root refused, and the next cut writes them.
#[test]
fn a_group_without_its_batch_times_absorbs_the_rows_and_keeps_the_times() {
    use rtdb_fold_core::temporal::time_map::{TimeLookup, batches_table};
    use crate::live::coverage::{Cover, Group};

    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let hi = TransactionKey { tx_id: TxId(2), system_time: Timestamp(2) };
    let (first, both) = flushed_head(&store);
    assert_eq!(first.live().owed_times(), None, "nothing is absorbed yet");
    assert_eq!((both.live().row_count(), both.live().flushed()), (0, Some(hi)));
    assert_eq!(both.live().batch_times().keys().copied().collect::<Vec<_>>(), [1, 2]);
    assert_eq!(both.live().lookup_batch_time(2, 1), TimeLookup::Live { position: 1, time: Timestamp(1) });
    assert_eq!(both.live().indexed_batch(2), Some(Some((2, Timestamp(2)))));

    assert_eq!(both.live().owed_times(), Some(hi));
    assert_eq!(first.coverage(Version(2)).unwrap().root, Cover::RowsLive);
    let empty_group = both.coverage(Version(2)).unwrap();
    assert_eq!(empty_group.group, Group { times: true, tables: Vec::new() }, "a cut with no row still owes the times");
    assert_eq!((empty_group.root, empty_group.leaving.map(|leaving| leaving.timed())), (Cover::TimesLive, Some(0)));
    let owed = both.live().freeze(hi).unwrap();
    assert!(owed.is_empty());
    assert_eq!(owed.batches().keys().copied().collect::<Vec<_>>(), [1, 2]);

    let written = both.step(Version(5), &flush(batches_table(), 2, 12)).unwrap();
    assert!(written.live().batch_times().is_empty());
    assert!(written.live().batches().is_empty());
    assert_eq!((written.live().flushed(), written.live().owed_times()), (Some(hi), None));
    assert!(matches!(written.coverage(Version(4)).unwrap().root, Cover::Complete(covered) if covered.through() == 4));
}

#[test]
fn a_rebuilt_root_is_refused_when_its_walk_dropped_one_live_row() {
    use rtdb_catalog::rebuild_account::{RebuildAccount, RebuildScope, RebuildTally};
    use rtdb_fold_core::temporal::time_map::{batches_columns, batches_table};

    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let memory = MemoryBudget::new(1 << 24);
    let live = put(&put(&LiveIndex::new(None, TrieConfig::default()), &docs(), 1, &memory), &docs(), 2, &memory).seal();
    let empty = empty(&store);
    let registered = empty.catalog().with_allocations_of(&registry()).unwrap();
    let head = HeadState::from_parts(registered, Arc::clone(&empty.meta), live, rtdb_keys::memory::lineage_keys()).unwrap();
    let rows = |table: TableRef, columns: StructFields<LogicalType>, events: Vec<StoredEvent>| {
        events.into_iter().fold(crate::live::LiveTable::new(table, TrieConfig::default()), |rows, event| {
            let copied = IndexBatch::copy_events(std::slice::from_ref(&event), &columns, &memory).unwrap();
            rows.append(&TableWrite::new(columns.clone(), Some(copied)), event.system_from).unwrap()
        })
    };
    let times = rows(batches_table(), batches_columns(), head.live().batches().iter()
        .map(|(&at, batch)| crate::persisted::batch_time_event(at, batch).unwrap()).collect());
    let whole = |held: u64| {
        let tally = (0..held).fold(RebuildTally::default(), |tally, _| tally.keeping());
        RebuildAccount::over(1).settle(&tally, &RebuildScope { filtered: false, receipts: false }, held).unwrap()
    };
    let covered = |ids: &[i64], timed: bool| {
        let mut rewritten = Rewritten::new(&head, Version(2));
        if timed { rewritten.wrote(&times, 2, whole(2), &memory).unwrap(); }
        if !ids.is_empty() {
            let written = rows(docs(), StructFields::new(), ids.iter().map(|&id| event(&docs(), id)).collect());
            rewritten.wrote(&written, i64::from(written.row_count()), whole(u64::from(written.row_count())), &memory).unwrap();
        }
        rewritten.covered().map(|covered| covered.through())
    };
    assert_eq!(covered(&[1, 2], true), Some(2));
    assert_eq!(covered(&[2], true), None, "the table was visited, and its first row is in no file");
    assert_eq!(covered(&[1, 3], true), None, "as many rows as are live, and not the live ones");
    assert_eq!(covered(&[], true), None, "the table was never written");
    assert_eq!(covered(&[1, 2], false), None, "no file holds the batch times");
    let short = Rewritten::new(&head, Version(2)).wrote(&times, 1, whole(2), &memory).unwrap_err();
    assert_eq!(short.code, crate::errors::REBUILT_SHORT);
    let unwritten = Rewritten::new(&head, Version(2)).wrote(&times, 2, whole(3), &memory).unwrap_err();
    assert_eq!(unwritten.code, crate::errors::REBUILT_UNACCOUNTED, "one row was kept and is in no file");
}

#[test]
fn a_group_that_opens_with_its_batch_times_drops_them_with_the_rows() {
    use rtdb_fold_core::temporal::time_map::batches_table;

    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let memory = MemoryBudget::new(1 << 24);
    let live = put(&put(&LiveIndex::new(None, TrieConfig::default()), &docs(), 1, &memory), &other(), 2, &memory).seal();
    let empty = empty(&store);
    let registered = empty.catalog().with_allocations_of(&registry()).unwrap();
    let head = HeadState::from_parts(registered, Arc::clone(&empty.meta), live, rtdb_keys::memory::lineage_keys()).unwrap();
    let timed = head.step(Version(3), &flush(batches_table(), 2, 12)).unwrap();
    let partial = timed.step(Version(4), &flush(docs(), 2, 10)).unwrap();
    for head in [&timed, &partial] {
        assert_eq!(head.live().batch_times().len(), 2, "the group is not complete");
        assert_eq!(head.coverage(Version(2)).unwrap().root, crate::live::coverage::Cover::RowsLive);
    }
    assert_eq!((timed.live().row_count(), partial.live().row_count()), (2, 1));
    let whole = partial.step(Version(5), &flush(other(), 2, 11)).unwrap();
    assert_eq!((whole.live().row_count(), whole.live().batch_times().len()), (0, 0));
}

#[test]
fn restore_requires_flushed_rows_and_caps_each_resident_table() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let (first, both) = flushed_head(&store);
    let head = Cut { basis: Basis::new([1; 16], 2), system_time: Timestamp(2) };
    let meta = Arc::new(both.meta.advance(head).unwrap());
    let first = first.replacing_meta(Arc::clone(&meta));
    let both = both.replacing_meta(meta);
    let restore = Restore { position: 1, cap: Timestamp(1), marker_commit: Some(Timestamp(1 + 1_000)), at: 5, through: 4, root: [9; 32], scope_change: None, previous_marker: None };

    assert_eq!(first.restored(restore.clone()).unwrap_err().code, crate::errors::RESTORE_UNFLUSHED);

    let restored = both.restored(restore).unwrap();
    assert_eq!(restored.catalog().at(), Version(5));
    let indexes = restored.snapshot().trie_catalog().restoring_indexes();
    for table in [docs(), other()] {
        assert_eq!(indexes.table(&table), 1);
        assert_eq!(restored.snapshot().trie_entries(&table).unwrap()[0].fork_cap, Some(rtdb_catalog::ForkCap { at: 5, position: 1, system_time: Timestamp(1), valid_time: None }));
    }
}

#[test]
fn a_scanned_file_carries_its_first_position_so_a_change_feed_skips_files_ending_before_it() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let (first, _) = flushed_head(&store);
    let [trie] = first.snapshot().trie_entries(&docs()).unwrap()[..] else { panic!("one flushed file") };
    assert_eq!(trie.first, Some(Version(1)), "the file holds the rows of its tail, (0, 2]");
    assert_eq!(first.snapshot().trie_entries_covering(&docs(), Version(0), Version(2)).unwrap().len(), 1);
    assert!(first.snapshot().trie_entries_covering(&docs(), Version(2), Version(9)).unwrap().is_empty(), "the file ends at the feed's start");
    assert!(first.snapshot().trie_entries_covering(&docs(), Version(1), Version(1)).unwrap().is_empty());
    let later = (*trie).clone().with_first(Version(2));
    assert!(!later.covers(Version(0), Version(1)));
    assert!(later.covers(Version(0), Version(2)));
}

/// A successor that reads every file's metadata under its data object's name, so a test sees which descriptor a
/// view holds.
#[derive(Debug)]
struct Followed;

#[async_trait::async_trait]
impl rtdb_catalog::Successors for Followed {
    async fn follow(&self, file: &Arc<publication::File>) -> Result<rtdb_catalog::FollowedFile> {
        let mut followed = file.as_ref().clone();
        followed.metadata.as_mut().expect("a metadata object").name = followed.data.as_ref().and_then(|data| data.name.clone());
        Ok(rtdb_catalog::FollowedFile::unpatched(&Arc::new(followed)))
    }
}

/// Whether `head`'s view names a file of `docs` as published, past its successor.
fn reads_unfollowed(head: &HeadState) -> bool {
    head.snapshot().trie_entries(&docs()).unwrap().iter().any(|trie| trie.metadata_file.name != trie.data.name)
}

#[test]
fn captured_source_masks_use_the_common_prefix_and_rebind_at_reflection() {
    use rtdb_fold_core::erasure::{EraseMark, ErasedSubjects, LineageErasures, Slot};
    use rtdb_storage_encoding::id::Iid;

    let store = rtdb_unit_store::memory::writer();
    let (root, parent, child) = ([1; 16], [2; 16], [3; 16]);
    let table = docs();
    let (whole, exact) = (Iid([10; 16]), Iid([11; 16]));
    let time = Timestamp(50);
    let mark = |version| EraseMark { time, version, ordinal: 1 };
    let mut ledger = LineageErasures::default();
    ledger.record_boundaries(root, &ErasedSubjects {
        t_e: time, version: 9,
        tables: BTreeMap::from([(table.clone(), BTreeMap::from([(whole, 0)]))]),
        versions: BTreeMap::from([(table.clone(), BTreeMap::from([(exact, [mark(4), mark(5)].into())]))]),
    });
    let mut masks = LineageErasures::default();
    masks.extend_inherited(&ledger);
    let parent_head = DbHead::genesis(parent).with_ancestors(root, 4, &DbHead::genesis(root));
    let child_head = DbHead::genesis(child).with_ancestors(parent, 5, &parent_head);
    let head = empty(&store).with_meta(Arc::new(child_head)).with_lineage_erasures(Arc::new(masks));
    let slot = |head: &HeadState, iid, version| head.snapshot().lineage_erasures().slot(&table, iid, time, version, 1);
    assert_eq!(slot(&head, exact, 4), Some(Slot::Tombstone));
    assert_eq!(slot(&head, exact, 5), None);
    assert_eq!(slot(&head, whole, 7), Some(Slot::Erased));
    let reflected = Arc::new(head.meta.record_lineage_masks(Version(7), &[(root, 9)]));
    let head = head.with_meta(reflected);
    assert_eq!(slot(&head, whole, 6), Some(Slot::Erased));
    assert_eq!(slot(&head, whole, 7), None);
}

#[tokio::test]
async fn binding_a_successor_scope_reopens_even_cached_files_through_that_scope() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let (_, cached) = flushed_head(&store);
    assert!(reads_unfollowed(&cached));

    let scoped = cached.following(Arc::new(Followed));
    assert_eq!(scoped.unresident([&docs()]), [docs()]);
    let resolved = scoped.make_resident(&[docs()]).await.unwrap();
    assert_eq!(resolved.snapshot().trie_entries(&docs()).unwrap().len(), 1);
    assert!(!reads_unfollowed(&resolved));
}

/// An erase as a patch of it is named: its issuer and its position in the issuer's ledger.
const ERASE: ([u8; 16], Version) = ([7; 16], Version(9));

/// A successor whose every file is read through the patch of [`ERASE`].
#[derive(Debug)]
struct Patched;

#[async_trait::async_trait]
impl rtdb_catalog::Successors for Patched {
    async fn follow(&self, file: &Arc<publication::File>) -> Result<rtdb_catalog::FollowedFile> {
        Ok(rtdb_catalog::FollowedFile { file: Arc::clone(file), patched_by: [ERASE].into() })
    }
}

/// The masks of a read admitted once the erases `held` were in their ledgers.
fn masks_of(held: &[([u8; 16], Version)]) -> Arc<rtdb_fold_core::erasure::LineageErasures> {
    let mut masks = rtdb_fold_core::erasure::LineageErasures::default();
    for &(issuer, version) in held {
        masks.record_boundaries(issuer, &rtdb_fold_core::erasure::ErasedSubjects {
            t_e: Timestamp(50), version: version.0, tables: BTreeMap::new(), versions: BTreeMap::new(),
        });
    }
    Arc::new(masks)
}

fn outrun<T>(read: Result<T>) -> bool {
    read.err().is_some_and(|error| error.code == rtdb_fold_core::errors::ERASED_SINCE_BASIS)
}

#[test]
fn a_read_refuses_a_table_of_which_one_file_shows_an_erase_that_its_masks_miss() {
    let earlier = ([7; 16], Version(8));
    for patched in [[true, false], [false, true]] {
        let tries = [(1, 10), (2, 11)].into_iter().zip(patched).map(|((hi, seq), patched)| {
            let trie = CatalogTrie::published(&file(hi, seq).1).unwrap().with_first(Version(hi));
            if patched { trie.with_patched_by([ERASE].into()) } else { trie }
        });
        let tries = rtdb_catalog::TrieCatalog::default().with_live_tries(docs(), tries).unwrap();
        let snapshot = Snapshot::new(Arc::new(tries), Arc::default(), Arc::new(LiveIndex::new(None, TrieConfig::default())),
            rtdb_keys::memory::lineage_keys());
        assert_eq!(snapshot.trie_entries(&docs()).unwrap().len(), 2, "no masks were admitted to the head that a replay folds");

        let older = snapshot.clone().with_lineage_erasures(masks_of(&[earlier]));
        assert!(outrun(older.trie_entries(&docs())));
        assert!(outrun(older.trie_entries_covering(&docs(), Version(0), Version(2))));
        assert!(outrun(older.without_masks().trie_entries(&docs())), "a caller that masks its rows itself reads the same files");
        let none = snapshot.clone().with_lineage_erasures(rtdb_fold_core::erasure::LineageErasures::none());
        assert!(outrun(none.trie_entries(&docs())), "masks that hold nothing were admitted as well");

        let held = snapshot.with_lineage_erasures(masks_of(&[earlier, ERASE]));
        assert_eq!(held.trie_entries(&docs()).unwrap().len(), 2);
        assert_eq!(held.without_masks().trie_entries(&docs()).unwrap().len(), 2);
    }
}

#[tokio::test]
async fn a_resident_head_carries_the_erases_that_its_files_were_followed_through() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let (_, cached) = flushed_head(&store);
    for (masks, refuses) in [(masks_of(&[]), true), (masks_of(&[ERASE]), false)] {
        let head = cached.following(Arc::new(Patched)).with_lineage_erasures(masks).make_resident(&[docs()]).await.unwrap();
        assert_eq!(outrun(head.snapshot().trie_entries(&docs())), refuses);
        assert_eq!(outrun(head.without_masks().snapshot().trie_entries(&docs())), refuses);
    }
}

#[tokio::test]
async fn a_cold_run_is_refused_like_a_hot_file() {
    let space = rtdb_storage_encoding::coord::SpaceId([3; 32]);
    let file = file(2, 10).1;
    let run = rtdb_catalog::ColdRunEntry {
        source: Some(rtdb_catalog::ColdSource {
            descriptor: file.descriptor_body(), source_catalog: space, producer: space, admitted: Version(2), sections_view: None,
        }),
        ..rtdb_catalog::ColdRunEntry::from_catalog_trie(&CatalogTrie::published(&file).unwrap().with_first(Version(1)),
            Timestamp(1), Timestamp(2), Timestamp(1), Timestamp(2), None, Version(0)).unwrap()
    };
    let mut snapshot = Snapshot::new(Arc::default(), Arc::default(), Arc::new(LiveIndex::new(None, TrieConfig::default())),
        rtdb_keys::memory::lineage_keys());
    snapshot.cold_successors = Arc::new(Patched);
    for (masks, refuses) in [(masks_of(&[]), true), (masks_of(&[ERASE]), false)] {
        let snapshot = snapshot.clone().with_lineage_erasures(masks);
        assert_eq!(outrun(crate::persisted::cold_run_trie(&snapshot, &docs(), &run).await), refuses);
    }
}

#[tokio::test]
async fn a_view_after_a_publish_step_never_reads_a_file_past_its_successors() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let memory = MemoryBudget::new(1 << 24);
    let live = put(&LiveIndex::new(None, TrieConfig::default()), &docs(), 1, &memory).seal();
    let empty = empty(&store);
    let catalog = empty.catalog().with_allocations_of(&registry()).unwrap().with_successors(Arc::new(Followed));
    let head = HeadState::from_parts(catalog, Arc::clone(&empty.meta), live, rtdb_keys::memory::lineage_keys()).unwrap();
    let stepped = head.step(Version(3), &flush(docs(), 1, 10)).unwrap();
    assert!(!reads_unfollowed(&stepped), "the step does not put the unfollowed file in the view");
    let restored = HeadState::from_parts((**stepped.catalog()).clone(), Arc::clone(&stepped.meta), LiveIndex::new(None, TrieConfig::default()),
        rtdb_keys::memory::lineage_keys()).unwrap();
    assert!(!reads_unfollowed(&restored), "nor does a head rebuilt from the stepped catalog");
    let resident = stepped.make_resident(&[docs()]).await.unwrap();
    assert_eq!(resident.snapshot().trie_entries(&docs()).unwrap().len(), 1, "a resident head reads the file");
    assert!(!reads_unfollowed(&resident), "through its successor");
    let [trie] = resident.snapshot().trie_entries(&docs()).unwrap()[..] else { panic!("one resident file") };
    let metadata = &trie.metadata_file;
    assert!(metadata.view.is_none());
    assert_eq!(trie.owner_view(), rtdb_format_keys::derived::OwnerView::Patched { metadata_key: metadata.key.to_string() });
}

/// The fold keeps a descriptor without the length of its data, and only the view asks for it. Before, a head that follows
/// successors folded such a record, and the next read of the table was the first to refuse.
#[tokio::test]
async fn a_publication_that_no_read_could_open_is_refused_before_it_is_logged() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let empty = empty(&store);
    let catalog = empty.catalog().with_allocations_of(&registry()).unwrap().with_successors(Arc::new(Followed));
    let head = HeadState::from_parts(catalog, Arc::clone(&empty.meta), LiveIndex::new(None, TrieConfig::default()),
        rtdb_keys::memory::lineage_keys()).unwrap();
    for sized in [true, false] {
        let (output, mut descriptor) = file(1, 10);
        if !sized { descriptor.data.as_mut().unwrap().length = None; }
        let publication = Publication { table_oid: registry().entry(&docs()).unwrap().oid, base: rtdb_storage_encoding::coord::Lsn(0), inputs: vec![],
            tail: Some((Version(0), Version(1))), outputs: vec![output], absorbs_erase: None, horizon: None };
        let event = CatalogEvent::Publish(PublishRecord::fixture(&publication, vec![descriptor]).unwrap());
        let folded = head.step(Version(3), &event).unwrap();
        assert_eq!(folded.make_resident(&[docs()]).await.is_ok(), sized);
        assert_eq!(head.step_opening(Version(3), &event).is_ok(), sized);
    }
}

#[tokio::test]
async fn ordered_catalog_apply_returns_the_replay_noop() {
    use rtdb_catalog::Decision;

    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let (_, both) = flushed_head(&store);
    let before = both.catalog().with_sealed_sketches(store.as_ref()).await.unwrap().top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap();
    let event = flush(docs(), 2, 10);
    let verdict = both.apply_catalog_event(Version(5), &event).await.unwrap();
    assert!(matches!(verdict, CatalogApplyOutcome::Unchanged(CatalogRefusal(crate::catalog::BoundedCatalogDecision::Table(Decision::AlreadyApplied)))));
    assert_eq!(both.catalog().with_sealed_sketches(store.as_ref()).await.unwrap().top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap(), before);
    assert_eq!(both.catalog().at(), Version(4));
    assert_eq!(both.snapshot().trie_entries(&docs()).unwrap().len(), 1);
}

#[tokio::test]
async fn event_residency_preserves_the_cut_and_outlives_cache_eviction() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let (_, both) = flushed_head(&store);
    let delta = both.catalog().with_head_image_with(&both.meta, &crate::BaseHead, &crate::catalog::roots::base_inventory()).unwrap().with_sealed_sketches(store.as_ref()).await.unwrap().write_delta(empty(&store).catalog(), rtdb_storage_encoding::coord::Lsn(4)).unwrap();
    for (key, bytes) in delta.objects().unwrap() { put_unit(&store, &key, bytes).await; }

    let cache = PageCache::funding_reads_from(MemoryBudget::new(1), MemoryBudget::new(1 << 22));
    let install = || HeadState::install(delta.root().unwrap(), &store, Arc::clone(&cache), LiveIndex::new(None, TrieConfig::default()), rtdb_keys::memory::lineage_keys());
    let head = install().await.unwrap();
    let head = head.captured_at(Version(7), Some(None)).unwrap();
    let event = CatalogEvent::Removed { table_oid: head.catalog().table_catalog().entry(&docs()).unwrap().oid, names: Vec::new() };
    let resident = head.make_event_resident(&event).await.unwrap();
    assert_eq!(resident.applied_version(), Version(7));
    assert_eq!(resident.basis_head(), head.basis_head());
    assert!(resident.catalog().is_resident(&docs()));
    let next = resident.step(Version(8), &event).unwrap();
    drop(resident);
    assert!(!next.catalog().is_resident(&docs()));

    let publish = flush(docs(), 2, 10);
    let CatalogEvent::Publish(record) = &publish else { unreachable!() };
    let pin = head.make_event_resident(&publish).await.unwrap().catalog().publication_pages(record);
    assert!(head.catalog().is_resident(&docs()));
    assert!(!head.catalog().is_resident(&other()));
    let current = head.catalog().publication_resident(record, &pin).unwrap();
    let prepared = head.with_catalog(Arc::new(current));
    drop(pin);
    assert!(prepared.catalog().is_resident(&docs()));
    assert!(!prepared.catalog().is_resident(&other()));
    assert!(matches!(prepared.catalog().step(Version(8), &publish),
        Err(CatalogRefusal(crate::catalog::BoundedCatalogDecision::Table(rtdb_catalog::Decision::AlreadyApplied)))));
}

#[tokio::test]
async fn an_installed_table_enters_the_scan_view_once_made_resident() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let (_, both) = flushed_head(&store);
    let bare = both.catalog().with_sealed_sketches(store.as_ref()).await.unwrap().write_delta(empty(&store).catalog(), rtdb_storage_encoding::coord::Lsn(4)).unwrap();
    for (key, bytes) in bare.objects().unwrap() { put_unit(&store, &key, bytes).await; }
    assert!(HeadState::install(bare.root().unwrap(), &store, PageCache::new(MemoryBudget::new(1 << 20)), LiveIndex::new(None, TrieConfig::default()), rtdb_keys::memory::lineage_keys()).await.is_err(),
        "an image without fold metadata cannot be resumed");
    let delta = both.catalog().with_head_image_with(&both.meta, &crate::BaseHead, &crate::catalog::roots::base_inventory()).unwrap().with_sealed_sketches(store.as_ref()).await.unwrap().write_delta(empty(&store).catalog(), rtdb_storage_encoding::coord::Lsn(4)).unwrap();
    for (key, bytes) in delta.objects().unwrap() { put_unit(&store, &key, bytes).await; }

    let cache = PageCache::new(MemoryBudget::new(1 << 20));
    let install = || HeadState::install(delta.root().unwrap(), &store, Arc::clone(&cache), LiveIndex::new(None, TrieConfig::default()), rtdb_keys::memory::lineage_keys());
    let head = install().await.unwrap();
    assert_eq!(head.cut(), both.cut(), "the fold metadata is restored from the root");
    let limits = HeadLimits { tables: 3, ..HeadLimits::default() };
    assert_eq!(head.meta.limits(), HeadLimits::default(), "limits are not part of the image");
    assert_eq!(head.with_limits(limits).unwrap().meta.limits(), limits);
    assert!(head.snapshot().trie_entries(&docs()).unwrap().is_empty(), "an installed table's leaves are not read until a request needs them");
    let resident = head.make_resident(&[docs()]).await.unwrap();
    assert_eq!(resident.snapshot().trie_entries(&docs()).unwrap().len(), 1);
    assert!(resident.snapshot().trie_entries(&other()).unwrap().is_empty());
    let opened_again = install().await.unwrap();
    assert!(opened_again.snapshot().trie_entries(&docs()).unwrap().is_empty(), "a warm table cache does not make the attachment hold the leaves");
}

/// An object name under a producer's allocation, which a published object's store key requires.
fn allocated(seq: u64) -> ObjectName {
    let mut database_id = [0x11; 32];
    database_id[..16].fill(0);
    database_id[22] = 0x41;
    database_id[24] = 0x81;
    ObjectName { space: rtdb_storage_encoding::object::ObjectSpace::from_bytes(database_id), seq }
}

/// The file `flush(docs(), 3, 10)` publishes.
fn flushed_docs() -> ObjectName { allocated(10) }

/// The head with `docs`' rows 1 to 3 flushed, and that head once an erase of row 2 is folded at 5.
fn erased_head(store: &Arc<UnitStore>) -> (HeadState, HeadState) {
    erased_head_with(store, PageCache::new(MemoryBudget::new(1 << 22)))
}

fn erased_head_with(store: &Arc<UnitStore>, cache: Arc<PageCache>) -> (HeadState, HeadState) {
    let memory = MemoryBudget::new(1 << 24);
    let live = [1, 2, 3].iter().fold(LiveIndex::new(None, TrieConfig::default()), |live, id| put(&live, &docs(), *id, &memory)).seal();
    let empty = empty_with(store, cache);
    let registered = empty.catalog().with_allocations_of(&registry()).unwrap();
    let head = HeadState::from_parts(registered, Arc::clone(&empty.meta), live, rtdb_keys::memory::lineage_keys()).unwrap();
    let flushed = head.step(Version(4), &flush(docs(), 3, 10)).unwrap();
    let (taints, _notice) = rtdb_catalog::Taint::erased(Version(5), Timestamp(5), vec![(docs(), event(&docs(), 2).iid, 0)]);
    let erased = flushed.step(Version(5), &taints[0]).unwrap();
    (flushed, erased)
}

/// The `Publish` of a rewrite of `docs`' flushed file that masks the erase at 5, whose one output holds the rows
/// `ids`, with the output's sealed meta file stored under its key; and that key.
async fn masked_rewrite(store: &Arc<UnitStore>, ids: &[i64]) -> (CatalogEvent, rtdb_unit_contract::key::ObjectKey) {
    let events: Vec<_> = ids.iter().map(|id| event(&docs(), *id)).collect();
    let put = StructFields::from([("_id".into(), LogicalType::Scalar(ScalarType::I64))]);
    let page = rtdb_format::batch::copy_event_batch_with_recency(&events, Some(put), None, false).unwrap();
    let mut metadata = rtdb_format::metadata::MetadataBuilder::new(false, true, rtdb_keys::memory::lineage_keys().stats_seed()).sketching();
    metadata.write_leaf(&page).unwrap();
    let bytes = metadata.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap().0.write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let (data, meta) = (allocated(20), allocated(21));
    let key = rtdb_unit_contract::key::ObjectKey::new(rtdb_storage_encoding::object::published_object_key(meta).unwrap()).unwrap();
    let length = bytes.len() as u64;
    let digest = put_unit(store, &key, bytes.into()).await.sha256;
    let output = ObjectRef { name: data, digest: [20; 32] };
    let descriptor = publication::File {
        data: Some(publication::PhysicalObject { sealed: None, name: Some(data.into()), sha256: Some(output.digest.to_vec()), length: Some(64), version: None }),
        metadata: Some(publication::PhysicalObject { sealed: None, name: Some(meta.into()), sha256: Some(digest.to_vec()), length: Some(length), version: None }),
        trie_key: Some(TrieKey::l0(Version(20)).unwrap().to_string()),
        ..Default::default()
    };
    let publication = Publication { table_oid: registry().entry(&docs()).unwrap().oid, base: rtdb_storage_encoding::coord::Lsn(4), inputs: vec![flushed_docs()], tail: None,
        outputs: vec![output], absorbs_erase: Some(Version(5)), horizon: None };
    (CatalogEvent::Publish(PublishRecord::fixture(&publication, vec![descriptor]).unwrap()), key)
}

fn sketches(head: &HeadState) -> BTreeMap<String, Vec<u8>> {
    head.catalog().table_catalog().metadata(&docs()).unwrap().hlls.clone()
}

fn estimate(sketches: &BTreeMap<String, Vec<u8>>, column: &str) -> f64 {
    rtdb_storage_encoding::hll::Hll::from_bytes(sketches[column].clone()).unwrap().estimate().round()
}

#[tokio::test]
async fn a_masked_rewrite_restores_the_distinct_estimate_from_its_outputs_without_the_erased_values() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let (flushed, erased) = erased_head(&store);
    assert_eq!(estimate(&sketches(&flushed), "_id"), 3.0);
    assert!(sketches(&erased).is_empty(), "the erase drops the sketches that may hold row 2");

    let (rewrite, key) = masked_rewrite(&store, &[1, 3]).await;
    assert_eq!(erased.step(Version(6), &rewrite).unwrap_err().code.name, "rtdb.index/head-step",
        "an erase-absorbing publication is folded only once its outputs' sketches are read");
    let rewritten = erased.make_event_resident(&rewrite).await.unwrap().step(Version(6), &rewrite).unwrap();
    let output = rtdb_format::metadata::MetadataFile::read(store.read_object(&key, ObjectRead::Whole).await.unwrap().to_vec().into()).unwrap();
    assert_eq!(Some(sketches(&rewritten)), output.column_sketches().unwrap());
    assert_eq!(estimate(&sketches(&rewritten), "_id"), 2.0);
}

#[tokio::test]
async fn replay_and_the_ordered_apply_fold_the_same_sketches_from_a_masked_rewrite() {
    let media = rtdb_unit_store::memory::MemoryUnits::new();
    let store = Arc::clone(media.writer());
    let (_, erased) = erased_head(&store);
    let (rewrite, key) = masked_rewrite(&store, &[1, 3]).await;
    let replayed = erased.make_event_resident(&rewrite).await.unwrap().step(Version(6), &rewrite).unwrap();
    let CatalogApplyOutcome::Applied(applied) = erased.apply_catalog_event(Version(6), &rewrite).await.unwrap() else {
        panic!("the rewrite absorbs the erase it witnesses");
    };
    assert!(!sketches(&applied).is_empty());
    assert_eq!(sketches(&replayed), sketches(&applied));
    assert_eq!(replayed.catalog().with_sealed_sketches(store.as_ref()).await.unwrap().top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap(),
        applied.catalog().with_sealed_sketches(store.as_ref()).await.unwrap().top_digest(rtdb_storage_encoding::coord::Lsn(0)).unwrap());

    media.retire(&key).await.unwrap();
    replayed.make_event_resident(&rewrite).await
        .expect("a rewrite the catalog already records is not read again, as its outputs may since be collected");
}

#[tokio::test]
async fn a_cache_sized_at_nothing_funds_an_outputs_sketch_read_from_the_writers_budget_and_refuses_cleanly_without_it() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let (rewrite, _) = masked_rewrite(&store, &[1, 3]).await;
    let (_, funded) = erased_head_with(&store, PageCache::funding_reads_from(MemoryBudget::new(0), MemoryBudget::new(1 << 24)));
    let rewritten = funded.make_event_resident(&rewrite).await.unwrap().step(Version(6), &rewrite).unwrap();
    assert_eq!(estimate(&sketches(&rewritten), "_id"), 2.0);

    let (_, unfunded) = erased_head_with(&store, PageCache::new(MemoryBudget::new(0)));
    let refused = unfunded.make_event_resident(&rewrite).await.unwrap_err();
    assert!(refused.is(&rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted)), "a retryable refusal, not a fold without the sketches");
    let refused = unfunded.apply_catalog_event(Version(6), &rewrite).await.unwrap_err();
    assert!(refused.is(&rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted)));
}

#[test]
fn planning_reads_no_sketch_of_a_table_another_lineage_database_erased_from() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let (flushed, _) = erased_head(&store);
    let subjects = rtdb_fold_core::erasure::ErasedSubjects {
        t_e: Timestamp(5), version: 0, tables: BTreeMap::from([(docs(), BTreeMap::from([(event(&docs(), 2).iid, u64::MAX)]))]), versions: BTreeMap::new(),
    };
    let mut ledger = rtdb_fold_core::erasure::LineageErasures::default();
    ledger.add(&subjects);

    let mut own = rtdb_fold_core::erasure::LineageErasures::default();
    own.extend(&ledger);
    assert!(flushed.with_lineage_erasures(Arc::new(own)).snapshot().column_sketches(&docs()).is_some(),
        "the database's own erase drops its sketches through its log");
    let mut inherited = rtdb_fold_core::erasure::LineageErasures::default();
    inherited.extend_inherited(&ledger);
    let descendant = flushed.with_lineage_erasures(Arc::new(inherited));
    assert_eq!(descendant.snapshot().column_sketches(&docs()), None);

    let oid = descendant.catalog().table_catalog().entry(&docs()).unwrap().oid;
    let drop = CatalogEvent::DropSketches(vec![rtdb_format::catalog::entry::DroppedSketches { oid, through: 5 }]);
    let dropped = descendant.step(Version(1_000), &drop).unwrap();
    let meta = dropped.catalog().table_catalog().metadata(&docs()).cloned().unwrap();
    assert_eq!(meta.sketches_dropped, Some(rtdb_catalog::SketchDrop { at: Version(1_000), through: Timestamp(5) }));
    assert_eq!(dropped.snapshot().column_sketches(&docs()).map(BTreeMap::len), Some(0),
        "planning reads the table's sketches again once its log drops them for the erase");
}
