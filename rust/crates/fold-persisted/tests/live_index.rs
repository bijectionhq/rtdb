use rtdb_value::ordered::StructFields;
use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_format::table_keys::TrieKey;
use rtdb_catalog::{CatalogTrie, TableCatalog};
use rtdb_fold_persisted::{PartitionState, PartitionValue};
use rtdb_format::event::StoredOperation;
use rtdb_fold_persisted::live::TransactionBuffer;
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_fold_persisted::live::StagedWrite;
use rtdb_format::trie::TrieConfig;
use {
    rtdb_value::{coord::Version, position::{TransactionKey, TxId}, id::{EntityId, TableRef}, time::Interval, logical::{LogicalType, ScalarType}, timestamp::Timestamp, value::Value},
    rtdb_keys::lineage::LineageKeys,
};

fn table() -> TableRef { TableRef::new("public", "docs") }
fn key(id: i64) -> TransactionKey { TransactionKey { tx_id: TxId(id), system_time: Timestamp(100 + id) } }
fn document(id: i64, value: i64) -> StructFields<Value> { StructFields::from([("_id".into(), Value::I64(id)), ("v".into(), Value::I64(value))]) }
fn rows(snapshot: &Snapshot) -> u32 { snapshot.segments(&table()).iter().map(|segment| segment.row_count()).sum() }

fn stage(state: &PartitionState, budget: &Arc<MemoryBudget>, id: i64) -> StagedWrite {
    let mut tx = TransactionBuffer::new(state.resolving_snapshot(&[]).unwrap(), key(id), Arc::clone(budget)).unwrap();
    tx.put(table(), document(id, id), Interval::ALL).unwrap();
    tx.stage().unwrap()
}


#[test]
fn stored_event_copy_preserves_raw_decimal_and_retains_charge_after_index_release() {
    use rtdb_format::event::StoredEvent;
    use rtdb_fold_persisted::live::IndexBatch;
    use rtdb_value::{decimal_text::DecimalValue, id::Iid};
    let memory = MemoryBudget::new(16 << 20);
    for precision in [i32::MIN, 0, 1, 256, i32::MAX] {
        let value = Value::Decimal(DecimalValue::new(123i128.to_be_bytes().to_vec(), precision, i32::MAX, 128).unwrap());
        let declared = StructFields::from([("v".into(), value.logical_type())]);
        let events = [StoredEvent { admission: None, position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([0; 16]), system_from: Timestamp(10), valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([("v".into(), value)])), recency: None }];
        if precision < 3 { assert!(IndexBatch::from_events(&events, &declared, &memory).is_err()); }
        let copied = IndexBatch::copy_events_with_put_schema(&events, &declared, &memory).unwrap();
        assert_eq!(copied.put_types(), &declared);
        assert_eq!(copied.view().read_event(0).unwrap(), events[0]);
        let held = copied.arrow().clone();
        drop(copied);
        assert!(memory.used_bytes() > 0);
        drop(held);
        assert_eq!(memory.used_bytes(), 0);
        assert!(IndexBatch::copy_events_with_put_schema(&events, &StructFields::new(), &memory).is_err());
        let changed = StructFields::from([("v".into(), LogicalType::Scalar(ScalarType::Decimal { precision: precision.wrapping_add(1), scale: i32::MAX, bit_width: 128 }))]);
        assert!(IndexBatch::copy_events_with_put_schema(&events, &changed, &memory).is_err());
        assert_eq!(memory.used_bytes(), 0);
    }
    let exhausted = MemoryBudget::new(1);
    assert!(IndexBatch::copy_events_with_put_schema(&[], &StructFields::new(), &exhausted).is_err());
    assert_eq!(exhausted.used_bytes(), 0);
}

#[test]
fn uncommitted_rows_are_visible_only_to_transaction_snapshot() {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let budget = MemoryBudget::new(1 << 24);
    let mut tx = TransactionBuffer::new(state.resolving_snapshot(&[]).unwrap(), key(0), Arc::clone(&budget)).unwrap();
    tx.put(table(), document(0, 42), Interval::ALL).unwrap();
    assert_eq!(rows(&state.open_snapshot(None)), 0);
    assert_eq!(rows(&tx.snapshot().unwrap()), 1);
    assert!(!state.open_snapshot(None).contains_table(&table()));
    assert!(tx.snapshot().unwrap().contains_table(&table()));
    assert_eq!(state.value().live().row_count(), 0);
    drop(tx);
    assert_eq!(rows(&state.open_snapshot(None)), 0);
    assert_eq!(budget.used_bytes(), 0);
}

#[test]
fn live_relation_packs_uneven_writes_and_keeps_pinned_table_prefixes() {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let memory = MemoryBudget::new(64 << 20);
    let table = table();
    let markers = TableRef::new("public", "markers");
    let sizes = [1, 3, 5, 8, 2, 6, 7, 4];
    let mut next_row = 0;
    let mut pinned = None;

    for id in 0..64 {
        let mut tx = TransactionBuffer::new(state.resolving_snapshot(&[]).unwrap(), key(id), Arc::clone(&memory)).unwrap();
        let row_count = sizes[id as usize % sizes.len()];
        for row in next_row..next_row + row_count {
            tx.put(table.clone(), document(row, row), Interval::ALL).unwrap();
        }
        tx.put(markers.clone(), document(id, next_row), Interval::ALL).unwrap();
        next_row += row_count;
        state.apply(&tx.stage().unwrap()).unwrap();
        if id == 7 {
            pinned = Some(state.open_snapshot(Some(key(id).tx_id)));
        }
    }

    let pinned = pinned.unwrap();
    let current = state.open_snapshot(Some(key(63).tx_id));
    let prior_docs = pinned.iter_segments(&table).next().unwrap();
    let docs = current.iter_segments(&table).next().unwrap();
    assert_eq!(pinned.tx_basis(), Some(key(7)));
    assert_eq!(current.tx_basis(), Some(key(63)));
    assert_eq!(pinned.segments(&markers)[0].row_count(), 8);
    assert_eq!(current.segments(&markers)[0].row_count(), 64);
    assert_eq!(prior_docs.row_count(), 36);
    assert_eq!(docs.row_count(), 288);
    assert!(docs.batches().count() <= 8);

    for row in 0..docs.row_count() {
        let source = docs.row(row).unwrap();
        let id = i64::from(row);
        assert_eq!(source.header().unwrap().iid, current.iids(&table).of(&EntityId::Integer(id)));
        assert_eq!(source.event().unwrap().operation, StoredOperation::Put(document(id, id)));
        if row < prior_docs.row_count() {
            assert_eq!(prior_docs.row(row).unwrap().event().unwrap(), source.event().unwrap());
        }
    }

    let current_bytes = state.value().live().live_batch_bytes();
    assert!(memory.used_bytes() as u64 > current_bytes);
    drop(pinned);
    assert_eq!(memory.used_bytes() as u64, current_bytes);
    drop((current, state));
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn rejected_event_releases_its_reservation_and_does_not_create_a_table() {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let budget = MemoryBudget::new(4096);
    let mut tx = TransactionBuffer::new(state.resolving_snapshot(&[]).unwrap(), key(0), Arc::clone(&budget)).unwrap();
    assert!(tx.put(table(), document(0, 42), Interval::ALL).is_err());
    assert_eq!(budget.used_bytes(), 0);
    assert!(!tx.snapshot().unwrap().tables().contains(&table()));
}

#[test]
fn events_appended_by_reference_and_by_value_stage_as_one_tables_rows() {
    use rtdb_format::event::StoredEvent;
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let budget = MemoryBudget::new(1 << 24);
    let mut tx = TransactionBuffer::new(state.resolving_snapshot(&[]).unwrap(), key(0), Arc::clone(&budget)).unwrap();
    let iids = tx.iids(&table());
    let event = |id| StoredEvent { admission: None, position: None, origin: None, commit_position: 0, entity_key: None, iid: iids.of(&EntityId::Integer(id)), system_from: key(0).system_time, valid_time: Interval::ALL, operation: StoredOperation::Put(document(id, id)), recency: None };
    tx.append_to(&table(), event(1)).unwrap();
    tx.append(table(), event(2)).unwrap();
    tx.append_to(&table(), event(3)).unwrap();
    let staged = tx.stage().unwrap();
    assert_eq!(staged.tables().keys().collect::<Vec<_>>(), [&table()]);
    assert_eq!(staged.row_count().unwrap(), 3);
}

#[test]
fn staged_predecessors_and_own_writes_are_each_scanned_once() {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let budget = MemoryBudget::new(1 << 24);
    state.apply(&stage(&state, &budget, 0)).unwrap();
    let staged = Arc::new(stage(&state, &budget, 1));
    let base = state.resolving_snapshot(&[Arc::clone(&staged)]).unwrap();
    let mut own = TransactionBuffer::new(base, key(2), Arc::clone(&budget)).unwrap();
    own.put(table(), document(2, 2), Interval::ALL).unwrap();
    assert_eq!(rows(&own.snapshot().unwrap()), 3);
    assert_eq!(rows(&state.open_snapshot(Some(key(0).tx_id))), 1);
    assert_eq!(state.value().live().row_count(), 1);
    state.apply(&staged).unwrap();
    state.apply(&own.stage().unwrap()).unwrap();
    assert_eq!(state.value().live().row_count(), 3);
}

#[test]
fn an_applied_write_installs_once_and_a_rejected_one_leaves_the_partition_unchanged() {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let budget = MemoryBudget::new(1 << 24);
    let first = stage(&state, &budget, 0);
    state.apply(&first).unwrap();
    let held = state.open_snapshot(None);
    let before = state.value();
    let error = state.apply(&first).unwrap_err();
    assert_eq!(error.message.as_deref(), Some("Staged transaction no longer follows this live index"));
    assert!(Arc::ptr_eq(&before, &state.value()));
    state.apply(&stage(&state, &budget, 1)).unwrap();
    assert_eq!(state.value().live().row_count(), 2);
    assert_eq!(rows(&held), 1);
    assert_eq!(rows(&state.open_snapshot(Some(key(1).tx_id))), 2);
}


#[test]
fn writes_to_registered_tables_share_the_table_catalog_and_a_new_table_registers_once() {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let budget = MemoryBudget::new(1 << 24);
    let seeded = Arc::clone(state.value().table_catalog());
    assert!(seeded.entry(&table()).is_none());

    let mut tx = TransactionBuffer::new(state.resolving_snapshot(&[]).unwrap(), key(0), Arc::clone(&budget)).unwrap();
    tx.put(table(), document(0, 0), Interval::ALL).unwrap();
    let pending = tx.snapshot().unwrap();
    assert!(pending.table_catalog().entry(&table()).is_some());
    assert!(!std::ptr::eq(pending.table_catalog(), seeded.as_ref()));
    state.apply(&tx.stage().unwrap()).unwrap();
    let registered = Arc::clone(state.value().table_catalog());
    let entry = registered.entry(&table()).cloned().unwrap();
    assert_eq!(registered.entries().count(), seeded.entries().count() + 1);

    let mut tx = TransactionBuffer::new(state.resolving_snapshot(&[]).unwrap(), key(1), Arc::clone(&budget)).unwrap();
    tx.put(table(), document(1, 1), Interval::ALL).unwrap();
    assert!(std::ptr::eq(tx.snapshot().unwrap().table_catalog(), registered.as_ref()));
    state.apply(&tx.stage().unwrap()).unwrap();
    assert!(Arc::ptr_eq(state.value().table_catalog(), &registered));
    assert_eq!(state.value().table_catalog().entry(&table()), Some(&entry));

    let prepared = state.prepare_write(&stage(&state, &budget, 2)).unwrap();
    assert!(std::ptr::eq(prepared.snapshot().table_catalog(), registered.as_ref()));
    state.install_write(prepared).unwrap();
    assert!(Arc::ptr_eq(state.value().table_catalog(), &registered));
    assert_eq!(rows(&state.open_snapshot(None)), 3);
}

#[test]
fn cached_snapshot_rebuilds_only_when_a_newer_basis_is_demanded() {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let budget = MemoryBudget::new(1 << 24);
    state.apply(&stage(&state, &budget, 0)).unwrap();
    let held = state.open_snapshot(Some(key(0).tx_id));
    state.apply(&stage(&state, &budget, 1)).unwrap();
    let reused = state.open_snapshot(Some(key(0).tx_id));
    assert_eq!(rows(&reused), 1);
    assert!(Arc::ptr_eq(&held.segments(&table())[0], &reused.segments(&table())[0]));
    let fresh = state.open_snapshot(Some(key(1).tx_id));
    assert_eq!(rows(&fresh), 2);
    assert_eq!(fresh.tx_basis(), Some(key(1)));
    assert_eq!(rows(&held), 1);
}


#[test]
fn an_absorbed_flush_cut_hides_live_rows_but_keeps_pinned_snapshots() {
    let catalog = TableCatalog::default().with_seeded_table(table(), ["_id", "v"].map(str::to_owned)).unwrap();
    let state = PartitionState::new(PartitionValue::loaded(
        Default::default(), catalog, None, TrieConfig::default(), rtdb_keys::memory::lineage_keys(),
    ));
    let budget = MemoryBudget::new(1 << 24);
    state.apply(&stage(&state, &budget, 0)).unwrap();
    let held = state.open_snapshot(None);
    let frozen = state.freeze().unwrap();
    use rtdb_catalog::proto::publication;
    use rtdb_value::object::PhysicalObjectName;

    let producer: PhysicalObjectName = "~objects/00000000000040008000000000000001/00".parse().unwrap();
    let object = |sequence| Some(publication::PhysicalObject {
        name: Some(PhysicalObjectName { sequence, ..producer }.history_name().into()),
        length: Some(10),
        ..Default::default()
    });
    let trie = CatalogTrie::published(&publication::File {
        trie_key: Some(TrieKey::l0(Version(0)).unwrap().to_string()),
        data: object(1),
        metadata: object(2),
        ..Default::default()
    }).unwrap();
    state.replace_live_tries(table(), [trie]).unwrap();
    state.absorb(frozen.hi()).unwrap();
    let after = state.open_snapshot(None);
    assert_eq!(rows(&after), 0);
    assert_eq!(rows(&held), 1);
    assert!(after.contains_table(&table()));
    assert!(held.contains_table(&table()));
    assert_eq!(after.trie_entries(&table()).len(), 1);
    assert!(held.trie_entries(&table()).is_empty());
}




#[test]
fn empty_declared_table_is_visible_to_later_staged_transactions() {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let budget = MemoryBudget::new(1 << 24);
    let mut creator = TransactionBuffer::new(state.resolving_snapshot(&[]).unwrap(), key(0), Arc::clone(&budget)).unwrap();
    creator.declare_table(table(), ["v".into()]).unwrap();
    let staged = Arc::new(creator.stage().unwrap());
    let snapshot = state.resolving_snapshot(&[Arc::clone(&staged)]).unwrap();
    assert!(snapshot.tables().contains(&table()));
    assert!(snapshot.contains_table(&table()));
    assert_eq!(snapshot.column_types(&table())["v"], LogicalType::Nothing);
    assert_eq!(rows(&snapshot), 0);
    assert!(!state.open_snapshot(None).tables().contains(&table()));
    assert!(!state.open_snapshot(None).contains_table(&table()));
    state.apply(&staged).unwrap();
    assert!(state.open_snapshot(Some(key(0).tx_id)).tables().contains(&table()));
    assert!(state.open_snapshot(Some(key(0).tx_id)).contains_table(&table()));
}


#[test]
fn put_omitting_a_declared_column_preserves_its_null_field() {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let budget = MemoryBudget::new(1 << 24);
    let mut tx = TransactionBuffer::new(state.resolving_snapshot(&[]).unwrap(), key(0), Arc::clone(&budget)).unwrap();
    tx.declare_table(table(), ["v".into()]).unwrap();
    tx.put(table(), StructFields::from([("_id".into(), Value::I64(1))]), Interval::ALL).unwrap();

    let staged = tx.stage().unwrap();
    state.apply(&staged).unwrap();
    let snapshot = state.open_snapshot(Some(key(0).tx_id));
    assert_eq!(snapshot.column_types(&table())["v"], LogicalType::Null);
    let events = snapshot.segments(&table())[0].ordered_events().unwrap();
    assert_eq!(events[0].source.event().unwrap().operation, StoredOperation::Put(StructFields::from([
        ("_id".into(), Value::I64(1)), ("v".into(), Value::Null),
    ])));
}

#[test]
fn declared_document_types_do_not_make_written_columns_nullable() {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let budget = MemoryBudget::new(1 << 24);
    let mut tx = TransactionBuffer::new(state.resolving_snapshot(&[]).unwrap(), key(0), Arc::clone(&budget)).unwrap();
    tx.put(table(), StructFields::from([("_id".into(), Value::I64(1)), ("error".into(), Value::Null)]), Interval::ALL).unwrap();
    let error = "error".to_owned();
    tx.declare_document_types(&table(), [(&error, &LogicalType::Scalar(ScalarType::Utf8).maybe())]).unwrap();
    state.apply(&tx.stage().unwrap()).unwrap();
    let types = state.open_snapshot(Some(key(0).tx_id)).segments(&table())[0].column_types().clone();
    assert_eq!(types, StructFields::from([("_id".into(), LogicalType::Scalar(ScalarType::I64)), ("error".into(), LogicalType::Scalar(ScalarType::Utf8).maybe())]));
}

#[test]
fn table_membership_includes_seeded_empty_catalogs_and_keeps_its_captured_generation() {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let before = state.open_snapshot(None);
    let txs = TableRef::new("xt", "txs");
    assert!(before.contains_table(&txs));
    assert!(before.segments(&txs).is_empty());
    assert!(!before.contains_table(&TableRef::new("xt", "role_membership")));
    assert!(!before.contains_table(&table()));
    let budget = MemoryBudget::new(1 << 24);
    state.apply(&stage(&state, &budget, 0)).unwrap();
    assert!(!before.contains_table(&table()));
    assert!(state.open_snapshot(Some(key(0).tx_id)).contains_table(&table()));
    assert!(!state.open_snapshot(Some(key(0).tx_id)).contains_table(&TableRef::new("missing", "docs")));
}

#[test]
fn retained_row_keeps_its_memory_budget_charged_after_partition_close() {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let budget = MemoryBudget::new(1 << 24);
    state.apply(&stage(&state, &budget, 0)).unwrap();
    let snapshot = state.open_snapshot(None);
    let row = snapshot.segments(&table())[0].row(0).unwrap();
    drop(snapshot);
    drop(state);
    assert!(budget.used_bytes() > 0);
    assert_eq!(row.event().unwrap().operation, StoredOperation::Put(document(0, 0)));
    drop(row);
    assert_eq!(budget.used_bytes(), 0);
}

#[test]
fn staging_releases_the_segments_the_transactions_reads_built_before_building_the_write() {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let budget = MemoryBudget::new(1 << 26);
    let mut tx = TransactionBuffer::new(state.resolving_snapshot(&[]).unwrap(), key(0), Arc::clone(&budget)).unwrap();
    for id in 0..500 { tx.put(table(), document(id, id), Interval::ALL).unwrap(); }
    drop(tx.snapshot().unwrap());
    let before = budget.peak_bytes();
    let staged = tx.stage().unwrap();
    assert_eq!(budget.peak_bytes(), before, "staging held the cached segments and the write together");
    drop(staged);
}

#[test]
fn a_write_and_a_point_read_through_another_snapshot_agree_on_the_iid() {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let budget = MemoryBudget::new(1 << 24);
    let writing = state.resolving_snapshot(&[]).unwrap();
    state.apply(&stage(&state, &budget, 1)).unwrap();
    let reading = state.open_snapshot(None);
    let id = EntityId::Integer(1);
    let written = writing.iids(&table()).of(&id);
    assert_eq!(reading.iids(&table()).of(&id), written);
    let events = reading.live().point(&table(), written, &budget).unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].iid, written);
    assert_eq!(events[0].operation, StoredOperation::Put(document(1, 1)));
}

#[test]
fn databases_of_two_lineages_store_one_entity_under_two_iids() {
    let budget = MemoryBudget::new(1 << 24);
    let iid = |secret: u8| {
        let state = PartitionState::empty(TrieConfig::default(), LineageKeys::derive(&[secret; 32]).unwrap()).unwrap();
        state.apply(&stage(&state, &budget, 1)).unwrap();
        state.open_snapshot(None).segments(&table())[0].row(0).unwrap().header().unwrap().iid
    };
    assert_ne!(iid(1), iid(2));
    assert_eq!(iid(1), LineageKeys::derive(&[1; 32]).unwrap().table(&table()).of(&EntityId::Integer(1)));
}

#[test]
fn one_id_in_two_tables_of_a_database_has_two_iids() {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let budget = MemoryBudget::new(1 << 24);
    let other = TableRef::new("public", "other");
    let mut tx = TransactionBuffer::new(state.resolving_snapshot(&[]).unwrap(), key(0), Arc::clone(&budget)).unwrap();
    tx.put(table(), document(1, 1), Interval::ALL).unwrap();
    tx.put(other.clone(), document(1, 1), Interval::ALL).unwrap();
    state.apply(&tx.stage().unwrap()).unwrap();
    let snapshot = state.open_snapshot(None);
    let stored = |table: &TableRef| snapshot.segments(table)[0].row(0).unwrap().header().unwrap().iid;
    assert_ne!(stored(&table()), stored(&other));
    assert_eq!(stored(&other), snapshot.iids(&other).of(&EntityId::Integer(1)));
}
