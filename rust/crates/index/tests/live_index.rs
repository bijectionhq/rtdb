use rtdb_types::StructFields;
use std::collections::BTreeMap;
use std::sync::Arc;

use rtdb_columnar::MemoryBudget;
use rtdb_format::{block::proto as pb, catalog::BlockCatalog, keys::TrieKey};
use rtdb_index::{BlockPreparation, CatalogTrie, PartitionState, PartitionValue, Snapshot, StagedWrite, StoredOperation, TableCatalog, TransactionBuffer, TrieCatalog};
use rtdb_temporal::HistoryResolver;
use rtdb_trie::{EventMerge, TrieConfig};
use rtdb_types::{BlockIndex, EntityId, Interval, LogicalType, ScalarType, TableRef, TemporalBounds, Timestamp, TransactionKey, TxId, Value};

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
fn sealed_checkpoint_keeps_later_writes_and_exact_table_registry() {
    let memory = MemoryBudget::new(16 << 20);
    let state = PartitionState::empty(TrieConfig::default()).unwrap();
    let table = table();
    let new_table = TableRef::new("public", "next_generation");
    let declaration = ("historic_column".to_owned(), LogicalType::Scalar(ScalarType::I64));

    let mut first = TransactionBuffer::new(state.snapshot(), key(0), Arc::clone(&memory)).unwrap();
    first.declare_table(table.clone(), [declaration.0.clone()]).unwrap();
    first.record_sql_declaration(&table, &[declaration.clone()]).unwrap();
    first.put(table.clone(), document(0, 10), Interval::ALL).unwrap();
    state.apply(&first.stage().unwrap()).unwrap();
    let original = state.snapshot();
    let prepared = state.seal_block().unwrap();
    assert!(state.seal_block().is_err());
    assert!(state.prepare_block().is_err());
    assert_eq!(prepared.block_index(), BlockIndex(0));
    assert_eq!(state.value().live().block_row_count(), 0);
    assert_eq!(state.value().live_batch_bytes(), prepared.value().live_batch_bytes());

    let sealed = state.snapshot();
    assert_eq!(sealed.block_index(), BlockIndex(1));
    assert_eq!(sealed.tx_basis(), Some(key(0)));
    assert_eq!(sealed.relation_event_frontier(&table).unwrap(), 1);
    assert_eq!(sealed.declared_columns(&table)[&declaration.0], declaration.1);
    assert_eq!(sealed.column_types(&table), original.column_types(&table));

    let mut writer = TransactionBuffer::new(state.snapshot(), key(1), Arc::clone(&memory)).unwrap();
    writer.put(table.clone(), document(0, 20), Interval::ALL).unwrap();
    writer.put(new_table.clone(), document(0, 30), Interval::ALL).unwrap();
    state.apply(&writer.stage().unwrap()).unwrap();
    let before_adoption = state.open_snapshot(Some(key(1).tx_id));
    let entry = before_adoption.table_entry(&new_table).unwrap().clone();
    assert!(state.value().live_batch_bytes() > state.value().live().live_batch_bytes());
    assert_eq!(before_adoption.relation_event_frontier(&table).unwrap(), 2);
    assert_eq!(before_adoption.iter_segments(&table).map(|segment| segment.block_index()).collect::<Vec<_>>(),
        [BlockIndex(1), BlockIndex(0)]);
    assert_eq!(before_adoption.relation_event_frontier(&new_table).unwrap(), 1);

    let durable = block(&prepared);
    let tries = BTreeMap::from([(table.clone(), vec![CatalogTrie::notification(TrieKey::l0(BlockIndex(0)).unwrap(), 128, None).unwrap()])]);
    let tables = prepared.table_blocks(&tries, key(0).system_time).unwrap();
    assert!(!tables.contains_key(&new_table));
    assert!(state.adopt_block(prepared.clone(), durable.clone(), &tables, &tries, key(0).system_time).is_err());
    assert!(state.adopt_sealed_block(prepared.clone(), durable.clone(), &tables, &BTreeMap::new(), key(0).system_time).is_err());
    state.adopt_sealed_block(prepared.clone(), durable.clone(), &tables, &tries, key(0).system_time).unwrap();
    assert!(state.adopt_sealed_block(prepared, durable, &tables, &tries, key(0).system_time).is_err());

    let adopted = state.snapshot();
    assert_eq!(adopted.block_index(), BlockIndex(1));
    assert_eq!(adopted.tx_basis(), Some(key(1)));
    assert_eq!(adopted.table_entry(&new_table), Some(&entry));
    assert_eq!(adopted.declared_columns(&table)[&declaration.0], declaration.1);
    assert_eq!(adopted.relation_event_frontier(&table).unwrap(), 2);
    assert_eq!(adopted.relation_event_frontier(&new_table).unwrap(), 1);
    assert_eq!(adopted.iter_segments(&table).map(|segment| segment.block_index()).collect::<Vec<_>>(), [BlockIndex(1)]);
    assert_eq!(state.value().live().block_row_count(), 2);
    assert_eq!(state.value().live_batch_bytes(), state.value().live().live_batch_bytes());
    let original_row = original.iter_segments(&table).next().unwrap().row(0).unwrap().event().unwrap();
    let mut expected = document(0, 10);
    expected.insert(declaration.0, Value::Null);
    assert_eq!(original_row.operation, StoredOperation::Put(expected));
    assert_eq!(before_adoption.iter_segments(&table).nth(1).unwrap().row(0).unwrap().event().unwrap(), original_row);
}

#[test]
fn stored_event_copy_preserves_raw_decimal_and_retains_charge_after_index_release() {
    use rtdb_index::{IndexBatch, StoredEvent};
    use rtdb_types::{DecimalValue, Iid};
    let memory = MemoryBudget::new(16 << 20);
    for precision in [i32::MIN, 0, 1, 256, i32::MAX] {
        let value = Value::Decimal(DecimalValue::new(123i128.to_be_bytes().to_vec(), precision, i32::MAX, 128).unwrap());
        let declared = StructFields::from([("v".into(), value.logical_type())]);
        let events = [StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([0; 16]), system_from: Timestamp(10), valid_time: Interval::ALL,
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

fn block(prepared: &BlockPreparation) -> BlockCatalog {
    let catalog = prepared.table_catalog().unwrap();
    let basis = prepared.value().live().latest_completed_tx();
    BlockCatalog::from_proto(pb::Block {
        latest_processed_msg_id: Some(basis.map_or(-1, |basis| basis.tx_id.0)),
        boundary_replica_msg_id: Some(-1), term_id: Some(0),
        block_index: Some(prepared.block_index().0),
        latest_completed_tx: basis.map(|basis| pb::TxKey { tx_id: Some(basis.tx_id.0), system_time: Some(basis.system_time.0) }),
        tables: catalog.entries().map(|entry| entry.to_proto()).collect(),
        ..pb::Block::default()
    }).unwrap()
}

#[test]
fn uncommitted_rows_are_visible_only_to_transaction_snapshot() {
    let state = PartitionState::empty(TrieConfig::default()).unwrap();
    let budget = MemoryBudget::new(1 << 24);
    let mut tx = TransactionBuffer::new(state.resolving_snapshot(&[]).unwrap(), key(0), Arc::clone(&budget)).unwrap();
    tx.put(table(), document(0, 42), Interval::ALL).unwrap();
    assert_eq!(rows(&state.open_snapshot(None)), 0);
    assert_eq!(rows(&tx.snapshot().unwrap()), 1);
    assert!(!state.open_snapshot(None).contains_table(&table()));
    assert!(tx.snapshot().unwrap().contains_table(&table()));
    assert_eq!(state.value().live().block_row_count(), 0);
    drop(tx);
    assert_eq!(rows(&state.open_snapshot(None)), 0);
    assert_eq!(budget.used_bytes(), 0);
}

#[test]
fn live_relation_packs_uneven_writes_and_keeps_pinned_table_prefixes() {
    let state = PartitionState::empty(TrieConfig::default()).unwrap();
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
        assert_eq!(source.header().unwrap().iid, EntityId::Integer(id).iid());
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
    let state = PartitionState::empty(TrieConfig::default()).unwrap();
    let budget = MemoryBudget::new(4096);
    let mut tx = TransactionBuffer::new(state.resolving_snapshot(&[]).unwrap(), key(0), Arc::clone(&budget)).unwrap();
    assert!(tx.put(table(), document(0, 42), Interval::ALL).is_err());
    assert_eq!(budget.used_bytes(), 0);
    assert!(!tx.snapshot().unwrap().tables().contains(&table()));
}

#[test]
fn events_appended_by_reference_and_by_value_stage_as_one_tables_rows() {
    use rtdb_index::StoredEvent;
    let state = PartitionState::empty(TrieConfig::default()).unwrap();
    let budget = MemoryBudget::new(1 << 24);
    let mut tx = TransactionBuffer::new(state.resolving_snapshot(&[]).unwrap(), key(0), Arc::clone(&budget)).unwrap();
    let event = |id| StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid: EntityId::Integer(id).iid(), system_from: key(0).system_time, valid_time: Interval::ALL, operation: StoredOperation::Put(document(id, id)), recency: None };
    tx.append_to(&table(), event(1)).unwrap();
    tx.append(table(), event(2)).unwrap();
    tx.append_to(&table(), event(3)).unwrap();
    let staged = tx.stage().unwrap();
    assert_eq!(staged.tables().keys().collect::<Vec<_>>(), [&table()]);
    assert_eq!(staged.row_count().unwrap(), 3);
}

#[test]
fn staged_predecessors_and_own_writes_are_each_scanned_once() {
    let state = PartitionState::empty(TrieConfig::default()).unwrap();
    let budget = MemoryBudget::new(1 << 24);
    state.apply(&stage(&state, &budget, 0)).unwrap();
    let staged = Arc::new(stage(&state, &budget, 1));
    let base = state.resolving_snapshot(&[Arc::clone(&staged)]).unwrap();
    let mut own = TransactionBuffer::new(base, key(2), Arc::clone(&budget)).unwrap();
    own.put(table(), document(2, 2), Interval::ALL).unwrap();
    assert_eq!(rows(&own.snapshot().unwrap()), 3);
    assert_eq!(rows(&state.open_snapshot(Some(key(0).tx_id))), 1);
    assert_eq!(state.value().live().block_row_count(), 1);
    state.apply(&staged).unwrap();
    state.apply(&own.stage().unwrap()).unwrap();
    assert_eq!(state.value().live().block_row_count(), 3);
}

#[test]
fn an_applied_write_installs_once_and_a_rejected_one_leaves_the_partition_unchanged() {
    let state = PartitionState::empty(TrieConfig::default()).unwrap();
    let budget = MemoryBudget::new(1 << 24);
    let first = stage(&state, &budget, 0);
    state.apply(&first).unwrap();
    let held = state.open_snapshot(None);
    let before = state.value();
    let error = state.apply(&first).unwrap_err();
    assert_eq!(error.message.as_deref(), Some("Staged transaction no longer follows this live index"));
    assert!(Arc::ptr_eq(&before, &state.value()));
    state.apply(&stage(&state, &budget, 1)).unwrap();
    assert_eq!(state.value().live().block_row_count(), 2);
    assert_eq!(rows(&held), 1);
    assert_eq!(rows(&state.open_snapshot(Some(key(1).tx_id))), 2);
}

#[test]
fn an_empty_apply_shares_the_table_inventory_while_advancing_the_basis() {
    let state = PartitionState::empty(TrieConfig::default()).unwrap();
    let budget = MemoryBudget::new(1 << 24);
    state.apply(&stage(&state, &budget, 0)).unwrap();
    let previous = state.value();
    let empty = StagedWrite::new(key(1), Some(key(0)), previous.live().block_index(), BTreeMap::new()).unwrap();
    state.apply(&empty).unwrap();
    let next = state.value();
    assert!(previous.live().tables().ptr_eq(next.live().tables()));
    assert_eq!(previous.live().latest_completed_tx(), Some(key(0)));
    assert_eq!(next.live().latest_completed_tx(), Some(key(1)));
    assert_eq!(next.live().block_row_count(), 1);
}

#[test]
fn writes_to_registered_tables_share_the_table_catalog_and_a_new_table_registers_once() {
    let state = PartitionState::empty(TrieConfig::default()).unwrap();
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
    state.install_write(prepared, None).unwrap();
    assert!(Arc::ptr_eq(state.value().table_catalog(), &registered));
    assert_eq!(rows(&state.open_snapshot(None)), 3);
}

#[test]
fn cached_snapshot_rebuilds_only_when_a_newer_basis_is_demanded() {
    let state = PartitionState::empty(TrieConfig::default()).unwrap();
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
fn cached_snapshot_minimum_is_the_transaction_position_even_when_system_times_tie() {
    let state = PartitionState::empty(TrieConfig::default()).unwrap();
    let first = key(0);
    let second = TransactionKey { system_time: first.system_time, ..key(1) };
    state.apply(&StagedWrite::new(first, None, state.snapshot().block_index(), Default::default()).unwrap()).unwrap();
    let held = state.open_snapshot(Some(first.tx_id));
    state.apply(&StagedWrite::new(second, Some(first), held.block_index(), Default::default()).unwrap()).unwrap();
    assert_eq!(state.open_snapshot(Some(second.tx_id)).tx_basis(), Some(second));
    assert_eq!(held.tx_basis(), Some(first));
}

#[test]
fn published_l0_hides_live_rows_but_keeps_types_and_pinned_catalogs() {
    let state = PartitionState::empty(TrieConfig::default()).unwrap();
    let budget = MemoryBudget::new(1 << 24);
    state.apply(&stage(&state, &budget, 0)).unwrap();
    let held = state.open_snapshot(None);
    let additions = BTreeMap::from([(table(), vec![CatalogTrie::notification(TrieKey::l0(BlockIndex(0)).unwrap(), 10, None).unwrap()])]);
    state.add_tries(&additions, Timestamp(101)).unwrap();
    let after = state.open_snapshot(None);
    assert_eq!(rows(&after), 0);
    assert_eq!(rows(&held), 1);
    assert!(after.contains_table(&table()));
    assert!(held.contains_table(&table()));
    assert_eq!(after.column_types(&table())["v"], LogicalType::Scalar(ScalarType::I64));
    assert_eq!(after.trie_entries(&table()).len(), 1);
    assert!(held.trie_entries(&table()).is_empty());
}

#[test]
fn block_adoption_publishes_catalogs_and_rollover_together() {
    let state = Arc::new(PartitionState::empty(TrieConfig::default()).unwrap());
    let budget = MemoryBudget::new(1 << 24);
    state.apply(&stage(&state, &budget, 0)).unwrap();
    let held = state.open_snapshot(None);
    let prepared = state.prepare_block().unwrap();
    let durable = block(&prepared);
    let tries = BTreeMap::from([(table(), vec![CatalogTrie::notification(TrieKey::l0(BlockIndex(0)).unwrap(), 10, None).unwrap()])]);
    let observer = Arc::clone(&state);
    let reader = std::thread::spawn(move || {
        for _ in 0..128 {
            let value = observer.value();
            if value.trie_catalog().l0_max_block_index(&table()) == BlockIndex(0) {
                assert_eq!(value.table_catalog().block_index(), Some(BlockIndex(0)));
                assert_eq!(value.live().block_index(), BlockIndex(1));
                assert!(value.live().tables().is_empty());
            }
        }
    });
    let table_blocks = prepared.table_blocks(&tries, Timestamp(101)).unwrap();
    state.adopt_block(prepared, durable, &table_blocks, &tries, Timestamp(101)).unwrap();
    reader.join().unwrap();
    assert_eq!(rows(&held), 1);
    assert_eq!(rows(&state.open_snapshot(None)), 0);
    assert!(state.open_snapshot(None).contains_table(&table()));
    assert_eq!(state.value().table_catalog().metadata(&table()).unwrap().row_count, 1);
    assert_eq!(state.value().live().block_row_count(), 0);
}

#[test]
fn retained_snapshots_resolve_their_trie_rows_after_discard_and_rollover() {
    let state = PartitionState::empty(TrieConfig::default()).unwrap();
    let budget = MemoryBudget::new(1 << 24);
    let table = table();
    state.apply(&stage(&state, &budget, 0)).unwrap();
    let pinned = state.open_snapshot(Some(key(0).tx_id));

    let mut tx = TransactionBuffer::new(
        state.resolving_snapshot(&[]).unwrap(), key(1), Arc::clone(&budget),
    ).unwrap();
    tx.put(table.clone(), document(42, 42), Interval::ALL).unwrap();
    let discarded = tx.snapshot().unwrap();
    drop(tx);
    assert_eq!(rows(&state.open_snapshot(None)), 1);

    let prepared = state.prepare_block().unwrap();
    let durable = block(&prepared);
    let catalog_trie = CatalogTrie::notification(TrieKey::l0(BlockIndex(0)).unwrap(), 10, None).unwrap();
    let tries = BTreeMap::from([(table.clone(), vec![catalog_trie])]);
    let table_blocks = prepared.table_blocks(&tries, Timestamp(101)).unwrap();
    state.adopt_block(prepared, durable, &table_blocks, &tries, Timestamp(101)).unwrap();
    state.apply(&stage(&state, &budget, 1)).unwrap();
    let next = state.open_snapshot(Some(key(1).tx_id));
    drop(state);

    for (snapshot, expected) in [(pinned, vec![0]), (discarded, vec![42, 0]), (next, vec![1])] {
        let segments = snapshot.segments(&table);
        assert_eq!(segments.len(), expected.len());
        for (segment, id) in segments.iter().zip(expected) {
            assert_eq!(segment.trie().sorted_rows(segment.as_ref()).unwrap(), [0]);
            let location = segment.locate(0).unwrap();
            let header = segment.header_at(location).unwrap();
            assert_eq!(header.iid, EntityId::Integer(id).iid());
            assert_eq!(segment.row(0).unwrap().header().unwrap(), header);
        }
    }
}

#[test]
fn failed_adoption_and_stale_apply_leave_one_unchanged_value() {
    let state = PartitionState::empty(TrieConfig::default()).unwrap();
    let budget = MemoryBudget::new(1 << 24);
    let first = stage(&state, &budget, 0);
    state.apply(&first).unwrap();
    let prepared = state.prepare_block().unwrap();
    let durable = block(&prepared);
    state.apply(&stage(&state, &budget, 1)).unwrap();
    let before = state.value();
    assert!(state.apply(&first).is_err());
    let table_blocks = prepared.table_blocks(&BTreeMap::new(), Timestamp(102)).unwrap();
    assert!(state.adopt_block(prepared, durable, &table_blocks, &BTreeMap::new(), Timestamp(102)).is_err());
    assert!(Arc::ptr_eq(&before, &state.value()));
    assert_eq!(state.value().live().block_row_count(), 2);
}

#[test]
fn empty_declared_table_is_visible_to_later_staged_transactions() {
    let state = PartitionState::empty(TrieConfig::default()).unwrap();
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
fn schema_only_apply_and_checkpoint_keep_the_declaration_without_retaining_row_batches() {
    let config = TrieConfig::new(2, 4).unwrap();
    let state = PartitionState::empty(config).unwrap();
    let memory = MemoryBudget::new(1 << 24);
    let table = table();
    let field = (String::from("v"), LogicalType::Scalar(ScalarType::I64));
    let declarations = StructFields::from([field.clone()]);
    let mut creator = TransactionBuffer::new(state.snapshot(), key(0), Arc::clone(&memory)).unwrap();
    creator.declare_table(table.clone(), [field.0.clone()]).unwrap();
    creator.record_sql_declaration(&table, &[field]).unwrap();
    let staged = creator.stage().unwrap();
    assert!(staged.tables()[&table].batch().unwrap().is_empty());
    state.apply(&staged).unwrap();
    drop(staged);

    let declared = state.snapshot();
    let segment = &declared.segments(&table)[0];
    assert_eq!(segment.declared_columns(), &declarations);
    assert!(segment.batches().next().is_none());
    assert_eq!(state.value().live().live_batch_bytes(), 0);
    assert_eq!(memory.used_bytes(), 0);

    let prepared = state.prepare_block().unwrap();
    let durable = block(&prepared);
    let tries = BTreeMap::new();
    let as_of = key(0).system_time;
    let blocks = prepared.table_blocks(&tries, as_of).unwrap();
    let restored = PartitionState::new(PartitionValue::loaded(
        TrieCatalog::load(&blocks, TrieCatalog::default().file_size_target(), as_of).unwrap(),
        TableCatalog::load(Some(durable.clone()), &blocks).unwrap(),
        config,
    ).unwrap());
    state.adopt_block(prepared, durable, &blocks, &tries, as_of).unwrap();

    let mut writer = TransactionBuffer::new(state.snapshot(), key(1), Arc::clone(&memory)).unwrap();
    writer.put(table.clone(), document(1, 1), Interval::ALL).unwrap();
    writer.erase(table.clone(), &EntityId::Integer(1)).unwrap();
    let replayed = writer.stage().unwrap();
    for partition in [&state, &restored] {
        assert_eq!(partition.value().table_catalog().metadata(&table).unwrap().declared_columns, declarations);
        partition.apply(&replayed).unwrap();
        let snapshot = partition.snapshot();
        let segment = &snapshot.segments(&table)[0];
        assert_eq!(segment.locate(0).unwrap(), (0, 0));
        let events = segment.ordered_events().unwrap();
        assert_eq!(events[0].source.event().unwrap().operation, StoredOperation::Erase);
        assert_eq!(events[1].source.event().unwrap().operation, StoredOperation::Put(document(1, 1)));
    }
    assert!(segment.batches().next().is_none());
}

#[test]
fn put_omitting_a_declared_column_preserves_its_null_field() {
    let state = PartitionState::empty(TrieConfig::default()).unwrap();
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
    let state = PartitionState::empty(TrieConfig::default()).unwrap();
    let budget = MemoryBudget::new(1 << 24);
    let mut tx = TransactionBuffer::new(state.resolving_snapshot(&[]).unwrap(), key(0), Arc::clone(&budget)).unwrap();
    tx.put(table(), StructFields::from([("_id".into(), Value::I64(1)), ("error".into(), Value::Null)]), Interval::ALL).unwrap();
    let error = "error".to_owned();
    tx.declare_document_types(&table(), [(&error, &LogicalType::Scalar(ScalarType::Transit).maybe())]).unwrap();
    state.apply(&tx.stage().unwrap()).unwrap();
    let types = state.open_snapshot(Some(key(0).tx_id)).segments(&table())[0].column_types().clone();
    assert_eq!(types, StructFields::from([("_id".into(), LogicalType::Scalar(ScalarType::I64)), ("error".into(), LogicalType::Scalar(ScalarType::Transit).maybe())]));
}

#[test]
fn table_membership_includes_seeded_empty_catalogs_and_keeps_its_captured_generation() {
    let state = PartitionState::empty(TrieConfig::default()).unwrap();
    let before = state.open_snapshot(None);
    for name in [TableRef::new("xt", "txs"), TableRef::new("xt", "role_membership")] {
        assert!(before.contains_table(&name));
        assert!(before.segments(&name).is_empty());
    }
    assert!(!before.contains_table(&table()));
    let budget = MemoryBudget::new(1 << 24);
    state.apply(&stage(&state, &budget, 0)).unwrap();
    assert!(!before.contains_table(&table()));
    assert!(state.open_snapshot(Some(key(0).tx_id)).contains_table(&table()));
    assert!(!state.open_snapshot(Some(key(0).tx_id)).contains_table(&TableRef::new("missing", "docs")));
}

#[test]
fn put_delete_erase_and_reinsert_preserve_same_transaction_order() {
    let state = PartitionState::empty(TrieConfig::default()).unwrap();
    let budget = MemoryBudget::new(1 << 24);
    let mut tx = TransactionBuffer::new(state.resolving_snapshot(&[]).unwrap(), key(0), budget).unwrap();
    tx.put(table(), document(1, 10), Interval::ALL).unwrap();
    tx.delete(table(), &EntityId::Integer(1), Interval::ALL).unwrap();
    tx.put(table(), document(1, 20), Interval::ALL).unwrap();
    tx.erase(table(), &EntityId::Integer(1)).unwrap();
    tx.put(table(), document(1, 30), Interval::ALL).unwrap();
    let snapshot = tx.snapshot().unwrap();
    let streams: Vec<_> = snapshot.segments(&table()).iter().map(|segment| segment.ordered_events().unwrap()).collect();
    let merge = EventMerge::new(streams.iter().map(Vec::as_slice).collect()).unwrap();
    let mut resolver = HistoryResolver::new(TemporalBounds::default(), false);
    let mut documents = Vec::new();
    for event in merge {
        for row in resolver.resolve(&event.header, event.source.clone()).unwrap() {
            if let StoredOperation::Put(document) = row.source.event().unwrap().operation { documents.push(document); }
        }
    }
    assert_eq!(documents, vec![document(1, 30)]);
}

#[test]
fn retained_row_keeps_its_memory_budget_charged_after_partition_close() {
    let state = PartitionState::empty(TrieConfig::default()).unwrap();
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
    let state = PartitionState::empty(TrieConfig::default()).unwrap();
    let budget = MemoryBudget::new(1 << 26);
    let mut tx = TransactionBuffer::new(state.resolving_snapshot(&[]).unwrap(), key(0), Arc::clone(&budget)).unwrap();
    for id in 0..500 { tx.put(table(), document(id, id), Interval::ALL).unwrap(); }
    drop(tx.snapshot().unwrap());
    let before = budget.peak_bytes();
    let staged = tx.stage().unwrap();
    assert_eq!(budget.peak_bytes(), before, "staging held the cached segments and the write together");
    drop(staged);
}
