use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, StructArray};
use arrow_schema::{DataType, Field};
use rtdb_budget::memory::MemoryBudget;
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_format::batch::owned_event_batch;
use crate::live::{IndexBatch, TransactionBuffer};
use crate::snapshot::Snapshot;
use rtdb_format::trie::TrieConfig;
use rtdb_storage_encoding::{id::Iid, time::{EventHeader, EventOp, EventPosition}, position::TransactionKey};
use {rtdb_storage_encoding::{id::{EntityId, TableRef}, logical::LogicalType, ordered::StructFields, value::Value}, rtdb_value::{time::Interval, error::Result, timestamp::Timestamp}};

fn test_iid(table: &TableRef, id: &EntityId) -> Iid { rtdb_keys::memory::lineage_keys().table(table).of(id) }

#[test]
fn staged_mixed_row_and_arrow_writes_keep_vector_layout_and_command_order() {
    use rtdb_storage_encoding::logical::ScalarType;

    let memory = MemoryBudget::new(16 << 20);
    let base = crate::PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let key = TransactionKey { tx_id: rtdb_storage_encoding::position::TxId(0), system_time: Timestamp(10) };
    let mut transaction = TransactionBuffer::new(base.value().snapshot(), key, Arc::clone(&memory)).unwrap();
    let table = TableRef::new("public", "vectors");
    let event = |id, value| StoredEvent {
        position: None,
        iid: test_iid(&table, &EntityId::Integer(id)), system_from: key.system_time, valid_time: Interval::ALL,
        origin: None, commit_position: 0, entity_key: None, recency: None,
        operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(id)), ("v".into(), value)])),
    };
    let first = event(1, Value::list(vec![Value::F32(-0.0), Value::Null]));
    let middle = event(2, Value::FixedSizeList(vec![Value::F32(f32::from_bits(0x7fc0_0042)), Value::F64(-0.0), Value::Null].into()));
    let last = event(3, Value::Null);
    let StoredOperation::Put(document) = &middle.operation else { unreachable!() };
    let fields = StructFields::from([("_id".into(), LogicalType::Scalar(ScalarType::I64)), ("v".into(), document["v"].logical_type())]);
    let arrow = owned_event_batch(std::slice::from_ref(&middle), Some(fields), true, &memory).unwrap();

    transaction.append_to(&table, first.clone()).unwrap();
    transaction.append_batch(&table, arrow).unwrap();
    transaction.append_to(&table, last.clone()).unwrap();
    let staged = transaction.stage().unwrap();
    let batch = staged.tables()[&table].batch().unwrap();
    let mut reference = [first, middle, last];
    for (ordinal, event) in reference.iter_mut().enumerate() {
        event.position = Some(EventPosition { transaction: key.tx_id, ordinal: ordinal as u64 });
    }
    let expected = owned_event_batch(&reference, Some(batch.put_types().clone()), true, &memory).unwrap();
    let ipc = |batch: &RecordBatch| rtdb_ipc::write_stream(batch.schema_ref(), std::slice::from_ref(batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    assert_eq!(ipc(batch.arrow()), ipc(expected.as_record_batch()));
}

#[test]
fn a_transaction_contains_the_tables_its_snapshot_contains() {
    let state = crate::PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let (base, pending, absent) = (TableRef::new("public", "base"), TableRef::new("public", "pending"), TableRef::new("public", "absent"));
    let put = |transaction: &mut TransactionBuffer<Snapshot>, table: &TableRef| {
        let document = StructFields::from([("_id".into(), Value::I64(1))]);
        transaction.put(table.clone(), document, Interval::new(Timestamp(10), Timestamp::MAX).unwrap()).unwrap();
    };
    let first = TransactionKey { tx_id: rtdb_storage_encoding::position::TxId(0), system_time: Timestamp(10) };
    let mut transaction = TransactionBuffer::new(state.value().snapshot(), first, MemoryBudget::new(1 << 24)).unwrap();
    put(&mut transaction, &base);
    state.apply(&transaction.stage().unwrap()).unwrap();
    let second = TransactionKey { tx_id: rtdb_storage_encoding::position::TxId(1), system_time: Timestamp(11) };
    let mut transaction = TransactionBuffer::new(state.value().snapshot(), second, MemoryBudget::new(1 << 24)).unwrap();
    put(&mut transaction, &pending);
    let snapshot = transaction.snapshot().unwrap();
    for table in [&base, &pending, &absent] {
        assert_eq!(transaction.contains_table(table), snapshot.contains_table(table), "{table:?}");
    }
    assert!(transaction.contains_table(&base) && transaction.contains_table(&pending) && !transaction.contains_table(&absent));
}

#[test]
fn locating_some_iids_of_a_leaf_keeps_exactly_their_rows_in_leaf_order() {
    let state = crate::PartitionState::empty(TrieConfig::new(4, 32).unwrap(), rtdb_keys::memory::lineage_keys()).unwrap();
    let table = TableRef::new("public", "docs");
    for round in 0..4i64 {
        let key = TransactionKey { tx_id: rtdb_storage_encoding::position::TxId(round), system_time: Timestamp(10 + round) };
        let mut transaction = TransactionBuffer::new(state.value().snapshot(), key, MemoryBudget::new(1 << 24)).unwrap();
        for id in (0..120i64).filter(|id| (id + round) % 3 != 0) {
            let from = Timestamp(100 * round + id % 7);
            let document = StructFields::from([("_id".into(), Value::I64(id)), ("v".into(), Value::I64(round))]);
            transaction.put(table.clone(), document, Interval::new(from, Timestamp::MAX).unwrap()).unwrap();
        }
        state.apply(&transaction.stage().unwrap()).unwrap();
    }
    let snapshot = state.value().snapshot();
    let segment = snapshot.iter_segments(&table).next().unwrap();
    let memory = MemoryBudget::new(1 << 24);
    let (mut leaves, mut pending) = (0, 0);
    segment.trie().try_visit_leaves(|leaf| -> Result<()> {
        leaves += 1;
        assert_eq!(leaf.sorted_rows(segment.as_ref())?.len(), leaf.len());
        let all = segment.located_rows_in(leaf, &memory)?;
        let iids: Vec<Iid> = all.headers.iter().map(|header| header.iid).collect();
        let history = |iid: Iid| -> Result<Vec<((u32, u32), EventHeader)>> {
            let (rows, range) = segment.iid_rows(iid, None)?;
            let rows = rows.expect("a stored IID has a leaf");
            Ok(range.map(|row| (rows.located[row], rows.headers[row])).collect())
        };
        let expected = |iid: Iid| -> Vec<((u32, u32), EventHeader)> {
            all.located.iter().copied().zip(all.headers.iter().copied()).filter(|(_, header)| header.iid == iid).collect()
        };
        for &iid in &iids { assert_eq!(history(iid)?, expected(iid), "located afresh"); }
        segment.located_rows(leaf)?;
        for &iid in &iids { assert_eq!(history(iid)?, expected(iid), "located by the snapshot's cache"); }
        if !leaf.pending().is_empty() && iids.windows(2).any(|pair| pair[0] == pair[1]) { pending += 1; }
        let selections = [
            std::collections::BTreeSet::new(),
            iids.iter().copied().take(1).collect(),
            iids.iter().copied().step_by(3).collect(),
            iids.iter().copied().chain([Iid([0; 16]), Iid([0xff; 16])]).collect(),
        ];
        for selected in selections {
            let some = segment.located_rows_of(leaf, &selected, &memory)?;
            let expected: Vec<_> = all.located.iter().zip(&all.headers).filter(|(_, header)| selected.contains(&header.iid)).collect();
            let got: Vec<_> = some.located.iter().zip(&some.headers).collect();
            assert_eq!(got, expected);
        }
        Ok(())
    }).unwrap();
    assert!(leaves > 1 && pending > 0, "the table must span several leaves, some logging further versions of an entity: {leaves} leaves, {pending} logging");
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn a_transaction_segment_holds_the_tables_writes_so_far_and_is_the_one_the_snapshot_reads() {
    let memory = MemoryBudget::new(32 << 20);
    let state = crate::PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let table = TableRef::new("public", "docs");
    let key = TransactionKey { tx_id: rtdb_storage_encoding::position::TxId(0), system_time: Timestamp(1) };
    let mut transaction = TransactionBuffer::new(state.snapshot(), key, Arc::clone(&memory)).unwrap();
    let put = |transaction: &mut TransactionBuffer<Snapshot>, id: i64| transaction
        .put(table.clone(), StructFields::from([("_id".into(), Value::I64(id))]), Interval::ALL).unwrap();

    let unwritten = transaction.transaction_segment(&table).unwrap();
    assert_eq!((unwritten.table(), unwritten.row_count()), (&table, 0));
    assert!(!transaction.has_pending_table(&table), "reading an unwritten table's segment writes nothing");

    put(&mut transaction, 1);
    put(&mut transaction, 2);
    let segment = transaction.transaction_segment(&table).unwrap();
    assert_eq!(segment.row_count(), 2);
    assert_eq!(segment.row(1).unwrap().event().unwrap().operation, StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(2))])));
    assert!(Arc::ptr_eq(&segment, &transaction.snapshot().unwrap().segments(&table)[0]), "the snapshot reuses the segment read since nothing was written");

    put(&mut transaction, 3);
    assert_eq!(transaction.transaction_segment(&table).unwrap().row_count(), 3);
    assert_eq!(transaction.snapshot().unwrap().segments(&table)[0].row_count(), 3);
}

#[test]
fn an_incremental_snapshot_appends_the_runs_written_since_its_last_read_as_one_chunk() {
    let memory = MemoryBudget::new(32 << 20);
    let state = crate::PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let table = TableRef::new("public", "docs");
    let key = TransactionKey { tx_id: rtdb_storage_encoding::position::TxId(0), system_time: Timestamp(1) };
    let mut transaction = TransactionBuffer::new(state.snapshot(), key, Arc::clone(&memory)).unwrap();
    let event = |id: u8| StoredEvent {
        position: None,
        origin: None,
        commit_position: 0,
        entity_key: None,
        iid: test_iid(&table, &EntityId::Integer(i64::from(id))),
        system_from: key.system_time,
        valid_time: Interval::ALL,
        operation: StoredOperation::Put(StructFields::from([
            ("_id".into(), Value::I64(i64::from(id))),
            ("payload".into(), Value::Binary(vec![id; if id < 3 { 1 } else { 1 << 18 }])),
        ])),
        recency: None,
    };
    let append = |transaction: &mut TransactionBuffer<Snapshot>, ids: std::ops::Range<u8>| {
        let events = ids.map(&event).collect::<Vec<_>>();
        let batch = owned_event_batch(&events, Some(StructFields::from([
            ("_id".into(), Value::I64(0).logical_type()),
            ("payload".into(), Value::Binary(Vec::new()).logical_type()),
        ])), true, &memory).unwrap();
        transaction.append_batch(&table, batch).unwrap();
    };

    append(&mut transaction, 0..2);
    drop(transaction.snapshot().unwrap());
    append(&mut transaction, 2..3);
    let previous = transaction.snapshot().unwrap().segments(&table).remove(0);
    assert_eq!(previous.batches().map(|batch| batch.len()).collect::<Vec<_>>(), [2, 1]);
    append(&mut transaction, 3..4);
    append(&mut transaction, 4..5);

    let denied = memory.reserve(memory.available_bytes()).unwrap();
    assert_eq!(transaction.snapshot().err().unwrap().code.name, "rtdb/memory-budget-exceeded");
    drop(denied);

    let current = transaction.snapshot().unwrap().segments(&table).remove(0);

    assert_eq!(current.batches().map(|batch| batch.len()).collect::<Vec<_>>(), [2, 1, 2]);
    assert_eq!(current.row_count(), 5);
    assert_eq!(previous.row_count(), 3);
    assert_eq!(previous.locate(2).unwrap(), (1, 0));
    for id in 0..5u8 {
        let mut expected = event(id);
        expected.position = Some(EventPosition { transaction: key.tx_id, ordinal: u64::from(id) });
        let row = u32::from(id);
        let at = match row { 0 | 1 => (0, row), 2 => (1, 0), _ => (2, row - 3) };
        assert_eq!(current.locate(row).unwrap(), at);
        assert_eq!(current.header(row).unwrap(), expected.header());
        assert_eq!(current.row(row).unwrap().event().unwrap(), expected);
        if row < previous.row_count() {
            assert_eq!(previous.header(row).unwrap(), current.header(row).unwrap());
            assert_eq!(previous.locate(row).unwrap(), at);
        }
    }
    assert!(!state.open_snapshot(None).contains_table(&table));
    let staged = transaction.stage().unwrap();
    let staged_batch = staged.tables()[&table].batch().unwrap();
    assert_eq!(staged_batch.len(), 5);
    for row in 0..5u32 { assert_eq!(staged_batch.header(row as usize).unwrap(), current.header(row).unwrap()); }
    state.apply(&staged).unwrap();
    assert_eq!(state.open_snapshot(Some(key.tx_id)).segments(&table)[0].row_count(), 5);

    let row = current.row(4).unwrap();
    drop((state, staged, current, previous));
    assert!(memory.used_bytes() > 0);
    assert_eq!(row.event().unwrap().operation, event(4).operation);
    drop(row);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn batches_staged_with_their_written_headers_match_a_fresh_decode_and_the_batch_path() {
    let memory = MemoryBudget::new(16 << 20);
    let system_from = Timestamp(7);
    let events = (0..6i64).map(|id| {
        let operation = match id % 3 {
            0 => StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(id)), ("v".into(), Value::Utf8(format!("v{id}")))])),
            1 => StoredOperation::DELETE,
            _ => StoredOperation::Erase,
        };
        let valid_time = if matches!(operation, StoredOperation::Erase) || id % 2 == 0 { Interval::ALL } else { Interval::new(Timestamp(id), Timestamp(100)).unwrap() };
        StoredEvent {
            position: Some(EventPosition { transaction: rtdb_storage_encoding::position::TxId(3), ordinal: id as u64 }),
            origin: None, commit_position: 0, entity_key: None, iid: test_iid(&TableRef::new("public", "docs"), &EntityId::Integer(id)), system_from,
            valid_time, operation, recency: None,
        }
    }).collect::<Vec<_>>();
    let fresh = |batch: &IndexBatch| IndexBatch::new(batch.arrow().clone(), &memory).unwrap();
    for batch in [
        IndexBatch::copy_events(&events, &StructFields::new(), &memory).unwrap(),
        IndexBatch::from_events(&events, &StructFields::new(), &memory).unwrap(),
    ] {
        let decoded = fresh(batch.as_ref());
        assert_eq!(batch.headers(), decoded.headers());
        assert_eq!(batch.header_charge(), decoded.header_charge());
        assert_eq!(batch.system_times(), decoded.system_times());
        assert_eq!(batch.put_field_types(), decoded.put_field_types());
    }

    let table = TableRef::new("public", "docs");
    let key = TransactionKey { tx_id: rtdb_storage_encoding::position::TxId(0), system_time: system_from };
    let partition = crate::PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let documents = |ids: std::ops::Range<i64>| -> arrow_array::ArrayRef {
        let ids = arrow_array::Int64Array::from_iter_values(ids);
        Arc::new(StructArray::try_new(vec![Field::new("_id", DataType::Int64, false)].into(), vec![Arc::new(ids) as ArrayRef], None).unwrap())
    };
    let headers = |ids: std::ops::Range<i64>| ids.map(|id| EventHeader {
        position: None, commit_position: 0, iid: test_iid(&table, &EntityId::Integer(id)), system_from,
        valid_time: Interval::new(Timestamp(id), Timestamp::MAX).unwrap(), op: EventOp::Put,
    }).collect::<Vec<_>>();
    let mut written = TransactionBuffer::new(partition.value().snapshot(), key, Arc::clone(&memory)).unwrap();
    let mut decoded = TransactionBuffer::new(partition.value().snapshot(), key, Arc::clone(&memory)).unwrap();
    for ids in [0..3, 3..4] {
        written.append_put_documents(&table, documents(ids.clone()), headers(ids.clone()), None).unwrap();
        let batch = rtdb_format::batch::owned_put_batch(documents(ids.clone()), &headers(ids), None, &memory).unwrap();
        decoded.append_batch(&table, batch).unwrap();
    }
    let (written, decoded) = (written.stage().unwrap(), decoded.stage().unwrap());
    let (written, decoded) = (written.tables()[&table].batch().unwrap(), decoded.tables()[&table].batch().unwrap());
    assert_eq!(written.arrow(), decoded.arrow());
    assert_eq!(written.headers(), decoded.headers());
    assert_eq!(written.headers(), fresh(written.as_ref()).headers());
    assert_eq!(written.headers().iter().map(|header| header.position.unwrap().ordinal).collect::<Vec<_>>(), [0, 1, 2, 3]);
}
