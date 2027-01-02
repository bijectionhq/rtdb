use super::*;
use arrow_array::Array;

mod differential;

#[derive(Clone)]
struct TestBase {
    lineage: rtdb_keys::lineage::LineageKeys,
    basis: Option<TransactionKey>,
    segments: BTreeMap<TableRef, Arc<LiveTable>>,
}

impl TestBase {
    fn empty() -> Self {
        Self { lineage: rtdb_keys::memory::lineage_keys(), basis: None, segments: BTreeMap::new() }
    }
}

impl TransactionBase for TestBase {
    fn tx_basis(&self) -> Option<TransactionKey> { self.basis }
    fn lineage_keys(&self) -> &rtdb_keys::lineage::LineageKeys { &self.lineage }
    fn contains_table(&self, table: &TableRef) -> bool { self.segments.contains_key(table) }

    fn with_transaction_segments(
        &self, key: TransactionKey, segments: &BTreeMap<TableRef, Arc<LiveTable>>,
    ) -> Result<Self> {
        let mut next = self.clone();
        next.basis = Some(key);
        next.segments.extend(segments.clone());
        Ok(next)
    }
    fn placement(&self, _: &TableRef) -> PlacementClass { PlacementClass::Home }
    fn with_transaction_placements(&self, _: &BTreeMap<TableRef, PlacementClass>) -> Result<Self> { Ok(self.clone()) }
    fn find_index_declaration(&self, _: &str) -> Option<rtdb_schema_vocab::index_declaration::IndexDeclaration> { None }
    fn with_transaction_index_changes(
        &self, _: &[((TableRef, String), Option<rtdb_schema_vocab::index_declaration::IndexDeclaration>)],
    ) -> Result<Self> { Ok(self.clone()) }
}

fn test_iid(table: &TableRef, id: &EntityId) -> Iid { rtdb_keys::memory::lineage_keys().table(table).of(id) }

#[test]
fn point_reads_cross_batch_boundaries_and_keep_every_version_in_leaf_order() {
    let budget = MemoryBudget::new(1 << 24);
    let mut table = LiveTable::new(TableRef::new("public", "docs"), TrieConfig::default());
    let mut expected = BTreeMap::<Iid, Vec<(u32, u32)>>::new();
    for (index, count) in [5, 1, 1, 17, 7, 11, 19, 3, 1, 9, 8, 1].into_iter().enumerate() {
        let time = Timestamp(index as i64);
        let events: Vec<_> = (0..count).map(|offset| {
            let id = (table.row_count() + offset) % 23;
            let iid = test_iid(table.table(), &EntityId::Integer(i64::from(id)));
            expected.entry(iid).or_default().push((index as u32, offset));
            StoredEvent {
                position: None, origin: None, commit_position: 0, entity_key: None, iid,
                system_from: time, valid_time: Interval::ALL, recency: None,
                operation: StoredOperation::Put(StructFields::from([("_id".to_owned(), Value::I64(i64::from(id)))])),
            }
        }).collect();
        let batch = IndexBatch::copy_events(&events, &StructFields::new(), &budget).unwrap();
        table = table.append(&TableWrite::new(StructFields::new(), Some(batch)), time).unwrap();
    }
    for (iid, versions) in &mut expected {
        versions.reverse();
        let (rows, span) = table.iid_rows(*iid, None).unwrap();
        assert_eq!(&rows.unwrap().locations()[span], versions.as_slice());
    }
    let absent = test_iid(table.table(), &EntityId::Integer(100));
    assert!(table.iid_rows(absent, None).unwrap().0.is_none());
    let leaf = table.trie().leaves()[0];
    let requested = expected.keys().copied().chain([absent]).collect();
    let rows = table.located_rows_of(leaf, &requested, &budget).unwrap();
    assert_eq!(rows.locations(), expected.into_values().flatten().collect::<Vec<_>>());
    let rows = table.located_rows(leaf).unwrap();
    let before = budget.used_bytes();
    let full = budget.reserve(budget.limit_bytes() - before).unwrap();
    let all = rows.headers().len();
    assert!(rows.put_order(table.relation(), all, |_| Ok(())).unwrap().is_none());
    assert!(table.put_counts(|_| Ok(())).unwrap().is_none());
    drop(full);
    let order = rows.put_order(table.relation(), all, |_| Ok(())).unwrap().unwrap();
    let retained = budget.used_bytes();
    assert!(retained > before);
    let inputs = order.inputs().collect::<Vec<_>>();
    let positions = order.positions().iter().map(|&(source, offset)| {
        (inputs[source].0 as u32, offset as u32)
    }).collect::<Vec<_>>();
    assert_eq!(positions, rows.locations());
    let repeated = rows.put_order(table.relation(), all, |_| Ok(())).unwrap().unwrap();
    assert!(std::ptr::eq(order, repeated));
    let unrelated = LiveTable::new(table.table().clone(), TrieConfig::default());
    assert!(rows.put_order(unrelated.relation(), all, |_| Ok(())).unwrap().is_none());
    assert_eq!(budget.used_bytes(), retained);
    let firsts = rows.put_order(table.relation(), 23, |_| Ok(())).unwrap().unwrap();
    let inputs = firsts.inputs().collect::<Vec<_>>();
    let heads = firsts.positions().iter().map(|&(source, offset)| {
        (inputs[source].0 as u32, offset as u32)
    }).collect::<Vec<_>>();
    let mut previous = None;
    let expected = rows.headers().iter().zip(rows.locations()).filter_map(|(header, &location)| {
        (previous.replace(header.iid) != Some(header.iid)).then_some(location)
    }).collect::<Vec<_>>();
    assert_eq!(heads, expected);
    assert!(rows.put_order(table.relation(), 22, |_| Ok(())).unwrap().is_none());
    assert!(std::ptr::eq(order, rows.put_order(table.relation(), all, |_| Ok(())).unwrap().unwrap()));
    let counts = table.put_counts(|_| Ok(())).unwrap().unwrap();
    assert_eq!(counts.total(), (1, rows.headers().len(), 23));
    assert_eq!(counts.leaf(0), Some((rows.headers().len(), 23)));
    assert_eq!(counts.leaf(1), None);
    assert_eq!(counts.newest.system_from, Timestamp(11));
    assert!(Arc::ptr_eq(&counts, &table.put_counts(|_| Ok(())).unwrap().unwrap()));
}

#[test]
fn event_batches_build_wide_document_columns_with_bounded_scratch() {
    let memory = MemoryBudget::new(128 << 20);
    let events = (0..100).map(|id| {
        let mut doc = StructFields::from([("_id".into(), Value::I64(id))]);
        for key in 0..10 { doc.insert(format!("field_{id}_{key}"), Value::I64(id + key)); }
        StoredEvent { position: None,
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: test_iid(&TableRef::new("public", "docs"), &EntityId::Integer(id)),
            system_from: Timestamp(1),
            valid_time: Interval::ALL,
            operation: StoredOperation::Put(doc),
            recency: None,
        }
    }).collect::<Vec<_>>();
    let batch = IndexBatch::copy_events(&events, &StructFields::new(), &memory).unwrap();
    assert_eq!(batch.len(), 100);
    assert_eq!(batch.put_types().len(), 1001);
    let StoredOperation::Put(doc) = batch.view().read_event(99).unwrap().operation else { panic!("Expected put"); };
    assert_eq!(doc["field_99_9"], Value::I64(108));
    assert_eq!(doc["field_0_0"], Value::Null);
}

#[test]
fn staged_batches_release_event_builder_scratch_before_they_enter_the_live_index() {
    let memory = MemoryBudget::new(16 << 20);
    let events = (0..1024).map(|id| StoredEvent { position: None,
        origin: None,
        commit_position: 0,
        entity_key: None,
        iid: test_iid(&TableRef::new("public", "docs"), &EntityId::Integer(id)),
        system_from: Timestamp(1),
        valid_time: Interval::ALL,
        operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(id))])),
        recency: None,
    }).collect::<Vec<_>>();
    let batches = (0..32).map(|_| IndexBatch::copy_events(&events, &StructFields::new(), &memory).unwrap()).collect::<Vec<_>>();
    assert_eq!(batches.iter().map(|batch| batch.len()).sum::<usize>(), 32_768);
    // The decoded headers stay charged with their batch; the Arrow columns and schema fit well inside 2.5 MiB without builder scratch.
    let headers = 32 * IndexBatch::header_bytes(1024).unwrap();
    assert!(memory.used_bytes() < headers + (5 << 19), "{} bytes retained", memory.used_bytes());
    let arrow = batches[0].arrow().clone();
    drop(batches);
    assert_ne!(memory.used_bytes(), 0);
    drop(arrow);
    assert_eq!(memory.used_bytes(), 0);
}


#[test]
fn staged_row_and_arrow_events_preserve_their_own_addresses_and_admission() {
    use rtdb_budget::credit::Credit;
    use rtdb_columnar::{FundedColumn, FundedColumnBuilder, FundedInt64Builder};

    let memory = MemoryBudget::new(1 << 20);
    let key = TransactionKey { tx_id: rtdb_storage_encoding::position::TxId(7), system_time: Timestamp(10) };
    let table = TableRef::new("public", "docs");
    let mut transaction = TransactionBuffer::new(TestBase::empty(), key, Arc::clone(&memory)).unwrap();
    transaction.put(table.clone(), StructFields::from([("_id".into(), Value::I64(1))]), Interval::ALL).unwrap();

    let credit = Credit::with_chunk(&memory, 0);
    let mut id = FundedInt64Builder::with_capacity(&credit, 1).unwrap();
    id.append_option(Some(2)).unwrap();
    let fields = vec![Field::new("_id", DataType::Int64, false)].into();
    let document = FundedColumn::from_struct(fields, vec![id.finish().unwrap()], None, 1).unwrap();
    let iid = test_iid(&table, &EntityId::Integer(2));
    let header = EventHeader {
        iid, system_from: key.system_time, valid_time: Interval::ALL, op: EventOp::Put,
        position: None, commit_position: 0,
    };
    transaction.append_funded_put_document(&table, &EntityId::Integer(2), None, document, Interval::ALL).unwrap();
    let addressed = transaction.last_buffered_event(&table).unwrap();
    assert_eq!(addressed, EventHeader { position: Some(EventPosition { transaction: key.tx_id, ordinal: 1 }), ..header });

    transaction.delete(table.clone(), &EntityId::Integer(2), Interval::ALL).unwrap();
    let last = transaction.last_buffered_event(&table).unwrap();
    assert_eq!(last.op, EventOp::Delete);
    assert_eq!(last.position.unwrap().ordinal, 2);
}

#[test]
fn staged_put_headers_are_the_headers_their_rows_decode_to() {
    use arrow_array::Int64Array;

    let memory = MemoryBudget::new(16 << 20);
    let key = TransactionKey { tx_id: rtdb_storage_encoding::position::TxId(7), system_time: Timestamp(10) };
    let mut transaction = TransactionBuffer::new(TestBase::empty(), key, Arc::clone(&memory)).unwrap();
    let table = TableRef::new("public", "docs");
    let header = |id: i64, from: i64| EventHeader {
        position: None, commit_position: 0, iid: test_iid(&table, &EntityId::Integer(id)), system_from: key.system_time,
        valid_time: Interval::new(Timestamp(from), Timestamp::MAX).unwrap(), op: EventOp::Put,
    };
    let documents = |ids: Vec<i64>| -> ArrayRef {
        let ids: ArrayRef = Arc::new(Int64Array::from(ids));
        Arc::new(StructArray::new(vec![Field::new("_id", DataType::Int64, false)].into(), vec![ids], None))
    };

    transaction.append_put_documents(&table, documents(vec![1, 2]), vec![header(1, 3), header(2, 5)], None).unwrap();
    transaction.append_put_documents(&table, documents(vec![3]), vec![header(3, 7)], None).unwrap();
    let mismatched = transaction.append_put_documents(&table, documents(vec![4, 5]), vec![header(4, 0)], None);
    assert!(mismatched.is_err(), "a header count that differs from the documents is refused");
    let positioned = EventHeader { position: Some(EventPosition { transaction: key.tx_id, ordinal: 9 }), ..header(6, 0) };
    assert!(transaction.append_put_documents(&table, documents(vec![6]), vec![positioned], None).is_err());

    let pending = &transaction.tables[&table];
    assert_eq!(pending.batches().len(), 2);
    let mut ordinals = Vec::new();
    for PendingBatch { batch, .. } in pending.batches() {
        for row in 0..batch.len() {
            let header = batch.header(row).unwrap();
            assert_eq!(header, batch.view().header(row).unwrap());
            ordinals.push(header.position.unwrap().ordinal);
        }
    }
    assert_eq!(ordinals, [0, 1, 2]);
    assert_eq!(transaction.next_event_ordinal, 3);

    let event = StoredEvent {
        position: None, origin: None, commit_position: 0,
        entity_key: None, iid: test_iid(&table, &EntityId::Integer(1)), system_from: key.system_time,
        valid_time: Interval::new(Timestamp(3), Timestamp::MAX).unwrap(),
        operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(1))])), recency: None,
    };
    let copied = IndexBatch::copy_events(&[event], &StructFields::new(), &memory).unwrap();
    assert_eq!(copied.header(0).unwrap(), copied.view().header(0).unwrap());
}

#[test]
fn a_denied_append_keeps_the_transaction_schema_and_budget_unchanged() {
    let memory = MemoryBudget::new(1 << 20);
    let table = TableRef::new("public", "docs");
    let system_from = Timestamp(10);
    let event = StoredEvent { position: None,
        origin: None,
        commit_position: 0,
        entity_key: None,
        iid: test_iid(&table, &EntityId::Integer(1)), system_from, valid_time: Interval::ALL,
        operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(1)), ("v".into(), Value::I64(2))])),
        recency: None,
    };
    let batch = IndexBatch::copy_events(&[event.clone()], &StructFields::new(), &memory).unwrap();
    let first = document_type_bytes("_id", &batch.put_types()["_id"], None).unwrap();
    let budget = MemoryBudget::new(table.schema.len() + table.table.len() + 4096 + first);
    let key = TransactionKey { tx_id: rtdb_storage_encoding::position::TxId(0), system_time: system_from };
    let mut transaction = TransactionBuffer::new(TestBase::empty(), key, Arc::clone(&budget)).unwrap();

    assert_eq!(transaction.append_batch(&table, batch.funded().clone()).unwrap_err().code.name, "rtdb/memory-budget-exceeded");
    assert!(transaction.tables.is_empty());
    assert_eq!(budget.used_bytes(), 0);
    transaction.append_to(&table, event).unwrap();
}

#[test]
fn a_placed_table_keys_its_rows_at_the_place_of_their_locality_value() {
    let memory = MemoryBudget::new(1 << 20);
    let orders = TableRef::new("public", "orders");
    let keys = rtdb_keys::memory::lineage_keys();
    let class = PlacementClass::PartitionBy { column: "customer".into() };
    let key = TransactionKey { tx_id: rtdb_storage_encoding::position::TxId(1), system_time: Timestamp(10) };
    let mut transaction = TransactionBuffer::new(TestBase::empty(), key, Arc::clone(&memory)).unwrap();
    let valid = Interval::new(Timestamp(10), Timestamp::MAX).unwrap();
    let id = EntityId::String("o-1".into());
    let order = StructFields::from([("_id".into(), Value::Utf8("o-1".into())), ("customer".into(), Value::Utf8("acme".into()))]);

    transaction.declare_placement(orders.clone(), class.clone()).unwrap();
    assert_eq!(transaction.declare_placement(orders.clone(), class.clone()), Ok(()), "redeclaring the class it holds changes nothing");
    let other = PlacementClass::PartitionBy { column: "region".into() };
    assert_eq!(transaction.declare_placement(orders.clone(), other).unwrap_err().code.name, PLACEMENT_IMMUTABLE);
    transaction.put(orders.clone(), order, valid).unwrap();
    let unplaced = StructFields::from([("_id".into(), Value::Utf8("o-2".into()))]);
    assert_eq!(transaction.put(orders.clone(), unplaced, valid).unwrap_err().code.name, PLACEMENT_LOCALITY);
    assert_eq!(transaction.delete(orders.clone(), &id, valid).unwrap_err().code.name, PLACEMENT_LOCALITY,
        "a delete by id alone names no locality value");

    let staged = transaction.stage().unwrap();
    let write = &staged.tables()[&orders];
    assert_eq!(write.placement(), &class);
    let place = keys.place_of(&class, &EntityId::String("acme".into()));
    assert_eq!(write.batch().unwrap().view().read_event(0).unwrap().iid, keys.table(&orders).at(place, &id));
    let registered = staged.register_tables(&rtdb_catalog::TableCatalog::default()).unwrap();
    assert_eq!(registered.placement(&orders), &class);
    assert_eq!(registered.placement(&TableRef::new("public", "docs")), &PlacementClass::Home);
}

#[test]
fn a_table_placed_by_id_keys_deletes_by_id_and_a_home_table_keeps_its_iids() {
    let memory = MemoryBudget::new(1 << 20);
    let (docs, people) = (TableRef::new("public", "docs"), TableRef::new("public", "people"));
    let keys = rtdb_keys::memory::lineage_keys();
    let class = PlacementClass::PartitionBy { column: "_id".into() };
    let key = TransactionKey { tx_id: rtdb_storage_encoding::position::TxId(1), system_time: Timestamp(10) };
    let mut transaction = TransactionBuffer::new(TestBase::empty(), key, Arc::clone(&memory)).unwrap();
    let valid = Interval::new(Timestamp(10), Timestamp::MAX).unwrap();
    let id = EntityId::Integer(5);
    transaction.declare_placement(people.clone(), class.clone()).unwrap();
    transaction.delete(people.clone(), &id, valid).unwrap();
    transaction.delete(docs.clone(), &id, valid).unwrap();

    let staged = transaction.stage().unwrap();
    let iid = |table: &TableRef| staged.tables()[table].batch().unwrap().view().read_event(0).unwrap().iid;
    assert_eq!(iid(&people), keys.table(&people).at(keys.place_of(&class, &id), &id));
    assert_eq!(iid(&docs), keys.table(&docs).of(&id), "an undeclared table keeps its 16-byte iid");
    assert_eq!(staged.tables()[&docs].placement(), &PlacementClass::Home);
}

#[test]
fn a_denied_iid_verification_proves_nothing_and_is_not_kept() {
    let memory = MemoryBudget::new(1 << 20);
    let table = TableRef::new("public", "docs");
    let iids = rtdb_keys::memory::lineage_keys().table(&table);
    let write = |id, system_from| {
        let event = StoredEvent { position: None,
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: iids.of(&EntityId::Uuid(id)),
            system_from,
            valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::Uuid(id))])),
            recency: None,
        };
        TableWrite::new(StructFields::new(), Some(IndexBatch::from_events(&[event], &StructFields::new(), &memory).unwrap()))
    };
    let first_time = Timestamp(1);
    let second_time = Timestamp(2);
    let first = write([1; 16], first_time);
    let second = write([2; 16], second_time);
    let empty = LiveTable::new(table, TrieConfig::default());
    let appended = empty.append(&first, first_time).unwrap();
    assert_eq!(appended.row(0).unwrap().header().unwrap().iid, iids.of(&EntityId::Uuid([1; 16])));
    assert_ne!(appended.row(0).unwrap().header().unwrap().iid, Iid([1; 16]), "a UUID is not its own iid");
    let blocker = memory.reserve(memory.limit_bytes() - memory.used_bytes()).unwrap();
    assert!(!appended.has_canonical_entity_iids(&iids), "a verification the budget denies proves nothing");
    drop(blocker);

    let extended = appended.append(&second, second_time).unwrap();
    assert_eq!(extended.row_count(), 2);
    assert!(extended.has_canonical_entity_iids(&iids), "a denied verification is not kept");
    let blocker = memory.reserve(memory.limit_bytes() - memory.used_bytes()).unwrap();
    assert!(extended.has_canonical_entity_iids(&iids), "a proof once made is kept with its batch");
    drop(blocker);
}

#[test]
fn iids_are_canonical_only_under_the_lineage_and_table_they_were_derived_in() {
    let memory = MemoryBudget::new(1 << 20);
    let docs = TableRef::new("public", "docs");
    let iids = rtdb_keys::memory::lineage_keys().table(&docs);
    let event = StoredEvent {
        position: None, origin: None, commit_position: 0, entity_key: None, iid: iids.of(&EntityId::Integer(7)),
        system_from: Timestamp(1), valid_time: Interval::ALL,
        operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(7))])), recency: None,
    };
    let live = LiveTable::new(docs.clone(), TrieConfig::default())
        .append(&TableWrite::new(StructFields::new(), Some(IndexBatch::copy_events(&[event], &StructFields::new(), &memory).unwrap())), Timestamp(1))
        .unwrap();
    assert!(live.has_canonical_entity_iids(&iids));
    let other_lineage = rtdb_keys::lineage::LineageKeys::derive(&[1; 32]).unwrap().table(&docs);
    assert!(!live.has_canonical_entity_iids(&other_lineage));
    let other_table = rtdb_keys::memory::lineage_keys().table(&TableRef::new("public", "other"));
    assert!(!live.has_canonical_entity_iids(&other_table));
}

#[test]
fn canonical_iid_verification_reads_unsigned_execution_bits_and_active_legs() {
    let memory = MemoryBudget::new(1 << 20);
    let system_from = Timestamp(1);
    let documents = [
        (EntityId::Integer(-1), Value::U16(u16::MAX)),
        (EntityId::String("second".into()), Value::Utf8("second".into())),
    ];
    let iids = rtdb_keys::memory::lineage_keys().table(&TableRef::new("public", "docs"));
    let events = documents.iter().map(|(id, value)| StoredEvent {
        position: None,
        origin: None, commit_position: 0, entity_key: None, iid: iids.of(id), system_from, valid_time: Interval::ALL,
        operation: StoredOperation::Put(StructFields::from([("_id".into(), value.clone())])), recency: None,
    }).collect::<Vec<_>>();
    let batch = IndexBatch::copy_events(&events, &StructFields::new(), &memory).unwrap();
    let after_batch = memory.used_bytes();
    assert_eq!(batch.has_canonical_iids(&iids), Some(true));
    assert_eq!(memory.used_bytes(), after_batch);
    let mut wrong = events;
    wrong[1].iid = wrong[0].iid;
    let batch = IndexBatch::copy_events(&wrong, &StructFields::new(), &memory).unwrap();
    assert_eq!(batch.has_canonical_iids(&iids), Some(false));
}

#[test]
fn foreign_id_aliases_cannot_attest_canonical_iids() {
    let memory = MemoryBudget::new(1 << 20);
    let ids = UnionArray::try_new(
        arrow_schema::UnionFields::try_new([0, 1], [
            Field::new("i64", DataType::Utf8, false),
            Field::new("utf8", DataType::Int64, false),
        ]).unwrap(),
        vec![0, 1].into(), Some(vec![0, 0].into()),
        vec![Arc::new(arrow_array::StringArray::from(vec!["id"])), Arc::new(arrow_array::Int64Array::from(vec![1]))],
    ).unwrap();
    let fields = vec![Field::new("_id", ids.data_type().clone(), false)].into();
    let docs = Arc::new(StructArray::try_new(fields, vec![Arc::new(ids)], None).unwrap());
    let iids = rtdb_keys::memory::lineage_keys().table(&TableRef::new("public", "docs"));
    let headers = [EntityId::String("id".into()), EntityId::Integer(1)].map(|id| EventHeader {
        position: None,
        commit_position: 0, iid: iids.of(&id), system_from: Timestamp(1), valid_time: Interval::ALL, op: EventOp::Put,
    });
    let batch = rtdb_format::batch::owned_put_batch(docs, &headers, None, &memory).unwrap();
    let batch = IndexBatch::from_funded(batch, &memory).unwrap();
    assert_eq!(batch.has_canonical_iids(&iids), None);
}

#[test]
fn batches_built_from_other_batches_rows_keep_the_headers_and_put_types_a_fresh_decode_gives() {
    let memory = MemoryBudget::new(8 << 20);
    let system_from = Timestamp(1);
    let event = |id: i64, deleted: bool| StoredEvent {
        position: None, origin: None, commit_position: 0, entity_key: None, iid: test_iid(&TableRef::new("public", "docs"), &EntityId::Integer(id)),
        system_from, valid_time: Interval::ALL,
        operation: if deleted { StoredOperation::DELETE } else { StoredOperation::Put(StructFields::from([
            ("_id".into(), Value::I64(id)), ("balance".into(), Value::I64(id * 10)), ("note".into(), Value::Utf8(format!("n{id}"))),
        ])) },
        recency: None,
    };
    let first = IndexBatch::copy_events(&[event(1, false), event(2, true)], &StructFields::new(), &memory).unwrap();
    let second = IndexBatch::copy_events(&[event(3, false), event(4, true), event(5, false)], &StructFields::new(), &memory).unwrap();
    assert_eq!(first.arrow().schema_ref(), second.arrow().schema_ref());
    let same_as_fresh = |built: &IndexBatch| {
        let fresh = IndexBatch::new(built.arrow().clone(), &memory).unwrap();
        assert_eq!(built.arrow(), fresh.arrow());
        assert_eq!(built.headers(), fresh.headers());
        assert_eq!(built.header_charge(), fresh.header_charge());
        assert_eq!(built.put_types().iter().collect::<Vec<_>>(), fresh.put_types().iter().collect::<Vec<_>>());
        assert_eq!(built.put_field_types(), fresh.put_field_types());
        assert_eq!(built.system_times(), fresh.system_times());
    };

    let runs = [
        PendingBatch { preceding_events: 0, batch: Arc::clone(&first), can_concat: true },
        PendingBatch { preceding_events: 0, batch: Arc::clone(&second), can_concat: true },
    ];
    let merged = PendingTable::<StructFields<Value>>::concat_runs(&runs, &memory).unwrap();
    assert_eq!(merged.len(), 5);
    same_as_fresh(merged.as_ref());

    let other = IndexBatch::copy_events(&[event(6, true), event(7, true)], &StructFields::new(), &memory).unwrap();
    assert_ne!(other.arrow().schema_ref(), first.arrow().schema_ref());
    let mismatched = IndexBatch::from_funded_rows_of(first.funded().clone(), std::iter::once(other.as_ref()), &memory).unwrap();
    same_as_fresh(mismatched.as_ref());

    let table = TableRef::new("public", "docs");
    let key = TransactionKey { tx_id: rtdb_storage_encoding::position::TxId(0), system_time: system_from };
    let staged = StagedWrite::new(key, None, BTreeMap::from([
        (table.clone(), TableWrite::new(StructFields::new(), Some(Arc::clone(&second)))),
    ])).unwrap().assign_event_origins(&memory).unwrap();
    let originated = staged.tables()[&table].batch().unwrap();
    assert!(originated.view().has_origin_column());
    same_as_fresh(originated.as_ref());
}

#[test]
fn pending_runs_preserve_nested_intervals_with_arrow_alignment() {
    use arrow_array::types::{IntervalDayTimeType, IntervalMonthDayNanoType};
    use arrow_array::{Int64Array, IntervalDayTimeArray, IntervalMonthDayNanoArray};

    let memory = MemoryBudget::new(8 << 20);
    let runs = [1_i32, 2].map(|id| {
        let month_day = IntervalMonthDayNanoArray::from(vec![
            IntervalMonthDayNanoType::make_value(0, 0, i64::from(id)),
            IntervalMonthDayNanoType::make_value(3, 0, 0),
        ]);
        let day_time = IntervalDayTimeArray::from(vec![
            IntervalDayTimeType::make_value(0, id),
            IntervalDayTimeType::make_value(5, 0),
        ]);
        let month_day = month_day.values().inner().slice_with_length(8, 16);
        let day_time = day_time.values().inner().slice_with_length(4, 8);
        assert_eq!(month_day.as_ptr().align_offset(16), 8);
        assert_eq!(day_time.as_ptr().align_offset(8), 4);

        let month_day = IntervalMonthDayNanoArray::new(month_day.into(), None);
        let day_time = IntervalDayTimeArray::new(day_time.into(), None);
        let intervals = StructArray::from(vec![
            (Arc::new(Field::new("month_day", month_day.data_type().clone(), false)), Arc::new(month_day) as ArrayRef),
            (Arc::new(Field::new("day_time", day_time.data_type().clone(), false)), Arc::new(day_time) as ArrayRef),
        ]);
        let id = i64::from(id);
        let docs = StructArray::from(vec![
            (Arc::new(Field::new("_id", DataType::Int64, false)), Arc::new(Int64Array::from(vec![id])) as ArrayRef),
            (Arc::new(Field::new("intervals", intervals.data_type().clone(), false)), Arc::new(intervals.clone()) as ArrayRef),
        ]);
        let header = EventHeader {
            position: None, commit_position: 0, iid: test_iid(&TableRef::new("public", "docs"), &EntityId::Integer(id)), system_from: Timestamp(1),
            valid_time: Interval::ALL, op: EventOp::Put,
        };
        let batch = rtdb_format::batch::owned_put_batch(Arc::new(docs), &[header], None, &memory).unwrap();
        PendingBatch { preceding_events: 0, batch: IndexBatch::from_funded(batch, &memory).unwrap(), can_concat: true }
    });
    let [first, second] = runs.each_ref().map(|run| run.batch.as_ref());
    let expected = [first.view().read_event(0).unwrap(), second.view().read_event(0).unwrap()];
    let merged = PendingTable::<StructFields<Value>>::concat_runs(&runs, &memory).unwrap();
    let packed = IndexBatch::try_join_live_run(&[first, second]).unwrap();
    for batch in [merged, packed] {
        assert_eq!(batch.len(), expected.len());
        assert!(batch.retained_bytes() > batch.header_charge() as u64);
        for (row, event) in expected.iter().enumerate() {
            assert_eq!(&batch.view().read_event(row).unwrap(), event);
        }
    }

    let reversed = FundedBatch::interleave_distinct_rows(&[first.funded(), second.funded()], &[(1, 0), (0, 0)], &memory).unwrap();
    let reversed = IndexBatch::from_funded(reversed, &memory).unwrap();
    assert_eq!(reversed.len(), expected.len());
    assert_eq!(reversed.view().read_event(0).unwrap(), expected[1]);
    assert_eq!(reversed.view().read_event(1).unwrap(), expected[0]);
}

#[test]
fn a_run_of_compact_batches_joins_to_their_concatenation() {
    use rtdb_storage_encoding::{list_value::ListValue, logical::{ListKind, ScalarType}};
    let memory = MemoryBudget::new(8 << 20);
    let binary = LogicalType::Scalar(ScalarType::Binary);
    let declared = StructFields::from([
        ("_id".to_owned(), binary.clone()),
        ("n".to_owned(), LogicalType::Scalar(ScalarType::I64).maybe()),
        ("text".to_owned(), LogicalType::Scalar(ScalarType::Utf8).maybe()),
        ("units".to_owned(), LogicalType::List { kind: ListKind::List, element: Box::new(binary) }),
    ]);
    let event = |at: u8| {
        let id = vec![at; 16];
        let units = (0..at % 3).map(|unit| Value::Binary(vec![unit; usize::from(at) + 1].into())).collect::<Vec<_>>();
        StoredEvent {
            position: Some(rtdb_storage_encoding::time::EventPosition { transaction: rtdb_storage_encoding::position::TxId(i64::from(at)), ordinal: 0 }), origin: None, entity_key: None, commit_position: 0, recency: None,
            iid: test_iid(&TableRef::new("public", "docs"), &EntityId::Integer(i64::from(at))),
            system_from: Timestamp(i64::from(at)), valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([
                ("_id".to_owned(), Value::Binary(id.into())),
                ("n".to_owned(), if at % 2 == 0 { Value::Null } else { Value::I64(i64::from(at)) }),
                ("text".to_owned(), if at % 3 == 0 { Value::Null } else { Value::Utf8("é".repeat(usize::from(at)).into()) }),
                ("units".to_owned(), Value::List(ListValue::from(units))),
            ])),
        }
    };
    for horizons in [false, true] {
        let build = |at: u8, template: Option<&IndexBatch>| {
            let horizon = [(at % 2 == 0).then_some(Timestamp(100 + i64::from(at)))];
            IndexBatch::copy_events_with_template(&[event(at)], &declared, template, horizons.then_some(&horizon[..]), &memory).unwrap()
        };
        let template = build(0, None);
        let run: Vec<_> = (1..=8).map(|at| build(at, Some(&template))).collect();
        assert!(run.iter().all(|batch| batch.is_compact()));
        let run: Vec<&IndexBatch> = run.iter().map(Arc::as_ref).collect();
        let packed = IndexBatch::try_join_live_run(&run).unwrap();
        assert!(packed.is_compact());
        let events: Vec<_> = (1..=8).map(event).collect();
        let deadlines: Vec<_> = (1..=8).map(|at| (at % 2 == 0).then_some(Timestamp(100 + at))).collect();
        let expected = IndexBatch::copy_events_with_template(
            &events, &declared, Some(&template), horizons.then_some(&deadlines[..]), &memory,
        ).unwrap();
        assert!(!expected.is_compact());
        let direct = IndexBatch::copy_events_with_template(
            &events[..4], &declared, Some(&template), horizons.then_some(&deadlines[..4]), &memory,
        ).unwrap();
        let joined = IndexBatch::try_join_live_run(&run[..4]).unwrap();
        assert!(direct.is_compact() && joined.is_compact());
        assert_eq!(joined.retained_bytes(), direct.retained_bytes());
        assert_eq!(joined.arrow_reservation().bytes(), direct.arrow_reservation().bytes());
        assert_eq!(packed.arrow(), expected.arrow());
        assert_eq!(packed.headers(), expected.headers());
        assert!(identical_types(packed.put_types(), expected.put_types()));
        for (row, at) in (1..=8).enumerate() {
            assert_eq!(packed.view().read_event(row).unwrap(), event(at));
            assert_eq!(packed.view().retry_horizon(row), if horizons { deadlines[row] } else { None });
        }
    }
}

#[test]
fn repeated_appends_merge_column_types_as_a_fresh_merge_does_in_field_order() {
    use rtdb_storage_encoding::logical::ScalarType;
    let int = LogicalType::Scalar(ScalarType::I64);
    let nested = |names: [&str; 2]| LogicalType::Struct(names.into_iter().map(|name| (name.to_owned(), int.clone())).collect());
    let ab = StructFields::from([("a".to_owned(), int.clone()), ("b".to_owned(), nested(["x", "y"]))]);
    let ba = StructFields::from([("b".to_owned(), nested(["x", "y"])), ("a".to_owned(), int.clone())]);
    let ab_yx = StructFields::from([("a".to_owned(), int.clone()), ("b".to_owned(), nested(["y", "x"]))]);
    let c = StructFields::from([("c".to_owned(), LogicalType::Scalar(ScalarType::Utf8).maybe())]);
    assert!(ab == ba && !identical_types(&ab, &ba));
    assert!(ab == ab_yx && !identical_types(&ab, &ab_yx));
    let mut live = LiveTable::new(TableRef::new("public", "docs"), TrieConfig::default());
    let mut expected = StructFields::new();
    for types in [&ba, &ba, &ba, &ab, &ab, &ab_yx, &ab_yx, &c, &c, &c, &ba, &ba] {
        live = live.append(&TableWrite::new(types.clone(), None), Timestamp(1)).unwrap();
        expected = merge_column_types(&expected, types);
        assert!(identical_types(live.column_types(), &expected), "{:?} differs from {expected:?}", live.column_types());
    }
}

#[test]
fn appended_versions_keep_their_own_column_types_and_declarations_while_sharing_unchanged_ones() {
    use rtdb_storage_encoding::logical::ScalarType;
    let int = LogicalType::Scalar(ScalarType::I64);
    let text = LogicalType::Scalar(ScalarType::Utf8);
    let a = StructFields::from([("a".to_owned(), int.clone())]);
    let ab = StructFields::from([("a".to_owned(), int.clone()), ("b".to_owned(), text.clone())]);
    let declared_b = StructFields::from([("b".to_owned(), text.clone().maybe())]);
    let declared_c = StructFields::from([("c".to_owned(), int.clone())]);
    let none = StructFields::new();
    let mut versions = vec![LiveTable::new(TableRef::new("public", "docs"), TrieConfig::default())];
    let mut expected = vec![(StructFields::new(), StructFields::new())];
    for (types, declared) in [(&a, &none), (&a, &none), (&a, &declared_b), (&ab, &none), (&ab, &none), (&a, &declared_c), (&a, &none), (&none, &declared_b)] {
        let write = TableWrite::new(types.clone(), None).with_declarations(declared.clone());
        let previous = versions.last().unwrap();
        let next = previous.append(&write, Timestamp(1)).unwrap();
        let (column_types, declarations) = expected.last().unwrap();
        let column_types = merge_column_types(column_types, write.column_types());
        let mut declarations = declarations.clone();
        rtdb_schema_vocab::relation_types::add_declarations(&mut declarations, write.declared_columns());
        if identical_types(&column_types, previous.column_types()) {
            assert!(std::ptr::eq(next.column_types(), previous.column_types()));
        }
        if declared.is_empty() { assert!(std::ptr::eq(next.declared_columns(), previous.declared_columns())); }
        versions.push(next);
        expected.push((column_types, declarations));
    }
    for (live, (column_types, declarations)) in versions.iter().zip(&expected) {
        assert!(identical_types(live.column_types(), column_types), "{:?} differs from {column_types:?}", live.column_types());
        assert!(identical_types(live.declared_columns(), declarations), "{:?} differs from {declarations:?}", live.declared_columns());
    }
}

#[test]
fn borrowed_declarations_reserve_the_owned_charge_and_detach_on_change() {
    use rtdb_fold_core::temporal::time_map::{receipts_columns_ref, receipts_table_ref};
    let fields = receipts_columns_ref();
    let table = receipts_table_ref();
    let open = |memory: &Arc<MemoryBudget>| {
        let key = TransactionKey { tx_id: rtdb_storage_encoding::position::TxId(7), system_time: Timestamp(10) };
        let mut tx = TransactionBuffer::new(TestBase::empty(), key, Arc::clone(memory)).unwrap();
        assert!(tx.declare_static_document_types(table, fields).is_err());
        tx.declare_table(table.clone(), []).unwrap();
        tx
    };
    let memory = MemoryBudget::new(1 << 20);
    let mut owned = open(&memory);
    owned.declare_document_types(table, fields).unwrap();
    let bytes = memory.used_bytes();
    drop(owned);
    assert_eq!(memory.used_bytes(), 0);

    let tight = MemoryBudget::new(bytes - 1);
    let mut refused = open(&tight);
    let before = tight.used_bytes();
    assert!(refused.declare_static_document_types(table, fields).is_err());
    assert!(refused.tables[table].declared().is_empty());
    assert_eq!(tight.used_bytes(), before);

    let mut tx = open(&memory);
    tx.declare_static_document_types(table, fields).unwrap();
    tx.declare_static_document_types(table, fields).unwrap();
    assert_eq!(memory.used_bytes(), bytes);
    assert!(std::ptr::eq(tx.tables[table].declared(), fields));
    let extra = "extra".to_owned();
    tx.declare_document_types(table, [(&extra, &LogicalType::Null)]).unwrap();
    tx.declare_static_document_types(table, fields).unwrap();
    assert_eq!(tx.tables[table].declared().get(&extra), Some(&LogicalType::Null));
    assert_eq!(tx.tables[table].declared().len(), fields.len() + 1);
    assert!(!fields.contains_key(&extra));
    drop(tx);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn partial_declarations_share_batch_types_only_when_they_do_not_widen_a_field() {
    use rtdb_storage_encoding::logical::ScalarType;
    let memory = MemoryBudget::new(1 << 20);
    let event = StoredEvent {
        position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([3; 16]),
        system_from: Timestamp(1), valid_time: Interval::ALL, recency: None,
        operation: StoredOperation::Put(StructFields::from([
            ("_id".to_owned(), Value::I64(4)), ("body".to_owned(), Value::Utf8("ok".into())),
        ])),
    };
    let batch = IndexBatch::from_events(&[event], &StructFields::new(), &memory).unwrap();
    let text = LogicalType::Scalar(ScalarType::Utf8);
    let subset = StructFields::from([("body".to_owned(), text.clone())]);
    let write = TableWrite::new(subset.clone(), Some(Arc::clone(&batch))).with_declarations(subset.clone());
    assert!(std::ptr::eq(write.column_types(), batch.put_types()));
    assert!(identical_types(write.declared_columns(), &subset));
    for types in [
        StructFields::from([("body".to_owned(), text.clone().maybe())]),
        StructFields::from([("other".to_owned(), text.clone())]),
        StructFields::from([("body".to_owned(), LogicalType::Scalar(ScalarType::I64))]),
    ] {
        let widened = TableWrite::from_batch_with_types(Arc::clone(&batch), &types);
        assert!(identical_types(widened.column_types(), &declare_column_types(batch.put_types(), &types)));
        assert!(!std::ptr::eq(widened.column_types(), batch.put_types()));
    }
}

#[test]
fn table_write_declarations_join_the_written_types_as_declare_column_types_does() {
    use rtdb_storage_encoding::logical::ScalarType;
    let int = LogicalType::Scalar(ScalarType::I64);
    let text = LogicalType::Scalar(ScalarType::Utf8);
    let written = StructFields::from([("b".to_owned(), LogicalType::from_legs([text.clone(), int.clone()])), ("a".to_owned(), int.clone())]);
    let declared = StructFields::from([("c".to_owned(), text.clone()), ("a".to_owned(), text.clone().maybe())]);
    for declarations in [StructFields::new(), declared] {
        let write = TableWrite::new(written.clone(), None).with_declarations(declarations.clone());
        assert!(identical_types(write.column_types(), &declare_column_types(&written, &declarations)));
        assert!(identical_types(write.declared_columns(), &declarations));
    }
}

#[test]
fn writes_of_the_slices_of_one_batch_share_the_types_that_each_would_derive() {
    use rtdb_storage_encoding::logical::ScalarType;
    let memory = MemoryBudget::new(1 << 20);
    let text = LogicalType::Scalar(ScalarType::Utf8);
    let batch_of = |columns: &[&str]| {
        let events: Vec<_> = (0..3u8).map(|row| StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([row; 16]), system_from: Timestamp(1), valid_time: Interval::ALL,
            operation: StoredOperation::Put(columns.iter().map(|name| ((*name).to_owned(), Value::Utf8("x".into()))).collect()),
            recency: None,
        }).collect();
        IndexBatch::from_events(&events, &StructFields::new(), &memory).unwrap()
    };
    let declared = StructFields::from([("b".to_owned(), text.clone().maybe())]);
    let types = StructFields::from([("a".to_owned(), text.maybe())]);
    let write_of = |rows: &Arc<IndexBatch>| TableWrite::new(types.clone(), Some(Arc::clone(rows))).with_declarations(declared.clone());
    let batch = batch_of(&["a"]);
    let first = write_of(&batch.slice(0..1, &memory).unwrap());
    let rest = batch.slice(1..3, &memory).unwrap();
    let shared = first.with_rows_of_same_types(&rest).unwrap();
    assert!(std::ptr::eq(shared.column_types(), first.column_types()) && std::ptr::eq(shared.declared_columns(), first.declared_columns()));
    assert!(identical_types(shared.column_types(), write_of(&rest).column_types()));
    assert_eq!(shared.row_count(), 2);
    assert!(first.with_rows_of_same_types(&batch_of(&["a", "b"])).is_none(), "rows of other types have a write of their own");
    assert!(TableWrite::new(types.clone(), None).with_rows_of_same_types(&rest).is_none());
}

mod row_column_type_tests {
    use super::*;
use arrow_array::Array;
    use rtdb_storage_encoding::logical::{ListKind, ScalarType};

    #[test]
    fn event_schema_preserves_field_order_and_joins_rows_with_missing_or_retyped_cells() {
        let put = |document| StoredEvent {
            position: None, origin: None, entity_key: None, commit_position: 0,
            iid: Iid([1; 16]),
            system_from: Timestamp(10),
            valid_time: Interval::ALL,
            operation: StoredOperation::Put(document),
            recency: None,
        };
        let events = [
            put(StructFields::from([("_id".into(), Value::I64(1)), ("name".into(), Value::Utf8("a".into()))])),
            put(StructFields::from([("_id".into(), Value::I64(2)), ("name".into(), Value::Utf8("b".into()))])),
            put(StructFields::from([("name".into(), Value::Utf8("c".into())), ("_id".into(), Value::I64(3))])),
            put(StructFields::from([("_id".into(), Value::I64(4)), ("name".into(), Value::I64(5))])),
            put(StructFields::from([("_id".into(), Value::I64(5)), ("age".into(), Value::I64(6))])),
        ];
        let document_types: Vec<_> = events.iter().map(|event| {
            let StoredOperation::Put(document) = &event.operation else { panic!("expected a put"); };
            document.iter().map(|(name, value)| (name.clone(), value.logical_type())).collect()
        }).collect();
        for size in 0..=events.len() {
            assert_eq!(IndexBatch::inferred_event_put_types(&events[..size]), IndexBatch::inferred_document_put_types(&document_types[..size]));
        }
        for size in 1..=events.len() {
            let fields = IndexBatch::inferred_event_put_types(&events[..size]).unwrap();
            let expected = if size == events.len() { vec!["_id", "name", "age"] } else { vec!["_id", "name"] };
            assert_eq!(fields.keys().map(String::as_str).collect::<Vec<_>>(), expected);
        }
    }

    #[test]
    fn joining_each_column_once_matches_folding_documents_in_order() {
        let scalar = |scalar| LogicalType::Scalar(scalar);
        let list = |element| LogicalType::List { kind: ListKind::List, element: Box::new(element) };
        let structure = |fields: &[(&str, LogicalType)]| LogicalType::Struct(fields.iter().map(|(name, ty)| ((*name).into(), ty.clone())).collect());
        let document = |fields: &[(&str, LogicalType)]| fields.iter().map(|(name, ty)| ((*name).to_owned(), ty.clone())).collect::<StructFields<_>>();
        let documents = vec![
            document(&[("_id", scalar(ScalarType::I64)), ("a", list(scalar(ScalarType::Utf8)))]),
            document(&[("_id", scalar(ScalarType::I64)), ("b", structure(&[("x", scalar(ScalarType::Bool))]))]),
            document(&[("_id", scalar(ScalarType::Utf8)), ("a", list(structure(&[("y", scalar(ScalarType::F64))]))), ("b", scalar(ScalarType::I64))]),
            document(&[("_id", scalar(ScalarType::I64)), ("c", LogicalType::Null)]),
            document(&[("_id", scalar(ScalarType::I64)), ("b", structure(&[("x", scalar(ScalarType::I64)), ("z", list(scalar(ScalarType::Bool)))]))]),
        ];
        let folded = documents.iter().cloned().reduce(|left, right| if left == right { left } else { merge_column_types(&left, &right) });
        assert_eq!(IndexBatch::inferred_document_put_types(&documents), folded);
        assert_eq!(IndexBatch::inferred_document_put_types(&documents).unwrap().keys().map(String::as_str).collect::<Vec<_>>(), ["_id", "a", "b", "c"], "columns keep the order they were first seen");
        let LogicalType::Union(ids) = &IndexBatch::inferred_document_put_types(&documents).unwrap()["_id"] else { panic!("_id joins two types") };
        assert_eq!(ids.iter().cloned().collect::<Vec<_>>(), [scalar(ScalarType::I64), scalar(ScalarType::Utf8)]);
        assert_eq!(IndexBatch::inferred_document_put_types(&documents[..1]), Some(documents[0].clone()));
        assert_eq!(IndexBatch::inferred_document_put_types(&[]), None);
    }
}

mod chunk_tests {
    use super::*;
use arrow_array::Array;
    use rtdb_storage_encoding::id::EntityId;







    #[test]
    fn a_table_written_a_row_per_transaction_grows_its_relation_with_stable_row_addresses() {
        let memory = MemoryBudget::new(128 << 20);
        let table = TableRef::new("public", "docs");
        let mut live = LiveTable::new(table, TrieConfig::default());
        let mut snapshot = None;
        for id in 0..10_000i64 {
            let event = StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid: test_iid(&TableRef::new("public", "docs"), &EntityId::Integer(id)), system_from: Timestamp(id), valid_time: Interval::ALL,
                operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(id)), ("v".into(), Value::F64(id as f64))])), recency: None };
            live = live.append(&TableWrite::new(StructFields::new(), Some(IndexBatch::copy_events(&[event], &StructFields::new(), &memory).unwrap())), Timestamp(id)).unwrap();
            if id == 1023 { snapshot = Some(live.clone()); }
        }
        let snapshot = snapshot.unwrap();
        assert_eq!(snapshot.row_count(), 1024);
        assert_eq!(snapshot.relation().len(), 1024);
        assert_eq!(live.row_count(), 10_000);
        assert_eq!(live.relation().len(), 10_000);
        for id in [0u32, 1, 1023, 1024, 8191, 8192, 9999] {
            assert_eq!(live.locate(id).unwrap(), (id, 0));
            assert_eq!(live.row(id).unwrap().header().unwrap().system_from, Timestamp(i64::from(id)));
            if id < snapshot.row_count() {
                assert_eq!(snapshot.locate(id).unwrap(), (id, 0));
                assert!(Arc::ptr_eq(snapshot.batch_at((id, 0)).unwrap().0, live.batch_at((id, 0)).unwrap().0));
            }
        }
    }

    fn put(id: i64, memory: &Arc<MemoryBudget>) -> TableWrite {
        let event = StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid: test_iid(&TableRef::new("public", "docs"), &EntityId::Integer(id)), system_from: Timestamp(id), valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(id))])), recency: None };
        TableWrite::new(StructFields::new(), Some(IndexBatch::copy_events(&[event], &StructFields::new(), memory).unwrap()))
    }

    #[test]
    fn a_tables_own_erase_masks_its_earlier_versions_and_keeps_later_ones() {
        let memory = MemoryBudget::new(1 << 24);
        let docs = TableRef::new("public", "docs");
        let iid = test_iid(&docs, &EntityId::Integer(1));
        let event = |at: i64, operation| StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid,
            system_from: Timestamp(at), valid_time: Interval::ALL, operation, recency: None };
        let put = || StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(1))]));
        let mut live = LiveTable::new(docs.clone(), TrieConfig::default());
        for (at, written) in [(1, event(1, put())), (2, event(2, StoredOperation::Erase)), (3, event(3, put()))] {
            live = live.append(&TableWrite::new(StructFields::new(), Some(IndexBatch::copy_events(&[written], &StructFields::new(), &memory).unwrap())), Timestamp(at)).unwrap();
        }
        let mark = |at: i64| rtdb_fold_core::erasure::EraseMark { time: Timestamp(at), version: 0, ordinal: 0 };
        assert_eq!(live.erases().unwrap(), vec![(iid, mark(2))]);
        let mut erased = rtdb_fold_core::erasure::LineageErasures::default();
        erased.add(&rtdb_fold_core::erasure::ErasedSubjects { t_e: Timestamp(2), version: 0, tables: BTreeMap::from([(docs.clone(), BTreeMap::from([(iid, 0)]))]), versions: BTreeMap::new() });
        let (masked, _) = live.masking_erased(&erased, crate::live::state::ErasedPut::Taken, &memory).unwrap().expect("the put before the erase is masked");
        assert!(live.put_counts(|_| Ok(())).unwrap().is_none());
        assert_eq!(masked.erases().unwrap(), vec![(iid, mark(1)), (iid, mark(2))], "the version after the erase is new data");
    }

    #[test]
    fn relation_batches_of_a_column_written_at_several_widths_stay_within_their_charge() {
        let memory = MemoryBudget::new(1 << 28);
        let mut live = LiveTable::new(TableRef::new("public", "docs"), TrieConfig::default());
        for tx in 0..128i64 {
            let events = (tx * 64..tx * 64 + 64).map(|n| {
                let id = match (n - tx * 64) % 3 { 0 => Value::I16(n as i16), 1 => Value::I32(n as i32), _ => Value::I64(n) };
                StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid: test_iid(&TableRef::new("public", "docs"), &EntityId::Integer(n)), system_from: Timestamp(tx), valid_time: Interval::ALL,
                    operation: StoredOperation::Put(StructFields::from([("_id".into(), id), ("sku".into(), Value::Utf8(format!("sku-{n}")))])), recency: None }
            }).collect::<Vec<_>>();
            live = live.append(&TableWrite::new(StructFields::new(), Some(IndexBatch::copy_events(&events, &StructFields::new(), &memory).unwrap())), Timestamp(tx)).unwrap();
        }
        assert_eq!(live.relation().len(), 128);
        assert_eq!(live.row_count(), 8192);
        drop(live);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn a_batch_walks_prefixes_in_order_and_returns_each_requested_history_in_input_order() {
        let memory = MemoryBudget::new(1 << 26);
        let docs = TableRef::new("public", "docs");
        let mut live = LiveTable::new(docs.clone(), TrieConfig::new(4, 4).unwrap());
        for id in 0..32 { live = live.append(&put(id, &memory), Timestamp(id)).unwrap(); }
        assert!(live.trie().leaves().len() > 1);
        let iid = |id| test_iid(&docs, &EntityId::Integer(id));
        let mut keys = (0..40).map(iid).collect::<Vec<_>>();
        keys.sort_unstable();
        let shuffled = [8, 2, 8, 55, 1, 21, 33].map(iid);
        for budget in [memory.prepay(1 << 20).unwrap(), Arc::clone(&memory)] {
            for ids in [&keys[..], &shuffled[..]] {
                let batch = live.batch_iid_rows(ids, &budget).unwrap();
                assert_eq!(batch.len(), ids.len());
                for (&id, (rows, span)) in ids.iter().zip(batch) {
                    let found = span.map(|at| rows.as_ref().unwrap().headers[at]).collect::<Vec<_>>();
                    assert_eq!(found, live.iid_headers(id).unwrap().collect::<Vec<_>>());
                }
            }
        }
    }

    #[test]
    fn a_prepaid_point_funds_only_its_history_and_cannot_borrow_cached_rows() {
        let docs = TableRef::new("public", "docs");
        let memory = MemoryBudget::new(1 << 26);
        let mut live = LiveTable::new(docs.clone(), TrieConfig::default());
        for id in 0..66 { live = live.append(&put(id, &memory), Timestamp(id)).unwrap(); }
        let cached = live.located_rows(live.trie().leaves()[0]).unwrap();
        let held = memory.used_bytes();
        let private = memory.prepay(1024).unwrap();
        let denied = memory.prepay(1).unwrap();
        for id in [7, 65, 99] {
            let iid = test_iid(&docs, &EntityId::Integer(id));
            let (rows, range) = live.iid_rows(iid, Some(&private)).unwrap();
            let rows = rows.unwrap();
            assert!(!Arc::ptr_eq(&rows, &cached));
            assert_eq!(rows.headers.len(), usize::from(id != 99));
            assert_eq!(&rows.headers[range], live.iid_headers(iid).unwrap().collect::<Vec<_>>().as_slice());
            assert!(private.used_bytes() > 0);
            drop(rows);
            assert_eq!(private.used_bytes(), 0);
            assert!(live.iid_rows(iid, Some(&denied)).is_err_and(|error| error.is_memory_exhausted()));
            assert_eq!(denied.used_bytes(), 0);
        }
        drop((private, denied));
        assert_eq!(memory.used_bytes(), held);
    }

    #[test]
    fn sparse_writer_probes_keep_pending_history_and_reuse_only_funded_rows() {
        let docs = TableRef::new("public", "docs");
        let iid = |id| test_iid(&docs, &EntityId::Integer(id));
        let memory = MemoryBudget::new(1 << 26);
        let mut live = LiveTable::new(docs.clone(), TrieConfig::default());
        for id in 0..128 { live = live.append(&put(id, &memory), Timestamp(id)).unwrap(); }
        let pending = [7, 128].map(|id| StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None, iid: iid(id),
            system_from: Timestamp(128), valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(id))])), recency: None,
        });
        let batch = IndexBatch::copy_events(&pending, &StructFields::new(), &memory).unwrap();
        live = live.append(&TableWrite::new(StructFields::new(), Some(batch)), Timestamp(128)).unwrap();
        let leaf = live.trie().leaves()[0];
        assert_eq!((leaf.data().len(), leaf.pending().len()), (128, 2));
        let held = memory.used_bytes();
        let keys = [128, 7, 999, 9, 7].map(iid);
        let sparse = live.read_set_rows(&keys, &memory).unwrap();
        assert_eq!(sparse.len(), keys.len());
        assert!(memory.used_bytes() > held);
        for (&key, (rows, span)) in keys.iter().zip(&sparse) {
            let rows = rows.as_ref().unwrap();
            assert_eq!(rows.headers.len(), 4);
            let expected = live.iid_headers(key).unwrap().collect::<Vec<_>>();
            assert_eq!(&rows.headers[span.clone()], expected.as_slice());
            for at in span.clone() { assert_eq!(live.header_at(rows.located[at]).unwrap(), rows.headers[at]); }
        }
        let (rows, range) = &sparse[1];
        assert_eq!(rows.as_ref().unwrap().headers[range.clone()].iter().map(|h| h.system_from).collect::<Vec<_>>(),
            [Timestamp(128), Timestamp(7)]);
        drop(sparse);
        let absent = live.read_set_rows(&[iid(999), iid(998)], &memory).unwrap();
        assert!(absent.iter().all(|(rows, span)| rows.is_none() && span.is_empty()));
        assert_eq!(memory.used_bytes(), held);

        let dense = live.read_set_rows(&[1, 2, 3, 4, 5].map(iid), &memory).unwrap();
        let cached = dense[0].0.as_ref().unwrap();
        assert_eq!(cached.headers.len(), 130);
        let funded = live.read_set_rows(&keys, &memory).unwrap();
        assert!(funded.iter().all(|(rows, _)| Arc::ptr_eq(rows.as_ref().unwrap(), cached)));
        let prepaid = memory.prepay(1 << 20).unwrap();
        let private = live.read_set_rows(&keys, &prepaid).unwrap();
        assert!(private.iter().all(|(rows, _)| !Arc::ptr_eq(rows.as_ref().unwrap(), cached)));
        assert!(prepaid.used_bytes() > 0);
        drop(private);
        assert_eq!(prepaid.used_bytes(), 0);
    }

    #[test]
    fn a_snapshot_locates_a_leaf_once_and_a_later_append_relocates_it() {
        let memory = MemoryBudget::new(1 << 26);
        let mut live = LiveTable::new(TableRef::new("public", "docs"), TrieConfig::default());
        for id in 0..3 { live = live.append(&put(id, &memory), Timestamp(id)).unwrap(); }
        let leaf = live.trie().leaves()[0];
        let located = live.located_rows(leaf).unwrap();
        assert!(Arc::ptr_eq(&located, &live.located_rows(leaf).unwrap()));
        let puts = located.puts().unwrap();
        assert_eq!(puts.iid_count, 3);
        assert_eq!((puts.oldest.system_from, puts.newest.system_from), (Timestamp(0), Timestamp(2)));
        assert_eq!(located.headers.iter().map(|header| header.system_from).collect::<OrderedSet<_>>(), (0..3).map(Timestamp).collect());
        let appended = live.append(&put(3, &memory), Timestamp(3)).unwrap();
        assert_eq!(appended.relation().len(), 4);
        for id in 0..3 {
            let iid = test_iid(&TableRef::new("public", "docs"), &EntityId::Integer(i64::from(id)));
            assert_eq!(live.iid(id).unwrap(), iid);
            assert_eq!(appended.iid(id).unwrap(), iid);
            assert_eq!(appended.header_at(appended.locate(id).unwrap()).unwrap(), live.header(id).unwrap());
        }
        let relocated = appended.located_rows(appended.trie().leaves()[0]).unwrap();
        assert!(!Arc::ptr_eq(&located, &relocated));
        assert_eq!(relocated.puts().unwrap().newest.system_from, Timestamp(3));
        assert_eq!(located.puts().unwrap().newest.system_from, Timestamp(2));
        assert_eq!(relocated.headers.len(), 4);
        for (at, header) in relocated.located.iter().zip(&relocated.headers) { assert_eq!(appended.header_at(*at).unwrap(), *header); }
        drop((located, relocated, live, appended));
        assert_eq!(memory.used_bytes(), 0, "located rows are released with the table that holds them");
    }

    #[test]
    fn live_relation_packs_single_row_writes_with_long_string_ids() {
        let memory = MemoryBudget::new(1 << 26);
        let table = TableRef::new("public", "keys");
        let mut live = LiveIndex::new(None, TrieConfig::default());
        let mut saved = None;
        for id in 0..1000i64 {
            let key = format!("{id:032x}/0");
            let event = StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid: test_iid(&table, &EntityId::String(key.clone())), system_from: Timestamp(id), valid_time: Interval::ALL,
                operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::Utf8(key))])), recency: None };
            let batch = IndexBatch::copy_events(&[event], &StructFields::new(), &memory).unwrap();
            let write = TableWrite::new(StructFields::new(), Some(batch));
            let transaction = TransactionKey { tx_id: rtdb_storage_encoding::position::TxId(id), system_time: Timestamp(id) };
            let staged = StagedWrite::new(transaction, live.latest_completed_tx(), BTreeMap::from([(table.clone(), write)])).unwrap();
            live = live.apply(&staged).unwrap_or_else(|error| panic!("row {id}: {error:?}"));
            if id == 99 { saved = Some(live.clone()); }
        }
        let rows = &live.tables()[&table];
        assert_eq!(rows.row_count(), 1000);
        assert!(rows.relation().len() <= 14);
        let sizes = rows.relation().iter().map(|(_, batch)| batch.len()).collect::<Vec<_>>();
        assert_eq!(sizes, [[128; 7].as_slice(), &[64], &[8; 5]].concat());
        assert_eq!(rows.relation().starts(), rows.relation().iter().map(|(start, _)| *start).collect::<Vec<_>>().as_slice());
        assert!(live.live_batch_bytes() < 4_096 * 1000);
        for id in 0..1000u32 {
            assert_eq!(rows.header(id).unwrap().system_from, Timestamp(i64::from(id)));
        }
        let saved = saved.unwrap();
        let prior = &saved.tables()[&table];
        assert_eq!(prior.row_count(), 100);
        assert_eq!(prior.relation().starts(), prior.relation().iter().map(|(start, _)| *start).collect::<Vec<_>>().as_slice());
        for id in 0..100u32 {
            assert_eq!(prior.header(id).unwrap(), rows.header(id).unwrap());
        }
        drop(saved);
        assert_eq!(live.live_batch_bytes(), memory.used_bytes() as u64);
        let head = live.latest_completed_tx().unwrap();
        assert_eq!(live.seal().absorb(head).unwrap().live_batch_bytes(), 0);
    }

    #[test]
    fn grouped_binary_keys_charge_the_batch_that_introduces_each_key() {
        let table = rtdb_fold_core::temporal::time_map::receipts_table();
        let root = MemoryBudget::new(1 << 24);
        let first = root.scope_with_limit(1 << 21);
        let second = root.scope_with_limit(1 << 21);
        let stage = |memory: &Arc<MemoryBudget>, id: i64, predecessor, key: u8| {
            let system_time = Timestamp(id * 10);
            let event = StoredEvent {
                position: None, origin: None, commit_position: 0, entity_key: None,
                iid: test_iid(&table, &EntityId::Binary(vec![key])),
                system_from: system_time, valid_time: Interval::ALL,
                operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::Binary(vec![key]))])),
                recency: None,
            };
            let batch = IndexBatch::copy_events(&[event], &StructFields::new(), memory).unwrap();
            let tx_key = TransactionKey { tx_id: rtdb_storage_encoding::position::TxId(id), system_time };
            StagedWrite::new(tx_key, predecessor, BTreeMap::from([
                (table.clone(), TableWrite::new(StructFields::new(), Some(batch))),
            ])).unwrap()
        };
        let a = stage(&first, 1, None, 1);
        let b = stage(&second, 2, Some(a.tx_key()), 2);
        let repeated = stage(&second, 2, Some(a.tx_key()), 1);
        let live = LiveIndex::new(None, TrieConfig::default());
        let usage = || (first.used_bytes(), second.used_bytes());
        let baseline = usage();
        let blocked = second.reserve(second.limit_bytes() - second.used_bytes()).unwrap();
        assert!(live.apply_group(&[&a, &b]).is_err());
        assert_eq!(second.refused_count(), 1);
        assert!(live.apply_group(&[&a, &repeated]).unwrap().tables()[&table].has_binary_keys());
        drop(blocked);
        assert_eq!(usage(), baseline);
        let next = live.apply_group(&[&a, &b]).unwrap();
        assert!(first.used_bytes() > baseline.0);
        assert!(second.used_bytes() > baseline.1);
        drop(next);
        assert_eq!(usage(), baseline);
    }

    #[test]
    fn live_index_apply_group_matches_sequential_apply() {
        let seq_memory = MemoryBudget::new(1 << 24);
        let grp_memory = MemoryBudget::new(1 << 24);
        let items = TableRef::new("public", "items");
        let bin_table = TableRef::new("public", "blobs");

        let mut sequential = LiveIndex::new(None, TrieConfig::default());
        let mut group_writes = Vec::new();
        let mut prev = None;
        for id in 1..=40i64 {
            let key_bytes = format!("k-{id:04}").into_bytes();
            let make_staged = |mem: &Arc<MemoryBudget>, predecessor: Option<TransactionKey>| {
                let item_event = StoredEvent {
                    position: None, origin: None, commit_position: 0, entity_key: None,
                    iid: test_iid(&items, &EntityId::Integer(id)),
                    system_from: Timestamp(id * 10), valid_time: Interval::ALL,
                    operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(id))])),
                    recency: None,
                };
                let bin_event = StoredEvent {
                    position: None, origin: None, commit_position: 0, entity_key: None,
                    iid: test_iid(&bin_table, &EntityId::Binary(key_bytes.clone())),
                    system_from: Timestamp(id * 10), valid_time: Interval::ALL,
                    operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::Binary(key_bytes.clone()))])),
                    recency: None,
                };
                let item_batch = IndexBatch::copy_events(&[item_event], &StructFields::new(), mem).unwrap();
                let bin_batch = IndexBatch::copy_events(&[bin_event], &StructFields::new(), mem).unwrap();
                let tx_key = TransactionKey { tx_id: rtdb_storage_encoding::position::TxId(id), system_time: Timestamp(id * 10) };
                StagedWrite::new(tx_key, predecessor, BTreeMap::from([
                    (items.clone(), TableWrite::new(StructFields::new(), Some(item_batch))),
                    (bin_table.clone(), TableWrite::new(StructFields::new(), Some(bin_batch))),
                ])).unwrap()
            };
            let seq_staged = make_staged(&seq_memory, sequential.latest_completed_tx());
            sequential = sequential.apply(&seq_staged).unwrap();
            let grp_staged = make_staged(&grp_memory, prev);
            prev = Some(grp_staged.tx_key());
            group_writes.push(grp_staged);
        }

        let refs: Vec<&StagedWrite> = group_writes.iter().collect();
        let grouped = LiveIndex::new(None, TrieConfig::default()).apply_group(&refs).unwrap();
        drop(group_writes);

        assert_eq!(grouped.latest_completed_tx(), sequential.latest_completed_tx());
        assert_eq!(grouped.row_count(), sequential.row_count());
        for table in [&items, &bin_table] {
            let seq_t = &sequential.tables()[table];
            let grp_t = &grouped.tables()[table];
            assert_eq!(grp_t.row_count(), seq_t.row_count());
            for row in 0..seq_t.row_count() {
                assert_eq!(grp_t.header(row).unwrap(), seq_t.header(row).unwrap());
            }
            assert_eq!(
                grp_t.ordered_events().unwrap().iter().map(|e| e.header).collect::<Vec<_>>(),
                seq_t.ordered_events().unwrap().iter().map(|e| e.header).collect::<Vec<_>>(),
            );
        }
        assert_eq!(
            grouped.tables()[&bin_table].binary_ids(b"k-0005", b"k-0010").collect::<Vec<_>>(),
            sequential.tables()[&bin_table].binary_ids(b"k-0005", b"k-0010").collect::<Vec<_>>(),
        );
        assert!(grouped.live_batch_bytes() > 0 && grouped.live_batch_bytes() <= grp_memory.used_bytes() as u64);
        let head = grouped.latest_completed_tx().unwrap();
        let absorbed = grouped.seal().absorb(head).unwrap();
        assert_eq!(absorbed.live_batch_bytes(), 0);
        drop(grouped);
        drop(absorbed);
        assert_eq!(grp_memory.used_bytes(), 0);
    }

}

mod cut_tests {
    use super::*;
use arrow_array::Array;

    fn put(live: &LiveIndex, table: &TableRef, id: i64, memory: &Arc<MemoryBudget>) -> LiveIndex {
        let event = StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid: test_iid(table, &EntityId::Integer(id)),
            system_from: Timestamp(id), valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(id))])), recency: None };
        let batch = IndexBatch::copy_events(&[event], &StructFields::new(), memory).unwrap();
        let key = TransactionKey { tx_id: rtdb_storage_encoding::position::TxId(id), system_time: Timestamp(id) };
        let staged = StagedWrite::new(key, live.latest_completed_tx(), BTreeMap::from([(table.clone(), TableWrite::new(StructFields::new(), Some(batch)))])).unwrap();
        live.apply(&staged).unwrap()
    }

    fn key(id: i64) -> TransactionKey { TransactionKey { tx_id: rtdb_storage_encoding::position::TxId(id), system_time: Timestamp(id) } }

    #[test]
    fn a_flush_cut_freezes_one_segment_and_absorb_drops_exactly_its_rows() {
        let memory = MemoryBudget::new(1 << 24);
        let (docs, other) = (TableRef::new("public", "docs"), TableRef::new("public", "other"));
        let live = put(&put(&LiveIndex::new(None, TrieConfig::default()), &docs, 1, &memory), &other, 2, &memory);
        let sealed = put(&live.seal(), &docs, 3, &memory);
        assert_eq!(sealed.last_writes(), &imbl::ordmap! { Arc::new(docs.clone()) => key(3), Arc::new(other.clone()) => key(2) });
        assert_eq!(sealed.batch_times().keys().copied().collect::<Vec<_>>(), [1, 2, 3]);

        let one = rtdb_storage_encoding::coord::Version(1);
        assert_eq!(sealed.oldest_rows(), BTreeMap::from([(docs.clone(), one), (other.clone(), one)]));

        let frozen = sealed.freeze(key(2)).unwrap();
        assert_eq!(frozen.tables().map(|(table, _)| table.clone()).collect::<Vec<_>>(), [docs.clone(), other.clone()]);
        assert!(sealed.freeze(key(1)).is_err(), "a cut inside a segment is refused");

        let absorbed = sealed.absorb(frozen.hi()).unwrap();
        assert_eq!(absorbed.flushed(), Some(key(2)));
        assert_eq!(absorbed.row_count(), 1);
        assert_eq!(absorbed.oldest_rows(), BTreeMap::from([(docs.clone(), rtdb_storage_encoding::coord::Version(3))]));
        assert_eq!(absorbed.last_writes(), &imbl::ordmap! { Arc::new(docs.clone()) => key(3) });
        assert_eq!(absorbed.batch_times().keys().copied().collect::<Vec<_>>(), [3]);
        assert_eq!(absorbed.point(&docs, test_iid(&docs, &EntityId::Integer(1)), &memory).unwrap(), Vec::new());
        assert_eq!(absorbed.point(&docs, test_iid(&docs, &EntityId::Integer(3)), &memory).unwrap().len(), 1);
    }
}

#[test]
fn a_live_table_holding_an_erase_says_so_and_one_without_does_not() {
    let memory = MemoryBudget::new(16 << 20);
    let table = TableRef::new("public", "docs");
    let fields = StructFields::from([("v".into(), Value::I64(7).logical_type().maybe())]);
    let live_of = |operations: Vec<StoredOperation>| {
        let events: Vec<_> = operations.into_iter().enumerate().map(|(index, operation)| StoredEvent {
            position: Some(EventPosition { transaction: rtdb_storage_encoding::position::TxId(1), ordinal: index as u64 }),
            origin: None, entity_key: None, iid: Iid([1; 16]), system_from: Timestamp(1), commit_position: 0,
            valid_time: Interval::ALL, operation, recency: None,
        }).collect();
        let batch = IndexBatch::new(rtdb_format::batch::copy_event_batch(&events, Some(fields.clone()), None).unwrap(), &memory).unwrap();
        LiveTable::new(table.clone(), TrieConfig::default()).append(&TableWrite::new(fields.clone(), Some(batch)), Timestamp(1)).unwrap()
    };
    let put = || StoredOperation::Put(StructFields::from([("v".into(), Value::I64(7))]));
    assert!(!live_of(vec![put(), StoredOperation::DELETE]).holds_erase().unwrap());
    assert!(live_of(vec![put(), StoredOperation::Erase]).holds_erase().unwrap());
    let written = live_of(vec![put()]);
    for (erase, reached) in [(0, false), (1, true), (2, true)] {
        assert_eq!(written.may_hold_erased_by(rtdb_storage_encoding::coord::Version(erase)).unwrap(), reached, "an erase of exact versions at {erase}");
    }
}

#[test]
fn a_transaction_s_writes_layer_over_another_base_as_over_its_own() {
    let memory = MemoryBudget::new(1 << 20);
    let docs = TableRef::new("public", "docs");
    let key = TransactionKey { tx_id: rtdb_storage_encoding::position::TxId(3), system_time: Timestamp(10) };
    let mut transaction = TransactionBuffer::new(TestBase::empty(), key, Arc::clone(&memory)).unwrap();
    let valid = Interval::new(Timestamp(10), Timestamp::MAX).unwrap();
    transaction.put(docs.clone(), StructFields::from([("_id".into(), Value::I64(1))]), valid).unwrap();

    let other = TestBase { basis: Some(TransactionKey { tx_id: rtdb_storage_encoding::position::TxId(2), system_time: Timestamp(9) }), ..TestBase::empty() };
    let own = transaction.snapshot().unwrap();
    let over = transaction.snapshot_over(&other).unwrap();
    assert!(over.contains_table(&docs), "another shard's part reads the transaction's own writes");
    assert_eq!(over.basis, Some(key));
    assert!(Arc::ptr_eq(&own.segments[&docs], &over.segments[&docs]), "both layer the one segment the transaction wrote");
    assert!(!other.contains_table(&docs), "the base it layers over is left as it was");
}

#[test]
fn a_batch_after_another_of_its_table_pays_for_its_rows_alone() {
    let memory = MemoryBudget::new(16 << 20);
    let table = TableRef::new("public", "docs");
    let event = |id: i64, extra: Option<&str>| {
        let mut doc = StructFields::from([("_id".to_string(), Value::I64(id))]);
        for key in 0..12 { doc.insert(format!("field_{key:02}"), Value::Utf8(format!("{id}-{key}"))); }
        if let Some(name) = extra { doc.insert(name.to_string(), Value::I64(id)); }
        StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None,
            iid: test_iid(&table, &EntityId::Integer(id)), system_from: Timestamp(1), valid_time: Interval::ALL,
            operation: StoredOperation::Put(doc), recency: None,
        }
    };
    let none = StructFields::new();
    let first = IndexBatch::copy_events(&[event(1, None)], &none, &memory).unwrap();
    let after_first = memory.used_bytes();
    let second = IndexBatch::copy_events_with_hint(&[event(2, None)], &none, Some(&first), &memory).unwrap();
    assert!(Arc::ptr_eq(first.arrow().schema_ref(), second.arrow().schema_ref()));
    let rows = memory.used_bytes() - after_first;
    assert!(rows < 4096 && rows * 4 < after_first, "one row was charged {rows} bytes after {after_first}");

    // The same rows without an earlier batch are the same batch.
    let alone = IndexBatch::copy_events(&[event(2, None)], &none, &memory).unwrap();
    assert_eq!(alone.arrow(), second.arrow());
    assert_eq!((alone.put_types(), alone.put_field_types()), (second.put_types(), second.put_field_types()));

    // Other columns take a schema of their own, and the charge for the shared one stays until its last batch goes.
    let wider = IndexBatch::copy_events_with_hint(&[event(3, Some("more"))], &none, Some(&second), &memory).unwrap();
    assert_ne!(wider.arrow().schema_ref(), second.arrow().schema_ref());
    drop((alone, wider));
    let held = memory.used_bytes();
    drop(first);
    assert!(held - memory.used_bytes() < 4096);
    drop(second);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn joining_compact_batches_stays_compact_and_preserves_every_cell() {
    use rtdb_storage_encoding::{list_value::ListValue, position::TxId, time::EventPosition};
    let memory = MemoryBudget::new(16 << 20);
    let table = TableRef::new("public", "docs");
    let event = |id: i64, units: &[&[u8]]| {
        let doc = StructFields::from([
            ("_id".to_string(), Value::Binary(format!("row-{id}").into_bytes())),
            ("_units".to_string(), Value::List(ListValue::from_binary_slices(units.iter().copied()))),
            ("body".to_string(), Value::Utf8(format!("payload-{id}"))),
        ]);
        StoredEvent {
            position: Some(EventPosition { transaction: TxId(id), ordinal: 0 }),
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: test_iid(&table, &EntityId::Integer(id)),
            system_from: Timestamp(id),
            valid_time: Interval::ALL,
            operation: StoredOperation::Put(doc),
            recency: None,
        }
    };
    let none = StructFields::new();
    let template = IndexBatch::copy_events_with_template(&[event(1, &[b"u0"])], &none, None, None, &memory).unwrap();
    let first = IndexBatch::copy_events_with_template(&[event(2, &[b"u1", b"u2"])], &none, Some(&template), None, &memory).unwrap();
    let second = IndexBatch::copy_events_with_template(&[event(3, &[b"u3"])], &none, Some(&template), None, &memory).unwrap();
    assert!(first.is_compact() && second.is_compact());

    let packed = IndexBatch::try_join_live_run(&[&first, &second]).unwrap();
    assert!(packed.is_compact(), "joining compact batches must stay compact without Arrow materialization");
    assert_eq!(packed.len(), 2);
    assert_eq!(packed.read_event(0).unwrap(), event(2, &[b"u1", b"u2"]));
    assert_eq!(packed.read_event(1).unwrap(), event(3, &[b"u3"]));
    assert_eq!(packed.put_binary_cell(0, "_id").unwrap(), Some(b"row-2".as_slice()));
    assert_eq!(packed.put_binary_cell(1, "_id").unwrap(), Some(b"row-3".as_slice()));
    // Lazy Arrow materialization on the joined compact batch must reproduce identical events.
    assert_eq!(packed.view().read_event(0).unwrap(), event(2, &[b"u1", b"u2"]));
    assert_eq!(packed.view().read_event(1).unwrap(), event(3, &[b"u3"]));
}
