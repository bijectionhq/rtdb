use arrow_array::ArrayRef;
use arrow_schema::Schema;
use rtdb_unit_store::cache::BufferPool;
use rtdb_query::{PreparedQuery, QueryCursor, QueryOptions};
use rtdb_fold_persisted::read::over_bare_snapshot;
use rtdb_storage_encoding::position::{TransactionKey, TxId};
use rtdb_storage_encoding::id::EntityId;
use rtdb_tx_contract::transaction_api::submission::SubmitOptions;
use tokio_util::sync::CancellationToken;

use super::*;
use super::super::{OpenTransaction, ResolveContext};

#[derive(Clone, Copy)]
enum MutationKind { Put, Delete }

#[test]
fn derived_key_moves_into_the_reserved_slot_and_updates_preserve_field_order() -> Result<()> {
    use arrow_array::{Int64Array, StructArray};
    use arrow_schema::Field;
    use rtdb_storage_encoding::id::PlacementClass;

    let doc = StructArray::new(
        ["a", "b", "c"].map(|name| Field::new(name, DataType::Int64, false)).into_iter().collect(),
        [1_i64, 2, 3].map(|n| Arc::new(Int64Array::from(vec![n])) as ArrayRef).into(),
        None,
    );
    let field = Field::new("doc", doc.data_type().clone(), false);
    let mut cells = keyed_cells(&doc, 0, 1)?;
    assert_eq!(OutputColumn::new(&field, &doc)?.read(0)?, Value::Struct(cells.clone()));
    assert!(cells.capacity() >= 4);
    let capacity = cells.capacity();
    let columns = ["b".to_owned(), "a".to_owned()];
    let id = rtdb_format_keys::ordered_index_key::primary_key(&columns, &cells)?;
    let EntityId::String(text) = &id else { panic!() };
    let address = text.as_ptr();
    let table = TableRef::new("public", "items");
    let rows = RowIids::new(rtdb_keys::memory::lineage_keys().table(&table), PlacementClass::Home);
    assert_eq!(keyed_iid(&rows, &table, &id, &cells, false)?, rows.of(&id, None).unwrap());
    install_derived_id(&mut cells, id);
    assert_eq!(cells.capacity(), capacity);
    let Some(Value::Utf8(text)) = cells.get("_id") else { panic!() };
    assert_eq!(text.as_ptr(), address);
    cells.insert("d".into(), Value::Null);
    let key = cells.get_key_value("_id").unwrap().0.as_ptr();
    let replacement = EntityId::String("new".into());
    assert!(keyed_iid(&rows, &table, &replacement, &cells, false).is_err());
    assert_eq!(keyed_iid(&rows, &table, &replacement, &cells, true)?, rows.of(&replacement, None).unwrap());
    install_derived_id(&mut cells, replacement);
    assert_eq!(cells.keys().map(String::as_str).collect::<Vec<_>>(), ["a", "b", "c", "_id", "d"]);
    assert_eq!(cells.get_key_value("_id").unwrap().0.as_ptr(), key);
    assert_eq!(cells.get("_id"), Some(&Value::Utf8("new".into())));
    Ok(())
}

#[test]
fn put_keys_follow_the_selected_struct_and_offset_in_each_placement() -> Result<()> {
    use arrow_array::{FixedSizeBinaryArray, Int32Array, StringArray, StructArray, UnionArray};
    use arrow_schema::{Field, UnionFields};
    use rtdb_storage_encoding::id::PlacementClass;

    let text = StructArray::new(
        vec![Field::new("_id", DataType::Utf8, false), Field::new("place", DataType::Int32, false)].into(),
        vec![Arc::new(StringArray::from(vec!["skip", "a", "b"])), Arc::new(Int32Array::from(vec![0, 1, 2]))], None,
    ).slice(1, 2);
    let number = StructArray::new(
        vec![Field::new("place", DataType::Utf8, false), Field::new("_id", DataType::Int32, false)].into(),
        vec![Arc::new(StringArray::from(vec!["elsewhere"])), Arc::new(Int32Array::from(vec![-5]))], None,
    );
    let fields = UnionFields::try_new([2, 4], [
        Field::new("text", text.data_type().clone(), false), Field::new("number", number.data_type().clone(), false),
    ]).unwrap();
    let docs = UnionArray::try_new(fields, vec![2, 2, 4, 2].into(), Some(vec![1, 0, 0, 1].into()), vec![
        Arc::new(text), Arc::new(number),
    ]).unwrap();
    let batch = RecordBatch::try_from_iter([("doc", Arc::new(docs) as ArrayRef)]).unwrap();
    let table = rtdb_keys::memory::lineage_keys().table(&TableRef::new("public", "items"));
    let memory = MemoryBudget::new(1 << 20);
    for class in [
        PlacementClass::Home, PlacementClass::PartitionBy { column: "_id".into() },
        PlacementClass::PartitionBy { column: "place".into() },
    ] {
        let rows = RowIids::new(table.clone(), class);
        let derived = derive_put_iids(&batch, &rows, &memory)?;
        let iids = derived.array().as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap();
        for (row, (id, locality)) in [
            (EntityId::String("b".into()), EntityId::Integer(2)),
            (EntityId::String("a".into()), EntityId::Integer(1)),
            (EntityId::Integer(-5), EntityId::String("elsewhere".into())),
            (EntityId::String("b".into()), EntityId::Integer(2)),
        ].iter().enumerate() {
            assert_eq!(Iid::from_slice(iids.value(row))?, rows.of(id, Some(locality)).unwrap());
        }
    }
    assert_eq!(memory.used_bytes(), 0);
    Ok(())
}

#[test]
fn put_keys_judge_the_raw_id_before_opening_a_required_locality() -> Result<()> {
    use arrow_array::{Int32Array, StringArray, StructArray};
    use arrow_schema::Field;
    use rtdb_storage_encoding::id::PlacementClass;

    let malformed = Field::new("place", DataType::Int32, false)
        .with_metadata([("ARROW:extension:name".to_owned(), "unknown".to_owned())].into());
    let document = StructArray::new(
        vec![Field::new("_id", DataType::Utf8, true), malformed.clone()].into(),
        vec![Arc::new(StringArray::from(vec![None, Some("ok")])), Arc::new(Int32Array::from(vec![0, 1]))], None,
    );
    let table = rtdb_keys::memory::lineage_keys().table(&TableRef::new("public", "items"));
    let placed = RowIids::new(table.clone(), PlacementClass::PartitionBy { column: "place".into() });
    let mut keys = PutKeyColumns::new(&document, &placed)?;
    assert_eq!(keys.iid(0).unwrap_err(), Value::Null.entity_id().unwrap_err());
    assert!(keys.locality.is_none());
    assert_eq!(keys.iid(1).unwrap_err(), rtdb_columnar::from_field(&malformed).unwrap_err());
    let home = RowIids::new(table.clone(), PlacementClass::Home);
    assert_eq!(PutKeyColumns::new(&document, &home)?.iid(1)?, table.of(&EntityId::String("ok".into())));
    for rejected in [Value::Binary(vec![1]), Value::U64(7), Value::DateDay(0)] {
        let ty = rejected.logical_type();
        let document = StructArray::new(
            vec![rtdb_columnar::to_field("_id", &ty)?].into(),
            vec![rtdb_columnar::copy_array(&ty, std::slice::from_ref(&rejected))?], None,
        );
        assert_eq!(PutKeyColumns::new(&document, &placed)?.iid(0).unwrap_err(), rejected.entity_id().unwrap_err());
    }
    Ok(())
}

#[test]
fn buffered_argument_put_derives_iids_in_page_order_and_releases_input_pages() -> Result<()> {
    use arrow_array::{Int64Array, StructArray, TimestampMicrosecondArray};
    use arrow_schema::Field;

    let input = MemoryBudget::new(1 << 20);
    let output = MemoryBudget::new(1 << 20);
    let page = |id, from| {
        let doc = StructArray::new(
            vec![Field::new("_id", DataType::Int64, false)].into(),
            vec![Arc::new(Int64Array::from(vec![id]))],
            None,
        );
        let columns = [
            ("doc", Arc::new(doc) as ArrayRef),
            ("_valid_from", Arc::new(TimestampMicrosecondArray::from(vec![from]).with_timezone("UTC"))),
            ("_valid_to", Arc::new(TimestampMicrosecondArray::from(vec![None::<i64>]).with_timezone("UTC"))),
        ];
        FundedBatch::admit_raw(RecordBatch::try_from_iter(columns).unwrap(), &input)
    };
    let table = TableRef::new("public", "items");
    let iids = rtdb_keys::memory::lineage_keys().table(&table);
    let rows = RowIids::new(iids.clone(), rtdb_storage_encoding::id::PlacementClass::Home);
    let put = encode_argument_put(page(2, 20)?, vec![page(1, 30)?], &rows, Timestamp(10), &output)?
        .expect("scalar argument pages can be buffered");
    assert_eq!(input.used_bytes(), 0);

    let events = rtdb_format::batch::EventBatch::new(put.as_record_batch().clone())?;
    for (row, (id, from)) in [(2, 20), (1, 30)].into_iter().enumerate() {
        let header = events.header(row)?;
        assert_eq!(header.iid, iids.of(&EntityId::Integer(id)));
        assert_eq!(header.valid_time, Interval::new(Timestamp(from), Timestamp::MAX)?);
    }
    Ok(())
}

fn put_events(
    batch: &RecordBatch, system_time: Timestamp, mut append: impl FnMut(StoredEvent) -> Result<()>,
) -> Result<()> {
    let headers = mutation_put_headers(batch, system_time)?;
    let documents = mutation_column(batch, "doc")?;
    for (row, header) in headers.enumerate() {
        let header = header?;
        let Value::Struct(document) = documents.read(row)? else {
            return Err(Anomaly::from_code(crate::errors::MUTATION_DOCUMENT, "Put mutation has no document"));
        };
        append(StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid: header.iid,
            system_from: system_time, valid_time: header.valid_time, operation: StoredOperation::Put(document), recency: None })?;
    }
    Ok(())
}

/// The events a mutation's output writes when every cell is read through `read_value`, as each row once was.
async fn events_read_row_by_row(mut cursor: QueryCursor, kind: MutationKind, iids: &rtdb_storage_encoding::id::TableIids, system_time: Timestamp) -> Vec<StoredEvent> {
    let mut events = Vec::new();
    while let Some(batch) = cursor.next_batch().await.unwrap() {
        let (batch, schema) = (batch.as_record_batch(), batch.schema());
        let cell = |name: &str, row| { let index = schema.index_of(name).unwrap(); rtdb_columnar::read_value(schema.field(index), batch.column(index).as_ref(), row).unwrap() };
        for row in 0..batch.num_rows() {
            let iid = match kind {
                MutationKind::Put => {
                    let Value::Struct(document) = cell("doc", row) else { panic!("a document") };
                    iids.of(&document.get("_id").expect("an _id").entity_id().unwrap())
                }
                _ => { let Value::FixedSizeBinary(iid) = cell("_iid", row) else { panic!("an IID") }; Iid::from_slice(&iid).unwrap() }
            };
            let valid_time = interval(timestamp(&cell("_valid_from", row), system_time).unwrap(), timestamp(&cell("_valid_to", row), Timestamp::MAX).unwrap()).unwrap();
            let operation = match kind { MutationKind::Put => { let Value::Struct(document) = cell("doc", row) else { panic!("a document") }; StoredOperation::Put(document) }, MutationKind::Delete => StoredOperation::DELETE };
            events.push(StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid, system_from: system_time, valid_time, operation, recency: None });
        }
    }
    events
}

#[test]
fn scalar_mutation_put_reuses_canonical_buffers_and_preserves_encoded_events() {
    use arrow_array::{BooleanArray, FixedSizeBinaryArray, Int64Array, StringArray, StructArray, TimestampMicrosecondArray, types::Int64Type};
    use arrow_buffer::{BooleanBuffer, NullBuffer, ScalarBuffer};
    use arrow_schema::{Field, TimeUnit as ArrowTimeUnit};

    let memory = MemoryBudget::new(1 << 24);
    let query_memory = MemoryBudget::new(1 << 24);
    let ids = Arc::new(Int64Array::from(vec![1, 2]));
    let clean_null = Arc::new(Int64Array::new(ScalarBuffer::from(vec![8, 0]), Some(NullBuffer::from(vec![true, false]))));
    let strings = Arc::new(StringArray::from(vec!["first", "second"]));
    let sliced = Arc::new(StringArray::from(vec!["prefix", "a", "b", "suffix"]).slice(1, 2));
    let flags = Arc::new(BooleanArray::new(BooleanBuffer::new(vec![0b1111_1101].into(), 0, 2), None));
    let make_documents = |cells: Vec<bool>| StructArray::try_new(vec![
        Arc::new(Field::new("_id", DataType::Int64, false)),
        Arc::new(Field::new("n", DataType::Int64, true)),
        Arc::new(Field::new("nulls", DataType::Int64, true)),
        Arc::new(Field::new("s", DataType::Utf8, false)),
        Arc::new(Field::new("slice", DataType::Utf8, false)),
        Arc::new(Field::new("flags", DataType::Boolean, false)),
        Arc::new(Field::new("clean_null", DataType::Int64, true)),
    ].into(), vec![ids.clone(),
        Arc::new(Int64Array::new(ScalarBuffer::from(vec![7, 99]), Some(NullBuffer::from(cells)))),
        Arc::new(Int64Array::from(vec![None::<i64>; 2])), strings.clone(), sliced.clone(), flags.clone(), clean_null.clone(),
    ], None).unwrap();
    let iids = FixedSizeBinaryArray::try_from_iter([[1_u8; 16], [2; 16]].into_iter()).unwrap();
    let times = DataType::Timestamp(ArrowTimeUnit::Microsecond, Some("UTC".into()));
    let make_columns = |cells| -> Vec<ArrayRef> { vec![Arc::new(iids.clone()),
        Arc::new(TimestampMicrosecondArray::from(vec![None, Some(1)]).with_timezone("UTC")),
        Arc::new(TimestampMicrosecondArray::from(vec![Some(12), None]).with_timezone("UTC")),
        Arc::new(make_documents(cells)),
    ] };
    let columns = make_columns(vec![true, false]);
    let schema = Arc::new(Schema::new(vec![Field::new("_iid", DataType::FixedSizeBinary(16), false),
        Field::new("_valid_from", times.clone(), true), Field::new("_valid_to", times, true),
        Field::new("doc", columns[3].data_type().clone(), false),
    ]));
    let output = FundedBatch::admit_raw(RecordBatch::try_new(Arc::clone(&schema), columns).unwrap(), &query_memory).unwrap();
    let system_time = Timestamp(10);
    let mut events = Vec::new();
    put_events(output.as_record_batch(), system_time, |event| { events.push(event); Ok(()) }).unwrap();
    let expected = rtdb_fold_persisted::live::IndexBatch::copy_events(&events, &StructFields::new(), &memory).unwrap();
    let copied = buffered_put_batch(&[output.as_record_batch()], system_time, &memory).unwrap().unwrap();

    let put = mutation_put_batch(&output, system_time, &memory).unwrap().unwrap();

    assert_eq!(put.as_record_batch(), expected.arrow());
    let encode = |batch: &RecordBatch| rtdb_ipc::funded::encode(batch.schema_ref(), [batch], &memory).unwrap();
    assert_eq!(encode(put.as_record_batch()).as_slice(), encode(copied.as_record_batch()).as_slice());
    let content = put.as_record_batch().column_by_name("op").unwrap().as_union().child(2).as_struct();
    assert_eq!(content.column(0).as_primitive::<Int64Type>().values().as_ptr(), ids.values().as_ptr());
    assert_eq!(content.column(1).as_primitive::<Int64Type>().value(1), 0);
    assert_eq!(content.column(3).as_string::<i32>().value_data().as_ptr(), strings.value_data().as_ptr());
    assert_eq!(content.column(4).as_string::<i32>().value_offsets(), &[0, 1, 2]);
    assert_eq!(content.column(4).as_string::<i32>().value_data(), b"ab");
    assert_eq!(content.column(5).as_boolean().values().inner().as_slice(), &[1]);
    assert_eq!(content.column(6).as_primitive::<Int64Type>().values().as_ptr(), clean_null.values().as_ptr());
    let escaped = content.column(0).clone();
    drop(output);
    assert!(query_memory.used_bytes() > 0);
    drop(put);
    assert!(query_memory.used_bytes() > 0);
    drop(escaped);
    assert_eq!(query_memory.used_bytes(), 0);

    let null_first = RecordBatch::try_new(Arc::clone(&schema), make_columns(vec![false, true])).unwrap();
    let null_first = FundedBatch::admit_raw(null_first, &query_memory).unwrap();
    let mut events = Vec::new();
    put_events(null_first.as_record_batch(), system_time, |event| { events.push(event); Ok(()) }).unwrap();
    let expected = rtdb_fold_persisted::live::IndexBatch::copy_events(&events, &StructFields::new(), &memory).unwrap();
    let put = mutation_put_batch(&null_first, system_time, &memory).unwrap().expect("a null in the first row takes the same way");
    assert_eq!(put.as_record_batch(), expected.arrow());

    let mut invalid_times = make_columns(vec![true, false]);
    invalid_times[2] = Arc::new(TimestampMicrosecondArray::from(vec![Some(12), Some(0)]).with_timezone("UTC"));
    let invalid_times = FundedBatch::admit_raw(RecordBatch::try_new(schema, invalid_times).unwrap(), &query_memory).unwrap();
    assert!(mutation_put_batch(&invalid_times, system_time, &memory).unwrap().is_none());
    let error = put_events(invalid_times.as_record_batch(), system_time, |_| {
        memory.reserve(memory.limit_bytes())?;
        Ok(())
    }).unwrap_err();
    assert_eq!(error.code.name, "rtdb/memory-budget-exceeded");
}

/// The stored type of `b` and of the items of `c` is told by their own cells: neither the first row of `a`, nor the type that
/// the query declared, nor the way that the page takes has a part in it.
#[test]
fn a_column_is_stored_by_its_own_cells_whatever_stands_beside_it() {
    use arrow_array::{Date32Array, Int64Array, ListArray, StructArray, UnionArray, types::Int64Type};
    use arrow_buffer::ScalarBuffer;
    use arrow_schema::{Field, UnionFields};

    let memory = MemoryBudget::new(1 << 24);
    let page = |a: Vec<Option<i64>>, declared: bool| {
        let items = ListArray::from_iter_primitive::<Int64Type, _, _>([Some(vec![Some(1), Some(2)]), Some(vec![])]);
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(a)), Arc::new(Int64Array::from(vec![None::<i64>; 2])), Arc::new(items),
            Arc::new(Int64Array::from(vec![5, 6])), Arc::new(Date32Array::from(vec![None, Some(3)])),
        ];
        let nullable = [true, true, declared, declared, true];
        let fields = ["a", "b", "c", "d", "e"].iter().zip(&columns).zip(nullable)
            .map(|((name, column), nullable)| Field::new(*name, column.data_type().clone(), nullable));
        StructArray::new(fields.collect(), columns, None)
    };
    let value_first = stored_page(&page(vec![Some(1), None], false), &memory).unwrap();
    let null_first = stored_page(&page(vec![None, Some(1)], true), &memory).unwrap();
    assert_eq!(value_first.fields(), null_first.fields());
    let types = |name: &str| { let (_, field) = null_first.fields().find(name).unwrap(); (field.data_type().clone(), field.is_nullable()) };
    assert_eq!(types("a"), (DataType::Int64, true));
    assert_eq!(types("b"), (DataType::Null, true));
    assert_eq!(types("d"), (DataType::Int64, false));
    assert_eq!(types("e"), (DataType::Date32, true));
    let (DataType::List(item), false) = types("c") else { panic!("c is a list without a null") };
    assert_eq!((item.data_type(), item.is_nullable()), (&DataType::Int64, false));

    // The same rows as legs of a union beside another layout.
    let other = StructArray::new(vec![Field::new("a", DataType::Int64, false)].into(), vec![Arc::new(Int64Array::from(vec![9]))], None);
    let rows = page(vec![None, Some(1)], true);
    let legs = UnionFields::try_new([0, 1], [
        Field::new("first", rows.data_type().clone(), false), Field::new("second", other.data_type().clone(), false),
    ]).unwrap();
    let input = UnionArray::try_new(legs, ScalarBuffer::from(vec![0, 0, 1]), Some(ScalarBuffer::from(vec![0, 1, 0])), vec![
        Arc::new(rows), Arc::new(other),
    ]).unwrap();
    let header = |row: usize| Ok(EventHeader { position: None, commit_position: 0, iid: Iid([row as u8; 16]),
        system_from: Timestamp(10), valid_time: Interval::ALL, op: EventOp::Put });
    let (_, declared) = mutation_layout_batch(&input, header, &memory).unwrap().expect("differing layouts batch together");
    assert_eq!(declared.get("b"), Some(&LogicalType::Null));
    assert_eq!(declared.get("d"), Some(&LogicalType::Scalar(ScalarType::I64)));
}

#[test]
fn mutation_runs_gather_sparse_union_offsets_with_nullable_vectors() {
    use arrow_array::{StructArray, UnionArray};
    use arrow_buffer::ScalarBuffer;
    use arrow_schema::{Field, UnionFields};

    let memory = MemoryBudget::new(1 << 24);
    let vector = Value::FixedSizeList(vec![Value::F32(-0.0), Value::Null].into());
    let ty = vector.logical_type().maybe();
    let data = rtdb_columnar::copy_array(&ty, &[vector.clone(), Value::Null, vector]).unwrap();
    let source = StructArray::new(
        vec![rtdb_columnar::to_field("vector", &ty).unwrap()].into(), vec![data], None,
    );
    let fields = UnionFields::try_new([3, 5], [
        Field::new("struct", source.data_type().clone(), false), Field::new("null", DataType::Null, true),
    ]).unwrap();
    let input = UnionArray::try_new(fields, ScalarBuffer::from(vec![3, 3, 5, 3]), Some(ScalarBuffer::from(vec![2, 1, 0, 0])), vec![
        Arc::new(source), Arc::new(arrow_array::NullArray::new(1)),
    ]).unwrap();
    let (source, _) = mutation_document(&input, 0).unwrap();
    assert_eq!(mutation_document_run(&input, 0, source), 2);
    assert!(mutation_document(&input, 2).is_none());
    let read_header = |row| Ok(EventHeader {
        position: None,
        commit_position: 0, iid: Iid([row as u8; 16]), system_from: Timestamp(10),
        valid_time: Interval::ALL, op: EventOp::Put,
    });
    let owned = mutation_run_batch(&input, source, 0..2, read_header, &memory).unwrap().unwrap();
    let put = owned.as_record_batch().column_by_name("op").unwrap().as_union().child(2).as_struct();
    assert_eq!(put.len(), 2);
    assert_eq!(put.fields(), source.fields());
    let vector = put.column(0).as_fixed_size_list();
    assert!(vector.is_null(1));
    let items = vector.values().as_primitive::<arrow_array::types::Float32Type>();
    assert_eq!(items.value(0).to_bits(), (-0.0_f32).to_bits());
    assert!(items.is_null(1));
}

#[test]
fn mutation_run_gathers_alternating_legs_of_the_same_struct_layout() {
    use arrow_array::{StructArray, UnionArray, Float64Array};
    use arrow_buffer::ScalarBuffer;
    use arrow_schema::{Field, UnionFields};

    let memory = MemoryBudget::new(1 << 24);
    let list = |value| Arc::new(arrow_array::FixedSizeListArray::new(
        Arc::new(Field::new("item", DataType::Float64, true)), 2,
        Arc::new(Float64Array::from(vec![Some(value), None])), None,
    )) as ArrayRef;
    let doc = |value| {
        let data = list(value);
        StructArray::new(vec![Field::new("vector", data.data_type().clone(), false)].into(), vec![data], None)
    };
    let a = doc(-0.0);
    let b = doc(7.0);
    let fields = UnionFields::try_new([3, 5], [
        Field::new("first", a.data_type().clone(), false), Field::new("second", b.data_type().clone(), false),
    ]).unwrap();
    let input = UnionArray::try_new(fields, ScalarBuffer::from(vec![5, 3, 5, 3]), Some(ScalarBuffer::from(vec![0; 4])), vec![
        Arc::new(a), Arc::new(b),
    ]).unwrap();
    let (source, _) = mutation_document(&input, 0).unwrap();
    assert_eq!(alternating_document_run(&input, 0, source), 4);
    let batch = mutation_run_batch(&input, source, 0..4, |row| Ok(EventHeader {
        position: None,
        commit_position: 0, iid: Iid([row as u8; 16]), system_from: Timestamp(10),
        valid_time: Interval::ALL, op: EventOp::Put,
    }), &memory).unwrap().unwrap();
    let put = batch.as_record_batch().column_by_name("op").unwrap().as_union().child(2).as_struct();
    let values = put.column(0).as_fixed_size_list().values().as_primitive::<arrow_array::types::Float64Type>();
    assert_eq!(values.iter().map(|value| value.map(f64::to_bits)).collect::<Vec<_>>(), [
        Some(7.0_f64.to_bits()), None, Some((-0.0_f64).to_bits()), None,
        Some(7.0_f64.to_bits()), None, Some((-0.0_f64).to_bits()), None,
    ]);
}

#[test]
fn alternating_mutation_run_admits_distinct_sources_and_selected_payload() {
    use arrow_array::{StringArray, StructArray, UnionArray};
    use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
    use arrow_schema::{Field, UnionFields};

    let rows = 64;
    let make_input = |masked_bytes: usize, pick| {
        let document = |first| {
            let mut values = vec![b'x'; 1 + masked_bytes];
            values[0] = first;
            let offsets = OffsetBuffer::new(ScalarBuffer::from(vec![0, 1, (1 + masked_bytes) as i32]));
            let column = StringArray::new(offsets, values.into(), Some(NullBuffer::from(vec![true, false])));
            StructArray::new(vec![Field::new("payload", DataType::Utf8, true)].into(), vec![Arc::new(column)], None)
        };
        let a = document(b'a');
        let b = document(b'b');
        let fields = UnionFields::try_new([3, 5], [
            Field::new("a", a.data_type().clone(), false), Field::new("b", b.data_type().clone(), false),
        ]).unwrap();
        let types = (0..rows).map(|row| if row % 2 == 0 { 5_i8 } else { 3 }).collect::<Vec<_>>();
        UnionArray::try_new(fields, types.into(), Some(vec![pick; rows].into()), vec![Arc::new(a), Arc::new(b)]).unwrap()
    };
    let read_header = |row| Ok(EventHeader {
        position: None,
        commit_position: 0, iid: Iid([row as u8; 16]), system_from: Timestamp(10),
        valid_time: Interval::ALL, op: EventOp::Put,
    });
    let memory = MemoryBudget::new(100_000);
    let input = make_input(2400, 0);
    let (source, _) = mutation_document(&input, 0).unwrap();
    assert!(source.get_array_memory_size() <= 4096);
    let gathered = mutation_run_batch(&input, source, 0..rows, read_header, &memory).unwrap().unwrap();
    let put = gathered.as_record_batch().column_by_name("op").unwrap().as_union().child(2).as_struct();
    let strings = put.column(0).as_string::<i32>();
    let events = rtdb_format::batch::EventBatch::new(gathered.as_record_batch().clone()).unwrap();
    for row in 0..rows {
        assert_eq!(strings.value(row), if row % 2 == 0 { "b" } else { "a" });
        assert_eq!(events.header(row).unwrap().iid, read_header(row).unwrap().iid);
    }
    drop(events);
    drop(gathered);
    assert_eq!(memory.used_bytes(), 0);

    let masked = make_input(2400, 1);
    let (source, _) = mutation_document(&masked, 0).unwrap();
    let error = mutation_run_batch(&masked, source, 0..rows, read_header, &memory).unwrap_err();
    assert_eq!(error.code.name, "rtdb/memory-budget-exceeded");
    assert_eq!(memory.used_bytes(), 0);

    let large = make_input(5000, 0);
    let (source, _) = mutation_document(&large, 0).unwrap();
    assert!(mutation_run_batch(&large, source, 0..rows, read_header, &memory).unwrap().is_none());
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn staged_mutation_puts_have_the_same_bytes_under_any_budget_that_admits_them() -> Result<()> {
    use arrow_array::{FixedSizeBinaryArray, Float64Array, StructArray, TimestampMicrosecondArray, UnionArray};
    use arrow_buffer::ScalarBuffer;
    use arrow_schema::{Field, Schema, TimeUnit as ArrowTimeUnit, UnionFields};

    let doc = |value: Value, marker: Option<i64>| {
        let ty = value.logical_type();
        let data = rtdb_columnar::copy_array(&ty, &[value]).unwrap();
        let mut fields = vec![rtdb_columnar::to_field("vector", &ty).unwrap(), Field::new("tag", DataType::Float64, true)];
        let mut columns = vec![data, Arc::new(Float64Array::from(vec![Some(1.0)])) as ArrayRef];
        if let Some(marker) = marker {
            fields.push(Field::new("marker", DataType::Int64, false));
            columns.push(Arc::new(arrow_array::Int64Array::from(vec![marker])));
        }
        StructArray::new(fields.into(), columns, None)
    };
    let a = doc(Value::list(vec![Value::F32(-0.0), Value::Null]), None);
    let b = doc(Value::list(vec![Value::F64(3.0), Value::Null]), Some(42));
    let legs = UnionFields::try_new([3, 5], [
        Field::new("first", a.data_type().clone(), false), Field::new("second", b.data_type().clone(), false),
    ]).unwrap();
    let documents = UnionArray::try_new(legs, ScalarBuffer::from(vec![3, 5, 3, 5]), Some(ScalarBuffer::from(vec![0; 4])), vec![
        Arc::new(a), Arc::new(b),
    ]).unwrap();
    let times = DataType::Timestamp(ArrowTimeUnit::Microsecond, Some("UTC".into()));
    let schema = Arc::new(Schema::new(vec![Field::new("_iid", DataType::FixedSizeBinary(16), false),
        Field::new("_valid_from", times.clone(), true), Field::new("_valid_to", times, true),
        Field::new("doc", documents.data_type().clone(), false),
    ]));
    let page = RecordBatch::try_new(schema, vec![
        Arc::new(FixedSizeBinaryArray::try_from_iter((1_u8..=4).map(|id| [id; 16])).unwrap()),
        Arc::new(TimestampMicrosecondArray::from(vec![None::<i64>; 4]).with_timezone("UTC")),
        Arc::new(TimestampMicrosecondArray::from(vec![None::<i64>; 4]).with_timezone("UTC")),
        Arc::new(documents),
    ]).unwrap();
    let table = TableRef::new("public", "vectors");
    let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) };
    let encoding = MemoryBudget::new(1 << 24);
    let staged = |limit: usize| -> Result<Vec<u8>> {
        let memory = MemoryBudget::new(limit);
        let context = ResolveContext {
            database: "xtdb".into(),
            storage: Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())),
            memory: Arc::clone(&memory), query_options: QueryOptions::default(),
            embedded: &rtdb_xtql::Xtql,
            side_indexes: Default::default(),cancellation: CancellationToken::new(),
            default_tz: "UTC".into(),
            execution_observer: None, tracer: None,
        };
        let base = rtdb_fold_persisted::PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys())?;
        let options = SubmitOptions::default();
        let mut tx = OpenTransaction::new(over_bare_snapshot(base.snapshot()), key, &options, &context)?;
        let page = FundedBatch::admit_raw(page.clone(), &memory)?;
        stage_put_with_iids(&mut tx.writes.buffer, &table, &page, &memory)?;
        let writes = tx.writes.buffer.stage()?;
        let batch = writes.tables()[&table].batch().expect("the page stages puts").arrow();
        Ok(rtdb_ipc::funded::encode(batch.schema_ref(), [batch], &encoding)?.as_slice().to_vec())
    };
    let ample = staged(1 << 24)?;
    let mut refused = false;
    for limit in (16 << 10..=1 << 20).step_by(8 << 10) {
        match staged(limit) {
            Ok(bytes) => assert_eq!(bytes, ample, "a {limit}-byte budget changed the staged bytes"),
            Err(error) => { assert_eq!(error.code.name, "rtdb/memory-budget-exceeded"); refused = true; }
        }
    }
    assert!(refused, "the smallest budgets refuse the page instead of staging another layout");
    Ok(())
}

#[test]
fn heterogeneous_mutation_batch_matches_the_event_schema_and_bytes_of_individual_puts() {
    use arrow_array::{Float64Array, StructArray, UnionArray};
    use arrow_buffer::{NullBuffer, ScalarBuffer};
    use arrow_schema::{Field, UnionFields};

    let memory = MemoryBudget::new(1 << 24);
    let doc = |value: Value, marker: Option<i64>| {
        let ty = value.logical_type();
        let data = rtdb_columnar::copy_array(&ty, &[value]).unwrap();
        let mut fields = vec![rtdb_columnar::to_field("vector", &ty).unwrap(), Field::new("tag", DataType::Float64, true)];
        let mut columns = vec![data, Arc::new(Float64Array::from(vec![Some(1.0)]))];
        if let Some(marker) = marker {
            fields.push(Field::new("marker", DataType::Int64, false));
            columns.push(Arc::new(arrow_array::Int64Array::from(vec![marker])));
        }
        StructArray::new(fields.into(), columns, None)
    };
    let a = doc(Value::list(vec![Value::F32(-0.0), Value::Null]), None);
    let b = doc(Value::list(vec![Value::F64(3.0), Value::Null]), Some(42));
    let fields = UnionFields::try_new([3, 5], [
        Field::new("first", a.data_type().clone(), false), Field::new("second", b.data_type().clone(), false),
    ]).unwrap();
    let input = UnionArray::try_new(fields, ScalarBuffer::from(vec![3, 5, 3, 5]), Some(ScalarBuffer::from(vec![0; 4])), vec![
        Arc::new(a), Arc::new(b),
    ]).unwrap();
    let target = TableRef::new("public", "vectors");
    let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) };
    let header = |row| Ok(EventHeader { position: None, commit_position: 0, iid: Iid([row as u8; 16]),
        system_from: key.system_time, valid_time: Interval::ALL, op: EventOp::Put });
    let base = Snapshot::new(Arc::new(rtdb_catalog::TrieCatalog::default()), Arc::new(rtdb_catalog::TableCatalog::default()),
        Arc::new(rtdb_fold_persisted::live::LiveIndex::new(None, rtdb_format::trie::TrieConfig::default())), rtdb_keys::memory::lineage_keys());
    let mut old = TransactionBuffer::new(base.clone(), key, Arc::clone(&memory)).unwrap();
    for row in 0..input.len() {
        let (document, offset) = mutation_document(&input, row).unwrap();
        let content = stored_page(&document.slice(offset, 1), &memory).unwrap();
        let batch = rtdb_format::batch::owned_put_batch(Arc::new(content), &[header(row).unwrap()], None, &memory).unwrap();
        old.append_batch(&target, batch).unwrap();
    }
    let mut combined = TransactionBuffer::new(base, key, Arc::clone(&memory)).unwrap();
    let (batch, declarations) = mutation_layout_batch(&input, header, &memory).unwrap().unwrap();
    assert_eq!(declarations.get("marker"), Some(&LogicalType::Scalar(ScalarType::I64)));
    let put = batch.as_record_batch().column_by_name("op").unwrap().as_union().child(2).as_struct().slice(0, 1);
    let mut columns = put.columns().to_vec();
    let tag = put.fields().iter().position(|field| field.name() == "tag").unwrap();
    columns[tag] = Arc::new(Float64Array::new(vec![123.0].into(), Some(NullBuffer::from(vec![false]))));
    let fields = put.fields().iter().map(|field| field.as_ref().clone().with_nullable(field.is_nullable() || field.name() == "tag"));
    let extra = StructArray::new(fields.collect(), columns, None);
    let extra = rtdb_format::batch::owned_put_batch(Arc::new(extra), &[header(4).unwrap()], None, &memory).unwrap();
    combined.append_assembled_put_batch(&target, batch, &declarations).unwrap();
    old.append_batch(&target, extra.clone()).unwrap();
    combined.append_batch(&target, extra).unwrap();
    let old = old.stage().unwrap();
    let combined = combined.stage().unwrap();
    let (old, combined) = (&old.tables()[&target], &combined.tables()[&target]);
    assert_eq!(old.column_types(), combined.column_types());
    let encode = |write: &rtdb_fold_persisted::live::TableWrite| {
        let batch = write.batch().unwrap().arrow();
        rtdb_ipc::funded::encode(batch.schema_ref(), [batch], &memory).unwrap()
    };
    assert_eq!(encode(old).as_slice(), encode(combined).as_slice());
}

#[test]
fn heterogeneous_mutation_layout_reads_any_cell_and_reports_its_own_errors() {
    use arrow_array::{Int64Array, StringArray, StructArray, UnionArray};
    use arrow_buffer::ScalarBuffer;
    use arrow_schema::{Field, UnionFields};
    use rtdb_format::event::EncodedEvent;

    let memory = MemoryBudget::new(1 << 24);
    let a = StructArray::new(vec![Field::new("_id", DataType::Int64, false), Field::new("label", DataType::Utf8, true)].into(),
        vec![Arc::new(Int64Array::from(vec![1])), Arc::new(StringArray::from(vec![Some("one")]))], None);
    let b = StructArray::new(vec![Field::new("_id", DataType::Int64, false)].into(),
        vec![Arc::new(Int64Array::from(vec![2]))], None);
    let header = |row: usize| EventHeader { position: None, commit_position: 0, iid: Iid([row as u8; 16]),
        system_from: Timestamp(10), valid_time: Interval::ALL, op: EventOp::Put };

    let put = MutationPut { document: &a, row: 0, header: header(0) };
    assert_eq!(*put.put_cell("label", &LogicalType::Scalar(ScalarType::Utf8)).unwrap(), Value::Utf8("one".into()));
    let absent = MutationPut { document: &b, row: 0, header: header(1) };
    assert_eq!(*absent.put_cell("label", &LogicalType::Scalar(ScalarType::Utf8)).unwrap(), Value::Null);
    assert_eq!(*absent.put_cell("label", &LogicalType::Nothing).unwrap(), Value::Undefined);

    let fields = UnionFields::try_new([0, 1], [
        Field::new("first", a.data_type().clone(), false), Field::new("second", b.data_type().clone(), false),
    ]).unwrap();
    let input = UnionArray::try_new(fields, ScalarBuffer::from(vec![0, 1]), Some(ScalarBuffer::from(vec![0, 0])), vec![
        Arc::new(a.clone()), Arc::new(b.clone()),
    ]).unwrap();
    let (batch, _) = mutation_layout_batch(&input, |row| Ok(header(row)), &memory).unwrap().expect("differing layouts batch together");
    assert_eq!(batch.as_record_batch().num_rows(), 2);
    let refused = |row| if row == 1 { Err(Anomaly::from_code(crate::errors::INVALID_VALID_TIMES, "test")) } else { Ok(header(row)) };
    let error = mutation_layout_batch(&input, refused, &memory).unwrap_err();
    assert_eq!(error.code.name, "rtdb.query-operators/invalid-valid-times");
}

#[test]
fn nested_dml_payloads_use_arrow_with_distinct_per_row_valid_times() {
    use arrow_array::{ArrayRef, FixedSizeBinaryArray, TimestampMicrosecondArray};
    use arrow_schema::Field;

    let memory = MemoryBudget::new(1 << 24);
    let docs = (1i64..=2).map(|id| Value::Struct(StructFields::from([
        ("_id".into(), Value::I64(id)),
        ("value".into(), Value::Struct(StructFields::from([
            ("dates".into(), Value::list(vec![Value::I64(id * 10), Value::I64(id * 11)])),
            ("flags".into(), Value::FixedSizeList(vec![Value::Bool(id == 1), Value::Bool(true)].into())),
        ]))),
    ]))).collect::<Vec<_>>();
    let doc_type = docs[0].logical_type();
    let doc_field = rtdb_columnar::to_field("doc", &doc_type).unwrap();
    let iids = (1i64..=2).map(|id| rtdb_keys::memory::lineage_keys().table(&TableRef::new("public", "docs")).of(&rtdb_storage_encoding::id::EntityId::Integer(id)).0).collect::<Vec<_>>();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(FixedSizeBinaryArray::try_from_iter(iids.iter()).unwrap()),
        Arc::new(TimestampMicrosecondArray::from(vec![12, 50]).with_timezone("UTC")),
        Arc::new(TimestampMicrosecondArray::from(vec![20, 75]).with_timezone("UTC")),
        rtdb_columnar::copy_array(&doc_type, &docs).unwrap(),
    ];
    let fields = vec![
        Field::new("_iid", columns[0].data_type().clone(), false),
        Field::new("_valid_from", columns[1].data_type().clone(), false),
        Field::new("_valid_to", columns[2].data_type().clone(), false),
        doc_field,
    ];
    let query_memory = MemoryBudget::new(1 << 24);
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
    let batch = FundedBatch::admit_raw(batch, &query_memory).unwrap();
    let system_time = Timestamp(10);
    let mut events = Vec::new();
    put_events(batch.as_record_batch(), system_time, |event| { events.push(event); Ok(()) }).unwrap();
    let expected = rtdb_fold_persisted::live::IndexBatch::copy_events(&events, &StructFields::new(), &memory).unwrap();
    let output = mutation_put_batch(&batch, system_time, &memory).unwrap().expect("Expected Arrow mutation payload");
    drop(batch);
    assert_eq!(output.as_record_batch(), expected.arrow());
    drop(output);
    assert_eq!(query_memory.used_bytes(), 0);
    assert_eq!(events[0].valid_time, Interval::from_micros(12, 20).unwrap());
    assert_eq!(events[1].valid_time, Interval::from_micros(50, 75).unwrap());
}

fn tombstone_selection(
    iids: Vec<Option<[u8; 16]>>, from: Vec<Option<i64>>, to: Vec<Option<i64>>,
) -> RecordBatch {
    use arrow_array::{FixedSizeBinaryArray, TimestampMicrosecondArray};

    RecordBatch::try_from_iter([
        ("_iid", Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(iids.into_iter(), 16).unwrap()) as ArrayRef),
        ("_valid_from", Arc::new(TimestampMicrosecondArray::from(from).with_timezone("Australia/Sydney"))),
        ("_valid_to", Arc::new(TimestampMicrosecondArray::from(to).with_timezone("UTC"))),
    ]).unwrap()
}

#[test]
fn tombstone_pages_keep_ordinals_and_replica_bytes_across_mixed_writes() -> Result<()> {
    let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) };
    let table = TableRef::new("public", "items");
    let other = TableRef::new("public", "other");
    let memory = MemoryBudget::new(1 << 24);
    let input_memory = MemoryBudget::new(1 << 24);
    let base = rtdb_fold_persisted::PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys())?;
    let stage = |typed| {
        let mut buffer = TransactionBuffer::new(base.snapshot(), key, Arc::clone(&memory))?;
        let page = FundedBatch::admit_raw(tombstone_selection(
            vec![Some([1; 16]), Some([2; 16]), Some([3; 16]), Some([4; 16])],
            vec![None, None, Some(20), None], vec![None, Some(40), None, None],
        ), &input_memory)?;
        let selection = page.as_record_batch().slice(1, 2);
        let tombstones = |buffer: &mut TransactionBuffer<Snapshot>, table, kind| {
            if typed { stage_tombstones(buffer, table, &selection, kind, &memory) }
            else { tombstone_events(&selection, kind, key.system_time, |event| buffer.append_to(table, event).map(drop)) }
        };
        let document = StructFields::from([("_id".into(), Value::I64(1))]);
        buffer.put(table.clone(), document.clone(), Interval::ALL)?;
        tombstones(&mut buffer, &table, Tombstone::Delete)?;
        tombstones(&mut buffer, &other, Tombstone::Erase)?;
        let fields = document.iter().map(|(name, value)| (name.clone(), value.logical_type())).collect();
        let put = StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None,
            iid: buffer.iids(&table).of(&EntityId::Integer(1)), system_from: key.system_time, valid_time: Interval::ALL,
            operation: StoredOperation::Put(document), recency: None };
        buffer.append_batch(&table, rtdb_format::batch::owned_event_batch(&[put], Some(fields), false, &memory)?)?;
        tombstones(&mut buffer, &table, Tombstone::Erase)?;
        tombstones(&mut buffer, &other, Tombstone::Delete)?;
        drop(selection);
        drop(page);
        assert_eq!(input_memory.used_bytes(), 0);
        buffer.stage()
    };
    let rows = stage(false)?;
    let batches = stage(true)?;
    for (target, ordinals) in [(&table, &[0, 1, 2, 5, 6, 7][..]), (&other, &[3, 4, 8, 9][..])] {
        let actual = batches.tables()[target].batch().unwrap();
        let expected = rows.tables()[target].batch().unwrap();
        let bytes = |page: &RecordBatch| rtdb_ipc::funded::encode(page.schema_ref(), [page], &memory);
        assert_eq!(bytes(actual.arrow())?.as_slice(), bytes(expected.arrow())?.as_slice());
        let positions = (0..actual.len()).map(|row| actual.header(row).unwrap().position.unwrap().ordinal).collect::<Vec<_>>();
        assert_eq!(positions.as_slice(), ordinals);
    }
    let actual = batches.tables()[&table].batch().unwrap();
    let headers = (1..=2).map(|row| actual.header(row).unwrap()).collect::<Vec<_>>();
    assert_eq!(headers[0].iid, Iid([2; 16]));
    assert_eq!(headers[0].valid_time, Interval::from_micros(10, 40)?);
    assert_eq!(headers[1].iid, Iid([3; 16]));
    assert_eq!(headers[1].valid_time, Interval::new(Timestamp(20), Timestamp::MAX)?);
    assert_eq!(actual.header(4)?.valid_time, Interval::ALL);
    Ok(())
}

#[test]
fn tombstone_page_fallback_keeps_row_errors_and_empty_schema_validation() -> Result<()> {
    let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) };
    let table = TableRef::new("public", "items");
    let base = rtdb_fold_persisted::PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys())?;
    let page = tombstone_selection(vec![Some([1; 16]), Some([2; 16]), None],
        vec![None, Some(20), None], vec![None, Some(20), None]);
    for (budget, error) in [(1, "rtdb/memory-budget-exceeded"), (1 << 20, "rtdb.query-operators/invalid-valid-times")] {
        let memory = MemoryBudget::new(budget);
        let mut buffer = TransactionBuffer::new(base.snapshot(), key, Arc::clone(&memory))?;
        let actual = stage_tombstones(&mut buffer, &table, &page, Tombstone::Delete, &memory).unwrap_err();
        assert_eq!(actual.code.name, error);
    }

    let memory = MemoryBudget::new(1 << 20);
    let mut buffer = TransactionBuffer::new(base.snapshot(), key, Arc::clone(&memory))?;
    let empty = page.slice(0, 0);
    stage_tombstones(&mut buffer, &table, &empty, Tombstone::Delete, &memory)?;
    assert!(!buffer.has_pending_table(&table));
    let missing = empty.project(&[0]).unwrap();
    let error = stage_tombstones(&mut buffer, &table, &missing, Tombstone::Delete, &memory).unwrap_err();
    assert_eq!(error.code.name, "rtdb.tx/mutation-schema");

    let untyped_bounds = RecordBatch::try_from_iter([
        ("_iid", Arc::clone(page.slice(0, 1).column(0))),
        ("_valid_from", Arc::new(arrow_array::NullArray::new(1))),
        ("_valid_to", Arc::new(arrow_array::NullArray::new(1))),
    ]).unwrap();
    stage_tombstones(&mut buffer, &table, &untyped_bounds, Tombstone::Delete, &memory)?;
    let writes = buffer.stage()?;
    let event = writes.tables()[&table].batch().unwrap().header(0)?;
    assert_eq!(event.valid_time, Interval::new(key.system_time, Timestamp::MAX)?);
    Ok(())
}


#[test]
fn a_tombstone_page_does_not_retain_a_reservation_per_row() -> Result<()> {
    let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) };
    let table = TableRef::new("public", "items");
    let base = rtdb_fold_persisted::PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys())?;
    let memory = MemoryBudget::new(128 << 10);
    let page = tombstone_selection(vec![Some([1; 16]); 64], vec![None; 64], vec![None; 64]);
    let mut buffer = TransactionBuffer::new(base.snapshot(), key, Arc::clone(&memory))?;
    stage_tombstones(&mut buffer, &table, &page, Tombstone::Erase, &memory)?;
    assert_eq!(buffer.stage()?.tables()[&table].batch().unwrap().len(), 64);
    Ok(())
}

#[tokio::test]
async fn a_mutation_read_a_column_at_a_time_writes_the_events_a_row_by_row_read_does() {
    let memory = MemoryBudget::new(1 << 26);
    let resolve = ResolveContext {
        database: "xtdb".into(), storage: Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())),
        memory: Arc::clone(&memory), query_options: QueryOptions::default(),
        embedded: &rtdb_xtql::Xtql,
        side_indexes: Default::default(),
        cancellation: CancellationToken::new(), default_tz: "UTC".into(),
        execution_observer: None, tracer: None,
    };
    let state = rtdb_fold_persisted::PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let options = SubmitOptions::default();
    let system_time = Timestamp(1_000_000);
    let mut tx = OpenTransaction::new(over_bare_snapshot(state.value().snapshot()), TransactionKey { tx_id: TxId(0), system_time }, &options, &resolve).unwrap();
    let table = TableRef::new("public", "items");
    let instant = |micros: i64| Value::instant(micros, TimeUnit::Microsecond, "UTC");
    let cells: [(Value, Value, Value, Value, Value); 5] = [
        (Value::F64(f64::NAN), Value::Utf8("a".into()), Value::I64(1), instant(1_000), Value::DateDay(18_000)),
        (Value::F64(1.5), Value::Null, Value::Null, Value::Null, Value::Null),
        (Value::F64(-0.0), Value::Utf8(String::new()), Value::I64(3), instant(-1), Value::DateDay(-1)),
        (Value::Null, Value::Utf8("b".into()), Value::I64(200), instant(i64::MAX - 1), Value::DateDay(0)),
        (Value::F64(0.0), Value::Utf8("c".into()), Value::I64(-5), instant(0), Value::Null),
    ];
    for (id, (f, t, n, ts, d)) in cells.into_iter().enumerate() {
        let document = StructFields::from([("_id".into(), Value::I64(id as i64)), ("f".into(), f), ("t".into(), t), ("n".into(), n), ("ts".into(), ts), ("d".into(), d)]);
        let to = if id == 2 { Timestamp(5_000_000) } else { Timestamp::MAX };
        tx.writes.buffer.put(table.clone(), document, Interval::new(Timestamp(id as i64 * 1000), to).unwrap()).unwrap();
    }
    let statements = [
        "UPDATE items SET f = f", "UPDATE items SET f = f * 1.01 WHERE n < 100", "UPDATE items SET t = t, ts = ts, d = d",
        "UPDATE items SET n = n + 1", "UPDATE items SET t = 'z' WHERE _id = 1", "UPDATE items SET d = d, f = 0.0 WHERE ts IS NOT NULL",
        "UPDATE items SET ts = NULL", "DELETE FROM items WHERE n = 1", "INSERT INTO copies SELECT * FROM items",
    ];
    let mut written = 0;
    for statement in statements {
        let context = async || resolve.query_context(tx.reads.read(&tx.writes).unwrap(), system_time, "UTC", None).await.unwrap();
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let bound = rtdb_sql::prepare_in(statement, &rtdb_xtql::Xtql, &context().await.catalog, &Default::default(), &memory).unwrap().statement;
        let (input, kind) = match crate::lower::dml::statement(bound).unwrap() {
            crate::lower::dml::Lowered::Rows(crate::lower::dml::RowWrite { input, kind: crate::lower::dml::RowKind::Put { .. }, .. }) => (input, MutationKind::Put),
            crate::lower::dml::Lowered::Rows(crate::lower::dml::RowWrite { input, kind: crate::lower::dml::RowKind::Delete, .. }) => (input, MutationKind::Delete),
            _ => panic!("{statement} is a put or a delete"),
        };
        let query = PreparedQuery::new_in(input, &memory).unwrap();
        let target = if statement.starts_with("INSERT INTO copies") { TableRef::new("public", "copies") } else { table.clone() };
        let iids = tx.writes.buffer.iids(&target);
        let expected = events_read_row_by_row(query.execute(context().await, vec![]).await.unwrap(), kind, &iids, system_time).await;
        let mut cursor = query.execute_columns(context().await, vec![]).await.unwrap();
        let mut actual = Vec::new();
        while let Some(batch) = cursor.next_batch().await.unwrap() {
            let append = |event| { actual.push(event); Ok(()) };
            match kind {
                MutationKind::Put => {
                    let rows = RowIids::new(iids.clone(), rtdb_storage_encoding::id::PlacementClass::Home);
                    let page = with_put_iids_funded(&batch, &rows, &memory).unwrap();
                    put_events(page.as_record_batch(), system_time, append).unwrap();
                }
                MutationKind::Delete => tombstone_events(batch.as_record_batch(), Tombstone::Delete, system_time, append).unwrap(),
            }
        }
        assert_eq!(format!("{actual:?}"), format!("{expected:?}"), "{statement}");
        written += actual.len();
    }
    assert!(written > 15, "the statements should write events, wrote {written}");
}

/// SHARD-v1 §7: SQL derives no iid, so the resolver keys a SQL put to a placed table at the place of the locality
/// value the put's document carries, the iid the writer keys it under. A home table keeps its 16-byte iid.
#[tokio::test]
async fn a_sql_put_to_a_placed_table_is_keyed_at_the_place_of_its_locality_value() -> Result<()> {
    use rtdb_storage_encoding::id::PlacementClass;

    let memory = MemoryBudget::new(1 << 26);
    let resolve = ResolveContext {
        database: "xtdb".into(),
        storage: Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())),
        memory: Arc::clone(&memory), query_options: QueryOptions::default(), embedded: &rtdb_xtql::Xtql, side_indexes: Default::default(),
        cancellation: CancellationToken::new(), default_tz: "UTC".into(),
        execution_observer: None, tracer: None,
    };
    let state = rtdb_fold_persisted::PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys())?;
    let options = SubmitOptions::default();
    let key = TransactionKey { tx_id: TxId(0), system_time: Timestamp(1_000_000) };
    let mut tx = OpenTransaction::new(over_bare_snapshot(state.value().snapshot()), key, &options, &resolve)?;
    let (orders, notes) = (TableRef::new("public", "orders"), TableRef::new("public", "notes"));
    let class = PlacementClass::PartitionBy { column: "customer".into() };
    tx.writes.buffer.declare_placement(orders.clone(), class.clone())?;
    tx.sql().execute_sql("INSERT INTO orders (_id, customer) VALUES (1, 'acme')", None).await?;
    tx.sql().execute_sql("INSERT INTO notes (_id, customer) VALUES (1, 'acme')", None).await?;
    let refused = tx.sql().execute_sql("INSERT INTO orders (_id, total) VALUES (2, 5)", None).await.unwrap_err();
    assert_eq!(refused.code.name, rtdb_storage_encoding::id::PLACEMENT_LOCALITY, "a placed put names its locality value");

    let keys = rtdb_keys::memory::lineage_keys();
    let placed = keys.table(&orders).at(keys.place_of(&class, &EntityId::String("acme".into())), &EntityId::Integer(1));
    let staged = tx.writes.buffer.stage()?;
    assert_eq!(staged.tables()[&orders].batch().unwrap().header(0)?.iid, placed);
    assert_eq!(staged.tables()[&notes].batch().unwrap().header(0)?.iid, keys.table(&notes).of(&EntityId::Integer(1)));
    assert_ne!(placed, keys.table(&orders).of(&EntityId::Integer(1)));
    Ok(())
}

/// SHARD-v1 §7: an update assigning a placed row another locality value puts the row at the iid its new value keys and
/// deletes it at the iid it was read at, so the update leaves one row; an update leaving the locality value alone
/// deletes nothing.
#[tokio::test]
async fn an_update_moving_a_placed_row_deletes_it_at_its_old_place() -> Result<()> {
    use rtdb_storage_encoding::id::PlacementClass;

    let memory = MemoryBudget::new(1 << 26);
    let resolve = ResolveContext {
        database: "xtdb".into(),
        storage: Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())),
        memory: Arc::clone(&memory), query_options: QueryOptions::default(), embedded: &rtdb_xtql::Xtql, side_indexes: Default::default(),
        cancellation: CancellationToken::new(), default_tz: "UTC".into(),
        execution_observer: None, tracer: None,
    };
    let state = rtdb_fold_persisted::PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys())?;
    let options = SubmitOptions::default();
    let key = TransactionKey { tx_id: TxId(0), system_time: Timestamp(1_000_000) };
    let mut tx = OpenTransaction::new(over_bare_snapshot(state.value().snapshot()), key, &options, &resolve)?;
    let orders = TableRef::new("public", "orders");
    let class = PlacementClass::PartitionBy { column: "customer".into() };
    tx.writes.buffer.declare_placement(orders.clone(), class.clone())?;
    tx.sql().execute_sql("INSERT INTO orders (_id, customer, note) VALUES (1, 'acme', 'a'), (2, 'acme', 'b')", None).await?;
    tx.sql().execute_sql("UPDATE orders SET customer = 'zeta' WHERE _id = 1", None).await?;
    tx.sql().execute_sql("UPDATE orders SET note = 'c' WHERE _id = 2", None).await?;

    let keys = rtdb_keys::memory::lineage_keys();
    let at = |id: i64, customer: &str| keys.table(&orders).at(keys.place_of(&class, &EntityId::String(customer.into())), &EntityId::Integer(id));
    let staged = tx.writes.buffer.stage()?;
    let batch = staged.tables()[&orders].batch().unwrap();
    let events = (0..batch.len()).map(|row| batch.header(row).map(|header| (header.iid, header.op))).collect::<Result<Vec<_>>>()?;
    let count = |iid: Iid, op: EventOp| events.iter().filter(|event| **event == (iid, op)).count();
    assert_eq!(count(at(1, "acme"), EventOp::Delete), 1, "the moved row is deleted at its old place: {events:?}");
    assert_eq!(count(at(1, "zeta"), EventOp::Put), 1, "and put at its new one: {events:?}");
    assert_eq!(count(at(2, "acme"), EventOp::Delete), 0, "an update keeping the place deletes nothing: {events:?}");
    assert_eq!(count(at(2, "acme"), EventOp::Put), 2, "{events:?}");
    Ok(())
}

/// A sum with a null computes the addend under the null. The copy of the rows is another table, which an erase of the
/// source doesn't reach, so the addend must not be in what is written of it.
#[tokio::test]
async fn an_inserted_sum_with_a_null_leaves_no_addend_in_the_written_bytes() -> Result<()> {
    const SECRET: f64 = 731_904.265_625;
    let memory = MemoryBudget::new(1 << 26);
    let resolve = ResolveContext {
        database: "xtdb".into(), storage: Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())),
        memory: Arc::clone(&memory), query_options: QueryOptions::default(),
        embedded: &rtdb_xtql::Xtql,
        side_indexes: Default::default(),
        cancellation: CancellationToken::new(), default_tz: "UTC".into(),
        execution_observer: None, tracer: None,
    };
    let state = rtdb_fold_persisted::PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys())?;
    let options = SubmitOptions::default();
    let system_time = Timestamp(1_000_000);
    let mut tx = OpenTransaction::new(over_bare_snapshot(state.value().snapshot()), TransactionKey { tx_id: TxId(0), system_time }, &options, &resolve)?;
    let source = TableRef::new("public", "src");
    let copies = TableRef::new("public", "copies");
    for (id, a, b) in [(1, Value::F64(SECRET), Value::Null), (2, Value::F64(1.0), Value::F64(2.0))] {
        let document = StructFields::from([("_id".into(), Value::I64(id)), ("a".into(), a), ("b".into(), b)]);
        tx.writes.buffer.put(source.clone(), document, Interval::new(Timestamp(0), Timestamp::MAX)?)?;
    }
    let context = resolve.query_context(tx.reads.read(&tx.writes)?, system_time, "UTC", None).await?;
    let bound = rtdb_sql::prepare_in("INSERT INTO copies SELECT _id, a + b AS c FROM src", &rtdb_xtql::Xtql, &context.catalog, &Default::default(), &memory)?.statement;
    let crate::lower::dml::Lowered::Rows(crate::lower::dml::RowWrite { input, .. }) = crate::lower::dml::statement(bound)? else {
        panic!("an insert of a query writes its rows")
    };
    let mut cursor = PreparedQuery::new_in(input, &memory)?.execute_columns(context, vec![]).await?;
    let rows = RowIids::new(tx.writes.buffer.iids(&copies), rtdb_storage_encoding::id::PlacementClass::Home);
    let mut pages = Vec::new();
    while let Some(batch) = cursor.next_batch().await? { pages.push(with_put_iids_funded(&batch, &rows, &memory)?); }
    drop(cursor);
    for page in &pages { stage_put_with_iids(&mut tx.writes.buffer, &copies, page, &memory)?; }
    let writes = tx.writes.buffer.stage()?;
    let batch = writes.tables()[&copies].batch().expect("the insert stages puts").arrow();
    assert_eq!(batch.num_rows(), 2);
    let holds = |bytes: &[u8]| bytes.windows(8).any(|window| window == SECRET.to_le_bytes());
    assert!(!holds(rtdb_ipc::funded::encode(batch.schema_ref(), [batch], &memory)?.as_slice()));
    assert!(!holds(&rtdb_ipc::write_file(batch.schema_ref(), std::slice::from_ref(batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30))?));
    Ok(())
}
