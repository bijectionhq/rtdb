//! The document normaliser through the transaction's document values: row and Arrow documents shaped as one owned
//! Arrow document column.
use std::{collections::BTreeSet, sync::Arc};

use arrow_array::{Array, ArrayRef, ListArray, RecordBatch, StructArray, UnionArray, cast::AsArray};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field, Fields, Schema, UnionFields};
use rtdb_budget::memory::MemoryBudget;
use crate::documents::{DocumentCell, DocumentPage, arrow_document_struct, canonical, copy_float_cells, document_struct};
use crate::documents::shape::document_column;
use crate::{ArrowCell, FundedBatch, build_array, copy_array, read_value, to_field};
use rtdb_storage_encoding::logical::{LogicalType, ScalarType};
use rtdb_storage_encoding::{ordered::StructFields, value::Value};

use super::{ArrowDocuments, DecodedDocumentLayout, DocumentBuilder, Documents, document_id};

fn budget() -> Arc<MemoryBudget> { MemoryBudget::new(128 * 1024 * 1024) }

/// The batch's Arrow IPC stream bytes, so two layouts compare byte for byte, the bytes beneath null slots included.
fn ipc_bytes(batch: &RecordBatch) -> Vec<u8> {
    let mut bytes = Vec::new();
    let mut writer = rtdb_arrow_ipc::writer::StreamWriter::try_new(&mut bytes, batch.schema_ref()).unwrap();
    writer.write(batch).unwrap();
    writer.finish().unwrap();
    drop(writer);
    bytes
}

#[test]
fn document_builder_funds_selected_rows_through_arrow_conversion() {
    let memory = budget();
    let page = |text, column, value| {
        let fields: Fields = vec![Field::new("z", DataType::Utf8, false), Field::new(column, DataType::Int64, true)].into();
        let array = StructArray::try_new(fields.clone(), vec![
            Arc::new(arrow_array::StringArray::from(vec![text])),
            Arc::new(arrow_array::Int64Array::from(vec![value])),
        ], None).unwrap();
        (array, Field::new("doc", DataType::Struct(fields), false))
    };
    let (first, first_field) = page("first", "a", Some(1));
    let (second, second_field) = page("second", "b", None);
    let first_reader = crate::ColumnReader::new(&first_field).unwrap();
    let second_reader = crate::ColumnReader::new(&second_field).unwrap();
    let named = BTreeSet::from(["z", "a", "b"].map(str::to_owned));
    let mut builder = DocumentBuilder::new(&memory).unwrap();
    assert!(builder.push_cell(&first_reader, &first, 0, &named).unwrap());
    let retained = memory.used_bytes();
    assert!(retained > 0);
    let remaining = memory.reserve(memory.available_bytes()).unwrap();
    assert!(builder.push_cell(&second_reader, &second, 0, &named).is_err());
    drop(remaining);
    assert_eq!(memory.used_bytes(), retained);

    assert!(builder.push_cell(&second_reader, &second, 0, &named).unwrap());
    let documents = builder.finish().unwrap();
    assert_eq!(documents.columns(), ["z", "a", "b"]);
    assert_eq!(documents.rows()[0].get("z"), Some(&Value::Utf8("first".into())));
    assert_eq!(documents.rows()[1].get("z"), Some(&Value::Utf8("second".into())));
    assert_eq!(documents.rows()[1].get("a"), None);
    assert_eq!(documents.rows()[1].get("b"), Some(&Value::Null));
    let row_bytes = memory.used_bytes();
    let arrow = ArrowDocuments::from_rows(&documents, &memory).unwrap();
    assert_eq!(arrow.row_count(), 2);
    assert!(memory.used_bytes() > row_bytes);
    drop(documents);
    assert!(memory.used_bytes() > 0);
    drop(arrow);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn a_tagged_null_in_a_uuid_id_column_reports_a_missing_id() {
    let memory = budget();
    let values = [Value::Uuid([3; 16]), Value::Null, Value::I64(1)];
    let logical = LogicalType::join_all(&values.iter().map(Value::logical_type).collect::<Vec<_>>());
    let fields = vec![to_field("_id", &logical).unwrap()].into();
    let array = crate::copy_array(&logical, &values).unwrap();
    let layout = DecodedDocumentLayout::new(&fields, &memory).unwrap();
    let array = crate::build_struct_array(fields, &[array], values.len(), None).unwrap();
    let documents = ArrowDocuments::from_source(array.as_struct(), layout, array.get_array_memory_size(), &memory).unwrap().unwrap();
    let reader = documents.id_reader().unwrap();

    let error = documents.with_entity_id(1, reader.as_ref(), &memory, |_| ()).unwrap_err();

    assert_eq!(error.code.name, "missing-id");
    assert!(error.context.contains_key("doc"));
}

#[test]
fn arrow_document_batches_combine_missing_columns_in_first_seen_order() {
    let memory = budget();
    let first = StructArray::try_new(
        vec![Field::new("a", DataType::Utf8, false), Field::new("_id", DataType::Int64, false)].into(),
        vec![Arc::new(arrow_array::StringArray::from(vec!["left"])), Arc::new(arrow_array::Int64Array::from(vec![1]))],
        None,
    ).unwrap();
    let second = StructArray::try_new(
        vec![Field::new("_id", DataType::Int64, false), Field::new("b", DataType::Boolean, false)].into(),
        vec![Arc::new(arrow_array::Int64Array::from(vec![2, 3])), Arc::new(arrow_array::BooleanArray::from(vec![true, false]))],
        None,
    ).unwrap();
    let pages = [&first, &second].map(|page| {
        let layout = DecodedDocumentLayout::new(page.fields(), &memory).unwrap();
        ArrowDocuments::from_source(page, layout, page.get_array_memory_size(), &memory).unwrap().unwrap()
    });

    let result = ArrowDocuments::coalesce_pages(pages.to_vec(), &memory).unwrap();

    assert_eq!(result.row_count(), 3);
    let values = result.array();
    assert_eq!(values.fields().iter().map(|field| field.name().as_str()).collect::<Vec<_>>(), ["a", "_id", "b"]);
    assert_eq!(read_value(&values.fields()[0], values.column(0).as_ref(), 0).unwrap(), Value::Utf8("left".into()));
    assert!(values.column(0).is_null(1));
    assert!(values.column(2).is_null(0));
    assert_eq!(read_value(&values.fields()[2], values.column(2).as_ref(), 1).unwrap(), Value::Bool(true));
}

#[test]
fn mixed_documents_encode_under_a_budget_that_cannot_materialize_arrow_rows() {
    let memory = MemoryBudget::new(512 * 1024);
    let schema = Arc::new(Schema::new(vec![Field::new("flag", DataType::Boolean, false)]));
    let flag = Arc::new(arrow_array::BooleanArray::from(vec![true; 8192]));
    let batch = FundedBatch::admit_raw(RecordBatch::try_new(schema, vec![flag]).unwrap(), &memory).unwrap();
    let arrow = ArrowDocuments::from_batch(&batch, &memory).unwrap().unwrap();
    let rows = Documents::new(vec![StructFields::from([("flag".into(), Value::Bool(false))])], &memory).unwrap();
    assert!(arrow.to_rows(false, &memory).is_err());

    let documents = document_struct(vec![arrow.page(), DocumentPage::Rows(rows.page())], 8193, &memory).unwrap();

    let values = documents.as_any().downcast_ref::<StructArray>().unwrap();
    let flags = values.column(0).as_any().downcast_ref::<arrow_array::BooleanArray>().unwrap();
    assert_eq!(values.len(), 8193);
    assert!(flags.iter().take(8192).all(|value| value == Some(true)));
    assert_eq!(flags.iter().last(), Some(Some(false)));
}

#[test]
fn nullable_one_kind_union_inside_a_list_keeps_its_declared_nullability() {
    for (tags, expected) in [
        (vec![3i8, 8, 3], [Some(7), None, Some(7)]),
        (vec![3i8, 3, 3], [Some(7), Some(7), Some(7)]),
    ] {
        let memory = budget();
        let nullable = tags.contains(&8);
        let legs = UnionFields::try_new([3, 8], [Field::new("i64", DataType::Int64, false), Field::new("null", DataType::Null, true)]).unwrap();
        let items = UnionArray::try_new(legs, tags.into(), Some(vec![0i32, 0, 0].into()),
            vec![Arc::new(arrow_array::Int64Array::from(vec![7])), Arc::new(arrow_array::NullArray::new(usize::from(nullable)))]).unwrap();
        let item = Arc::new(Field::new("$data$", items.data_type().clone(), nullable));
        let list = ListArray::try_new(item, OffsetBuffer::new(vec![0i32, 3].into()), Arc::new(items), None).unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("v", list.data_type().clone(), false)]));
        let batch = FundedBatch::admit_raw(RecordBatch::try_new(schema, vec![Arc::new(list)]).unwrap(), &memory).unwrap();
        let documents = ArrowDocuments::from_batch(&batch, &memory).unwrap().unwrap();
        drop(batch);

        let (field, list) = document_column(documents.array(), "v").unwrap();
        let list = list.as_any().downcast_ref::<ListArray>().unwrap();
        let DataType::List(item) = field.data_type() else { panic!("Expected normalized Arrow list"); };
        assert!(item.is_nullable());
        assert_eq!(list.values().as_primitive::<arrow_array::types::Int64Type>().iter().collect::<Vec<_>>(), expected);
        drop(documents);
        assert_eq!(memory.used_bytes(), 0);
    }
}

#[test]
fn an_arrow_document_keeps_distinct_shapes_in_same_kind_union_children() {
    let memory = budget();
    let a = Value::Struct(StructFields::from([("a".into(), Value::I64(7))]));
    let b = Value::Struct(StructFields::from([("b".into(), Value::I64(9))]));
    let children = [&a, &b].map(|value| build_array(&value.logical_type(), std::slice::from_ref(value)).unwrap());
    let legs = UnionFields::try_new([3, 8], children.iter().zip(["a", "b"]).map(|(child, name)| Field::new(name, child.data_type().clone(), false))).unwrap();
    let array = UnionArray::try_new(legs, vec![3i8, 8].into(), Some(vec![0i32, 0].into()), Vec::from(children)).unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("v", array.data_type().clone(), false)]));
    let batch = FundedBatch::admit_raw(RecordBatch::try_new(schema, vec![Arc::new(array)]).unwrap(), &memory).unwrap();

    let documents = ArrowDocuments::from_batch(&batch, &memory).unwrap().unwrap();

    let (field, array) = document_column(documents.array(), "v").unwrap();
    assert!(Arc::ptr_eq(array, batch.as_record_batch().column(0)));
    assert_eq!(read_value(field, array.as_ref(), 0).unwrap(), a);
    assert_eq!(read_value(field, array.as_ref(), 1).unwrap(), b);
}

#[test]
fn joining_fixed_size_list_uploads_does_not_allocate_inactive_union_children() {
    let width = 1 << 20;
    let element = LogicalType::Scalar(ScalarType::I64).join(&LogicalType::Scalar(ScalarType::FixedSizeBinary(width)));
    let list = LogicalType::List { kind: rtdb_storage_encoding::logical::ListKind::FixedSizeList(1), element: Box::new(element) };
    let field = Arc::new(to_field("items", &list).unwrap());
    let page = |value: i64| {
        let column = build_array(&list, &[Value::FixedSizeList(vec![Value::I64(value)].into())]).unwrap();
        StructArray::try_new(vec![Arc::clone(&field)].into(), vec![column], None).unwrap()
    };
    let (first, second) = (page(5), page(7));
    let memory = MemoryBudget::new(1 << 18);

    let result = arrow_document_struct(&[&first, &second], 2, &memory).unwrap().unwrap();

    let docs = result.as_struct();
    let (field, array) = document_column(docs, "items").unwrap();
    assert_eq!(read_value(field, array.as_ref(), 0).unwrap(), Value::FixedSizeList(vec![Value::I64(5)].into()));
    assert_eq!(read_value(field, array.as_ref(), 1).unwrap(), Value::FixedSizeList(vec![Value::I64(7)].into()));
    assert!(result.get_array_memory_size() < width as usize);
}

#[test]
fn joining_fixed_size_lists_backfills_wide_fields_only_in_visible_entries() {
    use arrow_buffer::NullBuffer;
    let width = 1 << 16;
    let doc = |value| Value::Struct(StructFields::from([("n".into(), Value::I64(value))]));
    let entries = (0..1001).map(doc).collect::<Vec<_>>();
    let child = entries[0].logical_type();
    let child_field = Arc::new(to_field("$data$", &child).unwrap());
    let entries = build_array(&child, &entries).unwrap();
    let left = Arc::new(ListArray::try_new(child_field, OffsetBuffer::new(vec![0_i32, 1, 1001].into()), entries, None).unwrap());
    let item = Arc::new(Field::new("$data$", left.data_type().clone(), false));
    let left = arrow_array::FixedSizeListArray::try_new(item, 1, left, Some(NullBuffer::from(vec![true, false]))).unwrap();
    let right = Value::FixedSizeList(vec![Value::list(vec![Value::Struct(StructFields::from([
        ("n".into(), Value::I64(44)), ("payload".into(), Value::FixedSizeBinary(vec![8; width])),
    ]))])].into());
    let right = build_array(&right.logical_type(), &[right]).unwrap();
    let page = |input: ArrayRef, nullable| {
        let field = Field::new("items", input.data_type().clone(), nullable);
        StructArray::try_new(vec![field].into(), vec![input], None).unwrap()
    };
    let (first, second) = (page(Arc::new(left), true), page(right, false));
    let memory = MemoryBudget::new(2 << 20);

    let result = arrow_document_struct(&[&first, &second], first.len() + second.len(), &memory).unwrap().unwrap();

    let docs = result.as_struct();
    let (field, array) = document_column(docs, "items").unwrap();
    let expected = Value::FixedSizeList(vec![Value::list(vec![Value::Struct(StructFields::from([
        ("n".into(), Value::I64(0)), ("payload".into(), Value::Null),
    ]))])].into());
    assert_eq!(read_value(field, array.as_ref(), 0).unwrap(), expected);
    assert_eq!(read_value(field, array.as_ref(), 1).unwrap(), Value::Null);
    assert_eq!(array.as_fixed_size_list().values().as_list::<i32>().value_offsets(), &[0, 1, 1, 2]);
}

#[test]
fn normalizing_nullable_fixed_size_lists_bounds_padding_by_its_null_leg() {
    let width = 1 << 20;
    let element = LogicalType::Scalar(ScalarType::FixedSizeBinary(width)).join(&LogicalType::Scalar(ScalarType::I64)).maybe();
    let list = LogicalType::List { kind: rtdb_storage_encoding::logical::ListKind::FixedSizeList(1), element: Box::new(element) };
    let value = Value::FixedSizeList(vec![Value::I64(13)].into());
    let array = build_array(&list, std::slice::from_ref(&value)).unwrap();
    let legs = UnionFields::try_new([2, 4], [
        Field::new("fixed-size-list-1", array.data_type().clone(), false),
        Field::new("null", DataType::Null, true),
    ]).unwrap();
    let array = UnionArray::try_new(legs, vec![2_i8, 4].into(), Some(vec![0_i32, 0].into()), vec![
        array, Arc::new(arrow_array::NullArray::new(1)),
    ]).unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("v", array.data_type().clone(), false)]));
    let memory = MemoryBudget::new(1 << 18);
    let batch = FundedBatch::admit_raw(RecordBatch::try_new(schema, vec![Arc::new(array)]).unwrap(), &memory).unwrap();

    let documents = ArrowDocuments::from_batch(&batch, &memory).unwrap().unwrap();

    let (field, array) = document_column(documents.array(), "v").unwrap();
    assert!(matches!(field.data_type(), DataType::FixedSizeList(_, 1)));
    assert_eq!(read_value(field, array.as_ref(), 0).unwrap(), value);
    assert_eq!(read_value(field, array.as_ref(), 1).unwrap(), Value::Null);
    assert!(memory.peak_bytes() < width as usize);
}

#[test]
fn fixed_size_list_ingest_rejects_visible_bottom_children_and_accepts_masked_ones() {
    use arrow_buffer::NullBuffer;
    let ty = LogicalType::List { kind: rtdb_storage_encoding::logical::ListKind::FixedSizeList(1), element: Box::new(LogicalType::Nothing) }.maybe();
    let field = to_field("items", &ty).unwrap();
    let batch = |nulls| {
        let array = arrow_array::new_empty_array(field.data_type()).to_data().into_builder().len(1)
            .nulls(nulls).child_data(vec![arrow_array::NullArray::new(1).to_data()]).build().unwrap();
        RecordBatch::try_new(Arc::new(Schema::new(vec![field.clone()])), vec![arrow_array::make_array(array)]).unwrap()
    };
    let memory = budget();
    let visible = FundedBatch::admit_raw(batch(None), &memory).unwrap();
    let masked = FundedBatch::admit_raw(batch(Some(NullBuffer::from(vec![false]))), &memory).unwrap();

    let error = ArrowDocuments::from_batch(&visible, &memory).unwrap_err();
    assert_eq!(error.code.name, "rtdb.columnar/zero-leg-read");
    let documents = ArrowDocuments::from_batch(&masked, &memory).unwrap().unwrap();
    assert_eq!(documents.array().column(0).data_type(), &DataType::Null);
}

#[test]
fn ordered_documents_reject_duplicate_columns_and_unrepresented_fields() {
    let memory = budget();
    for names in [vec!["a", "a"], vec!["b"]] {
        let rows = vec![StructFields::from([("a".into(), Value::I64(1))])];
        let columns = names.into_iter().map(str::to_owned).collect();
        let error = Documents::with_column_order(rows, columns, &memory).unwrap_err();
        assert_eq!(error.code.name, "rtdb.tx/document-schema");
        assert_eq!(memory.used_bytes(), 0);
    }
}


#[test]
fn float_cell_copies_match_the_row_writer_across_its_chunk_boundary() {
    let memory = MemoryBudget::new(1 << 24);
    let vector = Value::FixedSizeList(vec![Value::F32(-0.0), Value::F64(3.0), Value::Null].into());
    let ty = vector.logical_type().maybe();
    let field = to_field("embedding", &ty).unwrap();
    let values = copy_array(&ty, &[Value::Null, vector]).unwrap();
    let expected = read_value(&field, values.as_ref(), 1).unwrap();
    let schema = Arc::new(Schema::new(vec![field.clone()]));
    let encode = |array| {
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![array]).unwrap();
        ipc_bytes(&batch)
    };
    for len in [128, 129] {
        let array = (0..len).map(|row| Some(ArrowCell { field: &field, array: values.as_ref(), row: row % 2 }));
        let (fast, _fast) = copy_float_cells(&field, array, &memory).unwrap();
        let (slow, _slow) = crate::copy_evaluated_cells(&ty, len, &memory, |_| expected.retained_bytes(),
            |row| Ok(if row % 2 == 0 { Value::Null } else { expected.clone() })).unwrap();
        assert_eq!(encode(fast).as_slice(), encode(slow).as_slice());
    }
}

#[test]
fn missing_arrow_id_transit_context_preserves_nullable_float_components() {
    let memory = MemoryBudget::new(1 << 24);
    let document = StructFields::from([
        ("_id".into(), Value::Null),
        ("vector".into(), Value::list(vec![Value::F32(-0.0), Value::Null, Value::F64(f64::INFINITY)])),
        ("label".into(), Value::Utf8("x".into())),
    ]);
    let documents = Documents::new(vec![document.clone()], &memory).unwrap();
    let arrow = ArrowDocuments::from_rows(&documents, &memory).unwrap();
    let expected = document_id(&document, &memory).unwrap_err();
    let direct = arrow.missing_float_document_id(0, &memory).unwrap().unwrap();
    assert_eq!(direct, expected);
    assert_eq!(arrow.with_entity_id(0, arrow.id_reader().unwrap().as_ref(), &memory, |_| ()).unwrap_err(), expected);
}

#[test]
fn missing_arrow_id_uses_nested_float_positions_for_transit_context() {
    let memory = MemoryBudget::new(1 << 24);
    let document = StructFields::from([
        ("_id".into(), Value::Null),
        ("details".into(), Value::Struct(StructFields::from([
            ("embedding".into(), Value::list(vec![Value::F32(-0.0), Value::F64(f64::INFINITY), Value::Null])),
            ("label".into(), Value::I32(2)),
            ("empty".into(), Value::Null),
        ]))),
    ]);
    let documents = Documents::new(vec![document.clone()], &memory).unwrap();
    let arrow = ArrowDocuments::from_rows(&documents, &memory).unwrap();
    let expected = document_id(&document, &memory).unwrap_err();
    assert_eq!(arrow.missing_float_document_id(0, &memory).unwrap().unwrap(), expected);
    assert_eq!(arrow.with_entity_id(0, arrow.id_reader().unwrap().as_ref(), &memory, |_| ()).unwrap_err(), expected);
}

#[test]
fn a_document_cell_can_charge_and_preserve_an_undefined_value() {
    let array: ArrayRef = Arc::new(arrow_array::NullArray::new(1));
    let field = Field::new("omitted", DataType::Null, false);
    let cell = DocumentCell::Arrow { cell: ArrowCell { field: &field, array: &array, row: 0 }, declared: Some(&LogicalType::Nothing) };
    assert_eq!(cell.bound().unwrap(), 0);
    assert_eq!(*cell.value().unwrap(), Value::Undefined);
}

#[test]
fn canonical_source_coalescing_keeps_legacy_aliases_and_packed_null_bytes() {
    use arrow_array::{Int64Array, StringArray};
    use arrow_buffer::NullBuffer;

    let memory = budget();
    let uri = Value::Uri("https://example.test/retained".into());
    let uri_type = uri.logical_type();
    let alias = UnionArray::try_new(UnionFields::try_new([3, 4, 6], [
        Field::new("first", DataType::Int64, false),
        Field::new("second", DataType::Int64, false),
        Field::new("utf8", DataType::Utf8, false),
    ]).unwrap(), vec![4i8].into(), Some(vec![0i32].into()), vec![
        Arc::new(Int64Array::from(Vec::<i64>::new())),
        Arc::new(Int64Array::from(vec![7])),
        Arc::new(StringArray::from(Vec::<&str>::new())),
    ]).unwrap();
    let numbers = Arc::new(Int64Array::new(vec![91, 5].into(), Some(NullBuffer::from(vec![false, true]))));
    let numbers_type = LogicalType::list(LogicalType::Scalar(ScalarType::I64).maybe());
    let numbers_field = to_field("numbers", &numbers_type).unwrap();
    let DataType::List(item) = numbers_field.data_type() else { unreachable!() };
    let numbers = ListArray::new(Arc::clone(item), OffsetBuffer::new(vec![0, 2].into()), numbers, None);
    let fields = vec![
        Field::new("alias", alias.data_type().clone(), false),
        numbers_field,
        to_field("uri", &uri_type).unwrap(),
    ];
    let array = StructArray::new(fields.into(), vec![
        Arc::new(alias), Arc::new(numbers), copy_array(&uri_type, &[uri]).unwrap(),
    ], None);
    let layout = DecodedDocumentLayout::new(array.fields(), &memory).unwrap();
    let documents = ArrowDocuments::from_source(&array, layout, array.get_array_memory_size(), &memory).unwrap().unwrap();
    let legacy = documents.to_rows(false, &memory).unwrap();
    let row = DocumentPage::Rows(legacy.page());
    let actual = document_struct(vec![documents.page(), row], 2, &memory).unwrap();
    let expected = document_struct(vec![DocumentPage::Rows(legacy.page()), DocumentPage::Rows(legacy.page())], 2, &memory).unwrap();
    let ipc = |array: ArrayRef| {
        let field = Field::new("docs", array.data_type().clone(), false);
        let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![array]).unwrap();
        ipc_bytes(&batch)
    };
    assert_eq!(ipc(actual).as_slice(), ipc(expected).as_slice());
    assert!(!canonical::selectable(&array.fields()[0]));
    assert!(!canonical::selectable_cell(ArrowCell { field: &array.fields()[1], array: array.column(1).as_ref(), row: 0 }, true));
}

#[test]
fn many_document_layouts_release_translation_scratch_before_the_next_layout() -> rtdb_value::error::Result<()> {
    let memory = MemoryBudget::new(1 << 20);
    let fields = Fields::from(vec![Field::new("_id", DataType::Int64, false)]);
    let layouts = (0..128).map(|_| DecodedDocumentLayout::new(&fields, &memory)).collect::<rtdb_value::error::Result<Vec<_>>>()?;
    assert!(memory.used_bytes() > 0);
    drop(layouts);
    assert_eq!(memory.used_bytes(), 0);
    Ok(())
}

#[test]
fn ingest_keeps_canonical_signed_buffers_and_clears_dirty_null_payloads() {
    use arrow_array::Int64Array;

    let memory = MemoryBudget::new(1 << 24);
    let clean = Arc::new(Int64Array::new(vec![7, 0].into(), Some(NullBuffer::from(vec![true, false])))) as ArrayRef;
    let dirty = Arc::new(Int64Array::new(vec![7, 99].into(), Some(NullBuffer::from(vec![true, false])))) as ArrayRef;
    let page = |amount: ArrayRef| RecordBatch::try_from_iter([
        ("_id", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
        ("amount", amount),
    ]).unwrap();
    let clean_page = page(Arc::clone(&clean));
    let dirty_page = page(dirty);
    let clean_doc = ArrowDocuments::from_external_pages(&[&clean_page], &memory).unwrap().unwrap();
    let dirty_doc = ArrowDocuments::from_external_pages(&[&dirty_page], &memory).unwrap().unwrap();
    assert_eq!(clean_doc.array().fields(), dirty_doc.array().fields());
    assert_eq!(clean_doc.array().to_data(), dirty_doc.array().to_data());
    assert!(Arc::ptr_eq(clean_doc.array().column(1), &clean));
    assert_eq!(dirty_doc.array().column(1).as_primitive::<arrow_array::types::Int64Type>().values()[1], 0);
}

#[test]
fn nested_monomorphic_document_normalization_reuses_the_array_with_no_budget() {
    let source = RecordBatch::try_from_iter([(
        "amount", Arc::new(arrow_array::Int64Array::from(vec![Some(0), None])) as ArrayRef,
    )]).unwrap();
    let array = Arc::new(StructArray::from(source)) as ArrayRef;
    let memory = MemoryBudget::new(0);
    let normalized = crate::documents::normalized_document_array(&array, &memory).unwrap().unwrap();
    assert!(Arc::ptr_eq(&normalized, &array));
    assert_eq!(memory.peak_bytes(), 0);
}
