use rtdb_storage_encoding::ordered::StructFields;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Int64Array, NullArray, RecordBatch, StringArray, StructArray, UnionArray, cast::AsArray};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema, TimeUnit, UnionFields, UnionMode};
use rtdb_columnar::{FundedBatch, conform_batch, copy_array, read_value, to_field};
use rtdb_budget::memory::MemoryBudget;
use rtdb_storage_encoding::{decimal_text::DecimalValue, logical::{LogicalType, ScalarType}, value::Value};

#[test]
fn signed_execution_buffers_retain_bits_in_unsigned_declared_fields() {
    let memory = MemoryBudget::new(1 << 22);
    for (signed, unsigned, value, physical) in [
        (ScalarType::I8, ScalarType::U8, Value::I8(-1), Value::U8(u8::MAX)),
        (ScalarType::I16, ScalarType::U16, Value::I16(i16::MIN), Value::U16(1 << 15)),
        (ScalarType::I32, ScalarType::U32, Value::I32(-1), Value::U32(u32::MAX)),
        (ScalarType::I64, ScalarType::U64, Value::I64(i64::MIN), Value::U64(1 << 63)),
    ] {
        let source_type = LogicalType::list(LogicalType::Scalar(signed).maybe());
        let target_type = LogicalType::list(LogicalType::Scalar(unsigned).maybe());
        let source = RecordBatch::try_new(Arc::new(Schema::new(vec![to_field("v", &source_type).unwrap()])), vec![copy_array(&source_type, &[Value::list(vec![value.clone(), Value::Null])]).unwrap()]).unwrap();
        let target = Schema::new(vec![to_field("v", &target_type).unwrap()]);
        let page = conform_batch(FundedBatch::admit_raw(source, &memory).unwrap(), &target, &memory).unwrap();
        assert_eq!(page.declared_schema().as_ref(), &target);
        assert_eq!(page.batch().schema().as_ref(), &target);
        assert_eq!(read_value(target.field(0), page.batch().column(0).as_ref(), 0).unwrap(), Value::list(vec![physical, Value::Null]));
        assert_eq!(rtdb_columnar::read_execution_value(target.field(0), page.batch().column(0).as_ref(), 0).unwrap(), Value::list(vec![value, Value::Null]));
        drop(page);
        assert_eq!(memory.used_bytes(), 0);
    }
}

#[test]
fn conforming_unloader_promotes_present_nulls_without_changing_declared_fields() {
    let memory = MemoryBudget::new(1 << 22);
    let source = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("v", DataType::Null, true)])), vec![Arc::new(NullArray::new(2))]).unwrap();
    let target = Schema::new(vec![Field::new("v", DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), false)]);
    let page = conform_batch(FundedBatch::admit_raw(source, &memory).unwrap(), &target, &memory).unwrap();
    assert_eq!(page.declared_schema().as_ref(), &target);
    assert!(page.batch().schema().field(0).is_nullable());
    assert_eq!(page.batch().column(0).null_count(), 2);
    assert_eq!(read_value(page.batch().schema().field(0), page.batch().column(0).as_ref(), 0).unwrap(), Value::Null);
    assert!(memory.used_bytes() > 0);
    drop(page);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn matching_columns_reuse_buffers_when_other_columns_need_conformance() {
    let memory = MemoryBudget::new(1 << 22);
    let text = StringArray::from(vec![Some("keep this buffer"), None]);
    let address = text.value_data().as_ptr();
    let text_field = Field::new("text", DataType::Utf8, true);
    let source = RecordBatch::try_new(
        Arc::new(Schema::new(vec![text_field.clone(), Field::new("number", DataType::Null, true)])),
        vec![Arc::new(text), Arc::new(NullArray::new(2))],
    ).unwrap();
    let target = Schema::new(vec![Field::new("number", DataType::Int64, true), text_field]);

    let page = conform_batch(FundedBatch::admit_raw(source, &memory).unwrap(), &target, &memory).unwrap();

    assert_eq!(page.batch().schema().as_ref(), &target);
    assert_eq!(page.batch().column(0).null_count(), 2);
    let text = page.batch().column(1).as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(text.value_data().as_ptr(), address);
    assert_eq!(text.value(0), "keep this buffer");
    assert!(text.is_null(1));
    drop(page);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn declared_conformance_does_not_charge_shared_result_buffers_again() {
    use arrow_buffer::{Buffer, OffsetBuffer};

    let payload_size = 384 * 1024;
    for relayout in [false, true] {
        let memory = MemoryBudget::new(512 * 1024);
        let text = StringArray::new(
            OffsetBuffer::new(vec![0, payload_size as i32].into()),
            Buffer::from_vec(vec![b'x'; payload_size]),
            None,
        );
        let address = text.value_data().as_ptr();
        let text_field = Field::new("text", DataType::Utf8, false);
        let source = RecordBatch::try_new(
            Arc::new(Schema::new(vec![text_field.clone(), Field::new("number", DataType::Null, true)])),
            vec![Arc::new(text), Arc::new(NullArray::new(1))],
        ).unwrap();
        let text_field = if relayout {
            text_field.with_metadata(std::collections::HashMap::from([("label".into(), "payload".into())]))
        } else {
            text_field
        };
        let target = Schema::new(vec![Field::new("number", DataType::Int64, true), text_field]);
        let source = FundedBatch::admit_raw(source, &memory).unwrap();

        let result = conform_batch(source, &target, &memory).unwrap();

        assert_eq!(result.batch().schema_ref().as_ref(), &target);
        let number = Arc::clone(result.batch().column(0));
        let text = Arc::clone(result.batch().column(1));
        drop(result);
        let payload = text.as_any().downcast_ref::<StringArray>().unwrap().value(0);
        assert_eq!(payload.as_ptr(), address);
        assert_eq!(payload.len(), payload_size);
        assert!(memory.used_bytes() >= payload_size);
        drop(text);
        assert!(number.is_null(0));
        assert!(memory.used_bytes() < payload_size);
        drop(number);
        assert_eq!(memory.used_bytes(), 0);
    }
}

#[test]
fn run_end_width_conformance_rebases_the_selected_runs() {
    use arrow_array::{Int32Array, RunArray, types::{Int16Type, Int32Type}};
    use rtdb_storage_encoding::logical::RunEndWidth;

    let memory = MemoryBudget::new(128 * 1024);
    let repeated = "v".repeat(8192);
    let values = StringArray::from(vec![Some("before"), Some(repeated.as_str()), None, Some("tail"), Some("after")]);
    let address = values.value(1).as_ptr();
    let ends = Int32Array::from(vec![40_000, 45_000, 50_000, 72_000, 80_000]);
    let encoded = RunArray::<Int32Type>::try_new(&ends, &values).unwrap();
    let value = LogicalType::Scalar(ScalarType::Utf8).maybe();
    let source_type = LogicalType::RunEndEncoded { width: RunEndWidth::I32, value: Box::new(value.clone()) };
    let target_type = LogicalType::RunEndEncoded { width: RunEndWidth::I16, value: Box::new(value) };
    let source = RecordBatch::try_new(Arc::new(Schema::new(vec![to_field("v", &source_type).unwrap()])),
        vec![Arc::new(encoded)]).unwrap().slice(41_500, 20_000);
    let target = Schema::new(vec![to_field("v", &target_type).unwrap()]);

    let page = conform_batch(FundedBatch::admit_raw(source, &memory).unwrap(), &target, &memory).unwrap();

    assert_eq!(page.batch().schema().as_ref(), &target);
    assert_eq!(page.batch().num_rows(), 20_000);
    let output = page.batch().column(0).as_any().downcast_ref::<RunArray<Int16Type>>().unwrap();
    assert_eq!(output.run_ends().values(), &[3500, 8500, 20_000]);
    let values = output.values().as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(values.iter().collect::<Vec<_>>(), [Some(repeated.as_str()), None, Some("tail")]);
    assert_eq!(values.value(0).as_ptr(), address);
    drop(page);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn sliced_list_conformance_rebases_nested_run_ends() {
    use arrow_array::{Int32Array, ListArray, RunArray, cast::AsArray, types::{Int16Type, Int32Type}};
    use arrow_buffer::{NullBuffer, OffsetBuffer};
    use rtdb_storage_encoding::logical::RunEndWidth;

    let list_type = |width| LogicalType::list(LogicalType::RunEndEncoded {
        width, value: Box::new(LogicalType::Scalar(ScalarType::I64).maybe()),
    }).maybe();
    let source_field = to_field("values", &list_type(RunEndWidth::I32)).unwrap();
    let DataType::List(source_item) = source_field.data_type() else { unreachable!() };
    let values = Int64Array::from(vec![90, 12, 23, 13, 91]);
    let selected_address = values.values()[1..].as_ptr();
    let ends = Int32Array::from(vec![40_000, 40_001, 40_002, 40_003, 80_000]);
    let encoded = RunArray::<Int32Type>::try_new(&ends, &values).unwrap();
    let lists = ListArray::new(Arc::clone(source_item),
        OffsetBuffer::new(vec![0, 40_000, 40_002, 40_003, 40_003, 80_000].into()),
        Arc::new(encoded), Some(NullBuffer::from(vec![true, true, false, true, true])));
    let source = RecordBatch::try_new(Arc::new(Schema::new(vec![source_field.clone()])), vec![Arc::new(lists)])
        .unwrap().slice(1, 3);
    let original_offsets = source.column(0).as_list::<i32>().value_offsets();
    let (_, unchanged) = rtdb_columnar::relayout_arrow_column(Arc::clone(source.column(0)), &source_field, &source_field).unwrap();
    assert_eq!(unchanged.as_list::<i32>().value_offsets().as_ptr(), original_offsets.as_ptr());

    let target = Schema::new(vec![to_field("values", &list_type(RunEndWidth::I16)).unwrap()]);
    let memory = MemoryBudget::new(128 * 1024);
    let empty = source.slice(1, 0);
    let page = conform_batch(FundedBatch::admit_raw(source, &memory).unwrap(), &target, &memory).unwrap();
    assert_eq!(page.batch().schema_ref().as_ref(), &target);
    let output = page.batch().column(0).as_list::<i32>();
    assert_eq!(output.value_offsets(), &[0, 2, 3, 3]);
    assert_eq!(read_value(target.field(0), output, 0).unwrap(), Value::list(vec![Value::I64(12), Value::I64(23)]));
    assert!(output.is_null(1));
    assert_eq!(read_value(target.field(0), output, 2).unwrap(), Value::list(vec![]));
    let runs = output.values().as_any().downcast_ref::<RunArray<Int16Type>>().unwrap();
    assert_eq!(runs.run_ends().values(), &[1, 2, 3]);
    assert_eq!(runs.values().as_any().downcast_ref::<Int64Array>().unwrap().values().as_ptr(), selected_address);
    drop(page);

    let empty = conform_batch(FundedBatch::admit_raw(empty, &memory).unwrap(), &target, &memory).unwrap();
    let output = empty.batch().column(0).as_list::<i32>();
    assert_eq!(output.value_offsets(), &[0]);
    assert!(output.values().is_empty());
    drop(empty);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn declared_layout_preserves_nested_nulls_and_reorders_columns() {
    let memory = MemoryBudget::new(1 << 22);
    let input_type = LogicalType::list(LogicalType::Null);
    let target_type = LogicalType::list(LogicalType::Scalar(ScalarType::I64));
    let source = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("absent", DataType::Null, true), to_field("items", &input_type).unwrap()])),
        vec![Arc::new(NullArray::new(1)), copy_array(&input_type, &[Value::list(vec![Value::Null])]).unwrap()]).unwrap();
    let target = Schema::new(vec![to_field("items", &target_type).unwrap(), Field::new("absent", DataType::Int64, false)]);
    let page = conform_batch(FundedBatch::admit_raw(source, &memory).unwrap(), &target, &memory).unwrap();
    assert_eq!(page.declared_schema().as_ref(), &target);
    assert_eq!(read_value(page.batch().schema().field(0), page.batch().column(0).as_ref(), 0).unwrap(), Value::list(vec![Value::Null]));
    assert_eq!(page.batch().column(1).null_count(), 1);
}

#[test]
fn declared_layout_rejects_required_missing_fields_and_decimal_relabeling() {
    let memory = MemoryBudget::new(1 << 22);
    let source = RecordBatch::new_empty(Arc::new(Schema::empty()));
    let target = Schema::new(vec![Field::new("v", DataType::Int64, false)]);
    assert_eq!(conform_batch(FundedBatch::admit_raw(source, &memory).unwrap(), &target, &memory).err().unwrap().code.name, "rtdb.columnar/page-missing-non-nullable");
    let mut coefficient = vec![0; 32]; coefficient[31] = 1;
    let value = Value::Decimal(DecimalValue::new(coefficient, 256, i32::MAX, 256).unwrap());
    let source_type = value.logical_type();
    let source = RecordBatch::try_new(Arc::new(Schema::new(vec![to_field("v", &source_type).unwrap()])), vec![copy_array(&source_type, &[value]).unwrap()]).unwrap();
    let target = Schema::new(vec![to_field("v", &LogicalType::Scalar(ScalarType::Decimal { precision: 257, scale: i32::MAX, bit_width: 256 })).unwrap()]);
    assert!(conform_batch(FundedBatch::admit_raw(source, &memory).unwrap(), &target, &memory).is_err());
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn a_page_with_two_columns_of_one_name_is_conformed_only_in_its_declared_order() {
    let memory = MemoryBudget::new(1 << 22);
    let ty = LogicalType::Scalar(ScalarType::I64);
    let page = |names: &[&str]| {
        let fields = names.iter().map(|name| to_field(*name, &ty).unwrap()).collect::<Vec<_>>();
        let columns = (0..names.len()).map(|at| copy_array(&ty, &[Value::I64(at as i64)]).unwrap()).collect();
        FundedBatch::admit_raw(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap(), &memory).unwrap()
    };
    let declared = |names: &[&str]| Schema::new(names.iter().map(|name| to_field(*name, &ty.clone().maybe()).unwrap()).collect::<Vec<_>>());
    let kept = conform_batch(page(&["a", "a"]), &declared(&["a", "a"]), &memory).unwrap();
    for (at, value) in [(0, 0), (1, 1)] {
        assert_eq!(read_value(kept.batch().schema().field(at), kept.batch().column(at).as_ref(), 0).unwrap(), Value::I64(value));
    }
    for (given, wanted) in [(&["a", "a"][..], &["a"][..]), (&["a"], &["a", "a"]), (&["a", "a", "b"], &["b", "c", "a"])] {
        let error = conform_batch(page(given), &declared(wanted), &memory).err().unwrap();
        assert_eq!(error.code.name, "rtdb.columnar/page-column-ambiguous", "{given:?} {wanted:?}");
    }
}

#[test]
fn adapting_struct_order_preserves_declared_metadata_and_values() {
    let memory = MemoryBudget::new(1 << 22);
    let fields = vec![Field::new("z", DataType::Int64, false), Field::new("a", DataType::Utf8, false)].into();
    let target = Schema::new(vec![Field::new("v", DataType::Struct(fields), false).with_metadata(std::collections::HashMap::from([("caller".into(), "retained".into())]))]);
    let value = Value::Struct(StructFields::from([("a".into(), Value::Utf8("text".into())), ("z".into(), Value::I64(7))]));
    let logical = value.logical_type();
    let source = RecordBatch::try_new(Arc::new(Schema::new(vec![to_field("v", &logical).unwrap()])), vec![copy_array(&logical, std::slice::from_ref(&value)).unwrap()]).unwrap();
    let structure = source.column(0).as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(structure.fields()[0].name(), "a");
    let address = structure.column(0).as_any().downcast_ref::<StringArray>().unwrap().value_data().as_ptr();
    let page = conform_batch(FundedBatch::admit_raw(source, &memory).unwrap(), &target, &memory).unwrap();
    assert_eq!(page.batch().schema().as_ref(), &target);
    assert_eq!(page.declared_schema().as_ref(), &target);
    assert_eq!(read_value(target.field(0), page.batch().column(0).as_ref(), 0).unwrap(), value);
    let structure = page.batch().column(0).as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(structure.fields().iter().map(|field| field.name().as_str()).collect::<Vec<_>>(), ["z", "a"]);
    assert_eq!(structure.column(1).as_any().downcast_ref::<StringArray>().unwrap().value_data().as_ptr(), address);
    drop(page);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn adapting_union_ids_wraps_single_typed_columns() {
    let memory = MemoryBudget::new(1 << 22);
    let fields = UnionFields::try_new([5, 9], [Field::new("i64", DataType::Int64, false), Field::new("utf8", DataType::Utf8, false)]).unwrap();
    let target = Schema::new(vec![Field::new("v", DataType::Union(fields, UnionMode::Dense), false)]);
    let source = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)])), vec![Arc::new(Int64Array::from(vec![7]))]).unwrap();
    let page = conform_batch(FundedBatch::admit_raw(source, &memory).unwrap(), &target, &memory).unwrap();
    assert_eq!(page.batch().schema().as_ref(), &target);
    let union = page.batch().column(0).as_any().downcast_ref::<UnionArray>().unwrap();
    assert_eq!(union.type_ids().as_ref(), &[5]);
    assert_eq!(union.child(9).len(), 0);
    assert_eq!(read_value(target.field(0), union, 0).unwrap(), Value::I64(7));
    drop(page);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn exact_schema_pages_keep_noncanonical_struct_order_and_union_ids() {
    let memory = MemoryBudget::new(1 << 22);
    let struct_fields = vec![Field::new("z", DataType::Int64, false), Field::new("a", DataType::Utf8, false)].into();
    let structure = StructArray::try_new(struct_fields, vec![Arc::new(Int64Array::from(vec![7, 8])), Arc::new(StringArray::from(vec!["a", "b"]))], None).unwrap();
    let union_fields = UnionFields::try_new([5, 9], [Field::new("i64", DataType::Int64, false), Field::new("utf8", DataType::Utf8, false)]).unwrap();
    let union = UnionArray::try_new(union_fields, ScalarBuffer::from(vec![5, 9]), Some(ScalarBuffer::from(vec![0, 0])), vec![Arc::new(Int64Array::from(vec![11])), Arc::new(StringArray::from(vec!["union"]))]).unwrap();
    let target = Arc::new(Schema::new(vec![Field::new("s", structure.data_type().clone(), false), Field::new("u", union.data_type().clone(), false)]));
    let source = RecordBatch::try_new(Arc::clone(&target), vec![Arc::new(structure), Arc::new(union)]).unwrap();
    let page = conform_batch(FundedBatch::admit_raw(source, &memory).unwrap(), &target, &memory).unwrap();
    assert_eq!(page.batch().schema(), target);
    assert_eq!(page.declared_schema(), &target);
    let structure = page.batch().column(0).as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(structure.fields().iter().map(|field| field.name().as_str()).collect::<Vec<_>>(), ["z", "a"]);
    let union = page.batch().column(1).as_any().downcast_ref::<UnionArray>().unwrap();
    assert_eq!(union.type_ids().as_ref(), &[5, 9]);
    assert_eq!(read_value(target.field(1), union, 1).unwrap(), Value::Utf8("union".into()));
    drop(page);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn dense_union_reordering_remaps_ids_and_preserves_selected_values() {
    let memory = MemoryBudget::new(1 << 22);
    let logical = LogicalType::from_legs([LogicalType::Scalar(ScalarType::I64), LogicalType::Scalar(ScalarType::Utf8), LogicalType::Null]);
    let values = vec![Value::Utf8("left".into()), Value::Null, Value::I64(11), Value::Utf8("right".into())];
    let source = RecordBatch::try_new(Arc::new(Schema::new(vec![to_field("v", &logical).unwrap()])), vec![copy_array(&logical, &values).unwrap()]).unwrap();
    let fields = UnionFields::try_new([19, 5, 9], [Field::new("utf8", DataType::Utf8, false), Field::new("null", DataType::Null, true), Field::new("i64", DataType::Int64, false)]).unwrap();
    let target = Schema::new(vec![Field::new("v", DataType::Union(fields, UnionMode::Dense), false)]);
    let page = conform_batch(FundedBatch::admit_raw(source, &memory).unwrap(), &target, &memory).unwrap();
    assert_eq!(page.batch().schema().as_ref(), &target);
    let union = page.batch().column(0).as_any().downcast_ref::<UnionArray>().unwrap();
    assert_eq!(union.type_ids().as_ref(), &[19, 5, 9, 19]);
    for (row, expected) in values.iter().enumerate() { assert_eq!(&read_value(target.field(0), union, row).unwrap(), expected); }
    drop(page);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn dense_union_reordering_retains_typed_null_children() {
    let memory = MemoryBudget::new(1 << 22);
    let i64_field = Field::new("i64", DataType::Int64, false);
    let text_field = Field::new("utf8", DataType::Utf8, true);
    let source_fields = UnionFields::try_new([3, 11], [i64_field.clone(), text_field.clone()]).unwrap();
    let text = StringArray::from(vec![None, Some("kept")]);
    let text_address = text.value_data().as_ptr();
    let union = UnionArray::try_new(source_fields, vec![11, 3, 11].into(), Some(vec![0, 0, 1].into()),
        vec![Arc::new(Int64Array::from(vec![42])), Arc::new(text)]).unwrap();
    let source_schema = Arc::new(Schema::new(vec![Field::new("v", union.data_type().clone(), false)]));
    let source = RecordBatch::try_new(source_schema, vec![Arc::new(union)]).unwrap();
    let target_fields = UnionFields::try_new([19, 9], [text_field, i64_field]).unwrap();
    let target = Schema::new(vec![Field::new("v", DataType::Union(target_fields, UnionMode::Dense), false)]);

    let page = conform_batch(FundedBatch::admit_raw(source, &memory).unwrap(), &target, &memory).unwrap();

    assert_eq!(page.batch().schema().as_ref(), &target);
    assert_eq!(page.declared_schema().as_ref(), &target);
    let output = page.batch().column(0).as_any().downcast_ref::<UnionArray>().unwrap();
    assert_eq!(output.type_ids().as_ref(), &[19, 9, 19]);
    assert_eq!(output.offsets().unwrap().as_ref(), &[0, 0, 1]);
    let text = output.child(19).as_any().downcast_ref::<StringArray>().unwrap();
    assert!(text.is_null(0));
    assert_eq!(text.value(1), "kept");
    assert_eq!(text.value_data().as_ptr(), text_address);
    assert_eq!(read_value(target.field(0), output, 1).unwrap(), Value::I64(42));
    drop(page);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn named_dense_union_conformance_keeps_compatible_channels_distinct() {
    use arrow_array::cast::AsArray;

    let memory = MemoryBudget::new(1 << 22);
    let left = Field::new("left", DataType::Int64, false);
    let right = Field::new("right", DataType::Int64, true);
    let alias = Field::new("unused", DataType::Int64, false);
    let source_fields = UnionFields::try_new([3, 11], [left.clone(), right.clone()]).unwrap();
    let left_values = Int64Array::from(vec![11, 33]);
    let right_values = Int64Array::from(vec![Some(22), None]);
    let left_address = left_values.values().as_ptr();
    let right_address = right_values.values().as_ptr();
    let source = UnionArray::try_new(source_fields, vec![11, 3, 11, 3].into(), Some(vec![0, 1, 1, 0].into()),
        vec![Arc::new(left_values), Arc::new(right_values)]).unwrap();
    let batch = RecordBatch::try_from_iter([("v", Arc::new(source) as arrow_array::ArrayRef)]).unwrap();
    let target_fields = UnionFields::try_new([25, 19, 9], [alias, right, left]).unwrap();
    let target = Schema::new(vec![Field::new("v", DataType::Union(target_fields, UnionMode::Dense), false)]);

    let page = conform_batch(FundedBatch::admit_raw(batch, &memory).unwrap(), &target, &memory).unwrap();

    assert_eq!(page.batch().schema().as_ref(), &target);
    let output = page.batch().column(0).as_union();
    assert_eq!(output.type_ids().as_ref(), &[19, 9, 19, 9]);
    assert_eq!(output.offsets().unwrap().as_ref(), &[0, 1, 1, 0]);
    assert!(output.child(25).is_empty());
    let left = output.child(9).as_primitive::<arrow_array::types::Int64Type>();
    let right = output.child(19).as_primitive::<arrow_array::types::Int64Type>();
    assert_eq!(left.values().as_ptr(), left_address);
    assert_eq!(right.values().as_ptr(), right_address);
    assert!(right.is_null(1));
    drop(page);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn named_dense_union_conformance_keeps_named_children_during_gather() {
    use arrow_array::cast::AsArray;

    let memory = MemoryBudget::new(1 << 22);
    let left = Field::new("left", DataType::Int64, false);
    let right = Field::new("right", DataType::Int64, true);
    let extra = Field::new("extra", DataType::Int64, true);
    let source_fields = UnionFields::try_new([3, 11, 15], [left.clone(), right.clone(), extra]).unwrap();
    let source = UnionArray::try_new(source_fields, vec![11, 15, 11, 3, 15].into(), Some(vec![0, 0, 1, 0, 1].into()),
        vec![Arc::new(Int64Array::from(vec![11])), Arc::new(Int64Array::from(vec![Some(22), None])),
             Arc::new(Int64Array::from(vec![Some(33), None]))]).unwrap();
    let batch = RecordBatch::try_from_iter([("v", Arc::new(source) as arrow_array::ArrayRef)]).unwrap();
    let target_fields = UnionFields::try_new([9, 19], [left, right]).unwrap();
    let target = Schema::new(vec![Field::new("v", DataType::Union(target_fields, UnionMode::Dense), false)]);

    let page = conform_batch(FundedBatch::admit_raw(batch, &memory).unwrap(), &target, &memory).unwrap();

    assert_eq!(page.batch().schema().as_ref(), &target);
    let output = page.batch().column(0).as_union();
    assert_eq!(output.type_ids().as_ref(), &[19, 9, 19, 9, 19]);
    assert_eq!(output.offsets().unwrap().as_ref(), &[0, 0, 1, 1, 2]);
    for (row, expected) in [Value::I64(22), Value::I64(33), Value::Null, Value::I64(11), Value::Null].into_iter().enumerate() {
        assert_eq!(read_value(target.field(0), output, row).unwrap(), expected);
    }
    drop(page);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn nullable_scalar_wrapping_selects_the_declared_null_leg() {
    let memory = MemoryBudget::new(1 << 22);
    let source = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)])), vec![Arc::new(Int64Array::from(vec![Some(7), None, Some(9)]))]).unwrap();
    let fields = UnionFields::try_new([31, 12], [Field::new("i64", DataType::Int64, false), Field::new("null", DataType::Null, true)]).unwrap();
    let target = Schema::new(vec![Field::new("v", DataType::Union(fields, UnionMode::Dense), false)]);
    let page = conform_batch(FundedBatch::admit_raw(source, &memory).unwrap(), &target, &memory).unwrap();
    assert_eq!(page.declared_schema().as_ref(), &target);
    let union = page.batch().column(0).as_any().downcast_ref::<UnionArray>().unwrap();
    assert_eq!(union.type_ids().as_ref(), &[31, 12, 31]);
    assert_eq!((0..3).map(|row| read_value(page.batch().schema().field(0), union, row).unwrap()).collect::<Vec<_>>(), [Value::I64(7), Value::Null, Value::I64(9)]);
    drop(page);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn a_typed_null_moves_to_the_null_leg_where_its_own_leg_declares_none() {
    let memory = MemoryBudget::new(1 << 22);
    let legs = |nullable| [Field::new("i64", DataType::Int64, false), Field::new("utf8", DataType::Utf8, nullable)];
    let union = UnionArray::try_new(UnionFields::try_new([3, 11], legs(true)).unwrap(), vec![11, 3, 11].into(), Some(vec![0, 0, 1].into()),
        vec![Arc::new(Int64Array::from(vec![42])), Arc::new(StringArray::from(vec![None, Some("kept")]))]).unwrap();
    let source = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("v", union.data_type().clone(), true)])), vec![Arc::new(union)]).unwrap();
    let [int, text] = legs(false);
    let declared = UnionFields::try_new([0, 1, 2], [Field::new("null", DataType::Null, true), int, text]).unwrap();
    let target = Schema::new(vec![Field::new("v", DataType::Union(declared, UnionMode::Dense), true)]);

    let page = conform_batch(FundedBatch::admit_raw(source, &memory).unwrap(), &target, &memory).unwrap();

    let output = page.batch().column(0).as_any().downcast_ref::<UnionArray>().unwrap();
    assert_eq!(output.type_ids().as_ref(), &[0, 1, 2]);
    assert_eq!(output.child(2).null_count(), 0);
    assert_eq!((0..3).map(|row| read_value(target.field(0), output, row).unwrap()).collect::<Vec<_>>(),
        [Value::Null, Value::I64(42), Value::Utf8("kept".into())]);
}

#[test]
fn nullable_scalar_wrapping_reuses_the_declared_nullable_value_leg() {
    let memory = MemoryBudget::new(1 << 22);
    let values = Int64Array::from(vec![Some(7), None, Some(9)]);
    let values_ptr = values.values().as_ptr();
    let validity_ptr = values.nulls().unwrap().buffer().as_ptr();
    let source = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)])), vec![Arc::new(values)]).unwrap();
    let fields = UnionFields::try_new([3, 31, 7], [
        Field::new("other_integer", DataType::Int64, false),
        Field::new("i64", DataType::Int64, true).with_metadata([("source", "declared")]),
        Field::new("utf8", DataType::Utf8, false),
    ]).unwrap();
    let target = Schema::new(vec![Field::new("v", DataType::Union(fields, UnionMode::Dense), false)]);

    let page = conform_batch(FundedBatch::admit_raw(source, &memory).unwrap(), &target, &memory).unwrap();

    assert_eq!(page.declared_schema().as_ref(), &target);
    assert_eq!(page.batch().schema_ref().as_ref(), &target);
    let union = page.batch().column(0).as_any().downcast_ref::<UnionArray>().unwrap();
    assert_eq!(union.type_ids().as_ref(), &[31, 31, 31]);
    assert_eq!(union.offsets().unwrap().as_ref(), &[0, 1, 2]);
    assert!(union.child(3).is_empty());
    let child = union.child(31).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(child.values().as_ptr(), values_ptr);
    assert_eq!(child.nulls().unwrap().buffer().as_ptr(), validity_ptr);
    assert_eq!((0..3).map(|row| read_value(target.field(0), union, row).unwrap()).collect::<Vec<_>>(), [Value::I64(7), Value::Null, Value::I64(9)]);
    drop(page);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn nullable_scalar_wrapping_populates_only_the_matching_named_leg() {
    let memory = MemoryBudget::new(1 << 22);
    let values = Int64Array::from(vec![Some(7), None, Some(9)]);
    let source = RecordBatch::try_from_iter([("value", Arc::new(values) as arrow_array::ArrayRef)]).unwrap();
    let fields = UnionFields::try_new([3, 31, 9, 12], [
        Field::new("earlier", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
        Field::new("later", DataType::Int64, false),
        Field::new("null", DataType::Null, true),
    ]).unwrap();
    let target = Schema::new(vec![Field::new("value", DataType::Union(fields, UnionMode::Dense), false)]);

    let page = conform_batch(FundedBatch::admit_raw(source, &memory).unwrap(), &target, &memory).unwrap();

    assert_eq!(page.batch().schema_ref().as_ref(), &target);
    let union = page.batch().column(0).as_any().downcast_ref::<UnionArray>().unwrap();
    assert_eq!(union.type_ids().as_ref(), &[31, 12, 31]);
    assert!(union.child(3).is_empty());
    assert!(union.child(9).is_empty());
    assert_eq!((0..3).map(|row| read_value(target.field(0), union, row).unwrap()).collect::<Vec<_>>(),
        [Value::I64(7), Value::Null, Value::I64(9)]);
    drop(page);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn nested_list_layout_keeps_child_names_metadata_and_retained_buffers() {
    let memory = MemoryBudget::new(1 << 23);
    let value = Value::list(vec![Value::Struct(StructFields::from([("a".into(), Value::I64(5)), ("z".into(), Value::Utf8("nested".into()))]))]);
    let logical = value.logical_type();
    let source = RecordBatch::try_new(Arc::new(Schema::new(vec![to_field("v", &logical).unwrap()])), vec![copy_array(&logical, std::slice::from_ref(&value)).unwrap()]).unwrap();
    let child = Field::new("items", DataType::Struct(vec![Field::new("z", DataType::Utf8, false), Field::new("a", DataType::Int64, false)].into()), false)
        .with_metadata(std::collections::HashMap::from([("source".into(), "declared".into())]));
    let target = Schema::new(vec![Field::new("v", DataType::List(Arc::new(child)), false)]);
    let page = conform_batch(FundedBatch::admit_raw(source, &memory).unwrap(), &target, &memory).unwrap();
    assert_eq!(page.batch().schema().as_ref(), &target);
    let retained = Arc::clone(page.batch().column(0));
    drop(page);
    assert!(memory.used_bytes() > 0);
    assert_eq!(read_value(target.field(0), retained.as_ref(), 0).unwrap(), value);
    drop(retained);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn declared_schema_metadata_is_reserved_before_exact_or_adapted_clones() {
    for exact in [false, true] {
        let memory = MemoryBudget::new(1 << 20);
        let target = Schema::empty().with_metadata(std::collections::HashMap::from([("large".into(), "x".repeat(128 * 1024))]));
        let source = RecordBatch::new_empty(Arc::new(if exact { target.clone() } else { Schema::empty() }));
        let source = FundedBatch::admit_raw(source, &memory).unwrap();
        let error = conform_batch(source, &target, &memory).err().unwrap();
        assert_eq!(error.code.name, "rtdb/memory-budget-exceeded");
        assert_eq!(error.category(), rtdb_value::error::AnomalyCategory::Busy);
        assert_eq!(memory.used_bytes(), 0);
    }
}

fn promoted_union_field() -> Field {
    let fields = UnionFields::try_new([0, 1, 2], [Field::new("f64", DataType::Float64, true), Field::new("utf8", DataType::Utf8, false), Field::new("null", DataType::Null, true)]).unwrap();
    Field::new("v", DataType::Union(fields, UnionMode::Dense), false)
}

fn leg_names(field: &Field, union: &UnionArray) -> Vec<String> {
    let DataType::Union(fields, _) = field.data_type() else { panic!("Expected a union field") };
    (0..union.len()).map(|row| fields.iter().find(|(id, _)| *id == union.type_id(row)).unwrap().1.name().clone()).collect()
}

#[test]
fn written_union_nulls_land_in_the_null_leg_even_after_a_nullable_leg() {
    let declared = promoted_union_field();
    let logical = rtdb_columnar::from_field(&declared).unwrap();
    assert_eq!(logical, LogicalType::from_legs([LogicalType::Scalar(ScalarType::F64), LogicalType::Scalar(ScalarType::Utf8), LogicalType::Null]));
    let values = vec![Value::F64(1.5), Value::Null, Value::Utf8("a".into()), Value::Null];
    let built = rtdb_columnar::build_array(&logical, &values).unwrap();
    let built_field = to_field("v", &logical).unwrap();
    let union = built.as_any().downcast_ref::<UnionArray>().unwrap();
    assert_eq!(leg_names(&built_field, union), ["f64", "null", "utf8", "null"]);
    let DataType::Union(fields, _) = built_field.data_type() else { unreachable!() };
    let f64_leg = fields.iter().find(|(_, field)| field.name() == "f64").unwrap().0;
    assert_eq!(union.child(f64_leg).null_count(), 0);
    assert_eq!((0..4).map(|row| read_value(&built_field, union, row).unwrap()).collect::<Vec<_>>(), values);
}

#[test]
fn nulls_already_in_a_nullable_leg_read_as_null_and_rewrite_into_the_null_leg() {
    let declared = promoted_union_field();
    let DataType::Union(fields, _) = declared.data_type() else { unreachable!() };
    let children: Vec<Arc<dyn Array>> = vec![Arc::new(arrow_array::Float64Array::from(vec![Some(1.5), None])), Arc::new(StringArray::from(vec!["a"])), Arc::new(NullArray::new(1))];
    let promoted = UnionArray::try_new(fields.clone(), ScalarBuffer::from(vec![0, 0, 1, 2]), Some(ScalarBuffer::from(vec![0, 1, 0, 0])), children).unwrap();
    let values = (0..4).map(|row| read_value(&declared, &promoted, row).unwrap()).collect::<Vec<_>>();
    assert_eq!(values, [Value::F64(1.5), Value::Null, Value::Utf8("a".into()), Value::Null]);
    let logical = rtdb_columnar::from_field(&declared).unwrap();
    let copied = copy_array(&logical, &values).unwrap();
    let union = copied.as_any().downcast_ref::<UnionArray>().unwrap();
    assert_eq!(leg_names(&to_field("v", &logical).unwrap(), union), ["f64", "null", "utf8", "null"]);
}

#[test]
fn a_nullable_vector_union_conforms_to_its_declared_plain_layout_with_typed_components() {
    use arrow_array::{ArrayRef, FixedSizeListArray, Float32Array};
    let memory = MemoryBudget::new(1 << 22);
    let vector = LogicalType::List { kind: rtdb_storage_encoding::logical::ListKind::FixedSizeList(2), element: Box::new(LogicalType::Scalar(ScalarType::F32).maybe()) };
    let vector_field = to_field(rtdb_columnar::leg_name(&vector).unwrap(), &vector).unwrap();
    let null_field = to_field(rtdb_columnar::leg_name(&LogicalType::Null).unwrap(), &LogicalType::Null).unwrap();
    let DataType::FixedSizeList(item, _) = vector_field.data_type() else { panic!("vector layout") };
    let vectors = FixedSizeListArray::new(Arc::clone(item), 2, Arc::new(Float32Array::from(vec![Some(-0.0), None, Some(f32::NAN), Some(2.5)])), None);
    let fields = UnionFields::try_new(vec![0, 1], vec![vector_field.clone(), null_field]).unwrap();
    let union = UnionArray::try_new(fields.clone(), ScalarBuffer::from(vec![0i8, 1, 0]), Some(ScalarBuffer::from(vec![1i32, 0, 0])),
        vec![Arc::new(vectors) as ArrayRef, Arc::new(NullArray::new(1))]).unwrap();
    let source = Schema::new(vec![Field::new("embedding", DataType::Union(fields, UnionMode::Dense), false)]);
    let target = Schema::new(vec![to_field("embedding", &vector.clone().maybe()).unwrap()]);
    let union: ArrayRef = Arc::new(union);
    assert!(rtdb_columnar::relayout_arrow_column(Arc::clone(&union), source.field(0), target.field(0)).is_err(), "the union stays a union outside result conformance");
    let page = conform_batch(FundedBatch::admit_raw(RecordBatch::try_new(Arc::new(source), vec![union]).unwrap(), &memory).unwrap(), &target, &memory).unwrap();
    let column = page.batch().column(0).as_any().downcast_ref::<FixedSizeListArray>().unwrap();
    assert_eq!(column.nulls().map(|nulls| nulls.iter().collect::<Vec<_>>()), Some(vec![true, false, true]));
    let components = column.values().as_any().downcast_ref::<Float32Array>().unwrap();
    let rows = |row: usize| (0..2).map(|index| components.is_valid(row * 2 + index).then(|| components.value(row * 2 + index).to_bits())).collect::<Vec<_>>();
    assert_eq!(rows(0), [Some(f32::NAN.to_bits()), Some(2.5f32.to_bits())]);
    assert_eq!(rows(2), [Some((-0.0f32).to_bits()), None]);
    drop(page);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn arrow_surface_conformance_collapses_a_nullable_union_inside_a_list() {
    use arrow_array::{ArrayRef, ListArray};
    use arrow_buffer::OffsetBuffer;
    let memory = MemoryBudget::new(1 << 22);
    let fields = UnionFields::try_new([5, 9], [Field::new("i64", DataType::Int64, false), Field::new("null", DataType::Null, true)]).unwrap();
    let values: ArrayRef = Arc::new(UnionArray::try_new(fields, vec![5, 9, 5].into(), Some(vec![1, 0, 0].into()),
        vec![Arc::new(Int64Array::from(vec![11, 17])), Arc::new(NullArray::new(1))]).unwrap());
    let item = Arc::new(Field::new("item", values.data_type().clone(), true));
    let list: ArrayRef = Arc::new(ListArray::new(item, OffsetBuffer::new(vec![0, 3].into()), values, None));
    let source = Schema::new(vec![Field::new("v", list.data_type().clone(), false)]);
    let field = Field::new("v", DataType::List(Arc::new(Field::new("item", DataType::Int64, false))), false);
    let target = Schema::new(vec![field]);
    let batch = RecordBatch::try_new(Arc::new(source), vec![list]).unwrap();
    let page = conform_batch(FundedBatch::admit_raw(batch, &memory).unwrap(), &target, &memory).unwrap();
    let list = page.batch().column(0).as_any().downcast_ref::<ListArray>().unwrap();
    let children = list.values().as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(children.iter().collect::<Vec<_>>(), [Some(17), None, Some(11)]);
    assert_eq!(page.declared_schema().as_ref(), &target);
    assert_ne!(page.batch().schema().as_ref(), &target);
}

#[test]
fn arrow_surface_conformance_returns_the_failed_scratch_reservation() {
    let input = Field::new("v", DataType::Null, true);
    let output = Field::new("v", DataType::Utf8, false);
    let rows = 128;
    let array = NullArray::new(rows);
    let scratch = rtdb_columnar::arrow_relayout_bound(&array, &input, &output).unwrap();
    let schema_bytes = 8192 + 4 * (input.size() + output.size());
    let limit = schema_bytes * 2 + scratch - 1;
    let memory = MemoryBudget::new(limit);
    let source = RecordBatch::try_new(Arc::new(Schema::new(vec![input])), vec![Arc::new(array)]).unwrap();
    let source = FundedBatch::admit_raw(source, &MemoryBudget::new(1 << 20)).unwrap();
    let error = conform_batch(source, &Schema::new(vec![output]), &memory).err().unwrap();
    assert_eq!(error.code.name, "rtdb/memory-budget-exceeded");
    assert_eq!(error.message.as_deref(), Some(format!("Cannot reserve {scratch} bytes from budget {limit} with {} retained", memory.peak_bytes()).as_str()));
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn arrow_surface_borrowed_output_copies_nested_values_with_identical_arrow_buffers() {
    let values = [
        Value::Struct([("a".into(), Value::list(vec![Value::F64(-0.0), Value::Null]))].into_iter().collect()),
        Value::Struct([("a".into(), Value::list(vec![Value::F64(f64::from_bits(0x7ff8_0000_0000_0007))]))].into_iter().collect()),
    ];
    let ty = LogicalType::join_all(&values.iter().map(Value::logical_type).collect::<Vec<_>>());
    let old = copy_array(&ty, &values).unwrap();
    let borrowed = rtdb_columnar::copy_array_refs(&ty, &[&values[0], &values[1]]).unwrap();
    fn buffers(array: &arrow_data::ArrayData) -> Vec<Vec<u8>> {
        array.buffers().iter().map(|buffer| buffer.as_slice().to_vec())
            .chain(array.child_data().iter().flat_map(buffers)).collect()
    }
    assert_eq!(old.data_type(), borrowed.data_type());
    assert_eq!(buffers(&old.to_data()), buffers(&borrowed.to_data()));
}

#[test]
fn arrow_surface_conformance_gathers_duplicate_physical_legs_in_row_order() {
    let memory = MemoryBudget::new(1 << 22);
    let fields = UnionFields::try_new([2, 3, 5], [
        Field::new("first", DataType::Float64, true),
        Field::new("second", DataType::Float64, false),
        Field::new("null", DataType::Null, true),
    ]).unwrap();
    let first = arrow_array::Float64Array::from(vec![Some(-0.0), None]);
    let second = arrow_array::Float64Array::from(vec![f64::from_bits(0x7ff8_0000_0000_0042)]);
    let union = UnionArray::try_new(fields, vec![3, 2, 2, 5].into(), Some(vec![0, 1, 0, 0].into()),
        vec![Arc::new(first), Arc::new(second), Arc::new(NullArray::new(1))]).unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("v", union.data_type().clone(), false)]));
    let input = FundedBatch::admit_raw(RecordBatch::try_new(schema, vec![Arc::new(union)]).unwrap(), &memory).unwrap();
    let target = Schema::new(vec![Field::new("v", DataType::Float64, false)]);
    let page = conform_batch(input, &target, &memory).unwrap();
    let output = page.batch().column(0).as_any().downcast_ref::<arrow_array::Float64Array>().unwrap();
    assert_eq!(output.iter().map(|value| value.map(f64::to_bits)).collect::<Vec<_>>(),
        [Some(0x7ff8_0000_0000_0042), None, Some((-0.0f64).to_bits()), None]);
}

#[test]
fn arrow_surface_conformance_admits_repeated_union_offsets_before_copying() {
    let value = "v".repeat(32 << 10);
    let copies = 16;
    let fields = UnionFields::try_new([0, 1], [Field::new("utf8", DataType::Utf8, false), Field::new("null", DataType::Null, true)]).unwrap();
    let union = UnionArray::try_new(fields, vec![0i8; copies].into_iter().chain([1]).collect(), Some(vec![0i32; copies + 1].into()),
        vec![Arc::new(StringArray::from(vec![value.as_str()])), Arc::new(NullArray::new(1))]).unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("v", union.data_type().clone(), false)]));
    let source = FundedBatch::admit_raw(RecordBatch::try_new(schema, vec![Arc::new(union)]).unwrap(), &MemoryBudget::new(1 << 20)).unwrap();
    let target = Schema::new(vec![Field::new("v", DataType::Utf8, true)]);

    let limited = MemoryBudget::new(256 << 10);
    let error = conform_batch(source.clone(), &target, &limited).err().unwrap();
    assert!(error.is(&rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted)));
    assert!(limited.peak_bytes() < value.len() * 3);
    assert_eq!(limited.used_bytes(), 0);

    let memory = MemoryBudget::new(8 << 20);
    let output = conform_batch(source, &target, &memory).unwrap();
    let strings = output.batch().column(0).as_any().downcast_ref::<StringArray>().unwrap();
    assert!(strings.iter().eq(std::iter::repeat_n(Some(value.as_str()), copies).chain([None])));
}

#[test]
fn arrow_surface_conformance_admits_typed_null_padding_before_copying() {
    let rows = 32;
    let item = Arc::new(Field::new("item", DataType::FixedSizeBinary(4096), false));
    let list = DataType::FixedSizeList(item, 4);
    let fields = UnionFields::try_new([0, 1], [Field::new("list", list.clone(), false), Field::new("null", DataType::Null, true)]).unwrap();
    let union = UnionArray::try_new(fields, vec![1i8; rows].into(), Some(vec![0i32; rows].into()),
        vec![arrow_array::new_empty_array(&list), Arc::new(NullArray::new(1))]).unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("v", union.data_type().clone(), false)]));
    let source = FundedBatch::admit_raw(RecordBatch::try_new(schema, vec![Arc::new(union)]).unwrap(), &MemoryBudget::new(1 << 20)).unwrap();
    let target = Schema::new(vec![Field::new("v", list, true)]);
    let limited = MemoryBudget::new(256 << 10);

    let error = conform_batch(source, &target, &limited).err().unwrap();

    assert!(error.is(&rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted)));
    assert!(limited.peak_bytes() < (64 << 10));
    assert_eq!(limited.used_bytes(), 0);
}

#[test]
fn arrow_surface_conformance_reuses_contiguous_union_children_inside_lists() {
    use arrow_array::{ArrayRef, ListArray};
    use arrow_buffer::OffsetBuffer;

    let memory = MemoryBudget::new(1 << 22);
    let values = Int64Array::from(vec![4, 5]);
    let address = values.values().as_ptr();
    let legs = UnionFields::try_new([1, 2], [Field::new("i64", DataType::Int64, false), Field::new("null", DataType::Null, true)]).unwrap();
    let union: ArrayRef = Arc::new(UnionArray::try_new(legs, vec![1, 1].into(), Some(vec![0, 1].into()),
        vec![Arc::new(values), Arc::new(NullArray::new(0))]).unwrap());
    let item = Arc::new(Field::new("item", union.data_type().clone(), false));
    let list: ArrayRef = Arc::new(ListArray::new(item, OffsetBuffer::new(vec![0, 2].into()), union, None));
    let source = Schema::new(vec![Field::new("v", list.data_type().clone(), false)]);
    let target = Schema::new(vec![Field::new("v", DataType::List(Arc::new(Field::new("item", DataType::Int64, true))), false)]);
    let batch = RecordBatch::try_new(Arc::new(source), vec![list]).unwrap();
    let page = conform_batch(FundedBatch::admit_raw(batch, &memory).unwrap(), &target, &memory).unwrap();
    let list = page.batch().column(0).as_any().downcast_ref::<ListArray>().unwrap();
    let values = list.values().as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(values.values().as_ptr(), address);
}

#[test]
fn monomorphic_conformance_reuses_the_owner_and_keeps_source_nullability() {
    let source_memory = MemoryBudget::new(1 << 20);
    let output_memory = MemoryBudget::new(1 << 20);
    let values = Arc::new(Int64Array::from(vec![Some(-2), None, Some(11)])) as ArrayRef;
    let input = RecordBatch::try_from_iter([("v", values)]).unwrap();
    let input = FundedBatch::admit_raw(input, &source_memory).unwrap();
    let original = input.columns()[0].clone();
    let target = Field::new("v", DataType::Int64, false)
        .with_metadata([("label", "amount")]);
    let declared = Schema::new(vec![target.clone()]);
    let conformed = conform_batch(input, &declared, &output_memory).unwrap();
    let column = &conformed.funded().columns()[0];

    let actual = Schema::new(vec![target.with_nullable(true)]);
    let expected = RecordBatch::try_new(Arc::new(actual), vec![Arc::clone(original.array())]).unwrap();
    assert_eq!(conformed.declared_schema().as_ref(), &declared);
    assert_eq!(conformed.batch(), &expected);
    assert!(Arc::ptr_eq(column.array(), original.array()));
    assert!(Arc::ptr_eq(&column.owners()[0], &original.owners()[0]));
    assert_eq!(output_memory.peak_bytes(), output_memory.used_bytes());
}
