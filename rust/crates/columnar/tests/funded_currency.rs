use std::panic::RefUnwindSafe;
use std::sync::{Arc, atomic::{AtomicBool, Ordering}};

use arrow_array::{
    Array, ArrayRef, Int64Array, ListArray, StringArray, StructArray,
    types::{Int32Type, Int64Type},
};
use arrow_schema::{DataType, Field, Fields, Schema, UnionFields};
use rtdb_budget::{credit::{Credit, try_funded_vec_with_capacity, try_push}, memory::MemoryBudget};
use rtdb_columnar::{
    AlignedBlock64, FundedAllocation, FundedBatch, FundedBooleanBuilder, FundedColumn, FundedColumnBuilder,
    FundedFixedSizeBinaryBuilder, FundedInt64Builder, FundedList32Builder, FundedMapBuilder,
    FundedNullBuilder, FundedRunBuilder, FundedStringBuilder, FundedStringDictionaryBuilder,
    FundedUnionBuilder,
};

fn assert_allocation_traits<T: Send + Sync + RefUnwindSafe>() {}
fn assert_send_sync<T: Send + Sync>() {}

#[derive(Debug)]
struct DropPermit(Arc<AtomicBool>);

impl Drop for DropPermit {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

#[test]
fn checked_views_require_the_original_validity_and_dictionary_backing() {
    use arrow_array::{DictionaryArray, Int32Array};
    use arrow_buffer::NullBuffer;

    let memory = MemoryBudget::new(1 << 20);
    let integers = FundedColumn::admit_raw(Arc::new(Int64Array::from(vec![Some(1), None, Some(3)])), &memory).unwrap();
    let slice = integers.array().slice(1, 2);
    let accepted = integers.checked_view(slice).unwrap();
    assert!(Arc::ptr_eq(&accepted.owners()[0], &integers.owners()[0]));
    let source = integers.array().as_any().downcast_ref::<Int64Array>().unwrap();
    let outside = Arc::new(Int64Array::new(source.values().clone(), Some(NullBuffer::from(vec![false, true, true]))));
    assert_eq!(integers.checked_view(outside).unwrap_err().code, rtdb_columnar::errors::ARRAY_LAYOUT);

    let dictionary = DictionaryArray::<Int32Type>::try_new(
        Int32Array::from(vec![0, 1]), Arc::new(StringArray::from(vec!["a", "b"])),
    ).unwrap();
    let dictionary = FundedColumn::admit_raw(Arc::new(dictionary), &memory).unwrap();
    let source = dictionary.array().as_any().downcast_ref::<DictionaryArray<Int32Type>>().unwrap();
    let outside = DictionaryArray::<Int32Type>::try_new(
        source.keys().clone(), Arc::new(StringArray::from(vec!["a", "b"])),
    ).unwrap();
    assert_eq!(dictionary.checked_view(Arc::new(outside)).unwrap_err().code, rtdb_columnar::errors::ARRAY_LAYOUT);
    drop((accepted, integers, dictionary));
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn funded_allocation_and_currency_satisfy_arrow_unwind_and_thread_traits() {
    assert_allocation_traits::<FundedAllocation>();
    assert_send_sync::<FundedColumn>();
    assert_send_sync::<FundedBatch>();
}

#[test]
fn funded_builders_charge_on_growth_freeze_zero_copy_and_release_on_drop() {
    let budget = MemoryBudget::new(1 << 20);
    let credit = Credit::with_chunk(&budget, 0);

    let mut ints = FundedInt64Builder::new(&credit);
    for i in 0..64i64 {
        ints.append_value(i).unwrap();
    }
    let int_col = ints.finish().unwrap();
    assert_eq!(int_col.len(), 64);
    assert!(int_col.retained_bytes() >= 64 * std::mem::size_of::<i64>());

    let mut strings = FundedStringBuilder::new(&credit);
    for i in 0..64 {
        if i % 8 == 0 {
            strings.append_null().unwrap();
        } else {
            strings.append_value(format!("row-{i}")).unwrap();
        }
    }
    let str_col = strings.finish().unwrap();
    assert_eq!(str_col.len(), 64);
    assert_eq!(str_col.array().null_count(), 8);

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
    ]));
    let batch = FundedBatch::from_columns(schema, vec![int_col.clone(), str_col.clone()], 64).unwrap();
    let total_retained = batch.retained_bytes();
    assert_eq!(total_retained, int_col.retained_bytes() + str_col.retained_bytes());
    assert_eq!(budget.used_bytes(), total_retained);

    // Projection drops unselected column's owners.
    let projected = batch.project(&[0]).unwrap();
    assert_eq!(projected.num_columns(), 1);
    assert_eq!(projected.retained_bytes(), int_col.retained_bytes());

    // Slicing keeps owners.
    let sliced = projected.slice(10, 5).unwrap();
    assert_eq!(sliced.num_rows(), 5);
    assert_eq!(sliced.retained_bytes(), int_col.retained_bytes());
    let values = sliced.as_record_batch().column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(values.value(0), 10);
    assert_eq!(values.value(4), 14);

    drop(batch);
    drop(str_col);
    assert_eq!(budget.used_bytes(), int_col.retained_bytes());

    drop(int_col);
    drop(projected);
    assert_eq!(budget.used_bytes(), sliced.retained_bytes());

    drop(sliced);
    assert_eq!(budget.used_bytes(), 0);
}

#[test]
fn funded_builder_refuses_growth_before_allocating() {
    let budget = MemoryBudget::new(128);
    let credit = Credit::with_chunk(&budget, 0);
    let mut strings = FundedStringBuilder::new(&credit);
    let err = strings.append_value("x".repeat(256)).unwrap_err();
    assert_eq!(err.code.name, "rtdb/memory-budget-exceeded");
    drop(strings);
    assert_eq!(budget.used_bytes(), 0);
}

#[test]
fn funded_nested_and_special_builders_freeze_and_release_cleanly() {
    let budget = MemoryBudget::new(1 << 20);
    let credit = Credit::with_chunk(&budget, 0);

    let mut nulls = FundedNullBuilder::new();
    nulls.append_nulls(3).unwrap();
    let null_col = nulls.finish().unwrap();
    assert_eq!(null_col.retained_bytes(), 0);

    let mut bools = FundedBooleanBuilder::new(&credit);
    bools.append_slice(&[true, false, true]).unwrap();
    let bool_col = bools.finish().unwrap();
    assert_eq!(bool_col.len(), 3);

    let mut fsb = FundedFixedSizeBinaryBuilder::new(&credit, 4).unwrap();
    fsb.append_value(b"abcd").unwrap();
    fsb.append_null().unwrap();
    fsb.append_value(b"efgh").unwrap();
    let fsb_col = fsb.finish().unwrap();
    assert_eq!(fsb_col.array().null_count(), 1);

    let item_field = Arc::new(Field::new("item", DataType::Int64, false));
    let mut list_builder = FundedList32Builder::new(&credit, item_field, FundedInt64Builder::new(&credit));
    list_builder.values().append_slice(&[1, 2]).unwrap();
    list_builder.append(true).unwrap();
    list_builder.append_null().unwrap();
    list_builder.values().append_value(3).unwrap();
    list_builder.append(true).unwrap();
    let list_col = list_builder.finish().unwrap();
    let list_arr = list_col.array().as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(list_arr.len(), 3);
    assert!(list_arr.is_null(1));

    let entry_fields = Fields::from(vec![
        Field::new("key", DataType::Utf8, false),
        Field::new("value", DataType::Int64, true),
    ]);
    let entries_field = Arc::new(Field::new("entries", DataType::Struct(entry_fields), false));
    let mut map_builder = FundedMapBuilder::new(
        &credit,
        entries_field,
        false,
        FundedStringBuilder::new(&credit),
        FundedInt64Builder::new(&credit),
    )
    .unwrap();
    map_builder.keys().append_value("k1").unwrap();
    map_builder.values().append_value(42).unwrap();
    map_builder.append(true).unwrap();
    let map_col = map_builder.finish().unwrap();
    assert_eq!(map_col.len(), 1);

    let struct_col = FundedColumn::from_struct(
        Fields::from(vec![
            Field::new("b", DataType::Boolean, false),
            Field::new("f", DataType::FixedSizeBinary(4), true),
        ]),
        vec![bool_col, fsb_col],
        None,
        3,
    )
    .unwrap();
    assert_eq!(struct_col.array().as_any().downcast_ref::<StructArray>().unwrap().len(), 3);

    let union_fields = UnionFields::try_new(
        vec![0, 1],
        vec![
            Field::new("i", DataType::Int64, false),
            Field::new("s", DataType::Utf8, false),
        ],
    )
    .unwrap();
    let mut union_builder = FundedUnionBuilder::dense(&credit, union_fields);
    let mut u_ints = FundedInt64Builder::new(&credit);
    let mut u_strs = FundedStringBuilder::new(&credit);
    u_ints.append_value(7).unwrap();
    union_builder.append_dense(0, 0).unwrap();
    u_strs.append_value("hi").unwrap();
    union_builder.append_dense(1, 0).unwrap();
    let union_col = union_builder.finish(vec![u_ints.finish().unwrap(), u_strs.finish().unwrap()]).unwrap();
    assert_eq!(union_col.len(), 2);

    let mut run_builder = FundedRunBuilder::<Int32Type, _>::new(&credit, FundedStringBuilder::new(&credit));
    run_builder.values().append_value("a").unwrap();
    run_builder.append_run(3).unwrap();
    run_builder.values().append_value("b").unwrap();
    run_builder.append_run(2).unwrap();
    let run_col = run_builder.finish().unwrap();
    assert_eq!(run_col.len(), 5);

    let mut dict_builder = FundedStringDictionaryBuilder::<Int32Type>::new(&credit);
    dict_builder.append_value("alpha").unwrap();
    dict_builder.append_value("beta").unwrap();
    dict_builder.append_value("alpha").unwrap();
    let dict_col = dict_builder.finish().unwrap();
    assert_eq!(dict_col.len(), 3);

    drop((null_col, list_col, map_col, struct_col, union_col, run_col, dict_col));
    assert_eq!(budget.used_bytes(), 0);
}

#[test]
fn transport_admission_retains_typed_custody_and_counts_shared_reservation_once() {
    let budget = MemoryBudget::new(1 << 20);
    let dropped = Arc::new(AtomicBool::new(false));
    let custody = Arc::new(DropPermit(Arc::clone(&dropped)));

    let arr1 = Arc::new(Int64Array::from(vec![1i64, 2, 3]));
    let arr2 = Arc::new(StringArray::from(vec!["a", "b", "c"]));
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Utf8, false),
    ]));
    let raw = arrow_array::RecordBatch::try_new(schema, vec![arr1, arr2]).unwrap();
    let reservation = budget.reserve(512).unwrap();
    let funded = FundedBatch::admit_transport(raw, reservation, Some(custody)).unwrap();

    assert_eq!(funded.retained_bytes(), 512);
    assert!(!dropped.load(Ordering::SeqCst));
    let exported_col = Arc::clone(funded.as_record_batch().column(0));
    drop(funded);
    assert!(!dropped.load(Ordering::SeqCst));
    assert_eq!(budget.used_bytes(), 512);

    drop(exported_col);
    assert!(dropped.load(Ordering::SeqCst));
    assert_eq!(budget.used_bytes(), 0);
}

#[test]
fn funded_primitive_builder_supports_non_default_data_types_and_64bit_run_ends() {
    let budget = MemoryBudget::new(1 << 20);
    let credit = Credit::with_chunk(&budget, 0);

    let mut run_builder = FundedRunBuilder::<Int64Type, _>::new(&credit, FundedInt64Builder::new(&credit));
    run_builder.values().append_value(100).unwrap();
    run_builder.append_run(4).unwrap();
    let run_col = run_builder.finish().unwrap();
    assert_eq!(run_col.len(), 4);
    drop(run_col);
    assert_eq!(budget.used_bytes(), 0);
}

#[test]
fn frozen_native_buffer_borrows_initialized_values_and_charges_spare_capacity() {
    let budget = MemoryBudget::new(1 << 20);
    let credit = Credit::with_chunk(&budget, 0);
    let mut values = try_funded_vec_with_capacity(8, credit.allocator()).unwrap();
    let value = 0x0102_0304_u32;
    try_push(&mut values, value).unwrap();
    let ptr = values.as_ptr().cast::<u8>();
    let charge = values.capacity() * size_of::<u32>();

    let (buffer, owner) = FundedAllocation::from_vec(values);
    let owner = owner.unwrap();
    assert_eq!(buffer.as_ptr(), ptr);
    assert_eq!(buffer.as_slice(), &value.to_ne_bytes());
    assert_eq!(owner.charged_bytes(), charge);
    drop(buffer);
    assert_eq!(budget.used_bytes(), charge);
    drop(owner);
    assert_eq!(budget.used_bytes(), 0);
}

#[test]
fn frozen_aligned_slice_retains_custody_and_charge_through_the_last_byte() {
    let budget = MemoryBudget::new(1 << 20);
    let credit = Credit::with_chunk(&budget, 0);
    let dropped = Arc::new(AtomicBool::new(false));
    let custody = Arc::new(DropPermit(Arc::clone(&dropped)));
    let mut blocks = try_funded_vec_with_capacity(3, credit.allocator()).unwrap();
    try_push(&mut blocks, AlignedBlock64([1; 64])).unwrap();
    try_push(&mut blocks, AlignedBlock64([2; 64])).unwrap();
    let ptr = blocks.as_ptr().cast::<u8>();
    let charge = blocks.capacity() * size_of::<AlignedBlock64>();

    let (buffer, owner) = FundedAllocation::from_aligned_blocks(blocks, 65, Some(custody));
    assert_eq!(buffer.as_ptr(), ptr);
    assert_eq!(buffer.len(), 65);
    let tail = buffer.slice(64);
    drop((owner, buffer));
    assert_eq!(tail.as_slice(), &[2]);
    assert!(!dropped.load(Ordering::SeqCst));
    assert_eq!(budget.used_bytes(), charge);
    drop(tail);
    assert!(dropped.load(Ordering::SeqCst));
    assert_eq!(budget.used_bytes(), 0);
}

#[test]
fn empty_funded_buffers_and_ipc_body_freeze_with_zero_retained_bytes() {
    let budget = MemoryBudget::new(1 << 20);
    let credit = Credit::with_chunk(&budget, 0);

    let empty_vec: rtdb_budget::credit::FundedVec<i64> =
        rtdb_budget::credit::FundedVec::new_in(credit.allocator());
    let (buf, owner) = FundedAllocation::from_vec(empty_vec);
    assert!(buf.is_empty());
    assert!(owner.is_none());

    let empty_blocks: rtdb_budget::credit::FundedVec<rtdb_columnar::AlignedBlock64> =
        rtdb_budget::credit::FundedVec::new_in(credit.allocator());
    let (buf, owner) = FundedAllocation::from_aligned_blocks(empty_blocks, 0, None);
    assert!(buf.is_empty());
    assert!(owner.is_none());

    let empty_bools = FundedBooleanBuilder::new(&credit).finish().unwrap();
    assert!(empty_bools.is_empty());
    assert_eq!(empty_bools.retained_bytes(), 0);

    let (ipc_buf, ipc_owner) = rtdb_columnar::ipc::copy_into_funded_ipc_body(&[], &budget, None).unwrap();
    assert!(ipc_buf.is_empty());
    assert!(ipc_owner.is_none());
    assert_eq!(budget.used_bytes(), 0);
}

#[test]
fn funded_value_column_builders_and_interleave_distinct_rows_release_budget_on_drop() {
    use arrow_schema::{Field, Schema};
    use rtdb_storage_encoding::{
        logical::{LogicalType, ScalarType},
        value::Value,
    };

    let budget = MemoryBudget::new(1 << 20);
    let values = vec![Value::I64(10), Value::Null, Value::I64(30)];
    let ty = LogicalType::Scalar(ScalarType::I64).maybe();
    let col = rtdb_columnar::copy_funded_column(&ty, &values, &budget).unwrap();
    assert_eq!(col.len(), 3);
    assert!(col.retained_bytes() > 0);

    let text_ty = LogicalType::Scalar(ScalarType::Utf8);
    let text_col = rtdb_columnar::build_funded_column(
        &text_ty,
        &[Value::Utf8("alpha".into()), Value::Utf8("beta".into()), Value::Utf8("gamma".into())],
        &budget,
    )
    .unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("n", col.data_type().clone(), true),
        Field::new("s", text_col.data_type().clone(), false),
    ]));
    let schema_res = budget.reserve(256).unwrap();
    let batch = FundedBatch::from_columns(schema, vec![col, text_col], 3)
        .unwrap()
        .with_schema_reservation(schema_res);
    assert!(batch.owns_schema());
    let sliced = batch.slice(1, 2).unwrap();
    assert!(sliced.owns_schema());

    let interleaved = FundedBatch::interleave_distinct_rows(&[&batch], &[(0, 2), (0, 0)], &budget).unwrap();
    assert_eq!(interleaved.num_rows(), 2);
    assert!(FundedBatch::interleave_distinct_rows(&[&batch], &[(0, 0), (0, 0)], &budget).is_err());

    drop(interleaved);
    drop(sliced);
    drop(batch);
    assert_eq!(budget.used_bytes(), 0);
}

#[test]
fn column_batch_from_funded_reports_adopted_backing_in_working_set_bytes() {
    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};

    let budget = MemoryBudget::new(4 << 20);
    let schema = Arc::new(Schema::new(vec![
        Field::new("payload", DataType::Utf8, false),
        Field::new("key", DataType::Int64, false),
    ]));
    let record = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec!["x".repeat(1 << 20), String::new()])),
            Arc::new(Int64Array::from(vec![10, 20])),
        ],
    )
    .unwrap();
    let funded = FundedBatch::admit_raw(record, &budget).unwrap();
    let batch = rtdb_columnar::ColumnBatch::from_funded(funded, &budget).unwrap();
    assert_eq!(batch.working_set_bytes(&budget).unwrap(), budget.used_bytes());
    assert!(rtdb_columnar::distinct_charges(std::iter::once(batch.column_reservation(1)), &budget).unwrap() > (1 << 20));
    drop(batch);
    assert_eq!(budget.used_bytes(), 0);
}

#[test]
fn shared_relayout_preserves_a_sliced_column_and_its_charge_until_the_last_view_drops() {
    let budget = MemoryBudget::new(1 << 20);
    let source = budget.reserve(4096).unwrap();
    let weak = Arc::downgrade(&source);
    let input: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), None, Some(3), Some(4)]));
    let sliced = input.slice(1, 2);
    let before = sliced.to_data();
    let descriptors = sliced.get_array_memory_size() - sliced.get_buffer_memory_size();
    let grant = budget.reserve(8192).unwrap();
    let (column, residual) = FundedColumn::admit_relayout(sliced, grant, None, &[], Some(&source), true).unwrap();
    let residual = residual.unwrap();
    assert_eq!(residual.bytes(), descriptors + 2 * 128 + 256);
    assert_eq!(column.owners().len(), 1);
    assert_eq!(column.retained_bytes(), 4096);
    let after = column.array().to_data();
    assert_eq!(before, after);
    assert_eq!(before.buffers()[0].as_ptr(), after.buffers()[0].as_ptr());
    let validity = after.nulls().unwrap().buffer().clone();
    drop((source, residual, column, after, before, input));
    assert!(weak.upgrade().is_some());
    assert_eq!(budget.used_bytes(), 4096);
    drop(validity);
    assert!(weak.upgrade().is_none());
    assert_eq!(budget.used_bytes(), 0);
}

#[test]
fn shared_relayout_keeps_no_owner_for_nulls_and_refuses_an_escaped_grant() {
    use arrow_array::NullArray;

    let budget = MemoryBudget::new(1 << 20);
    let source = budget.reserve(4096).unwrap();
    let array: ArrayRef = Arc::new(NullArray::new(3));
    let grant = budget.reserve(8192).unwrap();
    let escaped = Arc::clone(&grant);
    assert!(FundedColumn::admit_relayout(Arc::clone(&array), escaped, None, &[], Some(&source), true).is_err());
    assert_eq!(grant.bytes(), 8192);
    let (column, residual) = FundedColumn::admit_relayout(array, grant, None, &[], Some(&source), true).unwrap();
    assert!(column.owners().is_empty());
    assert!(residual.is_some());
    drop((source, residual));
    assert_eq!(budget.used_bytes(), 0);
    assert_eq!(column.len(), 3);
}

#[test]
fn funded_column_admit_relayout_separates_shared_source_and_new_buffers() {
    use arrow_array::{Array, Int64Array, StructArray};
    use arrow_schema::{DataType, Field};

    let budget = MemoryBudget::new(1 << 20);
    let source_res = budget.reserve(4096).unwrap();
    let source_weak = Arc::downgrade(&source_res);
    let shared_vals: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
    let shared_ptr = shared_vals
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .values()
        .as_ptr();
    let new_vals: ArrayRef = Arc::new(Int64Array::from(vec![10, 20, 30]));
    let combined: ArrayRef = Arc::new(StructArray::from(vec![
        (Arc::new(Field::new("a", DataType::Int64, false)), Arc::clone(&shared_vals)),
        (Arc::new(Field::new("b", DataType::Int64, false)), new_vals),
    ]));
    let grant = budget.reserve(8192).unwrap();
    let (funded, residual) = FundedColumn::admit_relayout(
        combined,
        grant,
        Some(&shared_vals),
        &[],
        Some(&source_res),
        false,
    )
    .unwrap();
    assert!(residual.is_none());
    drop((source_res, shared_vals));

    let struct_arr = funded.array().as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(
        struct_arr
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .as_ptr(),
        shared_ptr
    );
    let only_new = Arc::clone(struct_arr.column(1));
    drop(funded);
    assert!(source_weak.upgrade().is_none());
    assert!(budget.used_bytes() > 0);
    drop(only_new);
    assert_eq!(budget.used_bytes(), 0);
}
