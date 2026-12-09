use std::sync::Arc;

use arrow_array::{BooleanArray, Int64Array, StringArray, UInt32Array};
use arrow_schema::{DataType, Field, Schema};
use rtdb_budget::{credit::Credit, memory::MemoryBudget};
use rtdb_columnar::{
    FundedBatch, FundedBooleanBuilder, FundedColumnBuilder, FundedInt64Builder,
    FundedStringBuilder, Selection,
    kernel::{
        FundedFilterPredicate, concat, concat_batches, filter, filter_batch, interleave,
        interleave_batches, mutable_array_data_copy, prep_null_mask_filter, run_bounded_array,
        take, take_batch,
    },
};
use rtdb_value::error::AnomalyCategory;

fn build_sample_batch(budget: &Arc<MemoryBudget>, start: i64, len: usize) -> FundedBatch {
    let credit = Credit::with_chunk(budget, 0);
    let mut ids = FundedInt64Builder::new(&credit);
    let mut names = FundedStringBuilder::new(&credit);
    for i in 0..len {
        ids.append_value(start + i as i64).unwrap();
        names.append_value(format!("item-{}", start + i as i64)).unwrap();
    }
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    FundedBatch::from_columns(schema, vec![ids.finish().unwrap(), names.finish().unwrap()], len).unwrap()
}

#[test]
fn kernel_boundary_refuses_before_calling_kernel_when_budget_is_exhausted() {
    let budget = MemoryBudget::new(64);
    let source_budget = MemoryBudget::new(1 << 20);
    let credit = Credit::with_chunk(&source_budget, 0);
    let mut b = FundedInt64Builder::new(&credit);
    b.append_slice(&[1, 2, 3, 4]).unwrap();
    let col = b.finish().unwrap();

    let mut called = false;
    let err = run_bounded_array(&[&col], 128, &budget, || {
        called = true;
        Ok(Arc::new(Int64Array::from(vec![1i64; 16])))
    })
    .unwrap_err();
    assert_eq!(err.code.name, "rtdb/memory-budget-exceeded");
    assert!(!called);
    assert_eq!(budget.used_bytes(), 0);
}

#[test]
fn kernel_boundary_returns_fault_and_drops_output_when_bound_is_exceeded() {
    let budget = MemoryBudget::new(1 << 20);
    let err = run_bounded_array(&[], 16, &budget, || {
        Ok(Arc::new(Int64Array::from(vec![42i64; 64])))
    })
    .unwrap_err();
    assert_eq!(err.category(), AnomalyCategory::Fault);
    assert_eq!(err.code.name, "rtdb/selection-allocation-bound");
    assert_eq!(budget.used_bytes(), 0);
}

#[test]
fn passthrough_buffers_inherit_input_owners_without_double_charging() {
    let budget = MemoryBudget::new(1 << 20);
    let batch = build_sample_batch(&budget, 0, 16);
    let initial = budget.used_bytes();
    assert_eq!(initial, batch.retained_bytes());

    // Single-input concat passes buffers through zero-copy.
    let single_col = concat(&[batch.column(0).unwrap()], &budget).unwrap();
    assert_eq!(budget.used_bytes(), initial);
    assert_eq!(single_col.retained_bytes(), batch.column(0).unwrap().retained_bytes());

    // All-true filter passes buffers through zero-copy.
    let all_true = BooleanArray::from(vec![true; 16]);
    let filtered = filter_batch(&batch, &all_true, &budget).unwrap();
    assert_eq!(budget.used_bytes(), initial);
    assert_eq!(filtered.retained_bytes(), initial);

    drop(batch);
    drop(single_col);
    assert_eq!(budget.used_bytes(), initial);
    drop(filtered);
    assert_eq!(budget.used_bytes(), 0);
}

#[test]
fn kernel_wrappers_cover_take_concat_interleave_filter_and_mutable_array_data() {
    let budget = MemoryBudget::new(1 << 20);
    let b1 = build_sample_batch(&budget, 0, 8);
    let b2 = build_sample_batch(&budget, 100, 8);

    // take / take_batch / select
    let indices = UInt32Array::from(vec![0, 3, 7, 3]);
    let taken_col = take(b1.column(0).unwrap(), &indices, &budget).unwrap();
    assert_eq!(taken_col.len(), 4);
    let taken_batch = take_batch(&b1, &indices, &budget).unwrap();
    assert_eq!(taken_batch.num_rows(), 4);
    let selected = b1.select(&Selection::Indices(vec![1, 2]), &budget).unwrap();
    assert_eq!(selected.num_rows(), 2);

    // concat / concat_batches
    let combined = concat_batches(b1.schema(), &[&b1, &b2], &budget).unwrap();
    assert_eq!(combined.num_rows(), 16);

    // interleave / interleave_batches
    let picks = [(0, 1), (1, 2), (0, 5)];
    let interleaved_col = interleave(&[b1.column(1).unwrap(), b2.column(1).unwrap()], &picks, &budget).unwrap();
    let names = interleaved_col.array().as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(names.value(0), "item-1");
    assert_eq!(names.value(1), "item-102");
    assert_eq!(names.value(2), "item-5");
    let interleaved_batch = interleave_batches(&[&b1, &b2], &picks, &budget).unwrap();
    assert_eq!(interleaved_batch.num_rows(), 3);

    // prep_null_mask_filter + FundedFilterPredicate + filter
    let credit = Credit::with_chunk(&budget, 0);
    let mut mask_builder = FundedBooleanBuilder::new(&credit);
    for i in 0..8 {
        if i % 3 == 0 {
            mask_builder.append_null().unwrap();
        } else {
            mask_builder.append_value(i % 2 == 0).unwrap();
        }
    }
    let mask_col = mask_builder.finish().unwrap();
    let prepped = prep_null_mask_filter(&mask_col, &budget).unwrap();
    let prepped_bools = prepped.array().as_any().downcast_ref::<BooleanArray>().unwrap();
    let predicate = FundedFilterPredicate::new(prepped_bools, true, &budget).unwrap();
    let filtered_col = predicate.filter(b1.column(0).unwrap(), &budget).unwrap();
    let filtered_batch = predicate.filter_batch(&b1, &budget).unwrap();
    let direct_filtered = filter(b1.column(0).unwrap(), prepped_bools, &budget).unwrap();
    assert_eq!(filtered_col.len(), predicate.count());
    assert_eq!(filtered_batch.num_rows(), predicate.count());
    assert_eq!(direct_filtered.len(), predicate.count());

    // mutable_array_data_copy
    let copied = mutable_array_data_copy(&[b1.column(0).unwrap()], 4096, &budget, |data| {
        let mut out = arrow_data::transform::MutableArrayData::new(vec![&data[0]], false, 2);
        out.extend(0, 2, 4);
        Ok(out.freeze())
    })
    .unwrap();
    assert_eq!(copied.len(), 2);

    // Dropping inputs releases their allocations while kernel outputs remain independently funded.
    drop((b1, b2, mask_col, prepped, predicate));
    assert!(budget.used_bytes() > 0);
    drop((
        taken_col,
        taken_batch,
        selected,
        combined,
        interleaved_col,
        interleaved_batch,
        filtered_col,
        filtered_batch,
        direct_filtered,
        copied,
    ));
    assert_eq!(budget.used_bytes(), 0);
}
