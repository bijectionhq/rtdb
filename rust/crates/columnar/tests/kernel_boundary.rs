use std::sync::Arc;

use arrow_array::Int64Array;
use arrow_schema::{DataType, Field, Schema};
use rtdb_budget::{credit::Credit, memory::MemoryBudget};
use rtdb_columnar::{
    FundedBatch, FundedColumnBuilder, FundedInt64Builder,
    FundedStringBuilder, Selection,
    kernel::{concat, concat_batches, interleave_batches, run_bounded_array},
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

    drop(batch);
    assert_eq!(budget.used_bytes(), single_col.retained_bytes());
    drop(single_col);
    assert_eq!(budget.used_bytes(), 0);
}

#[test]
fn kernel_wrappers_cover_select_concat_and_interleave() {
    let budget = MemoryBudget::new(1 << 20);
    let b1 = build_sample_batch(&budget, 0, 8);
    let b2 = build_sample_batch(&budget, 100, 8);

    let selected = b1.select(&Selection::Indices(vec![1, 2]), &budget).unwrap();
    assert_eq!(selected.num_rows(), 2);

    let combined = concat_batches(b1.schema(), &[&b1, &b2], &budget).unwrap();
    assert_eq!(combined.num_rows(), 16);

    let interleaved = interleave_batches(&[&b1, &b2], &[(0, 1), (1, 2), (0, 5)], &budget).unwrap();
    let ids = interleaved.column(0).unwrap();
    let ids = ids.array().as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(ids.values().as_ref(), &[1, 102, 5]);

    // Dropping inputs releases their allocations while kernel outputs remain independently funded.
    drop((b1, b2));
    assert!(budget.used_bytes() > 0);
    drop((selected, combined, interleaved));
    assert_eq!(budget.used_bytes(), 0);
}
