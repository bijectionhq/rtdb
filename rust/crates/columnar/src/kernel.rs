use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BooleanArray, RecordBatch, RunArray, UInt32Array, UnionArray, make_array,
    types::RunEndIndexType,
};
use arrow_buffer::Buffer;
use arrow_data::ArrayData;
use arrow_schema::{DataType, SchemaRef};
use arrow_select::filter::{FilterBuilder, FilterPredicate};
use rtdb_budget::{
    credit::Credit,
    memory::{MemoryBudget, MemoryReservation},
};
use rtdb_value::error::{Anomaly, Result};

use crate::Selection;
use crate::builders::{FundedColumnBuilder, FundedUInt32Builder};
use crate::funded::{
    FundedAllocation, FundedBatch, FundedColumn, builder_overflow, rewrap_array_data,
    visit_data_buffers,
};

/// Maps live non-zero-capacity input buffer allocation bases (`Buffer::data_ptr`) to their
/// owning [`FundedAllocation`] handles so pass-through buffers inherit input ownership without
/// charging twice. Zero-capacity buffers share Arrow's dangling base and are never indexed.
struct InputOwners {
    by_base: BTreeMap<usize, Vec<Arc<FundedAllocation>>>,
}

impl InputOwners {
    fn new() -> Self {
        Self {
            by_base: BTreeMap::new(),
        }
    }

    fn index_column(&mut self, column: &FundedColumn) {
        if column.owners().is_empty() {
            return;
        }
        visit_data_buffers(&column.array().to_data(), &mut |buffer| {
            if buffer.capacity() == 0 {
                return;
            }
            let base = buffer.data_ptr().as_ptr() as usize;
            let entry = self.by_base.entry(base).or_default();
            for owner in column.owners() {
                if !entry.iter().any(|existing| Arc::ptr_eq(existing, owner)) {
                    entry.push(Arc::clone(owner));
                }
            }
        });
    }

    fn index_batch(&mut self, batch: &FundedBatch) {
        for column in batch.columns() {
            self.index_column(column);
        }
    }

    fn get(&self, base: usize) -> Option<&[Arc<FundedAllocation>]> {
        self.by_base.get(&base).map(Vec::as_slice)
    }

    fn contains(&self, base: usize) -> bool {
        self.by_base.contains_key(&base)
    }
}

/// Core B-none kernel boundary for single-array third-party kernels.
///
/// 1. Draws `bound` fallibly from `budget` before invoking `kernel` (the only refusal point).
/// 2. Classifies every output buffer with non-zero capacity by `Buffer::data_ptr()` against `inputs`.
/// 3. Pass-through buffers inherit their input owners without double-charging.
/// 4. Non-matching buffers are frozen under the draw, shrunk to their summed capacity, with one
///    independent `Arc<FundedAllocation>` per distinct backing allocation.
/// 5. If the summed new capacity exceeds `bound`, the raw output is dropped and a fault anomaly is returned.
pub fn run_bounded_array(
    inputs: &[&FundedColumn],
    bound: usize,
    budget: &Arc<MemoryBudget>,
    kernel: impl FnOnce() -> Result<ArrayRef>,
) -> Result<FundedColumn> {
    let mut input_owners = InputOwners::new();
    for col in inputs {
        input_owners.index_column(col);
    }
    let mut draw = budget.reserve(bound)?;
    let raw = kernel()?;
    let (new_allocs, new_total) = collect_new_allocations(&[&raw], &input_owners)?;
    let new_owners = freeze_new_allocations(new_allocs, new_total, &mut draw)?;
    let column = wrap_output_column(&raw, &input_owners, &new_owners)?;
    Ok(column)
}

/// Core B-none kernel boundary for record-batch third-party kernels.
pub fn run_bounded_batch(
    inputs: &[&FundedBatch],
    bound: usize,
    budget: &Arc<MemoryBudget>,
    kernel: impl FnOnce() -> Result<RecordBatch>,
) -> Result<FundedBatch> {
    let mut input_owners = InputOwners::new();
    for batch in inputs {
        input_owners.index_batch(batch);
    }
    let mut draw = budget.reserve(bound)?;
    let raw = kernel()?;
    let col_refs = raw.columns().iter().collect::<Vec<_>>();
    let (new_allocs, new_total) = collect_new_allocations(&col_refs, &input_owners)?;
    let new_owners = freeze_new_allocations(new_allocs, new_total, &mut draw)?;
    let mut columns = Vec::with_capacity(raw.num_columns());
    for array in raw.columns() {
        columns.push(wrap_output_column(array, &input_owners, &new_owners)?);
    }
    FundedBatch::from_columns(raw.schema(), columns, raw.num_rows())
}

fn collect_new_allocations(
    arrays: &[&ArrayRef],
    inputs: &InputOwners,
) -> Result<(BTreeMap<usize, (Buffer, usize)>, usize)> {
    let mut new_allocs: BTreeMap<usize, (Buffer, usize)> = BTreeMap::new();
    for array in arrays {
        visit_data_buffers(&array.to_data(), &mut |buffer| {
            if buffer.capacity() == 0 {
                return;
            }
            let base = buffer.data_ptr().as_ptr() as usize;
            if inputs.contains(base) {
                return;
            }
            let cap = buffer.capacity();
            new_allocs
                .entry(base)
                .and_modify(|(_, existing_cap)| *existing_cap = (*existing_cap).max(cap))
                .or_insert_with(|| (buffer.clone(), cap));
        });
    }
    let total = new_allocs.values().try_fold(0usize, |acc, (_, cap)| {
        acc.checked_add(*cap).ok_or_else(|| {
            Anomaly::fault(
                "rtdb/selection-allocation-bound",
                "Arrow kernel output buffer capacities overflowed usize",
            )
        })
    })?;
    Ok((new_allocs, total))
}

fn freeze_new_allocations(
    new_allocs: BTreeMap<usize, (Buffer, usize)>,
    new_total: usize,
    draw: &mut Arc<MemoryReservation>,
) -> Result<BTreeMap<usize, Arc<FundedAllocation>>> {
    if new_total > draw.bytes() {
        return Err(Anomaly::fault(
            "rtdb/selection-allocation-bound",
            format!(
                "Arrow kernel output ({new_total} bytes) exceeded pre-computed bound ({} bytes)",
                draw.bytes()
            ),
        ));
    }
    let draw_mut = Arc::get_mut(draw).ok_or_else(|| {
        Anomaly::fault(
            "rtdb/shared-allocation-reservation",
            "Kernel draw reservation escaped before completion",
        )
    })?;
    draw_mut.shrink_to(new_total)?;
    let mut new_owners = BTreeMap::new();
    for (base, (backing, cap)) in new_allocs {
        let sub_reservation = draw_mut.split_off(cap)?;
        let owner = FundedAllocation::adopt_group(vec![backing], sub_reservation, None);
        new_owners.insert(base, owner);
    }
    Ok(new_owners)
}

fn wrap_output_column(
    array: &ArrayRef,
    inputs: &InputOwners,
    new_owners: &BTreeMap<usize, Arc<FundedAllocation>>,
) -> Result<FundedColumn> {
    let mut col_owners = Vec::new();
    let wrapped = rewrap_array_data(array.to_data(), &mut |buffer| {
        if buffer.capacity() == 0 {
            return buffer.clone();
        }
        let base = buffer.data_ptr().as_ptr() as usize;
        if let Some(inherited) = inputs.get(base) {
            col_owners.extend(inherited.iter().cloned());
            buffer.clone()
        } else if let Some(owner) = new_owners.get(&base) {
            col_owners.push(Arc::clone(owner));
            FundedAllocation::wrap_slice(owner, buffer)
        } else {
            buffer.clone()
        }
    })?;
    Ok(FundedColumn::from_parts(make_array(wrapped), col_owners))
}

/// Computes a pre-call allocation bound for `arrow_select::take::take` on `array` at `indices`.
/// Transient working memory: REE sort scratch (`2 * indices.len() * size_of::<usize>()`) is included
/// in the bound; dictionary key/value interners are not allocated by `take` (dictionary values pass through).
pub fn take_array_bound(array: &dyn Array, indices: &[u32]) -> Result<usize> {
    let data = array.to_data();
    let overhead = buffer_alignment_overhead(&data)?;
    let mut bound = overhead;
    if matches!(data.data_type(), DataType::RunEndEncoded(..)) {
        let run_bound = arrow_array::downcast_run_array! {
            array => { run_take_bound(array, indices, overhead) }
            _ => unreachable!(),
        }?;
        if let Some(run_bound) = run_bound {
            return mul_bound(sum_bound(bound, run_bound)?, 2);
        }
    }
    let dense_union = array
        .as_any()
        .downcast_ref::<UnionArray>()
        .filter(|union| union.offsets().is_some());
    for &index in indices {
        let row = index as usize;
        if row >= array.len() {
            return Err(Anomaly::incorrect(
                "rtdb/row-index",
                "Take index exceeds column length",
            ));
        }
        let (target, row, union_bytes) = match dense_union {
            Some(union) => (
                union.child(union.type_id(row)).as_ref(),
                union.value_offset(row),
                std::mem::size_of::<i8>() + std::mem::size_of::<i32>(),
            ),
            None => (array, row, 0),
        };
        let slice = target.slice(row, 1).to_data();
        let bytes = slice.get_slice_memory_size().map_err(super::arrow_error)?;
        bound = sum_bound(sum_bound(bound, sum_bound(bytes, union_bytes)?)?, overhead)?;
    }
    // Account for Arrow's 64-byte alignment rounding and `MutableBuffer` growth slack.
    let null_bytes = indices.len().div_ceil(8).saturating_add(64);
    let offset_bytes = indices.len().saturating_add(1).saturating_mul(std::mem::size_of::<i64>()).saturating_add(64);
    mul_bound(sum_bound(sum_bound(bound, null_bytes)?, offset_bytes)?, 2)
}

/// Computes a pre-call allocation bound for `arrow_select::take::take_record_batch`.
pub fn take_batch_bound(batch: &RecordBatch, indices: &[u32]) -> Result<usize> {
    let mut bound = 0usize;
    for col in batch.columns() {
        bound = sum_bound(bound, take_array_bound(col.as_ref(), indices)?)?;
    }
    Ok(bound)
}

/// Bounded wrapper around `arrow_select::take::take`.
pub fn take(
    column: &FundedColumn,
    indices: &UInt32Array,
    budget: &Arc<MemoryBudget>,
) -> Result<FundedColumn> {
    let bound = take_array_bound(column.array().as_ref(), indices.values())?;
    run_bounded_array(&[column], bound, budget, || {
        arrow_select::take::take(column.array().as_ref(), indices, None).map_err(super::arrow_error)
    })
}

/// Takes non-null indices from a borrowed Arrow array at a boundary without funded input columns.
/// Any backing shared with the input is admitted as part of this call's retained output.
pub fn take_from_array(
    array: &dyn Array,
    indices: &UInt32Array,
    budget: &Arc<MemoryBudget>,
) -> Result<FundedColumn> {
    if indices.null_count() != 0 {
        return Err(Anomaly::incorrect("rtdb/row-index", "Borrowed array take requires non-null indices"));
    }
    let bound = sum_bound(take_array_bound(array, indices.values())?, array.get_buffer_memory_size())?;
    run_bounded_array(&[], bound, budget, || {
        arrow_select::take::take(array, indices, None).map_err(super::arrow_error)
    })
}

/// Computes a pre-call allocation bound for `arrow_select::take::take` on `array` with any
/// integer `indices` array (nullable or non-nullable).
pub fn take_any_indices_bound(array: &dyn Array, indices: &dyn Array) -> Result<usize> {
    let data = array.to_data();
    let overhead = buffer_alignment_overhead(&data)?;
    let mut bound = overhead;
    if matches!(data.data_type(), DataType::RunEndEncoded(..)) {
        let ree_scratch = indices
            .len()
            .checked_mul(2 * std::mem::size_of::<usize>())
            .ok_or_else(builder_overflow)?;
        bound = sum_bound(bound, ree_scratch)?;
    }
    let dense_union = array
        .as_any()
        .downcast_ref::<UnionArray>()
        .filter(|union| union.offsets().is_some());
    let mut visit_index = |row_opt: Option<usize>| -> Result<()> {
        let Some(row) = row_opt else {
            bound = sum_bound(bound, overhead)?;
            return Ok(());
        };
        if row >= array.len() {
            return Err(Anomaly::incorrect(
                "rtdb/row-index",
                "Take index exceeds column length",
            ));
        }
        let (target, row, union_bytes) = match dense_union {
            Some(union) => (
                union.child(union.type_id(row)).as_ref(),
                union.value_offset(row),
                std::mem::size_of::<i8>() + std::mem::size_of::<i32>(),
            ),
            None => (array, row, 0),
        };
        let slice = target.slice(row, 1).to_data();
        let bytes = slice.get_slice_memory_size().map_err(super::arrow_error)?;
        bound = sum_bound(sum_bound(bound, sum_bound(bytes, union_bytes)?)?, overhead)?;
        Ok(())
    };
    arrow_array::downcast_integer_array!(
        indices => {
            for opt in indices.iter() {
                let idx = match opt {
                    Some(v) => Some(usize::try_from(v).map_err(|_| {
                        Anomaly::incorrect("rtdb/row-index", "Take index must be non-negative")
                    })?),
                    None => None,
                };
                visit_index(idx)?;
            }
        }
        other => {
            return Err(Anomaly::incorrect(
                "rtdb/row-index",
                format!("Unsupported take index type {other}"),
            ));
        }
    );
    let null_bytes = indices.len().div_ceil(8).saturating_add(64);
    let offset_bytes = indices
        .len()
        .saturating_add(1)
        .saturating_mul(std::mem::size_of::<i64>())
        .saturating_add(64);
    mul_bound(sum_bound(sum_bound(bound, null_bytes)?, offset_bytes)?, 2)
}

/// Takes rows from a borrowed Arrow array using any integer index array (nullable or non-nullable).
/// Any backing shared with the input is admitted as part of this call's retained output.
pub fn take_from_any_indices(
    array: &dyn Array,
    indices: &dyn Array,
    budget: &Arc<MemoryBudget>,
) -> Result<FundedColumn> {
    let bound = sum_bound(take_any_indices_bound(array, indices)?, array.get_buffer_memory_size())?;
    run_bounded_array(&[], bound, budget, || {
        arrow_select::take::take(array, indices, None).map_err(super::arrow_error)
    })
}

/// Bounded wrapper around `arrow_select::take::take_record_batch`.
pub fn take_batch(
    batch: &FundedBatch,
    indices: &UInt32Array,
    budget: &Arc<MemoryBudget>,
) -> Result<FundedBatch> {
    if batch.num_columns() == 0 {
        for &index in indices.values() {
            if (index as usize) >= batch.num_rows() {
                return Err(Anomaly::incorrect(
                    "rtdb/row-index",
                    "Selection index exceeds batch length",
                ));
            }
        }
        return FundedBatch::zero_columns(Arc::clone(batch.schema()), indices.len());
    }
    let bound = take_batch_bound(batch.as_record_batch(), indices.values())?;
    run_bounded_batch(&[batch], bound, budget, || {
        arrow_select::take::take_record_batch(batch.as_record_batch(), indices)
            .map_err(super::arrow_error)
    })
}

/// Selects rows from a [`FundedBatch`], keeping `All` and `Range` zero-copy and routing `Indices`
/// through [`take_batch`].
pub fn select_batch(
    batch: &FundedBatch,
    selection: &Selection,
    budget: &Arc<MemoryBudget>,
) -> Result<FundedBatch> {
    selection.validate(batch.num_rows())?;
    match selection {
        Selection::All => Ok(batch.clone()),
        Selection::Range { offset, length } => batch.slice(*offset, *length),
        Selection::Indices(indices) => {
            if batch.num_columns() == 0 {
                return FundedBatch::zero_columns(Arc::clone(batch.schema()), indices.len());
            }
            let credit = Credit::with_chunk(budget, 0);
            let mut idx_builder = FundedUInt32Builder::with_capacity(&credit, indices.len())?;
            idx_builder.append_slice(indices)?;
            let idx_col = idx_builder.finish()?;
            let idx_array = idx_col
                .array()
                .as_any()
                .downcast_ref::<UInt32Array>()
                .expect("FundedUInt32Builder produces UInt32Array");
            take_batch(batch, idx_array, budget)
        }
    }
}

/// Computes a pre-call allocation bound for `arrow_select::concat::concat`.
/// Transient working memory: for dictionary-encoded inputs, Arrow's dictionary-merge interner table
/// is accepted as transient (not retained in the output arrays); all retained output buffers including
/// concatenated values, offsets, bitmaps and 64-byte alignment padding are covered by the bound.
pub fn concat_arrays_bound(arrays: &[&dyn Array]) -> Result<usize> {
    if arrays.is_empty() {
        return Ok(0);
    }
    let mut total_rows = 0usize;
    let mut bound = 0usize;
    for array in arrays {
        total_rows = sum_bound(total_rows, array.len())?;
        let data = array.to_data();
        let slice_bytes = data.get_slice_memory_size().map_err(super::arrow_error)?;
        let buf_bytes = array.get_buffer_memory_size();
        let overhead = buffer_alignment_overhead(&data)?;
        bound = sum_bound(bound, sum_bound(slice_bytes.max(buf_bytes), overhead)?)?;
    }
    let bitmap_slack = sum_bound(total_rows.div_ceil(8), 64)?;
    let offset_slack = sum_bound(
        sum_bound(total_rows, 1)?.checked_mul(std::mem::size_of::<i64>()).ok_or_else(builder_overflow)?,
        64,
    )?;
    mul_bound(sum_bound(sum_bound(bound, bitmap_slack)?, offset_slack)?, 2)
}

/// Computes a pre-call allocation bound for `arrow_select::concat::concat_batches`.
pub fn concat_batches_bound(batches: &[&FundedBatch]) -> Result<usize> {
    let Some(first) = batches.first() else {
        return Ok(0);
    };
    let mut bound = 0usize;
    for col_idx in 0..first.num_columns() {
        let cols = batches
            .iter()
            .map(|batch| batch.column(col_idx).map(|c| c.array().as_ref()))
            .collect::<Result<Vec<_>>>()?;
        bound = sum_bound(bound, concat_arrays_bound(&cols)?)?;
    }
    Ok(bound)
}

/// Concatenates Arrow arrays at a boundary without funded input columns.
/// The bound includes backing shared with the input.
pub fn concat_from_arrays(arrays: &[&dyn Array], budget: &Arc<MemoryBudget>) -> Result<FundedColumn> {
    let bound = concat_arrays_bound(arrays)?;
    run_bounded_array(&[], bound, budget, || {
        arrow_select::concat::concat(arrays).map_err(super::arrow_error)
    })
}

/// Concatenates existing Arrow batches, accounting for every buffer that crosses the boundary.
pub fn concat_from_batches(
    schema: &SchemaRef,
    batches: &[&RecordBatch],
    budget: &Arc<MemoryBudget>,
) -> Result<FundedBatch> {
    let bound = schema.fields().iter().enumerate().try_fold(0, |bound, (index, _)| {
        let arrays = batches.iter().map(|batch| {
            batch.columns().get(index).map(|array| array.as_ref()).ok_or_else(|| {
                Anomaly::incorrect("rtdb/invalid-arrow", "Input batch lacks a concatenated column")
            })
        }).collect::<Result<Vec<_>>>()?;
        sum_bound(bound, concat_arrays_bound(&arrays)?)
    })?;
    run_bounded_batch(&[], bound, budget, || {
        arrow_select::concat::concat_batches(schema, batches.iter().copied()).map_err(super::arrow_error)
    })
}

/// Bounded wrapper around `arrow_select::concat::concat`.
/// Single-input `concat` returns a zero-copy slice whose pass-through buffers inherit input owners.
pub fn concat(columns: &[&FundedColumn], budget: &Arc<MemoryBudget>) -> Result<FundedColumn> {
    if columns.is_empty() {
        return Err(Anomaly::incorrect(
            "rtdb/invalid-arrow",
            "Concat requires at least one input column",
        ));
    }
    let refs = columns.iter().map(|c| c.array().as_ref()).collect::<Vec<_>>();
    let bound = concat_arrays_bound(&refs)?;
    run_bounded_array(columns, bound, budget, || {
        arrow_select::concat::concat(&refs).map_err(super::arrow_error)
    })
}

/// Bounded wrapper around `arrow_select::concat::concat_batches`.
pub fn concat_batches(
    schema: &SchemaRef,
    batches: &[&FundedBatch],
    budget: &Arc<MemoryBudget>,
) -> Result<FundedBatch> {
    if batches.is_empty() {
        return Ok(FundedBatch::empty(Arc::clone(schema)));
    }
    if schema.fields().is_empty() {
        let total_rows = batches.iter().try_fold(0usize, |acc, b| sum_bound(acc, b.num_rows()))?;
        return FundedBatch::zero_columns(Arc::clone(schema), total_rows);
    }
    let bound = concat_batches_bound(batches)?;
    run_bounded_batch(batches, bound, budget, || {
        arrow_select::concat::concat_batches(
            schema,
            batches.iter().map(|b| b.as_record_batch()),
        )
        .map_err(super::arrow_error)
    })
}

/// Computes a pre-call allocation bound for `arrow_select::interleave::interleave`.
/// Transient working memory: dictionary-merge interning (if dictionary inputs) is accepted as transient;
/// every output buffer, offset table, null bitmap and alignment padding is covered by the bound.
pub fn interleave_arrays_bound(arrays: &[&dyn Array], indices: &[(usize, usize)]) -> Result<usize> {
    let Some(first) = arrays.first() else {
        return Err(Anomaly::incorrect(
            "rtdb/interleave",
            "Interleave requires at least one input column",
        ));
    };
    let overhead = buffer_alignment_overhead(&first.to_data())?;
    let mut bound = overhead;
    for &(source, row) in indices {
        let array = arrays.get(source).ok_or_else(|| {
            Anomaly::incorrect("rtdb/interleave", "Interleave source index out of range")
        })?;
        if row >= array.len() {
            return Err(Anomaly::incorrect(
                "rtdb/interleave",
                "Interleave row index out of range",
            ));
        }
        let slice = array.slice(row, 1).to_data();
        let bytes = slice.get_slice_memory_size().map_err(super::arrow_error)?;
        bound = sum_bound(sum_bound(bound, bytes)?, overhead)?;
    }
    let null_bytes = sum_bound(indices.len().div_ceil(8), 64)?;
    let offset_bytes = sum_bound(
        sum_bound(indices.len(), 1)?.checked_mul(std::mem::size_of::<i64>()).ok_or_else(builder_overflow)?,
        64,
    )?;
    mul_bound(sum_bound(sum_bound(bound, null_bytes)?, offset_bytes)?, 2)
}

/// Computes a pre-call allocation bound for `arrow_select::interleave::interleave_record_batch`.
pub fn interleave_batches_bound(
    batches: &[&FundedBatch],
    indices: &[(usize, usize)],
) -> Result<usize> {
    let first = batches.first().ok_or_else(|| {
        Anomaly::incorrect("rtdb/interleave", "Row selection has no input batch")
    })?;
    let schema = first.schema();
    for batch in batches.iter().skip(1) {
        if batch.schema() != schema {
            return Err(Anomaly::incorrect(
                "rtdb/interleave",
                "Input batch schemas differ",
            ));
        }
    }
    let mut bound = 0usize;
    for col_idx in 0..first.num_columns() {
        let cols = batches
            .iter()
            .map(|b| b.column(col_idx).map(|c| c.array().as_ref()))
            .collect::<Result<Vec<_>>>()?;
        bound = sum_bound(bound, interleave_arrays_bound(&cols, indices)?)?;
    }
    Ok(bound)
}

/// Interleaves existing Arrow arrays, admitting the backing retained by the result.
pub fn interleave_from_arrays(
    arrays: &[&dyn Array],
    indices: &[(usize, usize)],
    budget: &Arc<MemoryBudget>,
) -> Result<FundedColumn> {
    let bound = arrays.iter().try_fold(interleave_arrays_bound(arrays, indices)?, |bytes, array| {
        sum_bound(bytes, array.get_buffer_memory_size())
    })?;
    run_bounded_array(&[], bound, budget, || {
        arrow_select::interleave::interleave(arrays, indices).map_err(super::arrow_error)
    })
}

/// Bounded wrapper around `arrow_select::interleave::interleave`.
pub fn interleave(
    columns: &[&FundedColumn],
    indices: &[(usize, usize)],
    budget: &Arc<MemoryBudget>,
) -> Result<FundedColumn> {
    let refs = columns.iter().map(|c| c.array().as_ref()).collect::<Vec<_>>();
    let bound = interleave_arrays_bound(&refs, indices)?;
    run_bounded_array(columns, bound, budget, || {
        arrow_select::interleave::interleave(&refs, indices).map_err(super::arrow_error)
    })
}

/// Bounded wrapper around `arrow_select::interleave::interleave_record_batch`.
pub fn interleave_batches(
    batches: &[&FundedBatch],
    indices: &[(usize, usize)],
    budget: &Arc<MemoryBudget>,
) -> Result<FundedBatch> {
    let first = batches.first().ok_or_else(|| {
        Anomaly::incorrect("rtdb/interleave", "Row selection has no input batch")
    })?;
    if first.num_columns() == 0 {
        for &(batch_idx, row) in indices {
            if batches.get(batch_idx).is_none_or(|b| row >= b.num_rows()) {
                return Err(Anomaly::incorrect(
                    "rtdb/interleave",
                    "Interleave row index out of range",
                ));
            }
        }
        return FundedBatch::zero_columns(Arc::clone(first.schema()), indices.len());
    }
    let bound = interleave_batches_bound(batches, indices)?;
    let raw_batches = batches.iter().map(|b| b.as_record_batch()).collect::<Vec<_>>();
    run_bounded_batch(batches, bound, budget, || {
        arrow_select::interleave::interleave_record_batch(&raw_batches, indices)
            .map_err(super::arrow_error)
    })
}

/// Computes a pre-call allocation bound for `arrow_select::filter::prep_null_mask_filter`.
/// Allocates at most one boolean bitmap covering `mask.len()` bits plus 64-byte Arrow alignment.
pub fn prep_null_mask_filter_bound(mask: &BooleanArray) -> Result<usize> {
    mul_bound(sum_bound(mask.len().div_ceil(8), 64)?, 2)
}

/// Bounded wrapper around `arrow_select::filter::prep_null_mask_filter`.
pub fn prep_null_mask_filter(
    mask: &FundedColumn,
    budget: &Arc<MemoryBudget>,
) -> Result<FundedColumn> {
    let bools = mask
        .array()
        .as_any()
        .downcast_ref::<BooleanArray>()
        .ok_or_else(|| {
            Anomaly::incorrect("rtdb/invalid-arrow", "Null mask filter requires a BooleanArray")
        })?;
    let bound = prep_null_mask_filter_bound(bools)?;
    run_bounded_array(&[mask], bound, budget, || {
        Ok(Arc::new(arrow_select::filter::prep_null_mask_filter(bools)) as ArrayRef)
    })
}

/// Bounded wrapper around `arrow_select::filter::prep_null_mask_filter` for a borrowed mask.
pub fn prep_null_mask_filter_from_array(
    mask: &BooleanArray,
    budget: &Arc<MemoryBudget>,
) -> Result<FundedColumn> {
    let bound = sum_bound(prep_null_mask_filter_bound(mask)?, mask.get_buffer_memory_size())?;
    run_bounded_array(&[], bound, budget, || {
        Ok(Arc::new(arrow_select::filter::prep_null_mask_filter(mask)) as ArrayRef)
    })
}

/// Computes a pre-call allocation bound for `arrow_select::filter::filter` / `FilterPredicate::filter`.
/// A filter retains at most a subset of the input rows; all-true filters pass through input buffers
/// with zero new bytes. Transient working memory: none beyond the bounded predicate table.
pub fn filter_array_bound(array: &dyn Array) -> Result<usize> {
    let data = array.to_data();
    let slice_bytes = data.get_slice_memory_size().map_err(super::arrow_error)?;
    let buf_bytes = array.get_buffer_memory_size();
    let overhead = buffer_alignment_overhead(&data)?;
    let bitmap_slack = sum_bound(array.len().div_ceil(8), 64)?;
    let offset_slack = sum_bound(
        sum_bound(array.len(), 1)?.checked_mul(std::mem::size_of::<i64>()).ok_or_else(builder_overflow)?,
        64,
    )?;
    mul_bound(
        sum_bound(sum_bound(slice_bytes.max(buf_bytes), overhead)?, sum_bound(bitmap_slack, offset_slack)?)?,
        2,
    )
}

/// Computes a pre-call allocation bound for `arrow_select::filter::filter_record_batch`.
pub fn filter_batch_bound(batch: &RecordBatch) -> Result<usize> {
    let mut bound = 0usize;
    for col in batch.columns() {
        bound = sum_bound(bound, filter_array_bound(col.as_ref())?)?;
    }
    Ok(bound)
}

/// Bounded wrapper around `arrow_select::filter::FilterBuilder` / `FilterPredicate`.
/// Charges the predicate's precomputed index/slice table upfront when `optimize` is enabled.
pub struct FundedFilterPredicate {
    predicate: FilterPredicate,
    _reservation: Arc<MemoryReservation>,
}

impl FundedFilterPredicate {
    /// Builds a [`FundedFilterPredicate`] from `mask`, charging its working index table when `optimize` is true.
    pub fn new(mask: &BooleanArray, optimize: bool, budget: &Arc<MemoryBudget>) -> Result<Self> {
        let table_bound = if optimize {
            mask.len()
                .checked_mul(std::mem::size_of::<(usize, usize)>())
                .ok_or_else(builder_overflow)?
        } else {
            0
        };
        let reservation = budget.reserve(table_bound)?;
        let builder = FilterBuilder::new(mask);
        let predicate = if optimize {
            builder.optimize().build()
        } else {
            builder.build()
        };
        Ok(Self {
            predicate,
            _reservation: reservation,
        })
    }

    pub fn count(&self) -> usize {
        self.predicate.count()
    }

    /// Bounded wrapper around `FilterPredicate::filter`.
    pub fn filter(
        &self,
        column: &FundedColumn,
        budget: &Arc<MemoryBudget>,
    ) -> Result<FundedColumn> {
        let bound = filter_array_bound(column.array().as_ref())?;
        run_bounded_array(&[column], bound, budget, || {
            self.predicate
                .filter(column.array().as_ref())
                .map_err(super::arrow_error)
        })
    }

    /// Bounded wrapper around `FilterPredicate::filter` for a borrowed Arrow array.
    pub fn filter_from_array(
        &self,
        array: &dyn Array,
        budget: &Arc<MemoryBudget>,
    ) -> Result<FundedColumn> {
        let bound = sum_bound(filter_array_bound(array)?, array.get_buffer_memory_size())?;
        run_bounded_array(&[], bound, budget, || {
            self.predicate.filter(array).map_err(super::arrow_error)
        })
    }

    pub(crate) fn filter_pre_reserved(&self, array: &dyn Array) -> Result<ArrayRef> {
        self.predicate.filter(array).map_err(super::arrow_error)
    }

    /// Bounded wrapper around `FilterPredicate::filter_record_batch`.
    pub fn filter_batch(
        &self,
        batch: &FundedBatch,
        budget: &Arc<MemoryBudget>,
    ) -> Result<FundedBatch> {
        if batch.num_columns() == 0 {
            return FundedBatch::zero_columns(Arc::clone(batch.schema()), self.predicate.count());
        }
        let bound = filter_batch_bound(batch.as_record_batch())?;
        run_bounded_batch(&[batch], bound, budget, || {
            self.predicate
                .filter_record_batch(batch.as_record_batch())
                .map_err(super::arrow_error)
        })
    }
}

/// Bounded wrapper around `arrow_select::filter::filter`.
pub fn filter(
    column: &FundedColumn,
    mask: &BooleanArray,
    budget: &Arc<MemoryBudget>,
) -> Result<FundedColumn> {
    let bound = filter_array_bound(column.array().as_ref())?;
    run_bounded_array(&[column], bound, budget, || {
        arrow_select::filter::filter(column.array().as_ref(), mask).map_err(super::arrow_error)
    })
}

/// Filters a borrowed Arrow array at a boundary without funded input columns.
/// Any backing shared with the input is admitted as part of this call's retained output.
pub fn filter_from_array(
    array: &dyn Array,
    mask: &BooleanArray,
    budget: &Arc<MemoryBudget>,
) -> Result<FundedColumn> {
    let bound = sum_bound(filter_array_bound(array)?, array.get_buffer_memory_size())?;
    run_bounded_array(&[], bound, budget, || {
        arrow_select::filter::filter(array, mask).map_err(super::arrow_error)
    })
}

/// Bounded wrapper around `arrow_select::filter::filter_record_batch`.
pub fn filter_batch(
    batch: &FundedBatch,
    mask: &BooleanArray,
    budget: &Arc<MemoryBudget>,
) -> Result<FundedBatch> {
    if batch.num_columns() == 0 {
        let kept = mask.iter().filter(|v| *v == Some(true)).count();
        return FundedBatch::zero_columns(Arc::clone(batch.schema()), kept);
    }
    let bound = filter_batch_bound(batch.as_record_batch())?;
    run_bounded_batch(&[batch], bound, budget, || {
        arrow_select::filter::filter_record_batch(batch.as_record_batch(), mask)
            .map_err(super::arrow_error)
    })
}

/// Routes a `arrow_data::transform::MutableArrayData` copy through the bounded kernel boundary
/// with an explicit pre-computed `bound`.
pub fn mutable_array_data_copy(
    sources: &[&FundedColumn],
    bound: usize,
    budget: &Arc<MemoryBudget>,
    build: impl FnOnce(&[ArrayData]) -> Result<ArrayData>,
) -> Result<FundedColumn> {
    let data = sources.iter().map(|col| col.array().to_data()).collect::<Vec<_>>();
    run_bounded_array(sources, bound, budget, || build(&data).map(make_array))
}

/// Routes a borrowed `arrow_data::transform::MutableArrayData` copy through the bounded kernel
/// boundary with an explicit pre-computed `bound`.
pub fn mutable_array_data_copy_from_arrays(
    sources: &[&dyn Array],
    bound: usize,
    budget: &Arc<MemoryBudget>,
    build: impl FnOnce(&[ArrayData]) -> Result<ArrayData>,
) -> Result<FundedColumn> {
    let shared = sources.iter().try_fold(0usize, |acc, array| {
        sum_bound(acc, array.get_buffer_memory_size())
    })?;
    let total_bound = sum_bound(bound, shared)?;
    let data = sources.iter().map(|array| array.to_data()).collect::<Vec<_>>();
    run_bounded_array(&[], total_bound, budget, || build(&data).map(make_array))
}

fn run_take_bound<R: RunEndIndexType>(
    array: &RunArray<R>,
    indices: &[u32],
    overhead: usize,
) -> Result<Option<usize>> {
    crate::interleave::run_selection_end::<R>(indices.len())?;
    let values = array.values();
    let data_type = values.data_type();
    if !data_type.is_primitive()
        && !matches!(
            data_type,
            DataType::Boolean
                | DataType::FixedSizeBinary(_)
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Binary
                | DataType::LargeBinary
        )
    {
        return Ok(None);
    }
    let mut bound = indices
        .len()
        .checked_mul(2 * std::mem::size_of::<usize>())
        .ok_or_else(builder_overflow)?;
    let run_overhead = sum_bound(overhead, std::mem::size_of::<R::Native>() + std::mem::size_of::<u32>())?;
    let mut previous = None;
    for &index in indices {
        if (index as usize) >= array.len() {
            return Err(Anomaly::incorrect(
                "rtdb/row-index",
                "Take index exceeds run-end array length",
            ));
        }
        let physical = array.get_physical_index(index as usize);
        if previous != Some(physical) {
            let bytes = values
                .slice(physical, 1)
                .to_data()
                .get_slice_memory_size()
                .map_err(super::arrow_error)?;
            bound = sum_bound(bound, sum_bound(bytes, run_overhead)?)?;
            previous = Some(physical);
        }
    }
    Ok(Some(bound))
}

fn buffer_alignment_overhead(data: &ArrayData) -> Result<usize> {
    // Each Arrow buffer rounds capacity up to a 64-byte boundary; include 256 bytes per node for
    // data/offset/validity alignment padding.
    let mut size = 256usize;
    for child in data.child_data() {
        size = sum_bound(size, buffer_alignment_overhead(child)?)?;
    }
    Ok(size)
}

fn sum_bound(left: usize, right: usize) -> Result<usize> {
    left.checked_add(right).ok_or_else(builder_overflow)
}

fn mul_bound(left: usize, right: usize) -> Result<usize> {
    left.checked_mul(right).ok_or_else(builder_overflow)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::Int32Array;

    #[test]
    fn borrowed_kernel_retains_and_releases_a_single_input_concat() {
        let input = Int32Array::from(vec![1, 2, 3]);
        let budget = MemoryBudget::new(1 << 20);
        let output = concat_from_arrays(&[&input], &budget).unwrap();
        let retained = budget.used_bytes();
        assert_eq!(retained, input.get_buffer_memory_size());
        let array = Arc::clone(output.array());
        drop((input, output));
        assert_eq!(budget.used_bytes(), retained);
        assert_eq!(array.as_any().downcast_ref::<Int32Array>().unwrap().values().as_ref(), &[1, 2, 3]);
        drop(array);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn borrowed_kernel_refuses_before_creating_a_take_result() {
        let input = Int32Array::from(vec![1, 2, 3]);
        let rows = UInt32Array::from(vec![2, 0]);
        let budget = MemoryBudget::new(0);
        let error = take_from_array(&input, &rows, &budget).unwrap_err();
        assert_eq!(error.kind, rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted));
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn borrowed_nullable_take_and_filter_charge_and_release_on_drop() {
        let input = Int32Array::from(vec![10, 20, 30]);
        let indices = Int32Array::from(vec![Some(2), None, Some(0)]);
        let budget = MemoryBudget::new(1 << 20);
        let taken = take_from_any_indices(&input, &indices, &budget).unwrap();
        let taken_arr = taken.array().as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(taken_arr.len(), 3);
        assert_eq!(taken_arr.value(0), 30);
        assert!(taken_arr.is_null(1));
        assert_eq!(taken_arr.value(2), 10);
        assert_eq!(budget.used_bytes(), taken.retained_bytes());
        drop(taken);
        assert_eq!(budget.used_bytes(), 0);

        let mask = BooleanArray::from(vec![true, false, true]);
        let filtered = filter_from_array(&input, &mask, &budget).unwrap();
        let filtered_arr = filtered.array().as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(filtered_arr.values().as_ref(), &[10, 30]);
        assert_eq!(budget.used_bytes(), filtered.retained_bytes());
        drop(filtered);
        assert_eq!(budget.used_bytes(), 0);

        let nullable_mask = BooleanArray::from(vec![Some(true), None, Some(false)]);
        let prepared = prep_null_mask_filter_from_array(&nullable_mask, &budget).unwrap();
        let prepared_bools = prepared.array().as_any().downcast_ref::<BooleanArray>().unwrap();
        assert_eq!(prepared_bools.null_count(), 0);
        assert_eq!(prepared_bools.iter().collect::<Vec<_>>(), vec![Some(true), Some(false), Some(false)]);
        let pred = FundedFilterPredicate::new(prepared_bools, false, &budget).unwrap();
        let pred_filtered = pred.filter_from_array(&input, &budget).unwrap();
        assert_eq!(pred_filtered.array().as_any().downcast_ref::<Int32Array>().unwrap().values().as_ref(), &[10]);
        drop((pred_filtered, pred, prepared));
        assert_eq!(budget.used_bytes(), 0);
    }
}
