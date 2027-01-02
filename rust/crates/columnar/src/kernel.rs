use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BooleanArray, RecordBatch, RunArray, UInt32Array, UnionArray, make_array,
    types::RunEndIndexType,
};
use arrow_buffer::Buffer;
use arrow_data::ArrayData;
use arrow_schema::{DataType, SchemaRef};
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

#[allow(clippy::indexing_slicing, reason = "The index is bounded by the loop guard.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod kernel_step;

/// Only bases in the result can inherit funding. A page may draw on thousands
/// of input batches while producing just a handful of distinct buffers.
struct OutputBuffer {
    base: usize,
    backing: Buffer,
    capacity: usize,
    inherited: Vec<Arc<FundedAllocation>>,
}

enum OutputOwner {
    Inherited(Vec<Arc<FundedAllocation>>),
    Adopted(Arc<FundedAllocation>),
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
    let mut draw = budget.reserve(bound)?;
    let raw = kernel()?;
    let owners = fund_outputs(output_buffers([&raw]), inputs.iter().copied(), &mut draw)?;
    wrap_output_column(&raw, &owners)
}

/// Core B-none kernel boundary for record-batch third-party kernels.
pub fn run_bounded_batch(
    inputs: &[&FundedBatch],
    bound: usize,
    budget: &Arc<MemoryBudget>,
    kernel: impl FnOnce() -> Result<RecordBatch>,
) -> Result<FundedBatch> {
    let mut draw = budget.reserve(bound)?;
    let raw = kernel()?;
    let sources = inputs.iter().flat_map(|batch| batch.columns());
    let owners = fund_outputs(output_buffers(raw.columns()), sources, &mut draw)?;
    let mut columns = Vec::with_capacity(raw.num_columns());
    for array in raw.columns() {
        columns.push(wrap_output_column(array, &owners)?);
    }
    FundedBatch::from_columns(raw.schema(), columns, raw.num_rows())
}

fn output_buffers<'a>(arrays: impl IntoIterator<Item = &'a ArrayRef>) -> Vec<OutputBuffer> {
    let mut buffers = Vec::new();
    for array in arrays {
        visit_data_buffers(&array.to_data(), &mut |buffer| {
            // Empty buffers may all have the same dangling address.
            if buffer.capacity() == 0 { return; }
            buffers.push(OutputBuffer {
                base: buffer.data_ptr().as_ptr() as usize,
                backing: buffer.clone(),
                capacity: buffer.capacity(),
                inherited: Vec::new(),
            });
        });
    }
    buffers.sort_unstable_by_key(|buffer| buffer.base);
    buffers.dedup_by(|other, kept| {
        if other.base != kept.base { return false; }
        kept.capacity = kernel_step::backing_bound(kept.capacity, other.capacity);
        true
    });
    buffers
}

fn inherit_column(buffers: &mut [OutputBuffer], column: &FundedColumn) {
    if column.owners().is_empty() { return; }
    visit_data_buffers(&column.array().to_data(), &mut |buffer| {
        if buffer.capacity() == 0 { return; }
        let base = buffer.data_ptr().as_ptr() as usize;
        let Ok(idx) = buffers.binary_search_by_key(&base, |output| output.base) else { return };
        let Some(output) = buffers.get_mut(idx) else { return };
        for owner in column.owners() {
            crate::funded::retain_distinct_owner(&mut output.inherited, owner);
        }
    });
}

fn fund_outputs<'a>(
    mut buffers: Vec<OutputBuffer>,
    inputs: impl IntoIterator<Item = &'a FundedColumn>,
    draw: &mut Arc<MemoryReservation>,
) -> Result<Vec<(usize, OutputOwner)>> {
    if !buffers.is_empty() {
        for column in inputs { inherit_column(&mut buffers, column); }
    }
    let new_total = buffers.iter().try_fold(0usize, |total, buffer| {
        if !kernel_step::charge_buffer(buffer.capacity, !buffer.inherited.is_empty()) { return Ok(total); }
        total.checked_add(buffer.capacity).ok_or_else(|| {
            Anomaly::from_code(crate::errors::SELECTION_ALLOCATION_BOUND, "Arrow kernel output buffer capacities overflowed usize")
        })
    })?;
    if !kernel_step::within_reservation(new_total, draw.bytes()) {
        return Err(Anomaly::from_code(crate::errors::SELECTION_ALLOCATION_BOUND, format!(
            "Arrow kernel output ({new_total} bytes) exceeded pre-computed bound ({} bytes)",
            draw.bytes()
        )));
    }
    let draw_mut = Arc::get_mut(draw).ok_or_else(|| {
        Anomaly::from_code(crate::errors::SHARED_ALLOCATION_RESERVATION, "Kernel draw reservation escaped before completion")
    })?;
    draw_mut.settle_to(new_total)?;
    let mut owners = Vec::with_capacity(buffers.len());
    for buffer in buffers {
        let owner = if buffer.inherited.is_empty() {
            let charge = draw_mut.split_off(buffer.capacity)?;
            OutputOwner::Adopted(FundedAllocation::adopt_single(buffer.backing, charge, None))
        } else {
            OutputOwner::Inherited(buffer.inherited)
        };
        owners.push((buffer.base, owner));
    }
    Ok(owners)
}

fn wrap_output_column(array: &ArrayRef, owners: &[(usize, OutputOwner)]) -> Result<FundedColumn> {
    let mut col_owners = Vec::new();
    let wrapped = rewrap_array_data(array.to_data(), &mut |buffer| {
        let base = buffer.data_ptr().as_ptr() as usize;
        let idx = owners.binary_search_by_key(&base, |(key, _)| *key).ok()?;
        match &owners.get(idx)?.1 {
            OutputOwner::Inherited(inherited) => {
                col_owners.extend(inherited.iter().cloned());
                None
            }
            OutputOwner::Adopted(owner) => {
                col_owners.push(Arc::clone(owner));
                Some(owner)
            }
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
    if let Some(run_bound) = encoded_take_bound(array, indices, overhead)? {
        return mul_bound(sum_bound(bound, run_bound)?, 2);
    }
    let dense_union = dense_union_view(array);
    for &index in indices {
        let row = index as usize;
        bound = add_take_row(array, dense_union, row, bound, overhead)?;
    }
    padded_take_bound(bound, indices.len())
}

fn encoded_take_bound(array: &dyn Array, indices: &[u32], overhead: usize) -> Result<Option<usize>> {
    if !matches!(array.data_type(), DataType::RunEndEncoded(..)) { return Ok(None); }
    arrow_array::downcast_run_array! {
        array => { run_take_bound(array, indices, overhead) }
        _ => Err(Anomaly::from_code(crate::errors::RUN_END_TYPE, "Invalid run-end value type")),
    }
}


fn dense_union_view(array: &dyn Array) -> Option<&UnionArray> {
    array.as_any().downcast_ref::<UnionArray>().filter(|union| union.offsets().is_some())
}

fn padded_take_bound(bound: usize, rows: usize) -> Result<usize> {
    // Account for Arrow's 64-byte alignment rounding and `MutableBuffer` growth slack.
    let null_bytes = kernel_step::bitmap_bytes(rows).saturating_add(64);
    let offset_bytes = kernel_step::take_offsets(rows);
    mul_bound(sum_bound(sum_bound(bound, null_bytes)?, offset_bytes)?, 2)
}

/// Arrow's one-row buffer size, without constructing a slice for a scalar. A null still
/// occupies its physical slot (including any bytes between its offsets). Arrow drops
/// the validity bitmap from a one-row slice precisely when that row is valid.
fn selected_row_bytes(array: &dyn Array, row: usize) -> Result<usize> {
    use arrow_array::types::{BinaryType, LargeBinaryType, LargeUtf8Type, Utf8Type};

    let bytes = match array.data_type() {
        DataType::Null => return Ok(0),
        DataType::Boolean => 1,
        DataType::FixedSizeBinary(width) => usize::try_from(*width).map_err(|_| builder_overflow())?,
        DataType::Utf8 => sum_bound(2 * size_of::<i32>(), crate::parts::bytes::<Utf8Type>(array, row)?.len())?,
        DataType::Binary => sum_bound(2 * size_of::<i32>(), crate::parts::bytes::<BinaryType>(array, row)?.len())?,
        DataType::LargeUtf8 => sum_bound(2 * size_of::<i64>(), crate::parts::long_bytes::<LargeUtf8Type>(array, row)?.len())?,
        DataType::LargeBinary => sum_bound(2 * size_of::<i64>(), crate::parts::long_bytes::<LargeBinaryType>(array, row)?.len())?,
        DataType::Union(_, arrow_schema::UnionMode::Dense) => {
            let union = crate::parts::cast::<UnionArray>(array)?;
            let (id, child_row) = crate::parts::union_row(union, row)?;
            let child_bytes = selected_row_bytes(union.child(id).as_ref(), child_row)?;
            return sum_bound(size_of::<i8>() + size_of::<i32>(), child_bytes);
        }
        DataType::Struct(_) => {
            let structs = crate::parts::cast::<arrow_array::StructArray>(array)?;
            let mut total = usize::from(structs.is_null(row));
            for child in structs.columns() {
                total = sum_bound(total, selected_row_bytes(child.as_ref(), row)?)?;
            }
            return Ok(total);
        }
        ty => match ty.primitive_width() {
            Some(width) => width,
            None => return array.slice(row, 1).to_data().get_slice_memory_size().map_err(super::arrow_error),
        },
    };
    sum_bound(bytes, usize::from(array.is_null(row)))
}

fn add_take_row(
    array: &dyn Array, dense_union: Option<&UnionArray>, row: usize, bound: usize, overhead: usize,
) -> Result<usize> {
    if !kernel_step::row_held(row, array.len()) {
        return Err(Anomaly::from_code(crate::errors::ROW_INDEX, "Take index exceeds column length"));
    }
    let (target, row, union_bytes) = match dense_union {
        Some(union) => {
            let (id, row) = crate::parts::union_row(union, row)?;
            (union.child(id).as_ref(), row, std::mem::size_of::<i8>() + std::mem::size_of::<i32>())
        }
        None => (array, row, 0),
    };
    let bytes = selected_row_bytes(target, row)?;
    sum_bound(sum_bound(bound, sum_bound(bytes, union_bytes)?)?, overhead)
}

/// Computes a pre-call allocation bound for `arrow_select::take::take_record_batch`.
fn take_batch_bound(batch: &RecordBatch, indices: &[u32]) -> Result<usize> {
    let mut bound = 0usize;
    for col in batch.columns() {
        bound = sum_bound(bound, take_array_bound(col.as_ref(), indices)?)?;
    }
    Ok(bound)
}

/// Gathers columns of a caller-owned Arrow batch, allowing null indices for missing rows.
/// The caller supplies the output schema, including any required nullability changes.
pub fn gather_columns(batch: &RecordBatch, indices: &UInt32Array) -> Result<Vec<ArrayRef>> {
    if indices.iter().flatten().any(|i| !kernel_step::row_held(i as usize, batch.num_rows())) {
        return Err(Anomaly::from_code(crate::errors::ROW_INDEX, "Take index exceeds batch length"));
    }
    batch.columns().iter().map(|column| {
        if kernel_step::all_missing(indices.null_count(), indices.len()) {
            return Ok(arrow_array::new_null_array(column.data_type(), indices.len()));
        }
        arrow_select::take::take(column.as_ref(), indices, None).map_err(super::arrow_error)
    }).collect()
}

/// Takes non-null indices from a borrowed Arrow array at a boundary without funded input columns.
/// Any backing shared with the input is admitted as part of this call's retained output.
pub fn take_from_array(
    array: &dyn Array,
    indices: &UInt32Array,
    budget: &Arc<MemoryBudget>,
) -> Result<FundedColumn> {
    if indices.null_count() != 0 {
        return Err(Anomaly::from_code(crate::errors::ROW_INDEX, "Borrowed array take requires non-null indices"));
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
        let ree_scratch = kernel_step::run_scratch(indices.len(), 2 * std::mem::size_of::<usize>())
            .ok_or_else(builder_overflow)?;
        bound = sum_bound(bound, ree_scratch)?;
    }
    let dense_union = dense_union_view(array);
    let mut visit_index = |row_opt: Option<usize>| -> Result<()> {
        let Some(row) = row_opt else {
            bound = sum_bound(bound, overhead)?;
            return Ok(());
        };
        bound = add_take_row(array, dense_union, row, bound, overhead)?;
        Ok(())
    };
    visit_take_indices(indices, &mut visit_index)?;
    padded_take_bound(bound, indices.len())
}

fn visit_take_indices(indices: &dyn Array, visit_index: &mut impl FnMut(Option<usize>) -> Result<()>) -> Result<()> {
    arrow_array::downcast_integer_array!(
        indices => {
            for opt in indices.iter() {
                let idx = match opt {
                    Some(v) => Some(usize::try_from(v).map_err(|_| {
                        Anomaly::from_code(crate::errors::ROW_INDEX, "Take index must be non-negative")
                    })?),
                    None => None,
                };
                visit_index(idx)?;
            }
        }
        other => {
            return Err(Anomaly::from_code(crate::errors::ROW_INDEX, format!("Unsupported take index type {other}")));
        }
    );
    Ok(())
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
fn take_batch(
    batch: &FundedBatch,
    indices: &UInt32Array,
    budget: &Arc<MemoryBudget>,
) -> Result<FundedBatch> {
    if batch.num_columns() == 0 {
        if !kernel_step::indices_held(indices.values(), batch.num_rows()) {
            return Err(Anomaly::from_code(crate::errors::ROW_INDEX, "Selection index exceeds batch length"));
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
        Selection::Indices(indices) => select_indices(batch, indices, budget),
    }
}

fn select_indices(batch: &FundedBatch, indices: &[u32], budget: &Arc<MemoryBudget>) -> Result<FundedBatch> {
    if batch.num_columns() == 0 {
        return FundedBatch::zero_columns(Arc::clone(batch.schema()), indices.len());
    }
    let credit = Credit::with_chunk(budget, 0);
    let mut idx_builder = FundedUInt32Builder::with_capacity(&credit, indices.len())?;
    idx_builder.append_slice(indices)?;
    let idx_col = idx_builder.finish()?;
    let idx_array = idx_col.array().as_any().downcast_ref::<UInt32Array>()
        .ok_or_else(|| Anomaly::from_code(crate::errors::ARROW_ARRAY_TYPE, "Selection indices are not unsigned 32-bit integers"))?;
    take_batch(batch, idx_array, budget)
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
        bound = sum_bound(bound, sum_bound(kernel_step::backing_bound(slice_bytes, buf_bytes), overhead)?)?;
    }
    let bitmap_slack = sum_bound(kernel_step::bitmap_bytes(total_rows), 64)?;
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
                Anomaly::from_code(crate::errors::RTDB_INVALID_ARROW, "Input batch lacks a concatenated column")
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
        return Err(Anomaly::from_code(crate::errors::RTDB_INVALID_ARROW, "Concat requires at least one input column"));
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
        return Err(Anomaly::from_code(crate::errors::INTERLEAVE, "Interleave requires at least one input column"));
    };
    let overhead = buffer_alignment_overhead(&first.to_data())?;
    let mut bound = overhead;
    for &(source, row) in indices {
        let bytes = interleave_row_bytes(arrays, source, row)?;
        bound = sum_bound(sum_bound(bound, bytes)?, overhead)?;
    }
    let null_bytes = sum_bound(kernel_step::bitmap_bytes(indices.len()), 64)?;
    let offset_bytes = sum_bound(
        sum_bound(indices.len(), 1)?.checked_mul(std::mem::size_of::<i64>()).ok_or_else(builder_overflow)?,
        64,
    )?;
    mul_bound(sum_bound(sum_bound(bound, null_bytes)?, offset_bytes)?, 2)
}

fn interleave_row_bytes(arrays: &[&dyn Array], source: usize, row: usize) -> Result<usize> {
    let array = arrays.get(source).ok_or_else(|| {
        Anomaly::from_code(crate::errors::INTERLEAVE, "Interleave source index out of range")
    })?;
    if !kernel_step::row_held(row, array.len()) {
        return Err(Anomaly::from_code(crate::errors::INTERLEAVE, "Interleave row index out of range"));
    }
    selected_row_bytes(*array, row)
}


/// Computes a pre-call allocation bound for `arrow_select::interleave::interleave_record_batch`.
pub fn interleave_batches_bound(
    batches: &[&FundedBatch],
    indices: &[(usize, usize)],
) -> Result<usize> {
    let first = batches.first().ok_or_else(|| {
        Anomaly::from_code(crate::errors::INTERLEAVE, "Row selection has no input batch")
    })?;
    let schema = first.schema();
    for batch in batches.iter().skip(1) {
        if batch.schema() != schema {
            return Err(Anomaly::from_code(crate::errors::INTERLEAVE, "Input batch schemas differ"));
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

/// Bounded wrapper around `arrow_select::interleave::interleave_record_batch`.
pub fn interleave_batches(
    batches: &[&FundedBatch],
    indices: &[(usize, usize)],
    budget: &Arc<MemoryBudget>,
) -> Result<FundedBatch> {
    let first = batches.first().ok_or_else(|| {
        Anomaly::from_code(crate::errors::INTERLEAVE, "Row selection has no input batch")
    })?;
    if first.num_columns() == 0 {
        if !crate::picks::all_held(indices, batches.len(), |batch| batches.get(batch).map_or(0, |batch| batch.num_rows())) {
            return Err(Anomaly::from_code(crate::errors::INTERLEAVE, "Interleave row index out of range"));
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

fn distinct_positions(sources: &[&FundedBatch], rows: &[(usize, usize)]) -> bool {
    let held = crate::picks::all_held(rows, sources.len(), |batch| sources.get(batch).map_or(0, |source| source.num_rows()));
    let mut ordered = rows.to_vec();
    ordered.sort_unstable();
    kernel_step::distinct_admitted(held, kernel_step::strictly_ordered(&ordered))
}

fn interleave_schema<'a>(sources: &[&'a FundedBatch]) -> Result<&'a SchemaRef> {
    let first = sources.first().ok_or_else(|| {
        Anomaly::from_code(crate::errors::INTERLEAVE, "Row selection has no input batch")
    })?;
    let schema = first.schema();
    if sources.iter().any(|source| source.schema() != schema) {
        return Err(Anomaly::from_code(crate::errors::INTERLEAVE, "Input batch schemas differ"));
    }
    Ok(schema)
}

impl FundedBatch {
    /// Copies distinct `(batch_index, row_index)` positions from batches with identical schemas.
    pub fn interleave_distinct_rows(
        sources: &[&Self],
        rows: &[(usize, usize)],
        memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let schema = interleave_schema(sources)?;
        if !distinct_positions(sources, rows) {
            return Err(Anomaly::from_code(crate::errors::INTERLEAVE, "Row selection contains an invalid or repeated position"));
        }
        if schema.fields().is_empty() {
            return Self::zero_columns(Arc::clone(schema), rows.len());
        }
        // Arrow copies a slot as it lies, also where a null hides a value.
        crate::kernel::interleave_batches(sources, rows, memory)?.rows_only(memory)
    }

    /// Selects rows through the bounded kernel boundary (`Selection::All` and `Selection::Range` stay zero-copy).
    pub fn select(&self, selection: &Selection, budget: &Arc<MemoryBudget>) -> Result<Self> {
        let batch = select_batch(self, selection, budget)?;
        Ok(match self.schema_reservation().cloned() {
            Some(reservation) => batch.with_schema_reservation(reservation),
            None => batch,
        })
    }
}

/// Computes a pre-call allocation bound for `arrow_select::filter::prep_null_mask_filter`.
/// Allocates at most one boolean bitmap covering `mask.len()` bits plus 64-byte Arrow alignment.
pub fn prep_null_mask_filter_bound(mask: &BooleanArray) -> Result<usize> {
    mul_bound(sum_bound(kernel_step::bitmap_bytes(mask.len()), 64)?, 2)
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

fn run_take_bound<R: RunEndIndexType>(
    array: &RunArray<R>,
    indices: &[u32],
    overhead: usize,
) -> Result<Option<usize>> {
    crate::interleave::run_selection_end::<R>(indices.len())?;
    let values = array.values();
    let data_type = values.data_type();
    if !kernel_step::scalar_run_bound(data_type == &DataType::Null, crate::scalar_layout(data_type)) { return Ok(None); }
    scalar_run_take_bound(array, indices, overhead).map(Some)
}

fn scalar_run_take_bound<R: RunEndIndexType>(array: &RunArray<R>, indices: &[u32], overhead: usize) -> Result<usize> {
    let values = array.values();
    let mut bound = kernel_step::run_scratch(indices.len(), 2 * std::mem::size_of::<usize>())
        .ok_or_else(builder_overflow)?;
    let run_overhead = sum_bound(overhead, std::mem::size_of::<R::Native>() + std::mem::size_of::<u32>())?;
    let mut previous = None;
    for &index in indices {
        let physical = physical_take_index(array, index as usize)?;
        if kernel_step::starts_run(previous, physical) {
            let bytes = selected_row_bytes(values.as_ref(), physical)?;
            bound = sum_bound(bound, sum_bound(bytes, run_overhead)?)?;
            previous = Some(physical);
        }
    }
    Ok(bound)
}

fn physical_take_index<R: RunEndIndexType>(array: &RunArray<R>, row: usize) -> Result<usize> {
    if !kernel_step::row_held(row, array.len()) {
        return Err(Anomaly::from_code(crate::errors::ROW_INDEX, "Take index exceeds run-end array length"));
    }
    Ok(array.get_physical_index(row))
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
    rtdb_storage_encoding::byte_sum::ByteSum::of(left).plus(right).bytes_or(builder_overflow)
}

fn mul_bound(left: usize, right: usize) -> Result<usize> {
    rtdb_storage_encoding::byte_sum::ByteSum::of(left).times(right).bytes_or(builder_overflow)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::Int32Array;

    #[test]
    fn selected_row_charges_match_arrow_even_under_nulls_and_at_sliced_offsets() {
        use arrow_array::{BinaryArray, Decimal128Array, FixedSizeBinaryArray, LargeBinaryArray, LargeStringArray, NullArray, StringArray, StringViewArray};
        use arrow_buffer::{NullBuffer, OffsetBuffer};

        let nulls = || Some(NullBuffer::from(vec![false, true, false, true]));
        let payload = || Buffer::from_slice_ref(b"zabhidden");
        let offsets = || OffsetBuffer::from_lengths([1, 2, 6, 0]);
        let wide = || OffsetBuffer::from_lengths([1, 2, 6, 0]);
        let inputs: Vec<ArrayRef> = vec![
            Arc::new(NullArray::new(4)),
            Arc::new(BooleanArray::from(vec![None, Some(true), None, Some(false)])),
            Arc::new(Int32Array::new(vec![1, 2, 3, 4].into(), nulls())),
            Arc::new(Decimal128Array::new(vec![1, 2, 3, 4].into(), nulls())),
            Arc::new(FixedSizeBinaryArray::new(2, Buffer::from_slice_ref(b"01234567"), nulls())),
            Arc::new(StringArray::new(offsets(), payload(), nulls())),
            Arc::new(BinaryArray::new(offsets(), payload(), nulls())),
            Arc::new(LargeStringArray::new(wide(), payload(), nulls())),
            Arc::new(LargeBinaryArray::new(wide(), payload(), nulls())),
            Arc::new(StringViewArray::from(vec![None, Some("a string stored out of line"), None, Some("")])),
        ];
        for input in inputs {
            for array in [input.slice(1, 3), input] {
                for row in 0..array.len() {
                    let expected = array.slice(row, 1).to_data().get_slice_memory_size().unwrap();
                    assert_eq!(selected_row_bytes(array.as_ref(), row).unwrap(), expected, "{:?} row {row}", array.data_type());
                }
            }
        }
    }

    #[test]
    fn sorted_positions_are_distinct_exactly_when_they_strictly_rise() {
        for (rows, distinct) in [
            (&[][..], true),
            (&[(3, 7)], true),
            (&[(0, 9), (1, 0), (1, 1)], true),
            (&[(0, 1), (0, 1)], false),
            (&[(0, 0), (1, 5), (1, 5), (2, 0)], false),
        ] {
            assert_eq!(kernel_step::strictly_ordered(rows), distinct, "{rows:?}");
        }
    }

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
    fn borrowed_nullable_take_and_mask_charge_and_release_on_drop() {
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

        let nullable_mask = BooleanArray::from(vec![Some(true), None, Some(false)]);
        let prepared = prep_null_mask_filter_from_array(&nullable_mask, &budget).unwrap();
        let prepared_bools = prepared.array().as_any().downcast_ref::<BooleanArray>().unwrap();
        assert_eq!(prepared_bools.null_count(), 0);
        assert_eq!(prepared_bools.iter().collect::<Vec<_>>(), vec![Some(true), Some(false), Some(false)]);
        drop(prepared);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn selected_row_bytes_matches_arrow_slice_for_dense_union_and_struct() {
        use arrow_array::{ArrayRef, Int64Array, NullArray, StringArray, StructArray, UnionArray};
        use arrow_buffer::ScalarBuffer;
        use arrow_schema::{Field, Fields, UnionFields};

        let struct_fields = Fields::from(vec![
            Arc::new(Field::new("id", DataType::Int64, false)),
            Arc::new(Field::new("region", DataType::Utf8, true)),
            Arc::new(Field::new("empty", DataType::Null, true)),
        ]);
        let put_struct: ArrayRef = Arc::new(StructArray::new(
            struct_fields.clone(),
            vec![
                Arc::new(Int64Array::from(vec![10, 20])) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("region-1"), None])) as ArrayRef,
                Arc::new(NullArray::new(2)) as ArrayRef,
            ],
            None,
        ));
        let delete_leg: ArrayRef = Arc::new(NullArray::new(1));
        let union_fields = UnionFields::try_new(
            vec![0, 1],
            vec![
                Field::new("put", DataType::Struct(struct_fields), false),
                Field::new("delete", DataType::Null, true),
            ],
        ).unwrap();
        let union = UnionArray::try_new(
            union_fields,
            ScalarBuffer::from(vec![0i8, 1i8, 0i8]),
            Some(ScalarBuffer::from(vec![0i32, 0i32, 1i32])),
            vec![Arc::clone(&put_struct), delete_leg],
        ).unwrap();

        for child_row in 0..put_struct.len() {
            let direct = selected_row_bytes(put_struct.as_ref(), child_row).unwrap();
            let arrow = put_struct.slice(child_row, 1).to_data().get_slice_memory_size().unwrap();
            assert_eq!(direct, arrow, "struct child_row {child_row} mismatch");
        }
        for row in 0..union.len() {
            let direct = selected_row_bytes(&union, row).unwrap();
            let (id, child_row) = crate::parts::union_row(&union, row).unwrap();
            let expected = size_of::<i8>() + size_of::<i32>()
                + union.child(id).slice(child_row, 1).to_data().get_slice_memory_size().unwrap();
            assert_eq!(direct, expected, "union row {row} mismatch");
        }
    }
}
