#[path = "column_table_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod column_table_step;
use column_table_step as step;

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, NullArray,
    builder::{
        ArrayBuilder, BooleanBuilder, FixedSizeBinaryBuilder, GenericByteBuilder, PrimitiveBuilder,
    },
    cast::AsArray,
    downcast_primitive,
    types::{BinaryType, ByteArrayType, LargeBinaryType, LargeUtf8Type, Utf8Type},
};
use arrow_buffer::ArrowNativeType;
use arrow_schema::DataType;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{
    BatchWork, BoxBatchCursor, Column, ColumnBatch, FundedArrowCell, gather_list_pages,
    retain_list_spans,
};
use {rtdb_value::error::Result, rtdb_storage_encoding::logical::LogicalType};

use crate::{expression_execution::ExpressionExecution, invalid, single_batch};

pub fn open_arrow(execution: &ExpressionExecution, position: usize) -> Result<Option<BoxBatchCursor>> {
    let Some(parameter_type) = execution.parameters.types().get(position) else { return Ok(None); };
    let memory = execution.context.memory();
    let cell = if let Some((input, row)) = execution.parameters.arrow_input(position) {
        let (Some(column), Some(field)) = (input.columns().get(position), input.schema().fields().get(position)) else {
            return Ok(None);
        };
        let Some(owner) = column.sole_adopted_reservation() else { return Ok(None); };
        FundedArrowCell {
            field,
            array: input.as_record_batch().column(position),
            logical: None,
            owner,
            row,
        }
    } else if let Some(cell) = execution.parameters.captured_arrow_cell(position) {
        let Some(actual) = captured_type(&cell, parameter_type) else { return Ok(None); };
        let output = list_parameter_batch(cell, &actual, memory)?;
        return Ok(output.map(|output| single_batch(Some(output), Arc::clone(&execution.context))));
    } else {
        return Ok(None);
    };
    let output = list_parameter_batch(cell, parameter_type, memory)?;
    Ok(output.map(|output| single_batch(Some(output), Arc::clone(&execution.context))))
}

fn captured_type(cell: &FundedArrowCell<'_>, expected: &LogicalType) -> Option<LogicalType> {
    let (DataType::List(child) | DataType::FixedSizeList(child, _)) = cell.field.data_type() else { return None };
    if !step::captured_shape(!cell.field.metadata().is_empty(), rtdb_columnar::captured_list_child(child)) {
        return None;
    }
    let actual = rtdb_columnar::from_field(cell.field).ok()?;
    step::compatible(cell.logical.map(|ty| *ty == actual), expected.join(&actual) == *expected).then_some(actual)
}

fn list_parameter_batch(
    cell: FundedArrowCell<'_>,
    parameter_type: &LogicalType,
    memory: &Arc<MemoryBudget>,
) -> Result<Option<ColumnBatch>> {
    let FundedArrowCell { array, field, owner, row, .. } = cell;
    let reservation = memory.reserve(step::field_reserve(field.size()).ok_or_else(rtdb_columnar::size_error)?)?;
    if !rtdb_columnar::stable_read_layout(parameter_type, field) || !rtdb_columnar::readable_list_type(parameter_type, field, true) {
        return Ok(None);
    }
    if step::empty_list(array.is_null(row), *parameter_type == LogicalType::Null) {
        return ColumnBatch::empty_with_width(1, memory).map(Some);
    }
    let (DataType::List(child) | DataType::FixedSizeList(child, _)) = field.data_type() else { return Ok(None); };
    let cell = rtdb_columnar::ArrowCell { field, array: array.as_ref(), row };
    let Some((_, values, rows)) = cell.sequence_range() else { return Ok(None); };
    let array = values.slice(rows.start, rows.len());
    let len = array.len();
    if len == 0 {
        return ColumnBatch::empty_with_width(1, memory).map(Some);
    }
    fund_slice(array, child, owner, reservation, memory)
}

fn fund_slice(
    array: ArrayRef, child: &arrow_schema::FieldRef, owner: &Arc<MemoryReservation>,
    mut reservation: Arc<MemoryReservation>, memory: &Arc<MemoryBudget>,
) -> Result<Option<ColumnBatch>> {
    let len = array.len();
    let logical = rtdb_columnar::from_field(child)?;
    let metadata = logical.retained_bytes()?.checked_add(512).ok_or_else(rtdb_columnar::size_error)?;
    crate::sole(&mut reservation)?.settle_to(metadata)?;
    let bound = array.get_array_memory_size().checked_add(4096).ok_or_else(rtdb_columnar::size_error)?;
    let holds_unused_buffers = array.to_data().get_slice_memory_size().is_ok_and(|visible| {
        crate::batch_shape::excess_backing(array.get_buffer_memory_size(), visible)
    });
    let (array, custody) = if step::compact(holds_unused_buffers, bound, memory.available_bytes()) {
        let Ok(compacted) = rtdb_columnar::compact_arrow_rows(array.as_ref(), child, 0..len, memory) else { return Ok(None); };
        compacted
    } else {
        (array, Arc::clone(owner))
    };
    let columns = vec![Column::Arrow { field: Arc::clone(child), array, logical: Some(logical) }];
    Ok(Some(ColumnBatch::from_funded_parts(columns, len, reservation, vec![custody])))
}

pub async fn collect_list_pages<W: BatchWork + Send + 'static>(
    mut input: BoxBatchCursor,
    context: Arc<W>,
) -> Result<BoxBatchCursor> {
    let memory = context.memory();
    let mut pages = Vec::new();
    let mut rows = 0usize;
    let mut inventory = memory.reserve(0)?;
    while let Some(batch) = input.next_batch().await? {
        rows = rows.checked_add(batch.len).ok_or_else(size_error)?;
        let lease = crate::sole(&mut inventory)?;
        lease.extend(256)?;
        pages.push(batch);
        rtdb_effects::yield_now().await;
    }
    drop(input);
    context.check_cancelled()?;
    let result = if rows == 0 {
        ColumnBatch::empty_with_width(1, memory)?
    } else if step::reuse_page(rows, pages.len()) && let Some(page) = pages.pop() {
        page
    } else {
        let (column, charge) = merge_pages(&pages, rows, context.as_ref()).await?;
        drop(pages);
        drop(inventory);
        let mut result = ColumnBatch::settled(Vec::new(), rows, memory.reserve(256)?)?;
        result.append_column(column, charge, memory)?;
        result
    };
    context.check_cancelled()?;
    Ok(single_batch(Some(result), context))
}

async fn merge_pages(
    pages: &[ColumnBatch], rows: usize, context: &dyn BatchWork,
) -> Result<(Column, Arc<MemoryReservation>)> {
    let memory = context.memory();
    if let Some(output) = assemble_flat_pages(pages, rows, context).await? {
        Ok(output)
    } else if let Some(output) = retain_list_spans(pages, memory, || async {
        rtdb_effects::yield_now().await;
        context.check_cancelled()
    }).await? {
        Ok(output)
    } else {
        gather_list_pages(pages, rows, context)
    }
}

fn size_error() -> rtdb_value::error::Anomaly {
    invalid(crate::errors::COLUMN_TABLE_SIZE, "Column table exceeds addressable memory")
}

async fn assemble_flat_pages(
    pages: &[ColumnBatch],
    rows: usize,
    context: &dyn BatchWork,
) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    let Some([Column::Arrow { field, logical, .. }]) = pages.first().map(|page| page.columns.as_slice()) else { return Ok(None); };
    let ty = field.data_type();
    let Some(width) = page_width(ty)? else { return Ok(None) };
    let Some(payload) = page_payload(pages, field, logical, context).await? else { return Ok(None) };
    let Some(bound) = flat_bound(ty, rows, width, payload, field, logical)? else { return Ok(None) };
    let reservation = context.memory().reserve(bound)?;
    let Some(array) = flat_array(pages, rows, payload, ty, context).await? else { return Ok(None) };
    Ok(Some((Column::Arrow { array, field: Arc::clone(field), logical: logical.clone() }, reservation)))
}

fn flat_bound(
    ty: &DataType, rows: usize, width: usize, payload: usize, field: &arrow_schema::FieldRef, logical: &Option<LogicalType>,
) -> Result<Option<usize>> {
    let exceeds_offsets = match ty {
        DataType::Utf8 | DataType::Binary => !step::fits_offset(payload),
        DataType::FixedSizeBinary(_) => !step::fits_offset(rows.checked_mul(width).ok_or_else(size_error)?),
        _ => false,
    };
    if exceeds_offsets {
        return Ok(None);
    }
    let logical_bytes = logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?;
    let bound = rows
        .checked_add(1)
        .and_then(|slots| slots.checked_mul(width))
        .and_then(|bytes| bytes.checked_add(payload))
        .and_then(|bytes| bytes.checked_add(rows.div_ceil(8).checked_mul(2)?))
        .and_then(|bytes| bytes.checked_add(field.size()))
        .and_then(|bytes| bytes.checked_add(logical_bytes))
        .and_then(|bytes| bytes.checked_add(4096))
        .ok_or_else(size_error)?;
    Ok(Some(bound))
}

fn page_width(ty: &DataType) -> Result<Option<usize>> {
    let width = match ty {
        DataType::Utf8 | DataType::Binary => 4,
        DataType::LargeUtf8 | DataType::LargeBinary => 8,
        DataType::FixedSizeBinary(width) => usize::try_from(*width).map_err(|_| size_error())?,
        DataType::Boolean | DataType::Null => 0,
        ty => match ty.primitive_width() {
            Some(width) => width,
            None => return Ok(None),
        },
    };
    Ok(Some(width))
}

async fn page_payload(
    pages: &[ColumnBatch], field: &arrow_schema::FieldRef, logical: &Option<LogicalType>, context: &dyn BatchWork,
) -> Result<Option<usize>> {
    let ty = field.data_type();
    let mut payload = 0usize;
    for (index, page) in pages.iter().enumerate() {
        if step::page_checkpoint(index) {
            rtdb_effects::yield_now().await;
            context.check_cancelled()?;
        }
        let [Column::Arrow { array, field: other, logical: other_type }] = page.columns.as_slice() else { return Ok(None); };
        if !step::page_matches(other == field, other_type == logical, array.data_type() == ty, array.len(), page.len) {
            return Ok(None);
        }
        let bytes = payload_bytes(ty, array.as_ref());
        payload = payload.checked_add(bytes).ok_or_else(size_error)?;
    }
    Ok(Some(payload))
}

fn payload_bytes(ty: &DataType, array: &dyn Array) -> usize {
    match ty {
        DataType::Utf8 => byte_span::<Utf8Type>(array),
        DataType::LargeUtf8 => byte_span::<LargeUtf8Type>(array),
        DataType::Binary => byte_span::<BinaryType>(array),
        DataType::LargeBinary => byte_span::<LargeBinaryType>(array),
        _ => 0,
    }
}

async fn variable_array(
    pages: &[ColumnBatch], rows: usize, payload: usize, ty: &DataType, context: &dyn BatchWork,
) -> Result<Option<ArrayRef>> {
    let arrow_error = |error: arrow_schema::ArrowError| invalid(crate::errors::COLUMN_GATHER, error.to_string());
    macro_rules! bytes {
        ($ty:ty) => {
            build_spans(pages, context, GenericByteBuilder::<$ty>::with_capacity(rows, payload), |out, span|
                out.append_array(span.as_bytes::<$ty>()).map_err(arrow_error)).await?
        };
    }
    let array = match ty {
        DataType::Utf8 => bytes!(Utf8Type),
        DataType::LargeUtf8 => bytes!(LargeUtf8Type),
        DataType::Binary => bytes!(BinaryType),
        DataType::LargeBinary => bytes!(LargeBinaryType),
        _ => return Ok(None),
    };
    Ok(Some(array))
}

async fn flat_array(
    pages: &[ColumnBatch], rows: usize, payload: usize, ty: &DataType, context: &dyn BatchWork,
) -> Result<Option<ArrayRef>> {
    if let Some(array) = variable_array(pages, rows, payload, ty, context).await? {
        return Ok(Some(array));
    }
    let arrow_error = |error: arrow_schema::ArrowError| invalid(crate::errors::COLUMN_GATHER, error.to_string());
    macro_rules! primitive {
        ($ty:ty) => {
            build_spans(pages, context, PrimitiveBuilder::<$ty>::with_capacity(rows).with_data_type(ty.clone()), |out, span| {
                out.append_array(span.as_primitive::<$ty>());
                Ok(())
            }).await?
        };
    }
    let array = match ty {
        DataType::Null => Arc::new(NullArray::new(rows)) as ArrayRef,
        DataType::Boolean => build_spans(pages, context, BooleanBuilder::with_capacity(rows), |out, span| {
            out.append_array(span.as_boolean());
            Ok(())
        }).await?,
        DataType::FixedSizeBinary(width) => build_spans(pages, context, FixedSizeBinaryBuilder::with_capacity(rows, *width), |out, span|
            out.append_array(span.as_fixed_size_binary()).map_err(arrow_error)).await?,
        ty => downcast_primitive!(ty => (primitive), _ => return Ok(None)),
    };
    Ok(Some(array))
}

fn byte_span<T: ByteArrayType>(array: &dyn Array) -> usize {
    let offsets = array.as_bytes::<T>().value_offsets();
    offsets.first().zip(offsets.last()).map_or(0, |(start, end)| end.as_usize() - start.as_usize())
}

async fn build_spans<B: ArrayBuilder>(
    pages: &[ColumnBatch],
    context: &dyn BatchWork,
    mut output: B,
    mut append: impl FnMut(&mut B, &dyn Array) -> Result<()>,
) -> Result<ArrayRef> {
    let mut remaining = 1024;
    for page in pages {
        let Some(Column::Arrow { array, .. }) = page.columns.first() else {
            return Err(crate::broken("A flat list page is not one Arrow column"));
        };
        let mut start = 0;
        while start < page.len {
            let count = step::span_rows(page.len - start, remaining);
            if step::whole_page(count, page.len) {
                append(&mut output, array.as_ref())?;
            } else {
                append(&mut output, array.slice(start, count).as_ref())?;
            }
            start += count;
            if step::checkpoint(remaining, count) {
                rtdb_effects::yield_now().await;
                context.check_cancelled()?;
            }
            remaining = step::next_budget(remaining, count);
        }
    }
    Ok(output.finish())
}
