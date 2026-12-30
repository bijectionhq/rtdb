use super::super::batch_shape;
use rtdb_columnar::gather::{GatherCustody, gather_rows};
use std::{mem::size_of, ops::Range, sync::Arc};

use {
    rtdb_value::error::Result,
    rtdb_storage_encoding::logical::LogicalType,
    rtdb_budget::memory::{MemoryBudget, MemoryReservation},
};

use rtdb_columnar::{
    Column, ColumnBatch, can_interleave_layout, compact_arrow_rows, distinct_charges, size_error,
    gather::{SelectionCustody, project_columns},
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod selection_step;

pub(super) fn select_keys(batch: &ColumnBatch, rows: &[(usize, usize)], memory: &Arc<MemoryBudget>) -> Result<ColumnBatch> {
    if let Some(span) = batch_shape::key_span(rtdb_columnar::picks::run_of(rows), batch.len) {
        match select_key_span(batch, None, span, memory) {
            Ok(Some(keys)) => return Ok(keys),
            Ok(None) => {}
            Err(error) => selection_step::retry_after(error.is_memory_exhausted(), error)?,
        }
    }
    let positions: Vec<_> = (0..batch.columns.len()).collect();
    if selection_step::compact_first(rows.len(), batch.len) {
        match gather_rows(&[batch], rows, &positions, GatherCustody::Compact, memory) {
            Ok(output) => return Ok(output),
            Err(error) => selection_step::retry_after(error.is_memory_exhausted(), error)?,
        }
    }
    gather_rows(&[batch], rows, &positions, GatherCustody::RetainSources, memory)
}

fn select_key_span(batch: &ColumnBatch, positions: Option<&[usize]>, rows: Range<usize>, memory: &Arc<MemoryBudget>) -> Result<Option<ColumnBatch>> {
    let width = selection_step::projected_width(positions, batch.columns.len());
    let entry = size_of::<Column>() + size_of::<Arc<MemoryReservation>>();
    let (base, scratch) = batch_shape::key_inventory(width, entry).ok_or_else(size_error)?;
    let mut reservation = memory.reserve(scratch)?;
    let lease = super::super::sole(&mut reservation)?;
    let mut metadata = base;
    let mut descriptors = 0usize;
    let mut columns = Vec::with_capacity(width);
    let mut appended = Vec::with_capacity(width);
    let mut views = Vec::with_capacity(width);
    for index in 0..width {
        let Some((array, field, logical, owner, span, whole)) = key_view(batch, positions, index, rows.clone()) else {
            return Ok(None);
        };
        let descriptor = array.get_array_memory_size().saturating_sub(array.get_buffer_memory_size());
        let logical_bytes = logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?;
        let scratch;
        (metadata, descriptors, scratch) = selection_step::extend_charge(
            metadata, descriptors, logical_bytes, descriptor, whole,
        ).ok_or_else(size_error)?;
        lease.extend(scratch)?;
        let view = selection_step::view_step(whole, || Arc::clone(array), || array.slice(span.start, span.len()));
        views.push(Arc::clone(&view));
        appended.push(Arc::clone(owner));
        columns.push(Column::Arrow { array: view, field: Arc::clone(field), logical: logical.clone() });
    }
    let compacted = needs_compaction(views, &appended, memory)?;
    if compacted && !compact_keys(&mut columns, &mut appended, rows.len(), memory) { return Ok(None); }
    lease.settle_to(selection_step::retained_bytes(metadata, descriptors, compacted).ok_or_else(size_error)?)?;
    Ok(Some(ColumnBatch::from_funded_parts(columns, rows.len(), reservation, appended)))
}

type KeyView<'a> = (
    &'a arrow_array::ArrayRef, &'a Arc<arrow_schema::Field>, &'a Option<LogicalType>,
    &'a Arc<MemoryReservation>, Range<usize>, bool,
);

fn key_view<'a>(batch: &'a ColumnBatch, positions: Option<&[usize]>, index: usize, rows: Range<usize>) -> Option<KeyView<'a>> {
    let (position, column) = selection_step::source_column(&batch.columns, positions, index)?;
    let owner = batch.column_reservation(position);
    let count = rows.len();
    let (array, field, logical, owner, span) = match column {
        Column::Arrow { array, field, logical } => (array, field, logical, owner, rows),
        Column::Selected(selection) => {
            let ((array, field, logical, custody), span) = selection.contiguous_source(rows)?;
            (array, field, logical, selection_step::custody_step(custody.as_ref(), owner), span)
        }
    };
    let whole = selection_step::share_span(span.start, span.end, count, array.len(), array.data_type() == field.data_type())?;
    Some((array, field, logical, owner, span, whole))
}

fn needs_compaction(
    views: Vec<arrow_array::ArrayRef>, appended: &[Arc<MemoryReservation>], memory: &Arc<MemoryBudget>,
) -> Result<bool> {
    let visible = views
        .iter()
        .try_fold(0usize, |acc, array| acc.checked_add(array.to_data().get_slice_memory_size().ok()?));
    let charged = distinct_charges(appended, memory)?;
    let largest = views.iter().map(|array| array.get_buffer_memory_size()).max().unwrap_or(0);
    drop(views);
    Ok(selection_step::compact_views(charged, largest, visible))
}

fn compact_keys(
    columns: &mut [Column], appended: &mut [Arc<MemoryReservation>], count: usize, memory: &Arc<MemoryBudget>,
) -> bool {
    for (column, owner) in columns.iter_mut().zip(appended) {
        let Column::Arrow { array, field, .. } = column else { return false };
        if !can_interleave_layout(array.as_ref(), true) { return false; }
        let Ok((compact, custody)) = compact_arrow_rows(array.as_ref(), field, 0..count, memory) else {
            return false;
        };
        *array = compact;
        *owner = custody;
    }
    true
}

pub fn compact_group_key_columns(batch: &ColumnBatch, rows: &[(usize, usize)], positions: Option<&[usize]>, memory: &Arc<MemoryBudget>) -> Result<ColumnBatch> {
    if let Some(span) = batch_shape::key_span(rtdb_columnar::picks::run_of(rows), batch.len)
        && let Some(keys) = select_key_span(batch, positions, span, memory)?
    {
        return Ok(keys);
    }
    let width = selection_step::projected_width(positions, batch.columns.len());
    let _positions = memory.reserve(selection_step::positions_bytes(width, size_of::<usize>()).ok_or_else(size_error)?)?;
    let output_positions: Vec<_> = (0..width).collect();
    let sources = selection_step::gather_positions(positions, &output_positions);
    let picked = gather_rows(&[batch], rows, sources, GatherCustody::RetainSources, memory)?;
    project_columns(&picked, &output_positions, SelectionCustody::Detach, memory)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use arrow_array::ListArray;
    use arrow_schema::{DataType, Field as ArrowField};
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_columnar::{Column, ColumnBatch, SelectedColumn};
    use rtdb_storage_encoding::value::Value;

#[test]
fn projected_partition_keys_release_unrelated_source_buffers() {
    use arrow_array::Int64Array;
    use arrow_buffer::OffsetBuffer;

    let memory = MemoryBudget::new(3 << 20);
    let custody = memory.reserve(2 << 20).unwrap();
    let element = Arc::new(ArrowField::new("item", DataType::Int64, false));
    let array = Arc::new(ListArray::new(Arc::clone(&element), OffsetBuffer::new(vec![0, 1, 2].into()),
        Arc::new(Int64Array::from(vec![10, 20])), None));
    let field = Arc::new(ArrowField::new("key", DataType::List(element), false));
    let logical = rtdb_columnar::from_field(&field).unwrap();
    let selected = SelectedColumn::new(vec![Some((array, field, Some(logical), Some(custody)))], Arc::new(vec![(0, 1)]));
    let input = ColumnBatch::settled(vec![Column::Selected(selected)], 1, memory.reserve(1024).unwrap()).unwrap();
    let keys = super::compact_group_key_columns(&input, &[(0, 0)], None, &memory).unwrap();
    drop(input);
    assert!(memory.used_bytes() < 64 * 1024);
    assert!(matches!(keys.columns[0], Column::Arrow { .. }));
    assert_eq!(keys.columns[0].value(0).unwrap(), Value::list(vec![Value::I64(20)]));
}

#[test]
fn dense_partition_keys_release_an_attached_page_reservation() {
    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::Schema;

    let memory = MemoryBudget::new(3 << 20);
    let schema = Arc::new(Schema::new(vec![ArrowField::new("key", DataType::Int64, false)]));
    let record = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![10, 20]))]).unwrap();
    let custody = memory.reserve(2 << 20).unwrap();
    let input = ColumnBatch::from_funded(rtdb_columnar::FundedBatch::admit_transport(record, custody, None).unwrap(), &memory).unwrap();
    let keys = super::compact_group_key_columns(&input, &[(0, 1)], None, &memory).unwrap();
    drop(input);
    assert!(memory.used_bytes() < 64 * 1024);
    assert_eq!(keys.columns[0].value(0).unwrap(), Value::I64(20));
}

}
