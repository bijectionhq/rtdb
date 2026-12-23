use rtdb_columnar::gather::{GatherCustody, gather_rows};
use std::{mem::size_of, ops::Range, sync::Arc};

use {rtdb_value::{error::{BusyKind, Kind, Result}, logical::LogicalType}, rtdb_budget::memory::{MemoryBudget, MemoryReservation}};

use rtdb_columnar::{
    Column, ColumnBatch, can_interleave_layout, compact_arrow_rows, distinct_charges, size_error,
    gather::{SelectionCustody, project_columns},
};

pub(super) fn select_keys(batch: &ColumnBatch, rows: &[(usize, usize)], memory: &Arc<MemoryBudget>) -> Result<ColumnBatch> {
    if let Some(span) = contiguous_key_span(batch, rows) {
        match select_key_span(batch, None, span, memory) {
            Ok(Some(keys)) => return Ok(keys),
            Ok(None) => {}
            Err(error) if error.is(&Kind::Busy(BusyKind::ResourceExhausted)) => {}
            Err(error) => return Err(error),
        }
    }
    let positions: Vec<_> = (0..batch.columns.len()).collect();
    if rows.len() < batch.len {
        match gather_rows(&[batch], rows, &positions, GatherCustody::Compact, memory) {
            Ok(output) => return Ok(output),
            Err(error) if error.is(&Kind::Busy(BusyKind::ResourceExhausted)) => {}
            Err(error) => return Err(error),
        }
    }
    gather_rows(&[batch], rows, &positions, GatherCustody::RetainSources, memory)
}

fn contiguous_key_span(batch: &ColumnBatch, rows: &[(usize, usize)]) -> Option<Range<usize>> {
    let Some(&(0, start)) = rows.first() else { return None; };
    let end = start.checked_add(rows.len()).filter(|&end| end <= batch.len)?;
    rows.iter().copied().eq((start..end).map(|row| (0, row))).then_some(start..end)
}

fn select_key_span(batch: &ColumnBatch, positions: Option<&[usize]>, rows: Range<usize>, memory: &Arc<MemoryBudget>) -> Result<Option<ColumnBatch>> {
    let width = positions.map_or(batch.columns.len(), <[usize]>::len);
    let base = width.checked_mul(size_of::<Column>() + size_of::<Arc<MemoryReservation>>())
        .and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
    let scratch = width.checked_mul(256).and_then(|bytes| bytes.checked_add(base)).ok_or_else(size_error)?;
    let mut reservation = memory.reserve(scratch)?;
    let lease = crate::sole(&mut reservation)?;
    let mut metadata = base;
    let mut descriptors = 0usize;
    let mut columns = Vec::with_capacity(width);
    let mut appended = Vec::with_capacity(width);
    let mut views = Vec::with_capacity(width);
    for index in 0..width {
        let position = positions.map_or(Some(index), |positions| positions.get(index).copied());
        let Some((position, column)) = position.and_then(|position| Some((position, batch.columns.get(position)?))) else {
            return Ok(None);
        };
        let owner = batch.column_reservation(position);
        let (array, field, logical, owner, span) = match column {
            Column::Arrow { array, field, logical } => (array, field, logical, owner, rows.clone()),
            Column::Selected(selection) => {
                let Some(((array, field, logical, custody), span)) = selection.contiguous_source(rows.clone()) else {
                    return Ok(None);
                };
                (array, field, logical, custody.as_ref().unwrap_or(owner), span)
            }
        };
        if span.end > array.len() || array.data_type() != field.data_type() {
            return Ok(None);
        }
        let descriptor = array.get_array_memory_size().saturating_sub(array.get_buffer_memory_size());
        let whole = span.len() == array.len();
        let logical_bytes = logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?;
        metadata = metadata.checked_add(logical_bytes).ok_or_else(size_error)?;
        descriptors = descriptors.checked_add(if whole { 0 } else { descriptor }).ok_or_else(size_error)?;
        let scratch = descriptor.checked_mul(4).and_then(|bytes| bytes.checked_add(logical_bytes)).ok_or_else(size_error)?;
        lease.grow_to(lease.bytes().checked_add(scratch).ok_or_else(size_error)?)?;
        let view = if whole { Arc::clone(array) } else { array.slice(span.start, span.len()) };
        views.push(Arc::clone(&view));
        appended.push(Arc::clone(owner));
        columns.push(Column::Arrow { array: view, field: Arc::clone(field), logical: logical.clone() });
    }
    let visible = views
        .iter()
        .try_fold(0usize, |acc, array| acc.checked_add(array.to_data().get_slice_memory_size().ok()?))
        .unwrap_or(0);
    let backing = distinct_charges(&appended, memory)?
        .max(views.iter().map(|array| array.get_buffer_memory_size()).max().unwrap_or(0));
    drop(views);
    if backing > visible.saturating_mul(2).saturating_add(4096) {
        for (column, owner) in columns.iter_mut().zip(&mut appended) {
            let Column::Arrow { array, field, .. } = column else { return Ok(None) };
            if !can_interleave_layout(array.as_ref(), true) { return Ok(None); }
            let Ok((compact, custody)) = compact_arrow_rows(array.as_ref(), field, 0..rows.len(), memory) else {
                return Ok(None);
            };
            *array = compact;
            *owner = custody;
        }
        descriptors = 0;
    }
    lease.shrink_to(metadata.checked_add(descriptors).ok_or_else(size_error)?)?;
    Ok(Some(ColumnBatch::from_funded_parts(columns, rows.len(), reservation, appended)))
}

pub fn compact_group_key_columns(batch: &ColumnBatch, rows: &[(usize, usize)], positions: Option<&[usize]>, memory: &Arc<MemoryBudget>) -> Result<ColumnBatch> {
    if let Some(span) = contiguous_key_span(batch, rows)
        && let Some(keys) = select_key_span(batch, positions, span, memory)?
    {
        return Ok(keys);
    }
    let width = positions.map_or(batch.columns.len(), <[usize]>::len);
    let _positions = memory.reserve(width.checked_mul(std::mem::size_of::<usize>()).ok_or_else(size_error)?)?;
    let output_positions: Vec<_> = (0..width).collect();
    let picked = gather_rows(&[batch], rows, positions.unwrap_or(&output_positions), GatherCustody::RetainSources, memory)?;
    project_columns(&picked, &output_positions, SelectionCustody::Detach, memory)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use arrow_array::ListArray;
    use arrow_schema::{DataType, Field as ArrowField};
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_columnar::{Column, ColumnBatch, SelectedColumn};
    use rtdb_value::value::Value;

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
