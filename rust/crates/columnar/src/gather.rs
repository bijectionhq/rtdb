use std::{borrow::Borrow, ops::Range, sync::Arc};

use arrow_schema::DataType;
use {rtdb_value::{logical::LogicalType, error::Result}, rtdb_budget::memory::{MemoryBudget, MemoryReservation}};

use crate::memory::sole_charge;
use crate::{Column, ColumnBatch, SelectedColumn, compact_arrow_rows, distinct_charges, flat_copy_bytes, gather_column_cells, invalid, scalar_layout, size_error};

pub fn retain_scalar_span(batch: &ColumnBatch, rows: Range<usize>, positions: &[usize], memory: &Arc<MemoryBudget>) -> Result<Option<ColumnBatch>> {
    use std::mem::size_of;

    if rows.is_empty() || rows.end > batch.len { return Ok(None); }
    let mut metadata = positions.len().checked_mul(size_of::<Column>() + size_of::<Arc<MemoryReservation>>())
        .and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
    for &position in positions {
        let Some(Column::Arrow { array, field, logical }) = batch.columns.get(position) else { return Ok(None); };
        if rows.end > array.len() || array.data_type() != field.data_type()
            || !scalar_layout(array.data_type()) || array.data_type() == &DataType::Null
        {
            return Ok(None);
        }
        if array.null_count() != 0 && matches!(array.data_type(), DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary) {
            for row in rows.clone() {
                if array.is_null(row) && flat_copy_bytes(field, array.as_ref(), row)? != 0 { return Ok(None); }
            }
        }
        let descriptor = array.get_array_memory_size().saturating_sub(array.get_buffer_memory_size());
        let logical = logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?;
        metadata = metadata.checked_add(descriptor).and_then(|bytes| bytes.checked_add(logical)).ok_or_else(size_error)?;
    }
    let reservation = memory.reserve(metadata)?;
    let scratch = positions.len().checked_mul(256).ok_or_else(size_error)?;
    let _scratch = memory.reserve(scratch)?;
    let mut columns = Vec::with_capacity(positions.len());
    let mut appended = Vec::with_capacity(positions.len());
    let mut views = Vec::with_capacity(positions.len());
    for &position in positions {
        let Some(Column::Arrow { array, .. }) = batch.columns.get(position) else { return Ok(None); };
        let view = if rows.len() == array.len() { Arc::clone(array) } else { array.slice(rows.start, rows.len()) };
        views.push(view);
        appended.push(Arc::clone(batch.column_reservation(position)));
    }
    let visible = views
        .iter()
        .try_fold(0usize, |acc, array| acc.checked_add(array.to_data().get_slice_memory_size().ok()?))
        .unwrap_or(0);
    // A row can be small even when its view pins a large variable-width or shared page allocation.
    let backing = distinct_charges(&appended, memory)?
        .max(views.iter().map(|array| array.get_buffer_memory_size()).max().unwrap_or(0));
    let compact = backing > visible.saturating_mul(2).saturating_add(4096);
    for ((&position, view), charge) in positions.iter().zip(views).zip(&mut appended) {
        let Some(Column::Arrow { array, field, logical }) = batch.columns.get(position) else { return Ok(None); };
        let array = if compact {
            let (array, owner) = compact_arrow_rows(array.as_ref(), field, rows.clone(), memory)?;
            *charge = owner;
            array
        } else {
            view
        };
        columns.push(Column::Arrow { array, field: Arc::clone(field), logical: logical.clone() });
    }
    Ok(Some(ColumnBatch::from_funded_parts(columns, rows.len(), reservation, appended)))
}

pub fn gather_batch_spans(mut sources: Vec<Arc<ColumnBatch>>, spans: &[Range<usize>], rows: usize, memory: &Arc<MemoryBudget>) -> Result<Option<ColumnBatch>> {
    let whole = matches!((sources.as_slice(), spans), ([source], [span, ..]) if *span == (0..source.len));
    if whole && let Some(batch) = sources.pop() {
        return Arc::try_unwrap(batch).map(Some).map_err(|_| invalid(crate::errors::BATCH_STATE, "A complete output batch remains shared"));
    }
    let Some(width) = sources.first().map(|source| source.columns.len()) else { return Ok(None); };
    let bytes = rows.checked_mul(std::mem::size_of::<(usize, usize)>())
        .and_then(|bytes| bytes.checked_add(width.checked_mul(std::mem::size_of::<usize>())?)).ok_or_else(size_error)?;
    let _selection = memory.reserve(bytes)?;
    let picks = spans.iter().cloned().enumerate().flat_map(|(index, span)| span.map(move |row| (index, row))).collect::<Vec<_>>();
    let positions = (0..width).collect::<Vec<_>>();
    gather_rows(&sources, &picks, &positions, GatherCustody::Compact, memory).map(Some)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum SelectionCustody {
    Copy,
    Detach,
}

pub fn project_columns(batch: &ColumnBatch, positions: &[usize], custody: SelectionCustody, memory: &Arc<MemoryBudget>) -> Result<ColumnBatch> {
    let base = positions.len().checked_mul(std::mem::size_of::<Column>())
        .and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
    let mut reservation = memory.reserve(base)?;
    let mut columns = Vec::with_capacity(positions.len());
    for &position in positions {
        let column = batch.column_at(position)?;
        let lease = sole_charge(&mut reservation)?;
        if custody == SelectionCustody::Detach && let Column::Selected(selection) = column {
            let layout = |source: usize| selection.vector(source).map(|(_, field, logical, _)| (field, logical));
            let first = selection.cells.get(0).and_then(|(source, _)| layout(source));
            if selection.cells.iter().all(|(source, _)| layout(source) == first) {
                let ((array, field, logical), _scratch) = selection.fragment_vector(0..batch.len, memory)?;
                let detached = Column::Arrow { array, field, logical };
                lease.grow_to(lease.bytes().checked_add(detached.retained_bytes()?).ok_or_else(size_error)?)?;
                columns.push(detached);
                continue;
            }
            let _boundaries = memory.reserve(batch.len)?;
            let mut boundaries = vec![false; batch.len];
            selection.fragment_boundaries(&mut boundaries);
            let ends = boundaries.into_iter().enumerate().filter_map(|(index, boundary)| boundary.then_some(index))
                .chain(std::iter::once(batch.len));
            let mut sources = Vec::new();
            let mut cells = Vec::with_capacity(batch.len);
            let mut start = 0;
            for end in ends {
                let ((array, field, logical), charge) = selection.fragment_vector(start..end, memory)?;
                cells.extend((0..end - start).map(|row| (sources.len(), row)));
                sources.push(Some((array, field, logical, Some(charge))));
                start = end;
            }
            let detached = Column::Selected(SelectedColumn::new(sources, Arc::new(cells)));
            lease.grow_to(lease.bytes().checked_add(detached.retained_bytes()?).ok_or_else(size_error)?)?;
            columns.push(detached);
        } else {
            lease.grow_to(lease.bytes().checked_add(column.retained_bytes()?).ok_or_else(size_error)?)?;
            columns.push(column.duplicate());
        }
    }
    ColumnBatch::settled(columns, batch.len, reservation)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum GatherCustody {
    Compact,
    RetainSources,
}

/// Gathers nonempty positions in already resolved batches without building row objects.
#[allow(clippy::indexing_slicing, reason = "The check refuses every row outside its source before `source` runs.")]
pub fn gather_rows(
    sources: &[impl Borrow<ColumnBatch>], rows: &[(usize, usize)], positions: &[usize],
    custody: GatherCustody, memory: &Arc<MemoryBudget>,
) -> Result<ColumnBatch> {
    let source = |batch: usize| sources[batch].borrow();
    if rows.is_empty() || sources.iter().map(|source| source.borrow()).any(|source| positions.iter().any(|&position| position >= source.columns.len()))
        || rows.iter().any(|&(batch, row)| sources.get(batch).is_none_or(|source| row >= source.borrow().len))
    {
        return Err(invalid(crate::errors::COLUMN_GATHER, "Row position is outside its source batch"));
    }
    let mut reservation = memory.reserve(positions.len().saturating_mul(256).saturating_add(256))?;
    let mut columns = Vec::with_capacity(positions.len());
    for &position in positions {
        let (column, _scratch) = gather_column_cells(source, rows.iter().copied().map(Some), rows.len(), position, custody == GatherCustody::RetainSources, memory)?;
        let retained = column.retained_bytes()?;
        let lease = sole_charge(&mut reservation)?;
        lease.grow_to(lease.bytes().checked_add(retained).ok_or_else(size_error)?)?;
        columns.push(column);
    }
    ColumnBatch::settled(columns, rows.len(), reservation)
}
