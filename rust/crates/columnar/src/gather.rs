use std::{borrow::Borrow, mem::size_of, ops::Range, sync::Arc};

use arrow_schema::DataType;
use {rtdb_value::{logical::LogicalType, error::Result}, rtdb_budget::memory::{MemoryBudget, MemoryReservation}};

use crate::{batch_step, gather_step, memory::sole_charge};
use crate::{Column, ColumnBatch, SelectedColumn, compact_arrow_rows, distinct_charges, flat_copy_bytes, gather_column_cells, invalid, picks, scalar_layout, size_error};

pub fn retain_scalar_span(batch: &ColumnBatch, rows: Range<usize>, positions: &[usize], memory: &Arc<MemoryBudget>) -> Result<Option<ColumnBatch>> {
    if !batch_step::selected_rows_contiguous_precheck(rows.start, rows.end, batch.len) { return Ok(None); }
    let mut metadata = batch_step::column_batch_capacity_bytes(
        positions.len(), size_of::<Column>() + size_of::<Arc<MemoryReservation>>(),
    ).ok_or_else(size_error)?;
    for &position in positions {
        let Some(Column::Arrow { array, field, logical }) = batch.columns.get(position) else { return Ok(None); };
        let storage = array.data_type();
        if !gather_step::lends_column(rows.end, array.len(), storage == field.data_type(), scalar_layout(storage), storage == &DataType::Null) {
            return Ok(None);
        }
        let variable = matches!(storage, DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary);
        if gather_step::reads_nulls(array.null_count(), variable) {
            for row in rows.clone() {
                let payload = if array.is_null(row) { Some(flat_copy_bytes(field, array.as_ref(), row)?) } else { None };
                if gather_step::hides_bytes(payload) { return Ok(None); }
            }
        }
        let descriptor = crate::funded_step::relayout_descriptors_bytes(array.get_array_memory_size(), array.get_buffer_memory_size());
        let logical = logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?;
        metadata = gather_step::metadata_after(metadata, descriptor, logical).ok_or_else(size_error)?;
    }
    let reservation = memory.reserve(metadata)?;
    let scratch = gather_step::charge(positions.len()).ok_or_else(size_error)?;
    let _scratch = memory.reserve(scratch)?;
    let mut columns = Vec::with_capacity(positions.len());
    let mut appended = Vec::with_capacity(positions.len());
    let mut views = Vec::with_capacity(positions.len());
    for &position in positions {
        let Some(Column::Arrow { array, .. }) = batch.columns.get(position) else { return Ok(None); };
        let view = if gather_step::is_whole_column(rows.len(), array.len()) { Arc::clone(array) } else { array.slice(rows.start, rows.len()) };
        views.push(view);
        appended.push(Arc::clone(batch.column_reservation(position)));
    }
    let visible = views
        .iter()
        .try_fold(0usize, |acc, array| acc.checked_add(array.to_data().get_slice_memory_size().ok()?))
        .unwrap_or(0);
    // A row can be small even when its view pins a large variable-width or shared page allocation.
    let backing = gather_step::larger_backing(
        distinct_charges(&appended, memory)?, views.iter().map(|array| array.get_buffer_memory_size()).max().unwrap_or(0),
    );
    let compact = crate::charge_step::compact_backing(visible, backing);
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
    let Some(first) = sources.first() else { return Ok(None); };
    let width = first.columns.len();
    if picks::whole_source(sources.len(), first.len, spans) && let Some(batch) = sources.pop() {
        return Arc::try_unwrap(batch).map(Some).map_err(|_| invalid(crate::errors::BATCH_STATE, "A complete output batch remains shared"));
    }
    let bytes = batch_step::gather_scratch(rows, width, size_of::<picks::Pick>(), size_of::<usize>()).ok_or_else(size_error)?;
    let _selection = memory.reserve(bytes)?;
    let picks = picks::laid_out(spans, rows);
    let positions = (0..width).collect::<Vec<_>>();
    gather_rows(&sources, &picks, &positions, GatherCustody::Compact, memory).map(Some)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum SelectionCustody {
    Copy,
    Detach,
}

pub fn project_columns(batch: &ColumnBatch, positions: &[usize], custody: SelectionCustody, memory: &Arc<MemoryBudget>) -> Result<ColumnBatch> {
    let base = batch_step::column_batch_capacity_bytes(positions.len(), size_of::<Column>()).ok_or_else(size_error)?;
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
                lease.extend(detached.retained_bytes()?)?;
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
                cells.extend((0..gather_step::fragment_rows(start, end)).map(|row| (sources.len(), row)));
                sources.push(Some((array, field, logical, Some(charge))));
                start = end;
            }
            let detached = Column::Selected(SelectedColumn::new(sources, Arc::new(cells)));
            lease.extend(detached.retained_bytes()?)?;
            columns.push(detached);
        } else {
            lease.extend(column.retained_bytes()?)?;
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
#[allow(clippy::indexing_slicing, reason = "`all_held` asks only for the lengths of its pages, and refuses every row outside its source before one is read.")]
pub fn gather_rows(
    sources: &[impl Borrow<ColumnBatch>], rows: &[(usize, usize)], positions: &[usize],
    custody: GatherCustody, memory: &Arc<MemoryBudget>,
) -> Result<ColumnBatch> {
    let source = |batch: usize| -> &ColumnBatch { sources[batch].borrow() };
    if rows.is_empty() || sources.iter().map(|source| source.borrow()).any(|source| !picks::columns_fit(positions, source.columns.len()))
        || !picks::all_held(rows, sources.len(), |batch| source(batch).len)
    {
        return Err(invalid(crate::errors::COLUMN_GATHER, "Row position is outside its source batch"));
    }
    let mut reservation = memory.reserve(batch_step::gather_header(positions.len()))?;
    let mut columns = Vec::with_capacity(positions.len());
    for &position in positions {
        let (column, _scratch) = gather_column_cells(source, rows.iter().copied().map(Some), rows.len(), position, custody == GatherCustody::RetainSources, memory)?;
        let retained = column.retained_bytes()?;
        let lease = sole_charge(&mut reservation)?;
        lease.extend(retained)?;
        columns.push(column);
    }
    ColumnBatch::settled(columns, rows.len(), reservation)
}
