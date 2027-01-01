use std::{borrow::Borrow, mem::size_of, ops::Range, sync::Arc};

use arrow_array::{Array, ArrayRef, GenericByteArray, types::{BinaryType, ByteArrayType, LargeBinaryType, LargeUtf8Type, Utf8Type}};
use arrow_schema::{DataType, Field as ArrowField};
use {
    rtdb_storage_encoding::logical::LogicalType,
    rtdb_value::error::Result,
    rtdb_budget::memory::{MemoryBudget, MemoryReservation},
};

use crate::{arguments_step, batch_step, gather_step, memory::{cover_built, sole_charge}};
use crate::{Column, ColumnBatch, SelectedColumn, compact_arrow_rows, distinct_charges, flat_copy_bytes, invalid, picks, scalar_layout, size_error, take_arrow_rows};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod gather_w34_step;

pub fn retain_scalar_span(batch: &ColumnBatch, rows: Range<usize>, positions: &[usize], memory: &Arc<MemoryBudget>) -> Result<Option<ColumnBatch>> {
    if !batch_step::selected_rows_contiguous_precheck(rows.start, rows.end, batch.len) { return Ok(None); }
    let spans = positions.iter().map(|&position| SpanColumn { batch, position, rows: rows.clone() });
    retain_spans(spans, positions.len(), rows.len(), memory)
}

/// One contiguous output window in the original column order, compacting disproportionate backing.
pub fn retain_output_span(batch: &ColumnBatch, rows: Range<usize>, memory: &Arc<MemoryBudget>) -> Result<Option<ColumnBatch>> {
    if !batch_step::selected_rows_contiguous_precheck(rows.start, rows.end, batch.len) { return Ok(None); }
    let width = batch.columns.len();
    let spans = (0..width).map(|position| SpanColumn { batch, position, rows: rows.clone() });
    retain_spans(spans, width, rows.len(), memory)
}

/// Two equally long runs of matches in output order.
/// Each side contributes its original columns, leaving any computed join keys behind.
pub fn retain_join_spans(
    sides: [(&ColumnBatch, Range<usize>, usize); 2], memory: &Arc<MemoryBudget>,
) -> Result<Option<ColumnBatch>> {
    let [(_, first, left), (_, _, right)] = &sides;
    let count = first.len();
    if !sides.iter().all(|(batch, rows, width)| {
        batch_step::join_span_fits(rows.start, rows.end, batch.len, count, *width, batch.columns.len())
    }) {
        return Ok(None);
    }
    let width = arguments_step::plus(*left, *right).ok_or_else(size_error)?;
    let spans = sides.into_iter().flat_map(|(batch, rows, width)| {
        (0..width).map(move |position| SpanColumn { batch, position, rows: rows.clone() })
    });
    retain_spans(spans, width, count, memory)
}

struct SpanColumn<'a> {
    batch: &'a ColumnBatch,
    position: usize,
    rows: Range<usize>,
}

fn retain_spans<'a>(
    spans: impl Iterator<Item = SpanColumn<'a>> + Clone, width: usize, count: usize, memory: &Arc<MemoryBudget>,
) -> Result<Option<ColumnBatch>> {
    let Some(metadata) = lent_metadata(spans.clone(), width)? else { return Ok(None); };
    let reservation = memory.reserve(metadata)?;
    let _scratch = memory.reserve(gather_step::charge(width).ok_or_else(size_error)?)?;
    let Some((views, mut appended)) = lent_views(spans.clone(), width) else { return Ok(None); };
    let compact = pins_excess(&views, &appended, memory)?;
    let mut columns = Vec::with_capacity(width);
    for ((SpanColumn { batch, position, rows }, view), charge) in spans.zip(views).zip(&mut appended) {
        let Some(column) = lent_column(batch.columns.get(position), view, charge, compact, &rows, memory)? else { return Ok(None); };
        columns.push(column);
    }
    Ok(Some(ColumnBatch::from_funded_parts(columns, count, reservation, appended)))
}

fn lent_column(
    column: Option<&Column>, view: ArrayRef, charge: &mut Arc<MemoryReservation>,
    compact: bool, rows: &Range<usize>, memory: &Arc<MemoryBudget>,
) -> Result<Option<Column>> {
    let Some(Column::Arrow { array, field, logical }) = column else { return Ok(None); };
    let array = if compact {
        let (array, owner) = compact_arrow_rows(array.as_ref(), field, rows.clone(), memory)?;
        *charge = owner;
        array
    } else {
        view
    };
    Ok(Some(Column::Arrow { array, field: Arc::clone(field), logical: logical.clone() }))
}

/// The bytes that describe the lent spans. `None` if one of them cannot be lent.
fn lent_metadata<'a>(spans: impl Iterator<Item = SpanColumn<'a>>, width: usize) -> Result<Option<usize>> {
    let mut metadata = batch_step::column_batch_capacity_bytes(
        width, size_of::<Column>() + size_of::<Arc<MemoryReservation>>(),
    ).ok_or_else(size_error)?;
    for SpanColumn { batch, position, rows } in spans {
        let Some(next) = lent_charge(batch.columns.get(position), &rows, metadata)? else { return Ok(None); };
        metadata = next;
    }
    Ok(Some(metadata))
}

fn lent_charge(column: Option<&Column>, rows: &Range<usize>, metadata: usize) -> Result<Option<usize>> {
    let Some(Column::Arrow { array, field, logical }) = column else { return Ok(None); };
    if !lends(array, field, rows)? { return Ok(None); }
    let descriptor = crate::funded_step::relayout_descriptors_bytes(array.get_array_memory_size(), array.get_buffer_memory_size());
    let logical = logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?;
    gather_step::metadata_after(metadata, descriptor, logical).map(Some).ok_or_else(size_error)
}

/// Whether the rows of a column can be lent: a scalar layout, and no bytes behind a null.
fn lends(array: &ArrayRef, field: &ArrowField, rows: &Range<usize>) -> Result<bool> {
    let storage = array.data_type();
    if !gather_step::lends_column(rows.end, array.len(), storage == field.data_type(), scalar_layout(storage), storage == &DataType::Null) {
        return Ok(false);
    }
    let variable = matches!(storage, DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary);
    if gather_step::reads_nulls(array.null_count(), variable) {
        return null_payloads_clear(array, field, rows);
    }
    Ok(true)
}

fn null_payloads_clear(array: &ArrayRef, field: &ArrowField, rows: &Range<usize>) -> Result<bool> {
    for row in rows.clone() {
        let payload = if array.is_null(row) { Some(flat_copy_bytes(field, array.as_ref(), row)?) } else { None };
        if gather_step::hides_bytes(payload) { return Ok(false); }
    }
    Ok(true)
}

/// The rows of each column as a view, beside the charge that holds the column. `None` if one is no Arrow column.
fn lent_views<'a>(spans: impl Iterator<Item = SpanColumn<'a>>, width: usize) -> Option<(Vec<ArrayRef>, Vec<Arc<MemoryReservation>>)> {
    let mut appended = Vec::with_capacity(width);
    let mut views = Vec::with_capacity(width);
    for SpanColumn { batch, position, rows } in spans {
        let Some(Column::Arrow { array, .. }) = batch.columns.get(position) else { return None; };
        let view = if gather_step::is_whole_column(rows.len(), array.len()) { Arc::clone(array) } else { array.slice(rows.start, rows.len()) };
        views.push(view);
        appended.push(Arc::clone(batch.column_reservation(position)));
    }
    Some((views, appended))
}

/// Whether the views pin so much more than they show that their rows are copied.
/// A row can be small even when its view pins a large variable-width or shared page allocation.
fn pins_excess(views: &[ArrayRef], charges: &[Arc<MemoryReservation>], memory: &Arc<MemoryBudget>) -> Result<bool> {
    let visible = views.iter()
        .try_fold(0usize, |sum, view| gather_w34_step::visible_after(sum, view.to_data().get_slice_memory_size().ok()));
    let buffer = views.iter().map(|view| view.get_buffer_memory_size()).fold(0, gather_step::larger_backing);
    let backing = gather_step::larger_backing(distinct_charges(charges, memory)?, buffer);
    Ok(crate::charge_step::compact_backing(gather_w34_step::known_visible(visible), backing))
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
            let (detached, _scratch) = detached(selection, batch.len, memory)?;
            lease.extend(detached.retained_bytes()?)?;
            columns.push(detached);
        } else {
            lease.extend(column.retained_bytes()?)?;
            columns.push(column.duplicate());
        }
    }
    ColumnBatch::settled(columns, batch.len, reservation)
}

/// The rows of a selection in arrays of their own, beside the scratch charge, which the caller holds until it has charged them.
fn detached(selection: &SelectedColumn, rows: usize, memory: &Arc<MemoryBudget>) -> Result<(Column, Arc<MemoryReservation>)> {
    if is_uniform(selection) {
        let ((array, field, logical), scratch) = selection.fragment_vector(0..rows, memory)?;
        return Ok((Column::Arrow { array, field, logical }, scratch));
    }
    detached_fragments(selection, rows, memory)
}

fn detached_fragments(selection: &SelectedColumn, rows: usize, memory: &Arc<MemoryBudget>) -> Result<(Column, Arc<MemoryReservation>)> {
    let scratch = memory.reserve(rows)?;
    let mut boundaries = vec![false; rows];
    selection.fragment_boundaries(&mut boundaries);
    let ends = boundaries.into_iter().enumerate().filter_map(|(index, boundary)| boundary.then_some(index))
        .chain(std::iter::once(rows));
    let mut sources = Vec::new();
    let mut cells = Vec::with_capacity(rows);
    let mut start = 0;
    for end in ends {
        let ((array, field, logical), charge) = selection.fragment_vector(start..end, memory)?;
        cells.extend((0..gather_step::fragment_rows(start, end)).map(|row| (sources.len(), row)));
        sources.push(Some((array, field, logical, Some(charge))));
        start = end;
    }
    Ok((Column::Selected(SelectedColumn::new(sources, Arc::new(cells))), scratch))
}

/// Whether every row of a selection comes from a source of the same layout.
fn is_uniform(selection: &SelectedColumn) -> bool {
    let layout = |source: usize| selection.vector(source).map(|(_, field, logical, _)| (field, logical));
    let first = selection.cells.get(0).and_then(|(source, _)| layout(source));
    selection.cells.iter().all(|(source, _)| layout(source) == first)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum GatherCustody {
    Compact,
    RetainSources,
}

fn gather_fits(sources: &[impl Borrow<ColumnBatch>], rows: &[(usize, usize)], positions: &[usize]) -> bool {
    let columns_fit = sources.iter().all(|source| picks::columns_fit(positions, source.borrow().columns.len()));
    let held = picks::all_held(rows, sources.len(), |batch| sources.get(batch).map_or(0, |source| source.borrow().len));
    gather_step::valid_gather(rows.len(), columns_fit, held)
}

/// Gathers nonempty positions in already resolved batches without building row objects.
pub fn gather_rows(
    sources: &[impl Borrow<ColumnBatch>], rows: &[(usize, usize)], positions: &[usize],
    custody: GatherCustody, memory: &Arc<MemoryBudget>,
) -> Result<ColumnBatch> {
    if !gather_fits(sources, rows, positions) {
        return Err(invalid(crate::errors::COLUMN_GATHER, "Row position is outside its source batch"));
    }
    let mut reservation = memory.reserve(batch_step::gather_header(positions.len()))?;
    let mut columns = Vec::with_capacity(positions.len());
    for &position in positions {
        let (column, mut scratch) = gather_column(sources, rows, position, custody, memory)?;
        let charge = sole_charge(&mut scratch)?;
        charge.settle_to(column.retained_bytes()?)?;
        sole_charge(&mut reservation)?.absorb(charge)?;
        columns.push(column);
    }
    ColumnBatch::settled(columns, rows.len(), reservation)
}

/// Join matches already carry the build page number. On uniform columns those
/// positions can go straight to Arrow, even when the probe repeats a build row.
pub fn gather_column_rows(
    sources: &[ColumnBatch], rows: &[(usize, usize)], position: usize, memory: &Arc<MemoryBudget>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    let held = picks::all_held(rows, sources.len(), |page| {
        sources.get(page)
            .filter(|batch| picks::columns_fit(&[position], batch.columns.len()))
            .map_or(0, |batch| batch.len)
    });
    if !held { return Err(invalid(crate::errors::COLUMN_GATHER, "Row position is outside its source batch")); }
    gather_column(sources, rows, position, GatherCustody::Compact, memory)
}

fn gather_column(
    sources: &[impl Borrow<ColumnBatch>], rows: &[(usize, usize)], position: usize,
    custody: GatherCustody, memory: &Arc<MemoryBudget>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    if gather_step::try_scalars(custody == GatherCustody::Compact, sources.len(), rows.len())
        && let Some(column) = gather_scalars(sources, rows, position, memory)?
    {
        return Ok(column);
    }
    let cells = rows.iter().map(|&(index, row)| {
        let batch = sources.get(index)?.borrow();
        Some((batch.columns.get(position)?, batch.column_reservation(position), row))
    });
    take_arrow_rows(cells, rows.len(), custody == GatherCustody::RetainSources, memory, None)
}

/// Uniform scalar arrays already use the source numbers in `rows`. Borrow the arrays once
/// and pass those picks straight to Arrow instead of discovering and renumbering each cell.
fn gather_scalars(
    sources: &[impl Borrow<ColumnBatch>], rows: &[(usize, usize)], position: usize, memory: &Arc<MemoryBudget>,
) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    let Some(first) = rows.first().and_then(|&(index, _)| sources.get(index)) else { return Ok(None) };
    let first: &ColumnBatch = first.borrow();
    let Some(Column::Arrow { field, logical, .. }) = first.columns.get(position) else { return Ok(None) };
    let ty = field.data_type();
    if !scalar_layout(ty) || *ty == DataType::Null { return Ok(None); }
    let descriptors = gather_step::scalar_descriptors(sources.len(), size_of::<&dyn Array>()).ok_or_else(size_error)?;
    let mut scratch = memory.reserve(descriptors)?;
    let mut arrays = Vec::with_capacity(sources.len());
    for source in sources {
        let batch: &ColumnBatch = source.borrow();
        let Some(Column::Arrow { array, field: other, logical: other_type }) = batch.columns.get(position) else { return Ok(None) };
        if !gather_step::uniform_source(array.len(), batch.len, array.data_type() == ty, field == other, logical == other_type) {
            return Ok(None);
        }
        arrays.push(array.as_ref());
    }
    // The size pass and Arrow interleave use their typed views in succession.
    // Fund the larger table before either pass, then the output bitmap and values.
    let logical_bytes = logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?;
    let view_bytes = size_of::<&dyn Array>() + size_of::<Option<(&[u8], usize)>>();
    let views = arguments_step::all_of(sources.len(), view_bytes).ok_or_else(size_error)?;
    let base = gather_step::metadata_after(descriptors, views, logical_bytes).ok_or_else(size_error)?;
    let lease = sole_charge(&mut scratch)?;
    lease.cover(base)?;
    let Some(payload) = scalar_payload(&arrays, rows, ty)? else { return Ok(None) };
    let bound = gather_step::metadata_after(base, gather_step::validity_bytes(rows.len()), payload).ok_or_else(size_error)?;
    lease.cover(bound)?;
    // Compact custody must detach even a contiguous run or a whole page that
    // is itself a slice. Only retain_scalar_span may choose to pin its source.
    let array = arrow_select::interleave::interleave(&arrays, rows)
        .map_err(|error| invalid(crate::errors::COLUMN_SELECTION, error.to_string()))?;
    cover_built(&mut scratch, base, array.as_ref(), &[])?;
    Ok(Some((Column::Arrow { array, field: Arc::clone(field), logical: logical.clone() }, scratch)))
}

fn scalar_payload(arrays: &[&dyn Array], rows: &[(usize, usize)], ty: &DataType) -> Result<Option<usize>> {
    let width = match ty {
        DataType::Boolean => 1,
        DataType::Utf8 => return byte_payload::<Utf8Type>(arrays, rows, crate::page::row_span),
        DataType::Binary => return byte_payload::<BinaryType>(arrays, rows, crate::page::row_span),
        DataType::LargeUtf8 => return byte_payload::<LargeUtf8Type>(arrays, rows, crate::page::long_row_span),
        DataType::LargeBinary => return byte_payload::<LargeBinaryType>(arrays, rows, crate::page::long_row_span),
        ty => match ty.primitive_width() { Some(width) => width, None => return Ok(None) },
    };
    arguments_step::all_of(rows.len(), width).map(Some).ok_or_else(size_error)
}

fn byte_payload<T: ByteArrayType>(
    arrays: &[&dyn Array], rows: &[(usize, usize)],
    span: impl Fn(&[T::Offset], usize, usize) -> Option<Range<usize>>,
) -> Result<Option<usize>> {
    let mut payload = gather_step::scalar_offsets(rows.len()).ok_or_else(size_error)?;
    let mut typed = Vec::with_capacity(arrays.len());
    for &array in arrays { typed.push(crate::parts::cast::<GenericByteArray<T>>(array)?); }
    let has_nulls = typed.iter().any(|array| array.null_count() != 0);
    for &(source, row) in rows {
        let Some(&array) = typed.get(source) else { return Ok(None) };
        let held = array.value_data().len();
        let bytes = span(array.value_offsets(), row, held).ok_or_else(crate::parts::layout)?.len();
        if has_nulls && gather_step::hides_bytes(Some(bytes)) && array.is_null(row) { return Ok(None); }
        payload = gather_w34_step::visible_after(payload, Some(bytes)).ok_or_else(size_error)?;
    }
    Ok(Some(payload))
}
