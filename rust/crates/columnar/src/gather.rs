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
    if custody == GatherCustody::Compact && !rows.is_empty() {
        if gather_step::try_scalars(true, sources.len(), rows.len())
            && let Some(column) = gather_scalars(sources, rows, position, memory)?
        {
            return Ok(column);
        }
        if let Some(column) = gather_scalars_remapped(sources, rows, position, memory)? {
            return Ok(column);
        }
    }
    let cells = rows.iter().map(|&(index, row)| {
        let batch = sources.get(index)?.borrow();
        Some((batch.columns.get(position)?, batch.column_reservation(position), row))
    });
    take_arrow_rows(cells, rows.len(), custody == GatherCustody::RetainSources, memory, None)
}

#[derive(Clone, Copy)]
enum ScalarBatchSlot {
    Unseen,
    Arrow(usize),
    Selected(usize),
}

/// Compact scalar gather when `rows.len() < sources.len()` or one or more source columns are
/// `Column::Selected`. Remaps only touched scalar sources into a flat `&[&dyn Array]` table
/// without `BTreeMap` lookups or `StoredVector` `Arc` cloning, then delegates to Arrow interleave.
fn gather_scalars_remapped(
    sources: &[impl Borrow<ColumnBatch>], rows: &[(usize, usize)], position: usize, memory: &Arc<MemoryBudget>,
) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    if sources.len() > rows.len().saturating_mul(8).max(512) {
        return Ok(None);
    }
    let Some(&(first_index, first_row)) = rows.first() else { return Ok(None) };
    let Some(first_batch) = sources.get(first_index).map(Borrow::borrow) else { return Ok(None) };
    let Some(first_col) = first_batch.columns.get(position) else { return Ok(None) };
    let (field, logical) = match first_col {
        Column::Arrow { field, logical, .. } => (field, logical),
        Column::Selected(selected) => {
            let Some((src, _)) = selected.cells.get(first_row) else { return Ok(None) };
            let Some(Some((_, field, logical, _))) = selected.sources.get(src) else { return Ok(None) };
            (field, logical)
        }
    };
    let ty = field.data_type();
    if !scalar_layout(ty) || *ty == DataType::Null { return Ok(None); }

    let slots_bytes = sources.len().checked_mul(size_of::<ScalarBatchSlot>()).ok_or_else(size_error)?;
    let mapped_bytes = rows.len().checked_mul(size_of::<(usize, usize)>()).ok_or_else(size_error)?;
    let init_arrays = rows.len().min(sources.len()).max(1);
    let arrays_bytes = init_arrays.checked_mul(size_of::<&dyn Array>()).ok_or_else(size_error)?;
    let mut reserved = slots_bytes
        .checked_add(mapped_bytes)
        .and_then(|bytes| bytes.checked_add(arrays_bytes))
        .and_then(|bytes| bytes.checked_add(4096))
        .ok_or_else(size_error)?;
    let mut scratch = memory.reserve(reserved)?;
    let lease = sole_charge(&mut scratch)?;

    let mut batch_slots = vec![ScalarBatchSlot::Unseen; sources.len()];
    let mut arrays: Vec<&dyn Array> = Vec::with_capacity(init_arrays);
    let mut mapped: Vec<(usize, usize)> = Vec::with_capacity(rows.len());

    for &(batch_idx, row) in rows {
        let Some(slot_entry) = batch_slots.get(batch_idx).copied() else { return Ok(None) };
        match slot_entry {
            ScalarBatchSlot::Arrow(slot) => mapped.push((slot, row)),
            ScalarBatchSlot::Selected(base) => {
                let Some(batch) = sources.get(batch_idx).map(Borrow::borrow) else { return Ok(None) };
                let Some(Column::Selected(sel)) = batch.columns.get(position) else { return Ok(None) };
                let Some((sub, off)) = sel.cells.get(row) else { return Ok(None) };
                let target = base.checked_add(sub).ok_or_else(size_error)?;
                let Some(&arr) = arrays.get(target) else { return Ok(None) };
                if off >= arr.len() { return Ok(None); }
                mapped.push((target, off));
            }
            ScalarBatchSlot::Unseen => {
                let Some(batch) = sources.get(batch_idx).map(Borrow::borrow) else { return Ok(None) };
                let Some(col) = batch.columns.get(position) else { return Ok(None) };
                match col {
                    Column::Arrow { array, field: other, logical: other_type } => {
                        if !gather_step::uniform_source(
                            array.len(), batch.len, array.data_type() == ty, field == other, logical == other_type,
                        ) {
                            return Ok(None);
                        }
                        if arrays.len() == arrays.capacity() {
                            let extra = arrays.capacity().max(1).checked_mul(size_of::<&dyn Array>()).ok_or_else(size_error)?;
                            reserved = reserved.checked_add(extra).ok_or_else(size_error)?;
                            lease.cover(reserved)?;
                        }
                        let slot = arrays.len();
                        arrays.push(array.as_ref());
                        if let Some(entry) = batch_slots.get_mut(batch_idx) {
                            *entry = ScalarBatchSlot::Arrow(slot);
                        }
                        mapped.push((slot, row));
                    }
                    Column::Selected(sel) => {
                        if sel.sources.is_empty() { return Ok(None); }
                        for source in sel.sources.iter() {
                            let Some((array, other, other_type, _)) = source else { return Ok(None) };
                            if array.data_type() != ty || field != other || logical != other_type {
                                return Ok(None);
                            }
                        }
                        let needed = arrays.len().checked_add(sel.sources.len()).ok_or_else(size_error)?;
                        if needed > arrays.capacity() {
                            let extra_slots = needed.checked_sub(arrays.capacity()).ok_or_else(size_error)?;
                            let extra = extra_slots.checked_mul(size_of::<&dyn Array>()).ok_or_else(size_error)?;
                            reserved = reserved.checked_add(extra).ok_or_else(size_error)?;
                            lease.cover(reserved)?;
                        }
                        let base = arrays.len();
                        for source in sel.sources.iter() {
                            if let Some((array, ..)) = source {
                                arrays.push(array.as_ref());
                            }
                        }
                        if let Some(entry) = batch_slots.get_mut(batch_idx) {
                            *entry = ScalarBatchSlot::Selected(base);
                        }
                        let Some((sub, off)) = sel.cells.get(row) else { return Ok(None) };
                        let target = base.checked_add(sub).ok_or_else(size_error)?;
                        let Some(&arr) = arrays.get(target) else { return Ok(None) };
                        if off >= arr.len() { return Ok(None); }
                        mapped.push((target, off));
                    }
                }
            }
        }
    }

    let logical_bytes = logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?;
    let view_bytes = size_of::<&dyn Array>() + size_of::<Option<(&[u8], usize)>>();
    let views = arguments_step::all_of(arrays.len(), view_bytes).ok_or_else(size_error)?;
    let base = gather_step::metadata_after(reserved, views, logical_bytes).ok_or_else(size_error)?;
    lease.cover(base)?;
    let Some(payload) = scalar_payload(&arrays, &mapped, ty)? else { return Ok(None) };
    let bound = gather_step::metadata_after(base, gather_step::validity_bytes(mapped.len()), payload).ok_or_else(size_error)?;
    lease.cover(bound)?;
    let array = crate::interleave::interleave_scalars_trusted(&arrays, &mapped)?;
    drop(batch_slots);
    drop(arrays);
    drop(mapped);
    let retained_base = gather_step::metadata_after(4096, 0, logical_bytes).ok_or_else(size_error)?;
    cover_built(&mut scratch, retained_base, array.as_ref(), &[])?;
    Ok(Some((Column::Arrow { array, field: Arc::clone(field), logical: logical.clone() }, scratch)))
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
    let array = crate::interleave::interleave_scalars_trusted(&arrays, rows)?;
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



/// Coalesces multiple uniform scalar-Arrow batches into a single contiguous [`ColumnBatch`]
/// when the combined output fits inside `memory` (via `try_reserve`). Returns `Ok(None)` when
/// there are fewer than 2 non-empty batches, any column is non-uniform/non-scalar, or the
/// budget cannot hold the temporary copy alongside the inputs.
#[allow(clippy::indexing_slicing, reason = "Every batch column index is verified against the uniform width.")]
pub fn coalesce_uniform_batches(
    batches: &[impl Borrow<ColumnBatch>],
    memory: &Arc<MemoryBudget>,
) -> Result<Option<ColumnBatch>> {
    let mut non_empty: Vec<&ColumnBatch> = Vec::with_capacity(batches.len());
    let mut total_rows = 0usize;
    for b in batches {
        let batch = b.borrow();
        if batch.len == 0 {
            continue;
        }
        total_rows = total_rows.checked_add(batch.len).ok_or_else(size_error)?;
        non_empty.push(batch);
    }
    if non_empty.len() <= 1 || total_rows == 0 || total_rows > i32::MAX as usize {
        return Ok(None);
    }
    let width = non_empty[0].columns.len();
    if width == 0 {
        return Ok(None);
    }
    if non_empty.iter().any(|b| b.columns.len() != width) {
        return Ok(None);
    }

    let mut estimate = crate::batch_step::gather_header(width)
        .checked_add(non_empty.len().saturating_mul(size_of::<&dyn Array>()))
        .ok_or_else(size_error)?;

    for col in 0..width {
        let Column::Arrow { array: first_arr, field: first_field, logical: first_logical } = &non_empty[0].columns[col] else {
            return Ok(None);
        };
        let ty = first_field.data_type();
        if !scalar_layout(ty) || *ty == DataType::Null {
            return Ok(None);
        }
        if first_arr.len() != non_empty[0].len || first_arr.data_type() != ty {
            return Ok(None);
        }
        let mut col_bytes = first_arr.get_buffer_memory_size();
        let mut byte_data_len = match ty {
            DataType::Utf8 => first_arr.as_any().downcast_ref::<arrow_array::StringArray>().map_or(0, |a| a.value_data().len()),
            DataType::Binary => first_arr.as_any().downcast_ref::<arrow_array::BinaryArray>().map_or(0, |a| a.value_data().len()),
            _ => 0,
        };
        for batch in &non_empty[1..] {
            let Column::Arrow { array, field, logical } = &batch.columns[col] else {
                return Ok(None);
            };
            if array.len() != batch.len || array.data_type() != ty || field != first_field || logical != first_logical {
                return Ok(None);
            }
            col_bytes = col_bytes.checked_add(array.get_buffer_memory_size()).ok_or_else(size_error)?;
            match ty {
                DataType::Utf8 => {
                    let Some(s) = array.as_any().downcast_ref::<arrow_array::StringArray>() else { return Ok(None); };
                    byte_data_len = byte_data_len.saturating_add(s.value_data().len());
                }
                DataType::Binary => {
                    let Some(b) = array.as_any().downcast_ref::<arrow_array::BinaryArray>() else { return Ok(None); };
                    byte_data_len = byte_data_len.saturating_add(b.value_data().len());
                }
                _ => {}
            }
        }
        if matches!(ty, DataType::Utf8 | DataType::Binary) && byte_data_len > i32::MAX as usize {
            return Ok(None);
        }
        let logical_bytes = first_logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?;
        let col_bound = col_bytes
            .checked_add(gather_step::validity_bytes(total_rows))
            .and_then(|b| b.checked_add(logical_bytes))
            .and_then(|b| b.checked_add(4096))
            .ok_or_else(size_error)?;
        estimate = estimate.checked_add(col_bound).ok_or_else(size_error)?;
    }

    let Some(mut reservation) = memory.try_reserve(estimate) else {
        return Ok(None);
    };
    let mut arrays: Vec<&dyn Array> = Vec::with_capacity(non_empty.len());
    let mut columns = Vec::with_capacity(width);
    let mut retained = crate::batch_step::gather_header(width);
    for col in 0..width {
        arrays.clear();
        let Column::Arrow { field, logical, .. } = &non_empty[0].columns[col] else {
            return Ok(None);
        };
        for batch in &non_empty {
            let Column::Arrow { array, .. } = &batch.columns[col] else {
                return Ok(None);
            };
            arrays.push(array.as_ref());
        }
        let array = arrow_select::concat::concat(&arrays).map_err(crate::arrow_error)?;
        let column = Column::Arrow { array, field: Arc::clone(field), logical: logical.clone() };
        retained = retained.checked_add(column.retained_bytes()?).ok_or_else(size_error)?;
        columns.push(column);
    }
    let charge = sole_charge(&mut reservation)?;
    charge.cover(retained)?;
    charge.settle_to(retained)?;
    ColumnBatch::settled(columns, total_rows, reservation).map(Some)
}


#[allow(clippy::indexing_slicing, reason = "Caller validated every index in `rows` is strictly below `slice.len()`.")]
fn take_non_null_primitive_indices<T: arrow_array::ArrowPrimitiveType>(
    array: &dyn Array,
    rows: &[usize],
    data_type: &DataType,
) -> Option<ArrayRef> {
    if array.null_count() != 0 {
        return None;
    }
    let slice = array.as_any().downcast_ref::<arrow_array::PrimitiveArray<T>>()?.values().as_ref();
    let out: Vec<T::Native> = rows.iter().map(|&row| slice[row]).collect();
    let built = arrow_array::PrimitiveArray::<T>::new(arrow_buffer::ScalarBuffer::from(out), None)
        .with_data_type(data_type.clone());
    Some(Arc::new(built))
}

#[allow(clippy::indexing_slicing, reason = "Caller validated every index in `rows` is strictly below `slice.len()`.")]
fn take_non_null_primitive_u32<T: arrow_array::ArrowPrimitiveType>(
    array: &dyn Array,
    rows: &[u32],
    data_type: &DataType,
) -> Option<ArrayRef> {
    if array.null_count() != 0 {
        return None;
    }
    let slice = array.as_any().downcast_ref::<arrow_array::PrimitiveArray<T>>()?.values().as_ref();
    let out: Vec<T::Native> = rows.iter().map(|&row| slice[row as usize]).collect();
    let built = arrow_array::PrimitiveArray::<T>::new(arrow_buffer::ScalarBuffer::from(out), None)
        .with_data_type(data_type.clone());
    Some(Arc::new(built))
}

fn take_non_null_scalar_indices(
    array: &dyn Array,
    rows: &[usize],
    ty: &DataType,
    u32_indices: &mut Option<arrow_array::UInt32Array>,
) -> Result<Option<ArrayRef>> {
    use arrow_array::types::{
        Date32Type, Date64Type, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type, Int8Type,
        TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
        TimestampSecondType, UInt16Type, UInt32Type, UInt64Type, UInt8Type,
    };
    use arrow_schema::TimeUnit;

    if array.null_count() != 0 {
        return Ok(None);
    }
    if *ty == DataType::Utf8 && array.len() <= u32::MAX as usize {
        let indices = u32_indices.get_or_insert_with(|| {
            arrow_array::UInt32Array::from(rows.iter().map(|&row| row as u32).collect::<Vec<_>>())
        });
        return arrow_select::take::take(array, indices, None)
            .map(Some)
            .map_err(crate::arrow_error);
    }
    let fast = match ty {
        DataType::Int64 => take_non_null_primitive_indices::<Int64Type>(array, rows, ty),
        DataType::Int32 => take_non_null_primitive_indices::<Int32Type>(array, rows, ty),
        DataType::Int16 => take_non_null_primitive_indices::<Int16Type>(array, rows, ty),
        DataType::Int8 => take_non_null_primitive_indices::<Int8Type>(array, rows, ty),
        DataType::UInt64 => take_non_null_primitive_indices::<UInt64Type>(array, rows, ty),
        DataType::UInt32 => take_non_null_primitive_indices::<UInt32Type>(array, rows, ty),
        DataType::UInt16 => take_non_null_primitive_indices::<UInt16Type>(array, rows, ty),
        DataType::UInt8 => take_non_null_primitive_indices::<UInt8Type>(array, rows, ty),
        DataType::Float64 => take_non_null_primitive_indices::<Float64Type>(array, rows, ty),
        DataType::Float32 => take_non_null_primitive_indices::<Float32Type>(array, rows, ty),
        DataType::Date32 => take_non_null_primitive_indices::<Date32Type>(array, rows, ty),
        DataType::Date64 => take_non_null_primitive_indices::<Date64Type>(array, rows, ty),
        DataType::Timestamp(TimeUnit::Second, _) => take_non_null_primitive_indices::<TimestampSecondType>(array, rows, ty),
        DataType::Timestamp(TimeUnit::Millisecond, _) => take_non_null_primitive_indices::<TimestampMillisecondType>(array, rows, ty),
        DataType::Timestamp(TimeUnit::Microsecond, _) => take_non_null_primitive_indices::<TimestampMicrosecondType>(array, rows, ty),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => take_non_null_primitive_indices::<TimestampNanosecondType>(array, rows, ty),
        _ => None,
    };
    Ok(fast)
}

fn take_non_null_scalar_u32(
    array: &dyn Array,
    rows: &[u32],
    ty: &DataType,
    u32_indices: &std::cell::OnceCell<arrow_array::UInt32Array>,
) -> Result<Option<ArrayRef>> {
    use arrow_array::types::{
        Date32Type, Date64Type, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type, Int8Type,
        TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
        TimestampSecondType, UInt16Type, UInt32Type, UInt64Type, UInt8Type,
    };
    use arrow_schema::TimeUnit;

    if array.null_count() != 0 {
        return Ok(None);
    }
    if *ty == DataType::Utf8 && array.len() <= u32::MAX as usize {
        let indices = u32_indices.get_or_init(|| {
            arrow_array::UInt32Array::new(arrow_buffer::ScalarBuffer::from(rows.to_vec()), None)
        });
        return arrow_select::take::take(array, indices, None)
            .map(Some)
            .map_err(crate::arrow_error);
    }
    let fast = match ty {
        DataType::Int64 => take_non_null_primitive_u32::<Int64Type>(array, rows, ty),
        DataType::Int32 => take_non_null_primitive_u32::<Int32Type>(array, rows, ty),
        DataType::Int16 => take_non_null_primitive_u32::<Int16Type>(array, rows, ty),
        DataType::Int8 => take_non_null_primitive_u32::<Int8Type>(array, rows, ty),
        DataType::UInt64 => take_non_null_primitive_u32::<UInt64Type>(array, rows, ty),
        DataType::UInt32 => take_non_null_primitive_u32::<UInt32Type>(array, rows, ty),
        DataType::UInt16 => take_non_null_primitive_u32::<UInt16Type>(array, rows, ty),
        DataType::UInt8 => take_non_null_primitive_u32::<UInt8Type>(array, rows, ty),
        DataType::Float64 => take_non_null_primitive_u32::<Float64Type>(array, rows, ty),
        DataType::Float32 => take_non_null_primitive_u32::<Float32Type>(array, rows, ty),
        DataType::Date32 => take_non_null_primitive_u32::<Date32Type>(array, rows, ty),
        DataType::Date64 => take_non_null_primitive_u32::<Date64Type>(array, rows, ty),
        DataType::Timestamp(TimeUnit::Second, _) => take_non_null_primitive_u32::<TimestampSecondType>(array, rows, ty),
        DataType::Timestamp(TimeUnit::Millisecond, _) => take_non_null_primitive_u32::<TimestampMillisecondType>(array, rows, ty),
        DataType::Timestamp(TimeUnit::Microsecond, _) => take_non_null_primitive_u32::<TimestampMicrosecondType>(array, rows, ty),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => take_non_null_primitive_u32::<TimestampNanosecondType>(array, rows, ty),
        _ => None,
    };
    Ok(fast)
}

/// Validated single-batch `u32` row picks, avoiding repeated per-column bounds checks and
/// 16-byte `(usize, usize)` source indirection when gathering multiple columns from one batch.
pub struct SingleBatchRows<'a> {
    source: &'a ColumnBatch,
    rows: &'a [u32],
    u32_indices: std::cell::OnceCell<arrow_array::UInt32Array>,
    fallback_pairs: std::cell::OnceCell<Vec<(usize, usize)>>,
}

impl<'a> SingleBatchRows<'a> {
    pub fn new(source: &'a ColumnBatch, rows: &'a [u32]) -> Result<Self> {
        let len = source.len;
        if !rows.iter().all(|&row| (row as usize) < len) {
            return Err(invalid(crate::errors::COLUMN_GATHER, "Row position is outside its source batch"));
        }
        Ok(Self {
            source,
            rows,
            u32_indices: std::cell::OnceCell::new(),
            fallback_pairs: std::cell::OnceCell::new(),
        })
    }

    #[allow(clippy::indexing_slicing, reason = "`new` verified every row index is strictly below `self.source.len`, and Arrow `StringArray` offsets cover `0..=len`.")]
    pub fn gather_column(&self, position: usize, memory: &Arc<MemoryBudget>) -> Result<(Column, Arc<MemoryReservation>)> {
        let Some(column) = self.source.columns.get(position) else {
            return Err(invalid(crate::errors::COLUMN_GATHER, "Row position is outside its source batch"));
        };
        if let Column::Arrow { array, field, logical } = column
            && array.len() == self.source.len
            && array.data_type() == field.data_type()
            && array.null_count() == 0
        {
            let ty = field.data_type();
            if *ty != DataType::Null && scalar_layout(ty) {
                let logical_bytes = logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?;
                let payload = match ty {
                    DataType::Utf8 => {
                        let Some(s) = array.as_any().downcast_ref::<arrow_array::StringArray>() else {
                            return Err(invalid(crate::errors::COLUMN_GATHER, "Expected Utf8 StringArray"));
                        };
                        let offs = s.value_offsets();
                        let mut data_bytes = 0usize;
                        for &row in self.rows {
                            let idx = row as usize;
                            let start = offs[idx] as usize;
                            let end = offs[idx + 1] as usize;
                            data_bytes = data_bytes.checked_add(end - start).ok_or_else(size_error)?;
                        }
                        let offset_bytes = gather_step::scalar_offsets(self.rows.len()).ok_or_else(size_error)?;
                        Some(offset_bytes.checked_add(data_bytes).ok_or_else(size_error)?)
                    }
                    _ => ty.primitive_width().map(|w| arguments_step::all_of(self.rows.len(), w).ok_or_else(size_error)).transpose()?,
                };
                if let Some(payload) = payload {
                    let index_bytes = if *ty == DataType::Utf8 && self.u32_indices.get().is_none() {
                        self.rows.len().checked_mul(size_of::<u32>()).ok_or_else(size_error)?
                    } else {
                        0
                    };
                    let bound = gather_step::metadata_after(4096, index_bytes, logical_bytes)
                        .and_then(|b| gather_step::metadata_after(b, gather_step::validity_bytes(self.rows.len()), payload))
                        .ok_or_else(size_error)?;
                    let scratch = memory.reserve(bound)?;
                    if let Some(built) = take_non_null_scalar_u32(array.as_ref(), self.rows, ty, &self.u32_indices)? {
                        let column = Column::Arrow { array: built, field: Arc::clone(field), logical: logical.clone() };
                        return Ok((column, scratch));
                    }
                }
            }
        }
        let pairs = self.fallback_pairs.get_or_init(|| self.rows.iter().map(|&row| (0, row as usize)).collect());
        gather_column(&[self.source], pairs, position, GatherCustody::Compact, memory)
    }
}

/// Gathers `rows` from a single [`ColumnBatch`] without constructing `(0, row)` pick tuples or
/// repeating per-column bounds validation. Falls back per column for nullable or non-scalar columns.
#[allow(clippy::indexing_slicing, reason = "Function validates every row index is strictly below `source.len`, and Arrow `StringArray` offsets cover `0..=len`.")]
pub fn gather_single_batch(
    source: &ColumnBatch,
    rows: &[usize],
    positions: &[usize],
    memory: &Arc<MemoryBudget>,
) -> Result<ColumnBatch> {
    if !rows.iter().all(|&row| row < source.len)
        || !positions.iter().all(|&position| position < source.columns.len())
    {
        return Err(invalid(crate::errors::COLUMN_GATHER, "Row position is outside its source batch"));
    }
    let mut reservation = memory.reserve(batch_step::gather_header(positions.len()))?;
    let mut columns = Vec::with_capacity(positions.len());
    let mut u32_indices: Option<arrow_array::UInt32Array> = None;
    let mut fallback_pairs: Option<Vec<(usize, usize)>> = None;

    for &position in positions {
        if let Some(Column::Arrow { array, field, logical }) = source.columns.get(position)
            && array.len() == source.len
            && array.data_type() == field.data_type()
            && array.null_count() == 0
        {
            let ty = field.data_type();
            if *ty != DataType::Null && scalar_layout(ty) {
                let logical_bytes = logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?;
                let payload = match ty {
                    DataType::Utf8 => {
                        let Some(s) = array.as_any().downcast_ref::<arrow_array::StringArray>() else {
                            return Err(invalid(crate::errors::COLUMN_GATHER, "Expected Utf8 StringArray"));
                        };
                        let offs = s.value_offsets();
                        let mut data_bytes = 0usize;
                        for &row in rows {
                            let start = offs[row] as usize;
                            let end = offs[row + 1] as usize;
                            data_bytes = data_bytes.checked_add(end - start).ok_or_else(size_error)?;
                        }
                        let offset_bytes = gather_step::scalar_offsets(rows.len()).ok_or_else(size_error)?;
                        Some(offset_bytes.checked_add(data_bytes).ok_or_else(size_error)?)
                    }
                    _ => ty.primitive_width().map(|w| arguments_step::all_of(rows.len(), w).ok_or_else(size_error)).transpose()?,
                };
                if let Some(payload) = payload {
                    let index_bytes = if *ty == DataType::Utf8 && u32_indices.is_none() {
                        rows.len().checked_mul(size_of::<u32>()).ok_or_else(size_error)?
                    } else {
                        0
                    };
                    let bound = gather_step::metadata_after(4096, index_bytes, logical_bytes)
                        .and_then(|b| gather_step::metadata_after(b, gather_step::validity_bytes(rows.len()), payload))
                        .ok_or_else(size_error)?;
                    let mut scratch = memory.reserve(bound)?;
                    if let Some(built) = take_non_null_scalar_indices(array.as_ref(), rows, ty, &mut u32_indices)? {
                        let column = Column::Arrow { array: built, field: Arc::clone(field), logical: logical.clone() };
                        let charge = sole_charge(&mut scratch)?;
                        charge.settle_to(column.retained_bytes()?)?;
                        sole_charge(&mut reservation)?.absorb(charge)?;
                        columns.push(column);
                        continue;
                    }
                }
            }
        }
        let pairs = fallback_pairs.get_or_insert_with(|| rows.iter().map(|&row| (0, row)).collect());
        let (column, mut scratch) = gather_column(&[source], pairs, position, GatherCustody::Compact, memory)?;
        let charge = sole_charge(&mut scratch)?;
        charge.settle_to(column.retained_bytes()?)?;
        sole_charge(&mut reservation)?.absorb(charge)?;
        columns.push(column);
    }
    ColumnBatch::settled(columns, rows.len(), reservation)
}

#[cfg(test)]
mod gather_remapped_tests {
    use super::*;
    use arrow_array::{Int64Array, StringArray};
    use arrow_schema::Field as ArrowField;
    use crate::{SelectedColumn, SelectedRows};

    fn arrow_batch(values: Vec<i64>, memory: &Arc<MemoryBudget>) -> ColumnBatch {
        let len = values.len();
        let array: ArrayRef = Arc::new(Int64Array::from(values));
        let field = Arc::new(ArrowField::new("v", DataType::Int64, false));
        let charge = memory.reserve(array.get_array_memory_size().max(64)).unwrap();
        ColumnBatch::settled(vec![Column::Arrow { array, field, logical: None }], len, charge).unwrap()
    }

    fn selected_picks_batch(values: Vec<i64>, picks: Vec<(usize, usize)>, memory: &Arc<MemoryBudget>) -> ColumnBatch {
        let len = picks.len();
        let array: ArrayRef = Arc::new(Int64Array::from(values));
        let field = Arc::new(ArrowField::new("v", DataType::Int64, false));
        let charge = memory.reserve(array.get_array_memory_size().max(64)).unwrap();
        let batch_charge = memory.reserve(64).unwrap();
        let sources = vec![Some((array, field, None, Some(charge)))];
        let col = Column::Selected(SelectedColumn::new(sources, Arc::new(picks)));
        ColumnBatch::settled(vec![col], len, batch_charge).unwrap()
    }

    fn selected_span_batch(values: Vec<i64>, span: Range<usize>, memory: &Arc<MemoryBudget>) -> ColumnBatch {
        let len = span.len();
        let array: ArrayRef = Arc::new(Int64Array::from(values));
        let field = Arc::new(ArrowField::new("v", DataType::Int64, false));
        let charge = memory.reserve(array.get_array_memory_size().max(64)).unwrap();
        let batch_charge = memory.reserve(64).unwrap();
        let sources = Arc::new(vec![Some((array, field, None, Some(charge)))]);
        let col = Column::Selected(SelectedColumn { sources, cells: SelectedRows::Span(span) });
        ColumnBatch::settled(vec![col], len, batch_charge).unwrap()
    }

    #[test]
    fn sparse_arrow_gather_matches_rows_when_sources_exceed_picks() {
        let memory = MemoryBudget::new(1 << 20);
        let sources: Vec<_> = (0..16).map(|i| arrow_batch(vec![i * 10, i * 10 + 1], &memory)).collect();
        let rows = vec![(15, 1), (0, 0), (7, 1), (15, 0)];
        let (col, res) = gather_column_rows(&sources, &rows, 0, &memory).unwrap();
        let Column::Arrow { array, .. } = col else { panic!("expected Arrow column") };
        let ints = array.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(ints.values().as_ref(), &[151, 0, 71, 150]);
        drop((array, res, sources));
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn mixed_arrow_and_selected_sources_gather_compact_scalars() {
        let memory = MemoryBudget::new(1 << 20);
        let sources = vec![
            arrow_batch(vec![10, 20, 30], &memory),
            selected_picks_batch(vec![100, 200, 300, 400], vec![(0, 3), (0, 1)], &memory),
            selected_span_batch(vec![1000, 2000, 3000, 4000], 1..3, &memory),
        ];
        let rows = vec![(1, 0), (0, 2), (2, 1), (1, 1), (2, 0)];
        let (col, res) = gather_column_rows(&sources, &rows, 0, &memory).unwrap();
        let Column::Arrow { array, .. } = col else { panic!("expected Arrow column") };
        let ints = array.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(ints.values().as_ref(), &[400, 30, 3000, 200, 2000]);
        drop((array, res, sources));
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn selected_with_missing_source_falls_back_cleanly() {
        let memory = MemoryBudget::new(1 << 20);
        let array: ArrayRef = Arc::new(StringArray::from(vec!["a", "b"]));
        let field = Arc::new(ArrowField::new("s", DataType::Utf8, false));
        let charge = memory.reserve(256).unwrap();
        let batch_charge = memory.reserve(64).unwrap();
        let sel = SelectedColumn::new(vec![Some((array, field, None, Some(charge))), None], Arc::new(vec![(0, 1), (1, 0)]));
        let batch = ColumnBatch::settled(vec![Column::Selected(sel)], 2, batch_charge).unwrap();
        let (col, _res) = gather_column_rows(&[batch], &[(0, 0), (0, 1)], 0, &memory).unwrap();
        let Column::Selected(selected) = col else { panic!("expected Selected fallback for missing source") };
        assert_eq!(selected.cells.len(), 2);
        assert_eq!(selected.cells.get(0), Some((0, 1)));
        assert_eq!(selected.cells.get(1), Some((1, 0)));
    }

    #[test]
    fn coalesce_uniform_batches_merges_scalars_and_respects_tight_budget() {
        use arrow_array::{Int64Array, StringArray};
        use rtdb_storage_encoding::logical::ScalarType;

        let budget = MemoryBudget::new(16 << 20);
        let mk = |ids: &[i64], tags: &[&str]| -> ColumnBatch {
            let i_ty = LogicalType::Scalar(ScalarType::I64);
            let s_ty = LogicalType::Scalar(ScalarType::Utf8);
            let c0 = Column::Arrow {
                array: Arc::new(Int64Array::from(ids.to_vec())),
                field: Arc::new(crate::to_field("id", &i_ty).unwrap()),
                logical: Some(i_ty),
            };
            let c1 = Column::Arrow {
                array: Arc::new(StringArray::from(tags.to_vec())),
                field: Arc::new(crate::to_field("tag", &s_ty).unwrap()),
                logical: Some(s_ty),
            };
            ColumnBatch::settled(vec![c0, c1], ids.len(), budget.reserve(4096).unwrap()).unwrap()
        };

        let b0 = mk(&[1, 2], &["a", "bb"]);
        let b1 = mk(&[], &[]);
        let b2 = mk(&[3, 4, 5], &["ccc", "d", "eeee"]);

        let merged = coalesce_uniform_batches(&[&b0, &b1, &b2], &budget).unwrap().unwrap();
        assert_eq!(merged.len, 5);
        let ids: Vec<_> = (0..5).map(|r| merged.columns[0].value(r).unwrap()).collect();
        let tags: Vec<_> = (0..5).map(|r| merged.columns[1].value(r).unwrap()).collect();
        assert_eq!(ids, vec![1, 2, 3, 4, 5].into_iter().map(rtdb_storage_encoding::value::Value::I64).collect::<Vec<_>>());
        assert_eq!(tags, vec!["a", "bb", "ccc", "d", "eeee"].into_iter().map(|s| rtdb_storage_encoding::value::Value::Utf8(s.into())).collect::<Vec<_>>());

        // Single non-empty batch returns None
        assert!(coalesce_uniform_batches(&[&b0, &b1], &budget).unwrap().is_none());

        // Tight budget returns Ok(None) without erroring
        let tiny = MemoryBudget::new(64);
        assert!(coalesce_uniform_batches(&[&b0, &b2], &tiny).unwrap().is_none());
    }

    #[test]
    fn single_batch_rows_u32_matches_gather_column_rows_across_types() {
        use arrow_array::{Int64Array, StringArray};
        use rtdb_storage_encoding::logical::ScalarType;

        let budget = MemoryBudget::new(16 << 20);
        let i_ty = LogicalType::Scalar(ScalarType::I64);
        let s_ty = LogicalType::Scalar(ScalarType::Utf8);
        let c0 = Column::Arrow {
            array: Arc::new(Int64Array::from(vec![100, 200, 300, 400])),
            field: Arc::new(crate::to_field("id", &i_ty).unwrap()),
            logical: Some(i_ty.clone()),
        };
        let c1 = Column::Arrow {
            array: Arc::new(StringArray::from(vec!["alpha", "beta", "gamma", "delta"])),
            field: Arc::new(crate::to_field("name", &s_ty).unwrap()),
            logical: Some(s_ty),
        };
        let c2 = Column::Arrow {
            array: Arc::new(Int64Array::from(vec![Some(1), None, Some(3), Some(4)])),
            field: Arc::new(crate::to_field("opt", &i_ty).unwrap()),
            logical: Some(i_ty),
        };
        let batch = ColumnBatch::settled(vec![c0, c1, c2], 4, budget.reserve(4096).unwrap()).unwrap();
        let picks_u32 = [3u32, 1, 1, 0, 2];
        let picks_pairs: Vec<(usize, usize)> = picks_u32.iter().map(|&r| (0, r as usize)).collect();

        let validated = SingleBatchRows::new(&batch, &picks_u32).unwrap();
        for pos in 0..3 {
            let (col_fast, _r1) = validated.gather_column(pos, &budget).unwrap();
            let (col_ref, _r2) = gather_column_rows(std::slice::from_ref(&batch), &picks_pairs, pos, &budget).unwrap();
            let (Column::Arrow { array: a1, .. }, Column::Arrow { array: a2, .. }) = (col_fast, col_ref) else {
                panic!("expected Arrow columns");
            };
            assert_eq!(a1.as_ref(), a2.as_ref());
        }
        assert!(SingleBatchRows::new(&batch, &[0, 4]).is_err());
    }

    #[test]
    fn gather_single_batch_matches_gather_rows_across_primitives_utf8_and_nulls() {
        use arrow_array::{Int64Array, StringArray};
        use rtdb_storage_encoding::logical::ScalarType;

        let budget = MemoryBudget::new(16 << 20);
        let i_ty = LogicalType::Scalar(ScalarType::I64);
        let s_ty = LogicalType::Scalar(ScalarType::Utf8);
        let ni_ty = i_ty.clone().maybe();
        let batch = ColumnBatch::settled(vec![
            Column::Arrow {
                array: Arc::new(Int64Array::from(vec![10, 20, 30, 40])),
                field: Arc::new(crate::to_field("id", &i_ty).unwrap()),
                logical: Some(i_ty),
            },
            Column::Arrow {
                array: Arc::new(StringArray::from(vec!["zero", "one", "two", "three"])),
                field: Arc::new(crate::to_field("tag", &s_ty).unwrap()),
                logical: Some(s_ty),
            },
            Column::Arrow {
                array: Arc::new(Int64Array::from(vec![Some(1), None, Some(3), Some(4)])),
                field: Arc::new(crate::to_field("opt", &ni_ty).unwrap()),
                logical: Some(ni_ty),
            },
        ], 4, budget.reserve(4096).unwrap()).unwrap();

        let order = [3usize, 1, 0, 3, 2];
        let pairs: Vec<(usize, usize)> = order.iter().map(|&r| (0, r)).collect();
        let fast = gather_single_batch(&batch, &order, &[0, 1, 2], &budget).unwrap();
        let general = gather_rows(&[&batch], &pairs, &[0, 1, 2], GatherCustody::Compact, &budget).unwrap();
        assert_eq!(fast.len, general.len);
        for col in 0..3 {
            for row in 0..order.len() {
                assert_eq!(fast.columns[col].value(row).unwrap(), general.columns[col].value(row).unwrap());
            }
        }
        assert!(gather_single_batch(&batch, &[4], &[0], &budget).is_err());
    }
}
