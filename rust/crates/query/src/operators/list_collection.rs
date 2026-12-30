#[path = "list_collection_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod list_collection_step;
use list_collection_step as step;

use std::{ops::Range, sync::Arc};

use arrow_array::{Array, ArrayRef, ListArray};
use arrow_schema::{DataType, Field as ArrowField};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{Column, ColumnBatch, can_interleave_layout, distinct_charges, gather_column_cells, scalar_layout, size_error, stable_read_layout};
use {rtdb_storage_encoding::logical::LogicalType, rtdb_value::error::Result};

use super::invalid;

type ListSource<'a> = (&'a ArrayRef, &'a Arc<ArrowField>, &'a Option<LogicalType>, &'a Arc<MemoryReservation>, Range<usize>);

fn list_source(batch: &ColumnBatch, rows: Range<usize>) -> Result<Option<ListSource<'_>>> {
    let column = super::column_at(batch, 0)?;
    let owner = batch.column_reservation(0);
    Ok(match column {
        Column::Arrow { array, field, logical } => Some((array, field, logical, owner, rows)),
        Column::Selected(selected) => selected.contiguous_source(rows).map(|((array, field, logical, custody), span)| {
            (array, field, logical, custody.as_ref().unwrap_or(owner), span)
        }),
    })
}

pub fn retain_ordered_list_span(batch: &ColumnBatch, rows: Range<usize>, memory: &Arc<MemoryBudget>) -> Result<Option<ColumnBatch>> {
    let Some((array, field, logical, owner, rows)) = list_source(batch, rows)? else { return Ok(None) };
    if !step::span_fits(rows.end, array.len(), array.data_type() == field.data_type()) { return Ok(None); }
    if !step::view_layout(can_interleave_layout(array.as_ref(), true), array.data_type() == &DataType::Null) {
        return Ok(None);
    }
    let bytes = step::span_charge(field.size()).ok_or_else(size_error)?;
    let logical_bytes = logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?;
    let bytes = step::add_charge(bytes, logical_bytes).ok_or_else(size_error)?;
    let reservation = memory.reserve_with_backing(bytes, std::iter::once(Arc::clone(owner)))?;
    let view = if step::whole_array(rows.len(), array.len()) { Arc::clone(array) } else { array.slice(rows.start, rows.len()) };
    // A slice preserves the payload of null slots that list compaction clears.
    if !retain_view(&view, owner, memory)? { return Ok(None); }
    let column = Column::Arrow { array: view, field: Arc::clone(field), logical: logical.clone() };
    Ok(Some(ColumnBatch::sharing(vec![column], rows.len(), reservation)))
}

fn retain_view(view: &ArrayRef, owner: &Arc<MemoryReservation>, memory: &Arc<MemoryBudget>) -> Result<bool> {
    if step::requires_compaction(scalar_layout(view.data_type()), view.null_count()) { return Ok(false); }
    let visible = view.to_data().get_slice_memory_size().unwrap_or(0);
    let backing = step::backing_bytes(distinct_charges(std::iter::once(owner), memory)?, view.get_buffer_memory_size());
    Ok(!super::batch_shape::excess_backing(backing, visible))
}

fn shared_source<'a>(
    sources: &'a [ColumnBatch], rows: &(impl Iterator<Item = (usize, usize)> + Clone), len: usize,
) -> Option<(&'a ColumnBatch, &'a ArrayRef, &'a Arc<ArrowField>, &'a Option<LogicalType>)> {
    let [source] = sources else { return None };
    if !step::share_source(source.len, len, !source.column_reservation(0).backing().is_empty()) { return None; }
    if !(*rows).clone().eq((0..len).map(|row| (0, row))) { return None; }
    let [Column::Arrow { array, field, logical }] = source.columns.as_slice() else { return None };
    if !step::share_child(scalar_layout(array.data_type()), array.data_type() == &DataType::Null, array.null_count()) {
        return None;
    }
    Some((source, array, field, logical))
}

pub fn collect_lists_from_rows(
    sources: &[ColumnBatch], rows: impl Iterator<Item = (usize, usize)> + Clone, len: usize,
    offsets: Vec<i32>, valid: Vec<bool>, output: &rtdb_plan::Field, memory: &Arc<MemoryBudget>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    if len == 0 {
        return collect_lists(&ColumnBatch::sharing(vec![], 0, memory.reserve(256)?), offsets, valid, output, memory);
    }
    if let Some((source, array, field, logical)) = shared_source(sources, &rows, len) {
        let physical = rtdb_columnar::to_field(&output.name, &output.data_type)?;
        let DataType::List(item) = physical.data_type() else { return Err(invalid(super::errors::COLUMN_LIST, "Expected a list result field")); };
        let bytes = step::list_charge(valid.len(), field.size()).ok_or_else(size_error)?;
        let owner = Arc::clone(source.column_reservation(0));
        let reservation = memory.reserve_with_backing(bytes, std::iter::once(owner))?;
        let item = if logical.as_ref().is_some_and(|ty| stable_read_layout(ty, field)) {
            Arc::new(field.as_ref().clone().with_name(item.name()))
        } else {
            Arc::clone(field)
        };
        let column = finish_list(&physical, offsets, valid, Arc::clone(array), item)?;
        return Ok((column, reservation));
    }
    #[allow(clippy::indexing_slicing, reason = "The caller picks rows only of the pages in `sources`.")]
    let source = |page: usize| &sources[page];
    let (column, charge) = gather_column_cells(source, rows.map(Some), len, 0, false, memory)?;
    collect_lists(&ColumnBatch::settled(vec![column], len, charge)?, offsets, valid, output, memory)
}

pub fn collect_lists(
    batch: &ColumnBatch, offsets: Vec<i32>, valid: Vec<bool>, field: &rtdb_plan::Field, memory: &Arc<MemoryBudget>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    let physical = rtdb_columnar::to_field(&field.name, &field.data_type)?;
    let DataType::List(item) = physical.data_type() else { return Err(invalid(super::errors::COLUMN_LIST, "Expected a list result field")); };
    let mut child_field = field.clone();
    child_field.name = item.name().clone();
    child_field.data_type = rtdb_columnar::from_field(item)?;
    let schema = rtdb_plan::Schema::new(vec![child_field])?;
    let (child, item, mut reservation) = list_child(batch, &schema, item, memory)?;
    let lease = super::sole(&mut reservation)?;
    lease.extend(step::list_charge(valid.len(), 0).ok_or_else(size_error)?)?;
    let column = finish_list(&physical, offsets, valid, child, item)?;
    Ok((column, reservation))
}

fn list_child(
    batch: &ColumnBatch, schema: &rtdb_plan::Schema, item: &Arc<ArrowField>, memory: &Arc<MemoryBudget>,
) -> Result<(ArrayRef, Arc<ArrowField>, Arc<MemoryReservation>)> {
    if batch.len == 0 {
        return Ok((arrow_array::new_empty_array(item.data_type()), Arc::clone(item), memory.reserve(item.size())?));
    }
    let record = match super::owned_record(batch, schema, memory) {
        Ok(record) => record,
        Err(error) if error.is_memory_exhausted() => None,
        Err(error) => return Err(error),
    };
    Ok(match record {
        Some((record, reservation)) => (Arc::clone(record.column(0)), Arc::clone(record.schema_ref().fields().first()
            .ok_or_else(|| super::broken("A list record has no column"))?), reservation),
        None => match super::column_at(batch, 0)? {
            Column::Selected(selected) => selected.list_values(item.name(), memory)?,
            Column::Arrow { array, field, .. } => {
                let bytes = step::add_charge(array.get_array_memory_size(), field.size()).ok_or_else(size_error)?;
                (Arc::clone(array), Arc::clone(field), memory.reserve(bytes)?)
            }
        },
    })
}

fn finish_list(physical: &ArrowField, offsets: Vec<i32>, valid: Vec<bool>, child: ArrayRef, item: Arc<ArrowField>) -> Result<Column> {
    use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
    let array = ListArray::try_new(item, OffsetBuffer::new(ScalarBuffer::from(offsets)), child, Some(NullBuffer::from(valid)))
        .map_err(|error| invalid(super::errors::COLUMN_LIST, error.to_string()))?;
    let field = Arc::new(ArrowField::new(physical.name(), array.data_type().clone(), step::nullable(physical.is_nullable(), array.null_count())));
    let logical = rtdb_columnar::from_field(&field)?;
    Ok(Column::Arrow { array: Arc::new(array), field, logical: Some(logical) })
}
