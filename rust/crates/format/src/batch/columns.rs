use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, cast::AsArray, types::{Int16Type, Int32Type, Int64Type}};
use arrow_schema::{DataType, Field, UnionMode};
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::{EXTENSION_NAME_KEY, FundedColumn, copy_event_cells, copy_selected_cells, estimate_copy_cell_bytes,
    estimate_event_copy_cell_bytes, estimate_event_null_cell_bytes, event_relayout_bound, from_field, relayout_event_column};
use rtdb_value::{logical::LogicalType, error::Result, uri::UriParts};

use crate::{event::{EncodedEvent, PutColumn, event_size, invalid}, ipc::{funded::sole_grant, slice_rules::{LEG_TABLES, leg_spans}}};
use super::cell_rules::{Whole, as_it_lies, walk_of, whole_cell};
use super::damaged_cell::{Taken, taken_cell};
use rtdb_value::column_type::ColumnKind;

struct Source<'a> {
    field: &'a Field,
    array: &'a dyn Array,
    relayout: bool,
    /// Whether the copy has the type of this source, in the same layout.
    own_type: bool,
    picks: Vec<(usize, usize)>,
}

pub(super) fn gather_column<E: EncodedEvent>(
    documents: &[&E], target: &Field, logical: &LogicalType, memory: Option<&Arc<MemoryBudget>>,
) -> Result<Option<ArrayRef>> {
    if documents.first().is_none_or(|doc| doc.put_column(target.name()).is_none()) {
        return Ok(None);
    }
    // Persisted runs coalesce equal values across page boundaries; gathering run positions does not do that.
    if !logical.is_unencoded() { return Ok(None); }
    let target_type = logical;
    let schema_bytes = schema_bound(target)?;
    let base = documents.len().checked_mul(256).and_then(|bytes| bytes.checked_add(schema_bytes)).ok_or_else(event_size)?;
    let _plan = match memory {
        Some(memory) => {
            let Some(plan) = memory.try_reserve(base) else { return Ok(None); };
            Some(plan)
        }
        None => None,
    };
    let mut slots = BTreeMap::new();
    let mut sources: Vec<Source<'_>> = Vec::new();
    let mut cells = Vec::with_capacity(documents.len());
    for document in documents {
        match document.put_column(target.name()) {
            Some(PutColumn::Absent) if logical.nullable() || *logical == LogicalType::Nothing => cells.push(None),
            Some(PutColumn::Stored(field, array, row)) => {
                let key = (std::ptr::from_ref(field), std::ptr::from_ref(array));
                let slot = if let Some(&slot) = slots.get(&key) {
                    slot
                } else {
                    let _schema = match memory {
                        Some(memory) => {
                            let Some(schema) = memory.try_reserve(schema_bound(field)?) else { return Ok(None); };
                            Some(schema)
                        }
                        None => None,
                    };
                    let stored = from_field(field)?;
                    if field.data_type() != array.data_type()
                        || (*logical != LogicalType::Nothing && stored == LogicalType::Nothing)
                        || stored.unencoded().join(target_type) != *target_type
                    {
                        return Ok(None);
                    }
                    let relayout = field.data_type() != target.data_type() || field.metadata() != target.metadata();
                    let slot = sources.len();
                    sources.push(Source { field, array, relayout, own_type: !relayout && stored == *logical, picks: Vec::new() });
                    slots.insert(key, slot);
                    slot
                };
                let Some(source) = sources.get_mut(slot) else { return Ok(None); };
                if row >= array.len() || (!logical.nullable() && array.is_null(row)) { return Ok(None); }
                let whole = valid_cell(field, array, row, true);
                let unread = !whole && source.own_type && rtdb_columnar::read_value_as(logical, field, array, row).is_err();
                if taken_cell(whole, source.own_type, unread) == Taken::Read { return Ok(None); }
                let row = if source.relayout {
                    let position = source.picks.len();
                    source.picks.push((0, row));
                    position
                } else { row };
                cells.push(Some((slot, row)));
            }
            _ => return Ok(None),
        }
    }

    let mut scratch = Vec::new();
    let mut aligned = Vec::with_capacity(sources.len());
    for source in &sources {
        if !source.relayout {
            aligned.push(None);
            continue;
        }
        if let Some(memory) = memory {
            let bound = source.picks.iter().try_fold(schema_bound(source.field)?, |bytes, &(_, row)| {
                add_copy_bound(bytes, estimate_copy_cell_bytes(source.field, source.array, row)?)
            })?;
            let Some(charge) = memory.try_reserve(bound) else { return Ok(None); };
            scratch.push(charge);
        }
        let Ok(selection) = copy_selected_cells(&[source.array], &source.picks) else {
            return Ok(None);
        };
        if let Some(memory) = memory {
            let bound = event_relayout_bound(selection.as_ref(), source.field, target)?;
            let Some(charge) = memory.try_reserve(bound) else { return Ok(None); };
            scratch.push(charge);
        }
        let Ok((field, array)) = relayout_event_column(selection, source.field, target) else {
            return Ok(None);
        };
        if field.data_type() != target.data_type() {
            return Ok(None);
        }
        aligned.push(Some(array));
    }
    let mut arrays: Vec<&dyn Array> = sources.iter().zip(&aligned)
        .map(|(source, aligned)| aligned.as_deref().unwrap_or(source.array)).collect();
    let empty;
    if arrays.is_empty() {
        empty = arrow_array::new_empty_array(target.data_type());
        arrays.push(empty.as_ref());
    }
    let build = || {
        if let ([Some(array)], [source]) = (aligned.as_slice(), sources.as_slice())
            && source.picks.len() == cells.len()
            && compact_event_layout(array.as_ref(), false, memory)
        {
            return Ok(Arc::clone(array));
        }
        copy_event_cells(&arrays, &cells)
    };
    let array = if let Some(memory) = memory {
        let bound = cells.iter().try_fold(schema_bound(target)?, |bytes, cell| {
            let cell_size = match *cell {
                Some((source, row)) => {
                    let array = arrays.get(source).ok_or_else(|| invalid("Gathered cell names no source"))?;
                    estimate_event_copy_cell_bytes(target, *array, row)?
                }
                None => estimate_event_null_cell_bytes(target)?,
            };
            add_copy_bound(bytes, cell_size)
        })?;
        let Some(mut charge) = memory.try_reserve(bound) else { return Ok(None); };
        let built = build()?;
        let retained = built.get_array_memory_size();
        sole_grant(&mut charge)?.settle_to(retained)?;
        Arc::clone(FundedColumn::admit_transport(built, charge, None)?.array())
    } else {
        build()?
    };
    if !logical.nullable() && *logical != LogicalType::Nothing && array.logical_null_count() != 0 {
        return Ok(None);
    }
    Ok(Some(array))
}

/// Whether a copy of the column would write it as it lies.
fn compact_event_layout(array: &dyn Array, masked: bool, memory: Option<&Arc<MemoryBudget>>) -> bool {
    let Some(kind) = ColumnKind::of(array.data_type()) else { return false };
    let Some(below) = as_it_lies(walk_of(kind), masked, array.null_count() != 0) else { return false };
    match array.data_type() {
        DataType::Union(fields, UnionMode::Dense) => {
            // Without room for the tables of the legs the column is copied.
            let _tables = match memory.map(|memory| memory.try_reserve(LEG_TABLES)) { Some(None) => return false, tables => tables };
            let union = array.as_union();
            let Some((starts, ends)) = union.offsets().and_then(|places| leg_spans(union.type_ids(), places)) else { return false };
            starts.iter().all(|&start| start == 0) && fields.iter().all(|(id, _)| {
                let child = union.child(id);
                ends.get(id as usize) == Some(&child.len()) && compact_event_layout(child.as_ref(), below, memory)
            })
        }
        DataType::Struct(_) => array.as_struct().columns().iter()
            .all(|child| compact_event_layout(child.as_ref(), below, memory)),
        DataType::FixedSizeList(..) => compact_event_layout(array.as_fixed_size_list().values().as_ref(), below, memory),
        DataType::List(_) => compact_event_layout(array.as_list::<i32>().values().as_ref(), below, memory),
        DataType::Map(..) => {
            let entries = array.as_map().entries();
            entries.column(0).logical_null_count() == 0 && compact_event_layout(entries, below, memory)
        }
        _ => true,
    }
}

fn schema_bound(field: &Field) -> Result<usize> {
    field.size().checked_mul(8).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(event_size)
}

fn add_copy_bound(bytes: usize, cell: usize) -> Result<usize> {
    cell.checked_mul(4).and_then(|cell| bytes.checked_add(cell)).ok_or_else(event_size)
}

/// The rows of the values that the list at `row` holds.
fn rows_of(offsets: &[i32], row: usize) -> Option<std::ops::Range<usize>> {
    let [start, end] = *offsets.get(row..)?.first_chunk()?;
    Some(usize::try_from(start).ok()?..usize::try_from(end).ok()?)
}

pub(super) fn valid_cell(field: &Field, array: &dyn Array, row: usize, bottom: bool) -> bool {
    let Some(kind) = ColumnKind::of(field.data_type()) else { return false };
    match whole_cell(kind, array.is_null(row), field.is_nullable(), bottom) {
        Whole::Yes => return true,
        Whole::No => return false,
        Whole::AsItsValues(_) => {}
    }
    let extension = field.metadata().get(EXTENSION_NAME_KEY).and_then(|name| rtdb_columnar::ExtensionType::from_name(name));
    match field.data_type() {
        DataType::Utf8 if extension == Some(rtdb_columnar::ExtensionType::Uri) => UriParts::parse(array.as_string::<i32>().value(row)).is_ok(),
        DataType::Union(fields, UnionMode::Dense) => {
            let union = array.as_union();
            let tag = union.type_id(row);
            let Some((_, field)) = fields.iter().find(|(id, _)| *id == tag) else { return false };
            let child = union.child(tag).as_ref();
            let offset = union.value_offset(row);
            child.is_valid(offset) && valid_cell(field, child, offset, false)
        }
        DataType::Struct(fields) => fields.iter().zip(array.as_struct().columns())
            .all(|(field, child)| valid_cell(field, child.as_ref(), row, true)),
        DataType::List(field) => {
            let list = array.as_list::<i32>();
            let offsets = list.value_offsets();
            rows_of(offsets, row).is_some_and(|mut rows| rows.all(|index| valid_cell(field, list.values().as_ref(), index, false)))
        }
        DataType::FixedSizeList(item, size) => {
            let list = array.as_fixed_size_list();
            let start = row * *size as usize;
            let values = list.values();
            if extension == Some(rtdb_columnar::ExtensionType::TimestampTzRange) {
                return matches!(item.data_type(), DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some(zone)) if zone.as_ref() == "UTC")
                    && values.is_valid(start) && values.is_valid(start + 1);
            }
            (start..start + *size as usize).all(|index| valid_cell(item, values.as_ref(), index, false))
        }
        DataType::Map(field, _) => {
            let map = array.as_map();
            let offsets = map.value_offsets();
            rows_of(offsets, row).is_some_and(|mut rows| rows.all(|index| valid_cell(field, map.entries(), index, false)))
        }
        DataType::RunEndEncoded(ends, field) => {
            macro_rules! run {
                ($ty:ty) => {{
                    let runs = array.as_run::<$ty>();
                    valid_cell(field, runs.values().as_ref(), runs.get_physical_index(row), false)
                }};
            }
            match ends.data_type() {
                DataType::Int16 => run!(Int16Type),
                DataType::Int32 => run!(Int32Type),
                DataType::Int64 => run!(Int64Type),
                _ => false,
            }
        }
        _ => true,
    }
}
