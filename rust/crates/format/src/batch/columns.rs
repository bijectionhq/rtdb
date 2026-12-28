#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[path = "columns_step.rs"]
pub(super) mod columns_step;

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, cast::AsArray, types::{Int16Type, Int32Type, Int64Type, RunEndIndexType}};
use arrow_schema::{DataType, Field, Fields, UnionFields, UnionMode};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{EXTENSION_NAME_KEY, FundedColumn, copy_event_cells, copy_selected_cells, estimate_copy_cell_bytes,
    estimate_event_copy_cell_bytes, estimate_event_null_cell_bytes, event_relayout_bound, from_field, relayout_event_column};
use {rtdb_storage_encoding::{logical::LogicalType, uri::UriParts}, rtdb_value::error::Result};

use crate::event::{EncodedEvent, PutColumn, event_size, invalid};
use rtdb_ipc::{funded::sole_grant, slice_rules::{LEG_TABLES, leg_spans}};
use super::batch_step::{copy_schema_bytes, rows_of, spill_column_cell_bound};
use super::cell_rules::{Whole, as_it_lies, walk_of, whole_cell};
use super::damaged_cell::{Taken, taken_cell};
use rtdb_storage_encoding::column_type::ColumnKind;

struct Source<'a> {
    field: &'a Field,
    array: &'a dyn Array,
    relayout: bool,
    /// Whether the copy has the type of this source, in the same layout.
    own_type: bool,
    picks: Vec<(usize, usize)>,
}

type Cell = Option<(usize, usize)>;
type Slots<'a> = BTreeMap<(*const Field, *const (dyn Array + 'a)), usize>;

pub(super) fn gather_column<E: EncodedEvent>(
    documents: &[&E], target: &Field, logical: &LogicalType, memory: Option<&Arc<MemoryBudget>>,
) -> Result<Option<ArrayRef>> {
    let present = documents.first().is_some_and(|doc| doc.put_column(target.name()).is_some());
    // Runs coalesce equal values across page boundaries, unlike a gather of run positions.
    if !columns_step::can_gather(present, logical.is_unencoded()) { return Ok(None); }
    let schema_bytes = schema_bound(target)?;
    let base = columns_step::plan_bytes(documents.len(), schema_bytes).ok_or_else(event_size)?;
    let _plan = match memory {
        Some(memory) => {
            let Some(plan) = memory.try_reserve(base) else { return Ok(None); };
            Some(plan)
        }
        None => None,
    };
    let Some((sources, cells)) = gather_sources(documents, target, logical, memory)? else { return Ok(None); };
    let mut scratch = Vec::new();
    let Some(aligned) = align_sources(&sources, target, memory, &mut scratch)? else { return Ok(None); };
    build_column(target, logical, memory, &sources, &aligned, &cells)
}

fn gather_sources<'a, E: EncodedEvent>(
    documents: &[&'a E], target: &Field, logical: &LogicalType, memory: Option<&Arc<MemoryBudget>>,
) -> Result<Option<(Vec<Source<'a>>, Vec<Cell>)>> {
    let mut slots = Slots::new();
    let mut sources = Vec::new();
    let mut cells = Vec::with_capacity(documents.len());
    for &document in documents {
        match document.put_column(target.name()) {
            Some(PutColumn::Absent) if columns_step::takes_absent(logical.nullable(), *logical == LogicalType::Nothing) => cells.push(None),
            Some(PutColumn::Stored(field, array, row)) => {
                let Some((slot, source)) = gather_row(
                    &mut slots, &mut sources, (field, array, row), target, logical, memory,
                )? else { return Ok(None); };
                let row = if source.relayout {
                    let position = source.picks.len();
                    source.picks.push((0, row));
                    position
                } else { row };
                cells.push(Some((slot, row)));
            }
            Some(PutColumn::Absent) | None => return Ok(None),
        }
    }
    Ok(Some((sources, cells)))
}

fn source_slot<'a>(
    slots: &mut Slots<'a>, sources: &mut Vec<Source<'a>>, field: &'a Field, array: &'a dyn Array,
    target: &Field, logical: &LogicalType, memory: Option<&Arc<MemoryBudget>>,
) -> Result<Option<usize>> {
    let key = (std::ptr::from_ref(field), std::ptr::from_ref(array));
    if let Some(&slot) = slots.get(&key) { return Ok(Some(slot)); }
    let _schema = match memory {
        Some(memory) => {
            let Some(schema) = memory.try_reserve(schema_bound(field)?) else { return Ok(None); };
            Some(schema)
        }
        None => None,
    };
    let stored = from_field(field)?;
    let (wants_nothing, holds_nothing) = (*logical == LogicalType::Nothing, stored == LogicalType::Nothing);
    let alike = field.data_type() == array.data_type();
    if !columns_step::source_fits(alike, wants_nothing, holds_nothing) || stored.unencoded().join(logical) != *logical {
        return Ok(None);
    }
    let (relayout, own_type) = columns_step::source_layout(
        field.data_type() == target.data_type(), field.metadata() == target.metadata(), stored == *logical);
    let slot = sources.len();
    sources.push(Source { field, array, relayout, own_type, picks: Vec::new() });
    slots.insert(key, slot);
    Ok(Some(slot))
}

fn gather_row<'s, 'a>(
    slots: &mut Slots<'a>, sources: &'s mut Vec<Source<'a>>, (field, array, row): (&'a Field, &'a dyn Array, usize),
    target: &Field, logical: &LogicalType, memory: Option<&Arc<MemoryBudget>>,
) -> Result<Option<(usize, &'s mut Source<'a>)>> {
    let Some(slot) = source_slot(slots, sources, field, array, target, logical, memory)? else { return Ok(None); };
    let Some(source) = sources.get_mut(slot) else { return Ok(None); };
    if !columns_step::source_row(row, array.len()) || (!logical.nullable() && array.is_null(row)) { return Ok(None); }
    let whole = valid_cell(field, array, row, true);
    let unread = !whole && source.own_type && rtdb_columnar::read_value_as(logical, field, array, row).is_err();
    if taken_cell(whole, source.own_type, unread) == Taken::Read { return Ok(None); }
    Ok(Some((slot, source)))
}

fn align_sources(
    sources: &[Source<'_>], target: &Field, memory: Option<&Arc<MemoryBudget>>, scratch: &mut Vec<Arc<MemoryReservation>>,
) -> Result<Option<Vec<Option<ArrayRef>>>> {
    let mut aligned = Vec::with_capacity(sources.len());
    for source in sources {
        if !source.relayout {
            aligned.push(None);
            continue;
        }
        let Some(array) = align_source(source, target, memory, scratch)? else { return Ok(None); };
        aligned.push(Some(array));
    }
    Ok(Some(aligned))
}

fn align_source(
    source: &Source<'_>, target: &Field, memory: Option<&Arc<MemoryBudget>>, scratch: &mut Vec<Arc<MemoryReservation>>,
) -> Result<Option<ArrayRef>> {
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
    relayout_source(selection, source.field, target, memory, scratch)
}

fn relayout_source(
    selection: ArrayRef, field: &Field, target: &Field, memory: Option<&Arc<MemoryBudget>>, scratch: &mut Vec<Arc<MemoryReservation>>,
) -> Result<Option<ArrayRef>> {
    if let Some(memory) = memory {
        let bound = event_relayout_bound(selection.as_ref(), field, target)?;
        let Some(charge) = memory.try_reserve(bound) else { return Ok(None); };
        scratch.push(charge);
    }
    let Ok((field, array)) = relayout_event_column(selection, field, target) else {
        return Ok(None);
    };
    if field.data_type() != target.data_type() {
        return Ok(None);
    }
    Ok(Some(array))
}

fn build_column(
    target: &Field, logical: &LogicalType, memory: Option<&Arc<MemoryBudget>>,
    sources: &[Source<'_>], aligned: &[Option<ArrayRef>], cells: &[Cell],
) -> Result<Option<ArrayRef>> {
    let mut arrays: Vec<&dyn Array> = sources.iter().zip(aligned)
        .map(|(source, aligned)| aligned.as_deref().unwrap_or(source.array)).collect();
    let empty;
    if arrays.is_empty() {
        empty = arrow_array::new_empty_array(target.data_type());
        arrays.push(empty.as_ref());
    }
    let build = || copy_or_lend(sources, aligned, &arrays, cells, memory);
    let Some(array) = fund_column(target, memory, &arrays, cells, build)? else { return Ok(None); };
    if !columns_step::takes_absent(logical.nullable(), *logical == LogicalType::Nothing) && array.logical_null_count() != 0 {
        return Ok(None);
    }
    Ok(Some(array))
}

fn copy_or_lend(
    sources: &[Source<'_>], aligned: &[Option<ArrayRef>], arrays: &[&dyn Array], cells: &[Cell], memory: Option<&Arc<MemoryBudget>>,
) -> Result<ArrayRef> {
    if let ([Some(array)], [source]) = (aligned, sources)
        && columns_step::covers_column(source.picks.len(), cells.len())
        && compact_event_layout(array.as_ref(), false, memory)
    {
        return Ok(Arc::clone(array));
    }
    copy_event_cells(arrays, cells)
}

fn fund_column(
    target: &Field, memory: Option<&Arc<MemoryBudget>>, arrays: &[&dyn Array], cells: &[Cell], build: impl FnOnce() -> Result<ArrayRef>,
) -> Result<Option<ArrayRef>> {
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
    Ok(Some(array))
}

/// Whether a copy of the column would write it as it lies.
fn compact_event_layout(array: &dyn Array, masked: bool, memory: Option<&Arc<MemoryBudget>>) -> bool {
    let Some(kind) = ColumnKind::of(array.data_type()) else { return false };
    let Some(below) = as_it_lies(walk_of(kind), masked, array.null_count() != 0) else { return false };
    compact_below(array, below, memory)
}

/// The same of the columns below one whose own type lies as a copy would write it.
fn compact_below(array: &dyn Array, below: bool, memory: Option<&Arc<MemoryBudget>>) -> bool {
    match array.data_type() {
        DataType::Union(fields, UnionMode::Dense) => compact_union(fields, array, below, memory),
        DataType::Struct(_) => array.as_struct().columns().iter()
            .all(|child| compact_event_layout(child.as_ref(), below, memory)),
        DataType::FixedSizeList(..) => compact_event_layout(array.as_fixed_size_list().values().as_ref(), below, memory),
        DataType::List(_) => compact_event_layout(array.as_list::<i32>().values().as_ref(), below, memory),
        DataType::Map(..) => {
            let entries = array.as_map().entries();
            columns_step::complete_keys(entries.column(0).logical_null_count()) && compact_event_layout(entries, below, memory)
        }
        _ => true,
    }
}

fn compact_union(fields: &UnionFields, array: &dyn Array, below: bool, memory: Option<&Arc<MemoryBudget>>) -> bool {
    // Without room for the tables of the legs the column is copied.
    let _tables = match memory.map(|memory| memory.try_reserve(LEG_TABLES)) { Some(None) => return false, tables => tables };
    let union = array.as_union();
    let Some((starts, ends)) = union.offsets().and_then(|places| leg_spans(union.type_ids(), places)) else { return false };
    starts.iter().all(|&start| start == 0) && fields.iter().all(|(id, _)| {
        let child = union.child(id);
        ends.get(id as usize) == Some(&child.len()) && compact_event_layout(child.as_ref(), below, memory)
    })
}

fn schema_bound(field: &Field) -> Result<usize> {
    copy_schema_bytes(field.size()).ok_or_else(event_size)
}

fn add_copy_bound(bytes: usize, cell: usize) -> Result<usize> {
    spill_column_cell_bound(bytes, cell).ok_or_else(event_size)
}

pub(super) fn valid_cell(field: &Field, array: &dyn Array, row: usize, bottom: bool) -> bool {
    let Some(kind) = ColumnKind::of(field.data_type()) else { return false };
    match whole_cell(kind, array.is_null(row), field.is_nullable(), bottom) {
        Whole::Yes => true,
        Whole::No => false,
        Whole::AsItsValues(_) => valid_values(field, array, row),
    }
}

/// Whether the values of a cell that is not null are whole.
fn valid_values(field: &Field, array: &dyn Array, row: usize) -> bool {
    match field.data_type() {
        DataType::Utf8 => valid_text(field, array, row),
        DataType::Union(fields, UnionMode::Dense) => valid_leg(fields, array, row),
        DataType::Struct(fields) => valid_struct(fields, array, row),
        DataType::List(item) => {
            let list = array.as_list::<i32>();
            valid_rows(item, list.values().as_ref(), list.value_offsets(), row)
        }
        DataType::FixedSizeList(item, size) => valid_fixed_list(field, item, *size, array, row),
        DataType::Map(entry, _) => {
            let map = array.as_map();
            valid_rows(entry, map.entries(), map.value_offsets(), row)
        }
        DataType::RunEndEncoded(ends, value) => valid_run(ends, value, array, row),
        _ => true,
    }
}

fn extension_of(field: &Field) -> Option<rtdb_columnar::ExtensionType> {
    field.metadata().get(EXTENSION_NAME_KEY).and_then(|name| rtdb_columnar::ExtensionType::from_name(name))
}

fn valid_text(field: &Field, array: &dyn Array, row: usize) -> bool {
    extension_of(field) != Some(rtdb_columnar::ExtensionType::Uri) || UriParts::parse(array.as_string::<i32>().value(row)).is_ok()
}

fn valid_leg(fields: &UnionFields, array: &dyn Array, row: usize) -> bool {
    let union = array.as_union();
    let tag = union.type_id(row);
    let Some((_, field)) = fields.iter().find(|(id, _)| *id == tag) else { return false };
    let child = union.child(tag).as_ref();
    let offset = union.value_offset(row);
    child.is_valid(offset) && valid_cell(field, child, offset, false)
}

fn valid_struct(fields: &Fields, array: &dyn Array, row: usize) -> bool {
    fields.iter().zip(array.as_struct().columns()).all(|(field, child)| valid_cell(field, child.as_ref(), row, true))
}

/// Whether each value that `offsets` give the list or the map at `row` is whole.
fn valid_rows(item: &Field, values: &dyn Array, offsets: &[i32], row: usize) -> bool {
    rows_of(offsets, row).is_some_and(|mut rows| rows.all(|index| valid_cell(item, values, index, false)))
}

fn valid_fixed_list(field: &Field, item: &Field, size: i32, array: &dyn Array, row: usize) -> bool {
    let Some((start, end)) = columns_step::fixed_span(row, size) else { return false };
    let values = array.as_fixed_size_list().values();
    if extension_of(field) == Some(rtdb_columnar::ExtensionType::TimestampTzRange) {
        return matches!(item.data_type(), DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some(zone)) if zone.as_ref() == "UTC")
            && values.is_valid(start) && values.is_valid(start + 1);
    }
    (start..end).all(|index| valid_cell(item, values.as_ref(), index, false))
}

fn valid_run(ends: &Field, value: &Field, array: &dyn Array, row: usize) -> bool {
    match ends.data_type() {
        DataType::Int16 => valid_run_value::<Int16Type>(value, array, row),
        DataType::Int32 => valid_run_value::<Int32Type>(value, array, row),
        DataType::Int64 => valid_run_value::<Int64Type>(value, array, row),
        _ => false,
    }
}

fn valid_run_value<T: RunEndIndexType>(value: &Field, array: &dyn Array, row: usize) -> bool {
    let runs = array.as_run::<T>();
    valid_cell(value, runs.values().as_ref(), runs.get_physical_index(row), false)
}
