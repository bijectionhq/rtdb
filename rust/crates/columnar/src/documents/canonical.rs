//! Whether a document cell or column already has the canonical layout the normaliser's gather paths select.
use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_schema::{DataType, Field, Fields, UnionFields, UnionMode};
use crate::{ArrowCell, arrow_relayout_bound, from_field, leg_name, relayout_arrow_column};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use {rtdb_storage_encoding::{logical::LogicalType, ordered::OrderedSet}, rtdb_value::error::Result};

#[path = "canonical_step.rs"]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod canonical_step;
use canonical_step as step;

pub fn selectable(field: &Field) -> bool { supported(field, false) }

fn supported(field: &Field, masked: bool) -> bool {
    field.extension_type_name() != Some(crate::ExtensionType::TimestampTzRange.name()) && supported_layout(field, masked)
}

fn supported_layout(field: &Field, masked: bool) -> bool {
    let covered = step::masks(masked, field.is_nullable());
    match field.data_type() {
        DataType::Struct(fields) => fields.iter().all(|child| supported(child, covered)),
        DataType::FixedSizeList(child, _) => supported(child, covered),
        DataType::List(child) | DataType::Map(child, _) => supported(child, false),
        _ => supported_encoding(field, masked),
    }
}

fn supported_encoding(field: &Field, masked: bool) -> bool {
    match field.data_type() {
        DataType::RunEndEncoded(_, child) => supported(child, masked),
        DataType::Union(fields, UnionMode::Dense) => supported_union(field, fields, masked),
        _ => true,
    }
}

fn supported_union(field: &Field, fields: &UnionFields, masked: bool) -> bool {
    // The row writer can choose a different union tag beneath a null parent.
    if masked { return false; }
    let Ok(LogicalType::Union(legs)) = from_field(field) else { return false; };
    let mut names = OrderedSet::with_capacity(fields.len());
    fields.iter().all(|(_, child)| supported_leg(child, &legs, &mut names))
}

fn supported_leg(child: &Field, legs: &OrderedSet<LogicalType>, names: &mut OrderedSet<String>) -> bool {
    let Ok(physical) = from_field(child) else { return false; };
    let Ok(name) = leg_name(&physical) else { return false; };
    step::leg_stays(names.insert(name), agrees_with_named(child, legs, &physical)) && supported(child, false)
}

/// Whether the leg that `child` is named after has the type `physical`. None where no leg has its name.
fn agrees_with_named(child: &Field, legs: &OrderedSet<LogicalType>, physical: &LogicalType) -> Option<bool> {
    legs.iter().find(|leg| leg_name(leg).is_ok_and(|name| name == *child.name())).map(|named| *named == *physical)
}

pub fn selectable_present_struct(field: &Field) -> bool {
    let DataType::Struct(children) = field.data_type() else { return false; };
    step::plain(field.metadata().is_empty(), field.is_nullable()) && children.iter().all(|child| selectable_present_child(child))
}

fn selectable_present_child(child: &Field) -> bool {
    leaf(child) || step::plain(child.metadata().is_empty(), joins_leaves(child)) && selectable(child)
}

fn joins_leaves(field: &Field) -> bool {
    matches!(field.data_type(), DataType::Union(legs, UnionMode::Dense) if legs.iter().all(|(_, leg)| leaf(leg)))
}

fn leaf(field: &Field) -> bool {
    step::plain(field.metadata().is_empty(),
        matches!(field.data_type(), DataType::Null | DataType::Boolean | DataType::Int64 | DataType::Utf8))
}

pub fn align(
    array: &ArrayRef, source: &Field, target: &Field, memory: &Arc<MemoryBudget>,
) -> Result<Option<(ArrayRef, Option<Arc<MemoryReservation>>)>> {
    if source.data_type() == target.data_type() { return Ok(Some((Arc::clone(array), None))); }
    if retags_undefined(source, target) { return Ok(None); }
    let mut scratch = memory.reserve(arrow_relayout_bound(array.as_ref(), source, target)?)?;
    let given = array;
    let Ok((field, array)) = relayout_arrow_column(Arc::clone(given), source, target) else { return Ok(None); };
    crate::memory::cover_built(&mut scratch, 0, array.as_ref(), &[given.as_ref()])?;
    Ok((field.data_type() == target.data_type()).then_some((array, Some(scratch))))
}

fn retags_undefined(source: &Field, target: &Field) -> bool {
    match (source.data_type(), target.data_type()) {
        (DataType::Null, DataType::Union(..)) => !source.is_nullable(),
        (DataType::Struct(from), DataType::Struct(to)) => retags_child(from, to),
        (DataType::List(from), DataType::List(to))
        | (DataType::FixedSizeList(from, _), DataType::FixedSizeList(to, _))
        | (DataType::Map(from, _), DataType::Map(to, _)) => retags_undefined(from, to),
        _ => retags_encoding(source, target),
    }
}

fn retags_encoding(source: &Field, target: &Field) -> bool {
    match (source.data_type(), target.data_type()) {
        (DataType::RunEndEncoded(_, value), _) => retags_undefined(value, target),
        (DataType::Union(from, UnionMode::Dense), DataType::Union(to, UnionMode::Dense)) => retags_leg(from, to),
        (_, DataType::Union(to, UnionMode::Dense)) => retags_value(source, to),
        _ => false,
    }
}

fn retags_child(from: &Fields, to: &Fields) -> bool {
    from.iter().any(|child| {
        to.iter().find(|field| field.name() == child.name()).is_some_and(|field| retags_undefined(child, field))
    })
}

fn retags_leg(from: &UnionFields, to: &UnionFields) -> bool {
    from.iter().any(|(_, child)| {
        let Ok(name) = from_field(child).and_then(|ty| leg_name(&ty)) else { return true; };
        retags_named(child, &name, to)
    })
}

/// A value that is no union takes one of the legs that its type can be written as.
fn retags_value(source: &Field, to: &UnionFields) -> bool {
    from_field(source).is_ok_and(|ty| {
        ty.legs().iter().any(|leg| leg_name(leg).is_ok_and(|name| retags_named(source, &name, to)))
    })
}

fn retags_named(source: &Field, name: &str, to: &UnionFields) -> bool {
    to.iter().find(|(_, field)| field.name() == name).is_some_and(|(_, field)| retags_undefined(source, field))
}

pub fn selectable_cell(cell: ArrowCell<'_>, packed_null_bytes: bool) -> bool {
    let Ok(physical) = cell.physical() else { return false; };
    if step::null_in_leg(holds_union(cell.field), physical.field.data_type() == &DataType::Null, physical.array.is_null(physical.row)) {
        return false;
    }
    if let Some(children) = physical.structure() {
        return children.into_iter().all(|child| selectable_cell(child, packed_null_bytes));
    }
    selectable_elements(physical, packed_null_bytes)
}

fn holds_union(field: &Field) -> bool {
    match field.data_type() {
        DataType::Union(..) => true,
        DataType::RunEndEncoded(_, value) => matches!(value.data_type(), DataType::Union(..)),
        _ => false,
    }
}

fn selectable_elements(physical: ArrowCell<'_>, packed_null_bytes: bool) -> bool {
    let Some((field, array, range)) = physical.sequence_range() else { return true; };
    let packed = step::inspect_packed(packed_null_bytes, is_list(physical),
        rtdb_storage_encoding::list_value::ListValue::supports_numeric_arrow(field));
    let map = matches!(physical.field.data_type(), DataType::Map(..));
    range.map(|row| ArrowCell { field, array, row }).all(|child| {
        selectable_child(child, map, packed, packed_null_bytes)
    })
}

fn selectable_child(child: ArrowCell<'_>, map: bool, packed: bool, packed_null_bytes: bool) -> bool {
    if map && step::refuses_key(key_is_null(child)) { return false; }
    if packed && !clean_packed_null(child) { return false; }
    selectable_cell(child, packed_null_bytes)
}

fn is_list(cell: ArrowCell<'_>) -> bool {
    matches!(cell.sequence_kind(), Some(rtdb_storage_encoding::logical::ListKind::List | rtdb_storage_encoding::logical::ListKind::FixedSizeList(_)))
}

/// Whether the key of a map entry is null. None where the entry has no key that can be read.
fn key_is_null(entry: ArrowCell<'_>) -> Option<bool> {
    entry.structure().and_then(|mut fields| fields.next()).and_then(|key| key.is_null().ok())
}

fn clean_packed_null(cell: ArrowCell<'_>) -> bool {
    let Ok(ArrowCell { field, array, row }) = cell.physical() else { return false; };
    if !array.is_null(row) { return true; }
    let Some(width) = field.data_type().primitive_width() else { return true; };
    zero_slot(array, row, width)
}

fn zero_slot(array: &dyn arrow_array::Array, row: usize, width: usize) -> bool {
    let data = array.to_data();
    let Some((start, end)) = step::value_window(row, data.offset(), width) else { return false; };
    // A single row-writer chunk can retain the original bytes of a packed numeric null.
    data.buffers().first().and_then(|values| values.as_slice().get(start..end)).is_some_and(step::zeroed)
}
