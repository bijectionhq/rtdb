use std::sync::Arc;

use arrow_array::{Array, ArrayRef, FixedSizeListArray, ListArray, MapArray, StructArray, UnionArray};
use arrow_schema::{DataType, Field as ArrowField, UnionMode};
use crate::{copy_selected_cells, scalar_layout};
use rtdb_storage_encoding::{column_type::ColumnKind, scalar_table::is_nested};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use {rtdb_storage_encoding::logical::{LogicalType, ScalarType}, rtdb_value::error::Result};

use crate::size_error;

#[path = "layout_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod layout_step;
use layout_step as step;

pub fn can_interleave_layout(array: &dyn Array, include_fixed_lists_and_maps: bool) -> bool {
    if flat(array.data_type()) { return true; }
    if let (DataType::Union(legs, arrow_schema::UnionMode::Dense), Some(union)) =
        (array.data_type(), array.as_any().downcast_ref::<UnionArray>()) {
        return legs.iter().all(|(id, _)| can_interleave_layout(union.child(id).as_ref(), include_fixed_lists_and_maps));
    }
    interleave_container(array, include_fixed_lists_and_maps)
}

fn interleave_container(array: &dyn Array, include_fixed_lists_and_maps: bool) -> bool {
    if let Some(structs) = array.as_any().downcast_ref::<StructArray>() {
        return structs.columns().iter().all(|child| can_interleave_layout(child.as_ref(), include_fixed_lists_and_maps));
    }
    interleave_list_or_map(array, include_fixed_lists_and_maps)
}

fn interleave_list_or_map(array: &dyn Array, include_fixed_lists_and_maps: bool) -> bool {
    if let (DataType::List(field), Some(lists)) = (array.data_type(), array.as_any().downcast_ref::<ListArray>()) {
        return step::list_nullability(field.is_nullable(), lists.values().is_nullable())
            && can_interleave_layout(lists.values().as_ref(), include_fixed_lists_and_maps);
    }
    include_fixed_lists_and_maps && interleave_fixed_or_map(array)
}

fn interleave_fixed_or_map(array: &dyn Array) -> bool {
    if let Some(lists) = array.as_any().downcast_ref::<FixedSizeListArray>() {
        return can_interleave_layout(lists.values().as_ref(), true);
    }
    if let Some(maps) = array.as_any().downcast_ref::<MapArray>() {
        return can_interleave_layout(maps.entries(), true);
    }
    false
}

pub fn flat(data_type: &DataType) -> bool {
    let dense = match data_type {
        DataType::Union(fields, UnionMode::Dense) => Some(fields.iter().all(|(_, field)| scalar_layout(field.data_type()))),
        _ => None,
    };
    step::flat_layout(scalar_layout(data_type), dense)
}

pub fn nested_layout(data_type: &DataType) -> bool {
    step::known_layout(ColumnKind::of(data_type).map(is_nested))
}

pub fn compact_arrow_rows(array: &dyn Array, field: &ArrowField, rows: impl Iterator<Item = usize> + Clone,
    memory: &Arc<MemoryBudget>) -> Result<(ArrayRef, Arc<MemoryReservation>)> {
    let base = crate::rows_only::base_charge(field.size(), 0).ok_or_else(size_error)?;
    let bound = rows.clone().try_fold(base, |bytes, row| {
        let cell = crate::estimate_copy_cell_bytes(field, array, row)?;
        crate::rows_only::cell_charge(bytes, cell).ok_or_else(size_error)
    })?;
    let mut reservation = memory.reserve(bound)?;
    let picks = rows.map(step::compact_pick).collect::<Vec<_>>();
    let output = copy_selected_cells(&[array], &picks)?;
    let lease = crate::memory::sole_charge(&mut reservation)?;
    lease.settle_to(output.get_array_memory_size())?;
    Ok((output, reservation))
}

pub fn primitive_numeric(ty: &LogicalType) -> bool {
    match ty {
        LogicalType::Null => true,
        LogicalType::Scalar(ty) => numeric_scalar_type(ty),
        LogicalType::Maybe(ty) => primitive_numeric(ty),
        LogicalType::Union(legs) => numeric_legs(legs),
        _ => false,
    }
}

fn numeric_legs(legs: &rtdb_storage_encoding::ordered::OrderedSet<LogicalType>) -> bool {
    legs.iter().all(primitive_numeric)
}

fn numeric_scalar_type(ty: &ScalarType) -> bool {
    step::numeric_scalar(
        matches!(ty, ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64),
        matches!(ty, ScalarType::F16 | ScalarType::F32 | ScalarType::F64),
    )
}

pub fn readable_numeric_union(field: &ArrowField) -> bool {
    let DataType::Union(legs, UnionMode::Dense) = field.data_type() else { return false; };
    rtdb_storage_encoding::list_value::ListValue::supports_numeric_arrow(field)
        && legs.iter().all(|(_, leg)| readable_leg(leg))
}

fn readable_leg(leg: &ArrowField) -> bool {
    crate::from_field(leg).is_ok_and(|ty| {
        let ty = match &ty { LogicalType::Maybe(inner) => inner.as_ref(), _ => &ty };
        let numeric = primitive_numeric(ty);
        let canonical = numeric.then(|| crate::leg_name(ty).is_ok_and(|name| name == *leg.name()));
        step::readable_leg(numeric, canonical)
    })
}

pub fn captured_list_child(field: &ArrowField) -> bool {
    let direct = crate::lendable_list_child(field);
    let numeric = !direct && readable_numeric_union(field);
    let nested = step::inspect_nested(direct, numeric) && nested_lendable(field);
    step::capture_child(direct, numeric, step::nested_list(field.metadata().len(), nested))
}

fn nested_lendable(field: &ArrowField) -> bool {
    matches!(field.data_type(), DataType::List(child) if crate::lendable_list_child(child.as_ref()))
}

pub fn may_have_date64(ty: &LogicalType) -> bool {
    match ty {
        LogicalType::Scalar(ScalarType::DateMilli) => true,
        LogicalType::Maybe(value) | LogicalType::RunEndEncoded { value, .. } => may_have_date64(value),
        LogicalType::Union(legs) => legs.iter().any(may_have_date64),
        _ => false,
    }
}
