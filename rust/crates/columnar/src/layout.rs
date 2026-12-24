use std::sync::Arc;

use arrow_array::{Array, ArrayRef, FixedSizeListArray, ListArray, MapArray, StructArray, UnionArray};
use arrow_schema::{DataType, Field as ArrowField, UnionMode};
use crate::copy_selected_cells;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::{logical::{LogicalType, ScalarType}, error::Result};

use crate::size_error;

pub fn can_interleave_layout(array: &dyn Array, include_fixed_lists_and_maps: bool) -> bool {
    if flat(array.data_type()) { return true; }
    if let (DataType::Union(legs, arrow_schema::UnionMode::Dense), Some(union)) =
        (array.data_type(), array.as_any().downcast_ref::<UnionArray>()) {
        return legs.iter().all(|(id, _)| can_interleave_layout(union.child(id).as_ref(), include_fixed_lists_and_maps));
    }
    if let Some(structs) = array.as_any().downcast_ref::<StructArray>() {
        return structs.columns().iter().all(|child| can_interleave_layout(child.as_ref(), include_fixed_lists_and_maps));
    }
    if let (DataType::List(field), Some(lists)) = (array.data_type(), array.as_any().downcast_ref::<ListArray>()) {
        return (field.is_nullable() || !lists.values().is_nullable()) && can_interleave_layout(lists.values().as_ref(), include_fixed_lists_and_maps);
    }
    if include_fixed_lists_and_maps {
        if let Some(lists) = array.as_any().downcast_ref::<FixedSizeListArray>() {
            return can_interleave_layout(lists.values().as_ref(), true);
        }
        if let Some(maps) = array.as_any().downcast_ref::<MapArray>() {
            return can_interleave_layout(maps.entries(), true);
        }
    }
    false
}

pub fn flat(data_type: &DataType) -> bool {
    scalar_layout(data_type) || matches!(data_type, DataType::Union(fields, arrow_schema::UnionMode::Dense) if fields.iter().all(|(_, field)| scalar_layout(field.data_type())))
}

/// Layouts with no child arrays, whose cells interleave without any validation that could reject them.
pub fn scalar_layout(data_type: &DataType) -> bool {
    data_type.is_primitive() || matches!(data_type, DataType::Boolean | DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary | DataType::FixedSizeBinary(_) | DataType::Null)
}

pub fn nested_layout(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Struct(_) | DataType::List(_) | DataType::FixedSizeList(_, _)
        | DataType::Map(_, _) | DataType::Union(_, _) | DataType::RunEndEncoded(_, _))
}

/// Where the elements of list `row` start and end: `None` past the last row.
pub(crate) fn offset_pair(offsets: &[i32], row: usize) -> Option<[i32; 2]> {
    offsets.get(row..)?.first_chunk().copied()
}

pub fn compact_arrow_rows(array: &dyn Array, field: &ArrowField, rows: impl Iterator<Item = usize> + Clone,
    memory: &Arc<MemoryBudget>) -> Result<(ArrayRef, Arc<MemoryReservation>)> {
    let base = field.size().checked_mul(8).and_then(|size| size.checked_add(4096)).ok_or_else(size_error)?;
    let bound = rows.clone().try_fold(base, |bytes, row| {
        crate::estimate_copy_cell_bytes(field, array, row)?.checked_mul(4)
            .and_then(|size| bytes.checked_add(size)).ok_or_else(size_error)
    })?;
    let mut reservation = memory.reserve(bound)?;
    let picks = rows.map(|row| (0, row)).collect::<Vec<_>>();
    let output = copy_selected_cells(&[array], &picks)?;
    let lease = crate::memory::sole_charge(&mut reservation)?;
    lease.settle_to(output.get_array_memory_size())?;
    Ok((output, reservation))
}

pub fn primitive_numeric(ty: &LogicalType) -> bool {
    match ty {
        LogicalType::Null => true,
        LogicalType::Scalar(ty) => matches!(ty,
            ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64 |
            ScalarType::F16 | ScalarType::F32 | ScalarType::F64),
        LogicalType::Maybe(ty) => primitive_numeric(ty),
        LogicalType::Union(legs) => legs.iter().all(primitive_numeric),
        _ => false,
    }
}

pub fn readable_numeric_union(field: &ArrowField) -> bool {
    let DataType::Union(legs, UnionMode::Dense) = field.data_type() else { return false; };
    rtdb_value::list_value::ListValue::supports_numeric_arrow(field) && legs.iter().all(|(_, leg)| {
        crate::from_field(leg).is_ok_and(|ty| {
            let ty = match &ty { LogicalType::Maybe(inner) => inner.as_ref(), _ => &ty };
            primitive_numeric(ty) && crate::leg_name(ty).is_ok_and(|name| name == *leg.name())
        })
    })
}

pub fn captured_list_child(field: &ArrowField) -> bool {
    crate::lendable_list_child(field) || readable_numeric_union(field)
        || (field.metadata().is_empty()
            && matches!(field.data_type(), DataType::List(child) if crate::lendable_list_child(child.as_ref())))
}

pub fn may_have_date64(ty: &LogicalType) -> bool {
    match ty {
        LogicalType::Scalar(ScalarType::DateMilli) => true,
        LogicalType::Maybe(value) | LogicalType::RunEndEncoded { value, .. } => may_have_date64(value),
        LogicalType::Union(legs) => legs.iter().any(may_have_date64),
        _ => false,
    }
}
