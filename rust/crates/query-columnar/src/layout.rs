use std::sync::Arc;

use arrow_array::{Array, ArrayRef, FixedSizeListArray, ListArray, MapArray, StructArray, UnionArray};
use arrow_schema::{DataType, Field as ArrowField};
use rtdb_columnar::{MemoryBudget, MemoryReservation, copy_selected_cells};
use rtdb_types::Result;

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

pub fn compact_arrow_rows(array: &dyn Array, field: &ArrowField, rows: impl Iterator<Item = usize> + Clone,
    memory: &Arc<MemoryBudget>) -> Result<(ArrayRef, Arc<MemoryReservation>)> {
    let base = field.size().checked_mul(8).and_then(|size| size.checked_add(4096)).ok_or_else(size_error)?;
    let bound = rows.clone().try_fold(base, |bytes, row| {
        rtdb_columnar::estimate_copy_cell_bytes(field, array, row)?.checked_mul(4)
            .and_then(|size| bytes.checked_add(size)).ok_or_else(size_error)
    })?;
    let mut reservation = memory.reserve(bound)?;
    let picks = rows.map(|row| (0, row)).collect::<Vec<_>>();
    let output = copy_selected_cells(&[array], &picks)?;
    let lease = Arc::get_mut(&mut reservation).expect("A compact column owns its reservation");
    lease.shrink_to(output.get_array_memory_size())?;
    Ok((output, reservation))
}
