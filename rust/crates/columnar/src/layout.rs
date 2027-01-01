use std::{ops::Range, sync::Arc};

use arrow_array::{Array, ArrayRef, FixedSizeListArray, GenericByteArray, ListArray, MapArray, StructArray, UnionArray};
use arrow_array::types::{BinaryType, ByteArrayType, LargeBinaryType, LargeUtf8Type, Utf8Type};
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

/// Compact a range. Scalar output detaches even when the input is itself a slice of a larger allocation.
pub fn compact_arrow_rows(array: &dyn Array, field: &ArrowField, rows: Range<usize>,
    memory: &Arc<MemoryBudget>) -> Result<(ArrayRef, Arc<MemoryReservation>)> {
    let rows = crate::row_window::rows_below(&(0..array.len()), &rows)
        .ok_or_else(|| crate::invalid(crate::errors::ROW_INDEX, "Cell index exceeds array length"))?;
    if array.data_type() != field.data_type() { return Err(crate::parts::layout()); }
    let base = crate::rows_only::base_charge(field.size(), 0).ok_or_else(size_error)?;
    let mut reservation = memory.reserve(base)?;
    let lease = crate::memory::sole_charge(&mut reservation)?;
    let output = if scalar_layout(array.data_type()) {
        let view = array.slice(rows.start, rows.len());
        let held = scalar_range_bytes(view.as_ref())?;
        lease.cover(crate::rows_only::cell_charge(base, held).ok_or_else(size_error)?)?;
        crate::interleave::copy_rows(view.as_ref())?
    } else {
        let bound = rows.clone().try_fold(base, |bytes, row| {
            let cell = crate::estimate_copy_cell_bytes(field, array, row)?;
            crate::rows_only::cell_charge(bytes, cell).ok_or_else(size_error)
        })?;
        lease.cover(bound)?;
        let picks = rows.map(step::compact_pick).collect::<Vec<_>>();
        copy_selected_cells(&[array], &picks)?
    };
    lease.settle_to(output.get_array_memory_size())?;
    Ok((output, reservation))
}

fn scalar_range_bytes(view: &dyn Array) -> Result<usize> {
    match view.data_type() {
        DataType::Utf8 => byte_range_bytes::<Utf8Type>(view, crate::page::row_span),
        DataType::Binary => byte_range_bytes::<BinaryType>(view, crate::page::row_span),
        DataType::LargeUtf8 => byte_range_bytes::<LargeUtf8Type>(view, crate::page::long_row_span),
        DataType::LargeBinary => byte_range_bytes::<LargeBinaryType>(view, crate::page::long_row_span),
        _ => {
            let _ = crate::Cells::open(view)?;
            view.to_data().get_slice_memory_size().map_err(crate::arrow_error)
        }
    }
}

fn byte_range_bytes<T: ByteArrayType>(
    view: &dyn Array, span: impl Fn(&[T::Offset], usize, usize) -> Option<Range<usize>>,
) -> Result<usize> {
    let view = crate::parts::cast::<GenericByteArray<T>>(view)?;
    // Validate the offsets even for nulls. The range writer omits any bytes behind them.
    let offsets = crate::gather_step::scalar_offsets(view.len()).ok_or_else(size_error)?;
    let base = crate::rows_only::add_estimate(offsets, crate::gather_step::validity_bytes(view.len())).ok_or_else(size_error)?;
    (0..view.len()).try_fold(base, |bytes, row| {
        let range = span(view.value_offsets(), row, view.value_data().len()).ok_or_else(crate::parts::layout)?;
        crate::rows_only::add_estimate(bytes, if view.is_null(row) { 0 } else { range.len() }).ok_or_else(size_error)
    })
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

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{BooleanArray, FixedSizeBinaryArray, Int64Array, StringArray};
    use arrow_buffer::{Buffer, NullBuffer, OffsetBuffer};

    #[test]
    fn compacting_every_row_of_a_sliced_column_releases_the_original_allocation() {
        let source = Int64Array::from_iter_values(0..65_536);
        let view = source.slice(125, 1024);
        let field = ArrowField::new("x", DataType::Int64, false);
        let memory = MemoryBudget::new(48 << 10);
        let (output, charge) = compact_arrow_rows(&view, &field, 0..view.len(), &memory).unwrap();
        let copy = output.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(copy, &view);
        assert_ne!(copy.values().as_ptr(), view.values().as_ptr());
        assert_eq!(charge.bytes(), output.get_array_memory_size());
        assert!(memory.used_bytes() < 12 << 10);
        drop((output, charge));
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn scalar_ranges_drop_payloads_behind_nulls_and_check_both_ends() {
        let source = StringArray::new(OffsetBuffer::new(vec![0, 1, 2, 8, 9, 10].into()),
            Buffer::from(b"xaSECRETby"), Some(NullBuffer::from(vec![true, true, false, true, true])));
        let field = ArrowField::new("s", DataType::Utf8, true);
        let memory = MemoryBudget::new(1 << 20);
        let (output, charge) = compact_arrow_rows(&source, &field, 1..4, &memory).unwrap();
        let copy = output.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(copy.value_data(), b"ab");
        assert_eq!(copy.value_offsets(), &[0, 1, 1, 2]);
        assert!(copy.is_null(1));
        assert!(compact_arrow_rows(&source, &field, 4..6, &memory).is_err());
        assert!(compact_arrow_rows(&source, &ArrowField::new("s", DataType::Binary, true), 1..3, &memory).is_err());
        assert_eq!(memory.used_bytes(), charge.bytes());
    }

    #[test]
    fn compacting_bits_and_zero_width_values_preserves_the_logical_range() {
        let memory = MemoryBudget::new(1 << 20);
        let bits = BooleanArray::from(vec![Some(true), None, Some(false), Some(true), None]);
        let zero = FixedSizeBinaryArray::try_new_with_len(0, Buffer::from(Vec::<u8>::new()), None, 5).unwrap();
        for array in [&bits as &dyn Array, &zero] {
            let field = ArrowField::new("x", array.data_type().clone(), true);
            let (output, _charge) = compact_arrow_rows(array, &field, 1..4, &memory).unwrap();
            assert_eq!(output.len(), 3);
            assert_eq!(output.to_data(), array.slice(1, 3).to_data());
        }
        assert_eq!(memory.used_bytes(), 0);
    }
}
