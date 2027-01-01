#[path = "floats_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod floats_step;
use floats_step as step;

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, UnionArray, cast::AsArray};
use arrow_buffer::{NullBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, UnionFields, UnionMode};
use rtdb_budget::{allocation::allocation_overflow as overflow, memory::{MemoryBudget, MemoryReservation}};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::logical::LogicalType};

use crate::{ArrowCell, memory::sole_charge, union_legs::LegPicks};

pub fn canonical_float_field(field: &Field) -> bool {
    float_field(field) && unambiguous_field(field)
}

pub fn float_field(field: &Field) -> bool {
    if !step::bare_field(field.metadata().len()) { return false; }
    match field.data_type() {
        DataType::List(element) | DataType::FixedSizeList(element, _) => float_field(element),
        DataType::Union(fields, UnionMode::Dense) => fields.iter().all(|(_, field)| float_field(field)),
        other => float_scalar(other, field.is_nullable()),
    }
}

fn float_scalar(data_type: &DataType, nullable: bool) -> bool {
    step::float_leaf(matches!(data_type, DataType::Float32 | DataType::Float64), data_type == &DataType::Null, nullable)
}

fn unique_children(field: &Field, fields: &UnionFields) -> bool {
    unambiguous_union(field, fields) && fields.iter().all(|(_, child)| unambiguous_field(child))
}

pub fn unambiguous_field(field: &Field) -> bool {
    match field.data_type() {
        DataType::Union(fields, UnionMode::Dense) => unique_children(field, fields),
        DataType::List(child) | DataType::FixedSizeList(child, _) | DataType::Map(child, _)
        | DataType::RunEndEncoded(_, child) => unambiguous_field(child),
        DataType::Struct(fields) => fields.iter().all(|child| unambiguous_field(child)),
        _ => true,
    }
}

fn named_leg<'a>(logical: &'a LogicalType, child: &Field) -> Option<&'a LogicalType> {
    let LogicalType::Union(legs) = logical else { return None; };
    legs.iter().find(|leg| crate::leg_name(leg).is_ok_and(|name| name == *child.name()))
}

fn fits_type(logical: &LogicalType, physical: &LogicalType) -> bool {
    let exact = logical == physical;
    step::type_compatible(exact, !exact && logical.clone().maybe() == *physical)
}

fn compatible_union(cell: ArrowCell<'_>, fields: &UnionFields, logical: &LogicalType) -> Option<()> {
    let crate::parts::Leg { field, array, row, .. } = crate::parts::leg(fields, cell.array, cell.row).ok()?;
    compatible_leg(ArrowCell { field, array, row }, logical)
}

fn compatible_leg(cell: ArrowCell<'_>, union: &LogicalType) -> Option<()> {
    let physical = crate::from_field(cell.field).ok()?;
    let logical = match named_leg(union, cell.field) { Some(ty) => ty, None => &physical };
    if !fits_type(logical, &physical) { return None; }
    compatible(cell, logical)
}

fn compatible(cell: ArrowCell<'_>, logical: &LogicalType) -> Option<()> {
    if let DataType::Union(fields, UnionMode::Dense) = cell.field.data_type() {
        return compatible_union(cell, fields, logical);
    }
    compatible_plain(cell, logical)
}

fn compatible_plain(cell: ArrowCell<'_>, logical: &LogicalType) -> Option<()> {
    let physical = crate::from_field(cell.field).ok()?;
    if !fits_type(logical, &physical) { return None; }
    if cell.array.is_null(cell.row) { return Some(()); }
    compatible_children(cell, logical)
}

fn compatible_children(cell: ArrowCell<'_>, logical: &LogicalType) -> Option<()> {
    let logical = match logical { LogicalType::Maybe(inner) => inner.as_ref(), ty => ty };
    if let LogicalType::List { element, .. } = logical {
        let (field, array, range) = cell.sequence_range()?;
        for row in range { compatible(ArrowCell { field, array, row }, element)?; }
    }
    Some(())
}

pub fn compatible_float_cell(cell: ArrowCell<'_>, declared: Option<&LogicalType>) -> bool {
    if !float_field(cell.field) { return false; }
    let unambiguous = unambiguous_field(cell.field);
    if step::infer_layout(declared.is_none(), unambiguous) { return true; }
    let Ok(physical) = crate::from_field(cell.field) else { return false; };
    check_layout(cell, declared, &physical, unambiguous)
}

fn check_layout(cell: ArrowCell<'_>, declared: Option<&LogicalType>, physical: &LogicalType, unambiguous: bool) -> bool {
    if step::direct_layout(declared.map(|ty| ty == physical)) && unambiguous { return true; }
    let logical = match declared { Some(ty) => ty, None => physical };
    compatible(cell, logical).is_some()
}

pub fn unambiguous_union(field: &Field, children: &UnionFields) -> bool {
    let Ok(logical) = crate::from_field(field) else { return false; };
    let LogicalType::Union(_) = &logical else { return true; };
    children.iter().all(|(_, child)| leg_agrees(&logical, child))
}

fn leg_agrees(logical: &LogicalType, child: &Field) -> bool {
    named_leg(logical, child).is_none_or(|ty| crate::from_field(child).is_ok_and(|actual| fits_type(ty, &actual)))
}

pub fn copy_float_cells<'a>(
    target: &Field, cells: impl ExactSizeIterator<Item = Option<ArrowCell<'a>>>, memory: &Arc<MemoryBudget>,
) -> Result<(ArrayRef, Arc<MemoryReservation>)> {
    let base = step::copy_reservation(cells.len(), std::mem::size_of::<FloatCell<'_>>()).ok_or_else(overflow)?;
    let mut charge = memory.reserve(base)?;
    let mut picks = Vec::with_capacity(cells.len());
    for cell in cells {
        let cell_bytes = match cell {
            Some(cell) => crate::estimate_copy_cell_bytes(cell.field, cell.array, cell.row)?,
            None => crate::estimate_null_copy_cell_bytes(target)?,
        };
        let lease = sole_charge(&mut charge)?;
        lease.extend(crate::rows_only::cell_charge(0, cell_bytes).ok_or_else(overflow)?)?;
        picks.push(cell.map_or(FloatCell::Null, FloatCell::Arrow));
    }
    let array = gather_float_layout(target, &picks)?;
    drop(picks);
    sole_charge(&mut charge)?.settle_to(array.get_array_memory_size())?;
    Ok((array, charge))
}

#[derive(Clone, Copy)]
enum FloatCell<'a> {
    Arrow(ArrowCell<'a>),
    Null,
    Masked,
}

fn mismatch() -> Anomaly {
    Anomaly::from_code(crate::errors::ARRAY_LAYOUT, "Floating-point document cells disagree with their canonical layout")
}

fn visible(cell: FloatCell<'_>) -> Result<Option<ArrowCell<'_>>> {
    let FloatCell::Arrow(cell) = cell else { return Ok(None); };
    let cell = cell.physical()?;
    Ok((!cell.is_null()?).then_some(cell))
}

fn gather_float_layout(target: &Field, cells: &[FloatCell<'_>]) -> Result<ArrayRef> {
    use arrow_array::types::{Float32Type, Float64Type};
    match target.data_type() {
        DataType::Float32 => gather_primitive::<Float32Type>(target, cells),
        DataType::Float64 => gather_primitive::<Float64Type>(target, cells),
        _ => gather_nested(target, cells),
    }
}

fn gather_nested(target: &Field, cells: &[FloatCell<'_>]) -> Result<ArrayRef> {
    match target.data_type() {
        DataType::Null => gather_nulls(cells),
        DataType::Union(legs, UnionMode::Dense) => gather_union(legs, cells),
        DataType::List(item) | DataType::FixedSizeList(item, _) => gather_list(target, item, cells),
        _ => Err(mismatch()),
    }
}

fn gather_primitive<T: arrow_array::types::ArrowPrimitiveType>(target: &Field, cells: &[FloatCell<'_>]) -> Result<ArrayRef> {
    let values = cells.iter().map(|&cell| visible(cell)?.map(|cell| {
        if cell.field.data_type() != target.data_type() { return Err(mismatch()); }
        Ok(cell.array.as_primitive::<T>().value(cell.row))
    }).transpose()).collect::<Result<arrow_array::PrimitiveArray<T>>>()?;
    Ok(Arc::new(values))
}

fn gather_nulls(cells: &[FloatCell<'_>]) -> Result<ArrayRef> {
    for &cell in cells {
        if visible(cell)?.is_some() { return Err(mismatch()); }
    }
    Ok(Arc::new(arrow_array::NullArray::new(cells.len())))
}

fn matching_leg(source: Option<&DataType>, target: &DataType) -> bool {
    match (source, target) {
        (None, DataType::Null) => true,
        (Some(DataType::List(_)), DataType::List(_)) => true,
        (Some(DataType::FixedSizeList(_, a)), DataType::FixedSizeList(_, b)) => step::fixed_leg(*a, *b),
        (Some(source), target) => source == target,
        _ => false,
    }
}

fn target_id(legs: &UnionFields, input: FloatCell<'_>, cell: Option<ArrowCell<'_>>) -> Result<i8> {
    let (id, _) = if matches!(input, FloatCell::Masked) {
        legs.iter().next()
    } else {
        legs.iter().find(|(_, leg)| matching_leg(cell.map(|cell| cell.field.data_type()), leg.data_type()))
    }.ok_or_else(mismatch)?;
    Ok(id)
}

fn gather_union(legs: &UnionFields, cells: &[FloatCell<'_>]) -> Result<ArrayRef> {
    let mut groups = LegPicks::new(crate::parts::id_count(legs), cells.len());
    for &input in cells {
        let cell = visible(input)?;
        let id = target_id(legs, input, cell)?;
        let value = match cell { Some(cell) => FloatCell::Arrow(cell), None => input };
        if !groups.push(id, value) { return Err(overflow()); }
    }
    let (groups, tags, offsets) = groups.finish();
    let groups = crate::parts::by_leg(legs, groups);
    let children = legs.iter().zip(&groups).map(|((_, field), cells)| gather_float_layout(field, cells)).collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(UnionArray::try_new(legs.clone(), tags.into(), Some(offsets.into()), children)
        .map_err(crate::arrow_error)?))
}

fn width_of(field: &Field) -> Result<Option<usize>> {
    match field.data_type() {
        DataType::List(_) => Ok(None),
        DataType::FixedSizeList(_, width) => step::list_width(*width).map(Some).ok_or_else(mismatch),
        _ => Err(mismatch()),
    }
}

fn append_children<'a>(children: &mut Vec<FloatCell<'a>>, cell: Option<ArrowCell<'a>>, width: Option<usize>) -> Result<()> {
    if let Some(cell) = cell {
        if !step::same_layout(width_of(cell.field)?, width) { return Err(mismatch()); }
        let (field, array, range) = cell.sequence_range().ok_or_else(mismatch)?;
        children.extend(range.map(|row| FloatCell::Arrow(ArrowCell { field, array, row })));
    } else {
        children.extend(std::iter::repeat_n(FloatCell::Masked, step::masked_children(width)));
    }
    Ok(())
}

fn gather_list(target: &Field, item: &Field, cells: &[FloatCell<'_>]) -> Result<ArrayRef> {
    let width = width_of(target)?;
    let mut children = Vec::new();
    let mut end = 0;
    let mut offsets = vec![end];
    let mut valid = Vec::with_capacity(cells.len());
    for &cell in cells {
        let cell = visible(cell)?;
        valid.push(cell.is_some());
        append_children(&mut children, cell, width)?;
        if step::needs_offsets(width) {
            end = crate::values_funded::list_end(end, children.len()).map_err(|_| overflow())?;
            offsets.push(end);
        }
    }
    let values = gather_float_layout(item, &children)?;
    build_list(target, cells.len(), values, valid, offsets, width)
}

fn build_list(target: &Field, len: usize, values: ArrayRef, valid: Vec<bool>, offsets: Vec<i32>, width: Option<usize>) -> Result<ArrayRef> {
    let layout = arrow_array::new_empty_array(target.data_type()).to_data();
    let nulls = valid.iter().any(|valid| !valid).then(|| NullBuffer::from(valid));
    let mut data = layout.into_builder().len(len).nulls(nulls).child_data(vec![values.to_data()]);
    if step::needs_offsets(width) { data = data.buffers(vec![ScalarBuffer::from(offsets).into_inner()]); }
    Ok(arrow_array::make_array(data.build().map_err(crate::arrow_error)?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Float64Array, types::Float64Type};

    #[test]
    fn document_float_copy_preserves_values_bits_and_missing_cells() {
        let field = Field::new("x", DataType::Float64, true);
        let nan = 0x7ff8_0000_0000_0021;
        let values = Float64Array::from(vec![f64::from_bits(nan), -0.0]);
        let cells = [
            Some(ArrowCell { field: &field, array: &values, row: 1 }),
            None,
            Some(ArrowCell { field: &field, array: &values, row: 0 }),
        ];
        let (output, _memory) = copy_float_cells(&field, cells.into_iter(), &MemoryBudget::new(1 << 20)).unwrap();
        let values = output.as_primitive::<Float64Type>();
        assert_eq!(values.iter().map(|value| value.map(f64::to_bits)).collect::<Vec<_>>(),
            vec![Some((-0.0_f64).to_bits()), None, Some(nan)]);
    }
}
