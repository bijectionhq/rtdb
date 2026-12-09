use std::sync::Arc;

use arrow_array::{Array, ArrayRef, UnionArray, cast::AsArray};
use arrow_buffer::{NullBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, UnionMode};
use rtdb_budget::{allocation::allocation_overflow as overflow, memory::{MemoryBudget, MemoryReservation}};
use rtdb_value::{error::{Anomaly, Result}, logical::LogicalType};

use crate::ArrowCell;

pub fn canonical_float_field(field: &Field) -> bool {
    float_field(field) && unambiguous_field(field)
}

pub fn float_field(field: &Field) -> bool {
    field.metadata().is_empty() && match field.data_type() {
        DataType::List(element) | DataType::FixedSizeList(element, _) => float_field(element),
        DataType::Union(fields, UnionMode::Dense) => fields.iter().all(|(_, field)| float_field(field)),
        DataType::Float32 | DataType::Float64 => true,
        DataType::Null => field.is_nullable(),
        _ => false,
    }
}

pub fn unambiguous_field(field: &Field) -> bool {
    match field.data_type() {
        DataType::Union(fields, UnionMode::Dense) =>
            unambiguous_union(field, fields) && fields.iter().all(|(_, child)| unambiguous_field(child)),
        DataType::List(child) | DataType::FixedSizeList(child, _) | DataType::Map(child, _)
        | DataType::RunEndEncoded(_, child) => unambiguous_field(child),
        DataType::Struct(fields) => fields.iter().all(|child| unambiguous_field(child)),
        _ => true,
    }
}

pub fn compatible_float_cell(cell: ArrowCell<'_>, declared: Option<&LogicalType>) -> bool {
    fn compatible(cell: ArrowCell<'_>, logical: &LogicalType) -> Option<()> {
        let ArrowCell { field, array, row } = cell;
        if let DataType::Union(fields, UnionMode::Dense) = field.data_type() {
            let union = array.as_union();
            let tag = union.type_id(row);
            let (_, child) = fields.iter().find(|(id, _)| *id == tag)?;
            let physical = crate::from_field(child).ok()?;
            let named = match logical {
                LogicalType::Union(legs) => legs.iter().find(|leg| crate::leg_name(leg).is_ok_and(|name| name == *child.name())),
                _ => None,
            };
            let logical = named.unwrap_or(&physical);
            if *logical != physical && logical.clone().maybe() != physical { return None; }
            return compatible(ArrowCell { field: child, array: union.child(tag).as_ref(), row: union.value_offset(row) }, logical);
        }
        let physical = crate::from_field(field).ok()?;
        if *logical != physical && logical.clone().maybe() != physical { return None; }
        if array.is_null(row) { return Some(()); }
        let logical = match logical { LogicalType::Maybe(inner) => inner.as_ref(), ty => ty };
        if let LogicalType::List { element, .. } = logical {
            let (field, array, range) = cell.sequence_range()?;
            for row in range { compatible(ArrowCell { field, array, row }, element)?; }
        }
        Some(())
    }

    if !float_field(cell.field) { return false; }
    if declared.is_none() && unambiguous_field(cell.field) { return true; }
    let Ok(physical) = crate::from_field(cell.field) else { return false; };
    if declared.is_none_or(|declared| *declared == physical) && unambiguous_field(cell.field) { return true; }
    compatible(cell, declared.unwrap_or(&physical)).is_some()
}

pub fn unambiguous_union(field: &Field, children: &arrow_schema::UnionFields) -> bool {
    let Ok(logical) = crate::from_field(field) else { return false; };
    let LogicalType::Union(legs) = logical else { return true; };
    children.iter().all(|(_, child)| {
        let named = legs.iter().find(|leg| crate::leg_name(leg).is_ok_and(|name| name == *child.name()));
        named.is_none_or(|ty| crate::from_field(child).is_ok_and(|actual| actual == *ty || actual == ty.clone().maybe()))
    })
}

pub fn copy_float_cells<'a>(
    target: &Field, cells: impl ExactSizeIterator<Item = Option<ArrowCell<'a>>>, memory: &Arc<MemoryBudget>,
) -> Result<(ArrayRef, Arc<MemoryReservation>)> {
    let base = cells.len().checked_mul(std::mem::size_of::<FloatCell<'_>>()).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(overflow)?;
    let mut charge = memory.reserve(base)?;
    let mut picks = Vec::with_capacity(cells.len());
    for cell in cells {
        let cell_bytes = match cell {
            Some(cell) => crate::estimate_copy_cell_bytes(cell.field, cell.array, cell.row)?,
            None => crate::estimate_null_copy_cell_bytes(target)?,
        };
        let lease = Arc::get_mut(&mut charge).expect("The document column owns its reservation");
        let bound = cell_bytes.checked_mul(4).and_then(|cell| lease.bytes().checked_add(cell)).ok_or_else(overflow)?;
        lease.grow_to(bound)?;
        picks.push(cell.map_or(FloatCell::Null, FloatCell::Arrow));
    }
    let array = gather_float_layout(target, &picks, picks.len() > 128)?;
    drop(picks);
    Arc::get_mut(&mut charge).expect("The document column owns its reservation").shrink_to(array.get_array_memory_size())?;
    Ok((array, charge))
}

#[derive(Clone, Copy)]
enum FloatCell<'a> {
    Arrow(ArrowCell<'a>),
    Null,
    Masked,
}

fn gather_float_layout(target: &Field, cells: &[FloatCell<'_>], interleaved: bool) -> Result<ArrayRef> {
    use arrow_array::types::{Float32Type, Float64Type};

    fn visible(cell: FloatCell<'_>) -> Result<Option<ArrowCell<'_>>> {
        let FloatCell::Arrow(cell) = cell else { return Ok(None); };
        let cell = cell.physical()?;
        Ok((!cell.is_null()?).then_some(cell))
    }
    let mismatch = || Anomaly::from_code(crate::errors::ARRAY_LAYOUT, "Floating-point document cells disagree with their canonical layout");
    macro_rules! primitive {
        ($ty:ty) => {{
            let values = cells.iter().map(|&cell| visible(cell)?.map(|cell| {
                if cell.field.data_type() != target.data_type() { return Err(mismatch()); }
                Ok(cell.array.as_primitive::<$ty>().value(cell.row))
            }).transpose()).collect::<Result<arrow_array::PrimitiveArray<$ty>>>()?;
            Ok(Arc::new(values))
        }};
    }
    match target.data_type() {
        DataType::Float32 => primitive!(Float32Type),
        DataType::Float64 => primitive!(Float64Type),
        DataType::Null => {
            for &cell in cells {
                if visible(cell)?.is_some() { return Err(mismatch()); }
            }
            Ok(Arc::new(arrow_array::NullArray::new(cells.len())))
        }
        DataType::Union(legs, UnionMode::Dense) => {
            let mut groups = vec![Vec::new(); legs.len()];
            let mut tags = Vec::with_capacity(cells.len());
            let mut offsets = Vec::with_capacity(cells.len());
            for &input in cells {
                let cell = visible(input)?;
                let (index, (id, _)) = if matches!(input, FloatCell::Masked) {
                    // The row writer pads under the first leg within a chunk. Interleaving row-writer chunks uses the null leg.
                    let mut legs = legs.iter().enumerate();
                    let first = legs.next();
                    first.filter(|(_, (_, field))| !interleaved || field.data_type() == &DataType::Null)
                        .or_else(|| legs.find(|(_, (_, field))| field.data_type() == &DataType::Null))
                        .or(first)
                } else {
                    legs.iter().enumerate().find(|(_, (_, leg))| {
                        match (cell.map(|cell| cell.field.data_type()), leg.data_type()) {
                            (None, DataType::Null) => true,
                            (Some(DataType::List(_)), DataType::List(_)) => true,
                            (Some(DataType::FixedSizeList(_, a)), DataType::FixedSizeList(_, b)) => a == b,
                            (Some(source), target) => source == target,
                            _ => false,
                        }
                    })
                }.ok_or_else(mismatch)?;
                tags.push(id);
                offsets.push(i32::try_from(groups[index].len()).map_err(|_| overflow())?);
                groups[index].push(cell.map_or(input, FloatCell::Arrow));
            }
            let children = legs.iter().zip(&groups).map(|((_, field), cells)| gather_float_layout(field, cells, interleaved)).collect::<Result<Vec<_>>>()?;
            Ok(Arc::new(UnionArray::try_new(legs.clone(), tags.into(), Some(offsets.into()), children)
                .map_err(crate::arrow_error)?))
        }
        DataType::List(item) | DataType::FixedSizeList(item, _) => {
            let width = match target.data_type() {
                DataType::FixedSizeList(_, width) => Some(usize::try_from(*width).map_err(|_| mismatch())?),
                _ => None,
            };
            let mut children = Vec::new();
            let mut offsets = vec![0i32];
            let mut valid = Vec::with_capacity(cells.len());
            for &cell in cells {
                let cell = visible(cell)?;
                valid.push(cell.is_some());
                if let Some(cell) = cell {
                    let actual_width = match cell.field.data_type() {
                        DataType::List(_) => None,
                        DataType::FixedSizeList(_, width) => Some(usize::try_from(*width).map_err(|_| mismatch())?),
                        _ => return Err(mismatch()),
                    };
                    if width != actual_width { return Err(mismatch()); }
                    let (field, array, range) = cell.sequence_range().ok_or_else(mismatch)?;
                    children.extend(range.map(|row| FloatCell::Arrow(ArrowCell { field, array, row })));
                } else if let Some(width) = width {
                    children.extend(std::iter::repeat_n(FloatCell::Masked, width));
                }
                if width.is_none() {
                    offsets.push(i32::try_from(children.len()).map_err(|_| overflow())?);
                }
            }
            let values = gather_float_layout(item, &children, interleaved)?;
            let layout = arrow_array::new_empty_array(target.data_type()).to_data();
            let nulls = valid.iter().any(|valid| !valid).then(|| NullBuffer::from(valid));
            let mut data = layout.into_builder().len(cells.len()).nulls(nulls).child_data(vec![values.to_data()]);
            if width.is_none() { data = data.buffers(vec![ScalarBuffer::from(offsets).into_inner()]); }
            Ok(arrow_array::make_array(data.build().map_err(crate::arrow_error)?))
        }
        _ => Err(mismatch()),
    }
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
