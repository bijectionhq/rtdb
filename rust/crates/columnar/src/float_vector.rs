use std::{ops::Range, sync::Arc};

use arrow_array::{
    Array, ArrayRef, Float32Array, Float64Array, NullArray, UnionArray,
    builder::{Float32Builder, Float64Builder},
    cast::AsArray,
    make_array, new_empty_array,
};
use arrow_buffer::{NullBufferBuilder, ScalarBuffer};
use arrow_schema::{DataType, Field, UnionFields, UnionMode};
use crate::{ArrowCell, copy_nullable_cells, estimate_copy_cell_bytes, estimate_null_copy_cell_bytes, from_field, leg_name};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use {rtdb_storage_encoding::{logical::{ListKind, LogicalType, ScalarType}, list_value::{ListValue, ListView}, value::Value}, rtdb_value::error::Result};

use crate::{Column, raw_cell::{self, Raw}, scalar_layout, size_error, union_legs::LegPicks, values_funded::list_end};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod float_vector_step;

#[derive(Clone)]
pub struct FloatVector<'a> {
    pub width: Option<i32>,
    values: FloatValues<'a>,
    pub range: Range<usize>,
}

#[derive(Clone)]
enum FloatValues<'a> {
    Packed(ListView<'a>),
    Selected { field: &'a Field, array: &'a dyn Array, element: LogicalType },
}

#[derive(Clone, Copy)]
enum Component {
    F32(f32),
    F64(f64),
    Null,
    /// A null in the leg of the floats of 32 bits. A copy keeps the leg, and never what lies under the null.
    MaskedF32,
    MaskedF64,
    Padding,
}

impl<'a> FloatVector<'a> {
    pub fn arrow(cell: ArrowCell<'a>, logical: &LogicalType) -> Option<Self> {
        let LogicalType::List { kind, element } = nonnull(logical) else { return None; };
        let (child, array, range) = cell.sequence_range()?;
        let width = sequence_width(kind, range.len())?;
        let packed = if vector_width(cell.field).is_some()
            && from_field(child).is_ok_and(|physical| physical == **element)
        {
            Self::packed(child, array, &range)
        } else {
            None
        };
        let values = if let Some(packed) = packed {
            FloatValues::Packed(packed)
        } else if range.clone().all(|row| Self::selected_component(child, array, row, element).is_some()) {
            FloatValues::Selected { field: child, array, element: *element.clone() }
        } else {
            return None;
        };
        Some(Self { width, values, range })
    }

    fn packed(child: &Field, array: &'a dyn Array, range: &Range<usize>) -> Option<ListView<'a>> {
        Some(match child.data_type() {
            DataType::Float32 => ListView::F32(array.as_any().downcast_ref::<Float32Array>()?),
            DataType::Float64 => ListView::F64(array.as_any().downcast_ref::<Float64Array>()?),
            DataType::Null if float_vector_step::empty_storage(child.is_nullable(), range.is_empty()) => ListView::Values(&[]),
            DataType::Union(..) => {
                if !ListValue::supports_numeric_arrow(child) && !unambiguous_children(child) {
                    return None;
                }
                ListView::Union(array.as_any().downcast_ref::<UnionArray>()?)
            }
            _ => return None,
        })
    }

    fn selected_component(field: &Field, array: &dyn Array, row: usize, element: &LogicalType) -> Option<Component> {
        let (cell, logical) = (ArrowCell { field, array, row }).logical_position(Some(element)).ok()?;
        if float_vector_step::component_null(cell.array.is_null(cell.row), logical == LogicalType::Null) {
            return Some(Component::Null);
        }
        match (nonnull(&logical), raw_cell::read(cell.array, cell.row).ok()??.1) {
            (LogicalType::Scalar(ScalarType::F32), Raw::F32(value)) => Some(Component::F32(value)),
            (LogicalType::Scalar(ScalarType::F64), Raw::F64(value)) => Some(Component::F64(value)),
            _ => None,
        }
    }

    pub fn value(value: &'a Value) -> Option<Self> {
        let (list, width) = match value {
            Value::List(list) => (list, None),
            Value::FixedSizeList(list) => (list, Some(i32::try_from(list.len()).ok()?)),
            _ => return None,
        };
        let values = list.view();
        if !float_values(values) {
            return None;
        }
        Some(Self {
            width,
            values: FloatValues::Packed(values),
            range: 0..values.len(),
        })
    }

    fn components(&self) -> impl Iterator<Item = Component> + '_ {
        self.range.clone().map(|row| self.component(row))
    }

    #[allow(clippy::expect_used, reason = "`arrow` read every one of these cells before it built the vector, and a component must not turn null.")]
    fn component(&self, row: usize) -> Component {
        let values = match &self.values {
            FloatValues::Packed(values) => *values,
            FloatValues::Selected { field, array, element } =>
                return Self::selected_component(field, *array, row, element).expect("Selected float components were checked"),
        };
        match values {
            ListView::F32(values) if values.is_valid(row) => Component::F32(values.value(row)),
            ListView::F64(values) if values.is_valid(row) => Component::F64(values.value(row)),
            ListView::Union(values) => union_component(values, row),
            ListView::Values(values) => value_component(values.get(row)),
            _ => Component::Null,
        }
    }

    pub fn float_component(&self, row: usize) -> Option<f64> {
        match self.component(row) {
            Component::F32(value) => Some(f64::from(value)),
            Component::F64(value) => Some(value),
            Component::Null | Component::MaskedF32 | Component::MaskedF64 | Component::Padding => None,
        }
    }
}

fn sequence_width(kind: &ListKind, length: usize) -> Option<Option<i32>> {
    match kind {
        ListKind::List => Some(None),
        ListKind::FixedSizeList(_) => i32::try_from(length).ok().map(Some),
        _ => None,
    }
}

fn value_component(value: Option<&Value>) -> Component {
    match value {
        Some(Value::F32(value)) => Component::F32(*value),
        Some(Value::F64(value)) => Component::F64(*value),
        _ => Component::Null,
    }
}

fn float_values(values: ListView<'_>) -> bool {
    values.is_float() || matches!(values, ListView::Values(values)
        if values.iter().all(|value| matches!(value, Value::Null | Value::F32(_) | Value::F64(_))))
}

#[allow(clippy::expect_used, reason = "`arrow` read every one of these cells before it built the vector, and a component must not turn null.")]
fn union_component(values: &UnionArray, row: usize) -> Component {
    let (id, offset) = crate::parts::union_row(values, row).expect("Float components name cells of their legs");
    let child = values.child(id).as_ref();
    match child.data_type() {
        DataType::Float32 if child.is_null(offset) => Component::MaskedF32,
        DataType::Float64 if child.is_null(offset) => Component::MaskedF64,
        DataType::Float32 => Component::F32(child.as_primitive::<arrow_array::types::Float32Type>().value(offset)),
        DataType::Float64 => Component::F64(child.as_primitive::<arrow_array::types::Float64Type>().value(offset)),
        _ => Component::Null,
    }
}

fn vector_width(field: &Field) -> Option<Option<i32>> {
    let width = list_width(field)?;
    match field.data_type() {
        DataType::List(child) | DataType::FixedSizeList(child, _) if float_elements(child) => Some(width),
        _ => None,
    }
}

fn list_width(field: &Field) -> Option<Option<i32>> {
    if field.extension_type_name().is_some() {
        return None;
    }
    match field.data_type() {
        DataType::List(_) => Some(None),
        DataType::FixedSizeList(_, width) => Some(Some(*width)),
        _ => None,
    }
}

fn float_elements(field: &Field) -> bool {
    field.extension_type_name().is_none()
        && match field.data_type() {
            DataType::Float32 | DataType::Float64 => true,
            DataType::Null => true,
            DataType::Union(children, UnionMode::Dense) => {
                children.iter().all(|(_, field)| match field.data_type() {
                    DataType::Float32 | DataType::Float64 => field.extension_type_name().is_none(),
                    DataType::Null => float_vector_step::float_null_leg(field.is_nullable(), field.extension_type_name().is_some()),
                    _ => false,
                })
            }
            _ => false,
        }
}

fn unambiguous_children(field: &Field) -> bool {
    let DataType::Union(fields, _) = field.data_type() else {
        return true;
    };
    let Ok(logical) = from_field(field) else {
        return false;
    };
    fields.iter().all(|(_, child)| {
        from_field(child)
            .is_ok_and(|physical| named_leg(&logical, child).is_none_or(|leg| *leg == physical))
    })
}

fn named_leg<'a>(logical: &'a LogicalType, child: &Field) -> Option<&'a LogicalType> {
    let LogicalType::Union(legs) = logical else {
        return None;
    };
    legs.iter()
        .find(|leg| leg_name(leg).is_ok_and(|name| &name == child.name()))
}

pub fn nonnull(logical: &LogicalType) -> &LogicalType {
    match logical {
        LogicalType::Maybe(inner) => inner,
        logical => logical,
    }
}

#[derive(Clone)]
enum OutputRow<'a> {
    Null,
    Padding,
    Vector(FloatVector<'a>, Option<(ArrowCell<'a>, LogicalType)>),
    Scalar(ArrowCell<'a>, ScalarType),
    Nested(ArrowCell<'a>, LogicalType),
}

fn output_row(cell: ArrowCell<'_>, logical: LogicalType) -> Option<OutputRow<'_>> {
    if logical == LogicalType::Null || cell.array.is_null(cell.row) {
        return Some(OutputRow::Null);
    }
    if let Some(vector) = FloatVector::arrow(cell, &logical) {
        return Some(OutputRow::Vector(vector, Some((cell, logical))));
    }
    let scalar = match (nonnull(&logical), cell.field.data_type()) {
        (LogicalType::Scalar(scalar), _) => scalar,
        (LogicalType::Struct(_), DataType::Struct(_))
        | (LogicalType::List { .. }, DataType::List(_) | DataType::FixedSizeList(_, _) | DataType::Map(_, _)) =>
            return Some(OutputRow::Nested(cell, logical)),
        _ => return None,
    };
    scalar_row(cell, scalar, &logical)
}

fn scalar_row<'a>(cell: ArrowCell<'a>, scalar: &ScalarType, logical: &LogicalType) -> Option<OutputRow<'a>> {
    if !cell.has_scalar_storage(scalar) { return None; }
    if *scalar == ScalarType::Uri {
        rtdb_storage_encoding::uri::UriParts::parse(cell.array.as_string::<i32>().value(cell.row)).ok()?;
    }
    let LogicalType::Scalar(mut scalar) = crate::execution_type(nonnull(logical)) else { return None; };
    if let (ScalarType::FixedSizeBinary(width), DataType::FixedSizeBinary(actual)) = (&mut scalar, cell.field.data_type()) {
        *width = *actual;
    }
    Some(OutputRow::Scalar(cell, scalar))
}

pub fn relayout<'a>(
    read: impl Fn(usize) -> Option<Option<(ArrowCell<'a>, LogicalType)>>,
    len: usize,
    field: &Field,
    memory: &Arc<MemoryBudget>,
) -> Result<Option<(ArrayRef, Arc<MemoryReservation>)>> {
    if !float_vector_step::supports_relayout(scalar_layout(field.data_type()), matches!(field.data_type(),
        DataType::Union(_, UnionMode::Dense) | DataType::Struct(_) | DataType::List(_) | DataType::FixedSizeList(_, _) | DataType::Map(_, _))) {
        return Ok(None);
    }
    let Some(mut scratch) = reserve_rows(field, len, memory)? else { return Ok(None); };
    let charge = crate::memory::sole_charge(&mut scratch)?;
    let Some(rows) = output_rows(read, len) else { return Ok(None); };
    let padding = estimate_null_copy_cell_bytes(field)?.checked_mul(4).ok_or_else(size_error)?;
    let Some(gather) = OutputGather::route(field, rows)? else { return Ok(None); };
    let buffers = gather.buffer_bytes(padding)?;
    if charge.extend(buffers).is_err() {
        return Ok(None);
    }
    let Some(array) = gather.finish()? else { return Ok(None); };
    charge.settle_to(array.get_array_memory_size())?;
    Ok(Some((array, scratch)))
}

fn reserve_rows(field: &Field, len: usize, memory: &Arc<MemoryBudget>) -> Result<Option<Arc<MemoryReservation>>> {
    let bound = field
        .size()
        .checked_mul(8)
        .and_then(|size| size.checked_add(4096))
        .ok_or_else(size_error)?;
    let Ok(mut scratch) = memory.reserve(bound) else { return Ok(None); };
    let charge = crate::memory::sole_charge(&mut scratch)?;
    let row_bytes = len
        .checked_mul(4 * std::mem::size_of::<OutputRow<'_>>())
        .ok_or_else(size_error)?;
    if charge.cover(bound.checked_add(row_bytes).ok_or_else(size_error)?).is_err() {
        return Ok(None);
    }
    Ok(Some(scratch))
}

fn output_rows<'a>(read: impl Fn(usize) -> Option<Option<(ArrowCell<'a>, LogicalType)>>, len: usize) -> Option<Vec<OutputRow<'a>>> {
    (0..len)
        .map(|index| match read(index)? {
            Some((cell, logical)) => output_row(cell, logical),
            None => Some(OutputRow::Null),
        })
        .collect::<Option<Vec<_>>>()
}

fn accepts_row(row: &OutputRow<'_>, position: usize, field: &Field) -> bool {
    match row {
        OutputRow::Vector(vector, _) => list_width(field) == Some(vector.width),
        OutputRow::Null => float_vector_step::null_target_leg(field.data_type() == &DataType::Null, field.is_nullable()),
        OutputRow::Padding => position == 0,
        OutputRow::Scalar(_, scalar) => scalar_leg(field, scalar),
        OutputRow::Nested(_, logical) => from_field(field).is_ok_and(|target|
            match (nonnull(logical), nonnull(&target)) {
                (LogicalType::Struct(_), LogicalType::Struct(_)) => true,
                (LogicalType::List { kind: source, .. }, LogicalType::List { kind: target, .. }) => source == target,
                _ => false,
            }),
    }
}

fn missing(row: &OutputRow<'_>, field: &Field) -> bool {
    float_vector_step::missing_row(matches!(row, OutputRow::Padding), matches!(row, OutputRow::Null), field.is_nullable())
}

enum OutputGather<'a, 'f> {
    Plain {
        field: &'f Field,
        rows: Vec<OutputRow<'a>>,
    },
    Union {
        fields: &'f UnionFields,
        ids: Vec<i8>,
        offsets: Vec<i32>,
        legs: Vec<Vec<OutputRow<'a>>>,
    },
}

impl<'a, 'f> OutputGather<'a, 'f> {
    fn route(field: &'f Field, rows: Vec<OutputRow<'a>>) -> Result<Option<Self>> {
        let DataType::Union(fields, UnionMode::Dense) = field.data_type() else {
            return Ok(Some(Self::Plain { field, rows }));
        };
        if rows.is_empty() {
            return Ok(Some(Self::Plain { field, rows }));
        }
        let mut legs = LegPicks::new(crate::parts::id_count(fields), rows.len());
        for row in rows {
            let leg = fields.iter().enumerate().find(|(position, (_, field))| accepts_row(&row, *position, field));
            let Some((_, (id, _))) = leg else { return Ok(None); };
            if !legs.push(id, row) { return Err(size_error()); }
        }
        let (legs, ids, offsets) = legs.finish();
        Ok(Some(Self::Union { fields, ids, offsets, legs: crate::parts::by_leg(fields, legs) }))
    }

    fn buffer_bytes(&self, padding: usize) -> Result<usize> {
        match self {
            Self::Plain { field, rows } => gather_buffer_bytes(field, rows, padding),
            Self::Union { fields, legs, .. } => fields.iter().zip(legs)
                .try_fold(0usize, |size, ((_, field), rows)| {
                    size.checked_add(gather_buffer_bytes(field, rows, padding)?).ok_or_else(size_error)
                }),
        }
    }

    fn finish(self) -> Result<Option<ArrayRef>> {
        let (fields, ids, offsets, legs) = match self {
            Self::Plain { field, rows } => return gather_plain(field, &rows),
            Self::Union { fields, ids, offsets, legs } => (fields, ids, offsets, legs),
        };
        let children = fields.iter().zip(legs)
            .map(|((_, field), rows)| {
                if field.data_type() == &DataType::Null {
                    Ok(Some(Arc::new(NullArray::new(rows.len())) as ArrayRef))
                } else {
                    gather(field, rows)
                }
            })
            .collect::<Result<Option<Vec<ArrayRef>>>>()?;
        let Some(children) = children else { return Ok(None); };
        Ok(UnionArray::try_new(fields.clone(), ids.into(), Some(offsets.into()), children)
            .ok()
            .map(|array| Arc::new(array) as ArrayRef))
    }
}

fn gather_buffer_bytes(field: &Field, rows: &[OutputRow<'_>], padding: usize) -> Result<usize> {
    let per_component = float_vector_step::component_bytes(uses_native_vectors(field, rows));
    rows.iter().try_fold(0usize, |size, row| {
        let bytes = match row {
            OutputRow::Vector(vector, _) => vector.range.len().checked_mul(per_component).ok_or_else(size_error)?,
            OutputRow::Null | OutputRow::Padding => padding,
            OutputRow::Scalar(cell, _) => estimate_copy_cell_bytes(cell.field, cell.array, cell.row)?
                .checked_mul(4)
                .ok_or_else(size_error)?,
            OutputRow::Nested(cell, _) => estimate_copy_cell_bytes(cell.field, cell.array, cell.row)?
                .checked_mul(4).and_then(|bytes| bytes.checked_add(padding)).ok_or_else(size_error)?,
        };
        size.checked_add(bytes).ok_or_else(size_error)
    })
}

fn gather(field: &Field, rows: Vec<OutputRow<'_>>) -> Result<Option<ArrayRef>> {
    let Some(gather) = OutputGather::route(field, rows)? else { return Ok(None); };
    gather.finish()
}

fn gather_plain(field: &Field, rows: &[OutputRow<'_>]) -> Result<Option<ArrayRef>> {
    if rows.is_empty() {
        return Ok(Some(new_empty_array(field.data_type())));
    }
    if field.data_type() == &DataType::Null {
        return Ok(rows.iter().all(|row| missing(row, field))
            .then(|| Arc::new(NullArray::new(rows.len())) as ArrayRef));
    }
    if scalar_layout(field.data_type()) {
        return gather_scalars(field, rows);
    }
    if let DataType::Struct(fields) = field.data_type() {
        return gather_struct(field, fields, rows);
    }
    if uses_native_vectors(field, rows) {
        return gather_vectors(field, rows);
    }
    gather_sequence(field, rows)
}

fn gather_scalars(field: &Field, rows: &[OutputRow<'_>]) -> Result<Option<ArrayRef>> {
    let mut converted = Vec::with_capacity(rows.len());
    let mut positions = Vec::with_capacity(rows.len());
    for row in rows {
        if missing(row, field) {
            positions.push(None);
            converted.push(None);
            continue;
        }
        let OutputRow::Scalar(cell, scalar) = row else {
            return Ok(None);
        };
        if !scalar_leg(field, scalar) {
            return Ok(None);
        }
        if cell.field.data_type() == field.data_type() {
            positions.push(Some((converted.len(), cell.row)));
            converted.push(None);
            continue;
        }
        let Some(array) = converted_scalar(*cell, field) else { return Ok(None); };
        positions.push(Some((converted.len(), 0)));
        converted.push(Some(array));
    }
    copy_scalars(field, rows, converted, positions)
}

fn converted_scalar(cell: ArrowCell<'_>, field: &Field) -> Option<ArrayRef> {
    if matches!(field.data_type(), DataType::FixedSizeBinary(_)) { return None; }
    let data = cell.array.slice(cell.row, 1).to_data().into_builder().data_type(field.data_type().clone()).build().ok()?;
    Some(make_array(data))
}

fn copy_scalars(field: &Field, rows: &[OutputRow<'_>], converted: Vec<Option<ArrayRef>>, positions: Vec<Option<(usize, usize)>>) -> Result<Option<ArrayRef>> {
    let empty = new_empty_array(field.data_type());
    let arrays = rows.iter().zip(&converted).map(|(row, converted)| match (row, converted) {
        (_, Some(converted)) => converted.as_ref(),
        (OutputRow::Scalar(cell, _), None) => cell.array,
        _ => empty.as_ref(),
    }).collect::<Vec<_>>();
    Ok(copy_nullable_cells(&arrays, &positions).ok())
}

fn struct_fields_fit(field: &Field, fields: &arrow_schema::Fields) -> bool {
    let DataType::Struct(source) = field.data_type() else { return false; };
    source.iter().all(|child| fields.find(child.name()).is_some())
}

fn struct_validity(field: &Field, fields: &arrow_schema::Fields, rows: &[OutputRow<'_>]) -> Option<NullBufferBuilder> {
    let mut valid = NullBufferBuilder::new(rows.len());
    for row in rows {
        if missing(row, field) {
            valid.append_null();
            continue;
        }
        let OutputRow::Nested(cell, logical) = row else { return None; };
        if !matches!(nonnull(logical), LogicalType::Struct(_)) || !struct_fields_fit(cell.field, fields) {
            return None;
        }
        valid.append_non_null();
    }
    Some(valid)
}

fn struct_child<'a>(row: &OutputRow<'a>, field: &Field) -> Option<OutputRow<'a>> {
    let OutputRow::Nested(cell, logical) = row else { return Some(OutputRow::Padding); };
    let LogicalType::Struct(types) = nonnull(logical) else { return None; };
    let DataType::Struct(source) = cell.field.data_type() else { return None; };
    let Some((index, child)) = source.find(field.name()) else { return Some(OutputRow::Null); };
    let child = ArrowCell { field: child, array: cell.array.as_struct().column(index).as_ref(), row: cell.row };
    child_row(child, types.get(field.name())?)
}

fn gather_struct(field: &Field, fields: &arrow_schema::Fields, rows: &[OutputRow<'_>]) -> Result<Option<ArrayRef>> {
    let Some(mut valid) = struct_validity(field, fields, rows) else { return Ok(None); };
    let mut arrays = Vec::with_capacity(fields.len());
    for field in fields {
        let rows = rows.iter().map(|row| struct_child(row, field)).collect::<Option<Vec<_>>>();
        let Some(rows) = rows else { return Ok(None); };
        let Some(array) = gather(field, rows)? else { return Ok(None); };
        arrays.push(array);
    }
    Ok(crate::build_struct_array(fields.clone(), &arrays, rows.len(), valid.finish()).ok())
}

fn child_row<'a>(cell: ArrowCell<'a>, logical: &LogicalType) -> Option<OutputRow<'a>> {
    if *logical == LogicalType::Nothing { return Some(OutputRow::Padding); }
    let (cell, logical) = cell.logical_position(Some(logical)).ok()?;
    output_row(cell, logical)
}

fn append_sequence<'a>(
    cell: ArrowCell<'a>, logical: &LogicalType, kind: &ListKind, width: Option<usize>, selections: &mut Vec<OutputRow<'a>>,
) -> Option<()> {
    let LogicalType::List { kind: source, element } = nonnull(logical) else { return None; };
    let (field, array, range) = cell.sequence_range()?;
    if !float_vector_step::sequence_matches(source == kind, width, range.len()) { return None; }
    for row in range {
        if **element == LogicalType::Nothing { return None; }
        let mut row = child_row(ArrowCell { field, array, row }, element)?;
        if *kind == ListKind::TimestampTzRange {
            let OutputRow::Scalar(_, scalar @ ScalarType::Timestamp { .. }) = &mut row else { return None; };
            *scalar = ScalarType::Timestamp {
                unit: rtdb_storage_encoding::logical::TimeUnit::Microsecond, timezone: Some("UTC".into()),
            };
        }
        selections.push(row);
    }
    Some(())
}

fn append_sequence_row<'a>(
    row: &OutputRow<'a>, field: &Field, kind: &ListKind, width: Option<usize>,
    selections: &mut Vec<OutputRow<'a>>, valid: &mut NullBufferBuilder,
) -> Option<()> {
    match row {
        OutputRow::Nested(cell, logical) | OutputRow::Vector(_, Some((cell, logical))) => {
            append_sequence(*cell, logical, kind, width, selections)?;
            valid.append_non_null();
        }
        row if missing(row, field) => {
            selections.extend(std::iter::repeat_n(OutputRow::Padding, width.unwrap_or(0)));
            valid.append_null();
        }
        _ => return None,
    }
    Some(())
}

fn sequence_layout(field: &Field) -> Option<(&Field, Option<usize>, ListKind)> {
    let (child, width) = match field.data_type() {
        DataType::List(child) | DataType::Map(child, _) => (child, None),
        DataType::FixedSizeList(child, width) => (child, Some(*width as usize)),
        _ => return None,
    };
    let logical = from_field(field).ok()?;
    let LogicalType::List { kind, .. } = nonnull(&logical) else { return None; };
    Some((child, width, kind.clone()))
}

fn gather_sequence(field: &Field, rows: &[OutputRow<'_>]) -> Result<Option<ArrayRef>> {
    let Some((child, width, kind)) = sequence_layout(field) else { return Ok(None); };
    let mut valid = NullBufferBuilder::new(rows.len());
    let mut selections = Vec::new();
    let mut end = 0;
    let mut offsets = vec![end];
    for row in rows {
        if append_sequence_row(row, field, &kind, width, &mut selections, &mut valid).is_none() { return Ok(None); }
        if width.is_none() {
            let Ok(next) = list_end(end, selections.len()) else { return Ok(None); };
            end = next;
            offsets.push(end);
        }
    }
    let Some(values) = gather(child, selections)? else { return Ok(None); };
    finish_sequence(field, rows.len(), width.is_none(), values, valid, offsets)
}

fn finish_sequence(field: &Field, len: usize, variable: bool, values: ArrayRef, mut valid: NullBufferBuilder, offsets: Vec<i32>) -> Result<Option<ArrayRef>> {
    if matches!(field.data_type(), DataType::Map(_, _))
        && !float_vector_step::valid_entries(values.null_count(), values.as_struct().column(0).logical_null_count())
    {
        return Ok(None);
    }
    let mut data = new_empty_array(field.data_type()).to_data().into_builder()
        .len(len).nulls(valid.finish()).child_data(vec![values.to_data()]);
    if variable {
        data = data.buffers(vec![ScalarBuffer::from(offsets).into_inner()]);
    }
    Ok(data.build().ok().map(make_array))
}

fn vector_masks(child: &Field, rows: &[OutputRow<'_>]) -> bool {
    matches!(child.data_type(), DataType::Union(_, UnionMode::Dense)) && rows.iter().any(masked_vector)
}

fn masked_vector(row: &OutputRow<'_>) -> bool {
    let OutputRow::Vector(vector, _) = row else { return false; };
    matches!(&vector.values, FloatValues::Packed(ListView::Union(_)))
        && vector.components().any(|value| matches!(value, Component::MaskedF32 | Component::MaskedF64))
}

fn compatible_mask(child: &Field, row: &OutputRow<'_>) -> bool {
    let OutputRow::Vector(vector, _) = row else { return true; };
    let FloatValues::Packed(ListView::Union(array)) = &vector.values else { return false; };
    let DataType::Union(fields, _) = child.data_type() else { return false; };
    array.data_type() == child.data_type()
        && fields.iter().all(|(_, field)| float_vector_step::mask_leg(field.data_type() == &DataType::Null, field.is_nullable()))
}

fn append_vector_count(row: &OutputRow<'_>, field: &Field, width: Option<i32>, count: &mut usize, validity: &mut NullBufferBuilder) -> Result<bool> {
    match row {
        OutputRow::Vector(vector, _) if vector.width == width => {
            *count = count.checked_add(vector.range.len()).ok_or_else(size_error)?;
            validity.append_non_null();
        }
        row if missing(row, field) => {
            *count = count.checked_add(float_vector_step::padding_width(width)).ok_or_else(size_error)?;
            validity.append_null();
        }
        _ => return Ok(false),
    }
    Ok(true)
}

fn vector_components<'a>(rows: &'a [OutputRow<'_>], width: Option<i32>, has_masks: bool) -> impl Iterator<Item = Component> + 'a {
    rows.iter().flat_map(move |row| {
        let vector = match row {
            OutputRow::Vector(vector, _) => Some(vector),
            _ => None,
        };
        let padding = if vector.is_none() {
            float_vector_step::padding_width(width)
        } else {
            0
        };
        vector
            .into_iter()
            .flat_map(FloatVector::components)
            .chain(std::iter::repeat_n(Component::Padding, padding))
    }).map(move |value| match value {
        Component::MaskedF32 | Component::MaskedF64 if !has_masks => Component::Null,
        value => value,
    })
}

fn gather_vectors(field: &Field, rows: &[OutputRow<'_>]) -> Result<Option<ArrayRef>> {
    let (child, width) = match field.data_type() {
        DataType::List(child) => (child, None),
        DataType::FixedSizeList(child, width) => (child, Some(*width)),
        _ => return Ok(None),
    };
    let has_masks = vector_masks(child, rows);
    if has_masks && rows.iter().any(|row| !compatible_mask(child, row)) {
        return Ok(None);
    }

    gather_vector_rows(field, rows, child, width, has_masks)
}

fn gather_vector_rows(
    field: &Field, rows: &[OutputRow<'_>], child: &Field, width: Option<i32>, has_masks: bool,
) -> Result<Option<ArrayRef>> {
    let mut validity = NullBufferBuilder::new(rows.len());
    let mut end = 0;
    let mut offsets = vec![end];
    let mut count = 0usize;
    for row in rows {
        if !append_vector_count(row, field, width, &mut count, &mut validity)? { return Ok(None); }
        if width.is_none() {
            end = list_end(end, count).map_err(|_| size_error())?;
            offsets.push(end);
        }
    }
    let components = vector_components(rows, width, has_masks);
    let Some(values) = gather_components(child, count, components)? else {
        return Ok(None);
    };
    finish_sequence(field, rows.len(), width.is_none(), values, validity, offsets)
}

fn scalar_leg(field: &Field, scalar: &ScalarType) -> bool {
    from_field(field).is_ok_and(|logical| nonnull(&logical) == &LogicalType::Scalar(scalar.clone()))
}

fn uses_native_vectors(field: &Field, rows: &[OutputRow<'_>]) -> bool {
    float_vector_step::native_vectors(vector_width(field).is_some(), rows.iter().any(|row| matches!(row, OutputRow::Nested(..))))
}

fn gather_components(
    field: &Field,
    count: usize,
    components: impl Iterator<Item = Component>,
) -> Result<Option<ArrayRef>> {
    if matches!(field.data_type(), DataType::Float32 | DataType::Float64) {
        return primitive_components(field, count, components);
    }
    Ok(match field.data_type() {
        DataType::Null => components
            .into_iter()
            .all(|value| matches!(value, Component::Null | Component::Padding))
            .then(|| Arc::new(NullArray::new(count)) as ArrayRef),
        DataType::Union(fields, UnionMode::Dense) => return union_components(fields, count, components),
        _ => None,
    })
}

fn primitive_components(field: &Field, count: usize, components: impl Iterator<Item = Component>) -> Result<Option<ArrayRef>> {
    macro_rules! primitive {
        ($builder:ty, $variant:ident) => {{
            let mut values = <$builder>::with_capacity(count);
            for value in components {
                match value {
                    Component::$variant(value) => values.append_value(value),
                    Component::Padding => values.append_null(),
                    Component::Null if field.is_nullable() => values.append_null(),
                    _ => return Ok(None),
                }
            }
            Some(Arc::new(values.finish()) as ArrayRef)
        }};
    }
    Ok(match field.data_type() {
        DataType::Float32 => primitive!(Float32Builder, F32),
        DataType::Float64 => primitive!(Float64Builder, F64),
        _ => None,
    })
}

fn component_id(fields: &UnionFields, ty: &DataType) -> Option<i8> {
    fields.iter().find_map(|(id, field)| (field.data_type() == ty).then_some(id))
}

fn union_components(fields: &UnionFields, count: usize, components: impl Iterator<Item = Component>) -> Result<Option<ArrayRef>> {
    let id_for = |ty: &DataType| component_id(fields, ty);
    let (f32_id, f64_id, null_id) = (
        id_for(&DataType::Float32),
        id_for(&DataType::Float64),
        id_for(&DataType::Null),
    );
    let padding_id = fields.iter().next().map(|(id, _)| id);
    let mut f32s = Float32Builder::with_capacity(0);
    let mut f64s = Float64Builder::with_capacity(0);
    let mut nulls = 0usize;
    let mut places = crate::UnionPlaces::new(crate::parts::id_count(fields));
    let mut ids = Vec::with_capacity(count);
    let mut offsets = Vec::with_capacity(count);
    for value in components {
        let Some(id) = append_component(value, &mut f32s, &mut f64s, &mut nulls, (f32_id, f64_id, null_id), padding_id) else {
            return Ok(None);
        };
        ids.push(id);
        offsets.push(places.place(id as usize).ok_or_else(size_error)?);
    }
    let f32s = Arc::new(f32s.finish()) as ArrayRef;
    let f64s = Arc::new(f64s.finish()) as ArrayRef;
    let children = component_children(fields, (f32_id, f64_id, null_id), f32s, f64s, nulls);
    Ok(UnionArray::try_new(fields.clone(), ids.into(), Some(offsets.into()), children)
        .ok().map(|array| Arc::new(array) as ArrayRef))
}

type ComponentIds = (Option<i8>, Option<i8>, Option<i8>);

fn append_component(
    value: Component, f32s: &mut Float32Builder, f64s: &mut Float64Builder, nulls: &mut usize,
    (f32_id, f64_id, null_id): ComponentIds, padding_id: Option<i8>,
) -> Option<i8> {
    match value {
        Component::F32(value) => { f32s.append_value(value); f32_id }
        Component::F64(value) => { f64s.append_value(value); f64_id }
        Component::MaskedF32 => { f32s.append_null(); f32_id }
        Component::MaskedF64 => { f64s.append_null(); f64_id }
        Component::Padding => append_padding(f32s, f64s, nulls, (f32_id, f64_id, null_id), padding_id),
        Component::Null => { *nulls += 1; null_id }
    }
}

fn append_padding(
    f32s: &mut Float32Builder, f64s: &mut Float64Builder, nulls: &mut usize,
    (f32_id, f64_id, null_id): ComponentIds, padding_id: Option<i8>,
) -> Option<i8> {
    if padding_id == f32_id {
        f32s.append_null();
        f32_id
    } else if padding_id == f64_id {
        f64s.append_null();
        f64_id
    } else {
        *nulls += 1;
        null_id
    }
}

fn component_children(fields: &UnionFields, (f32_id, f64_id, null_id): ComponentIds, f32s: ArrayRef, f64s: ArrayRef, nulls: usize) -> Vec<ArrayRef> {
    fields
        .iter()
        .map(|(id, field)| {
            if Some(id) == f32_id {
                Arc::clone(&f32s)
            } else if Some(id) == f64_id {
                Arc::clone(&f64s)
            } else if Some(id) == null_id {
                Arc::new(NullArray::new(nulls))
            } else {
                new_empty_array(field.data_type())
            }
        })
        .collect()
}

fn read_position(column: &Column, row: usize) -> Option<Option<(ArrowCell<'_>, LogicalType)>> {
    let Some((array, field, logical, row)) = column.arrow_cell(row)? else {
        return Some(None);
    };
    Some(Some(ArrowCell { array, field, row }.logical_position(logical).ok()?))
}

impl Column {
    pub fn relayout_floats(&self, len: usize, field: &Field, memory: &Arc<MemoryBudget>)
        -> Result<Option<(ArrayRef, Arc<MemoryReservation>)>> {
        relayout(|row| read_position(self, row), len, field, memory)
    }
}
