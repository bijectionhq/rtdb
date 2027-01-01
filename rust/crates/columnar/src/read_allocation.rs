use arrow_array::{Array, StructArray};
use arrow_schema::{DataType, Field, Fields, UnionMode};
use {rtdb_storage_encoding::{byte_sum::ByteSum, value::Value}, rtdb_value::error::{Anomaly, Result}};

use crate::{interleave::Padding, raw_cell::{self, Raw}};
use rtdb_storage_encoding::{column_type::ColumnKind, scalar_table::{carrier, has_scalar}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod allocation_step;
use allocation_step::{CellAdmission, CellCharge, Runs};

const CELL_BYTES: usize = 256 + 2 * std::mem::size_of::<Value>();

/// What an Arrow copy writes for a cell beside its payload, with room to spare: an offset, a validity bit, a union tag with
/// its offset, and the place of the cell among those selected.
const COPY_CELL_BYTES: usize = 32;

/// The place of one cell. A copy makes no value, so it takes the width of the cell and no more.
fn cell_bytes(ty: &DataType, copy: Option<Padding>) -> usize {
    if copy.is_some() { COPY_CELL_BYTES + ty.primitive_width().unwrap_or(0) } else { CELL_BYTES }
}

/// Bounds `read_value`'s temporary schema construction and owned result without allocating.
/// Only the selected cell, active union leg, and selected list offsets contribute value bytes.
/// Existing Arrow buffers retain their own reservations; sum this bound before reading multiple cells.
pub fn estimate_read_value_bytes(field: &Field, array: &dyn Array, row: usize) -> Result<usize> {
    if field.data_type() != array.data_type() { return Err(layout()); }
    add(estimate_read_schema_bytes(field)?, estimate_read_cell_bytes(field, array, row)?)
}

/// Temporary schema construction when several selected cells share one layout.
pub fn estimate_read_schema_bytes(field: &Field) -> Result<usize> {
    let (schema, depth) = schema_bytes(field, false)?;
    allocation_step::schema_total(schema, depth).ok_or_else(overflow)
}

/// Bounds the owned result of reading one cell through a `ColumnReader`, whose schema is derived once per column.
pub fn estimate_read_cell_bytes(field: &Field, array: &dyn Array, row: usize) -> Result<usize> {
    estimate_cell_bytes(field, array, row, None)
}

/// Bounds a cell copied by an Arrow selection and the placeholders used beneath null parents.
pub fn estimate_copy_cell_bytes(field: &Field, array: &dyn Array, row: usize) -> Result<usize> {
    estimate_cell_bytes(field, array, row, Some(Padding::Null))
}

/// Bounds a cell copied into a persisted event column.
pub fn estimate_event_copy_cell_bytes(field: &Field, array: &dyn Array, row: usize) -> Result<usize> {
    estimate_cell_bytes(field, array, row, Some(Padding::Event))
}

fn estimate_cell_bytes(field: &Field, array: &dyn Array, row: usize, copy: Option<Padding>) -> Result<usize> {
    admit_estimate(field, array, row, copy)?;
    if let Some(held) = crate::parts::held(field, array, row)? {
        return add(cell_bytes(&DataType::Null, copy), estimate_cell_bytes(held.field, held.array, held.row, copy)?);
    }
    match allocation_step::cell_charge(array.is_null(row), copy) {
        CellCharge::Null => Ok(CELL_BYTES),
        CellCharge::Pad(padding) => null_copy_bytes(field, padding),
        CellCharge::Payload => add(cell_bytes(field.data_type(), copy), value_bytes(field, array, row, copy)?),
    }
}

fn admit_estimate(field: &Field, array: &dyn Array, row: usize, copy: Option<Padding>) -> Result<()> {
    match allocation_step::admit_cell(row, array.len(), field.data_type() == array.data_type(), reads_nothing(field, copy)) {
        CellAdmission::Outside => return Err(Anomaly::from_code(crate::errors::ROW_INDEX, "Cell index exceeds array length")),
        CellAdmission::Mismatch => return Err(layout()),
        CellAdmission::Bottom => return Err(Anomaly::from_code(crate::errors::ZERO_LEG_READ, "The bottom type has no values to read")),
        CellAdmission::Inspect => Ok(()),
    }
}

fn reads_nothing(field: &Field, copy: Option<Padding>) -> bool {
    allocation_step::reads_nothing(field.data_type() == &DataType::Null, field.is_nullable(), copy.is_some())
}

/// What a cell that is not null takes beside its own place.
fn value_bytes(field: &Field, array: &dyn Array, row: usize, copy: Option<Padding>) -> Result<usize> {
    match field.data_type() {
        DataType::Timestamp(..) => Ok(fixed_payload(field.data_type(), copy)),
        DataType::Struct(fields) => struct_bytes(fields, array, row, copy),
        DataType::List(child) | DataType::FixedSizeList(child, _) => list_bytes(child, array, row, copy),
        DataType::Map(child, _) => map_bytes(child, array, row, copy),
        _ => raw_bytes(array, row, copy),
    }
}

fn list_bytes(child: &Field, array: &dyn Array, row: usize, copy: Option<Padding>) -> Result<usize> {
    let (values, span) = crate::parts::children(array, row)?;
    range(child, values, span.start, span.end, copy)
}

fn map_bytes(child: &Field, array: &dyn Array, row: usize, copy: Option<Padding>) -> Result<usize> {
    let (entries, span) = crate::parts::children(array, row)?;
    let cells = range(child, entries, span.start, span.end, copy)?;
    if copy.is_some() { Ok(cells) } else { add(cells, mul(span.len(), mul(std::mem::size_of::<Value>(), 4)?)?) }
}

fn zone_bytes(timezone: Option<&str>) -> usize { timezone.map_or(0, str::len) }

fn struct_bytes(fields: &Fields, array: &dyn Array, row: usize, copy: Option<Padding>) -> Result<usize> {
    let values = cast::<StructArray>(array)?;
    fields.iter().enumerate().try_fold(0, |bytes, (index, child)| {
        // Only a read makes a map with the names of the fields.
        let named = if copy.is_some() { 0 } else { allocation_step::field_bytes(map_node()?, child.name().len()).ok_or_else(overflow)? };
        add(add(bytes, named)?, field_value_bytes(child, values.column(index).as_ref(), row, copy)?)
    })
}

/// A field of the bottom type is an absent value, where a cell of it alone would be refused.
fn field_value_bytes(field: &Field, array: &dyn Array, row: usize, copy: Option<Padding>) -> Result<usize> {
    if reads_nothing(field, copy) { Ok(std::mem::size_of::<Value>()) } else { estimate_cell_bytes(field, array, row, copy) }
}

/// A selection writes a text once into room that it sizes first. A read, and a selection of views, may write it twice.
fn raw_bytes(array: &dyn Array, row: usize, copy: Option<Padding>) -> Result<usize> {
    let view = matches!(array.data_type(), DataType::Utf8View | DataType::BinaryView);
    let once = allocation_step::single_payload(copy.is_some(), view);
    payload_bytes(raw_cell::read(array, row)?.map(|(_, raw)| raw), once)
}

fn payload_bytes(raw: Option<Raw<'_>>, once: bool) -> Result<usize> {
    let payload = |length: usize| if once { Ok(length) } else { allocation_step::copied_bytes(length).ok_or_else(overflow) };
    match raw {
        Some(Raw::Text(text)) => payload(text.len()),
        Some(Raw::Bytes(bytes) | Raw::Fixed(bytes)) => payload(bytes.len()),
        Some(Raw::Coefficient { .. }) => Ok(64),
        _ => Ok(0),
    }
}

/// Bounds a typed null slot, including the placeholders in its fixed-width children.
pub fn estimate_null_copy_cell_bytes(field: &Field) -> Result<usize> {
    null_copy_bytes(field, Padding::Null)
}

/// Bounds an absent cell in a persisted event column.
pub fn estimate_event_null_cell_bytes(field: &Field) -> Result<usize> {
    null_copy_bytes(field, Padding::Event)
}

pub(crate) fn null_copy_bytes(field: &Field, padding: Padding) -> Result<usize> {
    let base = COPY_CELL_BYTES + field.data_type().primitive_width().map_or(0, |width| width);
    add(base, null_children_bytes(field, padding)?)
}

fn null_children_bytes(field: &Field, padding: Padding) -> Result<usize> {
    Ok(match field.data_type() {
        DataType::Struct(fields) => fields.iter().try_fold(0, |bytes, field| add(bytes, null_copy_bytes(field, padding.under_null_parent())?))?,
        DataType::FixedSizeList(child, count) => mul(allocation_step::count_of(*count).ok_or_else(layout)?, null_copy_bytes(child, padding.under_null_parent())?)?,
        DataType::FixedSizeBinary(width) => mul(allocation_step::count_of(*width).ok_or_else(layout)?, 2)?,
        _ => return encoded_null_bytes(field, padding),
    })
}

fn encoded_null_bytes(field: &Field, padding: Padding) -> Result<usize> {
    Ok(match field.data_type() {
        DataType::RunEndEncoded(_, values) => null_copy_bytes(values, padding)?,
        DataType::Union(fields, UnionMode::Dense) => {
            let (_, field) = padding.union_leg(fields).ok_or_else(layout)?;
            null_copy_bytes(field, padding)?
        }
        _ => 0,
    })
}

fn range(field: &Field, values: &dyn Array, start: usize, end: usize, copy: Option<Padding>) -> Result<usize> {
    let length = allocation_step::span_length(start, end, values.len()).ok_or_else(layout)?;
    let places = range_places(length, copy)?;
    if length == 0 { return Ok(places); }
    if field.data_type() != values.data_type() { return Err(layout()); }
    if allocation_step::fixed_range(field.data_type().primitive_width().is_some(), field.data_type() == &DataType::Boolean) {
        return add(places, fixed_range_bytes(field.data_type(), values, start, length, copy)?);
    }
    (start..end).try_fold(places, |bytes, row| add(bytes, estimate_cell_bytes(field, values, row, copy)?))
}

fn range_places(length: usize, copy: Option<Padding>) -> Result<usize> {
    if copy.is_some() { return Ok(0); }
    allocation_step::listed_bytes(length, 2 * std::mem::size_of::<Value>()).ok_or_else(overflow)
}

/// The cells of a type with one width. Only those that are there have a zone or a coefficient.
fn fixed_range_bytes(ty: &DataType, values: &dyn Array, start: usize, length: usize, copy: Option<Padding>) -> Result<usize> {
    let cells = mul(length, cell_bytes(ty, copy))?;
    let payload = fixed_payload(ty, copy);
    if payload == 0 { return Ok(cells); }
    let present = values.nulls().map_or(length, |nulls| nulls.inner().slice(start, length).count_set_bits());
    add(cells, mul(present, payload)?)
}

fn fixed_payload(ty: &DataType, copy: Option<Padding>) -> usize {
    match ty {
        DataType::Timestamp(_, zone) if copy.is_none() => zone_bytes(zone.as_deref()),
        DataType::Decimal32(..) | DataType::Decimal64(..) | DataType::Decimal128(..) | DataType::Decimal256(..) => 64,
        _ => 0,
    }
}

/// The bytes of a schema and its depth.
type Schema = (usize, usize);

/// The storage of a field with an extension is that of the extension.
fn extension_stands(field: &Field) -> Result<()> {
    let Some(extension) = field.metadata().get(crate::EXTENSION_NAME_KEY) else { return Ok(()); };
    let Some(kind) = crate::ExtensionType::from_name(extension) else {
        return Err(Anomaly::from_code(crate::errors::UNKNOWN_ARROW_EXTENSION, "Unknown Arrow extension"));
    };
    if ColumnKind::of(field.data_type()) != Some(carrier(kind)) { return Err(Anomaly::from_code(crate::errors::EXTENSION_STORAGE_TYPE, "Arrow storage type disagrees with extension")); }
    Ok(())
}

fn schema_bytes(field: &Field, in_union: bool) -> Result<Schema> {
    extension_stands(field)?;
    let own = (allocation_step::listed_bytes(field.name().len(), 4).ok_or_else(overflow)?, 1);
    match field.data_type() {
        DataType::Struct(fields) => struct_schema(own, fields, in_union),
        DataType::List(field) | DataType::FixedSizeList(field, _) => with_child(own, field, in_union),
        DataType::Map(field, _) => map_schema(own, field, in_union),
        _ => encoded_or_flat_schema(own, field, in_union),
    }
}

fn encoded_or_flat_schema(own: Schema, field: &Field, in_union: bool) -> Result<Schema> {
    match field.data_type() {
        DataType::Union(fields, UnionMode::Dense) => fields.iter().try_fold(own, |schema, (_, field)| with_child(schema, field, true)),
        DataType::RunEndEncoded(ends, values) => encoded_schema(own, field, ends, values, in_union),
        data_type => flat_schema(own, data_type),
    }
}

/// A schema with one more child.
fn with_child((bytes, depth): Schema, field: &Field, in_union: bool) -> Result<Schema> {
    let (size, nested) = schema_bytes(field, in_union)?;
    Ok((add(bytes, size)?, allocation_step::deeper(depth, nested).ok_or_else(overflow)?))
}

#[allow(clippy::indexing_slicing, reason = "fresh_field visits only indices before the enumerated field.")]
fn struct_schema(own: Schema, fields: &Fields, in_union: bool) -> Result<Schema> {
    fields.iter().enumerate().try_fold(own, |schema, (index, field)| {
        if !allocation_step::fresh_field(index, |previous| fields[previous].name() == field.name()) {
            return Err(Anomaly::from_code(crate::errors::DUPLICATE_STRUCT_FIELD, "Repeated struct field"));
        }
        with_child(schema, field, in_union)
    })
}

fn map_schema(own: Schema, field: &Field, in_union: bool) -> Result<Schema> {
    let DataType::Struct(fields) = field.data_type() else { return Err(layout()); };
    let [key, value] = fields.iter().as_slice() else { return Err(layout()); };
    if !allocation_step::entries_stand(field.is_nullable(), key.is_nullable(), key.name() == "key", value.name() == "value") { return Err(layout()); }
    with_child(own, field, in_union)
}

fn encoded_schema(own: Schema, field: &Field, ends: &Field, values: &Field, in_union: bool) -> Result<Schema> {
    if in_union { return Err(Anomaly::from_code(crate::errors::ENCODED_UNION_LEG, "Union legs must be plain at every depth")); }
    if !allocation_step::runs_stand(run_facts(field, ends, values)) { return Err(layout()); }
    with_child(with_child(own, ends, false)?, values, false)
}

fn run_facts(field: &Field, ends: &Field, values: &Field) -> Runs {
    Runs {
        nullable: field.is_nullable(),
        ends_nullable: ends.is_nullable(),
        ends_named: ends.name() == "run_ends",
        values_named: values.name() == "values",
        ends_count: matches!(ends.data_type(), DataType::Int16 | DataType::Int32 | DataType::Int64),
        values_nested: matches!(values.data_type(), DataType::Null | DataType::RunEndEncoded(_, _)),
    }
}

fn flat_schema((bytes, depth): Schema, data_type: &DataType) -> Result<Schema> {
    match data_type {
        DataType::Timestamp(_, timezone) => Ok((add(bytes, mul(zone_bytes(timezone.as_deref()), 4)?)?, depth)),
        ty if allocation_step::flat_admitted(*ty == DataType::Null, ColumnKind::of(ty).is_some_and(has_scalar)) => Ok((bytes, depth)),
        _ => Err(Anomaly::from_code(crate::errors::ARROW_TYPE, "Unsupported XTDB Arrow type")),
    }
}

fn cast<T: 'static>(array: &dyn Array) -> Result<&T> { array.as_any().downcast_ref().ok_or_else(layout) }
fn map_node() -> Result<usize> { ByteSum::of(std::mem::size_of::<Value>()).plus(std::mem::size_of::<String>()).times(16).plus(512).bytes_or(overflow) }
fn add(left: usize, right: usize) -> Result<usize> { ByteSum::of(left).plus(right).bytes_or(overflow) }
fn mul(left: usize, right: usize) -> Result<usize> { ByteSum::of(left).times(right).bytes_or(overflow) }
fn overflow() -> Anomaly { Anomaly::from_code(crate::errors::ALLOCATION_BOUND, "Arrow cell allocation bound exceeds address space") }
fn layout() -> Anomaly { Anomaly::from_code(crate::errors::ARRAY_LAYOUT, "Arrow array and logical field layout disagree") }

#[test]
fn hot_expression_list_bounds_match_component_charges() {
    use arrow_array::{Decimal128Array, Int64Array, TimestampMicrosecondArray};

    let arrays: [&dyn Array; 3] = [
        &Int64Array::from(vec![Some(9), None, Some(3), None, Some(4)]),
        &TimestampMicrosecondArray::from(vec![Some(9), None, Some(3), None, Some(4)]).with_timezone("Asia/Tokyo"),
        &Decimal128Array::from(vec![Some(9), None, Some(3), None, Some(4)]),
    ];
    for array in arrays {
        let field = Field::new("item", array.data_type().clone(), true);
        for array in [array.slice(0, array.len()), array.slice(1, 3)] {
            for padding in [None, Some(Padding::Null), Some(Padding::Event)] {
                for start in 0..=array.len() {
                    let end = array.len();
                    let overhead = if padding.is_some() { 0 } else { 256 + (end - start) * 2 * std::mem::size_of::<Value>() };
                    let component_bytes: usize = (start..end).map(|row| {
                        estimate_cell_bytes(&field, array.as_ref(), row, padding).unwrap()
                    }).sum();
                    assert_eq!(range(&field, array.as_ref(), start, end, padding).unwrap(), overhead + component_bytes);
                }
            }
        }
    }
}

#[test]
fn copying_a_null_fixed_list_skips_its_hidden_child_payload() {
    use std::sync::Arc;
    use arrow_array::{FixedSizeListArray, StringArray};

    let item = Arc::new(Field::new("$data$", DataType::Utf8, false));
    let text = "x".repeat(8192);
    let values = Arc::new(StringArray::from(vec![text.as_str()]));
    let array = FixedSizeListArray::try_new(item, 1, values, Some(arrow_buffer::NullBuffer::from(vec![false]))).unwrap();
    let field = Field::new("list", array.data_type().clone(), true);

    assert!(estimate_copy_cell_bytes(&field, &array, 0).unwrap() < text.len());
    let copied = crate::copy_selected_cells(&[&array], &[(0, 0)]).unwrap();
    let copied = cast::<FixedSizeListArray>(copied.as_ref()).unwrap();
    assert!(copied.is_null(0));
    let child = cast::<StringArray>(copied.values().as_ref()).unwrap();
    assert!(child.is_null(0));
    assert!(child.value_data().is_empty());
}

#[test]
fn a_copied_list_of_short_texts_is_charged_near_what_it_takes() {
    use arrow_array::{Array, builder::{BinaryBuilder, ListBuilder}};

    let mut lists = ListBuilder::new(BinaryBuilder::new());
    for list in 0..100u8 {
        for item in 0..200u8 { lists.values().append_value([[list; 16], [item; 16]].concat()); }
        lists.append(true);
    }
    let array = lists.finish();
    let field = Field::new("units", array.data_type().clone(), true);
    let bound: usize = (0..array.len()).map(|row| estimate_copy_cell_bytes(&field, &array, row).unwrap()).sum();
    let cells = (0..array.len()).map(|row| (0, row)).collect::<Vec<_>>();
    let copied = crate::copy_selected_cells(&[&array], &cells).unwrap().get_array_memory_size();
    assert!(copied <= bound && bound <= 3 * copied, "{copied} bytes were charged {bound}");
}
