use rtdb_storage_encoding::ordered::StructFields;
use std::{borrow::Cow, sync::Arc};

use arrow_array::{Array, ArrayRef, BinaryArray, FixedSizeBinaryArray, FixedSizeListArray, Float32Array, Float64Array, ListArray, MapArray, NullArray, StructArray, UnionArray, make_array};
use arrow_buffer::{BooleanBuffer, MutableBuffer, NullBuffer, ScalarBuffer};
use arrow_data::transform::MutableArrayData;
use arrow_schema::{DataType, Field, UnionMode};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{list_value::{ListBuilder, ListValue}, decimal_text::DecimalValue, logical::{IntervalUnit, ListKind, LogicalType, ScalarType}, period_relation::Period, value::Value}};

use crate::{EntityIdRef, cell_ranges::{CellRange, CellRanges}, entity_id::borrow_id_scalar, from_field, leg_name, parts::held_type, raw_cell::{self, Raw}, run_ends::{run_end16, run_end32, run_end64}, to_field, union_legs::LegPicks, values_step};

/// Whether values belong to a column type: joining a value's type into the column's leaves it unchanged.
/// Built once per column so that each value is checked against the type without re-deriving it.
pub(crate) struct Admission<'a> { plain: std::borrow::Cow<'a, LogicalType>, join_normal: bool }

impl<'a> Admission<'a> {
    pub(crate) fn new(logical: &'a LogicalType) -> Self {
        let plain = logical.as_unencoded();
        let join_normal = join_normal(&plain);
        Self { plain, join_normal }
    }

    pub(crate) fn accepts(&self, value: &Value) -> bool {
        let plain = self.plain.as_ref();
        if matches!(value, Value::Undefined) { return *plain == LogicalType::Nothing; }
        if self.join_normal { return covers(plain, value); }
        admits_type(plain, &value.logical_type())
    }
}

fn admits_type(plain: &LogicalType, actual: &LogicalType) -> bool {
    let maybe_match = matches!(plain, LogicalType::Maybe(inner)
        if values_step::maybe_accepts(inner.as_ref() == actual, *actual == LogicalType::Null));
    values_step::admission_fast_match(plain == actual, maybe_match, plain.join(actual) == *plain)
}

/// Whether `ty` is its own join: the canonical leg shape, one struct leg and one list leg per kind at every depth.
fn join_normal(ty: &LogicalType) -> bool {
    match ty {
        LogicalType::Nothing | LogicalType::Null | LogicalType::Scalar(_) => true,
        LogicalType::Maybe(inner) => join_normal_maybe(inner),
        LogicalType::RunEndEncoded { .. } => false,
        container => normal_container(container),
    }
}

fn normal_container(ty: &LogicalType) -> bool {
    match ty {
        LogicalType::List { element, .. } => join_normal(element),
        LogicalType::Struct(fields) => fields.values().all(join_normal),
        LogicalType::Union(legs) => join_normal_union(legs),
        _ => false,
    }
}

fn join_normal_maybe(inner: &LogicalType) -> bool {
    matches!(inner, LogicalType::Scalar(_) | LogicalType::List { .. } | LogicalType::Struct(_)) && join_normal(inner)
}

fn join_normal_union(legs: &rtdb_storage_encoding::ordered::OrderedSet<LogicalType>) -> bool {
    let non_null = legs.iter().filter(|leg| **leg != LogicalType::Null).count();
    if !values_step::union_non_null_leg_count_valid(non_null) { return false; }
    let mut structs = 0usize;
    let mut kinds = std::collections::BTreeSet::new();
    legs.iter().all(|leg| join_normal_union_leg(leg, &mut structs, &mut kinds))
}

fn join_normal_union_leg(
    leg: &LogicalType,
    structs: &mut usize,
    kinds: &mut std::collections::BTreeSet<ListKind>,
) -> bool {
    if leg.is_plain_leg() { return true; }
    unique_container(leg, structs, kinds) && normal_container(leg)
}

fn unique_container(
    leg: &LogicalType,
    structs: &mut usize,
    kinds: &mut std::collections::BTreeSet<ListKind>,
) -> bool {
    match leg {
        LogicalType::List { kind, .. } => kinds.insert(kind.clone()),
        LogicalType::Struct(_) => {
            *structs += 1;
            values_step::union_struct_count_valid(*structs)
        }
        _ => false,
    }
}

/// `plain.join(value.logical_type()) == plain` for a join-normal `plain`, without building the value's type.
fn covers(plain: &LogicalType, value: &Value) -> bool {
    match value {
        Value::Undefined => true,
        Value::Null => is_nullable_type(plain),
        present => covers_present(plain, present),
    }
}

fn covers_present(plain: &LogicalType, value: &Value) -> bool {
    match plain {
        LogicalType::Nothing => false,
        LogicalType::Maybe(inner) => covers_leg(inner, value),
        LogicalType::Union(legs) => legs.iter().any(|leg| covers_leg(leg, value)),
        leg => covers_leg(leg, value),
    }
}

fn is_nullable_type(ty: &LogicalType) -> bool {
    match ty {
        LogicalType::Null | LogicalType::Maybe(_) => true,
        LogicalType::Union(legs) => legs.contains(&LogicalType::Null),
        _ => false,
    }
}

fn covers_leg(leg: &LogicalType, value: &Value) -> bool {
    match value {
        Value::List(values) => covers_list_leg(leg, ListKind::List, values, value),
        Value::FixedSizeList(values) => {
            let kind = ListKind::FixedSizeList(values_step::fixed_size_list_len_i32(values.len()));
            covers_list_leg(leg, kind, values, value)
        }
        other => covers_non_list_leg(leg, other),
    }
}

fn covers_non_list_leg(leg: &LogicalType, value: &Value) -> bool {
    match value {
        Value::Set(values) => covers_set_leg(leg, values),
        Value::Map { entries, sorted } => covers_map_leg(leg, entries, *sorted),
        Value::Struct(values) => covers_struct_leg(leg, values),
        other => covers_scalar_or_fallback_leg(leg, other),
    }
}

fn covers_list_leg(leg: &LogicalType, kind: ListKind, values: &ListValue, whole: &Value) -> bool {
    let LogicalType::List { kind: expected, element } = leg else { return false; };
    if *expected != kind { return false; }
    covers_list_items(element, values, whole)
}

fn covers_list_items(element: &LogicalType, values: &ListValue, whole: &Value) -> bool {
    match values.view() {
        rtdb_storage_encoding::list_value::ListView::Values(items) => items.iter().all(|item| covers(element, item)),
        _ => matches!(whole.logical_type(), LogicalType::List { element: actual, .. } if element.join(&actual) == *element),
    }
}

fn covers_set_leg(leg: &LogicalType, values: &[Value]) -> bool {
    matches!(leg, LogicalType::List { kind, element } if *kind == ListKind::Set && values.iter().all(|v| covers(element, v)))
}

fn covers_map_leg(leg: &LogicalType, entries: &[(Value, Value)], sorted: bool) -> bool {
    let LogicalType::List { kind: ListKind::Map { sorted: expected }, element } = leg else { return false; };
    let LogicalType::Struct(fields) = element.as_ref() else { return false; };
    if *expected != sorted { return false; }
    covers_map_struct_fields(fields, entries)
}

fn covers_map_struct_fields(fields: &StructFields<LogicalType>, entries: &[(Value, Value)]) -> bool {
    let ok_fields = map_fields_allowed(fields);
    let (Some(key), Some(item)) = (fields.get("key"), fields.get("value")) else { return false; };
    ok_fields && entries.iter().all(|(k, v)| covers(key, k) && covers(item, v))
}

fn map_fields_allowed(fields: &StructFields<LogicalType>) -> bool {
    fields.iter().all(|(name, ty)| {
        values_step::map_field_allowed(name == "key", name == "value", is_nullable_type(ty))
    })
}

fn covers_struct_leg(leg: &LogicalType, values: &StructFields<Value>) -> bool {
    let LogicalType::Struct(fields) = leg else { return false; };
    if !struct_members_fit(fields, values) { return false; }
    fields.iter().all(|(name, ty)| values_step::struct_field_present(values.contains_key(name), is_nullable_type(ty)))
}

fn struct_members_fit(fields: &StructFields<LogicalType>, values: &StructFields<Value>) -> bool {
    values.iter().all(|(name, value)| fields.get(name).is_some_and(|ty| covers(ty, value)))
}

fn covers_scalar_or_fallback_leg(leg: &LogicalType, value: &Value) -> bool {
    match value.logical_type() {
        LogicalType::Scalar(actual) => matches!(leg, LogicalType::Scalar(scalar) if *scalar == actual),
        actual => leg.join(&actual) == *leg,
    }
}

/// Resolves a struct field's cell in its declared layout.
/// A missing bottom-typed field returns `Value::Undefined`.
/// Other missing fields return `Value::Null`.
pub fn struct_field_cell<'a>(fields: &'a StructFields<Value>, name: &str, logical: &LogicalType) -> &'a Value {
    fields.get(name).unwrap_or(match logical {
        LogicalType::Nothing => &Value::Undefined,
        _ => &Value::Null,
    })
}

/// Same as [`struct_field_cell`], checking `index` in O(1) before hashing `name` when documents
/// follow the batch schema's field order.
#[inline]
pub fn struct_field_cell_at<'a>(fields: &'a StructFields<Value>, index: usize, name: &str, logical: &LogicalType) -> &'a Value {
    if let Some((key, value)) = fields.get_index(index)
        && key.as_str() == name
    {
        return value;
    }
    struct_field_cell(fields, name, logical)
}

/// Constructs a list whose child layout may express nulls through a dense union.
pub fn build_list_array(item: Arc<Field>, offsets: ScalarBuffer<i32>, values: &ArrayRef, nulls: Option<NullBuffer>) -> Result<ArrayRef> {
    let length = values_step::list_length_from_offsets(offsets.len()).ok_or_else(layout_error)?;
    let data = arrow_data::ArrayData::builder(DataType::List(item)).len(length).nulls(nulls)
        .add_buffer(offsets.into_inner()).add_child_data(values.to_data()).build().map_err(super::arrow_error)?;
    Ok(make_array(data))
}

/// Reads a logical cell, expanding unions and run-end layouts by the declared field.
/// Reading bottom is a fault; slices retain their physical offset through Arrow's accessors.
pub fn read_value(field: &Field, array: &dyn Array, row: usize) -> Result<Value> {
    read_typed(&from_field(field)?, field, array, row)
}

/// Reads the cells of one column, deriving its logical type once rather than per cell as `read_value` does.
pub struct ColumnReader<'a> { field: &'a Field, logical: LogicalType }

impl<'a> ColumnReader<'a> {
    pub fn new(field: &'a Field) -> Result<Self> { Ok(Self { logical: from_field(field)?, field }) }
    pub fn read(&self, array: &dyn Array, row: usize) -> Result<Value> { read_typed(&self.logical, self.field, array, row) }
    pub(crate) fn read_allocation_bound(&self, array: &dyn Array, row: usize) -> Result<usize> {
        crate::estimate_read_cell_bytes(self.field, array, row)
    }
    pub fn logical(&self) -> &LogicalType { &self.logical }

    pub fn read_owned_entity_id<'b>(&self, array: &'b dyn Array, row: usize) -> Result<Option<EntityIdRef<'b>>> {
        read_selected(&self.logical, self.field, array, row, read_id::<false, true>)
    }

    /// Reads a raw entity ID, returning absence for a null cell.
    pub fn read_entity_id<'b>(&self, array: &'b dyn Array, row: usize) -> Result<Option<EntityIdRef<'b>>> {
        read_selected(&self.logical, self.field, array, row, read_id::<false, false>)
    }

    /// Borrows a supported raw ID. Other cells still require the caller's normal validation.
    pub fn borrow_entity_id<'b>(&self, array: &'b dyn Array, row: usize) -> Option<EntityIdRef<'b>> {
        read_selected(&self.logical, self.field, array, row, |logical, _, array, row| {
            Ok(if array.is_null(row) { None } else { borrow_id_scalar(logical, array, row, false, false) })
        }).ok().flatten()
    }
}

/// Borrows an entity ID with the same signed-integer interpretation as an execution value.
pub fn read_execution_entity_id_as<'a>(
    logical: Option<&LogicalType>, field: &Field, array: &'a dyn Array, row: usize,
) -> Result<Option<EntityIdRef<'a>>> {
    let derived;
    let logical = match logical {
        Some(logical) => logical,
        None => { derived = from_field(field)?; &derived }
    };
    read_selected(logical, field, array, row, read_id::<true, false>)
}

#[cfg(test)]
pub fn read_execution_owned_entity_id<'a>(field: &Field, array: &'a dyn Array, row: usize) -> Result<Option<EntityIdRef<'a>>> {
    read_selected(&from_field(field)?, field, array, row, read_id::<true, true>)
}

/// `read_value` for a caller that has derived `logical` from `field` once, for many cells of the column.
pub fn read_value_as(logical: &LogicalType, field: &Field, array: &dyn Array, row: usize) -> Result<Value> { read_typed(logical, field, array, row) }

/// Reads an execution type from a validated native Arrow field without changing its physical metadata.
pub fn execution_field_type(field: &Field) -> Result<LogicalType> {
    Ok(crate::execution::execution_type(&from_field(field)?))
}

/// Decodes one domain cell with opened-vector semantics; raw `read_value` remains lossless.
/// The caller reserves the same decoding bound required by `read_value` before calling.
/// `read_execution_value` for a caller that has derived `logical` from `field` once, for many cells of the column.
pub fn read_execution_value_as(logical: &LogicalType, field: &Field, array: &dyn Array, index: usize) -> Result<Value> {
    let mut value = read_value_as(logical, field, array, index)?;
    crate::execution::admit_execution_value(&mut value)?;
    Ok(value)
}

pub fn read_execution_value(field: &Field, array: &dyn Array, index: usize) -> Result<Value> {
    let mut value = read_value(field, array, index)?;
    crate::execution::admit_execution_value(&mut value)?;
    Ok(value)
}

/// `read_value` with the field's logical type already derived, so nested cells reuse their parent's types.
fn read_typed(logical: &LogicalType, field: &Field, array: &dyn Array, row: usize) -> Result<Value> {
    read_selected(logical, field, array, row, read)
}

fn read_selected<'a, T>(
    mut logical: &LogicalType, field: &Field, array: &'a dyn Array, row: usize,
    read_leaf: impl Fn(&LogicalType, &Field, &'a dyn Array, usize) -> Result<T> + Copy,
) -> Result<T> {
    check_read_position(logical, field, array, row)?;
    if let Some(held) = crate::parts::held(field, array, row)? {
        return read_selected(held_type(logical, &held)?.as_ref(), held.field, held.array, held.row, read_leaf);
    }
    if matches!(logical, LogicalType::Maybe(_)) && array.is_valid(row) {
        while let LogicalType::Maybe(inner) = logical {
            logical = inner.as_ref();
        }
        if *logical == LogicalType::Nothing {
            return Err(read_error(values_step::ReadFault::Bottom));
        }
    }
    read_leaf(logical, field, array, row)
}

fn same_data_type(a: &DataType, b: &DataType) -> bool {
    use values_step::shared_data_type;
    match (a, b) {
        (DataType::Struct(x), DataType::Struct(y))
            if shared_data_type(x.len() == y.len(), x.as_ptr() == y.as_ptr()) => true,
        (DataType::List(x), DataType::List(y)) | (DataType::LargeList(x), DataType::LargeList(y))
            if std::sync::Arc::ptr_eq(x, y) => true,
        (DataType::FixedSizeList(x, wx), DataType::FixedSizeList(y, wy))
            if shared_data_type(wx == wy, std::sync::Arc::ptr_eq(x, y)) => true,
        (DataType::Map(x, sx), DataType::Map(y, sy))
            if shared_data_type(sx == sy, std::sync::Arc::ptr_eq(x, y)) => true,
        (DataType::Union(x, mx), DataType::Union(y, my))
            if mx == my
                && x.len() == y.len()
                && x.iter().zip(y.iter()).all(|((tx, fx), (ty, fy))| {
                    shared_data_type(tx == ty, std::sync::Arc::ptr_eq(fx, fy))
                }) => true,
        _ => a == b,
    }
}

fn check_read_position(logical: &LogicalType, field: &Field, array: &dyn Array, row: usize) -> Result<()> {
    match values_step::read_fault(row, array.len(), same_data_type(field.data_type(), array.data_type()), *logical == LogicalType::Nothing) {
        Some(fault) => Err(read_error(fault)),
        None => Ok(()),
    }
}

fn read_error(fault: values_step::ReadFault) -> Anomaly {
    match fault {
        values_step::ReadFault::Row => Anomaly::from_code(crate::errors::ROW_INDEX, "Cell index exceeds array length"),
        values_step::ReadFault::Layout => layout_error(),
        values_step::ReadFault::Bottom => Anomaly::from_code(crate::errors::ZERO_LEG_READ, "The bottom type has no values to read"),
    }
}

fn read_id<'a, const EXECUTION: bool, const OWNED: bool>(
    logical: &LogicalType, field: &Field, array: &'a dyn Array, row: usize,
) -> Result<Option<EntityIdRef<'a>>> {
    if values_step::slot_is_null(array.is_null(row), *logical == LogicalType::Null) { return Ok(None); }
    if let Some(id) = borrow_id_scalar(logical, array, row, EXECUTION, OWNED) { return Ok(Some(id)); }
    reject_id::<EXECUTION>(logical, field, array, row)?;
    Err(crate::entity_id::invalid())
}

fn reject_id<const EXECUTION: bool>(logical: &LogicalType, field: &Field, array: &dyn Array, row: usize) -> Result<()> {
    match logical {
        LogicalType::Scalar(ScalarType::Binary) => { downcast::<BinaryArray>(array)?; }
        LogicalType::Scalar(ScalarType::FixedSizeBinary(_)) => { downcast::<FixedSizeBinaryArray>(array)?; }
        // A non-ID cell can still fail decoding before ID validation (for example, a malformed URI).
        _ => {
            let mut value = read(logical, field, array, row)?;
            if EXECUTION { crate::admit_execution_value(&mut value)?; }
            value.entity_id()?;
            return Err(layout_error());
        }
    }
    Ok(())
}

fn read(logical: &LogicalType, field: &Field, array: &dyn Array, row: usize) -> Result<Value> {
    if values_step::slot_is_null(array.is_null(row), *logical == LogicalType::Null) { return Ok(Value::Null); }
    match logical {
        LogicalType::Scalar(scalar) => read_scalar(scalar, array, row),
        container => read_container(container, field, array, row),
    }
}

fn read_container(logical: &LogicalType, field: &Field, array: &dyn Array, row: usize) -> Result<Value> {
    match logical {
        LogicalType::Struct(children) => read_struct(children, field, array, row),
        LogicalType::List { kind, element } => read_list(kind, element, field, array, row),
        _ => Err(layout_error()),
    }
}

fn read_struct(children: &StructFields<LogicalType>, field: &Field, array: &dyn Array, row: usize) -> Result<Value> {
    let array = downcast::<StructArray>(array)?;
    let DataType::Struct(fields) = field.data_type() else { return Err(layout_error()); };
    let mut values = StructFields::with_capacity(fields.len());
    for (i, child) in fields.iter().enumerate() {
        let child_type = children
            .get_index(i)
            .filter(|(name, _)| *name == child.name())
            .map(|(_, ty)| ty)
            .or_else(|| children.get(child.name()))
            .ok_or_else(layout_error)?;
        let value = if *child_type == LogicalType::Nothing { Value::Undefined }
            else { read_typed(child_type, child, array.column(i).as_ref(), row)? };
        values.insert(child.name().clone(), value);
    }
    Ok(Value::Struct(values))
}

fn read_scalar(scalar: &ScalarType, array: &dyn Array, row: usize) -> Result<Value> {
    match (scalar, array.data_type()) {
        (ScalarType::Binary, DataType::Binary) => {
            return Ok(Value::Binary(crate::parts::bytes::<arrow_array::types::BinaryType>(array, row)?.to_vec()));
        }
        (ScalarType::Utf8, DataType::Utf8) => {
            let strings = crate::parts::cast::<arrow_array::StringArray>(array)?;
            crate::parts::bytes::<arrow_array::types::Utf8Type>(array, row)?;
            return Ok(Value::Utf8(strings.value(row).to_owned()));
        }
        (ScalarType::FixedSizeBinary(width), DataType::FixedSizeBinary(actual)) if actual == width => {
            return Ok(Value::FixedSizeBinary(crate::parts::fixed_bytes(array, row)?.to_vec()));
        }
        (ScalarType::I64, DataType::Int64) => {
            let ints = crate::parts::cast::<arrow_array::Int64Array>(array)?;
            let page = crate::parts::page(ints)?;
            return Ok(Value::I64(page.get(row).ok_or_else(layout_error)?.ok_or_else(layout_error)?));
        }
        (ScalarType::F64, DataType::Float64) => {
            let floats = crate::parts::cast::<arrow_array::Float64Array>(array)?;
            let page = crate::parts::page(floats)?;
            return Ok(Value::F64(page.get(row).ok_or_else(layout_error)?.ok_or_else(layout_error)?));
        }
        (ScalarType::Bool, DataType::Boolean) => {
            let bools = crate::parts::cast::<arrow_array::BooleanArray>(array)?;
            let bits = crate::parts::bits(bools.values())?;
            if let Some(valid) = crate::parts::valid(bools.nulls())?
                && !valid.get(row).ok_or_else(layout_error)?
            {
                return Err(layout_error());
            }
            return Ok(Value::Bool(bits.get(row).ok_or_else(layout_error)?));
        }
        (
            ScalarType::Timestamp { unit: rtdb_storage_encoding::logical::TimeUnit::Microsecond, timezone },
            DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, tz),
        ) if tz.as_deref() == timezone.as_deref() => {
            let ts = crate::parts::cast::<arrow_array::TimestampMicrosecondArray>(array)?;
            let page = crate::parts::page(ts)?;
            let value = page.get(row).ok_or_else(layout_error)?.ok_or_else(layout_error)?;
            return Value::timestamp(value, rtdb_storage_encoding::logical::TimeUnit::Microsecond, timezone.clone());
        }
        _ => {}
    }
    if let ScalarType::Decimal { bit_width, .. } = scalar && !values_step::decimal_bit_width_valid(*bit_width) {
        return Err(decimal_width());
    }
    if !crate::schema::scalar_reader_accepts(scalar, array.data_type()) { return Err(layout_error()); }
    let (_, raw) = raw_cell::read(array, row)?.ok_or_else(layout_error)?;
    decode_scalar(scalar, raw)
}

fn decode_scalar(scalar: &ScalarType, raw: Raw<'_>) -> Result<Value> {
    if let Some(value) = decode_numeric_scalar(scalar, &raw) { return Ok(value); }
    if let Some(value) = decode_temporal_scalar(scalar, &raw)? { return Ok(value); }
    decode_bytes_or_text_scalar(scalar, raw)
}

fn decode_numeric_scalar(scalar: &ScalarType, raw: &Raw<'_>) -> Option<Value> {
    if let (ScalarType::Bool, Raw::Bool(v)) = (scalar, raw) { return Some(Value::Bool(*v)); }
    if let Some(v) = decode_signed_int_scalar(scalar, raw) { return Some(v); }
    if let Some(v) = decode_unsigned_int_scalar(scalar, raw) { return Some(v); }
    decode_float_or_oid_scalar(scalar, raw)
}

fn decode_signed_int_scalar(scalar: &ScalarType, raw: &Raw<'_>) -> Option<Value> {
    use ScalarType::*;
    match (scalar, raw) {
        (I8, Raw::I8(v)) => Some(Value::I8(*v)),
        (I16, Raw::I16(v)) => Some(Value::I16(*v)),
        (I32, Raw::I32(v)) => Some(Value::I32(*v)),
        (I64, Raw::I64(v)) => Some(Value::I64(*v)),
        _ => None,
    }
}

fn decode_unsigned_int_scalar(scalar: &ScalarType, raw: &Raw<'_>) -> Option<Value> {
    use ScalarType::*;
    match (scalar, raw) {
        (U8, Raw::U8(v)) => Some(Value::U8(*v)),
        (U16, Raw::U16(v)) => Some(Value::U16(*v)),
        (U32, Raw::U32(v)) => Some(Value::U32(*v)),
        (U64, Raw::U64(v)) => Some(Value::U64(*v)),
        _ => None,
    }
}

fn decode_float_or_oid_scalar(scalar: &ScalarType, raw: &Raw<'_>) -> Option<Value> {
    use ScalarType::*;
    match (scalar, raw) {
        (F16, Raw::F16(v)) => Some(Value::F16(v.to_bits())),
        (F32, Raw::F32(v)) => Some(Value::F32(*v)),
        (F64, Raw::F64(v)) => Some(Value::F64(*v)),
        _ => decode_catalog_id(scalar, raw),
    }
}

fn decode_catalog_id(scalar: &ScalarType, raw: &Raw<'_>) -> Option<Value> {
    use ScalarType::*;
    match (scalar, raw) {
        (Oid, Raw::I32(v)) => Some(Value::Oid(*v)),
        (RegClass, Raw::I32(v)) => Some(Value::RegClass(*v)),
        (RegProc, Raw::I32(v)) => Some(Value::RegProc(*v)),
        _ => None,
    }
}

fn decode_temporal_scalar(scalar: &ScalarType, raw: &Raw<'_>) -> Result<Option<Value>> {
    use ScalarType::*;
    if let Some(v) = decode_interval_scalar(scalar, raw) { return Ok(Some(v)); }
    Ok(match (scalar, raw) {
        (Timestamp { unit, timezone }, &Raw::Count64(value)) => Some(Value::timestamp(value, *unit, timezone.clone())?),
        (Duration(unit), Raw::Count64(v)) => Some(Value::Duration { value: *v, unit: *unit }),
        _ => decode_local_time(scalar, raw),
    })
}

fn decode_local_time(scalar: &ScalarType, raw: &Raw<'_>) -> Option<Value> {
    use ScalarType::*;
    match (scalar, raw) {
        (DateDay, Raw::Count32(v)) => Some(Value::DateDay(*v)),
        (DateMilli, Raw::Count64(v)) => Some(Value::DateMilli(*v)),
        (Time { unit, bit_width }, Raw::Count32(v)) => Some(Value::Time { value: i64::from(*v), unit: *unit, bit_width: *bit_width }),
        (Time { unit, bit_width }, Raw::Count64(v)) => Some(Value::Time { value: *v, unit: *unit, bit_width: *bit_width }),
        _ => None,
    }
}

fn decode_interval_scalar(scalar: &ScalarType, raw: &Raw<'_>) -> Option<Value> {
    use ScalarType::*;
    match (scalar, raw) {
        (Interval(IntervalUnit::YearMonth), Raw::Count32(v)) => Some(Value::IntervalYearMonth(*v)),
        (Interval(IntervalUnit::DayTime), Raw::DayTime(v)) =>
            Some(Value::IntervalDayTime { days: v.days, milliseconds: v.milliseconds }),
        _ => decode_month_day(scalar, raw),
    }
}

fn decode_month_day(scalar: &ScalarType, raw: &Raw<'_>) -> Option<Value> {
    use ScalarType::*;
    match (scalar, raw) {
        (Interval(IntervalUnit::MonthDayNano), Raw::MonthDayNano(v)) =>
            Some(Value::IntervalMonthDayNano { months: v.months, days: v.days, nanoseconds: v.nanoseconds }),
        (IntervalMonthDayMicro, Raw::MonthDayNano(v)) =>
            Some(Value::IntervalMonthDayMicro { months: v.months, days: v.days, nanoseconds: v.nanoseconds }),
        _ => None,
    }
}

fn decode_bytes_or_text_scalar(scalar: &ScalarType, raw: Raw<'_>) -> Result<Value> {
    use ScalarType::*;
    Ok(match (scalar, raw) {
        (Decimal { precision, scale, bit_width }, Raw::Coefficient { bytes, width }) => {
            let start = values_step::decimal_unscaled_start(bytes.len(), width).ok_or_else(decimal_width)?;
            let unscaled = bytes.get(start..).ok_or_else(decimal_width)?.to_vec();
            Value::Decimal(DecimalValue { unscaled, precision: *precision, scale: *scale, bit_width: *bit_width })
        }
        (ty, Raw::Text(text)) => decode_text(ty, text)?,
        (ty, raw) => decode_binary(ty, raw)?,
    })
}

fn decode_text(scalar: &ScalarType, text: &str) -> Result<Value> {
    use ScalarType::*;
    Ok(match scalar {
        Utf8 => Value::Utf8(text.to_owned()),
        Keyword => Value::Keyword(rtdb_storage_encoding::id::Keyword::from_name(text)),
        Uri => {
            rtdb_storage_encoding::uri::UriParts::parse(text)?;
            Value::Uri(text.to_owned())
        }
        _ => return Err(layout_error()),
    })
}

fn decode_binary(scalar: &ScalarType, raw: Raw<'_>) -> Result<Value> {
    use ScalarType::*;
    Ok(match (scalar, raw) {
        (Binary, Raw::Bytes(bytes)) => Value::Binary(bytes.to_vec()),
        (FixedSizeBinary(_), Raw::Fixed(bytes)) => Value::FixedSizeBinary(bytes.to_vec()),
        (Uuid, Raw::Fixed(bytes)) => Value::Uuid(bytes.try_into().map_err(|_| layout_error())?),
        _ => return Err(layout_error()),
    })
}

fn read_list(kind: &ListKind, element: &LogicalType, field: &Field, array: &dyn Array, row: usize) -> Result<Value> {
    let (child_field, values) = list_child_array(field, array, row)?;
    if matches!(kind, ListKind::List | ListKind::FixedSizeList(_))
        && let Some(packed) = try_read_packed_list(kind, element, child_field, values.as_ref())?
    {
        return Ok(packed);
    }
    let decoded = (0..values.len()).map(|index| read_typed(element, child_field, values.as_ref(), index)).collect::<Result<Vec<_>>>()?;
    finish_list_value(kind, decoded)
}

fn list_child_array<'a>(field: &'a Field, array: &dyn Array, row: usize) -> Result<(&'a Arc<Field>, ArrayRef)> {
    match field.data_type() {
        DataType::List(child) => Ok((child, downcast::<ListArray>(array)?.value(row))),
        DataType::FixedSizeList(child, _) => Ok((child, downcast::<FixedSizeListArray>(array)?.value(row))),
        DataType::Map(child, _) => Ok((child, Arc::new(downcast::<MapArray>(array)?.value(row)) as ArrayRef)),
        _ => Err(layout_error()),
    }
}

fn wrap_list_value(kind: &ListKind, list: ListValue) -> Value {
    match kind {
        ListKind::List => Value::List(list),
        _ => Value::FixedSizeList(list),
    }
}

fn try_read_packed_list(
    kind: &ListKind,
    element: &LogicalType,
    child_field: &Arc<Field>,
    values: &dyn Array,
) -> Result<Option<Value>> {
    let ty = match element { LogicalType::Maybe(inner) => inner.as_ref(), ty => ty };
    let bare = child_field.metadata().is_empty();
    if let Some(list) = read_binary_list(kind, ty, bare, values) {
        return Ok(Some(Value::List(list)));
    }
    if let Some(list) = try_read_float_list(ty, bare, values)? {
        return Ok(Some(wrap_list_value(kind, list)));
    }
    read_numeric_or_scalar_list(element, child_field, values)
        .map(|packed| packed.map(|list| wrap_list_value(kind, list)))
}

fn read_binary_list(kind: &ListKind, ty: &LogicalType, bare: bool, values: &dyn Array) -> Option<ListValue> {
    let array = values.as_any().downcast_ref::<BinaryArray>()?;
    values_step::binary_list(
        matches!(kind, ListKind::List), bare, matches!(ty, LogicalType::Scalar(ScalarType::Binary)), array.null_count(),
    ).then(|| ListValue::from_binary_slices((0..array.len()).map(|i| array.value(i))))
}

fn try_read_float_list(ty: &LogicalType, bare: bool, values: &dyn Array) -> Result<Option<ListValue>> {
    let (single, double) = values_step::float_widths(
        bare, ty == &LogicalType::Scalar(ScalarType::F32), ty == &LogicalType::Scalar(ScalarType::F64),
    );
    if single {
        return values.as_any().downcast_ref::<Float32Array>()
            .map(|array| copy_float_components(array).map(ListValue::from_f32)).transpose();
    }
    if double {
        return values.as_any().downcast_ref::<Float64Array>()
            .map(|array| copy_float_components(array).map(ListValue::from_f64)).transpose();
    }
    Ok(None)
}

fn read_numeric_or_scalar_list(
    element: &LogicalType, child_field: &Arc<Field>, values: &dyn Array,
) -> Result<Option<ListValue>> {
    if ListValue::supports_numeric_arrow(child_field) && crate::schema::numeric_field_matches(child_field, element)? {
        let copied = copy_numeric_components(values)?;
        return ListValue::from_numeric_arrow(Arc::clone(child_field), copied).map(Some).ok_or_else(layout_error);
    }
    try_repack_list_children(element, child_field, values)
}

fn try_repack_list_children(
    element: &LogicalType, child_field: &Field, values: &dyn Array,
) -> Result<Option<ListValue>> {
    if !packable_list_children(child_field, values) { return Ok(None); }
    let numeric = numeric_list_span(child_field, values, 0..values.len(), element)
        .and_then(|span| repack_numeric_list(&span, false));
    if numeric.is_some() { return Ok(numeric); }
    if scalar_aliases_match(child_field, values, element)
    {
        return repack_scalar_list(child_field, values, 0..values.len(), false, || Ok(()));
    }
    Ok(None)
}

fn scalar_aliases_match(field: &Field, values: &dyn Array, element: &LogicalType) -> bool {
    from_field(field).is_ok_and(|actual| &actual == element)
        && numeric_aliases_agree(field, values, 0..values.len(), element) == Some(true)
}

fn finish_list_value(kind: &ListKind, values: Vec<Value>) -> Result<Value> {
    match kind {
        ListKind::List => Ok(Value::list(values)),
        ListKind::Set => Ok(Value::Set(values)),
        ListKind::FixedSizeList(_) => Ok(Value::FixedSizeList(values.into())),
        ListKind::TimestampTzRange => finish_timestamp_range(values),
        ListKind::Map { sorted } => finish_map_value(values, *sorted),
    }
}

fn finish_timestamp_range(values: Vec<Value>) -> Result<Value> {
    if let [Value::Timestamp { value: lower, .. }, Value::Timestamp { value: upper, .. }] = values.as_slice() {
        Period::new(Some(*lower), Some(*upper)).map(Value::TimestampTzRange)
            .ok_or_else(|| Anomaly::from_code(crate::errors::TIMESTAMP_RANGE, "Timestamp range must start before it ends"))
    } else {
        Err(Anomaly::from_code(crate::errors::TIMESTAMP_RANGE, "Timestamp range requires two non-null timestamps"))
    }
}

fn finish_map_value(values: Vec<Value>, sorted: bool) -> Result<Value> {
    let entries = values.into_iter().map(|entry| match entry {
        Value::Struct(mut fields) => {
            let key = fields.remove("key").ok_or_else(layout_error)?;
            let value = fields.remove("value").ok_or_else(layout_error)?;
            Ok((key, value))
        }
        _ => Err(layout_error()),
    }).collect::<Result<Vec<_>>>()?;
    Ok(Value::Map { entries, sorted })
}

// Packing can preserve scalar children and nulls, but never a present nested value.
fn has_nested_leaf(ty: &DataType) -> bool {
    match ty {
        DataType::Union(fields, UnionMode::Dense) => fields.iter().any(|(_, field)| has_nested_leaf(field.data_type())),
        DataType::RunEndEncoded(_, field) => has_nested_leaf(field.data_type()),
        _ => ty.is_nested(),
    }
}

fn packable_list_children(field: &Field, array: &dyn Array) -> bool {
    let ty = field.data_type();
    if !has_nested_leaf(ty) { return true; }
    match ty {
        DataType::Union(_, UnionMode::Dense) | DataType::RunEndEncoded(..) => all_scalar_slots(field, array),
        _ => false,
    }
}

fn all_scalar_slots(field: &Field, array: &dyn Array) -> bool {
    (0..array.len()).all(|row| {
        (crate::ArrowCell { field, array, row }).physical().is_ok_and(|cell| {
            values_step::scalar_slot(cell.field.data_type().is_nested(), cell.array.is_null(cell.row))
        })
    })
}

pub(crate) fn numeric_list_span<'a>(
    field: &'a Field, array: &'a dyn Array, range: std::ops::Range<usize>, element: &LogicalType,
) -> Option<rtdb_storage_encoding::numeric_list::NumericSpan<'a>> {
    if &from_field(field).ok()? != element { return None; }
    if !numeric_aliases_agree(field, array, range.clone(), element)? { return None; }
    rtdb_storage_encoding::numeric_list::NumericSpan::selected(field, array, range)
}

fn numeric_aliases_agree(
    field: &Field, array: &dyn Array, range: std::ops::Range<usize>, element: &LogicalType,
) -> Option<bool> {
    match field.data_type() {
        DataType::Union(fields, UnionMode::Dense) => union_aliases_agree(fields, array, range, element),
        DataType::RunEndEncoded(_, child) => run_aliases_agree(child, array, range, element),
        _ => Some(true),
    }
}

fn run_aliases_agree(child: &Field, array: &dyn Array, range: std::ops::Range<usize>, element: &LogicalType) -> Option<bool> {
    if !matches!(child.data_type(), DataType::Union(..)) { return Some(true); }
    let LogicalType::RunEndEncoded { value, .. } = element else { return None; };
    crate::parts::runs(array, range).map_or(None, |(values, runs)| numeric_aliases_agree(child, values, runs, value))
}

fn union_aliases_agree(
    fields: &arrow_schema::UnionFields,
    array: &dyn Array,
    range: std::ops::Range<usize>,
    element: &LogicalType,
) -> Option<bool> {
    let union = array.as_any().downcast_ref::<UnionArray>()?;
    for (tag, child) in fields.iter() {
        if !union_child_aliases_agree(union, tag, child, range.clone(), element)? {
            return Some(false);
        }
    }
    Some(true)
}

fn is_reinterpreted_leg(element: &LogicalType, child: &Field, actual: &LogicalType) -> bool {
    let LogicalType::Union(legs) = element else { return false; };
    legs.iter().any(|leg| leg_name(leg).is_ok_and(|name| &name == child.name()) && !actual.legs().contains(leg))
}

fn union_child_aliases_agree(
    union: &UnionArray,
    tag: i8,
    child: &Field,
    range: std::ops::Range<usize>,
    element: &LogicalType,
) -> Option<bool> {
    let actual = from_field(child).ok()?;
    let reinterpreted = is_reinterpreted_leg(element, child, &actual);
    let nested = matches!(child.data_type(), DataType::Union(..));
    if !values_step::inspect_union_rows(reinterpreted, nested) { return Some(true); }
    check_union_child_rows(union, tag, child, range, &actual, reinterpreted, nested)
}

fn check_union_child_rows(
    union: &UnionArray,
    tag: i8,
    child: &Field,
    range: std::ops::Range<usize>,
    actual: &LogicalType,
    reinterpreted: bool,
    nested: bool,
) -> Option<bool> {
    let values = union.child(tag).as_ref();
    for row in range {
        let Ok((id, offset)) = crate::parts::union_row(union, row) else { return None; };
        if id == tag && !check_union_child_offset(child, values, offset, actual, reinterpreted, nested)? {
            return Some(false);
        }
    }
    Some(true)
}

fn check_union_child_offset(
    child: &Field,
    values: &dyn Array,
    offset: usize,
    actual: &LogicalType,
    reinterpreted: bool,
    nested: bool,
) -> Option<bool> {
    if nested {
        if reinterpreted { return Some(false); }
        numeric_aliases_agree(child, values, offset..offset + 1, actual)
    } else {
        Some(values.is_null(offset))
    }
}

pub fn repack_numeric_list(span: &rtdb_storage_encoding::numeric_list::NumericSpan<'_>, signed: bool) -> Option<ListValue> {
    let mut builder = ListBuilder::with_capacity(span.len());
    for value in span.iter() {
        if !builder.try_push_numeric(if signed { value.signed() } else { value }) { return None; }
    }
    Some(builder.finish())
}

enum ScalarRepresentative<'a> {
    Uniform(&'a Field),
    Mixed,
    AllNullOrUnsupported,
}

fn find_scalar_representative<'a>(
    field: &'a Field,
    array: &'a dyn Array,
    range: std::ops::Range<usize>,
) -> Result<ScalarRepresentative<'a>> {
    let mut representative: Option<&'a Field> = None;
    for row in range {
        let cell = (crate::ArrowCell { field, array, row }).physical()?;
        let step = classify_representative(cell, representative)?;
        if let Some(done) = apply_representative(step, cell.field, &mut representative) { return Ok(done); }
    }
    Ok(representative.map_or(ScalarRepresentative::AllNullOrUnsupported, ScalarRepresentative::Uniform))
}

fn apply_representative<'a>(
    step: values_step::RepresentativeStep, field: &'a Field, first: &mut Option<&'a Field>,
) -> Option<ScalarRepresentative<'a>> {
    use values_step::RepresentativeStep;
    match step {
        RepresentativeStep::Unsupported => Some(ScalarRepresentative::AllNullOrUnsupported),
        RepresentativeStep::Mixed => Some(ScalarRepresentative::Mixed),
        RepresentativeStep::Skip => None,
        RepresentativeStep::Install => { *first = Some(field); None }
    }
}

fn classify_representative(cell: crate::ArrowCell<'_>, first: Option<&Field>) -> Result<values_step::RepresentativeStep> {
    use rtdb_storage_encoding::scalar_list::ScalarList;
    let undefined = cell.is_undefined()?;
    let null = !undefined && cell.is_null()?;
    let accepted = !null && first.map_or_else(
        || ScalarList::supported_type(cell.field).is_some(),
        |first| scalar_fields_compatible(first, cell.field),
    );
    Ok(values_step::representative_step(undefined, null, first.is_some(), accepted))
}

fn scalar_fields_compatible(first: &Field, second: &Field) -> bool {
    use rtdb_storage_encoding::scalar_list::ScalarList;
    let layout = first.data_type() == second.data_type();
    let metadata = first.metadata() == second.metadata();
    let equivalent = layout && !metadata && ScalarList::supported_type(first) == ScalarList::supported_type(second);
    values_step::representative_matches(layout, metadata, equivalent)
}

fn collect_scalar_list_cells<'a>(
    field: &'a Field,
    array: &'a dyn Array,
    range: std::ops::Range<usize>,
) -> Result<(Vec<&'a dyn Array>, Vec<Option<(usize, usize)>>)> {
    let mut inputs = Vec::<&'a dyn Array>::new();
    let mut cells = Vec::with_capacity(range.len());
    for row in range {
        let cell = (crate::ArrowCell { field, array, row }).physical()?;
        let slot = if cell.is_null()? { None } else {
            Some((scalar_input(&mut inputs, cell.array), cell.row))
        };
        cells.push(slot);
    }
    Ok((inputs, cells))
}

fn scalar_input<'a>(inputs: &mut Vec<&'a dyn Array>, array: &'a dyn Array) -> usize {
    if let Some(position) = inputs.iter().position(|&source| std::ptr::eq(source, array)) { return position; }
    let position = inputs.len();
    inputs.push(array);
    position
}

fn scalar_root(field: &Field) -> bool {
    use rtdb_storage_encoding::scalar_list::ScalarList;
    values_step::repackable_root(
        ScalarList::supported_type(field).is_some(),
        matches!(field.data_type(), DataType::Union(_, UnionMode::Dense)),
        matches!(field.data_type(), DataType::RunEndEncoded(..)),
    )
}

pub fn repack_scalar_list(
    field: &Field, array: &dyn Array, range: std::ops::Range<usize>, signed: bool, reserve: impl FnOnce() -> Result<()>,
) -> Result<Option<ListValue>> {
    use rtdb_storage_encoding::scalar_list::ScalarList;
    let supported_root = scalar_root(field);
    if !values_step::repack_range_valid(field.data_type() == array.data_type(), range.start, range.end, array.len(), supported_root) {
        return Ok(None);
    }
    let representative = match find_scalar_representative(field, array, range.clone())? {
        ScalarRepresentative::Uniform(rep) => rep,
        ScalarRepresentative::Mixed => return repack_mixed_scalar_list(field, array, range, signed, reserve),
        ScalarRepresentative::AllNullOrUnsupported => return Ok(None),
    };
    reserve()?;
    let (inputs, cells) = collect_scalar_list_cells(field, array, range)?;
    let copied = crate::copy_nullable_cells(&inputs, &cells)?;
    let output = to_field("value", &LogicalType::Scalar(ScalarList::supported_type(representative).ok_or_else(layout_error)?))?;
    let nullable = values_step::scalar_arrow_is_nullable(copied.null_count());
    ListValue::from_scalar_arrow(Arc::new(output.with_nullable(nullable)), copied)
}

struct ScalarListLeg<'a> {
    ty: LogicalType,
    inputs: Vec<(&'a dyn Array, Option<ArrayRef>)>,
}

fn validate_mixed_scalar_rows(field: &Field, array: &dyn Array, range: std::ops::Range<usize>) -> Result<bool> {
    use rtdb_storage_encoding::scalar_list::ScalarList;
    for row in range {
        let cell = (crate::ArrowCell { field, array, row }).physical()?;
        if cell.is_undefined()? || !cell.is_null()? && ScalarList::leaf_type(cell.field).is_none() { return Ok(false); }
    }
    Ok(true)
}

fn mixed_leg_source<'a>(
    leg: &mut ScalarListLeg<'a>,
    array: &'a dyn Array,
    raw_type: &LogicalType,
    ty: &LogicalType,
) -> Result<usize> {
    if let Some(source) = leg.inputs.iter().position(|(input, _)| std::ptr::eq(*input, array)) {
        return Ok(source);
    }
    let converted = if ty != raw_type {
        let source = Arc::new(to_field("value", raw_type)?);
        let mut list = ListValue::from_numeric_arrow(source, make_array(array.to_data())).ok_or_else(layout_error)?;
        list.admit_signed();
        Some(list.packed_column().ok_or_else(layout_error)?.1)
    } else { None };
    leg.inputs.push((array, converted));
    Ok(leg.inputs.len() - 1)
}

fn mixed_row_types(cell: crate::ArrowCell<'_>, signed: bool) -> Result<(LogicalType, LogicalType)> {
    use rtdb_storage_encoding::scalar_list::ScalarList;
    let raw_type = if cell.is_null()? { LogicalType::Null }
        else { ScalarList::leaf_type(cell.field).ok_or_else(layout_error)? };
    let ty = if signed { crate::execution_type(&raw_type) } else { raw_type.clone() };
    Ok((raw_type, ty))
}

fn scalar_leg_tag(legs: &mut Vec<ScalarListLeg<'_>>, ty: &LogicalType) -> usize {
    if let Some(tag) = legs.iter().position(|leg| &leg.ty == ty) { return tag; }
    let tag = legs.len();
    legs.push(ScalarListLeg { ty: ty.clone(), inputs: Vec::new() });
    tag
}

fn push_mixed_scalar_row<'a>(
    cell: crate::ArrowCell<'a>,
    signed: bool,
    legs: &mut Vec<ScalarListLeg<'a>>,
    picks: &mut LegPicks<(usize, usize)>,
) -> Result<()> {
    let (raw_type, ty) = mixed_row_types(cell, signed)?;
    let tag = scalar_leg_tag(legs, &ty);
    let id = values_step::mixed_leg_tag_i8(tag).ok_or_else(layout_error)?;
    let leg = legs.get_mut(tag).ok_or_else(layout_error)?;
    let pick = if ty == LogicalType::Null {
        (0, 0)
    } else {
        (mixed_leg_source(leg, cell.array, &raw_type, &ty)?, cell.row)
    };
    if !picks.push(id, pick) { return Err(layout_error()); }
    Ok(())
}

fn scalar_inputs<'a>(leg: &'a ScalarListLeg<'_>) -> Vec<&'a dyn Array> {
    leg.inputs.iter().map(|(input, converted)| converted.as_deref().unwrap_or(*input)).collect()
}

fn scalar_pick(
    legs: &[ScalarListLeg<'_>], picks: &[Vec<(usize, usize)>], tag: i8, offset: i32,
) -> Result<Option<(usize, usize)>> {
    let index = usize::try_from(tag).map_err(|_| layout_error())?;
    if legs.get(index).ok_or_else(layout_error)?.ty == LogicalType::Null { return Ok(None); }
    let row = usize::try_from(offset).map_err(|_| layout_error())?;
    picks.get(index).and_then(|leg| leg.get(row)).copied().map(Some).ok_or_else(layout_error)
}

fn finish_mixed_scalar_single(
    output: Arc<Field>,
    legs: &[ScalarListLeg<'_>],
    picks: &[Vec<(usize, usize)>],
    tags: &[i8],
    offsets: &[i32],
) -> Result<Option<ListValue>> {
    let Some(leg) = legs.iter().find(|leg| leg.ty != LogicalType::Null) else { return Ok(None); };
    let inputs = scalar_inputs(leg);
    let cells = tags.iter().zip(offsets).map(|(&tag, &offset)| scalar_pick(legs, picks, tag, offset))
        .collect::<Result<Vec<_>>>()?;
    let array = crate::copy_nullable_cells(&inputs, &cells)?;
    Ok(if ListValue::supports_numeric_arrow(&output) {
        ListValue::from_numeric_arrow(output, array)
    } else {
        ListValue::from_scalar_arrow(output, array)?
    })
}

fn repack_mixed_scalar_list(
    field: &Field, array: &dyn Array, range: std::ops::Range<usize>, signed: bool, reserve: impl FnOnce() -> Result<()>,
) -> Result<Option<ListValue>> {
    if !validate_mixed_scalar_rows(field, array, range.clone())? { return Ok(None); }
    reserve()?;
    let mut legs = Vec::<ScalarListLeg<'_>>::new();
    let mut picks = LegPicks::new(128, range.len());
    for row in range {
        let cell = (crate::ArrowCell { field, array, row }).physical()?;
        push_mixed_scalar_row(cell, signed, &mut legs, &mut picks)?;
    }
    let (picks, tags, offsets) = picks.finish();
    finish_mixed_list(&legs, picks, tags, offsets)
}

fn finish_mixed_list(
    legs: &[ScalarListLeg<'_>], picks: Vec<Vec<(usize, usize)>>, tags: Vec<i8>, offsets: Vec<i32>,
) -> Result<Option<ListValue>> {
    let output = Arc::new(to_field("value", &LogicalType::join_all(legs.iter().map(|leg| &leg.ty)))?);
    let DataType::Union(fields, _) = output.data_type() else {
        return finish_mixed_scalar_single(output, legs, &picks, &tags, &offsets);
    };
    let children = legs.iter().zip(&picks).map(|(leg, picks)| {
        if leg.ty == LogicalType::Null { return Ok(Arc::new(NullArray::new(picks.len())) as ArrayRef); }
        crate::copy_selected_cells(&scalar_inputs(leg), picks)
    }).collect::<Result<Vec<_>>>()?;
    let array = UnionArray::try_new(fields.clone(), tags.into(), Some(offsets.into()), children).map_err(super::arrow_error)?;
    ListValue::from_scalar_arrow(output, Arc::new(array))
}

#[allow(clippy::indexing_slicing, reason = "A null buffer is as long as its values, and its runs of valid slots ascend.")]
fn copy_float_components<T: arrow_array::types::ArrowPrimitiveType>(
    array: &arrow_array::PrimitiveArray<T>,
) -> Result<arrow_array::PrimitiveArray<T>> {
    // Owned reads detach from the batch reservation and preserve the zero payload of null float slots.
    let page = crate::parts::page(array)?;
    let mut values = vec![T::Native::default(); page.len()];
    let mut valid = MutableBuffer::new(crate::bit_run::bytes_for(page.len()));
    valid.resize(crate::bit_run::bytes_for(page.len()), 0);
    let nulls = page.put(&mut values, valid.as_slice_mut(), 0, |value| value);
    let nulls = values_step::float_nulls_present(nulls).then(|| NullBuffer::new(BooleanBuffer::new(valid.into(), 0, page.len())));
    Ok(arrow_array::PrimitiveArray::new(values.into(), nulls))
}

fn canonicalize_float_nulls(array: ArrayRef) -> Result<ArrayRef> {
    if array.null_count() == 0 {
        return Ok(array);
    }
    match array.data_type() {
        DataType::Float32 => Ok(Arc::new(copy_float_components(downcast::<arrow_array::Float32Array>(array.as_ref())?)?)),
        DataType::Float64 => Ok(Arc::new(copy_float_components(downcast::<arrow_array::Float64Array>(array.as_ref())?)?)),
        _ => Ok(array),
    }
}

fn copy_numeric_components(values: &dyn Array) -> Result<ArrayRef> {
    let length = values.len();
    if !values_step::numeric_components_len_fits_i32(length) { return Err(layout_error()); }
    let data = values.to_data();
    let DataType::Union(fields, UnionMode::Dense) = values.data_type() else {
        let mut copy = MutableArrayData::new(vec![&data], false, length);
        copy.extend(0, 0, length);
        return canonicalize_float_nulls(make_array(copy.freeze()));
    };
    copy_dense_numeric_union(downcast::<UnionArray>(values)?, fields, &data, length)
}

#[allow(clippy::indexing_slicing, reason = "Arrow admits only type ids from 0 to 127 that name a field, and each table has a slot for each id.")]
fn copy_dense_numeric_union(
    union: &UnionArray,
    fields: &arrow_schema::UnionFields,
    data: &arrow_data::ArrayData,
    length: usize,
) -> Result<ArrayRef> {
    let ids = crate::parts::id_count(fields);
    let mut places = crate::UnionPlaces::new(ids);
    let mut taken = (0..ids).map(|_| CellRanges::new()).collect::<Vec<_>>();
    let mut tags = Vec::with_capacity(length);
    let mut offsets = Vec::with_capacity(length);
    for row in 0..length {
        let (tag, at) = crate::parts::union_row(union, row)?;
        offsets.push(places.place(tag as usize).ok_or_else(layout_error)?);
        if !taken[tag as usize].push(CellRange::Source { source: 0, start: at, end: at + 1 }) { return Err(layout_error()); }
        tags.push(tag);
    }
    let children = fields.iter().zip(data.child_data()).map(|((tag, _), child)| {
        copy_union_child_ranges(child, &taken[tag as usize])
    }).collect::<Result<Vec<_>>>()?;
    let copied = UnionArray::try_new(fields.clone(), tags.into(), Some(offsets.into()), children).map_err(super::arrow_error)?;
    Ok(Arc::new(copied))
}

fn copy_union_child_ranges(child: &arrow_data::ArrayData, cells: &CellRanges) -> Result<ArrayRef> {
    let mut copy = MutableArrayData::new(vec![child], false, cells.len());
    for &span in cells.spans() {
        if let CellRange::Source { start, end, .. } = span { copy.extend(0, start, end); }
    }
    canonicalize_float_nulls(make_array(copy.freeze()))
}

fn downcast<T: 'static>(array: &dyn Array) -> Result<&T> { array.as_any().downcast_ref().ok_or_else(layout_error) }
pub(crate) fn layout_error() -> Anomaly { Anomaly::from_code(crate::errors::ARRAY_LAYOUT, "Arrow array and logical field layout disagree") }
pub(crate) fn decimal_width() -> Anomaly { Anomaly::from_code(crate::errors::DECIMAL_WIDTH, "Decimal coefficient must fill its declared signed width") }
/// Encodes the selected values of consecutive runs with the event writer's run-end layout.
pub fn pack_runs(
    data_type: &DataType,
    width: rtdb_storage_encoding::logical::RunEndWidth,
    ends: Vec<usize>,
    values: &dyn Array,
) -> Result<ArrayRef> {
    let run_ends: ArrayRef = match width {
        rtdb_storage_encoding::logical::RunEndWidth::I16 => {
            let ends = ends.into_iter().map(run_end16).collect::<Option<Vec<_>>>().ok_or_else(run_overflow)?;
            Arc::new(arrow_array::Int16Array::from(ends))
        }
        rtdb_storage_encoding::logical::RunEndWidth::I32 => {
            let ends = ends.into_iter().map(run_end32).collect::<Option<Vec<_>>>().ok_or_else(run_overflow)?;
            Arc::new(arrow_array::Int32Array::from(ends))
        }
        rtdb_storage_encoding::logical::RunEndWidth::I64 => {
            let ends = ends.into_iter().map(run_end64).collect::<Option<Vec<_>>>().ok_or_else(run_overflow)?;
            Arc::new(arrow_array::Int64Array::from(ends))
        }
    };
    crate::funded::assemble_run_array(data_type.clone(), run_ends.as_ref(), values)
}

pub(crate) fn run_overflow() -> Anomaly { Anomaly::from_code(crate::errors::RUN_END_OVERFLOW, "Array length exceeds its run-end index width") }

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{build_array, copy_array};
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_storage_encoding::list_value::ListView;
    use arrow_array::{Decimal128Array, Int16Array, Int32Array, Int64Array, RunArray, StringArray, UInt32Array, UInt64Array, types::Int32Type};
    use arrow_buffer::{OffsetBuffer, i256};

    #[test]
    fn shared_child_does_not_override_fixed_list_width() {
        let child = Arc::new(Field::new("item", DataType::Int64, true));
        let a = DataType::FixedSizeList(child.clone(), 2);
        let b = DataType::FixedSizeList(child, 3);
        assert!(!same_data_type(&a, &b));
        assert!(same_data_type(&a, &a.clone()));
    }

    #[test]
    fn funded_and_standalone_copies_preserve_single_packed_integer_list() {
        let field = Arc::new(Field::new("item", DataType::Int64, true));
        let input = Arc::new(Int64Array::new(vec![7, 99].into(), Some(NullBuffer::from(vec![true, false]))));
        let list = ListValue::from_numeric_arrow(field, input.clone()).unwrap();
        let values = [Value::List(list)];
        let logical = values[0].logical_type();
        let budget = MemoryBudget::new(1 << 20);
        let funded = crate::copy_funded_column(&logical, &values, &budget).unwrap();
        let standalone = copy_array(&logical, &values).unwrap();
        let children = downcast::<ListArray>(funded.array().as_ref()).unwrap().values();
        let children = downcast::<Int64Array>(children.as_ref()).unwrap();

        assert_eq!(funded.array().to_data(), standalone.to_data());
        assert_eq!(children.value(1), 99);
        assert!(children.is_null(1));
        assert!(budget.used_bytes() > 0);
        drop(funded);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn hot_expression_owned_float_lists_copy_sliced_values_and_validity() {
        let nan = f32::from_bits(0x7f80_0100);
        let values = Float32Array::new(
            vec![13.0, -0.0, 42.0, nan, 8.0].into(),
            Some(NullBuffer::from(vec![true, true, false, true, true])),
        );
        let item = Arc::new(Field::new("item", DataType::Float32, true));
        let lists = ListArray::try_new(item, OffsetBuffer::new(vec![0, 1, 4, 5].into()), Arc::new(values.clone()), None).unwrap();
        let field = Field::new("lists", lists.data_type().clone(), false);
        let result = ColumnReader::new(&field).unwrap().read(&lists.slice(1, 1), 0).unwrap();
        let Some(ListView::F32(result)) = result.list_view() else { panic!("expected float buffer"); };

        assert_ne!(values.values().inner().data_ptr(), result.values().inner().data_ptr());
        assert_ne!(values.nulls().unwrap().buffer().data_ptr(), result.nulls().unwrap().buffer().data_ptr());
        drop(lists);
        drop(values);
        assert_eq!(result.values().iter().map(|value| value.to_bits()).collect::<Vec<_>>(), [(-0.0_f32).to_bits(), 0, nan.to_bits()]);
        assert_eq!(result.nulls().unwrap().iter().collect::<Vec<_>>(), [true, false, true]);
    }

    #[test]
    fn hot_expression_owned_numeric_union_keeps_compact_layout_and_raw_bits() {
        let fields = arrow_schema::UnionFields::try_new(
            [2, 9],
            [Field::new("u64", DataType::UInt64, true), Field::new("i16", DataType::Int16, false)],
        ).unwrap();
        let unsigned = UInt64Array::new(
            vec![99, u64::MAX, 123, 55].into(),
            Some(NullBuffer::from(vec![true, true, false, true])),
        );
        let union = UnionArray::try_new(
            fields, vec![2, 2, 9, 2, 2, 9].into(), Some(vec![0, 2, 1, 1, 1, 0].into()),
            vec![Arc::new(unsigned.clone()), Arc::new(Int16Array::from(vec![10, 20]))],
        ).unwrap();
        let item = Arc::new(Field::new("item", union.data_type().clone(), true));
        let lists = FixedSizeListArray::try_new(item, 4, Arc::new(union.slice(1, 4)), None).unwrap();
        let field = Field::new("vectors", lists.data_type().clone(), false);
        let decoded = read_value(&field, &lists, 0).unwrap();
        let Some(ListView::Numeric(packed)) = decoded.list_view() else { panic!("expected numeric buffer"); };
        let copied = downcast::<UnionArray>(packed.array().as_ref()).unwrap();
        assert_eq!(copied.type_ids().as_ref(), &[2, 9, 2, 2]);
        assert_eq!(copied.offsets().unwrap().as_ref(), &[0, 0, 1, 2]);
        let child = downcast::<UInt64Array>(copied.child(2).as_ref()).unwrap();
        assert_ne!(unsigned.values().inner().data_ptr(), child.values().inner().data_ptr());
        assert_eq!(child.values().as_ref(), &[123, u64::MAX, u64::MAX]);
        assert!(child.is_null(0));
        assert_eq!(downcast::<Int16Array>(copied.child(9).as_ref()).unwrap().values().as_ref(), &[20]);
        let execution = crate::read_execution_value(&field, &lists, 0).unwrap();
        assert_eq!(execution.list_view().unwrap().get(2).unwrap().as_ref(), &Value::I64(-1));
    }

    fn joined(plain: &LogicalType, value: &Value) -> bool {
        if matches!(value, Value::Undefined) { return matches!(plain, LogicalType::Nothing); }
        let actual = value.logical_type();
        *plain == actual
            || matches!(plain, LogicalType::Maybe(inner) if **inner == actual || actual == LogicalType::Null)
            || plain.join(&actual) == *plain
    }

    #[test]
    fn wave4_run_list_buffers_keep_zero_and_nan_bits() {
        let list_type = LogicalType::list(LogicalType::Scalar(ScalarType::F64));
        let ty = list_type.run_end_encoded(rtdb_storage_encoding::logical::RunEndWidth::I32).unwrap();
        let bits = [0, 0, 1 << 63, 0x7ff8_0000_0000_0001, 0x7ff8_0000_0000_0001, 0x7ff8_0000_0000_0002];
        let values = bits.map(|bits| Value::list(vec![Value::F64(f64::from_bits(bits))]));
        let array = build_array(&ty, &values).unwrap();
        let data = array.to_data();
        assert_eq!(data.child_data()[0].buffers()[0].as_slice(), [2i32, 3, 5, 6].map(i32::to_le_bytes).concat());
        assert_eq!(data.child_data()[1].child_data()[0].buffers()[0].as_slice(),
            [bits[0], bits[2], bits[3], bits[5]].map(u64::to_le_bytes).concat());
    }

    #[test]
    fn wave4_decimal_precision_is_strict_at_signed_coefficient_bounds() {
        for (width, coefficient) in [(32, i32::MIN as i128), (64, i64::MIN as i128), (128, i128::MIN)] {
            let decimal = |coefficient: i128, precision| Value::Decimal(DecimalValue::new(
                coefficient.to_be_bytes()[16 - width / 8..].to_vec(), precision, 0, width as u16,
            ).unwrap());
            for value in [decimal(-99, 2), decimal(99, 2), decimal(coefficient, 77)] {
                let field = to_field("value", &value.logical_type()).unwrap();
                let array = build_array(&value.logical_type(), std::slice::from_ref(&value)).unwrap();
                assert_eq!(read_value(&field, array.as_ref(), 0).unwrap(), value);
            }
            for value in [decimal(-100, 2), decimal(100, 2), decimal(0, 0)] {
                assert_eq!(build_array(&value.logical_type(), &[value]).unwrap_err().code.name, "rtdb/decimal-precision");
            }
        }
        let min = Value::Decimal(DecimalValue::new(i256::MIN.to_be_bytes().to_vec(), 77, 0, 256).unwrap());
        let actual = build_array(&min.logical_type(), std::slice::from_ref(&min)).unwrap().to_data();
        assert_eq!(actual.buffers()[0].as_slice(), i256::MIN.to_le_bytes());
        let too_wide = Value::Decimal(DecimalValue::new(i256::MIN.to_be_bytes().to_vec(), 76, 0, 256).unwrap());
        let refused = build_array(&too_wide.logical_type(), &[too_wide]).unwrap_err();
        assert_eq!(refused.code.name, "rtdb/decimal-precision");
        assert!(refused.is(&rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::NumericValueOutOfRange)));
    }

    #[test]
    fn floating_list_cells_keep_arrow_through_row_storage_and_reassembly() {
        use rtdb_storage_encoding::list_value::{ListValue, ListView};
        let nan = f32::from_bits(0x7fc00001);
        let float = ListValue::from_f32(Float32Array::from(vec![Some(-0.0), None, Some(nan)]));
        for input in [Value::List(float.clone()), Value::FixedSizeList(float.clone())] {
            let logical = input.logical_type().maybe();
            let field = to_field("embedding", &logical).unwrap();
            let column = copy_array(&logical, &[Value::Null, input]).unwrap();
            assert_eq!(read_value(&field, column.as_ref(), 0).unwrap(), Value::Null);
            let decoded = read_value(&field, column.as_ref(), 1).unwrap();
            let Some(ListView::F32(array)) = decoded.list_view() else { panic!("expected Arrow components"); };
            assert_eq!(array.value(0).to_bits(), (-0.0_f32).to_bits());
            assert!(array.is_null(1));
            assert_eq!(array.value(2).to_bits(), nan.to_bits());
            assert_eq!(copy_array(&logical, &[Value::Null, decoded]).unwrap().to_data(), column.to_data());
        }
    }

    #[test]
    fn mixed_float_widths_use_an_arrow_union_through_result_reassembly() {
        let a = Value::FixedSizeList(ListValue::from_f32(Float32Array::from(vec![-0.0_f32, 2.0])));
        let b = Value::FixedSizeList(ListValue::from_f64(Float64Array::from(vec![4.0, 8.0])));
        let logical = a.logical_type().join(&b.logical_type()).maybe();
        let field = to_field("embedding", &logical).unwrap();
        let column = build_array(&logical, &[a.clone(), Value::Null, b.clone()]).unwrap();
        let decoded = (0..3).map(|row| read_value(&field, column.as_ref(), row).unwrap()).collect::<Vec<_>>();
        assert_eq!(decoded, [a, Value::Null, b]);
        assert!(matches!(decoded[0].list_view(), Some(ListView::Union(_))));
        assert!(matches!(decoded[2].list_view(), Some(ListView::Union(_))));
        let copied = copy_array(&logical, &decoded).unwrap();
        assert_eq!(copied.to_data(), column.to_data());
    }

    #[test]
    fn annotated_numeric_children_repack_their_selected_legs_in_observed_order() {
        let label = std::collections::HashMap::from([("label".into(), "sample".into())]);
        let decimal = rtdb_storage_encoding::decimal_arrow::with_decimal_parameters(
            Field::new("decimal-12--400-128", DataType::Decimal128(12, 1), false).with_metadata(label.clone()),
            rtdb_storage_encoding::decimal_arrow::DecimalParameters { precision: 12, scale: -400, bit_width: 128 },
        ).unwrap();
        let tags = arrow_schema::UnionFields::try_new([7, 2, 4], [
            decimal,
            Field::new("u32", DataType::UInt32, true).with_metadata(label.clone()),
            Field::new("f32", DataType::Float32, false),
        ]).unwrap();
        let nan = f32::from_bits(0x7fc00071);
        let child = UnionArray::try_new(tags, vec![7, 4, 2, 2, 7].into(), Some(vec![0, 0, 1, 0, 0].into()), vec![
            Arc::new(Decimal128Array::from(vec![123]).with_precision_and_scale(12, 1).unwrap()),
            Arc::new(UInt32Array::from(vec![None, Some(u32::MAX)])),
            Arc::new(Float32Array::from(vec![nan])),
        ]).unwrap();
        let item = Arc::new(Field::new("$data$", child.data_type().clone(), true).with_metadata(label));
        let list = ListArray::try_new(item, OffsetBuffer::new(vec![0, 1, 5].into()), Arc::new(child), None).unwrap();
        let field = Field::new("v", list.data_type().clone(), false);
        let span = crate::ArrowCell { field: &field, array: &list, row: 1 }.numeric_list_span().unwrap();
        assert!(matches!(span.get(1), Some(rtdb_storage_encoding::numeric_list::NumericCell::U32(u32::MAX))));
        let expected = Value::list(vec![
            Value::F32(nan), Value::U32(u32::MAX), Value::Null,
            Value::Decimal(DecimalValue::new(123_i128.to_be_bytes().to_vec(), 12, -400, 128).unwrap()),
        ]);
        let Value::List(expected) = expected else { unreachable!() };
        let Value::List(actual) = read_value(&field, &list, 1).unwrap() else { panic!("expected list"); };
        assert_eq!(actual.element_type(), expected.element_type());
        assert_eq!(actual.array().unwrap().to_data(), expected.array().unwrap().to_data());
    }

    #[test]
    fn selected_numeric_runs_unpack_without_reading_other_union_legs() {
        let fields = arrow_schema::UnionFields::try_new([3, 6, 2], [
            Field::new("utf8", DataType::Utf8, false),
            Field::new("u32", DataType::UInt32, true),
            Field::new("f64", DataType::Float64, true),
        ]).unwrap();
        let child = UnionArray::try_new(fields, vec![3, 6, 2, 6].into(), Some(vec![0, 0, 0, 1].into()), vec![
            Arc::new(StringArray::from(vec!["unused"])),
            Arc::new(UInt32Array::from(vec![Some(u32::MAX), None])),
            Arc::new(Float64Array::from(vec![-0.0])),
        ]).unwrap();
        let runs = RunArray::<Int32Type>::try_new(&Int32Array::from(vec![2, 5, 7, 8]), &child).unwrap();
        let item = Arc::new(Field::new("item", runs.data_type().clone(), false));
        let data = arrow_data::ArrayData::builder(DataType::List(item)).len(2)
            .add_buffer(ScalarBuffer::from(vec![0_i32, 3, 8]).into_inner())
            .add_child_data(runs.to_data()).build().unwrap();
        let list = ListArray::from(data);
        let field = Field::new("v", list.data_type().clone(), false);
        let first = crate::ArrowCell { field: &field, array: &list, row: 0 };
        assert!(first.numeric_list_span().is_none());
        assert_eq!(first.numeric_list_span_range(2..3).unwrap().get(0), Some(rtdb_storage_encoding::numeric_list::NumericCell::U32(u32::MAX)));

        let expected = Value::list(vec![Value::U32(u32::MAX), Value::U32(u32::MAX), Value::F64(-0.0), Value::F64(-0.0), Value::Null]);
        let decoded = read_value(&field, &list, 1).unwrap();
        assert_eq!(decoded, expected);
        let span = crate::ArrowCell { field: &field, array: &list, row: 1 }.numeric_list_span().unwrap();
        assert!(matches!(span.get(2), Some(rtdb_storage_encoding::numeric_list::NumericCell::F64(v)) if v.to_bits() == (-0.0_f64).to_bits()));
        assert_eq!(span.get(4), Some(rtdb_storage_encoding::numeric_list::NumericCell::Null));
    }

    #[test]
    fn selected_keyword_and_null_legs_repack_to_the_logical_extension() {
        let keyword = to_field("named-keyword", &LogicalType::Scalar(ScalarType::Keyword)).unwrap();
        let fields = arrow_schema::UnionFields::try_new([2, 4, 7], [
            keyword, Field::new("null", DataType::Null, true), Field::new("i32", DataType::Int32, false),
        ]).unwrap();
        let child = UnionArray::try_new(fields, vec![7, 2, 4, 2].into(), Some(vec![0, 1, 0, 0].into()), vec![
            Arc::new(StringArray::from(vec!["a", "b"])), Arc::new(NullArray::new(1)), Arc::new(Int32Array::from(vec![3])),
        ]).unwrap();
        let item = Arc::new(Field::new("item", child.data_type().clone(), true));
        let list = ListArray::try_new(item, OffsetBuffer::new(vec![0, 1, 4].into()), Arc::new(child), None).unwrap();
        let field = Field::new("v", list.data_type().clone(), false);
        let value = read_value(&field, &list, 1).unwrap();
        let expected = Value::list(vec![Value::Keyword(rtdb_storage_encoding::id::Keyword::from_name("b")), Value::Null,
            Value::Keyword(rtdb_storage_encoding::id::Keyword::from_name("a"))]);
        assert_eq!(value, expected);
        let Value::List(packed) = &value else { panic!("expected list"); };
        let (child, _) = packed.packed_column().expect("expected Arrow child");
        assert_eq!(child.metadata()[crate::EXTENSION_NAME_KEY], crate::ExtensionType::Keyword.name());
        assert_eq!(copy_array(&expected.logical_type(), &[value]).unwrap().to_data(),
            copy_array(&expected.logical_type(), &[expected]).unwrap().to_data());
    }

    #[test]
    fn mixed_scalar_children_repack_to_the_observed_union_and_keep_execution_bits() {
        let keyword = to_field("keyword", &LogicalType::Scalar(ScalarType::Keyword)).unwrap();
        let fields = arrow_schema::UnionFields::try_new([2, 4, 7], [
            keyword, Field::new("null", DataType::Null, true), Field::new("u32", DataType::UInt32, false),
        ]).unwrap();
        let child = UnionArray::try_new(fields, vec![7, 4, 2, 7].into(), Some(vec![0, 0, 0, 1].into()), vec![
            Arc::new(StringArray::from(vec!["tag"])), Arc::new(NullArray::new(1)), Arc::new(UInt32Array::from(vec![u32::MAX, 4])),
        ]).unwrap();
        let item = Arc::new(Field::new("item", child.data_type().clone(), true));
        let list = ListArray::try_new(item, OffsetBuffer::new(vec![0, 4].into()), Arc::new(child), None).unwrap();
        let field = Field::new("v", list.data_type().clone(), false);
        let keyword = Value::Keyword(rtdb_storage_encoding::id::Keyword::from_name("tag"));
        let expected = Value::list(vec![Value::U32(u32::MAX), Value::Null, keyword.clone(), Value::U32(4)]);
        let logical = expected.logical_type();
        let raw = read_value(&field, &list, 0).unwrap();
        assert_eq!(raw, expected);
        let Value::List(packed) = &raw else { panic!("expected list"); };
        let (child, _) = packed.packed_column().expect("expected typed mixed children");
        assert_eq!(from_field(&child).unwrap(), packed.element_type());
        assert_eq!(copy_array(&logical, &[raw]).unwrap().to_data(), copy_array(&logical, &[expected]).unwrap().to_data());

        let (field, array, range) = (crate::ArrowCell { field: &field, array: &list, row: 0 }).sequence_range().unwrap();
        let executed = repack_scalar_list(field, array, range, true, || Ok(())).unwrap().unwrap();
        assert_eq!(Value::List(executed), Value::list(vec![Value::I32(-1), Value::Null, keyword, Value::I32(4)]));
    }

    #[test]
    fn admission_of_join_normal_types_agrees_with_the_lattice_join() {
        let s = |fields: &[(&str, Value)]| Value::Struct(fields.iter().map(|(k, v)| ((*k).to_owned(), v.clone())).collect());
        let values = vec![
            Value::Null, Value::Undefined, Value::I64(1), Value::Utf8("a".into()), Value::Bool(true),
            Value::list(vec![]), Value::list(vec![Value::I64(1)]), Value::list(vec![Value::I64(1), Value::Utf8("b".into())]),
            Value::list(vec![Value::Null]), Value::Set(vec![Value::I64(2)]), Value::FixedSizeList(vec![Value::I64(1), Value::I64(2)].into()),
            s(&[("a", Value::I64(1))]), s(&[("a", Value::Null)]), s(&[("b", Value::Utf8("x".into()))]), s(&[("a", Value::Undefined)]),
            s(&[("a", Value::list(vec![s(&[("c", Value::Bool(false))])]))]), s(&[]),
            Value::Map { entries: vec![(Value::Utf8("k".into()), Value::I64(1))], sorted: false },
            Value::Map { entries: vec![], sorted: false },
            Value::TimestampTzRange(Period::new(Some(0), Some(1)).unwrap()),
        ];
        let mut types = vec![LogicalType::Nothing];
        for a in &values { for b in &values { for c in &values {
            let ty = LogicalType::join_all([&a.logical_type(), &b.logical_type(), &c.logical_type()]);
            types.push(ty.clone().maybe());
            types.push(ty);
        } } }
        for ty in &types {
            let admission = Admission::new(ty);
            assert!(admission.join_normal, "{ty:?}");
            for value in &values { assert_eq!(admission.accepts(value), joined(&admission.plain, value), "{ty:?} admits {value:?}"); }
        }
    }
}

#[test]
fn binary_packing_requires_plain_lists_with_no_missing_values() {
    let binary = LogicalType::Scalar(ScalarType::Binary);
    let bytes = BinaryArray::from(vec![Some(b"x".as_slice()), Some(b"".as_slice())]);
    let missing = BinaryArray::from(vec![Some(b"x".as_slice()), None]);
    assert!(read_binary_list(&ListKind::List, &binary, true, &bytes).is_some());
    assert!(read_binary_list(&ListKind::Set, &binary, true, &bytes).is_none());
    assert!(read_binary_list(&ListKind::List, &binary, false, &bytes).is_none());
    assert!(read_binary_list(&ListKind::List, &binary, true, &missing).is_none());
}
