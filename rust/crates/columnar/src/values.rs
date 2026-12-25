use rtdb_value::ordered::StructFields;
use std::{borrow::Cow, sync::Arc};

use rtdb_budget::memory::MemoryBudget;

use arrow_array::{Array, ArrayRef, BinaryArray, FixedSizeBinaryArray, FixedSizeListArray, Float32Array, Float64Array, ListArray, MapArray, NullArray, RunArray, StringArray, StructArray, UnionArray, make_array, types::{BinaryType, Date32Type, Date64Type, Decimal128Type, Decimal256Type, Decimal32Type, Decimal64Type, DurationMicrosecondType, DurationMillisecondType, DurationNanosecondType, DurationSecondType, Float16Type, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type, Int8Type, IntervalDayTimeType, IntervalMonthDayNanoType, IntervalYearMonthType, Time32MillisecondType, Time32SecondType, Time64MicrosecondType, Time64NanosecondType, TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType, UInt16Type, UInt32Type, UInt64Type, UInt8Type}};
use arrow_buffer::{BooleanBuffer, MutableBuffer, NullBuffer, ScalarBuffer};
use arrow_data::transform::MutableArrayData;
use arrow_schema::{DataType, Field, Fields, UnionMode};
use rtdb_value::{error::{Anomaly, Result}, list_value::{ListBuilder, ListValue, ListView}, decimal_text::DecimalValue, logical::{IntervalUnit, ListKind, LogicalType, RunEndWidth, ScalarType, TimeUnit}, value::Value};

use crate::{EntityIdRef, entity_id::borrow_id_scalar, from_field, leg_name, to_field};

/// Builds arrays with exact logical value types; numeric coercions belong to expressions.
/// Undefined cells are accepted only for bottom-typed fields.
/// Calendar objects use the vector object writer's truncating day and wrapping millisecond conversions.
pub fn build_array(logical: &LogicalType, values: &[Value]) -> Result<ArrayRef> {
    crate::build_funded_column(logical, values, &unbounded_value_budget()).map(|column| Arc::clone(column.array()))
}

pub fn build_array_refs(logical: &LogicalType, values: &[&Value]) -> Result<ArrayRef> {
    crate::build_funded_column_refs(logical, values, &unbounded_value_budget()).map(|column| Arc::clone(column.array()))
}

/// Builds a column from scalar evaluation results using bounded temporary cell storage.
pub fn copy_evaluated_cells(
    ty: &LogicalType, rows: usize, memory: &Arc<rtdb_budget::memory::MemoryBudget>,
    bound: impl FnMut(usize) -> Result<usize>, read: impl FnMut(usize) -> Result<Value>,
) -> Result<(ArrayRef, Arc<rtdb_budget::memory::MemoryReservation>)> {
    let column = crate::values_funded::copy_evaluated_funded_column(ty, rows, memory, bound, read)?;
    Ok((Arc::clone(column.array()), memory.reserve(0)?))
}

/// Reconstructs typed cells without revalidating decimal precision against their stored coefficients.
/// Every nonnull value must belong to its target logical type, including exact decimal parameters.
/// Coefficient width is checked; values are neither rescaled nor relabeled.
/// Unadmitted calendar objects are rejected, including nested cells.
/// Use `copy_funded_column` when the output must draw from a caller-supplied budget.
pub fn copy_array(logical: &LogicalType, values: &[Value]) -> Result<ArrayRef> {
    crate::copy_funded_column(logical, values, &unbounded_value_budget()).map(|column| Arc::clone(column.array()))
}

/// Copies existing logical cells from borrowed values without cloning them.
pub fn copy_array_refs(logical: &LogicalType, values: &[&Value]) -> Result<ArrayRef> {
    crate::copy_funded_column_refs(logical, values, &unbounded_value_budget()).map(|column| Arc::clone(column.array()))
}

// These entry points are used where the caller already accounts for the output or builds fixtures.
fn unbounded_value_budget() -> Arc<MemoryBudget> {
    MemoryBudget::new(usize::MAX)
}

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
        if matches!(value, Value::Undefined) { return matches!(plain, LogicalType::Nothing); }
        if self.join_normal { return covers(plain, value); }
        let actual = value.logical_type();
        *plain == actual
            || matches!(plain, LogicalType::Maybe(inner) if **inner == actual || actual == LogicalType::Null)
            || plain.join(&actual) == *plain
    }
}

/// Whether `ty` is its own join: the canonical leg shape, one struct leg and one list leg per kind at every depth.
fn join_normal(ty: &LogicalType) -> bool {
    match ty {
        LogicalType::Nothing | LogicalType::Null | LogicalType::Scalar(_) => true,
        LogicalType::Maybe(inner) => matches!(inner.as_ref(), LogicalType::Scalar(_) | LogicalType::List { .. } | LogicalType::Struct(_)) && join_normal(inner),
        LogicalType::List { element, .. } => join_normal(element),
        LogicalType::Struct(fields) => fields.values().all(join_normal),
        LogicalType::Union(legs) => {
            let mut structs = 0;
            let mut kinds = std::collections::BTreeSet::new();
            legs.iter().filter(|leg| **leg != LogicalType::Null).count() >= 2 && legs.iter().all(|leg| match leg {
                LogicalType::Null | LogicalType::Scalar(_) => true,
                LogicalType::List { kind, element } => kinds.insert(kind.clone()) && join_normal(element),
                LogicalType::Struct(fields) => { structs += 1; structs == 1 && fields.values().all(join_normal) }
                _ => false,
            })
        }
        LogicalType::RunEndEncoded { .. } => false,
    }
}

/// `plain.join(value.logical_type()) == plain` for a join-normal `plain`, without building the value's type.
fn covers(plain: &LogicalType, value: &Value) -> bool {
    match (plain, value) {
        (_, Value::Undefined) => return true,
        (LogicalType::Null | LogicalType::Maybe(_), Value::Null) => return true,
        (LogicalType::Union(legs), Value::Null) => return legs.contains(&LogicalType::Null),
        (_, Value::Null) => return false,
        (LogicalType::Nothing, _) => return false,
        (LogicalType::Maybe(inner), _) => return covers_leg(inner, value),
        (LogicalType::Union(legs), _) => return legs.iter().any(|leg| covers_leg(leg, value)),
        (leg, _) => covers_leg(leg, value),
    }
}

fn covers_leg(leg: &LogicalType, value: &Value) -> bool {
    let nullable = |ty: &LogicalType| match ty {
        LogicalType::Null | LogicalType::Maybe(_) => true,
        LogicalType::Union(legs) => legs.contains(&LogicalType::Null),
        _ => false,
    };
    match value {
        Value::List(values) | Value::FixedSizeList(values) => {
            let kind = if matches!(value, Value::FixedSizeList(_)) {
                ListKind::FixedSizeList(i32::try_from(values.len()).unwrap_or(i32::MAX))
            } else { ListKind::List };
            match leg {
                LogicalType::List { kind: expected, element } if *expected == kind => {
                    match values.view() {
                        rtdb_value::list_value::ListView::Values(values) => values.iter().all(|value| covers(element, value)),
                        _ => match value.logical_type() {
                            LogicalType::List { element: actual, .. } => element.join(&actual) == **element,
                            _ => false,
                        },
                    }
                }
                _ => false,
            }
        }
        Value::Set(values) => {
            matches!(leg, LogicalType::List { kind, element } if *kind == ListKind::Set && values.iter().all(|value| covers(element, value)))
        }
        Value::Map { entries, sorted } => match leg {
            LogicalType::List { kind: ListKind::Map { sorted: expected }, element } => match element.as_ref() {
                LogicalType::Struct(fields) => expected == sorted
                    && fields.iter().all(|(name, ty)| name == "key" || name == "value" || nullable(ty))
                    && match (fields.get("key"), fields.get("value")) {
                        (Some(key), Some(item)) => entries.iter().all(|(k, v)| covers(key, k) && covers(item, v)),
                        _ => false,
                    },
                _ => false,
            },
            _ => false,
        },
        Value::Struct(values) => match leg {
            LogicalType::Struct(fields) => values.iter().all(|(name, value)| fields.get(name).is_some_and(|ty| covers(ty, value)))
                && fields.iter().all(|(name, ty)| values.contains_key(name) || nullable(ty)),
            _ => false,
        },
        value => match value.logical_type() {
            LogicalType::Scalar(actual) => matches!(leg, LogicalType::Scalar(scalar) if *scalar == actual),
            actual => leg.join(&actual) == *leg,
        },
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

pub fn build_struct_array(fields: Fields, arrays: &[ArrayRef], length: usize, nulls: Option<NullBuffer>) -> Result<ArrayRef> {
    let data = arrow_data::ArrayData::builder(DataType::Struct(fields)).len(length).nulls(nulls)
        .child_data(arrays.iter().map(|array| array.to_data()).collect()).build().map_err(super::arrow_error)?;
    Ok(make_array(data))
}

/// Constructs a list whose child layout may express nulls through a dense union.
pub fn build_list_array(item: Arc<Field>, offsets: ScalarBuffer<i32>, values: &ArrayRef, nulls: Option<NullBuffer>) -> Result<ArrayRef> {
    let length = offsets.len().checked_sub(1).ok_or_else(layout_error)?;
    let data = arrow_data::ArrayData::builder(DataType::List(item)).len(length).nulls(nulls)
        .add_buffer(offsets.into_inner()).add_child_data(values.to_data()).build().map_err(super::arrow_error)?;
    Ok(make_array(data))
}

/// Encodes the selected values of consecutive runs with the event writer's run-end layout.
pub fn pack_runs(data_type: &DataType, width: RunEndWidth, ends: Vec<usize>, values: &dyn Array) -> Result<ArrayRef> {
    let memory = unbounded_value_budget();
    let credit = rtdb_budget::credit::Credit::new(&memory);
    let ends = crate::values_funded::build_run_ends(width, &ends, &credit)?;
    crate::funded::assemble_run_array(data_type.clone(), ends.array().as_ref(), values)
}

pub(crate) fn same_representation(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::F32(a), Value::F32(b)) => a.to_bits() == b.to_bits(),
        (Value::F64(a), Value::F64(b)) => a.to_bits() == b.to_bits(),
        (Value::Set(a), Value::Set(b)) => a.len() == b.len() && a.iter().zip(b).all(|(a, b)| same_representation(a, b)),
        (Value::List(a), Value::List(b)) | (Value::FixedSizeList(a), Value::FixedSizeList(b)) => same_list_representation(a.view(), b.view()),
        (Value::Struct(a), Value::Struct(b)) => a.len() == b.len() && a.iter().zip(b).all(|((ak, av), (bk, bv))| ak == bk && same_representation(av, bv)),
        (Value::Map { entries: a, sorted: sa }, Value::Map { entries: b, sorted: sb }) => sa == sb && a.len() == b.len() && a.iter().zip(b).all(|((ak, av), (bk, bv))| same_representation(ak, bk) && same_representation(av, bv)),
        _ => left == right,
    }
}

fn same_list_representation(left: ListView<'_>, right: ListView<'_>) -> bool {
    if left.len() != right.len() { return false; }
    match (left, right) {
        (ListView::F32(left), ListView::F32(right)) => left.to_data() == right.to_data(),
        (ListView::F64(left), ListView::F64(right)) => left.to_data() == right.to_data(),
        (ListView::Numeric(left), ListView::Numeric(right))
            if !matches!(left.array().data_type(), DataType::Union(..))
                && left.array().data_type() == right.array().data_type()
                && left.field().metadata() == right.field().metadata() =>
            left.array().to_data() == right.array().to_data(),
        _ if left.is_packed_numeric() && right.is_packed_numeric() =>
            (0..left.len()).all(|index| match (left.numeric_component(index), right.numeric_component(index)) {
                (rtdb_value::numeric_list::NumericCell::F32(left), rtdb_value::numeric_list::NumericCell::F32(right)) => left.to_bits() == right.to_bits(),
                (rtdb_value::numeric_list::NumericCell::F64(left), rtdb_value::numeric_list::NumericCell::F64(right)) => left.to_bits() == right.to_bits(),
                (left, right) => left == right,
            }),
        _ => left.iter().zip(right.iter()).all(|(left, right)| same_representation(left.as_ref(), right.as_ref())),
    }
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

pub(crate) fn union_read_type<'a>(logical: &'a LogicalType, child: &Field) -> Result<Cow<'a, LogicalType>> {
    if let LogicalType::Union(legs) = logical
        && let Some(leg) = legs.iter().find(|leg| crate::schema::leg_name(leg).is_ok_and(|name| name == *child.name())) {
        return Ok(Cow::Borrowed(leg));
    }
    from_field(child).map(Cow::Owned)
}

/// `read_value` with the field's logical type already derived, so nested cells reuse their parent's types.
fn read_typed(logical: &LogicalType, field: &Field, array: &dyn Array, row: usize) -> Result<Value> {
    read_selected(logical, field, array, row, read)
}

fn read_selected<'a, T>(
    logical: &LogicalType, field: &Field, array: &'a dyn Array, row: usize,
    read_leaf: impl Fn(&LogicalType, &Field, &'a dyn Array, usize) -> Result<T> + Copy,
) -> Result<T> {
    if row >= array.len() { return Err(Anomaly::from_code(crate::errors::ROW_INDEX, "Cell index exceeds array length")); }
    if field.data_type() != array.data_type() { return Err(layout_error()); }
    if matches!(logical, LogicalType::Nothing) { return Err(Anomaly::from_code(crate::errors::ZERO_LEG_READ, "The bottom type has no values to read")); }
    if let DataType::RunEndEncoded(ends, values) = field.data_type() {
        let derived;
        let value = match logical { LogicalType::RunEndEncoded { value, .. } => value.as_ref(), _ => { derived = from_field(values)?; &derived } };
        fn read_run<'a, R: arrow_array::types::RunEndIndexType, T>(
            logical: &LogicalType, field: &Field, array: &'a dyn Array, row: usize,
            read_leaf: impl Fn(&LogicalType, &Field, &'a dyn Array, usize) -> Result<T> + Copy,
        ) -> Result<T> {
            let runs = downcast::<RunArray<R>>(array)?;
            read_selected(logical, field, runs.values().as_ref(), runs.get_physical_index(row), read_leaf)
        }
        return match ends.data_type() {
            DataType::Int16 => read_run::<Int16Type, _>(value, values, array, row, read_leaf),
            DataType::Int32 => read_run::<Int32Type, _>(value, values, array, row, read_leaf),
            DataType::Int64 => read_run::<Int64Type, _>(value, values, array, row, read_leaf),
            _ => Err(layout_error()),
        };
    }
    if let DataType::Union(fields, UnionMode::Dense) = field.data_type() {
        let union = downcast::<UnionArray>(array)?;
        let id = union.type_id(row);
        let child = fields.iter().find_map(|(child_id, field)| (child_id == id).then_some(field)).ok_or_else(layout_error)?;
        let leg = union_read_type(logical, child)?;
        return read_selected(&leg, child, union.child(id).as_ref(), union.value_offset(row), read_leaf);
    }
    if let LogicalType::Maybe(inner) = logical
        && array.is_valid(row)
    {
        return read_selected(inner, field, array, row, read_leaf);
    }
    read_leaf(logical, field, array, row)
}

fn read_id<'a, const EXECUTION: bool, const OWNED: bool>(
    logical: &LogicalType, field: &Field, array: &'a dyn Array, row: usize,
) -> Result<Option<EntityIdRef<'a>>> {
    if array.is_null(row) || *logical == LogicalType::Null { return Ok(None); }
    if let Some(id) = borrow_id_scalar(logical, array, row, EXECUTION, OWNED) { return Ok(Some(id)); }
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
    Err(crate::entity_id::invalid())
}

fn read(logical: &LogicalType, field: &Field, array: &dyn Array, row: usize) -> Result<Value> {
    if array.is_null(row) { return Ok(Value::Null); }
    match logical {
        LogicalType::Null => Ok(Value::Null),
        LogicalType::Scalar(scalar) => read_scalar(scalar, array, row),
        LogicalType::Struct(children) => {
            let array = downcast::<StructArray>(array)?;
            let DataType::Struct(fields) = field.data_type() else { return Err(layout_error()); };
            let mut values = StructFields::new();
            for (i, child) in fields.iter().enumerate() {
                let child_type = children.get(child.name()).ok_or_else(layout_error)?;
                let value = if matches!(child_type, LogicalType::Nothing) { Value::Undefined }
                    else { read_typed(child_type, child, array.column(i).as_ref(), row)? };
                values.insert(child.name().clone(), value);
            }
            Ok(Value::Struct(values))
        }
        LogicalType::List { kind, element } => read_list(kind, element, field, array, row),
        _ => Err(layout_error()),
    }
}

macro_rules! cell {
    ($array:expr, $row:expr, $kind:ty, $value:ident) => { Ok(Value::$value(crate::parts::cell::<$kind>($array, $row)?)) };
}

fn read_scalar(scalar: &ScalarType, array: &dyn Array, row: usize) -> Result<Value> {
    use ScalarType::*;
    match scalar {
        Bool => Ok(Value::Bool(crate::parts::flag(array, row)?)),
        I8 => cell!(array, row, Int8Type, I8), I16 => cell!(array, row, Int16Type, I16),
        I32 => cell!(array, row, Int32Type, I32), I64 => cell!(array, row, Int64Type, I64),
        U8 => cell!(array, row, UInt8Type, U8), U16 => cell!(array, row, UInt16Type, U16),
        U32 => cell!(array, row, UInt32Type, U32), U64 => cell!(array, row, UInt64Type, U64),
        F16 => Ok(Value::F16(crate::parts::cell::<Float16Type>(array, row)?.to_bits())),
        F32 => cell!(array, row, Float32Type, F32), F64 => cell!(array, row, Float64Type, F64),
        DateDay => cell!(array, row, Date32Type, DateDay), DateMilli => cell!(array, row, Date64Type, DateMilli),
        Oid => cell!(array, row, Int32Type, Oid), RegClass => cell!(array, row, Int32Type, RegClass), RegProc => cell!(array, row, Int32Type, RegProc),
        Utf8 => Ok(Value::Utf8(downcast::<StringArray>(array)?.value(row).to_owned())),
        Keyword => Ok(Value::Keyword(rtdb_value::id::Keyword::from_name(downcast::<StringArray>(array)?.value(row)))),
        Uri => { let text = downcast::<StringArray>(array)?.value(row); rtdb_value::uri::UriParts::parse(text)?; Ok(Value::Uri(text.to_owned())) },
        Binary => Ok(Value::Binary(crate::parts::bytes::<BinaryType>(array, row)?.to_vec())),
        FixedSizeBinary(_) => Ok(Value::FixedSizeBinary(crate::parts::fixed_bytes(array, row)?.to_vec())),
        Uuid => {
            let bytes = crate::parts::fixed_bytes(array, row)?;
            Ok(Value::Uuid(bytes.try_into().map_err(|_| layout_error())?))
        }
        Decimal { precision, scale, bit_width } => {
            let unscaled = match bit_width {
                32 => crate::parts::cell::<Decimal32Type>(array, row)?.to_be_bytes().to_vec(),
                64 => crate::parts::cell::<Decimal64Type>(array, row)?.to_be_bytes().to_vec(),
                128 => crate::parts::cell::<Decimal128Type>(array, row)?.to_be_bytes().to_vec(),
                256 => crate::parts::cell::<Decimal256Type>(array, row)?.to_be_bytes().to_vec(),
                _ => return Err(decimal_width()),
            };
            Ok(Value::Decimal(DecimalValue { unscaled, precision: *precision, scale: *scale, bit_width: *bit_width }))
        }
        Time { unit, bit_width } => {
            let value = match unit {
                TimeUnit::Second => i64::from(crate::parts::cell::<Time32SecondType>(array, row)?),
                TimeUnit::Millisecond => i64::from(crate::parts::cell::<Time32MillisecondType>(array, row)?),
                TimeUnit::Microsecond => crate::parts::cell::<Time64MicrosecondType>(array, row)?,
                TimeUnit::Nanosecond => crate::parts::cell::<Time64NanosecondType>(array, row)?,
            };
            Ok(Value::Time { value, unit: *unit, bit_width: *bit_width })
        }
        Timestamp { unit, timezone } => {
            let value = match unit {
                TimeUnit::Second => crate::parts::cell::<TimestampSecondType>(array, row)?,
                TimeUnit::Millisecond => crate::parts::cell::<TimestampMillisecondType>(array, row)?,
                TimeUnit::Microsecond => crate::parts::cell::<TimestampMicrosecondType>(array, row)?,
                TimeUnit::Nanosecond => crate::parts::cell::<TimestampNanosecondType>(array, row)?,
            };
            Value::timestamp(value, *unit, timezone.clone())
        }
        Duration(unit) => {
            let value = match unit {
                TimeUnit::Second => crate::parts::cell::<DurationSecondType>(array, row)?,
                TimeUnit::Millisecond => crate::parts::cell::<DurationMillisecondType>(array, row)?,
                TimeUnit::Microsecond => crate::parts::cell::<DurationMicrosecondType>(array, row)?,
                TimeUnit::Nanosecond => crate::parts::cell::<DurationNanosecondType>(array, row)?,
            };
            Ok(Value::Duration { value, unit: *unit })
        }
        Interval(IntervalUnit::YearMonth) => cell!(array, row, IntervalYearMonthType, IntervalYearMonth),
        Interval(IntervalUnit::DayTime) => {
            let value = crate::parts::cell::<IntervalDayTimeType>(array, row)?;
            Ok(Value::IntervalDayTime { days: value.days, milliseconds: value.milliseconds })
        }
        Interval(IntervalUnit::MonthDayNano) => {
            let value = crate::parts::cell::<IntervalMonthDayNanoType>(array, row)?;
            Ok(Value::IntervalMonthDayNano { months: value.months, days: value.days, nanoseconds: value.nanoseconds })
        }
        IntervalMonthDayMicro => {
            let value = crate::parts::cell::<IntervalMonthDayNanoType>(array, row)?;
            Ok(Value::IntervalMonthDayMicro { months: value.months, days: value.days, nanoseconds: value.nanoseconds })
        }
    }
}

fn read_list(kind: &ListKind, element: &LogicalType, field: &Field, array: &dyn Array, row: usize) -> Result<Value> {
    let (child_field, values) = match field.data_type() {
        DataType::List(child) => (child, downcast::<ListArray>(array)?.value(row)),
        DataType::FixedSizeList(child, _) => (child, downcast::<FixedSizeListArray>(array)?.value(row)),
        DataType::Map(child, _) => (child, Arc::new(downcast::<MapArray>(array)?.value(row)) as ArrayRef),
        _ => return Err(layout_error()),
    };
    if matches!(kind, ListKind::List | ListKind::FixedSizeList(_)) && child_field.metadata().is_empty() {
        let ty = match element { LogicalType::Maybe(inner) => inner.as_ref(), ty => ty };
        let admit = |list| match kind { ListKind::List => Value::List(list), _ => Value::FixedSizeList(list) };
        if matches!(ty, LogicalType::Scalar(ScalarType::F32)) && let Some(array) = values.as_any().downcast_ref::<Float32Array>() {
            return Ok(admit(ListValue::from_f32(copy_float_components(array)?)));
        }
        if matches!(ty, LogicalType::Scalar(ScalarType::F64)) && let Some(array) = values.as_any().downcast_ref::<Float64Array>() {
            return Ok(admit(ListValue::from_f64(copy_float_components(array)?)));
        }
    }
    if matches!(kind, ListKind::List | ListKind::FixedSizeList(_))
        && ListValue::supports_numeric_arrow(child_field)
        && crate::schema::numeric_field_matches(child_field, element)?
    {
        let copied = copy_numeric_components(values.as_ref())?;
        let packed = ListValue::from_numeric_arrow(Arc::clone(child_field), copied).ok_or_else(layout_error)?;
        return Ok(if matches!(kind, ListKind::List) { Value::List(packed) } else { Value::FixedSizeList(packed) });
    }
    if matches!(kind, ListKind::List | ListKind::FixedSizeList(_))
        && packable_list_children(child_field, values.as_ref())
    {
        if let Some(span) = numeric_list_span(child_field, values.as_ref(), 0..values.len(), element)
            && let Some(list) = repack_numeric_list(&span, false)
        {
            return Ok(if matches!(kind, ListKind::List) { Value::List(list) } else { Value::FixedSizeList(list) });
        }
        if from_field(child_field).ok().as_ref() == Some(element)
            && numeric_aliases_agree(child_field, values.as_ref(), 0..values.len(), element) == Some(true)
            && let Some(list) = repack_scalar_list(child_field, values.as_ref(), 0..values.len(), false, || Ok(()))?
        {
            return Ok(if matches!(kind, ListKind::List) { Value::List(list) } else { Value::FixedSizeList(list) });
        }
    }
    let values = (0..values.len()).map(|index| read_typed(element, child_field, values.as_ref(), index)).collect::<Result<Vec<_>>>()?;
    match kind {
        ListKind::List => Ok(Value::list(values)),
        ListKind::Set => Ok(Value::Set(values)),
        ListKind::FixedSizeList(_) => Ok(Value::FixedSizeList(values.into())),
        ListKind::TimestampTzRange => {
            if let [Value::Timestamp { value: lower, .. }, Value::Timestamp { value: upper, .. }] = values.as_slice() {
                Ok(Value::TimestampTzRange { lower: *lower, upper: *upper })
            } else { Err(Anomaly::from_code(crate::errors::TIMESTAMP_RANGE, "Timestamp range requires two non-null timestamps")) }
        }
        ListKind::Map { sorted } => {
            let entries = values.into_iter().map(|entry| match entry {
                Value::Struct(mut fields) => {
                    let key = fields.remove("key").ok_or_else(layout_error)?;
                    let value = fields.remove("value").ok_or_else(layout_error)?;
                    Ok((key, value))
                }
                _ => Err(layout_error()),
            }).collect::<Result<Vec<_>>>()?;
            Ok(Value::Map { entries, sorted: *sorted })
        }
    }
}

// Packing can preserve scalar children and nulls, but never a present nested value.
fn packable_list_children(field: &Field, array: &dyn Array) -> bool {
    fn has_nested_leaf(ty: &DataType) -> bool {
        match ty {
            DataType::Union(fields, UnionMode::Dense) => fields.iter().any(|(_, field)| has_nested_leaf(field.data_type())),
            DataType::RunEndEncoded(_, field) => has_nested_leaf(field.data_type()),
            _ => ty.is_nested(),
        }
    }

    let ty = field.data_type();
    if !has_nested_leaf(ty) { return true; }
    matches!(ty, DataType::Union(_, UnionMode::Dense) | DataType::RunEndEncoded(..))
        && (0..array.len()).all(|row| {
            (crate::ArrowCell { field, array, row }).physical().is_ok_and(|cell| {
                !cell.field.data_type().is_nested() || cell.array.is_null(cell.row)
            })
        })
}

pub(crate) fn numeric_list_span<'a>(
    field: &'a Field, array: &'a dyn Array, range: std::ops::Range<usize>, element: &LogicalType,
) -> Option<rtdb_value::numeric_list::NumericSpan<'a>> {
    if &from_field(field).ok()? != element { return None; }
    if !numeric_aliases_agree(field, array, range.clone(), element)? { return None; }
    rtdb_value::numeric_list::NumericSpan::selected(field, array, range)
}

fn numeric_aliases_agree(
    field: &Field, array: &dyn Array, range: std::ops::Range<usize>, element: &LogicalType,
) -> Option<bool> {
    match field.data_type() {
        DataType::Union(fields, UnionMode::Dense) => {
            let union = array.as_any().downcast_ref::<UnionArray>()?;
            for (tag, child) in fields.iter() {
                let actual = from_field(child).ok()?;
                let reinterpreted = matches!(element, LogicalType::Union(legs) if legs.iter().any(|leg|
                    leg_name(leg).is_ok_and(|name| &name == child.name()) && !actual.legs().contains(leg)));
                let nested = matches!(child.data_type(), DataType::Union(..));
                if !reinterpreted && !nested { continue; }
                let values = union.child(tag).as_ref();
                for i in range.clone().filter(|&i| union.type_id(i) == tag) {
                    let offset = union.value_offset(i);
                    if nested {
                        if reinterpreted || !numeric_aliases_agree(child, values, offset..offset + 1, &actual)? { return Some(false); }
                    } else if !values.is_null(offset) {
                        return Some(false);
                    }
                }
            }
            Some(true)
        }
        DataType::RunEndEncoded(ends, child) if matches!(child.data_type(), DataType::Union(..)) => {
            let LogicalType::RunEndEncoded { value, .. } = element else { return None; };
            macro_rules! run {
                ($ty:ty) => {{
                    let runs = array.as_any().downcast_ref::<RunArray<$ty>>()?;
                    if range.is_empty() { return Some(true); }
                    let start = runs.get_physical_index(range.start);
                    let end = runs.get_physical_index(range.end - 1);
                    numeric_aliases_agree(child, runs.values().as_ref(), start..end + 1, value)
                }};
            }
            match ends.data_type() {
                DataType::Int16 => run!(Int16Type),
                DataType::Int32 => run!(Int32Type),
                DataType::Int64 => run!(Int64Type),
                _ => None,
            }
        }
        _ => Some(true),
    }
}

pub fn repack_numeric_list(span: &rtdb_value::numeric_list::NumericSpan<'_>, signed: bool) -> Option<ListValue> {
    let mut builder = ListBuilder::with_capacity(span.len());
    for value in span.iter() {
        if !builder.try_push_numeric(if signed { value.signed() } else { value }) { return None; }
    }
    Some(builder.finish())
}

pub fn repack_scalar_list(
    field: &Field, array: &dyn Array, range: std::ops::Range<usize>, signed: bool, reserve: impl FnOnce() -> Result<()>,
) -> Result<Option<ListValue>> {
    use rtdb_value::scalar_list::ScalarList;
    if field.data_type() != array.data_type() || range.start > range.end || range.end > array.len()
        || (ScalarList::supported_type(field).is_none()
            && !matches!(field.data_type(), DataType::Union(_, UnionMode::Dense) | DataType::RunEndEncoded(..)))
    {
        return Ok(None);
    }
    let mut representative: Option<&Field> = None;
    for row in range.clone() {
        let cell = (crate::ArrowCell { field, array, row }).physical()?;
        if cell.is_undefined()? { return Ok(None); }
        if cell.is_null()? { continue; }
        if let Some(first) = representative {
            if first.data_type() != cell.field.data_type()
                || first.metadata() != cell.field.metadata() && ScalarList::supported_type(first) != ScalarList::supported_type(cell.field)
            {
                return repack_mixed_scalar_list(field, array, range, signed, reserve);
            }
        } else {
            if ScalarList::supported_type(cell.field).is_none() {
                return repack_mixed_scalar_list(field, array, range, signed, reserve);
            }
            representative = Some(cell.field);
        }
    }
    let Some(representative) = representative else { return Ok(None); };
    reserve()?;
    let mut inputs = Vec::<&dyn Array>::new();
    let mut cells = Vec::with_capacity(range.len());
    for row in range {
        let cell = (crate::ArrowCell { field, array, row }).physical()?;
        let slot = if cell.is_null()? { None } else {
            let source = inputs.iter().position(|&source| std::ptr::eq(source, cell.array)).unwrap_or_else(|| {
                inputs.push(cell.array);
                inputs.len() - 1
            });
            Some((source, cell.row))
        };
        cells.push(slot);
    }
    let copied = crate::copy_nullable_cells(&inputs, &cells)?;
    let output = to_field("value", &LogicalType::Scalar(ScalarList::supported_type(representative).ok_or_else(layout_error)?))?;
    ListValue::from_scalar_arrow(Arc::new(output.with_nullable(copied.null_count() != 0)), copied)
}

struct ScalarListLeg<'a> {
    ty: LogicalType,
    inputs: Vec<(&'a dyn Array, Option<ArrayRef>)>,
    picks: Vec<(usize, usize)>,
}

#[allow(clippy::indexing_slicing, reason = "Each row records the leg and the pick that it was pushed as.")]
fn repack_mixed_scalar_list(
    field: &Field, array: &dyn Array, range: std::ops::Range<usize>, signed: bool, reserve: impl FnOnce() -> Result<()>,
) -> Result<Option<ListValue>> {
    use rtdb_value::scalar_list::ScalarList;
    for row in range.clone() {
        let cell = (crate::ArrowCell { field, array, row }).physical()?;
        if cell.is_undefined()? || !cell.is_null()? && ScalarList::leaf_type(cell.field).is_none() { return Ok(None); }
    }
    reserve()?;
    let mut legs = Vec::<ScalarListLeg<'_>>::new();
    let mut rows = Vec::with_capacity(range.len());
    let mut nulls = 0;
    for row in range {
        let cell = (crate::ArrowCell { field, array, row }).physical()?;
        let raw_type = if cell.is_null()? { LogicalType::Null }
            else { ScalarList::leaf_type(cell.field).ok_or_else(layout_error)? };
        let ty = if signed { crate::execution_type(&raw_type) } else { raw_type.clone() };
        let tag = legs.iter().position(|leg| leg.ty == ty).unwrap_or_else(|| {
            legs.push(ScalarListLeg { ty: ty.clone(), inputs: Vec::new(), picks: Vec::new() });
            legs.len() - 1
        });
        let leg = &mut legs[tag];
        if ty == LogicalType::Null {
            rows.push((tag, nulls));
            nulls += 1;
            continue;
        }
        let source = if let Some(source) = leg.inputs.iter().position(|(input, _)| std::ptr::eq(*input, cell.array)) {
            source
        } else {
            let converted = if ty != raw_type {
                let source = Arc::new(to_field("value", &raw_type)?);
                let mut list = ListValue::from_numeric_arrow(source, make_array(cell.array.to_data())).ok_or_else(layout_error)?;
                list.admit_signed();
                Some(list.packed_column().ok_or_else(layout_error)?.1)
            } else { None };
            leg.inputs.push((cell.array, converted));
            leg.inputs.len() - 1
        };
        rows.push((tag, leg.picks.len()));
        leg.picks.push((source, cell.row));
    }
    let logical = LogicalType::join_all(legs.iter().map(|leg| &leg.ty));
    let output = Arc::new(to_field("value", &logical)?);
    let DataType::Union(fields, _) = output.data_type() else {
        let Some(leg) = legs.iter().find(|leg| leg.ty != LogicalType::Null) else { return Ok(None); };
        let inputs = leg.inputs.iter().map(|(input, converted)| converted.as_deref().unwrap_or(*input)).collect::<Vec<_>>();
        let picks = rows.into_iter().map(|(tag, offset)| (legs[tag].ty != LogicalType::Null).then(|| leg.picks[offset]))
            .collect::<Vec<_>>();
        let array = crate::copy_nullable_cells(&inputs, &picks)?;
        return Ok(if ListValue::supports_numeric_arrow(&output) {
            ListValue::from_numeric_arrow(output, array)
        } else {
            ListValue::from_scalar_arrow(output, array)?
        });
    };
    let tags = rows.iter().map(|(tag, _)| i8::try_from(*tag).map_err(|_| layout_error())).collect::<Result<Vec<_>>>()?;
    let offsets = rows.iter().map(|(_, offset)| i32::try_from(*offset).map_err(|_| layout_error())).collect::<Result<Vec<_>>>()?;
    let children = legs.iter().map(|leg| {
        if leg.ty == LogicalType::Null { return Ok(Arc::new(NullArray::new(nulls)) as ArrayRef); }
        let inputs = leg.inputs.iter().map(|(input, converted)| converted.as_deref().unwrap_or(*input)).collect::<Vec<_>>();
        crate::copy_selected_cells(&inputs, &leg.picks)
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
    let mut valid = MutableBuffer::new(crate::builders::bit_run::bytes_for(page.len()));
    valid.resize(crate::builders::bit_run::bytes_for(page.len()), 0);
    let nulls = page.put(&mut values, valid.as_slice_mut(), 0, |value| value);
    let nulls = (nulls != 0).then(|| NullBuffer::new(BooleanBuffer::new(valid.into(), 0, page.len())));
    Ok(arrow_array::PrimitiveArray::new(values.into(), nulls))
}

#[allow(clippy::indexing_slicing, reason = "Arrow admits only type ids from 0 to 127 that name a field, and each table has a slot for each id.")]
fn copy_numeric_components(values: &dyn Array) -> Result<ArrayRef> {
    let length = values.len();
    i32::try_from(length).map_err(|_| layout_error())?;
    let data = values.to_data();
    let DataType::Union(fields, UnionMode::Dense) = values.data_type() else {
        let mut copy = MutableArrayData::new(vec![&data], false, length);
        copy.extend(0, 0, length);
        return Ok(make_array(copy.freeze()));
    };

    let union = downcast::<UnionArray>(values)?;
    let mut lengths = [0_i32; 128];
    let mut offsets = Vec::with_capacity(length);
    for &tag in union.type_ids().iter() {
        let count = &mut lengths[tag as usize];
        offsets.push(*count);
        *count += 1;
    }
    let mut positions = [0; 128];
    let mut children = fields.iter().zip(data.child_data()).enumerate().map(|(position, ((tag, _), child))| {
        positions[tag as usize] = position;
        MutableArrayData::new(vec![child], false, lengths[tag as usize] as usize)
    }).collect::<Vec<_>>();
    let mut pending = [(0, 0); 128];
    for (&tag, &offset) in union.type_ids().iter().zip(union.offsets().ok_or_else(layout_error)?.iter()) {
        let (start, end) = &mut pending[tag as usize];
        let offset = offset as usize;
        if offset != *end {
            if start != end { children[positions[tag as usize]].extend(0, *start, *end); }
            *start = offset;
        }
        *end = offset + 1;
    }
    let children = fields.iter().zip(children).map(|((tag, _), mut child)| {
        let (start, end) = pending[tag as usize];
        if start != end { child.extend(0, start, end); }
        make_array(child.freeze())
    }).collect();
    let tags = ScalarBuffer::from(union.type_ids().to_vec());
    let copied = UnionArray::try_new(fields.clone(), tags, Some(offsets.into()), children).map_err(super::arrow_error)?;
    Ok(Arc::new(copied))
}

fn downcast<T: 'static>(array: &dyn Array) -> Result<&T> { array.as_any().downcast_ref().ok_or_else(layout_error) }
pub(crate) fn layout_error() -> Anomaly { Anomaly::from_code(crate::errors::ARRAY_LAYOUT, "Arrow array and logical field layout disagree") }
pub(crate) fn decimal_width() -> Anomaly { Anomaly::from_code(crate::errors::DECIMAL_WIDTH, "Decimal coefficient must fill its declared signed width") }
pub(crate) fn run_overflow() -> Anomaly { Anomaly::from_code(crate::errors::RUN_END_OVERFLOW, "Array length exceeds its run-end index width") }

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Decimal128Array, Int16Array, Int32Array, Int64Array, UInt32Array, UInt64Array};
    use arrow_buffer::{OffsetBuffer, i256};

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
        let ty = list_type.run_end_encoded(RunEndWidth::I32).unwrap();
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
        use rtdb_value::list_value::{ListValue, ListView};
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
        let decimal = rtdb_value::decimal_arrow::with_decimal_parameters(
            Field::new("decimal-12--400-128", DataType::Decimal128(12, 1), false).with_metadata(label.clone()),
            rtdb_value::decimal_arrow::DecimalParameters { precision: 12, scale: -400, bit_width: 128 },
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
        assert!(matches!(span.get(1), Some(rtdb_value::numeric_list::NumericCell::U32(u32::MAX))));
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
        assert_eq!(first.numeric_list_span_range(2..3).unwrap().get(0), Some(rtdb_value::numeric_list::NumericCell::U32(u32::MAX)));

        let expected = Value::list(vec![Value::U32(u32::MAX), Value::U32(u32::MAX), Value::F64(-0.0), Value::F64(-0.0), Value::Null]);
        let decoded = read_value(&field, &list, 1).unwrap();
        assert_eq!(decoded, expected);
        let span = crate::ArrowCell { field: &field, array: &list, row: 1 }.numeric_list_span().unwrap();
        assert!(matches!(span.get(2), Some(rtdb_value::numeric_list::NumericCell::F64(v)) if v.to_bits() == (-0.0_f64).to_bits()));
        assert_eq!(span.get(4), Some(rtdb_value::numeric_list::NumericCell::Null));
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
        let expected = Value::list(vec![Value::Keyword(rtdb_value::id::Keyword::from_name("b")), Value::Null,
            Value::Keyword(rtdb_value::id::Keyword::from_name("a"))]);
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
        let keyword = Value::Keyword(rtdb_value::id::Keyword::from_name("tag"));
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
            Value::TimestampTzRange { lower: 0, upper: 1 },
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
