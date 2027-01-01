//! Typed rows as Arrow columns, the same for an answer on the wire and for one in the process of its database.
//! No row is encoded here: an adapter writes the batches as Arrow IPC.

#[path = "arrow_rows_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod arrow_rows_step;

use rtdb_schema::model::ColumnRules;
use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Decimal128Array, FixedSizeBinaryArray, FixedSizeListArray, Float32Array, Float64Array, Int64Array,
    ListArray, RecordBatch, StringArray, StructArray, TimestampMicrosecondArray, UInt64Array,
    builder::{BinaryBuilder, ListBuilder},
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field, Schema};

use super::column_layout::{Bytes, Complex, Layout, Primitive, layout};
use super::{
    ARROW_ORIGIN, ARROW_ORIGIN_DATABASE, ARROW_SYSTEM_FROM, AdapterOrigin, AdapterRow, arrow_answer::SCORE, arrow_field,
    primary::{arrow_point_fields, arrow_struct_fields, arrow_timestamp_type},
};
use rtdb_schema::model::{ColumnDef, ColumnType, EXPIRES, F32, F64, FieldType, ID, Row, TableDef, UNITS, VALID_FROM, VALID_TO, ValidTime, Value};

/// The columns that every stream of typed rows begins with.
pub fn system_fields() -> Vec<Field> {
    vec![
        Field::new(ID, DataType::Binary, false),
        Field::new(UNITS, DataType::List(Arc::new(Field::new("item", DataType::Binary, false))), false),
        Field::new(VALID_FROM, arrow_timestamp_type(), true),
        Field::new(VALID_TO, arrow_timestamp_type(), true),
        Field::new(EXPIRES, arrow_timestamp_type(), true),
    ]
}

/// What a read attaches to each answered row.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct ReadExtra {
    pub origin: u64,
    /// The ancestor database that wrote the version; `None` for this database.
    pub origin_database: Option<[u8; 16]>,
    pub score: Option<f64>,
    /// Commit system time in microseconds since the Unix epoch when `PrimaryRows.include_system_from` is true.
    pub system_from: Option<i64>,
}

impl ReadExtra {
    pub fn of(origin: &AdapterOrigin, score: Option<f64>) -> Self {
        let (origin, origin_database) = match origin {
            AdapterOrigin::Committed { database, position } => (*position, *database),
            AdapterOrigin::Staged => (0, None),
        };
        Self { origin, origin_database, score, system_from: None }
    }
}

pub enum ReadExtras<'a> {
    Rows(&'a [ReadExtra]),
    RowsWithSystemFrom(&'a [ReadExtra]),
    Ranked(&'a [ReadExtra]),
}

const MISMATCH: &str = "a typed value does not fit its column";

/// One column of a declared type. A value of another type is refused.
pub fn build(ty: &ColumnType, values: &[&Value]) -> Result<ArrayRef, &'static str> {
    match layout(ty) {
        Layout::Primitive(kind) => build_scalar(kind, values),
        Layout::Bytes(kind) => build_bytes(kind, values),
        Layout::Complex(kind) => build_complex(ty, kind, values),
        Layout::Decimal(precision, scale) => build_decimal(ty, precision, scale, values),
    }
}

fn build_complex(ty: &ColumnType, kind: Complex<'_>, values: &[&Value]) -> Result<ArrayRef, &'static str> {
    match kind {
        Complex::Vector(dims) => build_vector(dims, values),
        Complex::Point => build_points(values),
        Complex::List(element) => build_list(ty, element, values),
        Complex::Struct(fields) => build_struct(ty, fields, values),
    }
}

fn build_bytes(kind: Bytes, values: &[&Value]) -> Result<ArrayRef, &'static str> {
    match kind {
        Bytes::Text => strings(values),
        Bytes::Geometry => geometries(values),
        Bytes::Binary | Bytes::Id => binaries(values),
    }
}

fn build_decimal(ty: &ColumnType, precision: u8, scale: u8, values: &[&Value]) -> Result<ArrayRef, &'static str> {
    let coefficients = values.iter().map(|value| match value {
        Value::Null => Ok(None),
        Value::Decimal { unscaled, .. } if ty.admits(value) => Ok(Some(*unscaled)),
        _ => Err(MISMATCH),
    }).collect::<Result<Decimal128Array, _>>()?;
    Ok(Arc::new(coefficients.with_precision_and_scale(precision, scale as i8).map_err(|_| MISMATCH)?))
}

fn build_scalar(kind: Primitive, values: &[&Value]) -> Result<ArrayRef, &'static str> {
    match kind {
        Primitive::Bool => booleans(values),
        Primitive::Int64 => integers(values),
        Primitive::Float64 => floats(values),
        Primitive::Timestamp => timestamp_values(values),
    }
}

fn booleans(values: &[&Value]) -> Result<ArrayRef, &'static str> {
    Ok(Arc::new(values.iter().map(|value| match value {
        Value::Bool(value) => Ok(Some(*value)),
        Value::Null => Ok(None),
        _ => Err(MISMATCH),
    }).collect::<Result<BooleanArray, _>>()?))
}

fn integers(values: &[&Value]) -> Result<ArrayRef, &'static str> {
    Ok(Arc::new(values.iter().map(|value| match value {
        Value::Int64(value) => Ok(Some(*value)),
        Value::Null => Ok(None),
        _ => Err(MISMATCH),
    }).collect::<Result<Int64Array, _>>()?))
}

fn floats(values: &[&Value]) -> Result<ArrayRef, &'static str> {
    Ok(Arc::new(values.iter().map(|value| match value {
        Value::Float64(F64(value)) => Ok(Some(*value)),
        Value::Null => Ok(None),
        _ => Err(MISMATCH),
    }).collect::<Result<Float64Array, _>>()?))
}

fn strings(values: &[&Value]) -> Result<ArrayRef, &'static str> {
    Ok(Arc::new(values.iter().map(|value| match value {
        Value::Utf8(value) => Ok(Some(value.as_str())),
        Value::Null => Ok(None),
        _ => Err(MISMATCH),
    }).collect::<Result<StringArray, _>>()?))
}

fn geometries(values: &[&Value]) -> Result<ArrayRef, &'static str> {
    Ok(Arc::new(values.iter().map(|value| match value {
        Value::Geometry(wkb) => Ok(Some(wkb.as_slice())),
        Value::Null => Ok(None),
        _ => Err(MISMATCH),
    }).collect::<Result<BinaryArray, _>>()?))
}

fn binaries(values: &[&Value]) -> Result<ArrayRef, &'static str> {
    Ok(Arc::new(values.iter().map(|value| match value {
        Value::Binary(value) | Value::Id(value) => Ok(Some(value.as_slice())),
        Value::Null => Ok(None),
        _ => Err(MISMATCH),
    }).collect::<Result<BinaryArray, _>>()?))
}

fn timestamp_values(values: &[&Value]) -> Result<ArrayRef, &'static str> {
    Ok(Arc::new(values.iter().map(|value| match value {
        Value::Timestamp(value) => Ok(Some(*value)),
        Value::Null => Ok(None),
        _ => Err(MISMATCH),
    }).collect::<Result<TimestampMicrosecondArray, _>>()?.with_timezone("UTC")))
}

fn build_vector(dims: u16, values: &[&Value]) -> Result<ArrayRef, &'static str> {
    let width = usize::from(dims);
    let mut items = Vec::with_capacity(values.len() * width);
    let mut valid = Vec::with_capacity(values.len());
    for value in values {
        let vector = match value { Value::Vector(items) => Some(items), _ => None };
        let present = arrow_rows_step::vector_validity(value.is_null(), vector.map(Vec::len), width).ok_or(MISMATCH)?;
        valid.push(present);
        if let Some(vector) = vector {
            items.extend(vector.iter().map(|F32(item)| *item));
        } else {
            items.extend(std::iter::repeat_n(0.0, width));
        }
    }
    let valid = NullBuffer::from(valid);
    let items = Float32Array::new(items.into(), marks_below(&valid).map(|marks| marks.expand(width)));
    let item = Arc::new(Field::new("item", DataType::Float32, false));
    Ok(Arc::new(FixedSizeListArray::try_new(item, i32::from(dims), Arc::new(items), Some(valid))
        .map_err(|_| MISMATCH)?))
}

fn point_coordinates(value: &Value) -> Result<Option<(f64, f64)>, &'static str> {
    match value {
        Value::Point { lon: F64(lon), lat: F64(lat) } => Ok(Some((*lon, *lat))),
        Value::Null => Ok(None),
        _ => Err(MISMATCH),
    }
}

fn build_points(values: &[&Value]) -> Result<ArrayRef, &'static str> {
    let (mut lons, mut lats, mut valid) = (Vec::new(), Vec::new(), Vec::new());
    for value in values {
        let point = point_coordinates(value)?;
        valid.push(point.is_some());
        let (lon, lat) = point.unwrap_or_default();
        lons.push(lon);
        lats.push(lat);
    }
    let valid = NullBuffer::from(valid);
    let axis = |degrees: Vec<f64>| Arc::new(Float64Array::new(degrees.into(), marks_below(&valid).cloned())) as ArrayRef;
    let columns = vec![axis(lons), axis(lats)];
    Ok(Arc::new(StructArray::try_new(arrow_point_fields(), columns, Some(valid)).map_err(|_| MISMATCH)?))
}

fn list_values<'a>(ty: &ColumnType, value: &'a Value) -> Result<Option<&'a [Value]>, &'static str> {
    match value {
        Value::List(list) if ty.holds(value) => Ok(Some(list)),
        Value::Null => Ok(None),
        _ => Err(MISMATCH),
    }
}

fn build_list(ty: &ColumnType, element: &ColumnType, values: &[&Value]) -> Result<ArrayRef, &'static str> {
    let mut lengths = Vec::with_capacity(values.len());
    let mut items = Vec::new();
    let mut valid = Vec::with_capacity(values.len());
    for value in values {
        let start = items.len();
        let list = list_values(ty, value)?;
        valid.push(list.is_some());
        if let Some(list) = list { items.extend(list.iter()); }
        lengths.push(arrow_rows_step::list_length(start, items.len()));
    }
    let child = build(element, &items)?;
    Ok(Arc::new(ListArray::try_new(
        Arc::new(arrow_field("item", element, true)), OffsetBuffer::from_lengths(lengths),
        child, Some(NullBuffer::from(valid)),
    ).map_err(|_| MISMATCH)?))
}

fn struct_validity(ty: &ColumnType, values: &[&Value]) -> Result<Vec<bool>, &'static str> {
    values.iter().map(|value| {
        let fits = matches!(value, Value::Struct(_)) && ty.holds(value);
        arrow_rows_step::nested_validity(value.is_null(), fits).ok_or(MISMATCH)
    }).collect()
}

fn member_value<'a>(value: &'a Value, name: &str) -> &'a Value {
    match value {
        Value::Struct(members) => members.get(name).unwrap_or(&Value::Null),
        _ => &Value::Null,
    }
}

fn build_struct(ty: &ColumnType, fields: &[FieldType], values: &[&Value]) -> Result<ArrayRef, &'static str> {
    let valid = struct_validity(ty, values)?;
    if let Some(rows) = arrow_rows_step::empty_record(fields.len(), values.len()) {
        return Ok(Arc::new(StructArray::new_empty_fields(rows, Some(NullBuffer::from(valid)))));
    }
    let columns = fields.iter().map(|field_type| {
        let children: Vec<&Value> = values.iter().map(|value| member_value(value, &field_type.name)).collect();
        build(&field_type.ty, &children)
    }).collect::<Result<Vec<_>, _>>()?;
    Ok(Arc::new(StructArray::try_new(arrow_struct_fields(fields), columns, Some(NullBuffer::from(valid))).map_err(|_| MISMATCH)?))
}

/// What the children of a column say of its rows. They are null where the column is, as in a page that is cleared.
fn marks_below(valid: &NullBuffer) -> Option<&NullBuffer> { arrow_rows_step::propagate_nulls(valid.null_count()).then_some(valid) }

/// One nullable column of times in UTC.
pub fn timestamps(values: impl Iterator<Item = Option<i64>>) -> ArrayRef {
    Arc::new(TimestampMicrosecondArray::from_iter(values).with_timezone("UTC"))
}

/// How a stream says from when a row is valid. One that always is states nothing.
pub fn valid_from(row: &Row) -> Option<i64> { arrow_rows_step::encoded_from(row.valid == ValidTime::ALWAYS, row.valid.from) }

/// The batch that a cell would answer with these rows of `def`, for a caller in the process of the database.
/// `system_from` holds the commit time of each row, if the read asked for them.
pub fn answered_batch(def: &TableDef, rows: &[AdapterRow], system_from: Option<&[Option<i64>]>) -> Result<RecordBatch, &'static str> {
    if !arrow_rows_step::system_times(rows.len(), system_from.map(<[_]>::len)) { return Err("a read row lacks its system time"); }
    let mut extras: Vec<_> = rows.iter().map(|(_, origin)| ReadExtra::of(origin, None)).collect();
    if let Some(times) = system_from {
        for (extra, &time) in extras.iter_mut().zip(times) { extra.system_from = time; }
    }
    let extras = if system_from.is_some() { ReadExtras::RowsWithSystemFrom(&extras) } else { ReadExtras::Rows(&extras) };
    let rows = rows.iter().map(|(row, _)| row);
    built(def.columns.iter(), rows.clone(), rows.map(valid_from), Some(extras))
}

/// The system columns of the rows, then the declared ones, then what a read attaches.
pub fn built<'d, 'r>(
    declared: impl Iterator<Item = &'d ColumnDef>, rows: impl Iterator<Item = &'r Row> + Clone,
    valid_from: impl Iterator<Item = Option<i64>>, extras: Option<ReadExtras<'_>>,
) -> Result<RecordBatch, &'static str> {
    let mut fields = system_fields();
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(fields.len() + declared.size_hint().0 + 3);
    columns.push(Arc::new(rows.clone().map(|row| Some(row.key())).collect::<BinaryArray>()));
    columns.push(unit_lists(rows.clone()));
    columns.push(timestamps(valid_from));
    columns.push(timestamps(rows.clone().map(|row| row.valid.to)));
    columns.push(timestamps(rows.clone().map(|row| row.expires)));
    append_declared(declared, rows, &mut fields, &mut columns)?;
    if let Some(extras) = extras {
        append_extras(extras, &mut fields, &mut columns)?;
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(|_| "typed rows do not form a batch")
}

fn unit_lists<'r>(rows: impl Iterator<Item = &'r Row>) -> ArrayRef {
    let mut units = ListBuilder::new(BinaryBuilder::new()).with_field(Arc::new(Field::new("item", DataType::Binary, false)));
    for row in rows {
        for unit in &row.units { units.values().append_value(unit); }
        units.append(true);
    }
    Arc::new(units.finish())
}

fn append_declared<'d, 'r>(
    declared: impl Iterator<Item = &'d ColumnDef>, rows: impl Iterator<Item = &'r Row> + Clone,
    fields: &mut Vec<Field>, columns: &mut Vec<ArrayRef>,
) -> Result<(), &'static str> {
    let null = Value::Null;
    for column in declared {
        let values: Vec<&Value> = rows.clone().map(|row| row.columns.get(&column.name).unwrap_or(&null)).collect();
        fields.push(arrow_field(&column.name, &column.ty, true));
        columns.push(build(&column.ty, &values)?);
    }
    Ok(())
}

fn append_extras(extras: ReadExtras<'_>, fields: &mut Vec<Field>, columns: &mut Vec<ArrayRef>) -> Result<(), &'static str> {
    let (ReadExtras::Rows(values) | ReadExtras::RowsWithSystemFrom(values) | ReadExtras::Ranked(values)) = extras;
    append_origins(values, fields, columns)?;
    match extras {
        ReadExtras::Rows(_) => {}
        ReadExtras::RowsWithSystemFrom(times) => {
            fields.push(Field::new(ARROW_SYSTEM_FROM, arrow_timestamp_type(), true));
            columns.push(timestamps(times.iter().map(|extra| extra.system_from)));
        }
        ReadExtras::Ranked(hits) => {
            fields.push(Field::new(SCORE, DataType::Float64, true));
            columns.push(Arc::new(hits.iter().map(|extra| extra.score).collect::<Float64Array>()));
        }
    }
    Ok(())
}

fn append_origins(extras: &[ReadExtra], fields: &mut Vec<Field>, columns: &mut Vec<ArrayRef>) -> Result<(), &'static str> {
    fields.push(Field::new(ARROW_ORIGIN, DataType::UInt64, false));
    columns.push(Arc::new(extras.iter().map(|extra| extra.origin).collect::<UInt64Array>()));
    fields.push(Field::new(ARROW_ORIGIN_DATABASE, DataType::FixedSizeBinary(16), true));
    columns.push(Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(
        extras.iter().map(|extra| extra.origin_database), 16,
    ).map_err(|_| "an origin database is not sixteen bytes")?));
    Ok(())
}
