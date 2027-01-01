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
use arrow_buffer::{Buffer, NullBuffer, NullBufferBuilder, OffsetBuffer, OffsetBufferBuilder};
use arrow_schema::{DataType, Field, Schema};

use super::column_layout::{Bytes, Complex, Layout, Primitive, layout};
use super::{
    AdapterOrigin, AdapterRow, arrow_answer::SCORE, arrow_field,
    primary::{arrow_header, arrow_point_fields, arrow_struct_fields, origin_fields, system_from_field},
};
use rtdb_schema::model::{ColumnDef, ColumnType, F32, F64, FieldType, Row, TableDef, ValidTime, Value};

/// The columns that every stream of typed rows begins with.
pub fn system_fields() -> Vec<Field> { arrow_header().into() }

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
    let mut items = Vec::with_capacity(values.len().checked_mul(width).ok_or(MISMATCH)?);
    let mut valid = NullBufferBuilder::new(values.len());
    for value in values {
        let vector = match value { Value::Vector(items) => Some(items), _ => None };
        let present = arrow_rows_step::vector_validity(value.is_null(), vector.map(Vec::len), width).ok_or(MISMATCH)?;
        valid.append(present);
        if let Some(vector) = vector {
            items.extend(vector.iter().map(|F32(item)| *item));
        } else {
            items.extend(std::iter::repeat_n(0.0, width));
        }
    }
    let valid = valid.finish();
    let child = valid.as_ref().and_then(marks_below).map(|marks| marks.try_expand(width)).transpose().map_err(|_| MISMATCH)?;
    let items = Float32Array::new(items.into(), child);
    let item = Arc::new(Field::new("item", DataType::Float32, false));
    Ok(Arc::new(FixedSizeListArray::try_new_with_length(item, i32::from(dims), Arc::new(items), valid, values.len())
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
    let (mut lons, mut lats) = (Vec::with_capacity(values.len()), Vec::with_capacity(values.len()));
    let mut valid = NullBufferBuilder::new(values.len());
    for value in values {
        let point = point_coordinates(value)?;
        valid.append(point.is_some());
        let (lon, lat) = point.unwrap_or_default();
        lons.push(lon);
        lats.push(lat);
    }
    let valid = valid.finish();
    let child = valid.as_ref().and_then(marks_below);
    let axis = |degrees: Vec<f64>| Arc::new(Float64Array::new(degrees.into(), child.cloned())) as ArrayRef;
    let columns = vec![axis(lons), axis(lats)];
    Ok(Arc::new(StructArray::try_new(arrow_point_fields(), columns, valid).map_err(|_| MISMATCH)?))
}

fn list_values<'a>(ty: &ColumnType, value: &'a Value) -> Result<Option<&'a [Value]>, &'static str> {
    match value {
        Value::List(list) if ty.holds(value) => Ok(Some(list)),
        Value::Null => Ok(None),
        _ => Err(MISMATCH),
    }
}

fn build_list(ty: &ColumnType, element: &ColumnType, values: &[&Value]) -> Result<ArrayRef, &'static str> {
    let mut offsets = OffsetBufferBuilder::<i32>::new(values.len());
    let mut items = Vec::new();
    let mut valid = NullBufferBuilder::new(values.len());
    for value in values {
        let start = items.len();
        let list = list_values(ty, value)?;
        valid.append(list.is_some());
        if let Some(list) = list { items.extend(list.iter()); }
        offsets.try_push_length(arrow_rows_step::list_length(start, items.len())).map_err(|_| MISMATCH)?;
    }
    let offsets = offsets.try_finish().map_err(|_| MISMATCH)?;
    let child = build(element, &items)?;
    Ok(Arc::new(ListArray::try_new(
        Arc::new(arrow_field("item", element, true)), offsets, child, valid.finish(),
    ).map_err(|_| MISMATCH)?))
}

fn struct_validity(ty: &ColumnType, values: &[&Value]) -> Result<Option<NullBuffer>, &'static str> {
    let mut valid = NullBufferBuilder::new(values.len());
    for value in values {
        let fits = matches!(value, Value::Struct(_)) && ty.holds(value);
        valid.append(arrow_rows_step::nested_validity(value.is_null(), fits).ok_or(MISMATCH)?);
    }
    Ok(valid.finish())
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
        return Ok(Arc::new(StructArray::new_empty_fields(rows, valid)));
    }
    let mut children: Vec<&Value> = Vec::with_capacity(values.len());
    let columns = fields.iter().map(|field_type| {
        children.clear();
        children.extend(values.iter().map(|&value| member_value(value, &field_type.name)));
        build(&field_type.ty, &children)
    }).collect::<Result<Vec<_>, _>>()?;
    Ok(Arc::new(StructArray::try_new(arrow_struct_fields(fields), columns, valid).map_err(|_| MISMATCH)?))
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
    let images = rows.iter().map(|(row, _)| row);
    build_row_batch(def.columns.iter(), images.clone(), images.map(valid_from), |fields, columns| {
        append_origins(rows.iter().map(|(_, origin)| ReadExtra::of(origin, None)), fields, columns)?;
        if let Some(times) = system_from {
            fields.push(system_from_field());
            columns.push(timestamps(times.iter().copied()));
        }
        Ok(())
    })
}

/// The system columns of the rows, then the declared ones, then what a read attaches.
pub fn built<'d, 'r>(
    declared: impl Iterator<Item = &'d ColumnDef>, rows: impl Iterator<Item = &'r Row> + Clone,
    valid_from: impl Iterator<Item = Option<i64>>, extras: Option<ReadExtras<'_>>,
) -> Result<RecordBatch, &'static str> {
    build_row_batch(declared, rows, valid_from, |fields, columns| {
        if let Some(extras) = extras {
            append_extras(extras, fields, columns)?;
        }
        Ok(())
    })
}

fn build_row_batch<'d, 'r>(
    declared: impl Iterator<Item = &'d ColumnDef>, rows: impl Iterator<Item = &'r Row> + Clone,
    valid_from: impl Iterator<Item = Option<i64>>,
    append: impl FnOnce(&mut Vec<Field>, &mut Vec<ArrayRef>) -> Result<(), &'static str>,
) -> Result<RecordBatch, &'static str> {
    let header = arrow_header();
    let width = header.len() + declared.size_hint().0 + 3;
    let mut fields = Vec::with_capacity(width);
    fields.extend(header);
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(width);
    columns.push(Arc::new(row_keys(rows.clone())?));
    columns.push(unit_lists(rows.clone()));
    columns.push(timestamps(valid_from));
    columns.push(timestamps(rows.clone().map(|row| row.valid.to)));
    columns.push(timestamps(rows.clone().map(|row| row.expires)));
    append_declared(declared, rows, &mut fields, &mut columns)?;
    append(&mut fields, &mut columns)?;
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(|_| "typed rows do not form a batch")
}

/// Append each ordered prefix and opaque suffix directly to the Arrow values buffer.
fn row_keys<'r>(rows: impl Iterator<Item = &'r Row>) -> Result<BinaryArray, &'static str> {
    let mut offsets = Vec::with_capacity(rows.size_hint().0.saturating_add(1));
    let mut bytes = Vec::new();
    offsets.push(0i32);
    for row in rows {
        rtdb_storage_encoding::index_key::ordered_bytes(&row.key.prefix, &mut bytes);
        bytes.extend_from_slice(&row.key.suffix);
        offsets.push(arrow_rows_step::key_offset(bytes.len()).ok_or("typed row keys exceed Arrow binary offsets")?);
    }
    BinaryArray::try_new(OffsetBuffer::new(offsets.into()), Buffer::from_vec(bytes), None).map_err(|_| MISMATCH)
}

fn unit_lists<'r>(rows: impl Iterator<Item = &'r Row>) -> ArrayRef {
    let mut units = ListBuilder::with_capacity(BinaryBuilder::with_capacity(0, 0), rows.size_hint().0)
        .with_field(Arc::new(Field::new("item", DataType::Binary, false)));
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
    let mut values = Vec::new();
    for column in declared {
        values.clear();
        values.extend(rows.clone().map(|row| row.columns.get(&column.name).unwrap_or(&null)));
        fields.push(arrow_field(&column.name, &column.ty, true));
        columns.push(build(&column.ty, &values)?);
    }
    Ok(())
}

fn append_extras(extras: ReadExtras<'_>, fields: &mut Vec<Field>, columns: &mut Vec<ArrayRef>) -> Result<(), &'static str> {
    let (ReadExtras::Rows(values) | ReadExtras::RowsWithSystemFrom(values) | ReadExtras::Ranked(values)) = extras;
    append_origins(values.iter().copied(), fields, columns)?;
    match extras {
        ReadExtras::Rows(_) => {}
        ReadExtras::RowsWithSystemFrom(times) => {
            fields.push(system_from_field());
            columns.push(timestamps(times.iter().map(|extra| extra.system_from)));
        }
        ReadExtras::Ranked(hits) => {
            fields.push(Field::new(SCORE, DataType::Float64, true));
            columns.push(Arc::new(hits.iter().map(|extra| extra.score).collect::<Float64Array>()));
        }
    }
    Ok(())
}

fn append_origins(
    extras: impl Iterator<Item = ReadExtra> + Clone, fields: &mut Vec<Field>, columns: &mut Vec<ArrayRef>,
) -> Result<(), &'static str> {
    fields.extend(origin_fields());
    columns.push(Arc::new(extras.clone().map(|extra| extra.origin).collect::<UInt64Array>()));
    columns.push(Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(
        extras.map(|extra| extra.origin_database), 16,
    ).map_err(|_| "an origin database is not sixteen bytes")?));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::Array;
    use rtdb_schema::model::{ID, PrimaryKey, TableName};
    use crate::read::{arrow_read_schema, arrow_read_schema_with_system_from};

    fn definition() -> TableDef {
        TableDef {
            table: TableName::new("app", "answers").unwrap(),
            columns: ["first", "last"].map(|name| ColumnDef {
                name: name.into(), ty: ColumnType::Utf8, nullable: true, backfill: None,
            }).into(),
            valid_mode: false.into(), expires: false, indexes: Vec::new(), primary_key: vec![ID.into()], partition_by: None,
        }
    }

    #[test]
    fn key_offsets_include_the_last_signed_binary_offset() {
        let limit = i32::MAX as usize;
        assert_eq!(arrow_rows_step::key_offset(0), Some(0));
        assert_eq!(arrow_rows_step::key_offset(limit), Some(i32::MAX));
        assert_eq!(arrow_rows_step::key_offset(limit + 1), None);
    }

    #[test]
    fn borrowed_origins_match_wire_extras_and_keys_keep_the_entire_address() {
        let def = definition();
        let row = |prefix: &[u8], suffix: &[u8], field: &str| Row {
            key: PrimaryKey { prefix: prefix.to_vec(), suffix: suffix.to_vec() },
            valid: ValidTime::ALWAYS, expires: None, units: [vec![2], vec![3]].into(),
            columns: [(field.into(), Value::Utf8(field.into()))].into(),
        };
        let rows = [
            (row(b"a\0\0b", b"\0\x01", "first"), AdapterOrigin::Committed { database: Some([4; 16]), position: 11 }),
            (row(b"p", b"x", "last"), AdapterOrigin::Staged),
            (row(b"\0", b"z\0", "first"), AdapterOrigin::Committed { database: None, position: 18 }),
        ];
        let extras = [
            ReadExtra { origin: 11, origin_database: Some([4; 16]), score: None, system_from: Some(-7) },
            ReadExtra::default(),
            ReadExtra { origin: 18, origin_database: None, score: None, system_from: Some(5) },
        ];
        let times = [Some(-7), None, Some(5)];
        for system_from in [None, Some(times.as_slice())] {
            let batch = answered_batch(&def, &rows, system_from).unwrap();
            let images = rows.iter().map(|(row, _)| row);
            let layout = if system_from.is_some() {
                assert_eq!(batch.schema(), arrow_read_schema_with_system_from(&def));
                ReadExtras::RowsWithSystemFrom(&extras)
            } else {
                assert_eq!(batch.schema(), arrow_read_schema(&def));
                ReadExtras::Rows(&extras)
            };
            assert_eq!(batch, built(def.columns.iter(), images.clone(), images.map(valid_from), Some(layout)).unwrap());
            let keys = batch.column(0).as_any().downcast_ref::<BinaryArray>().unwrap();
            assert_eq!(keys.null_count(), 0);
            for (at, (row, _)) in rows.iter().enumerate() {
                assert_eq!(keys.value(at), row.key());
            }
            let field = |name| batch.column_by_name(name).unwrap().as_any().downcast_ref::<StringArray>().unwrap();
            assert_eq!(field("first").iter().collect::<Vec<_>>(), [Some("first"), None, Some("first")]);
            assert_eq!(field("last").iter().collect::<Vec<_>>(), [None, Some("last"), None]);
        }
        assert!(answered_batch(&def, &rows, Some(&times[..2])).is_err());
    }

    #[test]
    fn empty_timed_page_retains_its_system_column_and_initial_key_offset() {
        let def = definition();
        let batch = answered_batch(&def, &[], Some(&[])).unwrap();
        assert_eq!(batch.schema(), arrow_read_schema_with_system_from(&def));
        assert_eq!(batch.num_rows(), 0);
        assert_eq!(batch.column(0).as_any().downcast_ref::<BinaryArray>().unwrap().value_offsets(), &[0]);
    }

    #[test]
    fn nested_columns_allocate_validity_on_the_first_null_and_mask_their_children() {
        use crate::read::arrow_value::arrow_value_at;

        let fields = vec![
            FieldType { name: "x".into(), ty: ColumnType::Int64, nullable: false },
            FieldType { name: "y".into(), ty: ColumnType::Utf8, nullable: true },
        ];
        let cases = [
            (ColumnType::Vector { dims: 2 }, Value::Vector(vec![F32(-1.0), F32(3.0)])),
            (ColumnType::Point, Value::Point { lon: F64(7.0), lat: F64(5.0) }),
            (ColumnType::List(Box::new(ColumnType::Int64)), Value::List(vec![Value::Int64(8)])),
            (ColumnType::Struct(fields), Value::Struct([("x".into(), Value::Int64(3))].into())),
        ];
        for (ty, cell) in cases {
            let all = build(&ty, &[&cell; 10]).unwrap();
            assert!(all.nulls().is_none());
            let mut rows = [&cell; 10];
            rows[8] = &Value::Null;
            let array = build(&ty, &rows).unwrap();
            assert_eq!(array.null_count(), 1);
            for (at, expected) in rows.into_iter().enumerate() {
                assert_eq!(&arrow_value_at(&ty, array.as_ref(), at).unwrap(), expected);
            }
            if let Some(vector) = array.as_any().downcast_ref::<FixedSizeListArray>() {
                assert_eq!(vector.values().null_count(), 2);
                assert!(vector.values().is_null(16) && vector.values().is_null(17));
            }
            if let Some(record) = array.as_any().downcast_ref::<StructArray>() {
                assert!(record.columns().iter().all(|member| member.is_null(8)));
            }
        }
    }

    #[test]
    fn empty_and_null_lists_share_offsets_but_have_distinct_validity() {
        let ty = ColumnType::List(Box::new(ColumnType::Int64));
        let pair = Value::List(vec![Value::Int64(1), Value::Int64(2)]);
        let array = build(&ty, &[&pair, &Value::List(Vec::new()), &Value::Null, &pair]).unwrap();
        let list = array.as_any().downcast_ref::<ListArray>().unwrap();
        assert_eq!(list.value_offsets(), &[0, 2, 2, 2, 4]);
        assert!(list.is_valid(1) && list.is_null(2));
        assert!(build(&ty, &[&Value::List(vec![Value::Bool(true)])]).is_err());
    }
}
