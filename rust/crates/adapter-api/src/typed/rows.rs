//! Typed rows on the `rtdb.data.v1` wire: one self-describing Arrow IPC stream per table (`TableRows.arrow_ipc`),
//! read and written under the table's definition, as `rtdb.data.v1.proto` lays the columns out.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod rows_step;

use std::{collections::BTreeMap, io::Cursor, sync::Arc};

use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Decimal128Array, FixedSizeBinaryArray, FixedSizeListArray, Float32Array, Float64Array,
    Int64Array, ListArray, RecordBatch, StringArray, StructArray, TimestampMicrosecondArray, UInt64Array,
    builder::{BinaryBuilder, ListBuilder},
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use rtdb_arrow_ipc::{reader::StreamReader, writer::StreamWriter};
use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};
use bytes::Bytes;
use rtdb_budget::memory::MemoryBudget;
use rtdb_typed::model::{self as typed, ColumnType, EXPIRES, F32, F64, FieldType, ID, PLACE, Row, TableDef, UNITS, VALID_FROM, VALID_TO, ValidTime, Value};
use rtdb_typed::read::{AdapterOrigin, AdapterRow};
use rtdb_typed::submit::{ColumnarSubmitBatch, Instant, PutRow, Term};
use rtdb_wire::status::Status;

pub use rtdb_typed::submit::ColumnarSubmitBatch as SubmitBatch;

use super::{append::AppendEnvelopeError, reply_bytes::ReplyBytes};
use rtdb_columnar::ipc::FundedIpcAllocator;
use crate::status::invalid_request_status;

pub use rtdb_typed::read::{
    ARROW_ORIGIN as ORIGIN, ARROW_ORIGIN_DATABASE as ORIGIN_DATABASE, ARROW_SYSTEM_FROM as SYSTEM_FROM,
    ARROW_TYPED_KEY as TYPED_KEY, arrow_answer::SCORE,
};

fn invalid(message: &'static str) -> Status {
    invalid_request_status(message)
}

fn utc() -> Option<Arc<str>> {
    Some(Arc::from("UTC"))
}

fn timestamp_type() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, utc())
}

fn point_fields() -> Fields {
    Fields::from(vec![Field::new("lon", DataType::Float64, false), Field::new("lat", DataType::Float64, false)])
}

pub(super) use rtdb_typed::read::arrow_field as field;

fn struct_fields(fields: &[FieldType]) -> Fields {
    Fields::from(fields.iter().map(|field_type| field(&field_type.name, &field_type.ty, field_type.nullable)).collect::<Vec<_>>())
}

fn system_fields() -> Vec<Field> {
    vec![
        Field::new(ID, DataType::Binary, false),
        Field::new(PLACE, DataType::Binary, false),
        Field::new(UNITS, DataType::List(Arc::new(Field::new("item", DataType::Binary, false))), false),
        Field::new(VALID_FROM, timestamp_type(), true),
        Field::new(VALID_TO, timestamp_type(), true),
        Field::new(EXPIRES, timestamp_type(), true),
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
    pub(super) fn of(origin: &AdapterOrigin, score: Option<f64>) -> Self {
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

fn mismatch() -> Status { invalid("a typed value does not fit its column") }

pub(super) fn build(ty: &ColumnType, values: &[&Value]) -> Result<ArrayRef, Status> {
    match ty {
        ColumnType::Vector { dims } => build_vector(*dims, values),
        ColumnType::Point => build_points(values),
        ColumnType::List(element) => build_list(ty, element, values),
        ColumnType::Struct(fields) => build_struct(ty, fields, values),
        ColumnType::Decimal { precision, scale } => build_decimal(ty, *precision, *scale, values),
        scalar => build_scalar(scalar, values),
    }
}

fn build_decimal(ty: &ColumnType, precision: u8, scale: u8, values: &[&Value]) -> Result<ArrayRef, Status> {
    let coefficients = values.iter().map(|value| match value {
        Value::Null => Ok(None),
        Value::Decimal { unscaled, .. } if ty.admits(value) => Ok(Some(*unscaled)),
        _ => Err(mismatch()),
    }).collect::<Result<Decimal128Array, _>>()?;
    Ok(Arc::new(coefficients.with_precision_and_scale(precision, scale as i8).map_err(|_| mismatch())?))
}

fn build_scalar(ty: &ColumnType, values: &[&Value]) -> Result<ArrayRef, Status> {
    match ty {
        ColumnType::Bool => booleans(values),
        ColumnType::Int64 => integers(values),
        ColumnType::Float64 => floats(values),
        ColumnType::Utf8 => strings(values),
        ColumnType::Geometry => geometries(values),
        ColumnType::Binary | ColumnType::Id => binaries(values),
        ColumnType::Timestamp => timestamp_values(values),
        ColumnType::Vector { .. } | ColumnType::Point | ColumnType::List(_) | ColumnType::Struct(_)
        | ColumnType::Decimal { .. } => Err(mismatch()),
    }
}

fn booleans(values: &[&Value]) -> Result<ArrayRef, Status> {
    Ok(Arc::new(values.iter().map(|value| match value {
        Value::Bool(value) => Ok(Some(*value)),
        Value::Null => Ok(None),
        _ => Err(mismatch()),
    }).collect::<Result<BooleanArray, _>>()?))
}

fn integers(values: &[&Value]) -> Result<ArrayRef, Status> {
    Ok(Arc::new(values.iter().map(|value| match value {
        Value::Int64(value) => Ok(Some(*value)),
        Value::Null => Ok(None),
        _ => Err(mismatch()),
    }).collect::<Result<Int64Array, _>>()?))
}

fn floats(values: &[&Value]) -> Result<ArrayRef, Status> {
    Ok(Arc::new(values.iter().map(|value| match value {
        Value::Float64(F64(value)) => Ok(Some(*value)),
        Value::Null => Ok(None),
        _ => Err(mismatch()),
    }).collect::<Result<Float64Array, _>>()?))
}

fn strings(values: &[&Value]) -> Result<ArrayRef, Status> {
    Ok(Arc::new(values.iter().map(|value| match value {
        Value::Utf8(value) => Ok(Some(value.as_str())),
        Value::Null => Ok(None),
        _ => Err(mismatch()),
    }).collect::<Result<StringArray, _>>()?))
}

fn geometries(values: &[&Value]) -> Result<ArrayRef, Status> {
    Ok(Arc::new(values.iter().map(|value| match value {
        Value::Geometry(wkb) => Ok(Some(wkb.as_slice())),
        Value::Null => Ok(None),
        _ => Err(mismatch()),
    }).collect::<Result<BinaryArray, _>>()?))
}

fn binaries(values: &[&Value]) -> Result<ArrayRef, Status> {
    Ok(Arc::new(values.iter().map(|value| match value {
        Value::Binary(value) | Value::Id(value) => Ok(Some(value.as_slice())),
        Value::Null => Ok(None),
        _ => Err(mismatch()),
    }).collect::<Result<BinaryArray, _>>()?))
}

fn timestamp_values(values: &[&Value]) -> Result<ArrayRef, Status> {
    Ok(Arc::new(values.iter().map(|value| match value {
        Value::Timestamp(value) => Ok(Some(*value)),
        Value::Null => Ok(None),
        _ => Err(mismatch()),
    }).collect::<Result<TimestampMicrosecondArray, _>>()?.with_timezone("UTC")))
}

fn build_vector(dims: u16, values: &[&Value]) -> Result<ArrayRef, Status> {
    let width = usize::from(dims);
    let mut items = Vec::with_capacity(values.len() * width);
    let mut valid = Vec::with_capacity(values.len());
    for value in values {
        match value {
            Value::Vector(vector) if rows_step::vector_width(vector.len(), width) => {
                items.extend(vector.iter().map(|F32(item)| *item));
                valid.push(true);
            }
            Value::Null => {
                items.extend(std::iter::repeat_n(0.0, width));
                valid.push(false);
            }
            _ => return Err(mismatch()),
        }
    }
    let valid = NullBuffer::from(valid);
    let items = Float32Array::new(items.into(), marks_below(&valid).map(|marks| marks.expand(width)));
    let item = Arc::new(Field::new("item", DataType::Float32, false));
    Ok(Arc::new(FixedSizeListArray::try_new(item, i32::from(dims), Arc::new(items), Some(valid))
        .map_err(|_| mismatch())?))
}

fn build_points(values: &[&Value]) -> Result<ArrayRef, Status> {
    let (mut lons, mut lats, mut valid) = (Vec::new(), Vec::new(), Vec::new());
    for value in values {
        match value {
            Value::Point { lon: F64(lon), lat: F64(lat) } => {
                lons.push(*lon);
                lats.push(*lat);
                valid.push(true);
            }
            Value::Null => {
                lons.push(0.0);
                lats.push(0.0);
                valid.push(false);
            }
            _ => return Err(mismatch()),
        }
    }
    let valid = NullBuffer::from(valid);
    let axis = |degrees: Vec<f64>| Arc::new(Float64Array::new(degrees.into(), marks_below(&valid).cloned())) as ArrayRef;
    let columns = vec![axis(lons), axis(lats)];
    Ok(Arc::new(StructArray::try_new(point_fields(), columns, Some(valid)).map_err(|_| mismatch())?))
}

fn build_list(ty: &ColumnType, element: &ColumnType, values: &[&Value]) -> Result<ArrayRef, Status> {
    let mut lengths = Vec::with_capacity(values.len());
    let mut items = Vec::new();
    let mut valid = Vec::with_capacity(values.len());
    for value in values {
        let start = items.len();
        match value {
            Value::List(list) if ty.holds(value) => {
                items.extend(list.iter());
                valid.push(true);
            }
            Value::Null => valid.push(false),
            _ => return Err(mismatch()),
        }
        lengths.push(rows_step::list_length(start, items.len()));
    }
    let child = build(element, &items)?;
    Ok(Arc::new(ListArray::try_new(
        Arc::new(field("item", element, true)), OffsetBuffer::from_lengths(lengths),
        child, Some(NullBuffer::from(valid)),
    ).map_err(|_| mismatch())?))
}

fn struct_validity(ty: &ColumnType, values: &[&Value]) -> Result<Vec<bool>, Status> {
    let mut valid = Vec::with_capacity(values.len());
    for value in values {
        match value {
            Value::Struct(_) if ty.holds(value) => valid.push(true),
            Value::Null => valid.push(false),
            _ => return Err(mismatch()),
        }
    }
    Ok(valid)
}

fn build_struct(ty: &ColumnType, fields: &[FieldType], values: &[&Value]) -> Result<ArrayRef, Status> {
    let valid = struct_validity(ty, values)?;
    let null = Value::Null;
    if fields.is_empty() {
        return Ok(Arc::new(StructArray::new_empty_fields(values.len(), Some(NullBuffer::from(valid)))));
    }
    let columns = fields.iter().map(|field_type| {
        let children: Vec<&Value> = values.iter().map(|value| match value {
            Value::Struct(members) => members.get(&field_type.name).unwrap_or(&null),
            _ => &null,
        }).collect();
        build(&field_type.ty, &children)
    }).collect::<Result<Vec<_>, _>>()?;
    Ok(Arc::new(StructArray::try_new(struct_fields(fields), columns, Some(NullBuffer::from(valid))).map_err(|_| mismatch())?))
}

/// What the children of a column say of its rows. They are null where the column is, as in a page that is cleared.
fn marks_below(valid: &NullBuffer) -> Option<&NullBuffer> { rows_step::propagate_nulls(valid.null_count()).then_some(valid) }

pub(super) fn timestamps(values: impl Iterator<Item = Option<i64>>) -> ArrayRef {
    Arc::new(TimestampMicrosecondArray::from_iter(values).with_timezone("UTC"))
}

/// Encode `rows` of the table `def` as one Arrow IPC stream, with `extras` when they answer a read.
pub fn encode(def: &TableDef, rows: &[Row], extras: Option<ReadExtras<'_>>) -> Result<Bytes, Status> {
    encode_columns(def.columns.iter(), rows.iter(), extras, None)
}

/// Feed the column builders directly from borrowed read hits or interned change images.
pub(super) fn encode_columns<'d, 'r>(
    declared: impl Iterator<Item = &'d typed::ColumnDef>, rows: impl Iterator<Item = &'r Row> + Clone,
    extras: Option<ReadExtras<'_>>, memory: Option<&Arc<MemoryBudget>>,
) -> Result<Bytes, Status> {
    let valid_from = rows.clone().map(|row| rows_step::encoded_from(row.valid == ValidTime::ALWAYS, row.valid.from));
    encode_built(&built(declared, rows, valid_from, extras)?, memory)
}

/// The batch that a cell would answer with these rows of `def`, for a caller in the process of the database.
pub fn answered_batch(def: &TableDef, rows: &[AdapterRow]) -> Result<RecordBatch, Status> {
    let extras: Vec<_> = rows.iter().map(|(_, origin)| ReadExtra::of(origin, None)).collect();
    let rows = rows.iter().map(|(row, _)| row);
    let valid_from = rows.clone().map(|row| rows_step::encoded_from(row.valid == ValidTime::ALWAYS, row.valid.from));
    built(def.columns.iter(), rows, valid_from, Some(ReadExtras::Rows(&extras)))
}

fn built<'d, 'r>(
    declared: impl Iterator<Item = &'d typed::ColumnDef>, rows: impl Iterator<Item = &'r Row> + Clone,
    valid_from: impl Iterator<Item = Option<i64>>, extras: Option<ReadExtras<'_>>,
) -> Result<RecordBatch, Status> {
    let mut fields = system_fields();
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(fields.len() + declared.size_hint().0 + 3);
    columns.push(Arc::new(rows.clone().map(|row| Some(row.id.as_slice())).collect::<BinaryArray>()));
    columns.push(Arc::new(rows.clone().map(|row| Some(row.place.as_slice())).collect::<BinaryArray>()));
    let mut units = ListBuilder::new(BinaryBuilder::new()).with_field(Arc::new(Field::new("item", DataType::Binary, false)));
    for row in rows.clone() {
        for unit in &row.units { units.values().append_value(unit); }
        units.append(true);
    }
    columns.push(Arc::new(units.finish()));
    columns.push(timestamps(valid_from));
    columns.push(timestamps(rows.clone().map(|row| row.valid.to)));
    columns.push(timestamps(rows.clone().map(|row| row.expires)));
    let null = Value::Null;
    for column in declared {
        let values: Vec<&Value> = rows.clone().map(|row| row.columns.get(&column.name).unwrap_or(&null)).collect();
        fields.push(field(&column.name, &column.ty, true));
        columns.push(build(&column.ty, &values)?);
    }
    if let Some(extras) = extras {
        append_extras(extras, &mut fields, &mut columns)?;
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(|_| invalid("typed rows do not form a batch"))
}

fn append_extras(extras: ReadExtras<'_>, fields: &mut Vec<Field>, columns: &mut Vec<ArrayRef>) -> Result<(), Status> {
    let ranked = matches!(extras, ReadExtras::Ranked(_));
    let with_system_from = matches!(extras, ReadExtras::RowsWithSystemFrom(_));
    let (ReadExtras::Rows(extras) | ReadExtras::RowsWithSystemFrom(extras) | ReadExtras::Ranked(extras)) = extras;
    fields.push(Field::new(ORIGIN, DataType::UInt64, false));
    columns.push(Arc::new(extras.iter().map(|extra| extra.origin).collect::<UInt64Array>()));
    fields.push(Field::new(ORIGIN_DATABASE, DataType::FixedSizeBinary(16), true));
    columns.push(Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(
        extras.iter().map(|extra| extra.origin_database), 16,
    ).map_err(|_| invalid("an origin database is not sixteen bytes"))?));
    if with_system_from {
        fields.push(Field::new(SYSTEM_FROM, timestamp_type(), true));
        columns.push(timestamps(extras.iter().map(|extra| extra.system_from)));
    }
    if ranked {
        fields.push(Field::new(SCORE, DataType::Float64, true));
        columns.push(Arc::new(extras.iter().map(|extra| extra.score).collect::<Float64Array>()));
    }
    Ok(())
}

/// Stream an already-projected wire-schema `RecordBatch` directly into an Arrow IPC stream,
/// avoiding per-row cloning and row-to-column transposition. `memory`, the budget of the read, pays for the copies that clear it.
/// A copy that this budget can never hold ends the read for good, and one that finds no room now can be asked for again.
pub(super) fn encode_batch(batch: &RecordBatch, memory: &Arc<MemoryBudget>) -> Result<Bytes, Status> {
    let (batch, _charges) = rtdb_columnar::rows_only_paid(batch, memory)
        .map_err(|error| rtdb_wire::status::anomaly(rtdb_budget::memory::end_of_read(error, false)))?;
    write_batch(&batch, Some(memory))
}

/// The stream of a batch whose columns were built in this crate, row by row. They hold nothing but their rows, so nothing is
/// copied. A batch that holds more is refused. `memory`, where the stream is a reply, pays for its bytes.
pub(super) fn encode_built(batch: &RecordBatch, memory: Option<&Arc<MemoryBudget>>) -> Result<Bytes, Status> {
    if !rtdb_columnar::page_holds_only_rows(batch).map_err(rtdb_wire::status::anomaly)? {
        return Err(Status::internal("typed rows hold more than their values"));
    }
    write_batch(batch, memory)
}

fn write_batch(batch: &RecordBatch, memory: Option<&Arc<MemoryBudget>>) -> Result<Bytes, Status> {
    let over = |error| rtdb_wire::status::anomaly(rtdb_budget::memory::end_of_read(error, false));
    let mut bytes = ReplyBytes::new(memory).map_err(over)?;
    let written = StreamWriter::try_new(&mut bytes, batch.schema_ref()).and_then(|mut writer| {
        writer.write(batch)?;
        writer.finish()
    });
    if let Some(refused) = bytes.refused() { return Err(over(refused)); }
    written.map_err(|_| invalid("typed rows cannot be encoded"))?;
    Ok(bytes.into_bytes())
}

pub(super) fn value_at(ty: &ColumnType, array: &dyn Array, index: usize) -> Result<Value, Status> {
    rtdb_typed::submit::columnar::arrow_value_at(ty, array, index).map_err(invalid)
}

fn micros(batch: &RecordBatch, name: &str, index: usize) -> Result<Option<i64>, Status> {
    let Some(column) = batch.column_by_name(name) else { return Ok(None) };
    let column = column.as_any().downcast_ref::<TimestampMicrosecondArray>()
        .ok_or_else(|| invalid("a typed system time is not a microsecond timestamp"))?;
    Ok((!column.is_null(index)).then(|| column.value(index)))
}

fn binary<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a BinaryArray, Status> {
    batch.column_by_name(name)
        .and_then(|column| column.as_any().downcast_ref::<BinaryArray>())
        .ok_or_else(|| invalid("typed rows lack a binary system column"))
}

/// Decode one Arrow IPC stream of the table `def`'s rows. A row's columns are the declared columns it carries
/// non-null; a column the table does not declare is refused.
pub fn decode(def: &TableDef, bytes: &[u8]) -> Result<Vec<Row>, Status> {
    let (rows, _) = decode_with(def, bytes, None, |_, _, _| Ok(()))?;
    Ok(rows.into_iter().map(|(row, ())| row).collect())
}

#[derive(Clone, Copy)]
pub(super) enum ReadLayout { Rows, Ranked }

pub(super) fn decode_read(def: &TableDef, bytes: &[u8], layout: ReadLayout) -> Result<Vec<(Row, ReadExtra)>, Status> {
    decode_read_with_system_from(def, bytes, layout).map(|(rows, _)| rows)
}

pub(super) fn decode_read_with_system_from(
    def: &TableDef, bytes: &[u8], layout: ReadLayout,
) -> Result<(Vec<(Row, ReadExtra)>, bool), Status> {
    let mut saw_system_from = false;
    let rows = decode_with(def, bytes, Some(layout), |batch, index, has_system_from| {
        saw_system_from |= has_system_from;
        read_extra(batch, index, layout, has_system_from)
    })?;
    Ok((rows.0, rows_step::read_has_time(saw_system_from, rows.1)))
}

fn read_origin(batch: &RecordBatch, index: usize) -> Result<(u64, Option<[u8; 16]>), Status> {
    let origin = read_column::<UInt64Array>(batch, ORIGIN)?;
    if origin.is_null(index) { return Err(invalid("a read row lacks its origin")); }
    let origin = origin.value(index);
    let origin_database = read_column::<FixedSizeBinaryArray>(batch, ORIGIN_DATABASE)?;
    let origin_database = if origin_database.is_null(index) {
        None
    } else {
        Some(origin_database.value(index).try_into().map_err(|_| invalid("a read origin database must hold sixteen bytes"))?)
    };
    if !rows_step::database_allowed(origin, origin_database.is_some()) {
        return Err(invalid("a staged read row cannot name an origin database"));
    }
    Ok((origin, origin_database))
}

fn read_extra(batch: &RecordBatch, index: usize, layout: ReadLayout, has_system_from: bool) -> Result<ReadExtra, Status> {
    let (origin, origin_database) = read_origin(batch, index)?;
    let mut extra = ReadExtra { origin, origin_database, ..Default::default() };
    if has_system_from {
        extra.system_from = read_system_from(batch, index, origin)?;
    }
    if matches!(layout, ReadLayout::Ranked) {
        extra.score = Some(read_score(batch, index)?);
    }
    Ok(extra)
}

fn read_system_from(batch: &RecordBatch, index: usize, origin: u64) -> Result<Option<i64>, Status> {
    let system_from = micros(batch, SYSTEM_FROM, index)?;
    if rows_step::staged_time(origin, system_from.is_some()) {
        return Err(invalid("a staged read row cannot name a system_from timestamp"));
    }
    if rows_step::missing_time(origin, system_from.is_some()) {
        return Err(invalid("a committed read row lacks its system_from timestamp"));
    }
    Ok(system_from)
}

fn read_score(batch: &RecordBatch, index: usize) -> Result<f64, Status> {
    let score = read_column::<Float64Array>(batch, SCORE)?;
    let null = score.is_null(index);
    let value = if null { 0.0 } else { score.value(index) };
    if !rows_step::score_valid(null, value.is_finite(), value < 0.0) {
        return Err(invalid("a ranked row must carry a finite nonnegative score"));
    }
    Ok(value)
}

fn read_column<'a, A: Array + 'static>(batch: &'a RecordBatch, name: &str) -> Result<&'a A, Status> {
    batch.column_by_name(name).and_then(|column| column.as_any().downcast_ref::<A>())
        .ok_or_else(|| invalid("a read row lacks a column of the declared type"))
}

pub(super) fn require_end(remaining: &[u8]) -> Result<(), Status> {
    if !rows_step::stream_ended(remaining.len()) { return Err(invalid("trailing typed Arrow IPC bytes")); }
    Ok(())
}

/// Opens a stream whose bytes the request or the answer was charged for. Its batches take no more than those bytes.
pub(super) fn open<R: std::io::Read>(stream: R, unread: &'static str) -> Result<StreamReader<R>, Status> {
    Ok(StreamReader::try_new(stream, None).map_err(|_| invalid(unread))?.with_own_buffers())
}

/// Tells what is wrong with a batch of the stream, so that a client who compresses learns it.
pub(super) fn unread(what: &str, error: &arrow_schema::ArrowError) -> Status { invalid_request_status(format!("{what}: {error}")) }

fn decode_with<T>(
    def: &TableDef, bytes: &[u8], layout: Option<ReadLayout>, mut read_extra: impl FnMut(&RecordBatch, usize, bool) -> Result<T, Status>,
) -> Result<(Vec<(Row, T)>, bool), Status> {
    let mut remaining = bytes;
    let reader = open(&mut remaining, "typed rows are not an Arrow IPC stream")?;
    let has_system_from = check_schema(def, &reader.schema(), layout)?;
    let mut rows = Vec::new();
    for batch in reader {
        let batch = batch.map_err(|error| unread("typed rows are not an Arrow IPC stream", &error))?;
        let (ids, places) = (binary(&batch, ID)?, binary(&batch, PLACE)?);
        let units = batch.column_by_name(UNITS).and_then(|column| column.as_any().downcast_ref::<ListArray>())
            .ok_or_else(|| invalid("typed rows lack their units"))?;
        for index in 0..batch.num_rows() {
            let row = decode_row(def, &batch, ids, places, units, index, layout.is_some())?;
            rows.push((row, read_extra(&batch, index, has_system_from)?));
        }
    }
    require_end(remaining)?;
    Ok((rows, has_system_from))
}

fn check_schema(def: &TableDef, schema: &Schema, layout: Option<ReadLayout>) -> Result<bool, Status> {
    let has_system_from = rows_step::system_column(
        matches!(layout, Some(ReadLayout::Rows)), schema.fields().last().is_some_and(|field| field.name() == SYSTEM_FROM),
    );
    if let Some(layout) = layout {
        check_read_fields(def, schema, layout, has_system_from)?;
    } else {
        check_columns(def, schema)?;
    }
    Ok(has_system_from)
}

fn check_read_fields(def: &TableDef, schema: &Schema, layout: ReadLayout, has_system_from: bool) -> Result<(), Status> {
    let native = if has_system_from {
        rtdb_typed::read::arrow_read_schema_with_system_from(def)
    } else {
        rtdb_typed::read::arrow_read_schema(def)
    };
    let score = matches!(layout, ReadLayout::Ranked).then(|| Field::new(SCORE, DataType::Float64, true));
    if !schema.fields().iter().map(AsRef::as_ref).eq(native.fields().iter().map(AsRef::as_ref).chain(score.iter())) {
        return Err(invalid("read fields disagree with the answering definition"));
    }
    Ok(())
}

fn check_columns(def: &TableDef, schema: &Schema) -> Result<(), Status> {
    let system = [ID, PLACE, UNITS, VALID_FROM, VALID_TO, EXPIRES];
    let mut names = std::collections::BTreeSet::new();
    for field in schema.fields() {
        if !names.insert(field.name()) {
            return Err(invalid("typed rows repeat a column"));
        }
        let name = field.name().as_str();
        if !system.contains(&name) {
            let declared = def.column(name).ok_or_else(|| invalid("typed rows carry a column their table does not declare"))?;
            if column_type(field)? != declared.ty {
                return Err(invalid("typed rows disagree with the declared column type"));
            }
        }
    }
    Ok(())
}

fn decode_row(
    def: &TableDef, batch: &RecordBatch, ids: &BinaryArray, places: &BinaryArray,
    units: &ListArray, index: usize, read: bool,
) -> Result<Row, Status> {
    if !rows_step::row_address(ids.is_null(index), places.is_null(index)) {
        return Err(invalid("a typed row lacks its id or place"));
    }
    let valid = match (micros(batch, VALID_FROM, index)?, micros(batch, VALID_TO, index)?) {
        (None, None) => ValidTime::ALWAYS,
        (from, to) => ValidTime::new(rows_step::lower_bound(from), to).ok_or_else(|| invalid("a typed row's valid time is empty"))?,
    };
    let expires = micros(batch, EXPIRES, index)?;
    if read {
        def.check_row_times(valid, expires).map_err(|_| invalid("read times disagree with the answering definition"))?;
    }
    let columns = decode_columns(def, batch, index)?;
    Ok(Row {
        id: ids.value(index).to_vec(),
        place: places.value(index).to_vec(),
        units: rtdb_typed::submit::columnar::row_units(units, index).map_err(invalid)?,
        valid,
        expires,
        columns,
    })
}

fn decode_columns(def: &TableDef, batch: &RecordBatch, index: usize) -> Result<BTreeMap<String, Value>, Status> {
    let mut columns = BTreeMap::new();
    for column in &def.columns {
        if let Some(array) = batch.column_by_name(&column.name) {
            let value = value_at(&column.ty, array.as_ref(), index)?;
            if !value.is_null() { columns.insert(column.name.clone(), value); }
        }
    }
    Ok(columns)
}

/// Read a table's row images without a definition, typing each column from its Arrow type.
#[cfg(test)]
pub fn decode_untyped(bytes: &[u8]) -> Result<Vec<Row>, Status> {
    decode(&untyped_layout(bytes)?, bytes)
}

/// One submitted Arrow row, retaining whether the caller supplied a lower valid-time bound.
pub struct SubmitRow {
    pub(super) row: Row,
    pub(super) valid_from: Option<i64>,
}

impl SubmitRow {
    pub fn image(&self) -> &Row { &self.row }

    /// The put's literal values, with any absent bounds left for the judge's defaults.
    pub fn put(&self) -> PutRow {
        let row = &self.row;
        PutRow {
            bound_debits: Default::default(),
            id: row.id.clone(),
            place: row.place.clone(),
            units: row.units.clone(),
            valid_from: self.valid_from.map(Instant::At),
            valid_to: row.valid.to.map(Instant::At),
            expires: row.expires.map(Instant::At),
            columns: row.columns.iter().map(|(name, value)| (name.clone(), Term::Value(value.clone()))).collect(),
        }
    }
}

pub(super) fn decode_submit(bytes: &[u8]) -> Result<Vec<SubmitRow>, Status> {
    Ok(decode_with(&untyped_layout(bytes)?, bytes, None, |batch, index, _| micros(batch, VALID_FROM, index))?.0
        .into_iter().map(|(row, valid_from)| SubmitRow { row, valid_from }).collect())
}

/// Zero-`BTreeMap` columnar submit decoder: opens the Arrow IPC stream once, validates all
/// system and declared columns directly over Arrow arrays, and retains the native `RecordBatch`es.
/// `memory` pays for every buffer that has to be decompressed, before it is, for as long as the batch holds it.
pub fn decode_submit_columnar(bytes: &[u8], memory: &Arc<MemoryBudget>) -> Result<ColumnarSubmitBatch, AppendEnvelopeError> {
    let mut remaining = bytes;
    let mut reader = StreamReader::try_new(&mut remaining, None)
        .map_err(|_| invalid("typed rows are not an Arrow IPC stream"))?;
    let schema = reader.schema();
    let mut charged = FundedIpcAllocator::new(memory, None);
    let mut batches = Vec::new();
    loop {
        match reader.next_charged(&mut charged) {
            Ok(Some(batch)) => batches.push(batch),
            Ok(None) => break,
            Err(error) => return Err(match charged.take_budget_error() {
                Some(over) => AppendEnvelopeError::OverMemory(over),
                None => unread("typed rows are not an Arrow IPC stream", &error).into(),
            }),
        }
    }
    drop(reader);
    require_end(remaining)?;
    Ok(ColumnarSubmitBatch::from_batches(schema.as_ref(), batches).map_err(invalid)?)
}

pub(super) fn encode_submit(layout: &TableDef, rows: Vec<SubmitRow>) -> Result<Bytes, Status> {
    let (rows, valid_from): (Vec<_>, Vec<_>) = rows.into_iter().map(|row| (row.row, row.valid_from)).unzip();
    encode_built(&built(layout.columns.iter(), rows.iter(), valid_from.into_iter(), None)?, None)
}

/// Change streams have one canonical envelope and a distinct set of declared fields.
pub(super) fn change_layout(bytes: &[u8]) -> Result<TableDef, Status> {
    let reader = open(Cursor::new(bytes), "invalid change stream")?;
    let schema = reader.schema();
    let system = system_fields();
    let mut names = std::collections::BTreeSet::new();
    if !rows_step::system_prefix(schema.fields().len(), system.len())
        || schema.fields().iter().zip(&system).any(|(actual, expected)| actual.as_ref() != expected)
        || schema.fields().iter().skip(system.len()).any(|field| {
            !typed::declared_identifier(field.name()) || !names.insert(field.name())
        })
    {
        return Err(invalid("invalid change image layout"));
    }
    untyped_layout(bytes)
}

fn untyped_layout(bytes: &[u8]) -> Result<TableDef, Status> {
    let reader = open(Cursor::new(bytes), "typed rows are not an Arrow IPC stream")?;
    ColumnarSubmitBatch::infer_layout(reader.schema().as_ref()).map_err(invalid)
}

pub(super) fn column_type(field: &Field) -> Result<ColumnType, Status> {
    rtdb_typed::submit::columnar::column_type_from_field(field).map_err(invalid)
}

#[cfg(test)]
mod tests {
    use rtdb_budget::errors::{MEMORY_BUDGET_EXCEEDED, READ_OVER_MEMORY};

    use super::*;

    #[test]
    fn a_copy_above_the_whole_budget_ends_the_read_and_one_without_room_now_does_not() {
        let names: ArrayRef = Arc::new(StringArray::from(vec!["a".repeat(4096), "b".repeat(4096)]));
        let row = RecordBatch::try_from_iter([("name", names)]).unwrap().slice(0, 1);
        let refused = |memory: &Arc<MemoryBudget>| {
            rtdb_wire::status::decode_status_anomaly(&encode_batch(&row, memory).unwrap_err()).unwrap().kind
        };
        let node = MemoryBudget::new(1 << 20);
        assert_eq!(refused(&node.scope_of_read(64)), READ_OVER_MEMORY.kind);
        let read = node.scope_of_read(1 << 20);
        let others = node.reserve((1 << 20) - 64).unwrap();
        assert_eq!(refused(&read), MEMORY_BUDGET_EXCEEDED.kind);
        drop(others);
        assert!(encode_batch(&row, &read).is_ok());
    }
}
