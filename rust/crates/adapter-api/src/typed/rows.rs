//! Typed rows on the `rtdb.data.v1` wire: one self-describing Arrow IPC stream per table (`TableRows.arrow_ipc`),
//! read and written under the table's definition, as `rtdb.data.v1.proto` lays the columns out.

use std::{collections::BTreeMap, io::Cursor, sync::Arc};

use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Decimal128Array, FixedSizeBinaryArray, FixedSizeListArray, Float32Array, Float64Array,
    Int64Array, ListArray, RecordBatch, StringArray, StructArray, TimestampMicrosecondArray, UInt64Array,
    builder::{BinaryBuilder, ListBuilder},
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_ipc::{reader::StreamReader, writer::StreamWriter};
use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};
use bytes::Bytes;
use rtdb_budget::memory::MemoryBudget;
use rtdb_typed::model::{self as typed, ColumnType, EXPIRES, F32, F64, FieldType, ID, PLACE, Row, TableDef, UNITS, VALID_FROM, VALID_TO, ValidTime, Value};
use rtdb_typed::submit::{ColumnarSubmitBatch, Instant, PutRow, Term};
use tonic::Status;

pub use rtdb_typed::submit::ColumnarSubmitBatch as SubmitBatch;

use super::{append::AppendEnvelopeError, reply_bytes::ReplyBytes};
use rtdb_columnar::ipc::FundedIpcAllocator;
use crate::status::invalid_request_status;

/// The metadata key marking a column whose Arrow type alone does not name its typed type.
pub use rtdb_typed::read::ARROW_TYPED_KEY as TYPED_KEY;
pub const ORIGIN: &str = "_origin";
pub const ORIGIN_DATABASE: &str = "_origin_database";
pub const SYSTEM_FROM: &str = "_system_from";
pub const SCORE: &str = "_score";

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

pub enum ReadExtras<'a> {
    Rows(&'a [ReadExtra]),
    RowsWithSystemFrom(&'a [ReadExtra]),
    Ranked(&'a [ReadExtra]),
}

pub(super) fn build(ty: &ColumnType, values: &[&Value]) -> Result<ArrayRef, Status> {
    let mismatch = || invalid("a typed value does not fit its column");
    Ok(match ty {
        ColumnType::Bool => Arc::new(values.iter().map(|value| match value {
            Value::Bool(value) => Ok(Some(*value)),
            Value::Null => Ok(None),
            _ => Err(mismatch()),
        }).collect::<Result<BooleanArray, _>>()?),
        ColumnType::Int64 => Arc::new(values.iter().map(|value| match value {
            Value::Int64(value) => Ok(Some(*value)),
            Value::Null => Ok(None),
            _ => Err(mismatch()),
        }).collect::<Result<Int64Array, _>>()?),
        ColumnType::Float64 => Arc::new(values.iter().map(|value| match value {
            Value::Float64(F64(value)) => Ok(Some(*value)),
            Value::Null => Ok(None),
            _ => Err(mismatch()),
        }).collect::<Result<Float64Array, _>>()?),
        ColumnType::Decimal { precision, scale } => {
            let coefficients = values.iter().map(|value| match value {
                Value::Null => Ok(None),
                Value::Decimal { unscaled, .. } if ty.admits(value) => Ok(Some(*unscaled)),
                _ => Err(mismatch()),
            }).collect::<Result<Decimal128Array, _>>()?;
            Arc::new(coefficients.with_precision_and_scale(*precision, *scale as i8).map_err(|_| mismatch())?)
        }
        ColumnType::Utf8 => Arc::new(values.iter().map(|value| match value {
            Value::Utf8(value) => Ok(Some(value.as_str())),
            Value::Null => Ok(None),
            _ => Err(mismatch()),
        }).collect::<Result<StringArray, _>>()?),
        ColumnType::Geometry => Arc::new(values.iter().map(|value| match value {
            Value::Geometry(wkb) => Ok(Some(wkb.as_slice())),
            Value::Null => Ok(None),
            _ => Err(mismatch()),
        }).collect::<Result<BinaryArray, _>>()?),
        ColumnType::Binary | ColumnType::Id => Arc::new(values.iter().map(|value| match value {
            Value::Binary(value) | Value::Id(value) => Ok(Some(value.as_slice())),
            Value::Null => Ok(None),
            _ => Err(mismatch()),
        }).collect::<Result<BinaryArray, _>>()?),
        ColumnType::Timestamp => Arc::new(values.iter().map(|value| match value {
            Value::Timestamp(value) => Ok(Some(*value)),
            Value::Null => Ok(None),
            _ => Err(mismatch()),
        }).collect::<Result<TimestampMicrosecondArray, _>>()?.with_timezone("UTC")),
        ColumnType::Vector { dims } => {
            let width = usize::from(*dims);
            let mut items = Vec::with_capacity(values.len() * width);
            let mut valid = Vec::with_capacity(values.len());
            for value in values {
                match value {
                    Value::Vector(vector) if vector.len() == width => {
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
            Arc::new(FixedSizeListArray::try_new(item, i32::from(*dims), Arc::new(items), Some(valid))
                .map_err(|_| mismatch())?)
        }
        ColumnType::Point => {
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
            Arc::new(StructArray::try_new(point_fields(), columns, Some(valid)).map_err(|_| mismatch())?)
        }
        ColumnType::List(element) => {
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
                lengths.push(items.len() - start);
            }
            let child = build(element, &items)?;
            Arc::new(ListArray::try_new(
                Arc::new(field("item", element, true)), OffsetBuffer::from_lengths(lengths),
                child, Some(NullBuffer::from(valid)),
            ).map_err(|_| mismatch())?)
        }
        ColumnType::Struct(fields) => {
            let null = Value::Null;
            let mut valid = Vec::with_capacity(values.len());
            for value in values {
                match value {
                    Value::Struct(_) if ty.holds(value) => valid.push(true),
                    Value::Null => valid.push(false),
                    _ => return Err(mismatch()),
                }
            }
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
            Arc::new(StructArray::try_new(struct_fields(fields), columns, Some(NullBuffer::from(valid))).map_err(|_| mismatch())?)
        }
    })
}

/// What the children of a column say of its rows. They are null where the column is, as in a page that is cleared.
fn marks_below(valid: &NullBuffer) -> Option<&NullBuffer> { (valid.null_count() != 0).then_some(valid) }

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
    let valid_from = rows.clone().map(|row| (row.valid != ValidTime::ALWAYS).then_some(row.valid.from));
    encode_with_valid_from(declared, rows, valid_from, extras, memory)
}

fn encode_with_valid_from<'d, 'r>(
    declared: impl Iterator<Item = &'d typed::ColumnDef>, rows: impl Iterator<Item = &'r Row> + Clone,
    valid_from: impl Iterator<Item = Option<i64>>, extras: Option<ReadExtras<'_>>, memory: Option<&Arc<MemoryBudget>>,
) -> Result<Bytes, Status> {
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

    }
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(Arc::clone(&schema), columns).map_err(|_| invalid("typed rows do not form a batch"))?;
    encode_built(&batch, memory)
}

/// Stream an already-projected wire-schema `RecordBatch` directly into an Arrow IPC stream,
/// avoiding per-row cloning and row-to-column transposition. `memory`, the budget of the read, pays for the copies that clear it.
/// A copy that this budget can never hold ends the read for good, and one that finds no room now can be asked for again.
pub(super) fn encode_batch(batch: &RecordBatch, memory: &Arc<MemoryBudget>) -> Result<Bytes, Status> {
    let (batch, _charges) = rtdb_columnar::rows_only_paid(batch, memory)
        .map_err(|error| rtdb_wire::grpc::anomaly(rtdb_budget::memory::end_of_read(error, false)))?;
    write_batch(&batch, Some(memory))
}

/// The stream of a batch whose columns were built in this crate, row by row. They hold nothing but their rows, so nothing is
/// copied. A batch that holds more is refused. `memory`, where the stream is a reply, pays for its bytes, and for the columns while
/// the stream is written beside them.
pub(super) fn encode_built(batch: &RecordBatch, memory: Option<&Arc<MemoryBudget>>) -> Result<Bytes, Status> {
    if !rtdb_columnar::page_holds_only_rows(batch).map_err(rtdb_wire::grpc::anomaly)? {
        return Err(Status::internal("typed rows hold more than their values"));
    }
    let _columns = memory.map(|memory| memory.reserve(batch.get_array_memory_size())).transpose()
        .map_err(|error| rtdb_wire::grpc::anomaly(rtdb_budget::memory::end_of_read(error, false)))?;
    write_batch(batch, memory)
}

fn write_batch(batch: &RecordBatch, memory: Option<&Arc<MemoryBudget>>) -> Result<Bytes, Status> {
    let over = |error| rtdb_wire::grpc::anomaly(rtdb_budget::memory::end_of_read(error, false));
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
        let origin = read_column::<UInt64Array>(batch, ORIGIN)?;
        if origin.is_null(index) { return Err(invalid("a read row lacks its origin")); }
        let origin = origin.value(index);
        let origin_database = read_column::<FixedSizeBinaryArray>(batch, ORIGIN_DATABASE)?;
        let origin_database = if origin_database.is_null(index) {
            None
        } else {
            Some(origin_database.value(index).try_into().map_err(|_| invalid("a read origin database must hold sixteen bytes"))?)
        };
        if origin == 0 && origin_database.is_some() {
            return Err(invalid("a staged read row cannot name an origin database"));
        }
        let mut extra = ReadExtra { origin, origin_database, ..Default::default() };
        if has_system_from {
            let system_from = micros(batch, SYSTEM_FROM, index)?;
            if origin == 0 && system_from.is_some() {
                return Err(invalid("a staged read row cannot name a system_from timestamp"));
            }
            if origin > 0 && system_from.is_none() {
                return Err(invalid("a committed read row lacks its system_from timestamp"));
            }
            extra.system_from = system_from;
        }
        if matches!(layout, ReadLayout::Ranked) {
            let score = read_column::<Float64Array>(batch, SCORE)?;
            if score.is_null(index) || !score.value(index).is_finite() || score.value(index) < 0.0 {
                return Err(invalid("a ranked row must carry a finite nonnegative score"));
            }
            extra.score = Some(score.value(index));
        }
        Ok(extra)
    })?;
    Ok((rows.0, saw_system_from || rows.1))
}

fn read_column<'a, A: Array + 'static>(batch: &'a RecordBatch, name: &str) -> Result<&'a A, Status> {
    batch.column_by_name(name).and_then(|column| column.as_any().downcast_ref::<A>())
        .ok_or_else(|| invalid("a read row lacks a column of the declared type"))
}

pub(super) fn require_end(remaining: &[u8]) -> Result<(), Status> {
    if !remaining.is_empty() { return Err(invalid("trailing typed Arrow IPC bytes")); }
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
    let system = [ID, PLACE, UNITS, VALID_FROM, VALID_TO, EXPIRES];
    let schema = reader.schema();
    let has_system_from = matches!(layout, Some(ReadLayout::Rows))
        && schema.fields().last().is_some_and(|field| field.name() == SYSTEM_FROM);
    if let Some(layout) = layout {
        let native = if has_system_from {
            rtdb_typed::read::arrow_read_schema_with_system_from(def)
        } else {
            rtdb_typed::read::arrow_read_schema(def)
        };
        let score = matches!(layout, ReadLayout::Ranked).then(|| Field::new(SCORE, DataType::Float64, true));
        if !schema.fields().iter().map(AsRef::as_ref).eq(native.fields().iter().map(AsRef::as_ref).chain(score.iter())) {
            return Err(invalid("read fields disagree with the answering definition"));
        }
    } else {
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
    }
    let mut rows = Vec::new();
    for batch in reader {
        let batch = batch.map_err(|error| unread("typed rows are not an Arrow IPC stream", &error))?;
        let (ids, places) = (binary(&batch, ID)?, binary(&batch, PLACE)?);
        let units = batch.column_by_name(UNITS).and_then(|column| column.as_any().downcast_ref::<ListArray>())
            .ok_or_else(|| invalid("typed rows lack their units"))?;
        for index in 0..batch.num_rows() {
            if ids.is_null(index) || places.is_null(index) {
                return Err(invalid("a typed row lacks its id or place"));
            }
            let valid = match (micros(&batch, VALID_FROM, index)?, micros(&batch, VALID_TO, index)?) {
                (None, None) => ValidTime::ALWAYS,
                (from, to) => ValidTime::new(from.unwrap_or(i64::MIN), to).ok_or_else(|| invalid("a typed row's valid time is empty"))?,
            };
            let expires = micros(&batch, EXPIRES, index)?;
            if layout.is_some() {
                def.check_row_times(valid, expires).map_err(|_| invalid("read times disagree with the answering definition"))?;
            }
            let mut columns = BTreeMap::new();
            for column in &def.columns {
                if let Some(array) = batch.column_by_name(&column.name) {
                    let value = value_at(&column.ty, array.as_ref(), index)?;
                    if !value.is_null() { columns.insert(column.name.clone(), value); }
                }
            }
            rows.push((Row {
                id: ids.value(index).to_vec(),
                place: places.value(index).to_vec(),
                units: rtdb_typed::submit::columnar::row_units(units, index).map_err(invalid)?,
                valid,
                expires,
                columns,
            }, read_extra(&batch, index, has_system_from)?));
        }
    }
    require_end(remaining)?;
    Ok((rows, has_system_from))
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
    encode_with_valid_from(layout.columns.iter(), rows.iter(), valid_from.into_iter(), None, None)
}

/// Change streams have one canonical envelope and a distinct set of declared fields.
pub(super) fn change_layout(bytes: &[u8]) -> Result<TableDef, Status> {
    let reader = open(Cursor::new(bytes), "invalid change stream")?;
    let schema = reader.schema();
    let system = system_fields();
    let mut names = std::collections::BTreeSet::new();
    if schema.fields().len() < system.len()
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
            rtdb_wire::grpc::decode_status_anomaly(&encode_batch(&row, memory).unwrap_err()).unwrap().kind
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
