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
use rtdb_typed::model::{self as typed, ColumnType, EXPIRES, F32, F64, FieldType, ID, PLACE, Row, TableDef, UNITS, VALID_FROM, VALID_TO, ValidTime, Value};
use rtdb_typed::submit::{ColumnarSubmitBatch, Instant, PutRow, Term};
use tonic::Status;

pub use rtdb_typed::submit::ColumnarSubmitBatch as SubmitBatch;

use crate::status::invalid_request_status;

/// The metadata key marking a column whose Arrow type alone does not name its typed type.
pub const TYPED_KEY: &str = "rtdb.typed";
pub const ORIGIN: &str = "_origin";
pub const ORIGIN_DATABASE: &str = "_origin_database";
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

pub(super) fn field(name: &str, ty: &ColumnType, nullable: bool) -> Field {
    let field = Field::new(name, data_type(ty), nullable);
    match ty {
        ColumnType::Id => field.with_metadata([(TYPED_KEY.to_owned(), "id".to_owned())].into()),
        ColumnType::Point => field.with_metadata([(TYPED_KEY.to_owned(), "point".to_owned())].into()),
        ColumnType::Geometry => field.with_metadata([(TYPED_KEY.to_owned(), "geometry".to_owned())].into()),
        _ => field,
    }
}

pub(super) fn data_type(ty: &ColumnType) -> DataType {
    match ty {
        ColumnType::Bool => DataType::Boolean,
        ColumnType::Int64 => DataType::Int64,
        ColumnType::Float64 => DataType::Float64,
        ColumnType::Decimal { precision, scale } => DataType::Decimal128(*precision, *scale as i8),
        ColumnType::Utf8 => DataType::Utf8,
        ColumnType::Binary | ColumnType::Id | ColumnType::Geometry => DataType::Binary,
        ColumnType::Timestamp => timestamp_type(),
        ColumnType::Vector { dims } => {
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, false)), i32::from(*dims))
        }
        ColumnType::Point => DataType::Struct(point_fields()),
        ColumnType::List(element) => DataType::List(Arc::new(field("item", element, true))),
        ColumnType::Struct(fields) => DataType::Struct(struct_fields(fields)),
    }
}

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
}

pub enum ReadExtras<'a> {
    Rows(&'a [ReadExtra]),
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
            let item = Arc::new(Field::new("item", DataType::Float32, false));
            Arc::new(FixedSizeListArray::try_new(item, i32::from(*dims), Arc::new(Float32Array::from(items)), Some(NullBuffer::from(valid)))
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
            let columns: Vec<ArrayRef> = vec![Arc::new(Float64Array::from(lons)), Arc::new(Float64Array::from(lats))];
            Arc::new(StructArray::try_new(point_fields(), columns, Some(NullBuffer::from(valid))).map_err(|_| mismatch())?)
        }
        ColumnType::List(element) => {
            let mut offsets = vec![0usize];
            let mut items = Vec::new();
            let mut valid = Vec::with_capacity(values.len());
            for value in values {
                match value {
                    Value::List(list) => {
                        items.extend(list.iter());
                        valid.push(true);
                    }
                    Value::Null => valid.push(false),
                    _ => return Err(mismatch()),
                }
                offsets.push(items.len());
            }
            let child = build(element, &items)?;
            Arc::new(ListArray::try_new(
                Arc::new(field("item", element, true)), OffsetBuffer::from_lengths(offsets.windows(2).map(|pair| pair[1] - pair[0])),
                child, Some(NullBuffer::from(valid)),
            ).map_err(|_| mismatch())?)
        }
        ColumnType::Struct(fields) => {
            let null = Value::Null;
            let mut valid = Vec::with_capacity(values.len());
            for value in values {
                match value {
                    Value::Struct(_) => valid.push(true),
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

pub(super) fn timestamps(values: impl Iterator<Item = Option<i64>>) -> ArrayRef {
    Arc::new(TimestampMicrosecondArray::from_iter(values).with_timezone("UTC"))
}

/// Encode `rows` of the table `def` as one Arrow IPC stream, with `extras` when they answer a read.
pub fn encode(def: &TableDef, rows: &[Row], extras: Option<ReadExtras<'_>>) -> Result<Bytes, Status> {
    encode_columns(def.columns.iter(), rows.iter(), extras)
}

/// Feed the column builders directly from borrowed read hits or interned change images.
pub(super) fn encode_columns<'d, 'r>(
    declared: impl Iterator<Item = &'d typed::ColumnDef>, rows: impl Iterator<Item = &'r Row> + Clone,
    extras: Option<ReadExtras<'_>>,
) -> Result<Bytes, Status> {
    let valid_from = rows.clone().map(|row| (row.valid != ValidTime::ALWAYS).then_some(row.valid.from));
    encode_with_valid_from(declared, rows, valid_from, extras)
}

fn encode_with_valid_from<'d, 'r>(
    declared: impl Iterator<Item = &'d typed::ColumnDef>, rows: impl Iterator<Item = &'r Row> + Clone,
    valid_from: impl Iterator<Item = Option<i64>>, extras: Option<ReadExtras<'_>>,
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
        let (ReadExtras::Rows(extras) | ReadExtras::Ranked(extras)) = extras;
        fields.push(Field::new(ORIGIN, DataType::UInt64, false));
        columns.push(Arc::new(extras.iter().map(|extra| extra.origin).collect::<UInt64Array>()));
        fields.push(Field::new(ORIGIN_DATABASE, DataType::FixedSizeBinary(16), true));
        columns.push(Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(
            extras.iter().map(|extra| extra.origin_database), 16,
        ).map_err(|_| invalid("an origin database is not sixteen bytes"))?));
        if ranked {
            fields.push(Field::new(SCORE, DataType::Float64, true));
            columns.push(Arc::new(extras.iter().map(|extra| extra.score).collect::<Float64Array>()));
        }

    }
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(Arc::clone(&schema), columns).map_err(|_| invalid("typed rows do not form a batch"))?;
    encode_batch(&batch)
}

/// Stream an already-projected wire-schema `RecordBatch` directly into an Arrow IPC stream,
/// avoiding per-row cloning and row-to-column transposition.
pub fn encode_batch(batch: &RecordBatch) -> Result<Bytes, Status> {
    let mut bytes = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut bytes, batch.schema_ref()).map_err(|_| invalid("typed rows cannot be encoded"))?;
        writer.write(batch).map_err(|_| invalid("typed rows cannot be encoded"))?;
        writer.finish().map_err(|_| invalid("typed rows cannot be encoded"))?;
    }
    Ok(Bytes::from(bytes))
}

pub(super) fn value_at(ty: &ColumnType, array: &dyn Array, index: usize) -> Result<Value, Status> {
    let mismatch = || invalid("a typed column does not have its declared Arrow type");
    if array.is_null(index) {
        return Ok(Value::Null);
    }
    macro_rules! downcast {
        ($array:ty) => {
            array.as_any().downcast_ref::<$array>().ok_or_else(mismatch)?
        };
    }
    Ok(match ty {
        ColumnType::Bool => Value::Bool(downcast!(BooleanArray).value(index)),
        ColumnType::Int64 => Value::Int64(downcast!(Int64Array).value(index)),
        ColumnType::Float64 => Value::Float64(F64(downcast!(Float64Array).value(index))),
        ColumnType::Decimal { scale, .. } => {
            if array.data_type() != &data_type(ty) { return Err(mismatch()); }
            let value = Value::Decimal { scale: *scale, unscaled: downcast!(Decimal128Array).value(index) };
            if !ty.admits(&value) { return Err(mismatch()); }
            value
        }
        ColumnType::Utf8 => Value::Utf8(downcast!(StringArray).value(index).to_owned()),
        ColumnType::Binary => Value::Binary(downcast!(BinaryArray).value(index).to_vec()),
        ColumnType::Id => Value::Id(downcast!(BinaryArray).value(index).to_vec()),
        ColumnType::Geometry => Value::Geometry(downcast!(BinaryArray).value(index).to_vec()),
        ColumnType::Timestamp => Value::Timestamp(downcast!(TimestampMicrosecondArray).value(index)),
        ColumnType::Vector { dims } => {
            let list = downcast!(FixedSizeListArray);
            if list.value_length() != i32::from(*dims) { return Err(mismatch()); }
            let items = list.value(index);
            let items = items.as_any().downcast_ref::<Float32Array>().ok_or_else(mismatch)?;
            Value::Vector(items.values().iter().map(|item| F32(*item)).collect())
        }
        ColumnType::Point => {
            let point = downcast!(StructArray);
            let coordinate = |name| point.column_by_name(name)
                .and_then(|column| column.as_any().downcast_ref::<Float64Array>().map(|column| column.value(index)))
                .ok_or_else(mismatch);
            Value::Point { lon: F64(coordinate("lon")?), lat: F64(coordinate("lat")?) }
        }
        ColumnType::List(element) => {
            let items = downcast!(ListArray).value(index);
            Value::List((0..items.len()).map(|item| value_at(element, items.as_ref(), item)).collect::<Result<_, _>>()?)
        }
        ColumnType::Struct(fields) => {
            let members = downcast!(StructArray);
            let mut values = BTreeMap::new();
            for field_type in fields {
                let column = members.column_by_name(&field_type.name).ok_or_else(mismatch)?;
                let value = value_at(&field_type.ty, column.as_ref(), index)?;
                if !value.is_null() { values.insert(field_type.name.clone(), value); }
            }
            Value::Struct(values)
        }
    })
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
    let rows = decode_with(def, bytes, &[], |_, _| Ok(()))?;
    Ok(rows.into_iter().map(|(row, ())| row).collect())
}

#[derive(Clone, Copy)]
pub(super) enum ReadLayout { Rows, Ranked }

pub(super) fn decode_read(def: &TableDef, bytes: &[u8], layout: ReadLayout) -> Result<Vec<(Row, ReadExtra)>, Status> {
    let mut fields = vec![(ORIGIN, DataType::UInt64), (ORIGIN_DATABASE, DataType::FixedSizeBinary(16))];
    if matches!(layout, ReadLayout::Ranked) {
        fields.push((SCORE, DataType::Float64));
    }
    decode_with(def, bytes, &fields, |batch, index| {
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
        if matches!(layout, ReadLayout::Ranked) {
            let score = read_column::<Float64Array>(batch, SCORE)?;
            if score.is_null(index) || !score.value(index).is_finite() || score.value(index) < 0.0 {
                return Err(invalid("a ranked row must carry a finite nonnegative score"));
            }
            extra.score = Some(score.value(index));
        }
        Ok(extra)
    })
}

fn read_column<'a, A: Array + 'static>(batch: &'a RecordBatch, name: &str) -> Result<&'a A, Status> {
    batch.column_by_name(name).and_then(|column| column.as_any().downcast_ref::<A>())
        .ok_or_else(|| invalid("a read row lacks a column of the declared type"))
}

fn decode_with<T>(
    def: &TableDef, bytes: &[u8], extra: &[(&str, DataType)], read_extra: impl Fn(&RecordBatch, usize) -> Result<T, Status>,
) -> Result<Vec<(Row, T)>, Status> {
    let reader = StreamReader::try_new(Cursor::new(bytes), None).map_err(|_| invalid("typed rows are not an Arrow IPC stream"))?;
    let system = [ID, PLACE, UNITS, VALID_FROM, VALID_TO, EXPIRES];
    let schema = reader.schema();
    for (name, ty) in extra {
        let field = schema.field_with_name(name).map_err(|_| invalid("a read answer lacks a required system column"))?;
        if field.data_type() != ty { return Err(invalid("a read answer has an invalid system column type")); }
    }
    for field in schema.fields() {
        let name = field.name().as_str();
        if !system.contains(&name) && !extra.iter().any(|(extra, _)| *extra == name) && def.column(name).is_none() {
            return Err(invalid("typed rows carry a column their table does not declare"));
        }
    }
    let mut rows = Vec::new();
    for batch in reader {
        let batch = batch.map_err(|_| invalid("typed rows are not an Arrow IPC stream"))?;
        let (ids, places) = (binary(&batch, ID)?, binary(&batch, PLACE)?);
        let units = batch.column_by_name(UNITS).and_then(|column| column.as_any().downcast_ref::<ListArray>())
            .ok_or_else(|| invalid("typed rows lack their units"))?;
        for index in 0..batch.num_rows() {
            if ids.is_null(index) || places.is_null(index) {
                return Err(invalid("a typed row lacks its id or place"));
            }
            let row_units = units.value(index);
            let row_units = row_units.as_any().downcast_ref::<BinaryArray>().ok_or_else(|| invalid("typed units are not binary"))?;
            let valid = match (micros(&batch, VALID_FROM, index)?, micros(&batch, VALID_TO, index)?) {
                (None, None) => ValidTime::ALWAYS,
                (from, to) => ValidTime::new(from.unwrap_or(i64::MIN), to).ok_or_else(|| invalid("a typed row's valid time is empty"))?,
            };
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
                units: row_units.iter().flatten().map(<[u8]>::to_vec).collect(),
                valid,
                expires: micros(&batch, EXPIRES, index)?,
                columns,
            }, read_extra(&batch, index)?));
        }
    }
    Ok(rows)
}

/// Read a table's row images without a definition, typing each column from its Arrow type.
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
    Ok(decode_with(&untyped_layout(bytes)?, bytes, &[], |batch, index| micros(batch, VALID_FROM, index))?
        .into_iter().map(|(row, valid_from)| SubmitRow { row, valid_from }).collect())
}

/// Zero-`BTreeMap` columnar submit decoder: opens the Arrow IPC stream once, validates all
/// system and declared columns directly over Arrow arrays, and retains the native `RecordBatch`es.
pub fn decode_submit_columnar(bytes: &[u8]) -> Result<ColumnarSubmitBatch, Status> {
    let reader = StreamReader::try_new(Cursor::new(bytes), None)
        .map_err(|_| invalid("typed rows are not an Arrow IPC stream"))?;
    let schema = reader.schema();
    let mut batches = Vec::new();
    for batch in reader {
        let batch = batch.map_err(|_| invalid("typed rows are not an Arrow IPC stream"))?;
        batches.push(batch);
    }
    ColumnarSubmitBatch::from_batches(schema.as_ref(), batches).map_err(invalid)
}

pub(super) fn encode_submit(layout: &TableDef, rows: Vec<SubmitRow>) -> Result<Bytes, Status> {
    let (rows, valid_from): (Vec<_>, Vec<_>) = rows.into_iter().map(|row| (row.row, row.valid_from)).unzip();
    encode_with_valid_from(layout.columns.iter(), rows.iter(), valid_from.into_iter(), None)
}

/// Change streams have one canonical envelope and a distinct set of declared fields.
pub(super) fn change_layout(bytes: &[u8]) -> Result<TableDef, Status> {
    let reader = StreamReader::try_new(Cursor::new(bytes), None).map_err(|_| invalid("invalid change stream"))?;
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
    let reader = StreamReader::try_new(Cursor::new(bytes), None).map_err(|_| invalid("typed rows are not an Arrow IPC stream"))?;
    let system = [ID, PLACE, UNITS, VALID_FROM, VALID_TO, EXPIRES];
    let columns = reader.schema().fields().iter()
        .filter(|field| !system.contains(&field.name().as_str()))
        .map(|field| Ok(typed::ColumnDef { name: field.name().clone(), ty: column_type(field)?, nullable: true, backfill: None }))
        .collect::<Result<Vec<_>, Status>>()?;
    Ok(TableDef {
        table: typed::TableName { schema: "app".to_owned(), name: "rows".to_owned() },
        columns,
        indexes: Vec::new(),
        instant_series: false,
        valid_time: true,
        expires: true,
        place_by: None,
        domain: None,
    })
}

pub(super) fn column_type(field: &Field) -> Result<ColumnType, Status> {
    let marked = field.metadata().get(TYPED_KEY).map(String::as_str);
    Ok(match (field.data_type(), marked) {
        (DataType::Boolean, _) => ColumnType::Bool,
        (DataType::Int64, _) => ColumnType::Int64,
        (DataType::Float64, _) => ColumnType::Float64,
        (DataType::Decimal128(precision, scale), _) => ColumnType::decimal(u32::from(*precision),
            u32::try_from(*scale).map_err(|_| invalid("a decimal scale cannot be negative"))?,
        ).ok_or_else(|| invalid("a decimal column requires 1 to 38 digits and scale at most precision"))?,
        (DataType::Utf8, _) => ColumnType::Utf8,
        (DataType::Binary, Some("id")) => ColumnType::Id,
        (DataType::Binary, Some("geometry")) => ColumnType::Geometry,
        (DataType::Binary, _) => ColumnType::Binary,
        (DataType::Timestamp(TimeUnit::Microsecond, _), _) => ColumnType::Timestamp,
        (DataType::FixedSizeList(item, dims), _) if *item.data_type() == DataType::Float32 => {
            ColumnType::Vector { dims: u16::try_from(*dims).map_err(|_| invalid("a vector column is too wide"))? }
        }
        (DataType::Struct(_), Some("point")) => ColumnType::Point,
        (DataType::List(item), _) => ColumnType::List(Box::new(column_type(item)?)),
        (DataType::Struct(fields), _) => ColumnType::Struct(fields.iter().map(|field| Ok(FieldType {
            name: field.name().clone(),
            ty: column_type(field)?,
            nullable: field.is_nullable(),
        })).collect::<Result<_, Status>>()?),
        _ => return Err(invalid("a typed column has an Arrow type no typed type maps to")),
    })
}
