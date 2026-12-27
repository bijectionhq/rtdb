//! Typed rows on the `rtdb.data.v1` wire: one self-describing Arrow IPC stream per table (`TableRows.arrow_ipc`),
//! read and written under the table's definition, as `rtdb.data.v1.proto` lays the columns out.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod rows_step;

use std::{collections::BTreeMap, io::Cursor, sync::Arc};

use arrow_array::{
    Array, ArrayRef, BinaryArray, FixedSizeBinaryArray, Float64Array, ListArray, RecordBatch, TimestampMicrosecondArray, UInt64Array,
};
use rtdb_arrow_ipc::{reader::StreamReader, writer::StreamWriter};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use rtdb_budget::memory::MemoryBudget;
use rtdb_typed_model::model::{
    self as typed, ColumnType, EXPIRES, ID, PLACE, Row, TableDef, UNITS, VALID_FROM, VALID_TO, ValidTime, Value,
};
use rtdb_typed_model::read::arrow_rows;
use rtdb_typed_model::submit::{ColumnarSubmitBatch, Instant, PutRow, Term};
use rtdb_wire::status::Status;

pub use rtdb_typed_model::submit::ColumnarSubmitBatch as SubmitBatch;

use super::{append::AppendEnvelopeError, reply_bytes::ReplyBytes};
use rtdb_columnar::ipc::FundedIpcAllocator;
use crate::status::invalid_request_status;

pub use rtdb_typed_model::read::{
    arrow_answer::SCORE, ARROW_ORIGIN as ORIGIN, ARROW_ORIGIN_DATABASE as ORIGIN_DATABASE,
    ARROW_SYSTEM_FROM as SYSTEM_FROM, ARROW_TYPED_KEY as TYPED_KEY,
};

fn invalid(message: &'static str) -> Status {
    invalid_request_status(message)
}

pub(super) use rtdb_typed_model::read::arrow_field as field;
pub use rtdb_typed_model::read::arrow_rows::{ReadExtra, ReadExtras};
pub(super) use rtdb_typed_model::read::arrow_rows::timestamps;

/// One column of a declared type, for the streams that this crate lays out itself.
pub(super) fn build(ty: &ColumnType, values: &[&Value]) -> Result<ArrayRef, Status> { arrow_rows::build(ty, values).map_err(invalid) }

/// Encode `rows` of the table `def` as one Arrow IPC stream, with `extras` when they answer a read.
pub fn encode(def: &TableDef, rows: &[Row], extras: Option<ReadExtras<'_>>) -> Result<Bytes, Status> {
    encode_columns(def.columns.iter(), rows.iter(), extras, None)
}

/// Feed the column builders directly from borrowed read hits or interned change images.
pub(super) fn encode_columns<'d, 'r>(
    declared: impl Iterator<Item = &'d typed::ColumnDef>, rows: impl Iterator<Item = &'r Row> + Clone,
    extras: Option<ReadExtras<'_>>, memory: Option<&Arc<MemoryBudget>>,
) -> Result<Bytes, Status> {
    let valid_from = rows.clone().map(arrow_rows::valid_from);
    encode_built(&arrow_rows::built(declared, rows, valid_from, extras).map_err(invalid)?, memory)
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
    rtdb_typed_model::submit::columnar::arrow_value_at(ty, array, index).map_err(invalid)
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
        rtdb_typed_model::read::arrow_read_schema_with_system_from(def)
    } else {
        rtdb_typed_model::read::arrow_read_schema(def)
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
        units: rtdb_typed_model::submit::columnar::row_units(units, index).map_err(invalid)?,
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
    encode_built(&arrow_rows::built(layout.columns.iter(), rows.iter(), valid_from.into_iter(), None).map_err(invalid)?, None)
}

/// Change streams have one canonical envelope and a distinct set of declared fields.
pub(super) fn change_layout(bytes: &[u8]) -> Result<TableDef, Status> {
    let reader = open(Cursor::new(bytes), "invalid change stream")?;
    let schema = reader.schema();
    let system = arrow_rows::system_fields();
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
    rtdb_typed_model::submit::columnar::column_type_from_field(field).map_err(invalid)
}

#[cfg(test)]
mod tests {
    use arrow_array::StringArray;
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
