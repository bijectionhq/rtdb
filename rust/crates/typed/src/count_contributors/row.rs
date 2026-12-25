//! The canonical bytes of one projected contributor. [`Projected::write`] is the only writer:
//! [`Projected::charge`] counts what it writes and [`Projected::encode`] keeps it.
//! Every length and count is a big-endian `u64` and every option starts with a flag byte.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_index::projection::VersionId;
use rtdb_value::byte_reader::Reader;

use super::{Contributor, Occurrence, ascent::Ascent, frame::Frame};
use crate::model::{F32, F64, ValidTime, Value};

/// The deepest list or struct nesting a frame carries. Protobuf and Arrow, which carry every
/// declared type and value into the store, stop at or before it. The bound keeps [`open`] off the
/// end of the stack.
const NESTING: usize = 100;

const NULL: u8 = 0;
const BOOL: u8 = 1;
const INT64: u8 = 2;
const FLOAT64: u8 = 3;
const TIMESTAMP: u8 = 4;
const DECIMAL: u8 = 5;
const POINT: u8 = 6;
const UTF8: u8 = 7;
const BINARY: u8 = 8;
const ID: u8 = 9;
const GEOMETRY: u8 = 10;
const VECTOR: u8 = 11;
const LIST: u8 = 12;
const STRUCT: u8 = 13;

/// A contributor borrowed from a stored row before its page is built, or from the built page.
pub(super) struct Projected<'a> {
    pub id: &'a [u8],
    pub place: &'a [u8],
    pub label: Option<&'a [u8]>,
    pub units: &'a BTreeSet<Vec<u8>>,
    pub valid: ValidTime,
    pub columns: &'a BTreeMap<String, Value>,
    /// The columns to take. A built contributor holds only those, and names none.
    pub names: Option<&'a BTreeSet<String>>,
    pub occurrence: Option<&'a Occurrence>,
}

impl<'a> From<&'a Contributor> for Projected<'a> {
    fn from(contributor: &'a Contributor) -> Self {
        Self {
            id: &contributor.id,
            place: &contributor.place,
            label: contributor.label.as_deref(),
            units: &contributor.units,
            valid: contributor.valid,
            columns: &contributor.columns,
            names: None,
            occurrence: contributor.occurrence.as_ref(),
        }
    }
}

impl Projected<'_> {
    /// The exact length of [`Self::encode`]. `None` when the row has no encoding.
    pub(super) fn charge(&self) -> Option<u64> {
        let mut frame = Frame::counting();
        self.write(&mut frame)?;
        Some(frame.charge())
    }

    pub(super) fn encode(&self) -> Option<Vec<u8>> {
        let mut frame = Frame::keeping();
        self.write(&mut frame)?;
        Some(frame.into_bytes())
    }

    fn write(&self, frame: &mut Frame) -> Option<()> {
        put_bytes(frame, self.id)?;
        put_bytes(frame, self.place)?;
        put_flag(frame, self.label.is_some())?;
        if let Some(label) = self.label { put_bytes(frame, label)?; }
        put_count(frame, self.units.len())?;
        for unit in self.units { put_bytes(frame, unit)?; }
        frame.put(&self.valid.from.to_be_bytes())?;
        put_flag(frame, self.valid.to.is_some())?;
        if let Some(to) = self.valid.to { frame.put(&to.to_be_bytes())?; }
        let names = self.names;
        let columns = || self.columns.iter().filter(move |(name, _)| names.is_none_or(|names| names.contains(*name)));
        put_count(frame, columns().count())?;
        for (name, value) in columns() {
            put_bytes(frame, name.as_bytes())?;
            put_value(frame, value, NESTING)?;
        }
        put_flag(frame, self.occurrence.is_some())?;
        if let Some(occurrence) = self.occurrence {
            put_flag(frame, occurrence.database.is_some())?;
            if let Some(database) = &occurrence.database { frame.put(database)?; }
            frame.put(&occurrence.position.to_be_bytes())?;
            frame.put(&occurrence.version.to_bytes())?;
        }
        Some(())
    }
}

/// The bytes of columns as the order of [`Value`] tells them apart: those of [`Projected::write`], but with one NaN. No
/// reader opens them, so nesting has no bound here.
pub(crate) fn shown_columns(columns: &BTreeMap<String, Value>) -> Option<Vec<u8>> {
    let mut frame = Frame::keeping();
    put_count(&mut frame, columns.len())?;
    for (name, value) in columns {
        put_bytes(&mut frame, name.as_bytes())?;
        put_value(&mut frame, &value.identity(), usize::MAX)?;
    }
    Some(frame.into_bytes())
}

fn put_flag(frame: &mut Frame, set: bool) -> Option<()> { frame.put(&[u8::from(set)]) }

fn put_count(frame: &mut Frame, count: usize) -> Option<()> { frame.put(&(count as u64).to_be_bytes()) }

fn put_bytes(frame: &mut Frame, bytes: &[u8]) -> Option<()> {
    put_count(frame, bytes.len())?;
    frame.put(bytes)
}

fn put_value(frame: &mut Frame, value: &Value, nesting: usize) -> Option<()> {
    let tag = match value {
        Value::Null => NULL,
        Value::Bool(_) => BOOL,
        Value::Int64(_) => INT64,
        Value::Float64(_) => FLOAT64,
        Value::Timestamp(_) => TIMESTAMP,
        Value::Decimal { .. } => DECIMAL,
        Value::Point { .. } => POINT,
        Value::Utf8(_) => UTF8,
        Value::Binary(_) => BINARY,
        Value::Id(_) => ID,
        Value::Geometry(_) => GEOMETRY,
        Value::Vector(_) => VECTOR,
        Value::List(_) => LIST,
        Value::Struct(_) => STRUCT,
    };
    frame.put(&[tag])?;
    match value {
        Value::Null => Some(()),
        Value::Bool(value) => put_flag(frame, *value),
        Value::Int64(value) | Value::Timestamp(value) => frame.put(&value.to_be_bytes()),
        Value::Float64(F64(value)) => frame.put(&value.to_bits().to_be_bytes()),
        Value::Decimal { scale, unscaled } => {
            frame.put(&[*scale])?;
            frame.put(&unscaled.to_be_bytes())
        }
        Value::Point { lon: F64(lon), lat: F64(lat) } => {
            frame.put(&lon.to_bits().to_be_bytes())?;
            frame.put(&lat.to_bits().to_be_bytes())
        }
        Value::Utf8(text) => put_bytes(frame, text.as_bytes()),
        Value::Binary(bytes) | Value::Id(bytes) | Value::Geometry(bytes) => put_bytes(frame, bytes),
        Value::Vector(items) => {
            put_count(frame, items.len())?;
            for F32(item) in items { frame.put(&item.to_bits().to_be_bytes())?; }
            Some(())
        }
        Value::List(items) => {
            let nesting = nesting.checked_sub(1)?;
            put_count(frame, items.len())?;
            for item in items { put_value(frame, item, nesting)?; }
            Some(())
        }
        Value::Struct(fields) => {
            let nesting = nesting.checked_sub(1)?;
            put_count(frame, fields.len())?;
            for (name, value) in fields {
                put_bytes(frame, name.as_bytes())?;
                put_value(frame, value, nesting)?;
            }
            Some(())
        }
    }
}

/// Read one frame. Trailing bytes, a name or unit that is not after the one before it, a null inside
/// a list or struct, and an empty valid interval refuse. So a contributor opens from one frame only.
pub(super) fn open(frame: &[u8]) -> Option<Contributor> {
    let reader = &mut Reader::new(frame);
    let id = bytes(reader)?.to_vec();
    let place = bytes(reader)?.to_vec();
    let label = if flag(reader)? { Some(bytes(reader)?.to_vec()) } else { None };
    let mut units = BTreeSet::new();
    let mut ascent = Ascent::new();
    for _ in 0..count(reader)? { units.insert(ascent.next(reader)?.to_vec()); }
    let from = reader.u64_be().ok()? as i64;
    let to = if flag(reader)? { Some(reader.u64_be().ok()? as i64) } else { None };
    let valid = ValidTime::new(from, to)?;
    let mut columns = BTreeMap::new();
    let mut ascent = Ascent::new();
    for _ in 0..count(reader)? {
        let name = owned_text(ascent.next(reader)?)?;
        columns.insert(name, value(reader, NESTING)?);
    }
    let occurrence = if flag(reader)? {
        let database = if flag(reader)? { Some(reader.array().ok()?) } else { None };
        let position = reader.u64_be().ok()?;
        Some(Occurrence { version: VersionId::decode(&reader.array().ok()?), database, position })
    } else {
        None
    };
    reader.finish().ok()?;
    Some(Contributor { id, place, label, units, valid, columns, occurrence })
}

fn flag(reader: &mut Reader<'_>) -> Option<bool> {
    match reader.u8().ok()? {
        0 => Some(false),
        1 => Some(true),
        _ => None,
    }
}

fn count(reader: &mut Reader<'_>) -> Option<usize> { usize::try_from(reader.u64_be().ok()?).ok() }

fn bytes<'a>(reader: &mut Reader<'a>) -> Option<&'a [u8]> { reader.prefixed64_be(usize::MAX).ok() }

fn owned_text(bytes: &[u8]) -> Option<String> { std::str::from_utf8(bytes).ok().map(str::to_owned) }

fn text(reader: &mut Reader<'_>) -> Option<String> { owned_text(bytes(reader)?) }

fn float(reader: &mut Reader<'_>) -> Option<F64> { Some(F64(f64::from_bits(reader.u64_be().ok()?))) }

fn value(reader: &mut Reader<'_>, nesting: usize) -> Option<Value> {
    Some(match reader.u8().ok()? {
        NULL => Value::Null,
        BOOL => Value::Bool(flag(reader)?),
        INT64 => Value::Int64(reader.u64_be().ok()? as i64),
        FLOAT64 => Value::Float64(float(reader)?),
        TIMESTAMP => Value::Timestamp(reader.u64_be().ok()? as i64),
        DECIMAL => {
            let scale = reader.u8().ok()?;
            Value::decimal(i128::from_be_bytes(reader.array().ok()?), u32::from(scale))?
        }
        POINT => Value::Point { lon: float(reader)?, lat: float(reader)? },
        UTF8 => Value::Utf8(text(reader)?),
        BINARY => Value::Binary(bytes(reader)?.to_vec()),
        ID => Value::Id(bytes(reader)?.to_vec()),
        GEOMETRY => Value::Geometry(bytes(reader)?.to_vec()),
        VECTOR => {
            let mut items = Vec::new();
            for _ in 0..count(reader)? { items.push(F32(f32::from_bits(reader.u32_be().ok()?))); }
            Value::Vector(items)
        }
        LIST => {
            let nesting = nesting.checked_sub(1)?;
            let mut items = Vec::new();
            for _ in 0..count(reader)? { items.push(member(reader, nesting)?); }
            Value::List(items)
        }
        STRUCT => {
            let nesting = nesting.checked_sub(1)?;
            let mut fields = BTreeMap::new();
            let mut ascent = Ascent::new();
            for _ in 0..count(reader)? {
                let name = owned_text(ascent.next(reader)?)?;
                fields.insert(name, member(reader, nesting)?);
            }
            Value::Struct(fields)
        }
        _ => return None,
    })
}

fn member(reader: &mut Reader<'_>, nesting: usize) -> Option<Value> { value(reader, nesting).filter(|value| !value.is_null()) }
