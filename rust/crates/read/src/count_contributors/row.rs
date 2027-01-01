//! The canonical bytes of one projected contributor. [`Projected::write`] is the only writer:
//! [`Projected::charge`] counts what it writes and [`Projected::encode`] keeps it.
//! Every length and count is a big-endian `u64` and every option starts with a flag byte.

#[path = "row_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decode;
use decode::{Collection, Field, Number, Payload};

use std::collections::{BTreeMap, BTreeSet};

use rtdb_index::projection::VersionId;
use rtdb_storage_encoding::byte_reader::Reader;

use super::{
    Contributor, Occurrence,
    ascent::{Ascent, listed},
    frame::Frame,
    value_bytes::{put_bytes, put_count, put_flag, put_value},
};
use rtdb_schema::model::{F32, F64, ValidTime, Value};

/// The deepest list or struct nesting a frame carries. Protobuf and Arrow, which carry every
/// declared type and value into the store, stop at or before it. The bound keeps [`open`] off the
/// end of the stack.
const NESTING: usize = 100;

/// A contributor borrowed from a stored row before its page is built, or from the built page.
pub struct Projected<'a> {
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
    pub fn charge(&self) -> Option<u64> {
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
        self.write_columns(frame)?;
        self.write_occurrence(frame)
    }

    fn write_columns(&self, frame: &mut Frame) -> Option<()> {
        let names = self.names;
        let columns = || self.columns.iter().filter(move |(name, _)| row_step::selected(names.map(|names| names.contains(*name))));
        put_count(frame, columns().count())?;
        for (name, value) in columns() {
            put_bytes(frame, name.as_bytes())?;
            put_value(frame, value, NESTING, false)?;
        }
        Some(())
    }

    fn write_occurrence(&self, frame: &mut Frame) -> Option<()> {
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

/// Read one frame. Trailing bytes, a name or unit that is not after the one before it, a null inside
/// a list or struct, and an empty valid interval refuse. So a contributor opens from one frame only.
pub(super) fn open(frame: &[u8]) -> Option<Contributor> {
    let reader = &mut Reader::new(frame);
    let id = bytes(reader)?.to_vec();
    let place = bytes(reader)?.to_vec();
    let label = optional(reader, |reader| Some(bytes(reader)?.to_vec()))?;
    let held = count(reader)?;
    let units = listed(reader, held)?.into_iter().map(<[u8]>::to_vec).collect();
    let from = signed(reader)?;
    let to = optional(reader, signed)?;
    let valid = ValidTime::new(from, to)?;
    let columns = read_columns(reader)?;
    let occurrence = read_occurrence(reader)?;
    reader.finish().ok()?;
    Some(Contributor { id, place, label, units, valid, columns, occurrence })
}

fn read_columns(reader: &mut Reader<'_>) -> Option<BTreeMap<String, Value>> {
    let mut columns = BTreeMap::new();
    let mut ascent = Ascent::new();
    for _ in 0..count(reader)? {
        let name = owned_text(ascent.next(reader)?)?;
        columns.insert(name, value(reader, NESTING)?);
    }
    Some(columns)
}

fn read_occurrence(reader: &mut Reader<'_>) -> Option<Option<Occurrence>> {
    optional(reader, occurrence)
}

fn optional<'a, T>(reader: &mut Reader<'a>, read: impl FnOnce(&mut Reader<'a>) -> Option<T>) -> Option<Option<T>> {
    let present = flag(reader)?;
    let decoded = if present { read(reader) } else { None };
    decode::optional_field(present, decoded)
}

fn occurrence(reader: &mut Reader<'_>) -> Option<Occurrence> {
    let database = optional(reader, fixed)?;
    let position = reader.u64_be().ok()?;
    let version = VersionId::decode(&fixed(reader)?);
    Some(Occurrence { version, database, position })
}

fn fixed<const N: usize>(reader: &mut Reader<'_>) -> Option<[u8; N]> { reader.array().ok() }

fn tag(reader: &mut Reader<'_>) -> Option<Field> { decode::field_kind(reader.u8().ok()?) }

fn flag(reader: &mut Reader<'_>) -> Option<bool> { row_step::flag(reader.u8().ok()?) }

fn count(reader: &mut Reader<'_>) -> Option<usize> { row_step::count(reader.u64_be().ok()?) }

fn bytes<'a>(reader: &mut Reader<'a>) -> Option<&'a [u8]> { reader.prefixed64_be(usize::MAX).ok() }

fn owned_text(bytes: &[u8]) -> Option<String> { std::str::from_utf8(bytes).ok().map(str::to_owned) }

fn text(reader: &mut Reader<'_>) -> Option<String> { owned_text(bytes(reader)?) }

fn signed(reader: &mut Reader<'_>) -> Option<i64> { Some(row_step::signed_word(reader.u64_be().ok()?)) }

fn float(reader: &mut Reader<'_>) -> Option<F64> { Some(F64(f64::from_bits(reader.u64_be().ok()?))) }

fn value(reader: &mut Reader<'_>, nesting: usize) -> Option<Value> {
    match tag(reader)? {
        Field::Null => Some(Value::Null),
        Field::Flag => flag(reader).map(Value::Bool),
        Field::Number(kind) => number(reader, kind),
        Field::Payload(kind) => payload(reader, kind),
        Field::Collection(kind) => collection(reader, kind, nesting),
    }
}

fn number(reader: &mut Reader<'_>, kind: Number) -> Option<Value> {
    match kind {
        Number::Integer => signed(reader).map(Value::Int64),
        Number::Float => float(reader).map(Value::Float64),
        Number::Timestamp => signed(reader).map(Value::Timestamp),
        Number::Decimal => decimal(reader),
        Number::Point => Some(Value::Point { lon: float(reader)?, lat: float(reader)? }),
    }
}

fn decimal(reader: &mut Reader<'_>) -> Option<Value> {
    let scale = row_step::decimal_scale(reader.u8().ok()?);
    Value::decimal(i128::from_be_bytes(reader.array().ok()?), scale)
}

fn payload(reader: &mut Reader<'_>, kind: Payload) -> Option<Value> {
    Some(match kind {
        Payload::Text => Value::Utf8(text(reader)?),
        Payload::Binary => Value::Binary(bytes(reader)?.to_vec()),
        Payload::Id => Value::Id(bytes(reader)?.to_vec()),
        Payload::Geometry => Value::Geometry(bytes(reader)?.to_vec()),
    })
}

fn collection(reader: &mut Reader<'_>, kind: Collection, nesting: usize) -> Option<Value> {
    match kind {
        Collection::Vector => vector(reader),
        Collection::List => list(reader, row_step::descend(nesting)?),
        Collection::Struct => structure(reader, row_step::descend(nesting)?),
    }
}

fn list(reader: &mut Reader<'_>, nesting: usize) -> Option<Value> {
    let mut items = Vec::new();
    for _ in 0..count(reader)? { items.push(member(reader, nesting)?); }
    Some(Value::List(items))
}

fn structure(reader: &mut Reader<'_>, nesting: usize) -> Option<Value> {
    let mut fields = BTreeMap::new();
    let mut ascent = Ascent::new();
    for _ in 0..count(reader)? {
        let name = owned_text(ascent.next(reader)?)?;
        fields.insert(name, member(reader, nesting)?);
    }
    Some(Value::Struct(fields))
}

fn vector(reader: &mut Reader<'_>) -> Option<Value> {
    let mut items = Vec::new();
    for _ in 0..count(reader)? { items.push(F32(f32::from_bits(reader.u32_be().ok()?))); }
    Some(Value::Vector(items))
}

fn member(reader: &mut Reader<'_>, nesting: usize) -> Option<Value> { value(reader, nesting).filter(|value| row_step::allowed_member(value.is_null())) }
