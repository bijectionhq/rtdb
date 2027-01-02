use std::{borrow::Cow, ops::Range};

use arrow_array::{Array, StructArray};
use arrow_buffer::{IntervalDayTime, IntervalMonthDayNano};
use arrow_schema::{DataType, Field, Fields};
use {rtdb_storage_encoding::{
    decimal_arrow::{decimal_storage_precision, decimal_storage_scale}, decimal_text::DecimalValue,
    gather::{Gather, gather}, logical::TimeUnit, uri::UriParts, value::Value,
}, rtdb_value::error::{Anomaly, Result}};

use crate::{
    EXTENSION_NAME_KEY, ExtensionType, raw_cell::{Cells, Raw, coefficient}, read_value,
};
use rtdb_storage_encoding::{column_type::{ColumnKind, IntervalUnit}, scalar_table::{carrier, column_unit}};

use crate::hash_step::combine;
use rtdb_scalar::murmur3::murmur3_32;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod family;
use family::{EntryPart, Family, entry_part, family};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod vector_step;
use vector_step::{self as step, TimeCell};

/// XXHash32 with the same unsigned wraparound and seed as `xtdb.util.Hasher.Xx`.
pub fn xxhash32(bytes: &[u8], seed: u32) -> u32 {
    let (mut hash, tail) = hash_stripes(bytes, seed);
    hash = hash.wrapping_add(bytes.len() as u32);
    let (words, rest) = tail.as_chunks::<4>();
    for word in words { hash = step::word_round(hash, u32::from_le_bytes(*word)); }
    for byte in rest { hash = step::byte_round(hash, *byte); }
    step::avalanche(hash)
}

/// The hash of the whole stripes of 16 bytes, and the bytes after them.
fn hash_stripes(bytes: &[u8], seed: u32) -> (u32, &[u8]) {
    let (stripes, tail) = bytes.as_chunks::<16>();
    if stripes.is_empty() { return (step::short_seed(seed), tail); }
    let mut accumulators = <[u32; 4]>::from(step::stripe_seeds(seed));
    for stripe in stripes {
        let (lanes, _) = stripe.as_chunks::<4>();
        for (accumulator, lane) in accumulators.iter_mut().zip(lanes) {
            *accumulator = step::lane_round(*accumulator, u32::from_le_bytes(*lane));
        }
    }
    let [one, two, three, four] = accumulators;
    (step::stripes_joined(one, two, three, four), tail)
}

/// Hashes the JVM vector interpretation of one semantic value.
/// Struct children follow this value's key order; use `hash_cell` for an existing physical schema.
/// Unadmitted calendar objects are rejected.
pub fn hash_value(value: &Value, seed: u32) -> Result<i32> {
    hash_value_with(value, seed, xxhash32)
}

/// Uses the JVM Murmur3 vector hash; struct fields follow this value's key order.
/// Unadmitted calendar objects are rejected.
pub fn hash_value_murmur3(value: &Value, seed: u32) -> Result<i32> {
    hash_value_with(value, seed, murmur3_32)
}

fn hash_value_with(value: &Value, seed: u32, hash_bytes: fn(&[u8], u32) -> u32) -> Result<i32> {
    VectorHash { seed, hash_bytes }.of(&Hashed::Value(Cow::Borrowed(value)))
}

/// The vector hash of the JVM under one seed. A value has one hash, decoded or still in its columns: [`hash_raw`] hashes what
/// has no members, and `rtdb_storage_encoding::gather` folds each level of the tree.
#[derive(Clone, Copy)]
struct VectorHash { seed: u32, hash_bytes: fn(&[u8], u32) -> u32 }

impl VectorHash {
    fn of(self, node: &Hashed<'_>) -> Result<i32> {
        let root = node.members();
        gather(&root, |request| match request {
            Family::Parent(parent, ..) => self.says(parent),
            Family::Child(parent, at) => Ok(Gather::Leaf(self.of(&parent.child(*at))? as u32)),
        }, combine, u32::wrapping_add).map(|hash| hash as i32)
    }

    fn says(self, node: &Hashed<'_>) -> Result<Gather> {
        Ok(match node {
            Hashed::Entry(..) | Hashed::Fields { .. } | Hashed::Run { set: false, .. } => Gather::Fold,
            Hashed::Run { set: true, .. } => Gather::Sum,
            leaf @ (Hashed::Flawed(_) | Hashed::Single { .. } | Hashed::Value(_)) => self.says_leaf(leaf)?,
            Hashed::Null => Gather::Leaf(0),
        })
    }

    fn says_leaf(self, node: &Hashed<'_>) -> Result<Gather> {
        Ok(match node {
            Hashed::Single { column, row } => Gather::Leaf(self.hash(column, column.cells.get(*row)?)? as u32),
            Hashed::Value(value) => self.says_value(value)?,
            Hashed::Flawed(anomaly) => return Err(anomaly.clone()),
            _ => return Err(layout_error()),
        })
    }

    fn says_value(self, value: &Value) -> Result<Gather> {
        Ok(match value {
            Value::Null | Value::Undefined => Gather::Leaf(0),
            Value::List(_) | Value::FixedSizeList(_) | Value::Struct(_) | Value::Map { .. } => Gather::Fold,
            Value::Set(_) => Gather::Sum,
            single => self.says_scalar(single)?,
        })
    }

    fn says_scalar(self, value: &Value) -> Result<Gather> {
        Ok(match value {
            Value::TimestampTzRange(period) => {
                let bound = |micros| self.raw(ColumnKind::Timestamp { unit: column_unit(TimeUnit::Microsecond), zoned: true }, Raw::Count64(micros), 0);
                Gather::Leaf(combine(bound(period.lower())? as u32, bound(period.upper())? as u32))
            }
            single => {
                let (kind, raw, scale) = raw_of(single)?;
                Gather::Leaf(self.raw(kind, raw, scale)? as u32)
            }
        })
    }

    fn raw(self, kind: ColumnKind, raw: Raw<'_>, scale: i32) -> Result<i32> { hash_raw(kind, raw, scale, self.seed, self.hash_bytes) }

    /// The hash of a cell of `column`, and 0 of a null.
    fn hash(self, column: &SingleColumn<'_>, raw: Option<Raw<'_>>) -> Result<i32> {
        let Some(raw) = raw else { return Ok(0); };
        if column.uri && let Raw::Text(text) = raw { UriParts::parse(text)?; }
        self.raw(column.cells.kind(), raw, column.scale)
    }
}

/// A column of single values, and what its field says of them.
#[derive(Clone, Copy)]
struct SingleColumn<'a> { cells: Cells<'a>, scale: i32, uri: bool }

impl<'a> SingleColumn<'a> {
    /// `None` where the column holds no single values, or where its values have to be decoded first.
    fn open(field: &Field, array: &'a dyn Array) -> Result<Option<Self>> {
        let name = field.metadata().get(EXTENSION_NAME_KEY);
        let extension = name.and_then(|name| ExtensionType::from_name(name));
        if step::unknown_extension(name.is_some(), extension.is_some()) { return Ok(None); }
        let scale = rtdb_storage_encoding::decimal_arrow::decimal_field_parameters(field)?.map_or(0, |parameters| parameters.scale);
        let in_carrier = extension.is_some_and(|extension| ColumnKind::of(field.data_type()) == Some(carrier(extension)));
        if step::needs_decoding(extension.is_some(), in_carrier) { return Ok(None); }
        Ok(Cells::open(array)?.map(|cells| Self { cells, scale, uri: extension == Some(ExtensionType::Uri) }))
    }
}

/// A node of a value as its hash reads it, decoded or still in its columns.
enum Hashed<'a> {
    Value(Cow<'a, Value>),
    Entry(Cow<'a, Value>, Cow<'a, Value>),
    Null,
    Single { column: SingleColumn<'a>, row: usize },
    /// The columns of a struct at one row, in the order of its fields.
    Fields { fields: &'a Fields, values: &'a StructArray, row: usize },
    /// The items of a list, a set or a map. Where they are single values, `column` is their column, opened once for all.
    Run { field: &'a Field, array: &'a dyn Array, column: Option<SingleColumn<'a>>, rows: Range<usize>, set: bool },
    /// A cell that cannot be opened. The walk refuses it with the reason.
    Flawed(Anomaly),
}

impl<'a> Hashed<'a> {
    fn cell(field: &'a Field, array: &'a dyn Array, row: usize) -> Self {
        Self::open(field, array, row).unwrap_or_else(Self::Flawed)
    }

    fn open(field: &'a Field, array: &'a dyn Array, row: usize) -> Result<Self> {
        if !step::cell_stands(row, array.len(), array.data_type() == field.data_type()) { return Err(layout_error()); }
        if let Some(held) = crate::parts::held(field, array, row).map_err(|_| layout_error())? {
            return Self::open(held.field, held.array, held.row);
        }
        if step::null_hash_cell(array.is_null(row), field.data_type() == &DataType::Null) { return Ok(Self::Null); }
        Self::open_present(field, array, row)
    }

    fn open_present(field: &'a Field, array: &'a dyn Array, row: usize) -> Result<Self> {
        if let DataType::Struct(fields) = field.data_type() {
            return Ok(Self::Fields { fields, values: downcast::<StructArray>(array)?, row });
        }
        if let DataType::List(item) | DataType::FixedSizeList(item, _) | DataType::Map(item, _) = field.data_type() {
            return Self::run(field, item, array, row);
        }
        Ok(match SingleColumn::open(field, array)? {
            Some(column) => Self::Single { column, row },
            None => Self::Value(Cow::Owned(read_value(field, array, row)?)),
        })
    }

    /// The items of a list, a set or a map at one row, each of the type of `item`.
    fn run(field: &'a Field, item: &'a Field, array: &'a dyn Array, row: usize) -> Result<Self> {
        let (array, rows) = crate::parts::children(array, row)?;
        if array.data_type() != item.data_type() { return Err(layout_error()); }
        let marked = field.metadata().get(EXTENSION_NAME_KEY).is_some_and(|name| name == ExtensionType::Set.name());
        let set = step::is_unordered(matches!(field.data_type(), DataType::List(_)), marked);
        Ok(Self::Run { field: item, array, column: SingleColumn::open(item, array)?, rows, set })
    }

    fn of_value(value: &'a Value, at: usize) -> Option<Self> {
        match value {
            Value::List(values) | Value::FixedSizeList(values) => values.get(at).map(Self::Value),
            Value::Set(values) => values.get(at).map(|member| Self::Value(Cow::Borrowed(member))),
            Value::Struct(fields) => fields.get_index(at).map(|(_, value)| Self::Value(Cow::Borrowed(value))),
            Value::Map { entries, .. } => entries.get(at).map(|(key, value)| Self::Entry(Cow::Borrowed(key), Cow::Borrowed(value))),
            _ => None,
        }
    }

    fn value_members(value: &Value) -> usize {
        match value {
            Value::List(values) | Value::FixedSizeList(values) => values.len(),
            Value::Set(values) => values.len(),
            Value::Struct(fields) => fields.len(),
            Value::Map { entries, .. } => entries.len(),
            _ => 0,
        }
    }

    fn members(&self) -> Family<'_, Self> {
        let count = match self {
            Self::Entry(..) => 2,
            Self::Fields { fields, .. } => fields.len(),
            Self::Run { rows, .. } => return family(self, rows.start, rows.end),
            Self::Null | Self::Single { .. } | Self::Flawed(_) => 0,
            Self::Value(value) => Self::value_members(value.as_ref()),
        };
        family(self, 0, count)
    }

    fn child(&self, at: usize) -> Hashed<'_> {
        match self.member(at) {
            Some(child) => child,
            None => Hashed::Flawed(layout_error()),
        }
    }

    fn member(&self, at: usize) -> Option<Hashed<'_>> {
        match self {
            Self::Value(value) => Hashed::of_value(value.as_ref(), at),
            Self::Entry(key, value) => Self::entry_child(key, value, at),
            Self::Fields { fields, values, row } => fields.get(at).zip(values.columns().get(at))
                .map(|(field, column)| Hashed::cell(field, column.as_ref(), *row)),
            Self::Run { field, array, column, .. } => Some(Self::run_member(field, *array, *column, at)),
            Self::Null | Self::Single { .. } | Self::Flawed(_) => None,
        }
    }

    fn run_member<'b>(field: &'b Field, array: &'b dyn Array, column: Option<SingleColumn<'b>>, at: usize) -> Hashed<'b> {
        match column {
            Some(column) => Hashed::Single { column, row: at },
            None => Hashed::cell(field, array, at),
        }
    }

    fn entry_child<'b>(key: &'b Value, value: &'b Value, at: usize) -> Option<Hashed<'b>> {
        entry_part(at).map(|part| Hashed::Value(Cow::Borrowed(match part {
            EntryPart::Key => key,
            EntryPart::Value => value,
        })))
    }
}

/// A value as its column would hold it, and the scale of a decimal.
type RawCell<'a> = (ColumnKind, Raw<'a>, i32);

/// A cell that is no decimal, so that it has no scale.
fn whole(kind: ColumnKind, raw: Raw<'_>) -> Result<RawCell<'_>> { Ok((kind, raw, 0)) }

/// A decoded value without members as its column would hold it, and the scale of a decimal.
fn raw_of(value: &Value) -> Result<RawCell<'_>> {
    match value {
        Value::Bool(value) => whole(ColumnKind::Boolean, Raw::Bool(*value)),
        Value::I8(_) | Value::I16(_) | Value::I32(_) | Value::Oid(_) | Value::RegClass(_) | Value::RegProc(_) | Value::I64(_) => raw_signed(value),
        Value::U8(_) | Value::U16(_) | Value::U32(_) | Value::U64(_) => raw_unsigned(value),
        _ => raw_payload(value),
    }
}

fn raw_payload(value: &Value) -> Result<RawCell<'_>> {
    match value {
        Value::F16(_) | Value::F32(_) | Value::F64(_) => raw_float(value),
        Value::Decimal(value) => raw_decimal(value),
        Value::Utf8(_) | Value::Uri(_) | Value::Keyword(_) | Value::Binary(_) | Value::FixedSizeBinary(_) | Value::Uuid(_) => raw_bytes(value),
        Value::DateDay(_) | Value::DateMilli(_) | Value::Time { .. } | Value::Timestamp { .. } | Value::Duration { .. } | Value::Date(_)
        | Value::IntervalYearMonth(_) | Value::IntervalDayTime { .. } | Value::IntervalMonthDayNano { .. } | Value::IntervalMonthDayMicro { .. } =>
            raw_calendar(value),
        _ => Err(layout_error()),
    }
}

fn raw_signed(value: &Value) -> Result<RawCell<'_>> {
    match value {
        Value::I8(value) => whole(ColumnKind::Int8, Raw::I8(*value)),
        Value::I16(value) => whole(ColumnKind::Int16, Raw::I16(*value)),
        Value::I32(value) | Value::Oid(value) | Value::RegClass(value) | Value::RegProc(value) => whole(ColumnKind::Int32, Raw::I32(*value)),
        Value::I64(value) => whole(ColumnKind::Int64, Raw::I64(*value)),
        _ => Err(layout_error()),
    }
}

fn raw_unsigned(value: &Value) -> Result<RawCell<'_>> {
    match value {
        Value::U8(value) => whole(ColumnKind::UInt8, Raw::U8(*value)),
        Value::U16(value) => whole(ColumnKind::UInt16, Raw::U16(*value)),
        Value::U32(value) => whole(ColumnKind::UInt32, Raw::U32(*value)),
        Value::U64(value) => whole(ColumnKind::UInt64, Raw::U64(*value)),
        _ => Err(layout_error()),
    }
}

fn raw_float(value: &Value) -> Result<RawCell<'_>> {
    match value {
        Value::F16(bits) => whole(ColumnKind::Float16, Raw::F16(half::f16::from_bits(*bits))),
        Value::F32(value) => whole(ColumnKind::Float32, Raw::F32(*value)),
        Value::F64(value) => whole(ColumnKind::Float64, Raw::F64(*value)),
        _ => Err(layout_error()),
    }
}

fn raw_decimal(value: &DecimalValue) -> Result<RawCell<'static>> {
    let (precision, scale) = (decimal_storage_precision(value.precision), decimal_storage_scale(value.scale));
    fn digits<const WIDTH: usize>(value: &DecimalValue) -> Result<Raw<'static>> {
        value.unscaled.as_slice().try_into().map(coefficient::<WIDTH>).map_err(|_| decimal_width())
    }
    let (kind, raw) = match value.bit_width {
        32 => (ColumnKind::Decimal32(precision, scale), digits::<4>(value)?),
        64 => (ColumnKind::Decimal64(precision, scale), digits::<8>(value)?),
        128 => (ColumnKind::Decimal128(precision, scale), digits::<16>(value)?),
        256 => (ColumnKind::Decimal256(precision, scale), digits::<32>(value)?),
        _ => return Err(decimal_width()),
    };
    Ok((kind, raw, value.scale))
}

fn raw_bytes(value: &Value) -> Result<RawCell<'_>> {
    match value {
        Value::Utf8(value) | Value::Uri(value) => whole(ColumnKind::Utf8, Raw::Text(value)),
        Value::Keyword(value) => whole(ColumnKind::Utf8, Raw::Text(value.as_str())),
        Value::Binary(value) | Value::FixedSizeBinary(value) => whole(ColumnKind::Binary, Raw::Bytes(value)),
        Value::Uuid(value) => whole(ColumnKind::FixedSizeBinary(16), Raw::Fixed(value)),
        _ => Err(layout_error()),
    }
}

fn raw_calendar(value: &Value) -> Result<RawCell<'_>> {
    match value {
        Value::DateDay(days) => whole(ColumnKind::Date32, Raw::Count32(*days)),
        Value::DateMilli(millis) => whole(ColumnKind::Date64, Raw::Count64(*millis)),
        Value::Date(_) => Err(Anomaly::from_code(crate::errors::UNADMITTED_CALENDAR_VALUE, "Vector hashing requires admitted calendar values")),
        _ => raw_clock(value),
    }
}

fn raw_clock(value: &Value) -> Result<RawCell<'_>> {
    match value {
        Value::Time { value, unit, bit_width } => raw_time(*value, *unit, *bit_width),
        Value::Timestamp { value, unit, timezone, .. } =>
            whole(ColumnKind::Timestamp { unit: column_unit(*unit), zoned: timezone.is_some() }, Raw::Count64(*value)),
        Value::Duration { value, unit } => whole(ColumnKind::Duration(column_unit(*unit)), Raw::Count64(*value)),
        _ => raw_interval(value),
    }
}

fn raw_time(value: i64, unit: TimeUnit, bits: u8) -> Result<RawCell<'static>> {
    match step::time_cell(bits) {
        TimeCell::Narrow => whole(ColumnKind::Time32(column_unit(unit)), Raw::Count32(value as i32)),
        TimeCell::Wide => whole(ColumnKind::Time64(column_unit(unit)), Raw::Count64(value)),
        TimeCell::Unstored => Err(Anomaly::from_code(crate::errors::TIME_WIDTH, "Time vectors require 32 or 64 bits")),
    }
}

fn raw_interval(value: &Value) -> Result<RawCell<'_>> {
    match value {
        Value::IntervalYearMonth(months) => whole(ColumnKind::Interval(IntervalUnit::YearMonth), Raw::Count32(*months)),
        Value::IntervalDayTime { days, milliseconds } =>
            whole(ColumnKind::Interval(IntervalUnit::DayTime), Raw::DayTime(IntervalDayTime::new(*days, *milliseconds))),
        Value::IntervalMonthDayNano { months, days, nanoseconds } | Value::IntervalMonthDayMicro { months, days, nanoseconds } =>
            whole(ColumnKind::Interval(IntervalUnit::MonthDayNano), Raw::MonthDayNano(IntervalMonthDayNano::new(*months, *days, *nanoseconds))),
        _ => Err(layout_error()),
    }
}

/// The double nearest to a decimal.
pub fn decimal_double(value: &DecimalValue) -> Result<f64> {
    let width = step::coefficient_bytes(value.bit_width).ok_or_else(decimal_width)?;
    if value.unscaled.len() != width { return Err(decimal_width()); }
    Ok(rtdb_storage_encoding::decimal_float::decimal_bytes_to_f64(&value.unscaled, value.scale))
}

/// The one hash of a single value, read from a column or decoded. `scale` is that of a decimal.
fn hash_raw(kind: ColumnKind, raw: Raw<'_>, scale: i32, seed: u32, hash_bytes: fn(&[u8], u32) -> u32) -> Result<i32> {
    let bytes = |bytes: &[u8]| hash_bytes(bytes, seed) as i32;
    Ok(match (raw, kind) {
        (Raw::Bool(value), _) => step::truth_hash(value),
        // A time of day and a count of months hash as they are stored, and not as seconds.
        (Raw::Count32(count), ColumnKind::Time32(_) | ColumnKind::Interval(_)) => bytes(&count.to_le_bytes()),
        (Raw::Count64(count), ColumnKind::Time64(_)) => bytes(&count.to_le_bytes()),
        _ => hash_payload(kind, raw, scale, seed, hash_bytes)?,
    })
}

fn hash_payload(kind: ColumnKind, raw: Raw<'_>, scale: i32, seed: u32, hash_bytes: fn(&[u8], u32) -> u32) -> Result<i32> {
    let bytes = |bytes: &[u8]| hash_bytes(bytes, seed) as i32;
    Ok(match raw {
        Raw::DayTime(value) => bytes(&day_time_bytes(value.days, value.milliseconds)),
        Raw::MonthDayNano(value) => bytes(&month_day_nano_bytes(value.months, value.days, value.nanoseconds)),
        _ => match raw.as_bytes() {
            Some(own) => bytes(own),
            None => hash_double(raw.as_double(kind, scale).ok_or_else(layout_error)?, seed, hash_bytes),
        },
    })
}

fn hash_double(value: f64, seed: u32, hash_bytes: fn(&[u8], u32) -> u32) -> i32 { hash_bytes(&value.to_bits().to_be_bytes(), seed) as i32 }

fn day_time_bytes(days: i32, milliseconds: i32) -> [u8; 8] {
    let mut bytes = [0; 8];
    let (head, tail) = bytes.split_at_mut(4);
    head.copy_from_slice(&days.to_le_bytes());
    tail.copy_from_slice(&milliseconds.to_le_bytes());
    bytes
}

fn month_day_nano_bytes(months: i32, days: i32, nanoseconds: i64) -> [u8; 16] {
    let mut bytes = [0; 16];
    let (head, tail) = bytes.split_at_mut(8);
    head.copy_from_slice(&day_time_bytes(months, days));
    tail.copy_from_slice(&nanoseconds.to_le_bytes());
    bytes
}

/// Hashes in physical schema order, matching vector hashes used in JVM HLL metadata.
pub fn hash_cell(field: &Field, array: &dyn Array, row: usize, seed: u32) -> Result<i32> {
    VectorHash { seed, hash_bytes: xxhash32 }.of(&Hashed::cell(field, array, row))
}

/// Pre-bound flat scalar column hasher for HLL / statistics loops, avoiding per-row field metadata
/// lookup, `Any` downcasting, and `VectorHash` stack traversal while matching [`hash_cell`] bit-for-bit.
pub enum ColumnHasher<'a> {
    I64 { values: &'a [i64], nulls: Option<&'a arrow_buffer::NullBuffer>, seed: u32 },
    I32 { values: &'a [i32], nulls: Option<&'a arrow_buffer::NullBuffer>, seed: u32 },
    Utf8 { offsets: &'a [i32], values: &'a [u8], nulls: Option<&'a arrow_buffer::NullBuffer>, seed: u32 },
    Binary { offsets: &'a [i32], values: &'a [u8], nulls: Option<&'a arrow_buffer::NullBuffer>, seed: u32 },
    FixedSizeBinary { values: &'a [u8], width: usize, len: usize, nulls: Option<&'a arrow_buffer::NullBuffer>, seed: u32 },
}

impl<'a> ColumnHasher<'a> {
    /// Opens a fast hasher when `field` and `array` agree on a plain non-extension scalar layout.
    pub fn try_open(field: &Field, array: &'a dyn Array, seed: u32) -> Option<Self> {
        if !field.metadata().is_empty() || field.data_type() != array.data_type() {
            return None;
        }
        let nulls = array.nulls().filter(|n| n.null_count() > 0);
        match field.data_type() {
            DataType::Int64 => {
                let arr = array.as_any().downcast_ref::<arrow_array::Int64Array>()?;
                Some(Self::I64 { values: arr.values().as_ref(), nulls, seed })
            }
            DataType::Int32 => {
                let arr = array.as_any().downcast_ref::<arrow_array::Int32Array>()?;
                Some(Self::I32 { values: arr.values().as_ref(), nulls, seed })
            }
            DataType::Utf8 => {
                let arr = array.as_any().downcast_ref::<arrow_array::StringArray>()?;
                Some(Self::Utf8 { offsets: arr.value_offsets(), values: arr.value_data(), nulls, seed })
            }
            DataType::Binary => {
                let arr = array.as_any().downcast_ref::<arrow_array::BinaryArray>()?;
                Some(Self::Binary { offsets: arr.value_offsets(), values: arr.value_data(), nulls, seed })
            }
            DataType::FixedSizeBinary(width) if *width >= 0 => {
                let arr = array.as_any().downcast_ref::<arrow_array::FixedSizeBinaryArray>()?;
                let w = *width as usize;
                let data = arr.value_data();
                if data.len() < arr.len().saturating_mul(w) {
                    return None;
                }
                Some(Self::FixedSizeBinary { values: data, width: w, len: arr.len(), nulls, seed })
            }
            _ => None,
        }
    }

    #[inline(always)]
    pub fn hash_present(&self, row: usize) -> Result<Option<i32>> {
        match *self {
            Self::I64 { values, nulls, seed } => {
                let &v = values.get(row).ok_or_else(layout_error)?;
                if nulls.is_some_and(|n| n.is_null(row)) { return Ok(None); }
                Ok(Some(hash_double(v as f64, seed, xxhash32)))
            }
            Self::I32 { values, nulls, seed } => {
                let &v = values.get(row).ok_or_else(layout_error)?;
                if nulls.is_some_and(|n| n.is_null(row)) { return Ok(None); }
                Ok(Some(hash_double(f64::from(v), seed, xxhash32)))
            }
            Self::Utf8 { offsets, values, nulls, seed }
            | Self::Binary { offsets, values, nulls, seed } => {
                let (&s, &e) = offsets.get(row).zip(offsets.get(row + 1)).ok_or_else(layout_error)?;
                if nulls.is_some_and(|n| n.is_null(row)) { return Ok(None); }
                let slice = values.get(s as usize..e as usize).ok_or_else(layout_error)?;
                Ok(Some(xxhash32(slice, seed) as i32))
            }
            Self::FixedSizeBinary { values, width, len, nulls, seed } => {
                if row >= len { return Err(layout_error()); }
                if nulls.is_some_and(|n| n.is_null(row)) { return Ok(None); }
                let start = row * width;
                let slice = values.get(start..start + width).ok_or_else(layout_error)?;
                Ok(Some(xxhash32(slice, seed) as i32))
            }
        }
    }
}

fn downcast<T: 'static>(array: &dyn Array) -> Result<&T> { array.as_any().downcast_ref().ok_or_else(layout_error) }
fn layout_error() -> Anomaly { Anomaly::from_code(crate::errors::HASH_ARRAY_LAYOUT, "Hash cell index, field, and array must agree") }
fn decimal_width() -> Anomaly { Anomaly::from_code(crate::errors::DECIMAL_WIDTH, "Decimal coefficient must fill its declared signed width") }


#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Float64Array, UInt64Array};

    #[test]
    fn column_hasher_matches_hash_cell_across_flat_types() {
        use arrow_array::{BinaryArray, FixedSizeBinaryArray, Int32Array, Int64Array, StringArray};

        let i64_f = Field::new("i", DataType::Int64, true);
        let i64_a = Int64Array::from(vec![Some(0), Some(-1), Some(42), None, Some(i64::MAX)]);
        let h = ColumnHasher::try_open(&i64_f, &i64_a, 0).unwrap();
        for row in 0..i64_a.len() {
            let expected = (!i64_a.is_null(row)).then(|| hash_cell(&i64_f, &i64_a, row, 0).unwrap());
            assert_eq!(h.hash_present(row).unwrap(), expected);
        }

        let i32_f = Field::new("j", DataType::Int32, false);
        let i32_a = Int32Array::from(vec![-100, 0, 777]);
        let h = ColumnHasher::try_open(&i32_f, &i32_a, 0).unwrap();
        for row in 0..i32_a.len() {
            assert_eq!(h.hash_present(row).unwrap(), Some(hash_cell(&i32_f, &i32_a, row, 0).unwrap()));
        }

        let s_f = Field::new("s", DataType::Utf8, true);
        let s_a = StringArray::from(vec![Some(""), Some("region-0"), None, Some("longer-text-value")]);
        let h = ColumnHasher::try_open(&s_f, &s_a, 0).unwrap();
        for row in 0..s_a.len() {
            let expected = (!s_a.is_null(row)).then(|| hash_cell(&s_f, &s_a, row, 0).unwrap());
            assert_eq!(h.hash_present(row).unwrap(), expected);
        }

        let b_f = Field::new("b", DataType::Binary, false);
        let b_a = BinaryArray::from_vec(vec![b"", b"abc", b"0123456789abcdef"]);
        let h = ColumnHasher::try_open(&b_f, &b_a, 0).unwrap();
        for row in 0..b_a.len() {
            assert_eq!(h.hash_present(row).unwrap(), Some(hash_cell(&b_f, &b_a, row, 0).unwrap()));
        }

        let fsb_f = Field::new("id", DataType::FixedSizeBinary(4), false);
        let fsb_a = FixedSizeBinaryArray::try_from_iter([[1, 2, 3, 4], [5, 6, 7, 8]].iter()).unwrap();
        let h = ColumnHasher::try_open(&fsb_f, &fsb_a, 0).unwrap();
        for row in 0..fsb_a.len() {
            assert_eq!(h.hash_present(row).unwrap(), Some(hash_cell(&fsb_f, &fsb_a, row, 0).unwrap()));
        }
    }

    #[test]
    fn xxhash32_keeps_its_vectors_at_every_length_of_stripes_and_tail() {
        assert_eq!(xxhash32(b"abc", 0), 0x32d1_53ff);
        for (length, seed, expected) in [
            (0u8, 0x0, 0x02cc5d05), (1, 0x0, 0xcf65b03e), (4, 0x7, 0x9db73bfa), (15, 0x0, 0x57c01ece), (16, 0x0, 0xb72837f4),
            (19, 0x1f, 0xcaed64b0), (31, 0xae, 0x0d0307a3), (32, 0xffffffff, 0xf64b0c63), (63, 0x1, 0x07739e82),
        ] {
            let bytes: Vec<u8> = (0..length).collect();
            assert_eq!(xxhash32(&bytes, seed), expected, "{length}");
        }
    }

    #[test]
    fn nested_map_hashes_its_key_before_its_list_in_owned_and_borrowed_values() {
        let hash = VectorHash { seed: 13, hash_bytes: xxhash32 };
        let single = |n| hash_value(&Value::U64(n), hash.seed).unwrap() as u32;
        let list = Value::list(vec![Value::U64(2), Value::U64(3)]);
        let map = Value::Map { entries: vec![(Value::U64(1), list)], sorted: false };
        let expected = combine(single(1), combine(single(2), single(3))) as i32;
        assert_eq!(hash_value(&map, hash.seed).unwrap(), expected);
        assert_eq!(hash.of(&Hashed::Value(Cow::Owned(map))).unwrap(), expected);
    }

    #[test]
    fn half_floats_hash_as_the_double_they_denote() {
        let seed = 31;
        let half = half::f16::from_f64(1.5);
        let expected = hash_value(&Value::F64(1.5), seed).unwrap();
        assert_eq!(hash_value(&Value::F16(half.to_bits()), seed).unwrap(), expected);
        let column = arrow_array::Float16Array::from(vec![half]);
        let field = Field::new("half", DataType::Float16, false);
        assert_eq!(hash_cell(&field, &column, 0, seed).unwrap(), expected);
    }

    #[test]
    fn a_cell_of_a_sliced_run_hashes_as_the_value_of_its_run() {
        let ends = arrow_array::Int32Array::from(vec![2, 5, 6]);
        let runs = arrow_array::RunArray::<arrow_array::types::Int32Type>::try_new(&ends, &UInt64Array::from(vec![Some(7), None, Some(9)])).unwrap();
        let field = Field::new("x", runs.data_type().clone(), false);
        let runs = runs.slice(1, 5);
        let hash = |value: Option<u64>| value.map_or(0, |value| hash_value(&Value::U64(value), 3).unwrap());
        for (row, value) in [Some(7), None, None, None, Some(9)].into_iter().enumerate() {
            assert_eq!(hash_cell(&field, &runs, row, 3).unwrap(), hash(value), "{row}");
        }
        assert!(crate::parts::runs(&runs, 4..6).is_err());
    }

    #[test]
    fn wave4_list_hash_retains_selected_order_nulls_and_float_bits() {
        let float = Float64Array::from(vec![Some(7.0), Some(-0.0), None, Some(f64::from_bits(0x7ff8_0000_0000_0042)), Some(13.0)]);
        let field = Field::new("item", DataType::Float64, true);
        let seed = 174;
        let hash = |row| hash_cell(&field, &float, row, seed).unwrap();
        let expected = (1..4).fold(0, |acc, row| combine(acc, hash(row) as u32)) as i32;
        let run = |field: &Field, array: &dyn Array, rows, set|
            VectorHash { seed, hash_bytes: xxhash32 }.of(&Hashed::Run { field, array, column: SingleColumn::open(field, array).unwrap(), rows, set }).unwrap();
        assert_eq!(run(&field, &float, 1..4, false), expected);
        let unsigned = UInt64Array::from(vec![Some(1), Some(u64::MAX), None]);
        let field = Field::new("item", DataType::UInt64, true);
        let expected = (0..3).fold(0i32, |acc, row| acc.wrapping_add(hash_cell(&field, &unsigned, row, seed).unwrap()));
        assert_eq!(run(&field, &unsigned, 0..3, true), expected);
    }
}
