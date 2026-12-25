use std::{borrow::Cow, ops::Range};

use arrow_array::{Array, StructArray};
use arrow_buffer::{IntervalDayTime, IntervalMonthDayNano};
use arrow_schema::{DataType, Field, Fields};
use rtdb_value::{
    decimal_arrow::{decimal_storage_precision, decimal_storage_scale}, decimal_text::DecimalValue, error::{Anomaly, Result},
    gather::{Gather, Node, gather}, logical::TimeUnit, uri::UriParts, value::Value,
};

use crate::{
    EXTENSION_NAME_KEY, ExtensionType, column_type::{ColumnKind, IntervalUnit}, raw_cell::{Cells, Raw, coefficient}, read_value,
    scalar_table::{carrier, column_unit},
};

use rtdb_value::murmur3::murmur3_32;

/// XXHash32 with the same unsigned wraparound and seed as `xtdb.util.Hasher.Xx`.
#[allow(clippy::indexing_slicing, reason = "Each lane is read only while the loop has checked that its bytes remain.")]
pub fn xxhash32(bytes: &[u8], seed: u32) -> u32 {
    const P1: u32 = 0x9e37_79b1;
    const P2: u32 = 0x85eb_ca77;
    const P3: u32 = 0xc2b2_ae3d;
    const P4: u32 = 0x27d4_eb2f;
    const P5: u32 = 0x1656_67b1;
    let lane = |index: usize| u32::from_le_bytes([bytes[index], bytes[index + 1], bytes[index + 2], bytes[index + 3]]);
    let step = |acc: u32, value: u32| acc.wrapping_add(value.wrapping_mul(P2)).rotate_left(13).wrapping_mul(P1);
    let mut index = 0;
    let mut hash = if bytes.len() >= 16 {
        let mut v1 = seed.wrapping_add(P1).wrapping_add(P2);
        let mut v2 = seed.wrapping_add(P2);
        let mut v3 = seed;
        let mut v4 = seed.wrapping_sub(P1);
        while index <= bytes.len() - 16 {
            v1 = step(v1, lane(index));
            v2 = step(v2, lane(index + 4));
            v3 = step(v3, lane(index + 8));
            v4 = step(v4, lane(index + 12));
            index += 16;
        }
        v1.rotate_left(1).wrapping_add(v2.rotate_left(7)).wrapping_add(v3.rotate_left(12)).wrapping_add(v4.rotate_left(18))
    } else { seed.wrapping_add(P5) };
    hash = hash.wrapping_add(bytes.len() as u32);
    while bytes.len() - index >= 4 {
        hash = hash.wrapping_add(lane(index).wrapping_mul(P3)).rotate_left(17).wrapping_mul(P4);
        index += 4;
    }
    while index < bytes.len() {
        hash = hash.wrapping_add(u32::from(bytes[index]).wrapping_mul(P5)).rotate_left(11).wrapping_mul(P1);
        index += 1;
    }
    hash ^= hash >> 15;
    hash = hash.wrapping_mul(P2);
    hash ^= hash >> 13;
    hash = hash.wrapping_mul(P3);
    hash ^ (hash >> 16)
}

fn combine(current: i32, next: i32) -> i32 { current.wrapping_mul(31).wrapping_add(next) }

pub fn hash_float_components(values: impl Iterator<Item = Option<f64>>, seed: u32, hash_bytes: fn(&[u8], u32) -> u32) -> i32 {
    values.fold(0, |hash, value| {
        let value = value.map_or(0, |value| hash_double(value, seed, hash_bytes));
        combine(hash, value)
    })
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
/// has no members, and `rtdb_value::gather` is the one walk over the members of everything else.
#[derive(Clone, Copy)]
struct VectorHash { seed: u32, hash_bytes: fn(&[u8], u32) -> u32 }

impl VectorHash {
    fn of(self, node: &Hashed<'_>) -> Result<i32> {
        gather(node, |node| self.says(node), |hash, member| combine(hash as i32, member as i32) as u32, u32::wrapping_add)
            .map(|hash| hash as i32)
    }

    fn says(self, node: &Hashed<'_>) -> Result<Gather> {
        Ok(match node {
            Hashed::Entry(..) | Hashed::Fields { .. } => Gather::Fold,
            Hashed::Null => Gather::Leaf(0),
            Hashed::Flawed(anomaly) => return Err(anomaly.clone()),
            Hashed::Single { column, row } => Gather::Leaf(self.hash(column, column.cells.get(*row)?)? as u32),
            Hashed::Run { set, .. } => if *set { Gather::Sum } else { Gather::Fold },
            Hashed::Value(value) => match value.as_ref() {
                Value::Null | Value::Undefined => Gather::Leaf(0),
                Value::List(_) | Value::FixedSizeList(_) | Value::Struct(_) | Value::Map { .. } => Gather::Fold,
                Value::Set(_) => Gather::Sum,
                Value::TimestampTzRange { lower, upper } => {
                    let bound = |micros| self.raw(ColumnKind::Timestamp { unit: column_unit(TimeUnit::Microsecond), zoned: true }, Raw::Count64(micros), 0);
                    Gather::Leaf(combine(bound(*lower)?, bound(*upper)?) as u32)
                }
                single => {
                    let (kind, raw, scale) = raw_of(single)?;
                    Gather::Leaf(self.raw(kind, raw, scale)? as u32)
                }
            },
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
        let extension = match field.metadata().get(EXTENSION_NAME_KEY) {
            None => None,
            Some(name) => match ExtensionType::from_name(name) {
                Some(kind) => Some(kind),
                None => return Ok(None),
            },
        };
        let scale = rtdb_value::decimal_arrow::decimal_field_parameters(field)?.map_or(0, |parameters| parameters.scale);
        if extension.is_some_and(|extension| ColumnKind::of(field.data_type()) != Some(carrier(extension))) { return Ok(None); }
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
        if row >= array.len() || array.data_type() != field.data_type() { return Err(layout_error()); }
        if let Some(held) = crate::parts::held(field, array, row).map_err(|_| layout_error())? {
            return Self::open(held.field, held.array, held.row);
        }
        if array.is_null(row) || field.data_type() == &DataType::Null { return Ok(Self::Null); }
        if let DataType::Struct(fields) = field.data_type() {
            return Ok(Self::Fields { fields, values: downcast::<StructArray>(array)?, row });
        }
        if let DataType::List(item) | DataType::FixedSizeList(item, _) | DataType::Map(item, _) = field.data_type() {
            let (array, rows) = crate::parts::children(array, row)?;
            if array.data_type() != item.data_type() { return Err(layout_error()); }
            let set = matches!(field.data_type(), DataType::List(_))
                && field.metadata().get(EXTENSION_NAME_KEY).is_some_and(|name| name == ExtensionType::Set.name());
            return Ok(Self::Run { field: item, array, column: SingleColumn::open(item, array)?, rows, set });
        }
        Ok(match SingleColumn::open(field, array)? {
            Some(column) => Self::Single { column, row },
            None => Self::Value(Cow::Owned(read_value(field, array, row)?)),
        })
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
}

impl Node for Hashed<'_> {
    fn count(&self) -> usize {
        match self {
            Self::Entry(..) => 2,
            Self::Fields { fields, .. } => fields.len(),
            Self::Run { rows, .. } => rows.len(),
            Self::Null | Self::Single { .. } | Self::Flawed(_) => 0,
            Self::Value(value) => match value.as_ref() {
                Value::List(values) | Value::FixedSizeList(values) => values.len(),
                Value::Set(values) => values.len(),
                Value::Struct(fields) => fields.len(),
                Value::Map { entries, .. } => entries.len(),
                _ => 0,
            },
        }
    }

    fn member(&self, at: usize) -> Self {
        let own = |value: Cow<'_, Value>| Cow::Owned(value.into_owned());
        let member = match self {
            Self::Value(Cow::Borrowed(value)) => Self::of_value(value, at),
            Self::Value(Cow::Owned(value)) => match Hashed::of_value(value, at) {
                Some(Hashed::Value(value)) => Some(Self::Value(own(value))),
                Some(Hashed::Entry(key, value)) => Some(Self::Entry(own(key), own(value))),
                _ => None,
            },
            Self::Entry(key, value) => Some(Self::Value(if at == 0 { key.clone() } else { value.clone() })),
            Self::Fields { fields, values, row } => fields.get(at).zip(values.columns().get(at))
                .map(|(field, column)| Self::cell(field, column.as_ref(), *row)),
            Self::Run { field, array, column, rows, .. } => rows.start.checked_add(at).map(|row| match column {
                Some(column) => Self::Single { column: *column, row },
                None => Self::cell(field, *array, row),
            }),
            Self::Null | Self::Single { .. } | Self::Flawed(_) => None,
        };
        // The walk asks only for a member that the node counts.
        member.unwrap_or_else(|| Self::Flawed(layout_error()))
    }
}

/// A decoded value without members as its column would hold it, and the scale of a decimal.
fn raw_of(value: &Value) -> Result<(ColumnKind, Raw<'_>, i32)> {
    let whole = |kind, raw| Ok((kind, raw, 0));
    match value {
        Value::Bool(value) => whole(ColumnKind::Boolean, Raw::Bool(*value)),
        Value::I8(value) => whole(ColumnKind::Int8, Raw::I8(*value)),
        Value::I16(value) => whole(ColumnKind::Int16, Raw::I16(*value)),
        Value::I32(value) | Value::Oid(value) | Value::RegClass(value) | Value::RegProc(value) => whole(ColumnKind::Int32, Raw::I32(*value)),
        Value::I64(value) => whole(ColumnKind::Int64, Raw::I64(*value)),
        Value::U8(value) => whole(ColumnKind::UInt8, Raw::U8(*value)),
        Value::U16(value) => whole(ColumnKind::UInt16, Raw::U16(*value)),
        Value::U32(value) => whole(ColumnKind::UInt32, Raw::U32(*value)),
        Value::U64(value) => whole(ColumnKind::UInt64, Raw::U64(*value)),
        Value::F16(bits) => whole(ColumnKind::Float16, Raw::F16(half::f16::from_bits(*bits))),
        Value::F32(value) => whole(ColumnKind::Float32, Raw::F32(*value)),
        Value::F64(value) => whole(ColumnKind::Float64, Raw::F64(*value)),
        Value::Decimal(value) => {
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
        Value::Utf8(value) | Value::Uri(value) => whole(ColumnKind::Utf8, Raw::Text(value)),
        Value::Keyword(value) => whole(ColumnKind::Utf8, Raw::Text(value.as_str())),
        Value::Binary(value) | Value::FixedSizeBinary(value) => whole(ColumnKind::Binary, Raw::Bytes(value)),
        Value::Uuid(value) => whole(ColumnKind::FixedSizeBinary(16), Raw::Fixed(value)),
        Value::DateDay(days) => whole(ColumnKind::Date32, Raw::Count32(*days)),
        Value::DateMilli(millis) => whole(ColumnKind::Date64, Raw::Count64(*millis)),
        Value::Time { value, unit, bit_width: 32 } => whole(ColumnKind::Time32(column_unit(*unit)), Raw::Count32(*value as i32)),
        Value::Time { value, unit, bit_width: 64 } => whole(ColumnKind::Time64(column_unit(*unit)), Raw::Count64(*value)),
        Value::Timestamp { value, unit, timezone, .. } =>
            whole(ColumnKind::Timestamp { unit: column_unit(*unit), zoned: timezone.is_some() }, Raw::Count64(*value)),
        Value::Duration { value, unit } => whole(ColumnKind::Duration(column_unit(*unit)), Raw::Count64(*value)),
        Value::IntervalYearMonth(months) => whole(ColumnKind::Interval(IntervalUnit::YearMonth), Raw::Count32(*months)),
        Value::IntervalDayTime { days, milliseconds } =>
            whole(ColumnKind::Interval(IntervalUnit::DayTime), Raw::DayTime(IntervalDayTime::new(*days, *milliseconds))),
        Value::IntervalMonthDayNano { months, days, nanoseconds } | Value::IntervalMonthDayMicro { months, days, nanoseconds } =>
            whole(ColumnKind::Interval(IntervalUnit::MonthDayNano), Raw::MonthDayNano(IntervalMonthDayNano::new(*months, *days, *nanoseconds))),
        Value::Date(_) => Err(Anomaly::from_code(crate::errors::UNADMITTED_CALENDAR_VALUE, "Vector hashing requires admitted calendar values")),
        Value::Time { .. } => Err(Anomaly::from_code(crate::errors::TIME_WIDTH, "Time vectors require 32 or 64 bits")),
        Value::Null | Value::Undefined | Value::List(_) | Value::FixedSizeList(_) | Value::Set(_) | Value::Struct(_) | Value::Map { .. }
        | Value::TimestampTzRange { .. } => Err(layout_error()),
    }
}

/// The double nearest to a decimal.
pub fn decimal_double(value: &DecimalValue) -> Result<f64> {
    let width = match value.bit_width {
        32 | 64 | 128 | 256 => usize::from(value.bit_width / 8),
        _ => return Err(decimal_width()),
    };
    if value.unscaled.len() != width { return Err(decimal_width()); }
    Ok(rtdb_value::decimal_float::decimal_bytes_to_f64(&value.unscaled, value.scale))
}

/// The one hash of a single value, read from a column or decoded. `scale` is that of a decimal.
fn hash_raw(kind: ColumnKind, raw: Raw<'_>, scale: i32, seed: u32, hash_bytes: fn(&[u8], u32) -> u32) -> Result<i32> {
    let bytes = |bytes: &[u8]| hash_bytes(bytes, seed) as i32;
    Ok(match (raw, kind) {
        (Raw::Bool(value), _) => if value { 17 } else { 19 },
        // A time of day and a count of months hash as they are stored, and not as seconds.
        (Raw::Count32(count), ColumnKind::Time32(_) | ColumnKind::Interval(_)) => bytes(&count.to_le_bytes()),
        (Raw::Count64(count), ColumnKind::Time64(_)) => bytes(&count.to_le_bytes()),
        (Raw::DayTime(value), _) => bytes(&day_time_bytes(value.days, value.milliseconds)),
        (Raw::MonthDayNano(value), _) => bytes(&month_day_nano_bytes(value.months, value.days, value.nanoseconds)),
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

fn downcast<T: 'static>(array: &dyn Array) -> Result<&T> { array.as_any().downcast_ref().ok_or_else(layout_error) }
fn layout_error() -> Anomaly { Anomaly::from_code(crate::errors::HASH_ARRAY_LAYOUT, "Hash cell index, field, and array must agree") }
fn decimal_width() -> Anomaly { Anomaly::from_code(crate::errors::DECIMAL_WIDTH, "Decimal coefficient must fill its declared signed width") }


#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Float64Array, UInt64Array};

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
        let expected = (1..4).fold(0, |acc, row| combine(acc, hash(row)));
        let run = |field: &Field, array: &dyn Array, rows, set|
            VectorHash { seed, hash_bytes: xxhash32 }.of(&Hashed::Run { field, array, column: SingleColumn::open(field, array).unwrap(), rows, set }).unwrap();
        assert_eq!(run(&field, &float, 1..4, false), expected);
        let unsigned = UInt64Array::from(vec![Some(1), Some(u64::MAX), None]);
        let field = Field::new("item", DataType::UInt64, true);
        let expected = (0..3).fold(0i32, |acc, row| acc.wrapping_add(hash_cell(&field, &unsigned, row, seed).unwrap()));
        assert_eq!(run(&field, &unsigned, 0..3, true), expected);
    }
}
