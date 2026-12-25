use arrow_array::{Array, PrimitiveArray, StringArray, StructArray, types::*};
use arrow_schema::{DataType, Field};
use rtdb_value::{error::{Anomaly, Result}, decimal_text::DecimalValue, logical::TimeUnit, uri::UriParts, value::Value};

use crate::{EXTENSION_NAME_KEY, ExtensionType, column_type::ColumnKind, raw_cell::{self, Number, Raw}, read_value, scalar_table::{carrier, scalar_unit}};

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
        let value = value.map_or(0, |value| hash_bytes(&value.to_bits().to_be_bytes(), seed) as i32);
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
    let float_hash = |value: f64, seed| hash_bytes(&value.to_bits().to_be_bytes(), seed) as i32;
    let nested = |value: &Value, seed| hash_value_with(value, seed, hash_bytes);
    Ok(match value {
        Value::Undefined | Value::Null => 0,
        Value::Bool(value) => if *value { 17 } else { 19 },
        Value::I8(value) => float_hash(value.number(), seed),
        Value::I16(value) => float_hash(value.number(), seed),
        Value::I32(value) | Value::Oid(value) | Value::RegClass(value) | Value::RegProc(value) => float_hash(value.number(), seed),
        Value::I64(value) => float_hash(value.number(), seed),
        Value::U8(value) => float_hash(value.number(), seed),
        Value::U16(value) => float_hash(value.number(), seed),
        Value::U32(value) => float_hash(value.number(), seed),
        Value::U64(value) => float_hash(value.number(), seed),
        Value::F16(bits) => float_hash(half::f16::from_bits(*bits).number(), seed),
        Value::F32(value) => float_hash(value.number(), seed),
        Value::F64(value) => float_hash(value.number(), seed),
        Value::Decimal(value) => float_hash(decimal_double(value)?, seed),
        Value::Utf8(value) | Value::Uri(value) => hash_bytes(value.as_bytes(), seed) as i32,
        Value::Keyword(value) => hash_bytes(value.as_str().as_bytes(), seed) as i32,
        Value::Binary(value) | Value::FixedSizeBinary(value) => hash_bytes(value, seed) as i32,
        Value::Uuid(value) => hash_bytes(value, seed) as i32,
        Value::Date(_) => return Err(Anomaly::from_code(crate::errors::UNADMITTED_CALENDAR_VALUE, "Vector hashing requires admitted calendar values")),
        Value::DateDay(value) => float_hash(day_seconds(*value), seed),
        Value::DateMilli(value) => float_hash(milli_day_seconds(*value), seed),
        Value::Time { value, bit_width: 32, .. } => hash_bytes(&(*value as i32).to_le_bytes(), seed) as i32,
        Value::Time { value, bit_width: 64, .. } => hash_bytes(&value.to_le_bytes(), seed) as i32,
        Value::Time { .. } => return Err(Anomaly::from_code(crate::errors::TIME_WIDTH, "Time vectors require 32 or 64 bits")),
        Value::Timestamp { value, unit, .. } | Value::Duration { value, unit } => float_hash(seconds(*value, *unit), seed),
        Value::IntervalYearMonth(value) => hash_bytes(&value.to_le_bytes(), seed) as i32,
        Value::IntervalDayTime { days, milliseconds } => hash_bytes(&day_time_bytes(*days, *milliseconds), seed) as i32,
        Value::IntervalMonthDayNano { months, days, nanoseconds } | Value::IntervalMonthDayMicro { months, days, nanoseconds } =>
            hash_bytes(&month_day_nano_bytes(*months, *days, *nanoseconds), seed) as i32,
        Value::List(_) | Value::FixedSizeList(_) => {
            let values = value.list_view().ok_or_else(layout_error)?;
            if let rtdb_value::list_value::ListView::F32(array) = values {
                crate::parts::page(array)?.fold(0, |hash, value| combine(hash, value.map_or(0, |value| float_hash(f64::from(value), seed))))
            } else if let rtdb_value::list_value::ListView::F64(array) = values {
                crate::parts::page(array)?.fold(0, |hash, value| combine(hash, value.map_or(0, |value| float_hash(value, seed))))
            } else if values.is_float() {
                (0..values.len()).fold(0, |hash, index| {
                    combine(hash, values.float_component(index).map_or(0, |value| float_hash(value, seed)))
                })
            } else if let rtdb_value::list_value::ListView::Numeric(values) = values {
                let array = values.array().as_ref();
                (0..array.len()).try_fold(0, |hash, row| {
                    let cell = crate::ArrowCell { field: values.field(), array, row }.physical()?;
                    let next = if cell.array.is_null(cell.row) { 0 } else {
                        scalar_hash_with(cell.field, cell.array, cell.row, seed, hash_bytes)?
                            .ok_or_else(layout_error)?
                    };
                    Ok::<i32, Anomaly>(combine(hash, next))
                })?
            } else {
                values.iter().try_fold(0, |hash, value| Ok::<i32, Anomaly>(combine(hash, nested(value.as_ref(), seed)?)))?
            }
        },
        Value::Set(values) => values.iter().try_fold(0i32, |hash, value| Ok::<i32, Anomaly>(hash.wrapping_add(nested(value, seed)?)))?,
        Value::Struct(fields) => fields.values().try_fold(0, |hash, value| Ok::<i32, Anomaly>(combine(hash, nested(value, seed)?)))?,
        Value::Map { entries, .. } => entries.iter().try_fold(0, |hash, (key, value)| {
            Ok::<i32, Anomaly>(combine(hash, combine(nested(key, seed)?, nested(value, seed)?)))
        })?,
        Value::TimestampTzRange { lower, upper } => combine(float_hash(*lower as f64 / 1_000_000.0, seed), float_hash(*upper as f64 / 1_000_000.0, seed)),
    })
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

pub fn decimal_cell_as_f64(field: &Field, array: &dyn Array, row: usize) -> Result<f64> {
    if row >= array.len() || array.data_type() != field.data_type() { return Err(layout_error()); }
    let (parameters, bytes) = (crate::ArrowCell { field, array, row }).decimal_coefficient()?.ok_or_else(decimal_width)?;
    let width = usize::from(parameters.bit_width / 8);
    let bytes = bytes.get(bytes.len() - width..).ok_or_else(decimal_width)?;
    Ok(rtdb_value::decimal_float::decimal_bytes_to_f64(bytes, parameters.scale))
}

fn scalar_hash_with(
    field: &Field, array: &dyn Array, row: usize, seed: u32, hash_bytes: fn(&[u8], u32) -> u32,
) -> Result<Option<i32>> {
    let extension = field.metadata().get(EXTENSION_NAME_KEY).map(String::as_str);
    let parsed = match extension {
        None => None,
        Some(name) => match ExtensionType::from_name(name) {
            Some(kind) => Some(kind),
            None => return Ok(None),
        },
    };
    if !field.metadata().is_empty() {
        rtdb_value::decimal_arrow::decimal_field_parameters(field)?;
        if parsed.is_some_and(|extension| ColumnKind::of(field.data_type()) != Some(carrier(extension))) { return Ok(None); }
    }
    let bytes = |bytes: &[u8]| hash_bytes(bytes, seed) as i32;
    let double = |value: f64| bytes(&value.to_bits().to_be_bytes());
    if field.data_type() == &DataType::Null { return Ok(Some(0)); }
    let Some((kind, raw)) = raw_cell::read(array, row)? else { return Ok(None); };
    Ok(Some(match (raw, kind) {
        (Raw::Bool(value), _) => if value { 17 } else { 19 },
        (Raw::I8(value), _) => double(value.number()),
        (Raw::I16(value), _) => double(value.number()),
        (Raw::I32(value), _) => double(value.number()),
        (Raw::I64(value), _) => double(value.number()),
        (Raw::U8(value), _) => double(value.number()),
        (Raw::U16(value), _) => double(value.number()),
        (Raw::U32(value), _) => double(value.number()),
        (Raw::U64(value), _) => double(value.number()),
        (Raw::F16(value), _) => double(value.number()),
        (Raw::F32(value), _) => double(value.number()),
        (Raw::F64(value), _) => double(value.number()),
        (Raw::Count32(days), ColumnKind::Date32) => double(day_seconds(days)),
        (Raw::Count64(millis), ColumnKind::Date64) => double(milli_day_seconds(millis)),
        (Raw::Count64(ticks), ColumnKind::Timestamp { unit, .. } | ColumnKind::Duration(unit)) => double(seconds(ticks, scalar_unit(unit))),
        (Raw::Count32(count), _) => bytes(&count.to_le_bytes()),
        (Raw::Count64(count), _) => bytes(&count.to_le_bytes()),
        (Raw::DayTime(value), _) => bytes(&day_time_bytes(value.days, value.milliseconds)),
        (Raw::MonthDayNano(value), _) => bytes(&month_day_nano_bytes(value.months, value.days, value.nanoseconds)),
        (Raw::Coefficient { .. }, _) => double(decimal_cell_as_f64(field, array, row)?),
        (Raw::Text(text), _) => {
            if parsed == Some(ExtensionType::Uri) { UriParts::parse(text)?; }
            bytes(text.as_bytes())
        }
        (Raw::Bytes(value) | Raw::Fixed(value), _) => bytes(value),
    }))
}

/// The seconds from 1970 to a day.
fn day_seconds(days: i32) -> f64 { i64::from(days).wrapping_mul(86_400) as f64 }

/// The seconds from 1970 to the day that holds a millisecond.
fn milli_day_seconds(millis: i64) -> f64 { (millis.div_euclid(rtdb_value::calendar::MILLIS_PER_DAY) * 86_400) as f64 }

fn seconds(ticks: i64, unit: TimeUnit) -> f64 { ticks as f64 / unit.units_per_second() as f64 }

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
    if row >= array.len() || array.data_type() != field.data_type() { return Err(layout_error()); }
    if let Some(held) = crate::parts::held(field, array, row).map_err(|_| layout_error())? {
        return hash_cell(held.field, held.array, held.row, seed);
    }
    if array.is_null(row) { return Ok(0); }
    match field.data_type() {
        DataType::Struct(fields) => {
            let values = downcast::<StructArray>(array)?;
            fields.iter().enumerate().try_fold(0, |hash, (index, child)| Ok::<i32, Anomaly>(combine(hash, hash_cell(child, values.column(index).as_ref(), row, seed)?)))
        }
        DataType::List(child) => {
            let (values, range) = crate::parts::children(array, row)?;
            let set = field.metadata().get(EXTENSION_NAME_KEY).is_some_and(|name| name == ExtensionType::Set.name());
            hash_sequence(child, values, range, seed, set, xxhash32)
        }
        DataType::FixedSizeList(child, _) => {
            let (values, range) = crate::parts::children(array, row)?;
            hash_sequence(child, values, range, seed, false, xxhash32)
        }
        DataType::Map(child, _) => {
            let (entries, mut range) = crate::parts::children(array, row)?;
            range.try_fold(0, |hash, index| Ok::<i32, Anomaly>(combine(hash, hash_cell(child, entries, index, seed)?)))
        }
        _ => match scalar_hash_with(field, array, row, seed, xxhash32)? {
            Some(hash) => Ok(hash),
            None => hash_value(&read_value(field, array, row)?, seed),
        },
    }
}

fn hash_sequence(
    field: &Field, array: &dyn Array, mut range: std::ops::Range<usize>, seed: u32, set: bool,
    hash_bytes: fn(&[u8], u32) -> u32,
) -> Result<i32> {
    if range.is_empty() { return Ok(0); }
    if range.end > array.len() || array.data_type() != field.data_type() { return Err(layout_error()); }
    let add = if set { i32::wrapping_add } else { combine };
    let double = |value: f64| hash_bytes(&value.to_bits().to_be_bytes(), seed) as i32;
    macro_rules! primitive {
        ($ty:ty) => {{
            let page = crate::parts::page(downcast::<PrimitiveArray<$ty>>(array)?)?;
            Ok(page.slice(range.start, range.end).ok_or_else(layout_error)?
                .fold(0, |hash, cell| add(hash, match cell { Some(value) => double(value.number()), None => 0 })))
        }};
    }
    if field.metadata().is_empty() {
        match field.data_type() {
            DataType::Null => return Ok(0),
            DataType::Int8 => return primitive!(Int8Type),
            DataType::Int16 => return primitive!(Int16Type),
            DataType::Int32 => return primitive!(Int32Type),
            DataType::Int64 => return primitive!(Int64Type),
            DataType::UInt8 => return primitive!(UInt8Type),
            DataType::UInt16 => return primitive!(UInt16Type),
            DataType::UInt32 => return primitive!(UInt32Type),
            DataType::UInt64 => return primitive!(UInt64Type),
            DataType::Float32 => return primitive!(Float32Type),
            DataType::Float64 => return primitive!(Float64Type),
            DataType::Utf8 => {
                let texts = crate::parts::texts(downcast::<StringArray>(array)?, range.clone())?;
                return Ok((0..range.len()).fold(0, |hash, row| add(hash, match texts.get(row).flatten() {
                    Some(text) => hash_bytes(text, seed) as i32,
                    None => 0,
                })));
            }
            _ => (),
        }
    }
    range.try_fold(0, |hash, row| Ok(add(hash, hash_cell(field, array, row, seed)?)))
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
        let runs = arrow_array::RunArray::<Int32Type>::try_new(&ends, &UInt64Array::from(vec![Some(7), None, Some(9)])).unwrap();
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
        assert_eq!(hash_sequence(&field, &float, 1..4, seed, false, xxhash32).unwrap(), expected);
        let unsigned = UInt64Array::from(vec![Some(1), Some(u64::MAX), None]);
        let field = Field::new("item", DataType::UInt64, true);
        let expected = (0..3).fold(0i32, |acc, row| acc.wrapping_add(hash_cell(&field, &unsigned, row, seed).unwrap()));
        assert_eq!(hash_sequence(&field, &unsigned, 0..3, seed, true, xxhash32).unwrap(), expected);
    }
}
