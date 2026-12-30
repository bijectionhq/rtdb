use std::borrow::Cow;
use std::collections::BTreeMap;
use std::io::{self, BufRead, Read, Seek};
use std::mem::size_of;
use std::ops::ControlFlow;
use std::sync::Arc;

use arrow_array::UnionArray;
use arrow_array::builder::{
    ArrayBuilder, FixedSizeBinaryBuilder, Int8Builder, Int16Builder, Int32Builder, Int64Builder,
    StringBuilder, make_builder,
};
use arrow_schema::DataType;
use num_bigint::BigInt;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::to_field;
use rtdb_storage_encoding::calendar::{CivilDate, CivilDateTime, MILLIS_PER_DAY};
use rtdb_storage_encoding::decimal_text::decimal_parts_text;
use rtdb_value::error::{Anomaly, Result as RtdbResult};
use rtdb_storage_encoding::id::Keyword;
use rtdb_storage_encoding::list_value::{ListBuilder, ListValue, ListView};
use rtdb_storage_encoding::logical::{LogicalType, ScalarType, TimeUnit};
use rtdb_storage_encoding::numeric::cast_number;
use rtdb_storage_encoding::ordered::StructFields;
use rtdb_storage_encoding::period_relation::Period;
use rtdb_storage_encoding::sql_time::{parse_sql_timestamp_literal, parse_timestamp};
use rtdb_storage_encoding::temporal_text::{
    DurationLiteral, TextDialect, date as date_text, format_iso_duration, interval as interval_text, interval_parts,
    nanos, time_text, timestamp_with_dialect as timestamp_text,
};
use rtdb_value::timestamp::Timestamp;
use rtdb_storage_encoding::uri::UriParts;
use rtdb_storage_encoding::value::Value;
use rtdb_storage_encoding::zone::ZoneId;

use super::interval::{matches_interval, period_duration};
use super::refusal::TransitRefusal;
use super::wire::{self, MAX_DEPTH, TransitReadBuilder, TransitValue as T};

/// A decoded native value paired with its retained memory reservation.
#[derive(Debug)]
pub struct DecodedTransit {
    value: Value,
    reservation: Arc<MemoryReservation>,
}

impl DecodedTransit {
    pub fn value(&self) -> &Value { &self.value }

    pub fn into_parts(self) -> (Value, Arc<MemoryReservation>) {
        (self.value, self.reservation)
    }
}

/// Passive client wire codec translating between XTDB Transit (JSON / MessagePack) and native RTDB [`Value`]s.
///
/// JVM-only Transit kinds have no RTDB representation and are refused with [`TransitRefusal`] at decode.
pub struct TransitCodec;

impl TransitCodec {
    /// Decodes a single Transit JSON payload into a native [`Value`] under a [`MemoryBudget`].
    pub fn decode_json_in(bytes: &[u8], memory: &Arc<MemoryBudget>) -> RtdbResult<DecodedTransit> {
        let (input, charge) = wire::decode_json_with_in(bytes, memory, &mut NativeInput)?;
        native(input, charge, memory, Shape::Value)
    }

    /// Decodes a single Transit MessagePack payload into a native [`Value`].
    #[cfg(test)]
    pub fn decode_msgpack(bytes: &[u8]) -> Result<Value, TransitRefusal> {
        let wire = wire::decode_msgpack(bytes).map_err(TransitRefusal::from)?;
        wire_to_native(wire)
    }

    /// Encodes a native [`Value`] as Transit JSON, omitting null/undefined struct fields.
    pub fn encode_json(value: &Value) -> Result<Vec<u8>, TransitRefusal> {
        let wire = Self::value_to_wire(&without_absent_fields(value))?;
        wire::encode_json(&wire).map_err(TransitRefusal::from)
    }

    /// Encodes a native [`Value`] as Transit MessagePack, omitting null/undefined struct fields.
    pub fn encode_msgpack(value: &Value) -> Result<Vec<u8>, TransitRefusal> {
        let wire = Self::value_to_wire(&without_absent_fields(value))?;
        wire::encode_msgpack(&wire).map_err(TransitRefusal::from)
    }

    /// Encodes a native [`Value`] as Transit JSON with narrow integer/float tags (`i8`, `i16`, `i32`, `f32`)
    /// and optional `rtdb/struct` tagging for embedded client rows.
    pub fn encode_typed_json(value: &Value, typed_structs: bool) -> Result<Vec<u8>, TransitRefusal> {
        let wire = typed_output(value, typed_structs, 0)?;
        wire::encode_json(&wire).map_err(TransitRefusal::from)
    }

    /// Streams consecutive Transit JSON values from a seekable reader, invoking `visit` on each decoded value with its charge.
    /// Wire validation continues across the remainder of the sequence even after `visit` breaks.
    pub fn visit_json_sequence(
        reader: impl BufRead + Seek,
        io_error: fn(io::Error) -> Anomaly,
        memory: &Arc<MemoryBudget>,
        mut visit: impl FnMut(DecodedTransit) -> RtdbResult<ControlFlow<()>>,
    ) -> RtdbResult<ControlFlow<()>> {
        let mut conversion = Ok(ControlFlow::Continue(()));
        let convert = |input: Input, charge| {
            if matches!(conversion, Ok(ControlFlow::Continue(()))) {
                conversion = native(input, charge, memory, Shape::Value).and_then(&mut visit);
            }
        };
        wire::visit_json_sequence_with(reader, io_error, memory, &mut NativeInput, convert)?;
        conversion
    }

    /// Streams consecutive Transit MessagePack values from a reader of known byte length, each with its charge.
    /// Wire validation continues across the remainder of the sequence even after `visit` breaks.
    pub fn visit_msgpack_sequence(
        reader: impl Read,
        length: usize,
        io_error: fn(io::Error) -> Anomaly,
        memory: &Arc<MemoryBudget>,
        mut visit: impl FnMut(DecodedTransit) -> RtdbResult<ControlFlow<()>>,
    ) -> RtdbResult<ControlFlow<()>> {
        let mut conversion = Ok(ControlFlow::Continue(()));
        let convert = |input: Input, charge| {
            if matches!(conversion, Ok(ControlFlow::Continue(()))) {
                conversion = native(input, charge, memory, Shape::Value).and_then(&mut visit);
            }
        };
        wire::visit_msgpack_sequence_with(reader, length, io_error, memory, &mut NativeInput, convert)?;
        conversion
    }

    /// Decodes one Transit MessagePack value under a [`MemoryBudget`].
    pub fn decode_msgpack_in(bytes: &[u8], memory: &Arc<MemoryBudget>) -> RtdbResult<DecodedTransit> {
        decode_msgpack_shaped(bytes, memory, Shape::Value)
    }

    /// Decodes a Transit MessagePack transaction payload under a [`MemoryBudget`], packing entity ID lists.
    pub fn decode_transaction_msgpack_in(bytes: &[u8], memory: &Arc<MemoryBudget>) -> RtdbResult<DecodedTransit> {
        decode_msgpack_shaped(bytes, memory, Shape::Transaction)
    }

    /// Converts a native [`Value`] into a wire [`TransitValue`].
    pub fn value_to_wire(value: &Value) -> Result<T, TransitRefusal> {
        if value.has_calendar_object() {
            return Err(TransitRefusal::Malformed("Transit output requires admitted calendar values".into()));
        }
        cell(value, 0)
    }
}

fn size_error() -> Anomaly {
    Anomaly::from_code(super::errors::ALLOCATION_OVERFLOW, "Transit allocation exceeds addressable memory")
}

fn decode_msgpack_shaped(bytes: &[u8], memory: &Arc<MemoryBudget>, shape: Shape) -> RtdbResult<DecodedTransit> {
    let (input, charge) = wire::decode_msgpack_with_in(bytes, memory, &mut NativeInput)?;
    native(input, charge, memory, shape)
}

/// The native value of `input`, which `wire_reservation` pays for. What is held in the end is charged for the value alone.
fn native(
    input: Input, wire_reservation: Arc<MemoryReservation>, memory: &Arc<MemoryBudget>, shape: Shape,
) -> RtdbResult<DecodedTransit> {
    let bound = input.conversion_bound()?.checked_add(8192).ok_or_else(size_error)?;
    let mut reservation = memory.reserve(bound)?;
    let value = input.convert(shape).map_err(TransitRefusal::into_anomaly)?;
    drop(wire_reservation);
    let retained = value.retained_bytes()?;
    Arc::get_mut(&mut reservation)
        .ok_or_else(|| wire::invalid("A Transit conversion shares its reservation"))?
        .settle_to(retained)?;
    Ok(DecodedTransit { value, reservation })
}

fn cell(value: &Value, depth: usize) -> Result<T, TransitRefusal> {
    if depth > MAX_DEPTH {
        return Err(TransitRefusal::Malformed("Transit cell exceeds the nesting limit".into()));
    }
    let next = |value| cell(value, depth + 1);
    Ok(match value {
        Value::Undefined | Value::Null => T::Null,
        Value::Bool(value) => T::Bool(*value),
        Value::I8(value) => T::Integer(i64::from(*value)),
        Value::I16(value) => T::Integer(i64::from(*value)),
        Value::I32(value) => T::Integer(i64::from(*value)),
        Value::Oid(value) => tagged("xt/oid", T::Integer(i64::from(*value))),
        Value::RegClass(value) => tagged("xt/regclass", T::Integer(i64::from(*value))),
        Value::RegProc(value) => tagged("xt/regproc", T::Integer(i64::from(*value))),
        Value::I64(value) => T::Integer(*value),
        Value::U8(value) => T::Integer(i64::from(*value)),
        Value::U16(value) => T::Integer(i64::from(*value)),
        Value::U32(value) => T::Integer(i64::from(*value)),
        Value::U64(value) => {
            i64::try_from(*value).map_or_else(|_| tagged_text("n", value.to_string()), T::Integer)
        }
        Value::F16(value) => T::Float(f64::from(half::f16::from_bits(*value).to_f32())),
        Value::F32(value) => T::Float(f64::from(*value)),
        Value::F64(value) => T::Float(*value),
        Value::Utf8(value) => T::String(value.clone()),
        Value::Keyword(value) => T::Keyword(value.as_str().into()),
        Value::Binary(value) | Value::FixedSizeBinary(value) => T::Bytes(value.clone()),
        Value::Decimal(value) => tagged_text(
            "f",
            decimal_parts_text(&BigInt::from_signed_bytes_be(&value.unscaled), value.scale),
        ),
        Value::Uuid(value) => tagged_text("u", uuid::Uuid::from_bytes(*value).to_string()),
        Value::Uri(value) => tagged_text("r", value.clone()),
        Value::Date(value) => tagged_text("time/date", value.date().to_string()),
        Value::DateDay(value) => tagged_text("time/date", date_text(i64::from(*value))?),
        Value::DateMilli(value) => tagged_text("time/date", date_text(value.div_euclid(MILLIS_PER_DAY))?),
        Value::Time { value, unit, .. } => tagged_text("time/time", time_text(nanos(*value, *unit), false)?),
        Value::Timestamp { value, unit, timezone, .. } => tagged_text(
            if timezone.is_some() { "time/zoned-date-time" } else { "time/date-time" },
            timestamp_text(*value, *unit, timezone.as_deref(), TextDialect::Iso8601)?,
        ),
        Value::Duration { value, unit } => tagged_text("time/duration", format_iso_duration(nanos(*value, *unit))),
        value @ (Value::IntervalYearMonth(_)
        | Value::IntervalDayTime { .. }
        | Value::IntervalMonthDayMicro { .. }
        | Value::IntervalMonthDayNano { .. }) => {
            let (months, days, nanos) = interval_parts(value).ok_or_else(|| malformed("Transit cell is not an interval"))?;
            tagged_text("xtdb/interval", interval_text(months, days, nanos))
        }
        Value::List(values) | Value::FixedSizeList(values) => T::Array(
            values
                .iter()
                .map(|value| cell(value.as_ref(), depth + 1))
                .collect::<Result<_, _>>()?,
        ),
        Value::Set(values) => tagged("set", T::Array(values.iter().map(next).collect::<Result<_, _>>()?)),
        Value::Struct(values) => T::Map(
            values
                .iter()
                .map(|(key, value)| Ok((T::String(key.clone()), cell(value, depth + 1)?)))
                .collect::<Result<_, TransitRefusal>>()?,
        ),
        Value::Map { entries, .. } => T::Map(
            entries
                .iter()
                .map(|(key, value)| Ok((next(key)?, next(value)?)))
                .collect::<Result<_, TransitRefusal>>()?,
        ),
        Value::TimestampTzRange(period) => {
            let bound = |value, absent| -> Result<T, TransitRefusal> {
                if value == absent {
                    return Ok(T::Null);
                }
                Ok(tagged_text(
                    "time/zoned-date-time",
                    timestamp_text(value, TimeUnit::Microsecond, Some("UTC"), TextDialect::Iso8601)?,
                ))
            };
            tagged("xtdb/tstz-range", T::Array(vec![bound(period.lower(), i64::MIN)?, bound(period.upper(), i64::MAX)?]))
        }
    })
}

fn typed_output(value: &Value, typed_structs: bool, depth: usize) -> Result<T, TransitRefusal> {
    if depth > MAX_DEPTH {
        return Err(TransitRefusal::Malformed("Transit cell exceeds the nesting limit".into()));
    }
    Ok(match value {
        Value::I8(value) => tagged("i8", T::Integer(i64::from(*value))),
        Value::I16(value) => tagged("i16", T::Integer(i64::from(*value))),
        Value::I32(value) => tagged("i32", T::Integer(i64::from(*value))),
        Value::F32(value) => tagged("f32", T::Float(f64::from(*value))),
        Value::List(_) | Value::FixedSizeList(_) => T::Array(
            value
                .list_view()
                .ok_or_else(|| malformed("Transit cell is not a list"))?
                .iter()
                .map(|value| typed_output(value.as_ref(), typed_structs, depth + 1))
                .collect::<Result<_, _>>()?,
        ),
        Value::Set(values) => tagged(
            "set",
            T::Array(
                values
                    .iter()
                    .map(|value| typed_output(value, typed_structs, depth + 1))
                    .collect::<Result<_, _>>()?,
            ),
        ),
        Value::Struct(fields) => {
            let entries = fields
                .iter()
                .filter(|(_, value)| !is_absent(value))
                .map(|(key, value)| Ok((T::String(key.clone()), typed_output(value, typed_structs, depth + 1)?)))
                .collect::<Result<Vec<_>, TransitRefusal>>()?;
            let map = T::Map(entries);
            if typed_structs { tagged("rtdb/struct", map) } else { map }
        }
        Value::Map { entries, .. } => T::Map(
            entries
                .iter()
                .map(|(key, value)| {
                    Ok((
                        typed_output(key, typed_structs, depth + 1)?,
                        typed_output(value, typed_structs, depth + 1)?,
                    ))
                })
                .collect::<Result<_, TransitRefusal>>()?,
        ),
        value => TransitCodec::value_to_wire(&without_absent_fields(value))?,
    })
}

fn is_absent(value: &Value) -> bool {
    matches!(value, Value::Null | Value::Undefined)
}

fn without_absent_fields(value: &Value) -> Cow<'_, Value> {
    match value {
        Value::Struct(fields) => Cow::Owned(Value::Struct(
            fields
                .iter()
                .filter(|(_, value)| !is_absent(value))
                .map(|(key, value)| (key.clone(), without_absent_fields(value).into_owned()))
                .collect(),
        )),
        Value::List(_) | Value::Set(_) | Value::FixedSizeList(_) if contains_struct(value) => {
            let Some(values) = value.list_view() else { return Cow::Borrowed(value) };
            let values: Vec<Value> = values
                .iter()
                .map(|value| without_absent_fields(value.as_ref()).into_owned())
                .collect();
            Cow::Owned(match value {
                Value::List(_) => Value::list(values),
                Value::Set(_) => Value::Set(values),
                _ => Value::FixedSizeList(values.into()),
            })
        }
        Value::Map { entries, sorted } if entries.iter().any(|(_, value)| contains_struct(value)) => {
            Cow::Owned(Value::Map {
                entries: entries
                    .iter()
                    .map(|(key, value)| (key.clone(), without_absent_fields(value).into_owned()))
                    .collect(),
                sorted: *sorted,
            })
        }
        value => Cow::Borrowed(value),
    }
}

fn contains_struct(value: &Value) -> bool {
    match value {
        Value::Struct(_) => true,
        Value::Set(values) => values.iter().any(contains_struct),
        Value::List(values) | Value::FixedSizeList(values) => {
            match values.view() {
                ListView::Values(values) => values.iter().any(contains_struct),
                ListView::TimeBins(_) => true,
                _ => false,
            }
        }
        Value::Map { entries, .. } => entries.iter().any(|(_, value)| contains_struct(value)),
        _ => false,
    }
}

fn tagged_text(tag: &str, text: String) -> T {
    tagged(tag, T::String(text))
}

fn tagged(tag: &str, representation: T) -> T {
    T::Tagged { tag: tag.into(), representation: Box::new(representation) }
}

fn malformed(message: impl Into<String>) -> TransitRefusal {
    TransitRefusal::Malformed(message.into())
}

fn wire_to_native(value: T) -> Result<Value, TransitRefusal> {
    Ok(match value {
        T::Null => Value::Null,
        T::Bool(value) => Value::Bool(value),
        T::Integer(value) => Value::I64(value),
        T::Float(value) => Value::F64(value),
        T::Float32(value) => Value::F64(f64::from(value)),
        T::String(value) => Value::Utf8(value),
        T::Keyword(value) => Value::Keyword(Keyword::from_name(value)),
        T::Bytes(value) => Value::Binary(value),
        T::Symbol(_) => return Err(TransitRefusal::ClojureForm),
        T::Array(values) => {
            let mut list = ListBuilder::with_capacity(values.len());
            for value in values {
                list.push(wire_to_native(value)?);
            }
            Value::List(list.finish())
        }
        T::Map(entries) => {
            let mut fields = BTreeMap::new();
            for (key, value) in entries {
                let key = match key {
                    T::String(key) => key,
                    T::Keyword(key) => normalize_keyword(&key),
                    _ => return Err(TransitRefusal::UnsupportedMapKey),
                };
                fields.insert(key, wire_to_native(value)?);
            }
            Value::Struct(StructFields::from(fields))
        }
        T::Tagged { tag, representation } => decode_tag(tag, *representation)?,
    })
}

fn decode_tag(tag: String, representation: T) -> Result<Value, TransitRefusal> {
    let string = || match &representation {
        T::String(text) => Ok(text.as_str()),
        _ => Err(malformed("Transit tag requires text")),
    };
    Ok(match tag.as_str() {
        "u" => match &representation {
            T::String(text) => Value::Uuid(parse_uuid(text)?),
            T::Array(parts) => {
                let [T::Integer(high), T::Integer(low)] = parts.as_slice() else {
                    return Err(malformed("Transit UUID requires two signed 64-bit words"));
                };
                Value::Uuid(uuid_words(*high, *low))
            }
            _ => return Err(malformed("Transit UUID requires text or two signed 64-bit words")),
        },
        "f" => super::super::text::read_typed(super::super::PgType::Numeric, string()?)?,
        "r" => {
            let text = string()?;
            UriParts::parse(text)?;
            Value::Uri(text.to_owned())
        }
        "m" => {
            let millis = match &representation {
                T::Integer(millis) => *millis,
                T::String(millis) => millis.parse::<i64>().map_err(|error| malformed(error.to_string()))?,
                _ => return Err(malformed("Transit date requires epoch milliseconds")),
            };
            let micros = millis.checked_mul(1000).ok_or_else(|| malformed("Transit date overflow"))?;
            Value::instant(micros, TimeUnit::Microsecond, "UTC")
        }
        "time/instant" => {
            let (value, unit, _) = parse_zoned_timestamp(string()?)?;
            Value::instant(value, unit, "UTC")
        }
        "time/zoned-date-time" | "time/offset-date-time" => {
            let (value, unit, zone) = parse_zoned_timestamp(string()?)?;
            Value::instant(value, unit, zone)
        }
        "time/date-time" => match parse_sql_timestamp_literal(string()?)? {
            (value, unit, None) => Value::timestamp(value, unit, None)?,
            _ => return Err(malformed("Local timestamp takes no offset or region")),
        },
        "time/date" => super::super::text::read_typed(super::super::PgType::Date, string()?)?,
        "time/time" => super::super::text::read_typed(super::super::PgType::Time, string()?)?,
        "time/duration" => {
            let (value, unit) = DurationLiteral::parse(string()?).map_err(malformed)?.ticks()?;
            Value::Duration { value, unit }
        }
        "xtdb/interval" => {
            let text = string()?;
            if matches_interval(text) {
                super::super::text::read_typed(super::super::PgType::Interval, text)?
            } else {
                Value::Null
            }
        }
        "xt/oid" | "xt/regclass" | "xt/regproc" => {
            let T::Integer(oid) = representation else {
                return Err(malformed("PostgreSQL reference requires an integer OID"));
            };
            let oid = i32::try_from(oid).map_err(|_| malformed("PostgreSQL OID out of range"))?;
            match tag.as_str() {
                "xt/oid" => Value::Oid(oid),
                "xt/regclass" => Value::RegClass(oid),
                _ => Value::RegProc(oid),
            }
        }
        "i8" | "i16" | "i32" | "i64" | "f32" | "f64" => {
            cast_transit_number(&tag, wire_to_native(representation)?)?
        }
        "set" => {
            let T::Array(values) = representation else {
                return Err(malformed("Transit set requires an array"));
            };
            let decoded = values.into_iter().map(wire_to_native).collect::<Result<Vec<_>, _>>()?;
            Value::set(decoded)
        }
        "list" => {
            let T::Array(values) = representation else {
                return Err(malformed("Transit list requires an array"));
            };
            Value::list(values.into_iter().map(wire_to_native).collect::<Result<Vec<_>, _>>()?)
        }
        "xtdb/byte-array" => match representation {
            T::Bytes(bytes) => Value::Binary(bytes),
            T::String(text) => {
                let hex = text
                    .strip_prefix("0x")
                    .or_else(|| text.strip_prefix("0X"))
                    .or_else(|| text.strip_prefix("\\x"))
                    .ok_or_else(|| malformed("Transit byte-array requires a hexadecimal prefix"))?;
                super::super::read_text(17, &format!("\\x{hex}"))?
            }
            _ => return Err(malformed("Transit byte-array requires hex text or bytes")),
        },
        "xtdb/tstz-range" => {
            let T::Array(bounds) = representation else {
                return Err(malformed("Transit timestamp range requires an array"));
            };
            let Ok([lower, upper]) = <[T; 2]>::try_from(bounds) else {
                return Err(malformed("Transit timestamp range requires two bounds"));
            };
            let bound = |value: T| -> Result<_, TransitRefusal> {
                Ok(match value {
                    T::Null => None,
                    value => Some(transit_timestamp_micros(&wire_to_native(value)?)?.0),
                })
            };
            Period::new(bound(lower)?, bound(upper)?).map(Value::TimestampTzRange)
                .ok_or_else(|| malformed("Transit timestamp range must start before it ends"))?
        }
        "xtdb/period-duration" => {
            let T::Array(parts) = representation else {
                return Err(malformed("Transit period-duration requires an array"));
            };
            let [T::String(period), T::String(duration), ..] = parts.as_slice() else {
                return Err(malformed("Transit period-duration requires period and duration strings"));
            };
            period_duration(period, duration)?
        }
        "xt/clj-form" | "xtdb/clj-form" => return Err(TransitRefusal::ClojureForm),
        "xt/error" | "xtdb/illegal-arg" | "xtdb/runtime-err" | "xtdb/exception-info" => {
            return Err(TransitRefusal::Throwable);
        }
        "link" => return Err(TransitRefusal::Link),
        "xtdb/tx-key" => return Err(TransitRefusal::TxKey),
        "xt/path" => return Err(TransitRefusal::Path),
        "xtdb/key-fn" => return Err(TransitRefusal::KeyFn),
        _ => return Err(TransitRefusal::UnknownTag(tag)),
    })
}

/// The exact ticks of an instant, in microseconds, or in nanoseconds where the text names a part of a microsecond.
fn parse_zoned_timestamp(text: &str) -> Result<(i64, TimeUnit, String), TransitRefusal> {
    let (value, unit, zone) = parse_sql_timestamp_literal(text)?;
    let zone = zone.ok_or_else(|| malformed("Zoned timestamp requires an offset or region"))?;
    Ok((value, unit, ZoneId::parse(&zone)?.to_string()))
}

fn parse_uuid(text: &str) -> Result<[u8; 16], TransitRefusal> {
    Ok(*uuid::Uuid::parse_str(text).map_err(|error| malformed(error.to_string()))?.as_bytes())
}

fn uuid_words(high: i64, low: i64) -> [u8; 16] {
    ((u128::from(high as u64) << 64) | u128::from(low as u64)).to_be_bytes()
}

fn cast_transit_number(tag: &str, value: Value) -> Result<Value, TransitRefusal> {
    let scalar = match tag {
        "i8" => ScalarType::I8,
        "i16" => ScalarType::I16,
        "i32" => ScalarType::I32,
        "i64" => ScalarType::I64,
        "f32" => ScalarType::F32,
        _ => ScalarType::F64,
    };
    Ok(match &value {
        Value::Null | Value::Undefined => Value::Null,
        Value::Oid(oid) | Value::RegClass(oid) | Value::RegProc(oid) if scalar == ScalarType::I32 => {
            Value::I32(*oid)
        }
        _ if value.logical_type() == LogicalType::Scalar(scalar.clone()) => value,
        _ => cast_number(&value, &scalar)?,
    })
}

fn transit_timestamp_micros(value: &Value) -> Result<Timestamp, TransitRefusal> {
    if let Some(days) = value.date_days() {
        let local = CivilDateTime::midnight(CivilDate::from_epoch_day(days)?);
        return Ok(ZoneId::parse("UTC")?.resolve_local(local, None)?.as_micros()?);
    }
    match value {
        Value::Timestamp { value, unit, .. } => Ok(unit.timestamp_micros(*value)?),
        Value::Utf8(text) => Ok(parse_timestamp(text, "UTC")?),
        _ => Err(malformed("Timestamp range bound must be a date, timestamp, or ISO timestamp string")),
    }
}

fn normalize_keyword(name: &str) -> String {
    let name = name.strip_prefix("xt/").map_or_else(|| name.to_owned(), |name| format!("_{name}"));
    name.replace('-', "_").replace(['.', '/', '$'], "$").to_lowercase()
}

#[derive(Clone)]
enum Input {
    Null,
    Bool(bool),
    Integer(i64),
    Float(f64),
    TaggedF32(f64),
    String(String),
    Keyword(String),
    Symbol(String),
    Bytes(Vec<u8>),
    Array(Vec<Input>),
    Map(Vec<(Input, Input)>),
    Tagged(String, Box<Input>),
    Floats(Vec<f64>),
    TaggedFloats(Vec<f64>),
}

struct NativeInput;

struct InputArray {
    items: Vec<Input>,
    limit: usize,
}

impl InputArray {
    fn push(&mut self, item: Input) {
        if self.items.len() == self.items.capacity() {
            let next = (self.items.len() * 2).clamp(1, self.limit);
            self.items.reserve_exact(next - self.items.len());
        }
        self.items.push(item);
    }
}

impl TransitReadBuilder for NativeInput {
    type Value = Input;
    type Array = InputArray;
    type Map = Vec<(Input, Input)>;

    fn null(&mut self) -> RtdbResult<Input> { Ok(Input::Null) }
    fn boolean(&mut self, value: bool) -> RtdbResult<Input> { Ok(Input::Bool(value)) }
    fn integer(&mut self, value: i64) -> RtdbResult<Input> { Ok(Input::Integer(value)) }
    fn float(&mut self, value: f64) -> RtdbResult<Input> { Ok(Input::Float(value)) }
    fn string(&mut self, value: String) -> RtdbResult<Input> { Ok(Input::String(value)) }
    fn keyword(&mut self, value: String) -> RtdbResult<Input> { Ok(Input::Keyword(value)) }
    fn symbol(&mut self, value: String) -> RtdbResult<Input> { Ok(Input::Symbol(value)) }
    fn bytes(&mut self, value: Vec<u8>) -> RtdbResult<Input> { Ok(Input::Bytes(value)) }

    fn start_array(&mut self, _: Option<&str>, size: usize) -> RtdbResult<Self::Array> {
        Ok(InputArray { items: Vec::new(), limit: size })
    }

    fn array_item(&mut self, array: &mut Self::Array, value: Input) -> RtdbResult<()> {
        match value {
            Input::TaggedF32(value) => match array.items.last_mut() {
                Some(Input::TaggedFloats(values)) => values.push(value),
                Some(item) => match *item {
                    Input::TaggedF32(first) => *item = Input::TaggedFloats(vec![first, value]),
                    _ => array.push(Input::TaggedF32(value)),
                },
                None => array.push(Input::TaggedF32(value)),
            },
            value => array.push(value),
        }
        Ok(())
    }

    fn array_floats(&mut self, array: &mut Self::Array, values: Vec<f64>) -> RtdbResult<()> {
        array.push(Input::Floats(values));
        Ok(())
    }

    fn finish_array(&mut self, array: Self::Array) -> RtdbResult<Input> { Ok(Input::Array(array.items)) }
    fn start_map(&mut self, size: usize) -> RtdbResult<Self::Map> { Ok(Vec::with_capacity(size)) }
    fn map_entry(&mut self, map: &mut Self::Map, key: Input, value: Input) -> RtdbResult<()> {
        map.push((key, value));
        Ok(())
    }
    fn finish_map(&mut self, map: Self::Map) -> RtdbResult<Input> { Ok(Input::Map(map)) }

    fn tagged_float(&mut self, tag: String, value: f64) -> RtdbResult<Input> {
        if tag == "f32" { Ok(Input::TaggedF32(value)) } else { self.tagged(tag, Input::Float(value)) }
    }

    fn tagged(&mut self, tag: String, representation: Input) -> RtdbResult<Input> {
        match (tag.as_str(), representation) {
            ("'", value) => Ok(value),
            ("cmap", Input::Array(items)) => {
                let count = len(&items);
                if count % 2 != 0 {
                    return Err(wire::invalid("Composite map has an unmatched key"));
                }
                let mut items = elements(items);
                let mut entries = Vec::with_capacity(count / 2);
                while let Some(key) = items.next() {
                    let value = items.next().ok_or_else(|| wire::invalid("Composite map has an unmatched key"))?;
                    entries.push((key, value));
                }
                Ok(Input::Map(entries))
            }
            ("cmap", _) => Err(wire::invalid("Composite map representation is not an array")),
            (_, Input::String(value)) => Ok(match wire::resolve_tag(tag, T::String(value))? {
                T::Null => Input::Null,
                T::Bool(value) => Input::Bool(value),
                T::Integer(value) => Input::Integer(value),
                T::Float(value) => Input::Float(value),
                T::Tagged { tag, representation } => {
                    let T::String(value) = *representation else {
                        return Err(wire::invalid("A Transit string tag changed its representation"));
                    };
                    Input::Tagged(tag, Box::new(Input::String(value)))
                }
                _ => return Err(wire::invalid("A Transit string tag has no scalar")),
            }),
            ("f32", Input::Float(value)) => Ok(Input::TaggedF32(value)),
            (_, representation) => Ok(Input::Tagged(tag, Box::new(representation))),
        }
    }
}

fn elements(items: Vec<Input>) -> impl Iterator<Item = Input> {
    items.into_iter().flat_map(|item| {
        let (single, floats, tagged) = match item {
            Input::Floats(values) => (None, values, false),
            Input::TaggedFloats(values) => (None, values, true),
            value => (Some(value), Vec::new(), false),
        };
        single.into_iter().chain(floats.into_iter().map(move |value| {
            if tagged { Input::TaggedF32(value) } else { Input::Float(value) }
        }))
    })
}

fn len(items: &[Input]) -> usize {
    items
        .iter()
        .map(|item| match item {
            Input::Floats(values) | Input::TaggedFloats(values) => values.len(),
            _ => 1,
        })
        .sum()
}

#[derive(Clone, Copy)]
enum Shape {
    Value,
    Transaction,
    Operations,
    Operation,
    DeleteIds,
}

fn list(items: Vec<Input>, shape: Shape) -> Result<Value, TransitRefusal> {
    if matches!(shape, Shape::DeleteIds)
        && let Some(ids) = pack_delete_ids(&items)
    {
        return Ok(Value::List(ids));
    }
    let element = if matches!(shape, Shape::Operations) { Shape::Operation } else { Shape::Value };
    let mut list = ListBuilder::with_capacity(len(&items));
    for item in items {
        match item {
            Input::Float(value) => list.push_f64(value),
            Input::Floats(values) => values.into_iter().for_each(|value| list.push_f64(value)),
            Input::TaggedF32(value) => list.push_f32(value as f32),
            Input::TaggedFloats(values) => values.into_iter().for_each(|value| list.push_f32(value as f32)),
            value => list.push(value.convert(element)?),
        }
    }
    Ok(Value::List(list.finish()))
}

impl Input {
    fn into_value(self) -> Result<Value, TransitRefusal> {
        self.convert(Shape::Value)
    }

    fn convert(self, shape: Shape) -> Result<Value, TransitRefusal> {
        Ok(match self {
            Self::Array(items) => return list(items, shape),
            Self::Map(entries) => {
                let deletes = matches!(shape, Shape::Operation)
                    && entries
                        .iter()
                        .rev()
                        .find(|(key, _)| match key {
                            Self::String(key) => key == "op",
                            Self::Keyword(key) => normalize_keyword(key) == "op",
                            _ => false,
                        })
                        .is_some_and(|(_, value)| {
                            matches!(value, Self::String(kind) if matches!(kind.as_str(), "delete-docs" | "erase-docs"))
                        });
                let mut fields = BTreeMap::new();
                for (key, value) in entries {
                    let key = match key {
                        Self::String(key) => key,
                        Self::Keyword(key) => normalize_keyword(&key),
                        _ => return Err(TransitRefusal::UnsupportedMapKey),
                    };
                    let field_shape = match (shape, key.as_str()) {
                        (Shape::Transaction, "operations") => Shape::Operations,
                        (Shape::Operation, "ids") if deletes => Shape::DeleteIds,
                        _ => Shape::Value,
                    };
                    fields.insert(key, value.convert(field_shape)?);
                }
                Value::Struct(StructFields::from(fields))
            }
            Self::Tagged(tag, representation) => match tag.as_str() {
                "list" => {
                    let Self::Array(items) = *representation else {
                        return Err(malformed("Transit list requires an array"));
                    };
                    return list(items, shape);
                }
                "set" => {
                    let Self::Array(items) = *representation else {
                        return Err(malformed("Transit set requires an array"));
                    };
                    let values = elements(items).map(Self::into_value).collect::<Result<Vec<_>, _>>()?;
                    Value::set(values)
                }
                "i8" | "i16" | "i32" | "i64" | "f32" | "f64" => {
                    cast_transit_number(&tag, representation.into_value()?)?
                }
                _ => return decode_tag(tag, representation.into_wire()),
            },
            Self::TaggedF32(value) => Value::F32(value as f32),
            scalar => return wire_to_native(scalar.into_wire()),
        })
    }

    fn into_wire(self) -> T {
        match self {
            Self::Null => T::Null,
            Self::Bool(value) => T::Bool(value),
            Self::Integer(value) => T::Integer(value),
            Self::Float(value) => T::Float(value),
            Self::TaggedF32(value) => T::Tagged { tag: "f32".into(), representation: Box::new(T::Float(value)) },
            Self::String(value) => T::String(value),
            Self::Keyword(value) => T::Keyword(value),
            Self::Symbol(value) => T::Symbol(value),
            Self::Bytes(value) => T::Bytes(value),
            Self::Array(items) => T::Array(elements(items).map(Self::into_wire).collect()),
            Self::Map(entries) => T::Map(entries.into_iter().map(|(key, value)| (key.into_wire(), value.into_wire())).collect()),
            Self::Tagged(tag, representation) => T::Tagged { tag, representation: Box::new(representation.into_wire()) },
            // A run stands for its floats, one by one.
            run @ (Self::Floats(_) | Self::TaggedFloats(_)) => T::Array(elements(vec![run]).map(Self::into_wire).collect()),
        }
    }

    fn conversion_bound(&self) -> RtdbResult<usize> {
        const INLINE: usize = size_of::<Value>() * 8 + 256;
        const MAP_ENTRY: usize = size_of::<(String, Value)>() * 16 + 256;
        const TAGGED_F32: usize = INLINE * 2 + 3 * 8;
        let add = |left: usize, right: usize| left.checked_add(right).ok_or_else(size_error);
        let text = |length: usize| length.checked_mul(8).ok_or_else(size_error);
        match self {
            Self::String(value) | Self::Keyword(value) | Self::Symbol(value) => add(INLINE, text(value.len())?),
            Self::Bytes(value) => add(INLINE, text(value.len())?),
            Self::Array(items) => items.iter().try_fold(INLINE, |bytes, item| add(bytes, item.conversion_bound()?)),
            Self::Map(entries) => entries.iter().try_fold(INLINE, |bytes, (key, value)| {
                add(add(add(bytes, MAP_ENTRY)?, key.conversion_bound()?)?, value.conversion_bound()?)
            }),
            Self::Tagged(tag, representation) => {
                add(add(INLINE, text(tag.len())?)?, representation.conversion_bound()?)
            }
            Self::TaggedF32(_) => Ok(TAGGED_F32),
            Self::Floats(values) => values.len().checked_mul(INLINE).ok_or_else(size_error),
            Self::TaggedFloats(values) => values.len().checked_mul(TAGGED_F32).ok_or_else(size_error),
            _ => Ok(INLINE),
        }
    }
}

fn pack_delete_ids(items: &[Input]) -> Option<ListValue> {
    use ScalarType as S;

    let mut legs = Vec::new();
    let (mut utf8_bytes, mut keyword_bytes) = (0usize, 0usize);
    for item in items {
        let (ty, bytes) = id_type(item)?;
        if let S::Utf8 | S::Keyword = ty {
            let total = if ty == S::Keyword { &mut keyword_bytes } else { &mut utf8_bytes };
            *total = total.checked_add(bytes)?;
            i32::try_from(*total).ok()?;
        }
        if !legs.contains(&ty) {
            legs.push(ty);
        }
    }
    if !legs.iter().any(|ty| matches!(ty, S::Utf8 | S::Keyword | S::Uuid)) {
        return None;
    }
    i32::try_from(items.len()).ok()?;

    let ty = LogicalType::from_legs(legs.iter().cloned().map(LogicalType::Scalar));
    let field = Arc::new(to_field("value", &ty).ok()?);
    let array = if let DataType::Union(fields, _) = field.data_type() {
        let mut children = fields.iter().map(|(_, field)| make_builder(field.data_type(), 0)).collect::<Vec<_>>();
        let mut tags = Vec::with_capacity(items.len());
        let mut offsets = Vec::with_capacity(items.len());
        for item in items {
            let (ty, _) = id_type(item)?;
            let leg = legs.iter().position(|candidate| *candidate == ty)?;
            let child = children.get_mut(leg)?;
            offsets.push(i32::try_from(child.len()).ok()?);
            tags.push(i8::try_from(leg).ok()?);
            append_id(child.as_mut(), item)?;
        }
        let children = children.iter_mut().map(|child| child.finish()).collect();
        Arc::new(UnionArray::try_new(fields.clone(), tags.into(), Some(offsets.into()), children).ok()?)
    } else {
        let mut builder = make_builder(field.data_type(), items.len());
        for item in items {
            append_id(builder.as_mut(), item)?;
        }
        builder.finish()
    };
    ListValue::from_entity_id_arrow(field, array)
}

fn id_type(input: &Input) -> Option<(ScalarType, usize)> {
    use ScalarType as S;
    Some(match input {
        Input::String(text) => (S::Utf8, text.len()),
        Input::Keyword(name) => (S::Keyword, name.len()),
        Input::Integer(_) => (S::I64, 0),
        Input::Tagged(tag, _) => (
            match tag.as_str() {
                "u" => S::Uuid,
                "i8" => S::I8,
                "i16" => S::I16,
                "i32" => S::I32,
                "i64" => S::I64,
                _ => return None,
            },
            0,
        ),
        _ => return None,
    })
}

fn append_id(builder: &mut dyn ArrayBuilder, input: &Input) -> Option<()> {
    macro_rules! push {
        ($builder:ty, $value:expr) => {
            builder.as_any_mut().downcast_mut::<$builder>()?.append_value($value)
        };
    }
    match input {
        Input::String(text) | Input::Keyword(text) => push!(StringBuilder, text),
        Input::Integer(value) => push!(Int64Builder, *value),
        Input::Tagged(tag, representation) if tag == "u" => {
            let bytes = match representation.as_ref() {
                Input::String(text) => parse_uuid(text).ok()?,
                Input::Array(words) => {
                    let [Input::Integer(high), Input::Integer(low)] = words.as_slice() else { return None; };
                    uuid_words(*high, *low)
                }
                _ => return None,
            };
            builder.as_any_mut().downcast_mut::<FixedSizeBinaryBuilder>()?.append_value(bytes).ok()?;
        }
        Input::Tagged(tag, representation) => {
            match cast_transit_number(tag, representation.as_ref().clone().into_value().ok()?).ok()? {
                Value::I8(value) => push!(Int8Builder, value),
                Value::I16(value) => push!(Int16Builder, value),
                Value::I32(value) => push!(Int32Builder, value),
                Value::I64(value) => push!(Int64Builder, value),
                _ => return None,
            }
        }
        _ => return None,
    }
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decoded(json: &[u8]) -> RtdbResult<Value> {
        TransitCodec::decode_json_in(json, &MemoryBudget::new(1 << 24)).map(|decoded| decoded.into_parts().0)
    }

    /// One keyword of half the bytes, and then the short code for it as often as it fits.
    fn repeated_keyword(length: usize) -> Vec<u8> {
        let mut json = format!("[\"~:{}\"", "a".repeat(length / 2)).into_bytes();
        while json.len() + 6 <= length { json.extend_from_slice(b",\"^0\""); }
        json.push(b']');
        json
    }

    #[test]
    fn each_use_of_a_cached_name_is_charged_before_it_is_copied() {
        let memory = MemoryBudget::new(1 << 24);
        let small = TransitCodec::decode_json_in(&repeated_keyword(256), &memory).unwrap();
        assert_eq!(small.value().list_view().unwrap().len(), 25);
        drop(small);
        let refused = TransitCodec::decode_json_in(&repeated_keyword(1 << 15), &memory).unwrap_err();
        assert_eq!(refused.kind, memory.reserve(1 << 25).unwrap_err().kind);
        assert_eq!(memory.used_bytes(), 0);
        assert!(memory.peak_bytes() <= 1 << 24);
    }

    #[test]
    fn nested_counts_that_the_input_does_not_keep_claim_no_room() {
        // Each map says that it has as many entries as the bytes behind it could hold, and its first key is the next map.
        let mut bytes = Vec::new();
        for _ in 0..120 { bytes.extend_from_slice(&[0xdf, 0, 0, 0x40, 0]); }
        bytes.resize(bytes.len() + (1 << 16), 0xc1);
        let memory = MemoryBudget::new(1 << 20);
        let refused = TransitCodec::decode_msgpack_in(&bytes, &memory).unwrap_err();
        assert!(refused.message.unwrap().contains("0xc1"));
        assert!(memory.peak_bytes() < 1 << 16, "{}", memory.peak_bytes());
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn round_trips_native_values_across_json_and_msgpack() {
        let mut fields = StructFields::new();
        fields.insert("a".into(), Value::I64(42));
        fields.insert("b".into(), Value::Bool(true));
        fields.insert("bytes".into(), Value::Binary(vec![0xde, 0xad, 0xbe, 0xef]));
        fields.insert("kw".into(), Value::Keyword(Keyword::from_name("app/status")));
        fields.insert("list".into(), Value::list(vec![Value::Utf8("hello".into()), Value::F64(1.5)]));
        fields.insert("set".into(), Value::Set(vec![Value::I64(1), Value::I64(2)]));
        fields.insert("uri".into(), Value::Uri("https://example.com/path".into()));
        fields.insert("uuid".into(), Value::Uuid([1; 16]));
        let doc = Value::Struct(fields);

        let json = TransitCodec::encode_json(&doc).unwrap();
        assert_eq!(decoded(&json).unwrap(), doc);

        let msgpack = TransitCodec::encode_msgpack(&doc).unwrap();
        assert_eq!(TransitCodec::decode_msgpack(&msgpack).unwrap(), doc);
    }

    /// (Unrun.)
    #[test]
    fn a_time_keeps_each_nanosecond_that_it_names() {
        for (tag, text, value) in [
            ("instant", "1970-01-01T00:00:01.000000001Z", Value::instant(1_000_000_001, TimeUnit::Nanosecond, "UTC")),
            ("instant", "1970-01-01T00:00:01.000001Z", Value::instant(1_000_001, TimeUnit::Microsecond, "UTC")),
            ("zoned-date-time", "1970-01-01T01:00:00.0000019+01:00", Value::instant(1_900, TimeUnit::Nanosecond, "+01:00")),
            ("date-time", "1970-01-01T00:00:00.0000019", Value::timestamp(1_900, TimeUnit::Nanosecond, None).unwrap()),
            ("duration", "PT-0.0000015S", Value::Duration { value: -1_500, unit: TimeUnit::Nanosecond }),
            ("duration", "P1D", Value::Duration { value: 86_400_000_000, unit: TimeUnit::Microsecond }),
        ] {
            assert_eq!(decoded(format!("[\"~#time/{tag}\",\"{text}\"]").as_bytes()).unwrap(), value, "{text}");
        }
        assert!(decoded(br#"["~#time/instant","2300-01-01T00:00:00.000000001Z"]"#).is_err());
        assert!(decoded(br#"["~#time/date-time","1970-01-01T00:00:00Z"]"#).is_err());
    }

    #[test]
    fn a_set_keeps_the_first_of_equal_members_in_their_order() {
        let json = br#"["~#set",[3,1,"a",3,1,2.5,"a",2.5]]"#;
        assert_eq!(decoded(json).unwrap(), Value::Set(vec![Value::I64(3), Value::I64(1), Value::Utf8("a".into()), Value::F64(2.5)]));
    }

    #[test]
    fn decodes_xtdb_byte_array_into_native_bytes() {
        let json = br#"["~#xtdb/byte-array","0xdeadbeef"]"#;
        assert_eq!(decoded(json).unwrap(), Value::Binary(vec![0xde, 0xad, 0xbe, 0xef]));

        let msgpack = wire::encode_msgpack(&T::Tagged {
            tag: "xtdb/byte-array".into(),
            representation: Box::new(T::String("0x0102".into())),
        })
        .unwrap();
        assert_eq!(TransitCodec::decode_msgpack(&msgpack).unwrap(), Value::Binary(vec![1, 2]));
    }

    #[test]
    fn sorts_decoded_map_keys_in_utf8_byte_order() {
        let json = br#"["^ ","z",1,"a",2,"m",3]"#;
        let Value::Struct(fields) = decoded(json).unwrap() else {
            panic!("expected struct");
        };
        let keys: Vec<&str> = fields.keys().map(String::as_str).collect();
        assert_eq!(keys, ["a", "m", "z"]);
    }

    #[test]
    fn refuses_jvm_only_and_unknown_transit_kinds() {
        let cases: &[(&[u8], TransitRefusal)] = &[
            (br#"["~#xtdb/clj-form",["~$+",1,2]]"#, TransitRefusal::ClojureForm),
            (br#"["~#xt/clj-form","(+ 1 2)"]"#, TransitRefusal::ClojureForm),
            (br#"["~#'","~$my/sym"]"#, TransitRefusal::ClojureForm),
            (br#"["~#xt/error",["~:incorrect","~:code","msg",null]]"#, TransitRefusal::Throwable),
            (br#"["~#xtdb/illegal-arg",["~:code","msg",null]]"#, TransitRefusal::Throwable),
            (br#"["~#xtdb/runtime-err",["~:code","msg",null]]"#, TransitRefusal::Throwable),
            (br#"["~#xtdb/exception-info",["msg",null]]"#, TransitRefusal::Throwable),
            (br#"["~#link",{"href":"https://example.com"}]"#, TransitRefusal::Link),
            (br#"["~#xtdb/tx-key",{"tx-id":1}]"#, TransitRefusal::TxKey),
            (br#"["~#xt/path","/tmp/file"]"#, TransitRefusal::Path),
            (br#"["~#xtdb/key-fn","~:camel-case"]"#, TransitRefusal::KeyFn),
            (br#"["~#custom/tag",123]"#, TransitRefusal::UnknownTag("custom/tag".into())),
        ];
        for (input, expected) in cases {
            assert_eq!(decoded(input).unwrap_err(), expected.clone().into_anomaly());
        }
    }

    #[test]
    fn decodes_sequences_and_resets_cache_between_values() {
        let input = br#"{"_id":1,"k":"~:cached/value"}{"_id":2,"k":"~:cached/value"}"#;
        let memory = MemoryBudget::new(1 << 20);
        let values = wire::decode_json_sequence(input, &memory).unwrap();
        assert_eq!(values.len(), 2);

        let broken = br#"["~:cache/first",1] ["^0"]"#;
        assert!(matches!(wire::decode_json_sequence(broken, &memory).map_err(TransitRefusal::from), Err(TransitRefusal::Malformed(_))));
    }
}
