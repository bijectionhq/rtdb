//! The tx outcome/retry family's protobuf schema (Pass B §3.3, I04-05): the messages `outcome.proto` of rtdb-tx-contract generates,
//! and the codecs of the shared values they carry: a transaction's canonical request (`request`) and the typed-table
//! vocabulary of an adapter submission (`typed`).
//!
//! A decoder refuses bytes that leave out a field its value needs, or that hold a value its type does not admit, with
//! [`INVALID_FAMILY_RECORD`](crate::errors::INVALID_FAMILY_RECORD): a family is schema-first, so nothing it reads is defaulted.
//!
//! What it reads was acknowledged. So each value that a type of this workspace can hold reads back unchanged: a decoder
//! builds it with the constructor its author used, never with a parser of text that a person writes.

use rtdb_storage_encoding::{coord::{Cut, DatabaseId, Version}, id::{Iid, PlacementClass}};
use {rtdb_storage_encoding::{
    calendar::{CalendarDate, CivilDate, DateUnit},
    decimal_text::DecimalValue,
    id::{EntityId, Keyword, TableRef},
    list_value::{ListValue, ListView},
    logical::TimeUnit,
    ordered::StructFields,
    period_relation::Period,
    value::Value,
}, rtdb_value::{
    error::{Anomaly, Result},
    time::Interval,
    timestamp::Timestamp,
}};

use rtdb_tx_contract::proto;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod family_step;
pub mod request;
pub mod kept_fields;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod nesting;
pub mod refusal;
pub mod typed;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod typed_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod column_types;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod stored_values;
mod words;
pub use words::{placement, table_ref};
use words::time_unit;

pub fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_FAMILY_RECORD, message)
}

/// `field`'s value, refusing its absence.
/// The list whose entries the record counted. One that got lost is refused: read as empty, it would leave versions, units or
/// readers out of an erase.
pub fn listed<T>(count: Option<u64>, list: Vec<T>, name: &'static str) -> Result<Vec<T>> {
    rtdb_storage_encoding::needed::whole(name, count, list).map_err(|refused| invalid(format!("A tx outcome record's {refused}")))
}

pub fn required<T>(field: Option<T>, name: &str) -> Result<T> {
    field.ok_or_else(|| left_out(name))
}

fn left_out(name: &str) -> Anomaly { invalid(format!("A tx outcome record leaves out {name}")) }

/// Both bounds of `of`, refusing the first that the record leaves out.
fn bounds(lower: Option<i64>, upper: Option<i64>, of: &str) -> Result<(i64, i64)> {
    use family_step::MissingBound;
    family_step::bounds(lower, upper).map_err(|missing| match missing {
        MissingBound::Lower => left_out(&format!("{of}'s lower bound")),
        MissingBound::Upper => left_out(&format!("{of}'s upper bound")),
    })
}

/// What a stored word says, refusing one that says nothing with `refusal`.
pub(crate) fn known<T>(said: Option<T>, refusal: &str) -> Result<T> {
    said.ok_or_else(|| invalid(refusal))
}

/// The set or map that `items` carry, refusing a member or a key carried twice. `held` counts what `C` holds.
pub(crate) fn each_once<I, T, C: FromIterator<T>>(
    items: Vec<I>, read: impl FnMut(I) -> Result<T>, held: fn(&C) -> usize, name: &str,
) -> Result<C> {
    let count = items.len();
    let once: C = items.into_iter().map(read).collect::<Result<C>>()?;
    check_count(count, held(&once), name)?;
    Ok(once)
}

fn fields_once<I, V>(
    fields: Vec<I>, mut read: impl FnMut(I) -> Result<(String, V)>, name: &str,
) -> Result<StructFields<V>> {
    let count = fields.len();
    let mut once = StructFields::with_capacity(count);
    for field in fields {
        let (key, value) = read(field)?;
        once.insert(key, value);
    }
    check_count(count, once.len(), name)?;
    Ok(once)
}

fn check_count(count: usize, held: usize, name: &str) -> Result<()> {
    if !family_step::named_once(count, held) {
        return Err(invalid(format!("A tx outcome record names one of {name} twice")));
    }
    Ok(())
}

/// `bytes` as an array of exactly `N` bytes.
pub fn array<const N: usize>(bytes: Vec<u8>, name: &str) -> Result<[u8; N]> {
    rtdb_value::record_field::fixed(&bytes).ok_or_else(|| invalid(format!("A tx outcome record's {name} is not {N} bytes")))
}

/// A count or ordinal carried as a `uint64`, as the `usize` it indexes with.
pub(crate) fn index(value: u64, name: &str) -> Result<usize> {
    family_step::index_of(value).ok_or_else(|| invalid(format!("A tx outcome record's {name} exceeds this platform's range")))
}

pub fn decode<M: prost::Message + Default>(bytes: &[u8]) -> Result<M> {
    M::decode(bytes).map_err(|error| invalid(error.to_string()))
}

pub fn table_of(table: Option<proto::TableRef>) -> Result<TableRef> {
    let table = required(table, "a table")?;
    Ok(TableRef::new(required(table.schema, "a table's schema")?, required(table.table, "a table's name")?))
}

pub fn entity_id(id: &EntityId) -> proto::EntityId {
    use proto::entity_id::Kind;
    proto::EntityId {
        kind: Some(match id {
            EntityId::String(value) => Kind::String(value.clone()),
            EntityId::Keyword(value) => Kind::Keyword(value.as_str().to_owned()),
            EntityId::Integer(value) => Kind::Integer(*value),
            EntityId::Uuid(value) => Kind::Uuid(value.to_vec()),
            EntityId::Binary(value) => Kind::Binary(value.clone()),
        }),
    }
}

pub fn entity_id_of(id: Option<proto::EntityId>) -> Result<EntityId> {
    use proto::entity_id::Kind;
    Ok(match required(required(id, "an entity id")?.kind, "an entity id's kind")? {
        Kind::String(value) => EntityId::String(value),
        Kind::Keyword(value) => EntityId::Keyword(Keyword::from_name(value)),
        Kind::Integer(value) => EntityId::Integer(value),
        Kind::Uuid(value) => EntityId::Uuid(array(value, "uuid id")?),
        Kind::Binary(value) => EntityId::Binary(value),
    })
}

pub fn iid_of(iid: Option<Vec<u8>>) -> Result<Iid> {
    Ok(Iid(array(required(iid, "an iid")?, "iid")?))
}

pub fn interval(valid: Interval) -> proto::ValidInterval {
    proto::ValidInterval { lower: Some(valid.lower().0), upper: Some(valid.upper().0) }
}

pub fn interval_of(valid: Option<proto::ValidInterval>) -> Result<Interval> {
    let valid = required(valid, "a valid-time interval")?;
    let (lower, upper) = bounds(valid.lower, valid.upper, "an interval")?;
    Interval::new(Timestamp(lower), Timestamp(upper)).map_err(unreadable)
}

pub fn cut(basis: Cut) -> proto::Cut {
    proto::Cut { database: Some(basis.database.0.to_vec()), version: Some(basis.version.0) }
}

pub fn cut_of(basis: Option<proto::Cut>) -> Result<Cut> {
    let basis = required(basis, "a basis")?;
    Ok(Cut {
        database: DatabaseId(array(required(basis.database, "a basis's database")?, "basis database")?),
        version: Version(required(basis.version, "a basis's version")?),
    })
}

pub fn placement_of(class: Option<proto::PlacementClass>) -> Result<PlacementClass> {
    let kind = required(required(class, "a placement class")?.kind, "a placement class's kind")?;
    words::placement_said(kind, |group: proto::PlacementGroup| -> Result<PlacementClass> {
        Ok(PlacementClass::Group {
            name: required(group.name, "a locality group's name")?, column: required(group.column, "a locality group's column")?,
        })
    })
}

fn time_unit_of(unit: Option<i32>) -> Result<TimeUnit> {
    known(words::time_unit_said(required(unit, "a time unit")?), "A tx outcome record names no time unit")
}

/// A message field prost boxes where its message reaches itself, read as the message either way.
fn unboxed<T>(value: impl Into<Box<T>>) -> T { *value.into() }

/// A number as its type holds it, refusing one that the type does not.
fn narrow<T>(held: Option<T>, name: &str) -> Result<T> {
    held.ok_or_else(|| invalid(format!("A tx outcome record's {name} is out of its type's range")))
}

pub fn fields(cells: &StructFields<Value>) -> proto::Fields {
    proto::Fields {
        fields: cells.iter().map(|(name, value)| proto::Field { name: Some(name.clone()), value: Some(value_of(value)) }).collect(),
    }
}

pub fn fields_of(cells: Option<proto::Fields>) -> Result<StructFields<Value>> {
    let cells = required(cells, "a struct's fields")?;
    fields_once(
        cells.fields, |field| Ok((required(field.name, "a field's name")?, value(field.value)?)),
        "a struct's fields",
    )
}

fn values(items: ListView<'_>) -> proto::Values {
    proto::Values { values: items.iter().map(list_value_message).collect() }
}

/// Packed lists lend their column but produce owned scalar payloads when read.
fn list_value_message(item: std::borrow::Cow<'_, Value>) -> proto::Value {
    use std::borrow::Cow::Owned;
    use proto::value::Kind;
    let kind = match item {
        Owned(Value::Binary(bytes)) => Kind::Binary(bytes),
        Owned(Value::FixedSizeBinary(bytes)) => Kind::FixedSizeBinary(bytes),
        Owned(Value::Utf8(text)) => Kind::Utf8(text),
        Owned(Value::Keyword(name)) => Kind::Keyword(name.into()),
        Owned(Value::Decimal(decimal)) => Kind::Decimal(decimal_message(decimal)),
        Owned(Value::Timestamp { value, unit, timezone, .. }) => Kind::Timestamp(proto::TimestampValue {
            value: Some(value), unit: Some(time_unit(unit)), timezone,
        }),
        other => return value_of(&other),
    };
    proto::Value { kind: Some(kind) }
}

fn values_of(values: Option<proto::Values>) -> Result<Vec<Value>> {
    required(values, "a list's values")?.values.into_iter().map(|item| value(Some(item))).collect()
}

// Both directions share the same oneof tags. Each tuple variant supplies the conversion of its payload
// to the stored type and back. The two matches also require all the named-field variants below.
macro_rules! value_fields {
    ($codec:ident, $input:expr, { $($named:tt)* }) => {
        $codec!($input, { $($named)* },
            Bool(v) => (*v, v),
            I8(v) => (i32::from(*v), narrow(family_step::i8_of(v), "i8")?),
            I16(v) => (i32::from(*v), narrow(family_step::i16_of(v), "i16")?),
            I32(v) => (*v, v),
            I64(v) => (*v, v),
            U8(v) => (u32::from(*v), narrow(family_step::u8_of(v), "u8")?),
            U16(v) => (u32::from(*v), narrow(family_step::u16_of(v), "u16")?),
            U32(v) => (*v, v),
            U64(v) => (*v, v),
            F16(v) => (u32::from(*v), narrow(family_step::u16_of(v), "f16")?),
            F32(v) => (v.to_bits(), f32::from_bits(v)),
            F64(v) => (v.to_bits(), f64::from_bits(v)),
            Utf8(v) => (v.clone(), v),
            Binary(v) => (v.clone(), v),
            FixedSizeBinary(v) => (v.clone(), v),
            Decimal(v) => (decimal_message(v.clone()), decimal_of(v)?),
            Date(v) => (date_message(v), date_of(v)?),
            DateDay(v) => (*v, v),
            DateMilli(v) => (*v, v),
            IntervalYearMonth(v) => (*v, v),
            Keyword(v) => (v.as_str().to_owned(), Keyword::from_name(v)),
            Uuid(v) => (v.to_vec(), array(v, "uuid")?),
            Uri(v) => (v.clone(), v),
            Oid(v) => (*v, v),
            RegClass(v) => (*v, v),
            RegProc(v) => (*v, v),
            List(v) => (values(v.view()), ListValue::from(values_of(Some(v))?)),
            Set(v) => (values(ListView::Values(v)), values_of(Some(v))?),
            FixedSizeList(v) => (values(v.view()), ListValue::from(values_of(Some(v))?)),
            TimestampTzRange(v) => (proto::TimestampTzRange { lower: Some(v.lower()), upper: Some(v.upper()) }, period_of(v)?),
            Struct(v) => (fields(v), fields_of(Some(v))?),
        )
    };
}

macro_rules! encode_fields {
    ($input:expr, { $($named:tt)* }, $($tag:ident($v:ident) => ($write:expr, $read:expr),)*) => {
        match $input {
            Value::Undefined => Kind::Undefined(proto::Empty {}),
            Value::Null => Kind::Null(proto::Empty {}),
            $(Value::$tag($v) => Kind::$tag($write),)*
            $($named)*
        }
    };
}

macro_rules! decode_fields {
    ($input:expr, { $($named:tt)* }, $($tag:ident($v:ident) => ($write:expr, $read:expr),)*) => {
        match $input {
            Kind::Undefined(_) => Value::Undefined,
            Kind::Null(_) => Value::Null,
            $(Kind::$tag($v) => Value::$tag($read),)*
            $($named)*
        }
    };
}

fn decimal_message(decimal: DecimalValue) -> proto::DecimalValue {
    proto::DecimalValue {
        unscaled: Some(decimal.unscaled), precision: Some(decimal.precision), scale: Some(decimal.scale),
        bit_width: Some(u32::from(decimal.bit_width)),
    }
}

fn date_message(date: &CalendarDate) -> proto::DateValue {
    proto::DateValue {
        epoch_day: Some(date.date().epoch_day()),
        unit: Some(family_step::date_code(
            matches!(date.unit(), DateUnit::Millisecond), proto::DateUnit::Day as i32, proto::DateUnit::Millisecond as i32,
        )),
    }
}

fn month_day_message(months: i32, days: i32, nanoseconds: i64) -> proto::IntervalMonthDayNano {
    proto::IntervalMonthDayNano { months: Some(months), days: Some(days), nanoseconds: Some(nanoseconds) }
}

/// `value` as the family carries it: its variant and payload exactly, a float as its bits.
pub fn value_of(value: &Value) -> proto::Value {
    use proto::value::Kind;
    let kind = value_fields!(encode_fields, value, {
        Value::Time { value, unit, bit_width } => Kind::Time(proto::TimeValue {
            value: Some(*value), unit: Some(time_unit(*unit)), bit_width: Some(u32::from(*bit_width)),
        }),
        Value::Timestamp { value, unit, timezone, .. } => Kind::Timestamp(proto::TimestampValue {
            value: Some(*value), unit: Some(time_unit(*unit)), timezone: timezone.clone(),
        }),
        Value::Duration { value, unit } => Kind::Duration(proto::DurationValue { value: Some(*value), unit: Some(time_unit(*unit)) }),
        Value::IntervalDayTime { days, milliseconds } => Kind::IntervalDayTime(proto::IntervalDayTime {
            days: Some(*days), milliseconds: Some(*milliseconds),
        }),
        Value::IntervalMonthDayNano { months, days, nanoseconds } => Kind::IntervalMonthDayNano(month_day_message(*months, *days, *nanoseconds)),
        Value::IntervalMonthDayMicro { months, days, nanoseconds } => Kind::IntervalMonthDayMicro(month_day_message(*months, *days, *nanoseconds)),
        Value::Map { entries, sorted } => Kind::Map(proto::MapValue {
            entries: entries.iter().map(|(key, value)| proto::MapEntry { key: Some(value_of(key)), value: Some(value_of(value)) }).collect(),
            sorted: Some(*sorted),
        }),
    });
    proto::Value { kind: Some(kind) }
}

/// Whether a decoder reads back the message [`value_of`] writes of `value` at `room`. Each step counts the messages
/// between a value and the ones it holds.
pub fn nests_within(value: &Value, room: nesting::Room) -> bool {
    use family_step::Shape;
    match value {
        Value::List(items) | Value::FixedSizeList(items) => list_nests(items.view(), room),
        Value::Set(items) => each_nests(items, Shape::Items, room),
        Value::Map { entries, .. } => each_nests(entries.iter().flat_map(|(key, value)| [key, value]), Shape::Entries, room),
        Value::Struct(cells) => each_nests(cells.values(), Shape::Entries, room),
        Value::Undefined | Value::Null | Value::Decimal(_) | Value::Date(_) | Value::Time { .. } | Value::Timestamp { .. }
        | Value::Duration { .. } | Value::IntervalDayTime { .. } | Value::IntervalMonthDayNano { .. }
        | Value::IntervalMonthDayMicro { .. } | Value::TimestampTzRange(_) => room.below(family_step::levels(Shape::Leaf)).is_some(),
        Value::Bool(_) | Value::I8(_) | Value::I16(_) | Value::I32(_) | Value::I64(_) | Value::U8(_) | Value::U16(_)
        | Value::U32(_) | Value::U64(_) | Value::F16(_) | Value::F32(_) | Value::F64(_) | Value::Utf8(_) | Value::Binary(_)
        | Value::FixedSizeBinary(_) | Value::DateDay(_) | Value::DateMilli(_) | Value::IntervalYearMonth(_)
        | Value::Keyword(_) | Value::Uuid(_) | Value::Uri(_) | Value::Oid(_) | Value::RegClass(_) | Value::RegProc(_) => true,
    }
}

/// A packed scalar needs at most one inner message (for example a decimal or a null).
/// At the depth boundary, only the actual elements can decide whether that last level is needed.
fn list_nests(items: ListView<'_>, room: nesting::Room) -> bool {
    use family_step::{Shape, levels};
    let Some(room) = room.below(levels(Shape::Items)) else { return false };
    let packed = match items {
        ListView::F32(_) | ListView::F64(_) | ListView::Union(_) | ListView::Numeric(_) | ListView::Scalars(_) => true,
        ListView::Values(_) | ListView::TimeBins(_) => false,
    };
    room.fits_packed(packed, levels(Shape::Leaf)) || items.iter().all(|value| nests_within(&value, room))
}

/// Whether each of `values` nests within what a message of `shape` leaves of `room`.
fn each_nests(
    values: impl IntoIterator<Item = impl std::ops::Deref<Target = Value>>, shape: family_step::Shape, room: nesting::Room,
) -> bool {
    room.below(family_step::levels(shape)).is_some_and(|room| values.into_iter().all(|value| nests_within(&*value, room)))
}

fn decimal_of(decimal: proto::DecimalValue) -> Result<DecimalValue> {
    Ok(DecimalValue {
        unscaled: required(decimal.unscaled, "a decimal's coefficient")?,
        precision: required(decimal.precision, "a decimal's precision")?,
        scale: required(decimal.scale, "a decimal's scale")?,
        bit_width: narrow(family_step::u16_of(required(decimal.bit_width, "a decimal's bit width")?), "decimal bit width")?,
    })
}

fn date_of(date: proto::DateValue) -> Result<CalendarDate> {
    let millisecond = known(
        family_step::date_said(required(date.unit, "a date's unit")?, proto::DateUnit::Day as i32, proto::DateUnit::Millisecond as i32),
        "A tx outcome record names no date unit",
    )?;
    let day = CivilDate::from_epoch_day(required(date.epoch_day, "a date's epoch day")?)
        .map_err(unreadable)?;
    Ok(CalendarDate::new(day, if millisecond { DateUnit::Millisecond } else { DateUnit::Day }))
}

fn period_of(range: proto::TimestampTzRange) -> Result<Period> {
    let (lower, upper) = bounds(range.lower, range.upper, "a range")?;
    Period::new(Some(lower), Some(upper))
        .ok_or_else(|| invalid("A tx outcome record holds a range that does not start before it ends"))
}

/// The refusal of a stored value, in the words of the type that it does not make.
fn unreadable(error: Anomaly) -> Anomaly { invalid(error.message.unwrap_or_default()) }

/// The value [`value_of`] carried.
pub(crate) fn value(value: Option<proto::Value>) -> Result<Value> {
    use proto::value::Kind;
    let kind = required(required(value, "a value")?.kind, "a value's kind")?;
    Ok(value_fields!(decode_fields, kind, {
        Kind::Time(time) => Value::Time {
            value: required(time.value, "a time's value")?, unit: time_unit_of(time.unit)?,
            bit_width: narrow(family_step::u8_of(required(time.bit_width, "a time's bit width")?), "time bit width")?,
        },
        Kind::Timestamp(timestamp) => Value::timestamp(required(timestamp.value, "a timestamp's value")?, time_unit_of(timestamp.unit)?, timestamp.timezone)
            .map_err(unreadable)?,
        Kind::Duration(duration) => Value::Duration {
            value: required(duration.value, "a duration's value")?, unit: time_unit_of(duration.unit)?,
        },
        Kind::IntervalDayTime(interval) => Value::IntervalDayTime {
            days: required(interval.days, "an interval's days")?, milliseconds: required(interval.milliseconds, "an interval's milliseconds")?,
        },
        Kind::IntervalMonthDayNano(interval) => Value::IntervalMonthDayNano {
            months: required(interval.months, "an interval's months")?, days: required(interval.days, "an interval's days")?,
            nanoseconds: required(interval.nanoseconds, "an interval's nanoseconds")?,
        },
        Kind::IntervalMonthDayMicro(interval) => Value::IntervalMonthDayMicro {
            months: required(interval.months, "an interval's months")?, days: required(interval.days, "an interval's days")?,
            nanoseconds: required(interval.nanoseconds, "an interval's nanoseconds")?,
        },
        Kind::Map(map) => Value::Map {
            entries: map.entries.into_iter()
                .map(|entry| Ok((self::value(entry.key)?, self::value(entry.value)?)))
                .collect::<Result<_>>()?,
            sorted: required(map.sorted, "whether a map is sorted")?,
        },
    }))
}

pub fn timestamp_of(time: Option<i64>, name: &str) -> Result<Timestamp> {
    Ok(Timestamp(required(time, name)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn packed_scalar_payloads_move_into_the_message_and_keep_the_same_tags() {
        use std::borrow::Cow;
        let bytes = vec![1, 0, 3];
        let address = bytes.as_ptr();
        let binary = list_value_message(Cow::Owned(Value::Binary(bytes)));
        let Some(proto::value::Kind::Binary(bytes)) = binary.kind else { panic!("expected binary") };
        assert_eq!(bytes.as_ptr(), address);
        for item in [
            Value::Binary(bytes), Value::FixedSizeBinary(vec![4; 4]), Value::Utf8("text".into()),
            Value::Keyword(Keyword::from_name(":name")), Value::instant(-1, TimeUnit::Nanosecond, "UTC"),
            Value::Decimal(DecimalValue { unscaled: vec![0xfd; 16], precision: 22, scale: -1, bit_width: 128 }),
            Value::I64(5), Value::Null,
        ] {
            let expected = value_of(&item);
            assert_eq!(list_value_message(Cow::Borrowed(&item)), expected);
            assert_eq!(list_value_message(Cow::Owned(item)), expected);
        }
    }

    #[test]
    fn only_a_packed_list_with_room_for_its_levels_fits_unread() {
        let last = nesting::Room::at(nesting::DEEPEST - 1).unwrap();
        let full = nesting::Room::at(nesting::DEEPEST).unwrap();
        assert!(last.fits_packed(true, 1));
        assert!(!last.fits_packed(true, 2));
        assert!(!last.fits_packed(false, 1));
        assert!(!full.fits_packed(true, 1));
    }

    #[test]
    fn the_last_level_distinguishes_packed_numbers_and_bytes_from_nulls_and_nested_rows() {
        use arrow_array::Float32Array;
        let last = nesting::Room::at(nesting::DEEPEST - 2).unwrap();
        let units = ListValue::from_binary_slices([b"x".as_slice(), b"y", b"z"].into_iter());
        let present = ListValue::from_f32(Float32Array::from(vec![1.0, -0.0]));
        let nullable = ListValue::from_f32(Float32Array::from(vec![Some(-0.0), None]));
        let nested = ListValue::from(vec![Value::Struct(StructFields::from([("v".into(), Value::I64(1))]))]);
        let bins = ListValue::time_bins(0, 10_000, 1, 0).unwrap();
        for (items, fits) in [(units, true), (present, true), (nullable, false), (nested, false), (bins, false)] {
            assert_eq!(list_nests(items.view(), last), fits);
            for level in nesting::DEEPEST - 8..=nesting::DEEPEST {
                let room = nesting::Room::at(level).unwrap();
                let expected = each_nests(items.iter(), family_step::Shape::Items, room);
                assert_eq!(list_nests(items.view(), room), expected);
            }
        }
    }

    /// The samples of each kind. A kind without a case, or a case without a sample, does not compile, and each sample must
    /// be of its case's kind.
    macro_rules! samples {
        ($($kind:pat => [$($sample:expr),+ $(,)?]),+ $(,)?) => {{
            let samples = vec![$($({
                let sample = $sample;
                assert!(matches!(sample, $kind), "{sample:?} is listed under another kind");
                sample
            }),+),+];
            for sample in &samples { match sample { $($kind => {})+ } }
            samples
        }};
    }

    /// Each kind of value, with the payloads that a parser of its type would refuse or rewrite.
    #[test]
    fn every_value_reads_back_as_it_was_written() {
        let day = |day, unit| Value::Date(CalendarDate::new(day, unit));
        let floats = || ListValue::from(vec![Value::F32(1.5), Value::F32(-0.0)]);
        let cells = StructFields::from([("b".to_owned(), Value::I64(2)), ("a".to_owned(), Value::Null)]);
        let all = samples![
            Value::Undefined => [Value::Undefined],
            Value::Null => [Value::Null],
            Value::Bool(_) => [Value::Bool(true), Value::Bool(false)],
            Value::I8(_) => [Value::I8(i8::MIN)],
            Value::I16(_) => [Value::I16(i16::MIN)],
            Value::I32(_) => [Value::I32(i32::MIN)],
            Value::I64(_) => [Value::I64(i64::MIN)],
            Value::U8(_) => [Value::U8(u8::MAX)],
            Value::U16(_) => [Value::U16(u16::MAX)],
            Value::U32(_) => [Value::U32(u32::MAX)],
            Value::U64(_) => [Value::U64(u64::MAX)],
            Value::F16(_) => [Value::F16(0x3c00), Value::F16(u16::MAX)],
            Value::F32(_) => [Value::F32(-0.0)],
            Value::F64(_) => [Value::F64(-0.0)],
            Value::Utf8(_) => [Value::Utf8("text".into()), Value::Utf8(String::new())],
            Value::Binary(_) => [Value::Binary(vec![1, 2]), Value::Binary(Vec::new())],
            Value::FixedSizeBinary(_) => [Value::FixedSizeBinary(vec![3; 4]), Value::FixedSizeBinary(Vec::new())],
            Value::Decimal(_) => [
                Value::Decimal(DecimalValue { unscaled: vec![0xff, 0x01], precision: 10, scale: 2, bit_width: 128 }),
                Value::Decimal(DecimalValue { unscaled: Vec::new(), precision: 0, scale: -1, bit_width: u16::MAX }),
                Value::Decimal(DecimalValue { unscaled: vec![0, 0, 1], precision: 1, scale: 0, bit_width: 0 }),
            ],
            Value::Date(_) => [day(CivilDate::MIN, DateUnit::Day), day(CivilDate::MAX, DateUnit::Millisecond)],
            Value::DateDay(_) => [Value::DateDay(i32::MIN)],
            Value::DateMilli(_) => [Value::DateMilli(i64::MAX)],
            Value::Time { .. } => [
                Value::Time { value: 5, unit: TimeUnit::Nanosecond, bit_width: 64 },
                Value::Time { value: i64::MIN, unit: TimeUnit::Second, bit_width: u8::MAX },
            ],
            Value::Timestamp { .. } => [
                Value::instant(7, TimeUnit::Microsecond, "UTC"),
                Value::timestamp(rtdb_storage_encoding::coercion::LEAST_LOCAL_SECOND, TimeUnit::Second, None).unwrap(),
                Value::instant(i64::MAX, TimeUnit::Nanosecond, String::new()),
                Value::instant(0, TimeUnit::Millisecond, "no such zone"),
            ],
            Value::Duration { .. } => [Value::Duration { value: i64::MIN, unit: TimeUnit::Millisecond }],
            Value::IntervalYearMonth(_) => [Value::IntervalYearMonth(i32::MIN)],
            Value::IntervalDayTime { .. } => [Value::IntervalDayTime { days: i32::MIN, milliseconds: i32::MAX }],
            Value::IntervalMonthDayNano { .. } => [
                Value::IntervalMonthDayNano { months: i32::MIN, days: i32::MAX, nanoseconds: i64::MIN },
            ],
            Value::IntervalMonthDayMicro { .. } => [
                Value::IntervalMonthDayMicro { months: 4, days: 5, nanoseconds: 6000 },
                Value::IntervalMonthDayMicro { months: 0, days: 0, nanoseconds: 1 },
            ],
            Value::Keyword(_) => [
                Value::Keyword(Keyword::from_name("status")), Value::Keyword(Keyword::from_name(":status")),
                Value::Keyword(Keyword::from_name("in progress")), Value::Keyword(Keyword::from_name("")),
            ],
            Value::Uuid(_) => [Value::Uuid([9; 16]), Value::Uuid([0; 16])],
            Value::Uri(_) => [
                Value::Uri("urn:x".into()), Value::Uri("HTTP://EXAMPLE.com/%ab".into()), Value::Uri("bad uri".into()),
                Value::Uri(String::new()),
            ],
            Value::Oid(_) => [Value::Oid(-1)],
            Value::RegClass(_) => [Value::RegClass(-2)],
            Value::RegProc(_) => [Value::RegProc(-3)],
            Value::List(_) => [
                Value::List(ListValue::from(vec![Value::I64(1), Value::Null])), Value::List(ListValue::from(Vec::new())),
                Value::List(floats()),
            ],
            Value::Set(_) => [Value::Set(vec![Value::Utf8("s".into())]), Value::Set(vec![Value::Null, Value::Null])],
            Value::Map { .. } => [
                Value::Map { entries: vec![(Value::Utf8("k".into()), Value::I32(1))], sorted: false },
                Value::Map { entries: vec![(Value::Null, Value::I8(1)), (Value::Null, Value::I8(2))], sorted: true },
            ],
            Value::FixedSizeList(_) => [Value::FixedSizeList(floats())],
            Value::TimestampTzRange(_) => [Value::TimestampTzRange(Period::new(Some(-3), None).unwrap())],
            Value::Struct(_) => [
                Value::Struct(cells.clone()), Value::Struct(StructFields::from([(String::new(), Value::Undefined)])),
            ],
        ];
        for item in all {
            assert_eq!(format!("{:?}", value(Some(value_of(&item))).unwrap()), format!("{item:?}"));
        }
        // `Debug` shows every NaN alike, so its bits are compared.
        for bits in [0x7fc0_0001, u32::MAX] {
            let read = value(Some(value_of(&Value::F32(f32::from_bits(bits))))).unwrap();
            assert!(matches!(read, Value::F32(float) if float.to_bits() == bits));
        }
        for bits in [0x7ff8_0000_0000_0001, u64::MAX] {
            let read = value(Some(value_of(&Value::F64(f64::from_bits(bits))))).unwrap();
            assert!(matches!(read, Value::F64(float) if float.to_bits() == bits));
        }
        let reversed = proto::value::Kind::TimestampTzRange(proto::TimestampTzRange { lower: Some(6), upper: Some(5) });
        assert!(value(Some(proto::Value { kind: Some(reversed) })).is_err(), "a reversed range is damage");
        let decoded = fields_of(Some(fields(&cells))).unwrap();
        assert_eq!(decoded.keys().collect::<Vec<_>>(), ["b", "a"], "a struct keeps its field order");
    }

    /// Each kind of row id. A row's address is the digest of its handle, so the handle must read back too.
    #[test]
    fn every_row_id_reads_back_as_it_was_written() {
        let ids = samples![
            EntityId::String(_) => [EntityId::String("k".into()), EntityId::String(String::new())],
            EntityId::Keyword(_) => [
                EntityId::Keyword(Keyword::from_name("status")), EntityId::Keyword(Keyword::from_name(":status")),
                EntityId::Keyword(Keyword::from_name("in progress")), EntityId::Keyword(Keyword::from_name("")),
            ],
            EntityId::Integer(_) => [EntityId::Integer(i64::MIN)],
            EntityId::Uuid(_) => [EntityId::Uuid([0; 16])],
            EntityId::Binary(_) => [EntityId::Binary(vec![0xff]), EntityId::Binary(Vec::new())],
        ];
        for id in ids {
            let read = entity_id_of(Some(entity_id(&id))).unwrap();
            assert_eq!(read, id);
            assert_eq!(read.handle_bytes(), id.handle_bytes());
        }
    }

    #[test]
    fn a_value_out_of_its_type_s_range_or_without_its_kind_is_refused() {
        use proto::value::Kind;
        assert_eq!(value(Some(proto::Value { kind: Some(Kind::I8(300)) })).unwrap_err().code, crate::errors::INVALID_FAMILY_RECORD);
        assert_eq!(value(Some(proto::Value { kind: None })).unwrap_err().code, crate::errors::INVALID_FAMILY_RECORD);
        assert_eq!(value(Some(proto::Value { kind: Some(Kind::Uuid(vec![1; 15])) })).unwrap_err().code, crate::errors::INVALID_FAMILY_RECORD);
        let twice = proto::Fields { fields: vec![
            proto::Field { name: Some("a".into()), value: Some(value_of(&Value::Null)) },
            proto::Field { name: Some("a".into()), value: Some(value_of(&Value::Null)) },
        ] };
        assert_eq!(fields_of(Some(twice)).unwrap_err().code, crate::errors::INVALID_FAMILY_RECORD);
    }
}
