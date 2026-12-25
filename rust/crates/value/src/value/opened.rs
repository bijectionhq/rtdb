//! How the walks of [`crate::same_value`] open a value.
//!
//! Verus does not read this file: a record is an `IndexMap` and a list holds Arrow arrays, and nothing states what these
//! answer. What it does with plain pairs is proved in [`super::pairs`].

use std::borrow::Cow;

use super::{Value, pairs::{self, Half}};
use crate::{calendar::DateUnit, decimal_text::DecimalValue, held::Held, same_value::HeldNode, tree::Node};

/// A node of a value for the walks of [`crate::same_value`]: a value, or the name of a field, which is a member of its record.
pub(super) enum Opened<'a> { Value(Cow<'a, Value>), Name(Cow<'a, str>) }

impl<'a> Opened<'a> {
    pub(super) fn of(value: &'a Value) -> Self { Self::Value(Cow::Borrowed(value)) }

    fn at(value: &'a Value, at: usize) -> Option<Self> {
        match value {
            Value::List(values) | Value::FixedSizeList(values) => values.get(at).map(Self::Value),
            Value::Set(values) => values.get(at).map(Self::of),
            Value::Map { entries, .. } => pairs::member(entries, at).map(Self::of),
            Value::Struct(fields) => {
                let (field, half) = pairs::half(at);
                fields.get_index(field).map(|(name, value)| match half {
                    Half::First => Self::Name(Cow::Borrowed(name)),
                    Half::Second => Self::of(value),
                })
            }
            _ => None,
        }
    }

    fn into_owned(self) -> Opened<'static> {
        match self {
            Self::Value(value) => Opened::Value(Cow::Owned(value.into_owned())),
            Self::Name(name) => Opened::Name(Cow::Owned(name.into_owned())),
        }
    }
}

/// Verus does not read this file, so no proof opens the tree of a node. It stands for the value that the node holds.
#[cfg(verus_keep_ghost)]
impl crate::tree::Shape for Opened<'_> {
    type Head = crate::held::Shown;
    fn tree(&self) -> crate::tree::Tree<Self::Head> { unimplemented!() }
}

impl Node for Opened<'_> {
    fn count(&self) -> usize {
        match self {
            Self::Name(_) => 0,
            Self::Value(value) => match value.as_ref() {
                Value::List(values) | Value::FixedSizeList(values) => values.len(),
                Value::Set(values) => values.len(),
                Value::Map { entries, .. } => pairs::members(entries.len()),
                Value::Struct(fields) => pairs::members(fields.len()),
                _ => 0,
            },
        }
    }

    #[allow(clippy::expect_used, reason = "The walks ask only for a member that the node counts.")]
    fn member(&self, at: usize) -> Self {
        match self {
            Self::Value(Cow::Borrowed(value)) => Self::at(value, at),
            Self::Value(Cow::Owned(value)) => Opened::at(value, at).map(Opened::into_owned),
            Self::Name(_) => None,
        }.expect("a member that the node counts")
    }
}

impl HeldNode for Opened<'_> {
    fn held(&self) -> Held<'_> {
        match self {
            Self::Value(value) => value.held(),
            Self::Name(name) => Held::Utf8(name.as_bytes()),
        }
    }
}

impl Value {
    /// This value without its members, as [`crate::identity`] reads it.
    pub fn held(&self) -> Held<'_> {
        match self {
            Self::Undefined => Held::Undefined,
            Self::Null => Held::Null,
            Self::Bool(value) => Held::Bool(*value),
            Self::I8(value) => Held::Signed { bits: 8, value: i64::from(*value) },
            Self::I16(value) => Held::Signed { bits: 16, value: i64::from(*value) },
            Self::I32(value) => Held::Signed { bits: 32, value: i64::from(*value) },
            Self::I64(value) => Held::Signed { bits: 64, value: *value },
            Self::U8(value) => Held::Unsigned { bits: 8, value: u64::from(*value) },
            Self::U16(value) => Held::Unsigned { bits: 16, value: u64::from(*value) },
            Self::U32(value) => Held::Unsigned { bits: 32, value: u64::from(*value) },
            Self::U64(value) => Held::Unsigned { bits: 64, value: *value },
            Self::F16(bits) => Held::Float { bits: 16, word: u64::from(*bits) },
            Self::F32(value) => Held::Float { bits: 32, word: u64::from(value.to_bits()) },
            Self::F64(value) => Held::Float { bits: 64, word: value.to_bits() },
            Self::Utf8(text) => Held::Utf8(text.as_bytes()),
            Self::Binary(bytes) => Held::Binary(bytes),
            Self::FixedSizeBinary(bytes) => Held::FixedSizeBinary(bytes),
            Self::Decimal(DecimalValue { unscaled, precision, scale, bit_width }) =>
                Held::Decimal { coefficient: unscaled, precision: *precision, scale: *scale, bits: *bit_width },
            Self::Date(date) => Held::Date { day: date.date().epoch_day(), millis: date.unit() == DateUnit::Millisecond },
            Self::DateDay(day) => Held::DateDay(*day),
            Self::DateMilli(millis) => Held::DateMilli(*millis),
            Self::Time { value, unit, bit_width } => Held::Time { value: *value, unit: *unit, bits: *bit_width },
            Self::Timestamp { value, unit, timezone } =>
                Held::Timestamp { value: *value, unit: *unit, zone: timezone.as_deref().map(str::as_bytes) },
            Self::Duration { value, unit } => Held::Duration { value: *value, unit: *unit },
            Self::IntervalYearMonth(months) => Held::IntervalYearMonth(*months),
            Self::IntervalDayTime { days, milliseconds } => Held::IntervalDayTime { days: *days, millis: *milliseconds },
            Self::IntervalMonthDayNano { months, days, nanoseconds } =>
                Held::IntervalMonthDayNano { months: *months, days: *days, nanos: *nanoseconds },
            Self::IntervalMonthDayMicro { months, days, nanoseconds } =>
                Held::IntervalMonthDayMicro { months: *months, days: *days, nanos: *nanoseconds },
            Self::Keyword(keyword) => Held::Keyword(keyword.as_str().as_bytes()),
            Self::Uuid(bytes) => Held::Uuid(bytes),
            Self::Uri(text) => Held::Uri(text.as_bytes()),
            Self::Oid(id) => Held::Oid(*id),
            Self::RegClass(id) => Held::RegClass(*id),
            Self::RegProc(id) => Held::RegProc(*id),
            Self::List(values) => Held::List(values.len() as u64),
            Self::FixedSizeList(values) => Held::FixedSizeList(values.len() as u64),
            Self::Set(values) => Held::Set(values.len() as u64),
            Self::Map { entries, sorted } => Held::Map { sorted: *sorted, entries: entries.len() as u64 },
            Self::TimestampTzRange(period) => Held::TimestampTzRange { lower: period.lower(), upper: period.upper() },
            Self::Struct(fields) => Held::Struct(fields.len() as u64),
        }
    }
}
