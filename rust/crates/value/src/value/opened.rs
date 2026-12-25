//! How the walks of [`crate::same_value`] flatten a value into a bottom-up node table.
//!
//! Verus does not read this file: a record is an `IndexMap` and a list holds Arrow arrays, and nothing states what these
//! answer. What it does with plain pairs is proved in [`super::pairs`].

use std::borrow::Cow;

use super::{Value, pairs::{self, Half}};
use crate::{calendar::DateUnit, decimal_text::DecimalValue, held::Held, same_value::ValueNode};

/// A node of a value for the walks of [`crate::same_value`]: a value, or the name of a field, which is a member of its record.
enum Entry<'a> { Value(Cow<'a, Value>), Name(Cow<'a, str>) }

impl Entry<'_> {
    fn held(&self) -> Held<'_> {
        match self {
            Self::Value(value) => value.held(),
            Self::Name(name) => Held::Utf8(name.as_bytes()),
        }
    }
}

/// A value flattened bottom-up so every member sits at an index strictly before its parent, keeping any synthesized
/// Arrow-list elements alive for the duration of the walk.
pub(super) struct Flattened<'a> {
    entries: Vec<(Entry<'a>, Vec<usize>)>,
}

impl<'a> Flattened<'a> {
    pub(super) fn of(value: &'a Value) -> Self {
        let mut flat = Self { entries: Vec::with_capacity(1) };
        flat.push_value(Cow::Borrowed(value));
        flat
    }

    fn push_value(&mut self, value: Cow<'a, Value>) -> usize {
        let children = match &value {
            Cow::Borrowed(v) => self.push_children_borrowed(*v),
            Cow::Owned(v) => self.push_children_owned(v),
        };
        self.push_entry(Entry::Value(value), children)
    }

    fn push_children_borrowed(&mut self, value: &'a Value) -> Vec<usize> {
        match value {
            Value::List(values) | Value::FixedSizeList(values) => {
                let mut out = Vec::with_capacity(values.len());
                for at in 0..values.len() {
                    if let Some(child) = values.get(at) {
                        out.push(self.push_value(child));
                    }
                }
                out
            }
            Value::Set(values) => {
                let mut out = Vec::with_capacity(values.len());
                for child in values {
                    out.push(self.push_value(Cow::Borrowed(child)));
                }
                out
            }
            Value::Map { entries, .. } => {
                let count = pairs::members(entries.len());
                let mut out = Vec::with_capacity(count);
                for at in 0..count {
                    if let Some(child) = pairs::member(entries, at) {
                        out.push(self.push_value(Cow::Borrowed(child)));
                    }
                }
                out
            }
            Value::Struct(fields) => {
                let count = pairs::members(fields.len());
                let mut out = Vec::with_capacity(count);
                for at in 0..count {
                    let (field, half) = pairs::half(at);
                    if let Some((name, child)) = fields.get_index(field) {
                        let idx = match half {
                            Half::First => self.push_entry(Entry::Name(Cow::Borrowed(name.as_str())), Vec::new()),
                            Half::Second => self.push_value(Cow::Borrowed(child)),
                        };
                        out.push(idx);
                    }
                }
                out
            }
            _ => Vec::new(),
        }
    }

    fn push_children_owned(&mut self, value: &Value) -> Vec<usize> {
        match value {
            Value::List(values) | Value::FixedSizeList(values) => {
                let mut out = Vec::with_capacity(values.len());
                for at in 0..values.len() {
                    if let Some(child) = values.get(at) {
                        out.push(self.push_value(Cow::Owned(child.into_owned())));
                    }
                }
                out
            }
            Value::Set(values) => {
                let mut out = Vec::with_capacity(values.len());
                for child in values {
                    out.push(self.push_value(Cow::Owned(child.clone())));
                }
                out
            }
            Value::Map { entries, .. } => {
                let count = pairs::members(entries.len());
                let mut out = Vec::with_capacity(count);
                for at in 0..count {
                    if let Some(child) = pairs::member(entries, at) {
                        out.push(self.push_value(Cow::Owned(child.clone())));
                    }
                }
                out
            }
            Value::Struct(fields) => {
                let count = pairs::members(fields.len());
                let mut out = Vec::with_capacity(count);
                for at in 0..count {
                    let (field, half) = pairs::half(at);
                    if let Some((name, child)) = fields.get_index(field) {
                        let idx = match half {
                            Half::First => self.push_entry(Entry::Name(Cow::Owned(name.clone())), Vec::new()),
                            Half::Second => self.push_value(Cow::Owned(child.clone())),
                        };
                        out.push(idx);
                    }
                }
                out
            }
            _ => Vec::new(),
        }
    }

    fn push_entry(&mut self, entry: Entry<'a>, children: Vec<usize>) -> usize {
        let index = self.entries.len();
        self.entries.push((entry, children));
        index
    }

    pub(super) fn nodes(&self) -> (Vec<ValueNode<'_>>, usize) {
        let nodes: Vec<ValueNode<'_>> = self.entries.iter()
            .map(|(entry, children)| ValueNode { head: entry.held(), members: children.clone() })
            .collect();
        let root = nodes.len().saturating_sub(1);
        (nodes, root)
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
