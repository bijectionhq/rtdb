//! How the walks of [`crate::same_value`] flatten a value into a bottom-up node table.
//!
//! Verus does not read this file: a record is an `IndexMap` and a list holds Arrow arrays, and nothing states what these
//! answer. What it does with plain pairs is proved in [`super::pairs`].

use std::borrow::Cow;

use super::{Value, pairs::{self, Half}};
use crate::{calendar::DateUnit, decimal_text::DecimalValue, held::Held, same_value::ValueNode};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod opened_step;

/// A node of a value for the walks of [`crate::same_value`]: a value, or the name of a field, which is a member of its record.
enum Entry<'a> { Value(Cow<'a, Value>), Name(Cow<'a, str>) }

impl Entry<'_> {
    fn head(&self) -> Held<'_> {
        match self {
            Self::Value(value) => value.held(),
            Self::Name(name) => Held::Utf8(name.as_bytes()),
        }
    }

    fn into_owned(self) -> Entry<'static> {
        match self {
            Self::Value(value) => Entry::Value(Cow::Owned(value.into_owned())),
            Self::Name(name) => Entry::Name(Cow::Owned(name.into_owned())),
        }
    }
}

/// How many members a value has. The keys and values of a map are its members, and so are the names and values of a record.
fn count(value: &Value) -> usize {
    match value {
        Value::List(values) | Value::FixedSizeList(values) => values.len(),
        Value::Set(values) => values.len(),
        Value::Map { entries, .. } => pairs::members(entries.len()),
        Value::Struct(fields) => pairs::members(fields.len()),
        _ => 0,
    }
}

/// The member of a value at a place below [`count`].
fn member(value: &Value, at: usize) -> Option<Entry<'_>> {
    match value {
        Value::List(values) | Value::FixedSizeList(values) => values.get(at).map(Entry::Value),
        Value::Set(values) => values.get(at).map(|child| Entry::Value(Cow::Borrowed(child))),
        Value::Map { entries, .. } => pairs::member(entries, at).map(|child| Entry::Value(Cow::Borrowed(child))),
        Value::Struct(fields) => {
            let (field, half) = pairs::half(at);
            fields.get_index(field).map(|(name, child)| match half {
                Half::First => Entry::Name(Cow::Borrowed(name.as_str())),
                Half::Second => Entry::Value(Cow::Borrowed(child)),
            })
        }
        _ => None,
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
        flat.push(Entry::Value(Cow::Borrowed(value)));
        flat
    }

    /// Pushes the members of an entry and then the entry itself.
    fn push(&mut self, entry: Entry<'a>) -> usize {
        let children = match &entry {
            Entry::Value(Cow::Borrowed(value)) => {
                let value: &'a Value = *value;
                self.push_members(count(value), |at| member(value, at))
            }
            Entry::Value(Cow::Owned(value)) => self.push_members(count(value), |at| member(value, at).map(Entry::into_owned)),
            Entry::Name(_) => Vec::new(),
        };
        opened_step::append_entry(&mut self.entries, entry, children)
    }

    fn push_members(&mut self, count: usize, member: impl Fn(usize) -> Option<Entry<'a>>) -> Vec<usize> {
        let mut out = Vec::with_capacity(count);
        for at in 0..count {
            if let Some(entry) = member(at) {
                out.push(self.push(entry));
            }
        }
        out
    }

    pub(super) fn nodes(&self) -> (Vec<ValueNode<'_>>, usize) {
        let nodes: Vec<ValueNode<'_>> = self.entries.iter()
            .map(|(entry, children)| ValueNode { head: entry.head(), members: children.clone() })
            .collect();
        let root = opened_step::root(nodes.len());
        (nodes, root)
    }
}

impl Value {
    /// This value without its members, as [`crate::identity`] reads it.
    pub fn held(&self) -> Held<'_> {
        match self {
            Self::Undefined | Self::Null | Self::Bool(_) | Self::Oid(_) | Self::RegClass(_) | Self::RegProc(_) => self.held_scalar(),
            Self::I8(_) | Self::I16(_) | Self::I32(_) | Self::I64(_) => self.held_signed(),
            Self::U8(_) | Self::U16(_) | Self::U32(_) | Self::U64(_) => self.held_unsigned(),
            Self::F16(_) | Self::F32(_) | Self::F64(_) | Self::Decimal(_) => self.held_real(),
            Self::Utf8(_) | Self::Binary(_) | Self::FixedSizeBinary(_)
                | Self::Keyword(_) | Self::Uuid(_) | Self::Uri(_) => self.held_bytes(),
            Self::Date(_) | Self::DateDay(_) | Self::DateMilli(_)
                | Self::Time { .. } | Self::Timestamp { .. } | Self::Duration { .. } | Self::TimestampTzRange(_) => self.held_temporal(),
            Self::IntervalYearMonth(_) | Self::IntervalDayTime { .. } | Self::IntervalMonthDayNano { .. }
                | Self::IntervalMonthDayMicro { .. } => self.held_interval(),
            Self::List(_) | Self::FixedSizeList(_) | Self::Set(_) | Self::Map { .. } | Self::Struct(_) => self.held_collection(),
        }
    }

    #[allow(clippy::unreachable, reason = "The exhaustive match in held selects only this family.")]
    fn held_scalar(&self) -> Held<'_> {
        match self {
            Self::Undefined => Held::Undefined,
            Self::Null => Held::Null,
            Self::Bool(value) => Held::Bool(*value),
            Self::Oid(id) => Held::Oid(*id),
            Self::RegClass(id) => Held::RegClass(*id),
            Self::RegProc(id) => Held::RegProc(*id),
            _ => unreachable!("held selected a different value family"),
        }
    }

    #[allow(clippy::unreachable, reason = "The exhaustive match in held selects only this family.")]
    fn held_signed(&self) -> Held<'_> {
        match self {
            Self::I8(value) => opened_step::signed_8(*value),
            Self::I16(value) => opened_step::signed_16(*value),
            Self::I32(value) => opened_step::signed_32(*value),
            Self::I64(value) => Held::Signed { bits: 64, value: *value },
            _ => unreachable!("held selected a different value family"),
        }
    }

    #[allow(clippy::unreachable, reason = "The exhaustive match in held selects only this family.")]
    fn held_unsigned(&self) -> Held<'_> {
        match self {
            Self::U8(value) => opened_step::unsigned_8(*value),
            Self::U16(value) => opened_step::unsigned_16(*value),
            Self::U32(value) => opened_step::unsigned_32(*value),
            Self::U64(value) => Held::Unsigned { bits: 64, value: *value },
            _ => unreachable!("held selected a different value family"),
        }
    }

    #[allow(clippy::unreachable, reason = "The exhaustive match in held selects only this family.")]
    fn held_real(&self) -> Held<'_> {
        match self {
            Self::F16(bits) => opened_step::float_16(*bits),
            Self::F32(value) => opened_step::float_32(value.to_bits()),
            Self::F64(value) => opened_step::float_64(value.to_bits()),
            Self::Decimal(DecimalValue { unscaled, precision, scale, bit_width }) =>
                Held::Decimal { coefficient: unscaled, precision: *precision, scale: *scale, bits: *bit_width },
            _ => unreachable!("held selected a different value family"),
        }
    }

    #[allow(clippy::unreachable, reason = "The exhaustive match in held selects only this family.")]
    fn held_bytes(&self) -> Held<'_> {
        match self {
            Self::Utf8(text) => Held::Utf8(text.as_bytes()),
            Self::Binary(bytes) => Held::Binary(bytes),
            Self::FixedSizeBinary(bytes) => Held::FixedSizeBinary(bytes),
            Self::Keyword(keyword) => Held::Keyword(keyword.as_str().as_bytes()),
            Self::Uuid(bytes) => Held::Uuid(bytes),
            Self::Uri(text) => Held::Uri(text.as_bytes()),
            _ => unreachable!("held selected a different value family"),
        }
    }

    #[allow(clippy::unreachable, reason = "The exhaustive match in held selects only this family.")]
    fn held_temporal(&self) -> Held<'_> {
        match self {
            Self::Date(date) => Held::Date { day: date.date().epoch_day(), millis: date.unit() == DateUnit::Millisecond },
            Self::DateDay(day) => Held::DateDay(*day),
            Self::DateMilli(millis) => Held::DateMilli(*millis),
            Self::Time { value, unit, bit_width } => Held::Time { value: *value, unit: *unit, bits: *bit_width },
            Self::Timestamp { value, unit, timezone } =>
                Held::Timestamp { value: *value, unit: *unit, zone: timezone.as_deref().map(str::as_bytes) },
            Self::Duration { value, unit } => Held::Duration { value: *value, unit: *unit },
            Self::TimestampTzRange(period) => Held::TimestampTzRange { lower: period.lower(), upper: period.upper() },
            _ => unreachable!("held selected a different value family"),
        }
    }

    #[allow(clippy::unreachable, reason = "The exhaustive match in held selects only this family.")]
    fn held_interval(&self) -> Held<'_> {
        match self {
            Self::IntervalYearMonth(months) => Held::IntervalYearMonth(*months),
            Self::IntervalDayTime { days, milliseconds } => Held::IntervalDayTime { days: *days, millis: *milliseconds },
            Self::IntervalMonthDayNano { months, days, nanoseconds } =>
                Held::IntervalMonthDayNano { months: *months, days: *days, nanos: *nanoseconds },
            Self::IntervalMonthDayMicro { months, days, nanoseconds } =>
                Held::IntervalMonthDayMicro { months: *months, days: *days, nanos: *nanoseconds },
            _ => unreachable!("held selected a different value family"),
        }
    }

    #[allow(clippy::unreachable, reason = "The exhaustive match in held selects only this family.")]
    fn held_collection(&self) -> Held<'_> {
        match self {
            Self::List(values) => Held::List(values.len() as u64),
            Self::FixedSizeList(values) => Held::FixedSizeList(values.len() as u64),
            Self::Set(values) => Held::Set(values.len() as u64),
            Self::Map { entries, sorted } => Held::Map { sorted: *sorted, entries: entries.len() as u64 },
            Self::Struct(fields) => Held::Struct(fields.len() as u64),
            _ => unreachable!("held selected a different value family"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ordered::StructFields;

    #[test]
    fn a_record_keeps_its_name_and_nested_map_members_before_their_parents() {
        let map = Value::Map {
            entries: vec![(Value::I16(-3), Value::Set(vec![Value::U8(7)]))],
            sorted: false,
        };
        let value = Value::Struct(StructFields::from([("items".to_owned(), map)]));
        let flat = Flattened::of(&value);
        let (nodes, root) = flat.nodes();
        let [name, key, item, set, map, record] = nodes.as_slice() else { panic!("expected six nodes") };
        assert_eq!(root, 5);
        assert!(matches!(name.head, Held::Utf8(bytes) if bytes == b"items"));
        assert!(matches!(key.head, Held::Signed { bits: 16, value: -3 }));
        assert!(matches!(item.head, Held::Unsigned { bits: 8, value: 7 }));
        assert!(name.members.is_empty() && key.members.is_empty() && item.members.is_empty());
        assert_eq!(set.members, [2]);
        assert_eq!(map.members, [1, 3]);
        assert_eq!(record.members, [0, 4]);
    }
}
