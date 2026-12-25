use crate::decimal_text::DecimalValue;
use crate::ordered::StructFields;
use crate::{calendar_value::CalendarValue, numeric_list::NumericCell};
use arrow_array::Array;
use crate::{error::{Anomaly, Result}, id::{EntityId, Keyword}, list_value::{ListValue, ListView}, logical::{IntervalUnit, ListKind, LogicalType, ScalarType, TimeUnit}};
use crate::calendar::{CalendarDate, CivilDate, DateUnit};
use crate::coercion::{Entering, refusal};
use crate::{held::Held, identity::Identity, same_value::{self, HeldNode}, tree::Node};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;

/// A value of a cell, a parameter or an expression.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Value {
    Undefined, Null, Bool(bool),
    I8(i8), I16(i16), I32(i32), I64(i64),
    U8(u8), U16(u16), U32(u32), U64(u64),
    F16(u16), F32(#[serde(with = "float32_bits")] f32), F64(#[serde(with = "float64_bits")] f64),
    Utf8(String), Binary(Vec<u8>), FixedSizeBinary(Vec<u8>), Decimal(DecimalValue),
    Date(CalendarDate), DateDay(i32), DateMilli(i64),
    Time { value: i64, unit: TimeUnit, bit_width: u8 },
    /// An instant, or a local time where it has no zone. A local one lies in the calendar, so that no comparison meets one
    /// outside. Only [`Value::timestamp`] and [`Value::instant`] make it, and other crates can only read it.
    /// Code of another crate that holds a `&mut Value` could still write into the fields. None does, and none may.
    #[non_exhaustive]
    #[serde(deserialize_with = "timestamp_fields")]
    Timestamp { value: i64, unit: TimeUnit, timezone: Option<String> },
    Duration { value: i64, unit: TimeUnit },
    IntervalYearMonth(i32),
    IntervalDayTime { days: i32, milliseconds: i32 },
    IntervalMonthDayNano { months: i32, days: i32, nanoseconds: i64 },
    IntervalMonthDayMicro { months: i32, days: i32, nanoseconds: i64 },
    Keyword(Keyword), Uuid([u8; 16]), Uri(String), Oid(i32), RegClass(i32), RegProc(i32),
    List(ListValue), Set(Vec<Value>), Map { entries: Vec<(Value, Value)>, sorted: bool },
    FixedSizeList(ListValue), TimestampTzRange { lower: i64, upper: i64 },
    Struct(StructFields<Value>),
}

fn float_bound(len: usize, nulls: usize, present: &Value) -> Result<usize> {
    let absent = nulls.checked_mul(Value::Null.text_allocation_bound()?);
    let present = (len - nulls).checked_mul(present.text_allocation_bound()?);
    absent.zip(present).and_then(|(absent, present)| absent.checked_add(present)).ok_or_else(text_size_overflow)
}

/// A stored or received timestamp passes the same judge as a computed one.
fn timestamp_fields<'de, D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<(i64, TimeUnit, Option<String>), D::Error> {
    #[derive(Deserialize)]
    struct Fields { value: i64, unit: TimeUnit, timezone: Option<String> }
    let Fields { value, unit, timezone } = Fields::deserialize(deserializer)?;
    judge_local(value, unit, timezone.as_deref()).map_err(serde::de::Error::custom)?;
    Ok((value, unit, timezone))
}

fn judge_local(value: i64, unit: TimeUnit, timezone: Option<&str>) -> Result<()> {
    if timezone.is_none() && let Some(refused) = refusal(Entering::LocalTime { ticks: value, unit }) { return Err(refused.into()); }
    Ok(())
}

fn text_size_overflow() -> Anomaly {
    Anomaly::from_code(crate::errors::OVERFLOW_ERROR, "data exception - overflow error")
}

mod float32_bits {
    use serde::{Deserialize, Deserializer, Serializer};
    pub fn serialize<S: Serializer>(value: &f32, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_u32(value.to_bits())
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> std::result::Result<f32, D::Error> {
        u32::deserialize(deserializer).map(f32::from_bits)
    }
}

mod float64_bits {
    use serde::{Deserialize, Deserializer, Serializer};
    pub fn serialize<S: Serializer>(value: &f64, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_u64(value.to_bits())
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> std::result::Result<f64, D::Error> {
        u64::deserialize(deserializer).map(f64::from_bits)
    }
}

/// A node of a value for the walks of [`same_value`]: a value, or the name of a field, which is a member of its record.
enum Opened<'a> { Value(Cow<'a, Value>), Name(Cow<'a, str>) }

impl<'a> Opened<'a> {
    fn of(value: &'a Value) -> Self { Self::Value(Cow::Borrowed(value)) }

    fn at(value: &'a Value, at: usize) -> Option<Self> {
        match value {
            Value::List(values) | Value::FixedSizeList(values) => values.get(at).map(Self::Value),
            Value::Set(values) => values.get(at).map(Self::of),
            Value::Map { entries, .. } => entries.get(at / 2).map(|(key, value)| Self::of(if at % 2 == 0 { key } else { value })),
            Value::Struct(fields) => fields.get_index(at / 2)
                .map(|(name, value)| if at % 2 == 0 { Self::Name(Cow::Borrowed(name)) } else { Self::of(value) }),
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
                Value::Map { entries, .. } => 2 * entries.len(),
                Value::Struct(fields) => 2 * fields.len(),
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
    /// This value without its members, as [`identity`] reads it.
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
            Self::TimestampTzRange { lower, upper } => Held::TimestampTzRange { lower: *lower, upper: *upper },
            Self::Struct(fields) => Held::Struct(fields.len() as u64),
        }
    }

    /// Whether no expression can tell this value from `other`. `==` takes the two zeros for one value, a NaN for none, and
    /// two records with their fields in another order for one, and a cast to text writes each of these as it is. An
    /// expression that holds one of the values may stand for one that holds the other only where they are the same here.
    /// The type of a list is the join of the types of its members, however they are stored, so the members alone decide.
    pub fn is_same(&self, other: &Self) -> bool { same_value::same(&Opened::of(self), &Opened::of(other)) }

    /// Appends the bytes that identify this value: its head ([`Identity::head`]), then its members in their order.
    /// Values with the same bytes are the same ([`Self::is_same`]), also where more values follow.
    pub fn identify(&self, out: &mut Identity) { same_value::identify(&Opened::of(self), out); }

    /// A set of `members` in their order, without the later one of two that are the same ([`Self::is_same`]).
    pub fn set(members: Vec<Self>) -> Self {
        let mut held = std::collections::BTreeSet::new();
        Self::Set(members.into_iter().filter(|member| {
            let mut identity = Identity::new();
            member.identify(&mut identity);
            held.insert(identity.into_bytes())
        }).collect())
    }

    /// A timestamp. A local one outside the calendar is refused.
    pub fn timestamp(value: i64, unit: TimeUnit, timezone: Option<String>) -> Result<Self> {
        judge_local(value, unit, timezone.as_deref())?;
        Ok(Self::Timestamp { value, unit, timezone })
    }

    /// A timestamp in a zone. An instant is never refused here: the count alone names it.
    pub fn instant(value: i64, unit: TimeUnit, zone: impl Into<String>) -> Self {
        Self::Timestamp { value, unit, timezone: Some(zone.into()) }
    }

    /// Preserves calendar days and unit, using physical storage only when that representation is lossless.
    /// Wide values remain calendar objects until an explicit object or expression admission boundary.
    pub fn calendar_date(date: CivilDate, unit: DateUnit) -> Self {
        let date = CalendarDate::new(date, unit);
        crate::calendar_value::physical_value(date).unwrap_or(Self::Date(date))
    }

    /// Returns epoch days for calendar objects and physical date cells.
    /// A millisecond value resolves to the UTC calendar day containing it.
    pub fn date_days(&self) -> Option<i64> {
        match self { Self::Date(value) => Some(value.date().epoch_day()), Self::DateDay(days) => Some(i64::from(*days)), Self::DateMilli(millis) => Some(millis.div_euclid(crate::calendar::MILLIS_PER_DAY)), _ => None }
    }

    /// Admits calendar objects in a completed expression result, recursively and without allocation.
    /// Errors leave earlier siblings admitted; the caller must discard the result on failure.
    pub fn admit_expression_dates(&mut self) -> Result<()> {
        match self {
            Self::Date(value) => *self = value.expression_value()?,
            Self::List(values) | Self::FixedSizeList(values) => if let Some(values) = values.values_mut() {
                for value in values { value.admit_expression_dates()?; }
            },
            Self::Set(values) => for value in values { value.admit_expression_dates()?; },
            Self::Struct(fields) => for value in fields.values_mut() { value.admit_expression_dates()?; },
            Self::Map { entries, .. } => for (key, value) in entries { key.admit_expression_dates()?; value.admit_expression_dates()?; },
            _ => (),
        }
        Ok(())
    }

    /// Checks physical date ranges recursively at a vector object-writer boundary.
    pub fn admit_object_dates(&mut self) -> Result<()> {
        match self {
            Self::Date(value) => *self = value.object_value()?,
            Self::List(values) | Self::FixedSizeList(values) => {
                if let Some(values) = values.values_mut() { values.iter_mut().try_for_each(Self::admit_object_dates)?; }
            }
            Self::Set(values) => values.iter_mut().try_for_each(Self::admit_object_dates)?,
            Self::Struct(fields) => fields.values_mut().try_for_each(Self::admit_object_dates)?,
            Self::Map { entries, .. } => for (key, value) in entries { key.admit_object_dates()?; value.admit_object_dates()?; },
            _ => (),
        }
        Ok(())
    }

    /// Reports any calendar object still awaiting physical admission, including nested cells.
    pub fn has_calendar_object(&self) -> bool {
        match self {
            Self::Date(_) => true,
            Self::List(values) | Self::FixedSizeList(values) => matches!(values.view(), ListView::Values(values) if values.iter().any(Self::has_calendar_object)),
            Self::Set(values) => values.iter().any(Self::has_calendar_object),
            Self::Struct(fields) => fields.values().any(Self::has_calendar_object),
            Self::Map { entries, .. } => entries.iter().any(|(key,value)| key.has_calendar_object() || value.has_calendar_object()),
            _ => false,
        }
    }

    /// Charges owned payload capacities plus a conservative allowance for each B-tree node.
    /// The result excludes allocator bookkeeping and includes this value's inline storage.
    pub fn retained_bytes(&self) -> Result<usize> {
        crate::byte_sum::ByteSum::of(self.heap_bytes()?).plus(std::mem::size_of::<Self>()).bytes_or(size_overflow)
    }

    /// Bounds scratch and output for text rendering.
    pub fn text_allocation_bound(&self) -> Result<usize> {
        let base = self.retained_bytes()?.checked_mul(64).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(text_size_overflow)?;
        let extra = match self {
            Value::Uri(text) => crate::uri::UriParts::parse(text)?.ascii_allocation_bound()?,
            Value::Struct(fields) => fields.values().try_fold(0usize, |bytes, value| {
                bytes.checked_add(value.text_allocation_bound()?).ok_or_else(text_size_overflow)
            })?,
            Value::Map { entries, .. } => entries.iter().try_fold(0usize, |bytes, (key, value)| {
                bytes.checked_add(key.text_allocation_bound()?)
                    .and_then(|bytes| bytes.checked_add(value.text_allocation_bound().ok()?))
                    .ok_or_else(text_size_overflow)
            })?,
            _ => match self.list_view() {
                None => 0,
                Some(ListView::F32(values)) => float_bound(values.len(), values.null_count(), &Value::F32(0.0))?,
                Some(ListView::F64(values)) => float_bound(values.len(), values.null_count(), &Value::F64(0.0))?,
                Some(values @ (ListView::Union(_) | ListView::Numeric(_))) => {
                    (0..values.len()).try_fold(0usize, |bytes, index| {
                        let extra = match values.numeric_component(index) {
                            NumericCell::Decimal(_, params) => usize::from(params.bit_width / 8),
                            _ => 0,
                        };
                        bytes.checked_add(4096 + 64 * (std::mem::size_of::<Value>() + extra)).ok_or_else(text_size_overflow)
                    })?
                }
                Some(values) => values.iter().try_fold(0usize, |bytes, value| {
                    bytes.checked_add(value.as_ref().text_allocation_bound()?).ok_or_else(text_size_overflow)
                })?,
            },
        };
        base.checked_add(extra).ok_or_else(text_size_overflow)
    }

    pub(crate) fn heap_bytes(&self) -> Result<usize> {
        let total = match self {
            Self::Utf8(value) | Self::Uri(value) => value.capacity(),
            Self::Keyword(value) => value.retained_bytes(),
            Self::Binary(value) | Self::FixedSizeBinary(value) => value.capacity(),
            Self::Decimal(value) => value.unscaled.capacity(),
            Self::Timestamp { timezone, .. } => timezone.as_ref().map_or(0, String::capacity),
            Self::List(values) | Self::FixedSizeList(values) => values.retained_payload_bytes()?,
            Self::Set(values) => {
                let inline = values.capacity().checked_mul(std::mem::size_of::<Self>()).ok_or_else(size_overflow)?;
                values.iter().try_fold(inline, |bytes, value| bytes.checked_add(value.heap_bytes()?).ok_or_else(size_overflow))?
            }
            Self::Map { entries, .. } => {
                let inline = entries.capacity().checked_mul(std::mem::size_of::<(Self, Self)>()).ok_or_else(size_overflow)?;
                entries.iter().try_fold(inline, |bytes, (key, value)| {
                    let key_heap = key.heap_bytes()?;
                    let value_heap = value.heap_bytes()?;
                    bytes.checked_add(key_heap).and_then(|bytes| bytes.checked_add(value_heap)).ok_or_else(size_overflow)
                })?
            }
            Self::Struct(fields) => Self::document_retained_bytes(fields)?,
            _ => 0,
        };
        Ok(total)
    }

    pub fn document_retained_bytes(fields: &StructFields<Self>) -> Result<usize> {
        Self::projected_document_retained_bytes(fields, |_| true)
    }

    /// Bound a projected copy before allocation. The source table bounds the smaller map,
    /// while only selected names and values contribute heap payload.
    pub fn projected_document_retained_bytes(fields: &StructFields<Self>, keep: impl Fn(&str) -> bool) -> Result<usize> {
        let table = fields.table_bytes_bound().and_then(|bytes| bytes.checked_add(std::mem::size_of::<StructFields<Self>>())).ok_or_else(size_overflow)?;
        fields.iter().filter(|(name, _)| keep(name)).try_fold(table, |bytes, (name, value)| {
            let heap = value.heap_bytes()?;
            bytes.checked_add(name.capacity()).and_then(|bytes| bytes.checked_add(heap)).ok_or_else(size_overflow)
        })
    }

    pub fn entity_id(&self) -> Result<EntityId> {
        match self {
            Self::Utf8(value) => Ok(EntityId::String(value.clone())),
            Self::Keyword(value) => Ok(EntityId::Keyword(value.clone())),
            Self::I8(value) => Ok(EntityId::Integer(i64::from(*value))),
            Self::I16(value) => Ok(EntityId::Integer(i64::from(*value))),
            Self::I32(value) => Ok(EntityId::Integer(i64::from(*value))),
            Self::I64(value) => Ok(EntityId::Integer(*value)),
            Self::Uuid(value) => Ok(EntityId::Uuid(*value)),
            Self::Date(_) | Self::DateDay(_) | Self::DateMilli(_) => Err(Anomaly::invalid_entity_id("Invalid ID type: date")
                .with_context("type", "date".into())),
            _ => Err(Anomaly::invalid_entity_id("An ID must be a string, keyword, signed integer, or UUID")),
        }
    }

    pub fn owned_entity_id(&self) -> Result<EntityId> {
        match self {
            Self::Binary(value) => Ok(EntityId::Binary(value.clone())),
            _ => self.entity_id(),
        }
    }

    pub fn logical_type(&self) -> LogicalType {
        use ScalarType as S;
        let scalar = match self {
            Self::Undefined => return LogicalType::Nothing,
            Self::Null => return LogicalType::Null,
            Self::Bool(_) => S::Bool,
            Self::I8(_) => S::I8, Self::I16(_) => S::I16, Self::I32(_) => S::I32, Self::I64(_) => S::I64,
            Self::U8(_) => S::U8, Self::U16(_) => S::U16, Self::U32(_) => S::U32, Self::U64(_) => S::U64,
            Self::F16(_) => S::F16, Self::F32(_) => S::F32, Self::F64(_) => S::F64,
            Self::Utf8(_) => S::Utf8, Self::Binary(_) => S::Binary,
            Self::FixedSizeBinary(bytes) => S::FixedSizeBinary(i32::try_from(bytes.len()).unwrap_or(i32::MAX)),
            Self::Decimal(decimal) => S::Decimal { precision: decimal.precision, scale: decimal.scale, bit_width: decimal.bit_width },
            Self::Date(value) => match value.unit() { DateUnit::Day => S::DateDay, DateUnit::Millisecond => S::DateMilli },
            Self::DateDay(_) => S::DateDay, Self::DateMilli(_) => S::DateMilli,
            Self::Time { unit, bit_width, .. } => S::Time { unit: *unit, bit_width: *bit_width },
            Self::Timestamp { unit, timezone, .. } => S::Timestamp { unit: *unit, timezone: timezone.clone() },
            Self::Duration { unit, .. } => S::Duration(*unit),
            Self::IntervalYearMonth(_) => S::Interval(IntervalUnit::YearMonth),
            Self::IntervalDayTime { .. } => S::Interval(IntervalUnit::DayTime),
            Self::IntervalMonthDayNano { .. } => S::Interval(IntervalUnit::MonthDayNano),
            Self::IntervalMonthDayMicro { .. } => S::IntervalMonthDayMicro,
            Self::Keyword(_) => S::Keyword, Self::Uuid(_) => S::Uuid, Self::Uri(_) => S::Uri,
            Self::Oid(_) => S::Oid, Self::RegClass(_) => S::RegClass, Self::RegProc(_) => S::RegProc,
            Self::List(values) | Self::FixedSizeList(values) => return LogicalType::List {
                kind: match self {
                    Self::FixedSizeList(_) => ListKind::FixedSizeList(i32::try_from(values.len()).unwrap_or(i32::MAX)),
                    _ => ListKind::List,
                },
                element: Box::new(values.element_type()),
            },
            Self::Set(values) => {
                let types: Vec<_> = values.iter().map(Self::logical_type).collect();
                return LogicalType::List { kind: ListKind::Set, element: Box::new(LogicalType::join_all(&types)) };
            }
            Self::Map { entries, sorted } => {
                let keys: Vec<_> = entries.iter().map(|(key, _)| key.logical_type()).collect();
                let values: Vec<_> = entries.iter().map(|(_, value)| value.logical_type()).collect();
                let element = LogicalType::Struct(StructFields::from([
                    ("key".to_owned(), LogicalType::join_all(&keys)),
                    ("value".to_owned(), LogicalType::join_all(&values)),
                ]));
                return LogicalType::List { kind: ListKind::Map { sorted: *sorted }, element: Box::new(element) };
            }
            Self::TimestampTzRange { .. } => {
                return LogicalType::List { kind: ListKind::TimestampTzRange,
                    element: Box::new(LogicalType::Scalar(S::Timestamp { unit: TimeUnit::Microsecond, timezone: Some("UTC".to_owned()) })) };
            }
            Self::Struct(fields) => return LogicalType::Struct(fields.iter().map(|(name, value)| (name.clone(), value.logical_type())).collect()),
        };
        LogicalType::Scalar(scalar)
    }

    pub fn list(values: Vec<Value>) -> Self { Self::List(values.into()) }

    pub fn list_view(&self) -> Option<ListView<'_>> {
        match self {
            Self::Set(values) => Some(ListView::Values(values)),
            Self::List(values) | Self::FixedSizeList(values) => Some(values.view()),
            _ => None,
        }
    }

    pub fn field(&self, name: &str) -> Option<&Self> {
        match self { Self::Struct(fields) => fields.get(name), _ => None }
    }

    pub fn is_null(&self) -> bool { matches!(self, Self::Null) }
}

fn size_overflow() -> Anomaly { Anomaly::from_code(crate::errors::VALUE_SIZE_OVERFLOW, "Retained value memory exceeds usize") }

pub use crate::float_order::cmp_f64 as float_order;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_allocation_bound_covers_nested_structs() {
        let nested = Value::Struct(StructFields::from([("raw".into(), Value::Binary(vec![0; 9]))]));
        assert!(nested.text_allocation_bound().unwrap() > 4096);
    }

    #[test]
    fn values_that_a_cast_writes_apart_are_not_the_same() {
        let record = |names: [&str; 2]| Value::Struct(StructFields::from(names.map(|name| (name.to_string(), Value::I64(1)))));
        for (first, second) in [
            (Value::F64(0.0), Value::F64(-0.0)), (Value::F32(0.0), Value::F32(-0.0)),
            (Value::Set(vec![Value::F64(0.0)]), Value::Set(vec![Value::F64(-0.0)])),
            (Value::List(vec![Value::F64(0.0)].into()), Value::List(vec![Value::F64(-0.0)].into())),
            (record(["a", "b"]), record(["b", "a"])),
        ] {
            assert!(first == second && !first.is_same(&second));
            assert!(identified(&first) != identified(&second) && identified(&first) == identified(&first.clone()));
            assert!(first.is_same(&first.clone()) && second.is_same(&second.clone()));
        }
        let nan = Value::F64(f64::NAN);
        assert!(nan != nan.clone() && nan.is_same(&nan.clone()));
        assert!(!Value::I64(0).is_same(&Value::F64(0.0)));
        assert_eq!(identified(&nan), identified(&nan.clone()));
    }

    #[test]
    fn a_set_holds_no_member_twice() {
        let (one, nan) = (Value::I64(1), Value::F64(f64::NAN));
        let members = vec![one.clone(), nan.clone(), Value::F64(0.0), one.clone(), Value::F64(-0.0), nan.clone(), Value::I32(1), Value::Null, Value::Null];
        let Value::Set(held) = Value::set(members) else { panic!("a set") };
        let expected = [one, nan, Value::F64(0.0), Value::F64(-0.0), Value::I32(1), Value::Null];
        assert!(held.len() == expected.len() && held.iter().zip(&expected).all(|(held, expected)| held.is_same(expected)));
    }

    fn identified(value: &Value) -> Vec<u8> {
        let mut out = Identity::new();
        value.identify(&mut out);
        out.into_bytes()
    }

    #[test]
    fn values_share_their_bytes_only_where_they_are_the_same() {
        let decimal = |coefficient: i128, scale| Value::Decimal(DecimalValue::new(coefficient.to_be_bytes().to_vec(), 10, scale, 128).unwrap());
        let at = |unit, value, zone: Option<&str>| Value::timestamp(value, unit, zone.map(str::to_owned)).unwrap();
        let values = [
            Value::Undefined, Value::Null, Value::Bool(false), Value::I8(1), Value::I64(1), Value::U8(1), Value::U64(1), Value::F64(1.0),
            Value::F32(1.0), Value::F64(0.0), Value::F64(-0.0), Value::F64(f64::NAN), Value::F64(-f64::NAN),
            Value::Utf8("a".into()), Value::Uri("a".into()), Value::Binary(b"a".to_vec()), Value::FixedSizeBinary(b"a".to_vec()),
            decimal(10, 1), decimal(100, 2), Value::DateDay(1), Value::DateMilli(86_400_000), Value::Oid(1), Value::RegClass(1),
            at(TimeUnit::Second, 1, None), at(TimeUnit::Second, 1, Some("")), at(TimeUnit::Second, 1, Some("UTC")), at(TimeUnit::Millisecond, 1_000, Some("UTC")),
            Value::list(vec![]), Value::FixedSizeList(vec![].into()), Value::Set(vec![]),
            Value::list(vec![Value::I64(1), Value::I64(2)]), Value::list(vec![Value::list(vec![Value::I64(1)]), Value::I64(2)]),
            Value::Struct(StructFields::from([("a".into(), Value::I64(1))])), Value::Struct(StructFields::from([("b".into(), Value::I64(1))])),
            Value::Map { entries: vec![(Value::I64(1), Value::I64(2))], sorted: false }, Value::Map { entries: vec![(Value::I64(1), Value::I64(2))], sorted: true },
        ];
        for (index, first) in values.iter().enumerate() {
            for (other, second) in values.iter().enumerate() {
                assert_eq!(first.is_same(second), index == other, "{first:?} and {second:?}");
                assert_eq!(identified(first) == identified(second), index == other, "{first:?} and {second:?}");
            }
        }
    }
}
