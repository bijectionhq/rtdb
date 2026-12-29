//! The recursive cell representation shared by scalar, list and calendar conversions.

use serde::{Deserialize, Serialize};
use rtdb_value::error::Result;
use crate::{
    calendar::CalendarDate, coercion::{Entering, refusal}, decimal_text::DecimalValue, id::Keyword,
    logical::TimeUnit, ordered::StructFields, period_relation::Period,
};
#[cfg(feature = "arrow")]
use std::sync::Arc;
#[cfg(feature = "arrow")]
use arrow_array::{ArrayRef, Float32Array, Float64Array, UnionArray};
#[cfg(feature = "arrow")]
use arrow_schema::Field;
#[cfg(feature = "arrow")]
use crate::logical::ScalarType;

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
    FixedSizeList(ListValue), TimestampTzRange(Period),
    Struct(StructFields<Value>),
}

#[derive(Clone)]
pub struct ListValue(pub(crate) Storage);

#[derive(Clone, Debug)]
pub(crate) enum Storage {
    Values(Vec<Value>),
    #[cfg(feature = "arrow")]
    F32(Arc<Float32Array>),
    #[cfg(feature = "arrow")]
    F64(Arc<Float64Array>),
    #[cfg(feature = "arrow")]
    Union(Arc<UnionArray>),
    #[cfg(feature = "arrow")]
    Numeric(NumericList),
    #[cfg(feature = "arrow")]
    Scalars(ScalarList),
    TimeBins(TimeBins),
}

/// Fixed-width bins over a half-open range of UTC instants. A bin starts and ends at a whole microsecond. A bound of the
/// range is a microsecond and the nanoseconds past it.
#[derive(Clone, Copy, Debug)]
pub struct TimeBins {
    pub(crate) lower: i64,
    pub(crate) upper: i64,
    pub(crate) first: i64,
    pub(crate) width: i64,
    pub(crate) length: u32,
    pub(crate) past_lower: u16,
    pub(crate) past_upper: u16,
}

#[cfg(feature = "arrow")]
#[derive(Clone, Debug)]
pub struct NumericList {
    pub(crate) field: Arc<Field>,
    pub(crate) array: ArrayRef,
}

#[cfg(feature = "arrow")]
#[derive(Clone, Debug)]
pub struct ScalarList {
    pub(crate) field: Arc<Field>,
    pub(crate) array: ArrayRef,
    pub(crate) scalar: Option<ScalarType>,
}

impl Value {
    /// A timestamp. A local one outside the calendar is refused.
    pub fn timestamp(value: i64, unit: TimeUnit, timezone: Option<String>) -> Result<Self> {
        judge_local(value, unit, timezone.as_deref())?;
        Ok(Self::Timestamp { value, unit, timezone })
    }

    /// A timestamp in a zone. An instant is never refused here: the count alone names it.
    pub fn instant(value: i64, unit: TimeUnit, zone: impl rtdb_value::error::Wording) -> Self {
        Self::Timestamp { value, unit, timezone: Some(zone.worded()) }
    }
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
