//! The value of one cell, as its array holds it.
//!
//! [`read`] is the only place that goes from the kind of a column to the Rust type of its values. Every reader of a single
//! value starts here: a logical value, a hash, an entity ID and a count of bytes all read the same cell the same way. A cell of
//! the wrong array is an error and never another value.

use arrow_array::{Array, StringArray, types::*};
use arrow_buffer::{IntervalDayTime, IntervalMonthDayNano};
use rtdb_value::error::Result;

use crate::{column_type::{ColumnKind, IntervalUnit, TimeUnit}, parts::{bytes, cell, fixed_bytes, flag}};

/// What stands in a cell that is no null. Integers are told apart from counts of days or ticks, so none is taken for the
/// other.
#[derive(Clone, Copy)]
pub(crate) enum Raw<'a> {
    Bool(bool),
    I8(i8),
    I16(i16),
    I32(i32),
    I64(i64),
    U8(u8),
    U16(u16),
    U32(u32),
    U64(u64),
    F16(half::f16),
    F32(f32),
    F64(f64),
    /// Days, months, or the ticks of a time of 32 bits. The kind of the column says which.
    Count32(i32),
    /// Milliseconds of a date, or the ticks of a time, a timestamp or a duration.
    Count64(i64),
    DayTime(IntervalDayTime),
    MonthDayNano(IntervalMonthDayNano),
    /// The coefficient of a decimal in the last `width` bytes, the highest byte first. The bytes before it are zero.
    Coefficient { bytes: [u8; 32], width: usize },
    Text(&'a str),
    Bytes(&'a [u8]),
    /// The bytes of a cell whose size is that of its column.
    Fixed(&'a [u8]),
}

/// The value of a cell that is no null. `None` where the column holds no single values of ours.
pub(crate) fn read(array: &dyn Array, row: usize) -> Result<Option<(ColumnKind, Raw<'_>)>> {
    let Some(kind) = ColumnKind::of(array.data_type()) else { return Ok(None); };
    macro_rules! of {
        ($raw:ident, $ty:ty) => { Raw::$raw(cell::<$ty>(array, row)?) };
    }
    Ok(Some((kind, match kind {
        ColumnKind::Boolean => Raw::Bool(flag(array, row)?),
        ColumnKind::Int8 => of!(I8, Int8Type),
        ColumnKind::Int16 => of!(I16, Int16Type),
        ColumnKind::Int32 => of!(I32, Int32Type),
        ColumnKind::Int64 => of!(I64, Int64Type),
        ColumnKind::UInt8 => of!(U8, UInt8Type),
        ColumnKind::UInt16 => of!(U16, UInt16Type),
        ColumnKind::UInt32 => of!(U32, UInt32Type),
        ColumnKind::UInt64 => of!(U64, UInt64Type),
        ColumnKind::Float16 => of!(F16, Float16Type),
        ColumnKind::Float32 => of!(F32, Float32Type),
        ColumnKind::Float64 => of!(F64, Float64Type),
        ColumnKind::Date32 => of!(Count32, Date32Type),
        ColumnKind::Date64 => of!(Count64, Date64Type),
        ColumnKind::Time32(TimeUnit::Second) => of!(Count32, Time32SecondType),
        ColumnKind::Time32(TimeUnit::Millisecond) => of!(Count32, Time32MillisecondType),
        ColumnKind::Time64(TimeUnit::Microsecond) => of!(Count64, Time64MicrosecondType),
        ColumnKind::Time64(TimeUnit::Nanosecond) => of!(Count64, Time64NanosecondType),
        ColumnKind::Timestamp { unit: TimeUnit::Second, .. } => of!(Count64, TimestampSecondType),
        ColumnKind::Timestamp { unit: TimeUnit::Millisecond, .. } => of!(Count64, TimestampMillisecondType),
        ColumnKind::Timestamp { unit: TimeUnit::Microsecond, .. } => of!(Count64, TimestampMicrosecondType),
        ColumnKind::Timestamp { unit: TimeUnit::Nanosecond, .. } => of!(Count64, TimestampNanosecondType),
        ColumnKind::Duration(TimeUnit::Second) => of!(Count64, DurationSecondType),
        ColumnKind::Duration(TimeUnit::Millisecond) => of!(Count64, DurationMillisecondType),
        ColumnKind::Duration(TimeUnit::Microsecond) => of!(Count64, DurationMicrosecondType),
        ColumnKind::Duration(TimeUnit::Nanosecond) => of!(Count64, DurationNanosecondType),
        ColumnKind::Interval(IntervalUnit::YearMonth) => of!(Count32, IntervalYearMonthType),
        ColumnKind::Interval(IntervalUnit::DayTime) => of!(DayTime, IntervalDayTimeType),
        ColumnKind::Interval(IntervalUnit::MonthDayNano) => of!(MonthDayNano, IntervalMonthDayNanoType),
        ColumnKind::Decimal32(..) => coefficient(cell::<Decimal32Type>(array, row)?.to_be_bytes()),
        ColumnKind::Decimal64(..) => coefficient(cell::<Decimal64Type>(array, row)?.to_be_bytes()),
        ColumnKind::Decimal128(..) => coefficient(cell::<Decimal128Type>(array, row)?.to_be_bytes()),
        ColumnKind::Decimal256(..) => coefficient(cell::<Decimal256Type>(array, row)?.to_be_bytes()),
        ColumnKind::Utf8 => {
            // Judges the offsets before Arrow follows them.
            bytes::<Utf8Type>(array, row)?;
            Raw::Text(crate::parts::cast::<StringArray>(array)?.value(row))
        }
        ColumnKind::Binary => Raw::Bytes(bytes::<BinaryType>(array, row)?),
        ColumnKind::FixedSizeBinary(_) => Raw::Fixed(fixed_bytes(array, row)?),
        _ => return Ok(None),
    })))
}

fn coefficient<const WIDTH: usize>(own: [u8; WIDTH]) -> Raw<'static> {
    let mut bytes = [0; 32];
    bytes.iter_mut().rev().zip(own.iter().rev()).for_each(|(to, byte)| *to = *byte);
    Raw::Coefficient { bytes, width: WIDTH }
}

/// The double that a number is hashed and compared by. An unsigned integer counts as the signed one of its bits, as an
/// opened vector reads it.
pub(crate) trait Number { fn number(self) -> f64; }

macro_rules! numbers {
    ($($ty:ty: $value:ident => $number:expr),* $(,)?) => { $(impl Number for $ty { fn number(self) -> f64 { let $value = self; $number } })* };
}

numbers! {
    i8: value => f64::from(value),
    i16: value => f64::from(value),
    i32: value => f64::from(value),
    i64: value => value as f64,
    u8: value => f64::from(value as i8),
    u16: value => f64::from(value as i16),
    u32: value => f64::from(value as i32),
    u64: value => (value as i64) as f64,
    half::f16: value => value.to_f64(),
    f32: value => f64::from(value),
    f64: value => value,
}

impl Raw<'_> {
    /// An integer as the signed one of its bits.
    pub(crate) fn signed(self) -> Option<i64> {
        Some(match self {
            Self::I8(value) => i64::from(value),
            Self::I16(value) => i64::from(value),
            Self::I32(value) => i64::from(value),
            Self::I64(value) => value,
            Self::U8(value) => i64::from(value as i8),
            Self::U16(value) => i64::from(value as i16),
            Self::U32(value) => i64::from(value as i32),
            Self::U64(value) => value as i64,
            _ => return None,
        })
    }

    pub(crate) fn unsigned(self) -> Option<u64> {
        Some(match self {
            Self::U8(value) => u64::from(value),
            Self::U16(value) => u64::from(value),
            Self::U32(value) => u64::from(value),
            Self::U64(value) => value,
            _ => return None,
        })
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{Date32Array, Decimal32Array, Int32Array, UInt8Array};

    use super::*;

    #[test]
    fn a_count_of_days_is_no_integer_and_an_unsigned_number_reads_as_its_bits() {
        let raw = |array: &dyn Array| read(array, 0).unwrap().unwrap().1;
        assert_eq!(raw(&Int32Array::from(vec![-7])).signed(), Some(-7));
        assert_eq!(raw(&Date32Array::from(vec![-7])).signed(), None);
        let wide = UInt8Array::from(vec![200]);
        assert_eq!((raw(&wide).signed(), raw(&wide).unsigned(), 200u8.number()), (Some(-56), Some(200), -56.0));
        let Raw::Coefficient { bytes, width } = raw(&Decimal32Array::from(vec![-2])) else { panic!("a decimal has a coefficient") };
        assert_eq!((width, &bytes[28..], bytes[27]), (4, &[0xff, 0xff, 0xff, 0xfe][..], 0));
    }
}
