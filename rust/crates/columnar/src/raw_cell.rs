//! The cells of a column of single values, as its array holds them.
//!
//! [`Cells::open`] is the only place that goes from the kind of a column to the Rust type of its values. It judges the parts of
//! the array once, and [`Cells::visit`] reads any rows of it. [`read`] opens a column for one row. So a loop over a column and
//! a reader of one cell take the same step from a row to its value, and there is no second reading that could differ. A row
//! outside the column is an error, a null shows nothing of what lies under it, and neither is ever another value.

use arrow_array::{Array, BinaryArray, BooleanArray, FixedSizeBinaryArray, PrimitiveArray, StringArray, types::*};
use arrow_buffer::{IntervalDayTime, IntervalMonthDayNano, i256};
use rtdb_value::error::Result;

use crate::{page::{Bits, Page}, parts::{bits, bytes, cast, fixed_bytes, layout, page, valid}};
use rtdb_value::{column_type::{ColumnKind, IntervalUnit, TimeUnit}, scalar_table::scalar_unit};

/// What stands in a cell that is no null. Integers are told apart from counts of days or ticks, so none is taken for the
/// other.
#[derive(Clone, Copy)]
pub enum Raw<'a> {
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

/// A column of single values whose parts were judged.
#[derive(Clone, Copy)]
pub struct Cells<'a> { kind: ColumnKind, rows: Rows<'a> }

/// The rows of a column by the Rust type of their values. The bytes of texts are judged row by row, so that one cell is read
/// without a look at the others.
#[derive(Clone, Copy)]
enum Rows<'a> {
    Bool(Bits<'a>, Option<Bits<'a>>),
    I8(Page<'a, i8>),
    I16(Page<'a, i16>),
    I32(Page<'a, i32>),
    I64(Page<'a, i64>),
    U8(Page<'a, u8>),
    U16(Page<'a, u16>),
    U32(Page<'a, u32>),
    U64(Page<'a, u64>),
    F16(Page<'a, half::f16>),
    F32(Page<'a, f32>),
    F64(Page<'a, f64>),
    Count32(Page<'a, i32>),
    Count64(Page<'a, i64>),
    DayTime(Page<'a, IntervalDayTime>),
    MonthDayNano(Page<'a, IntervalMonthDayNano>),
    Decimal32(Page<'a, i32>),
    Decimal64(Page<'a, i64>),
    Decimal128(Page<'a, i128>),
    Decimal256(Page<'a, i256>),
    Text(&'a StringArray),
    Bytes(&'a BinaryArray),
    Fixed(&'a FixedSizeBinaryArray),
}

impl<'a> Cells<'a> {
    /// `None` where the column holds no single values of ours.
    pub fn open(array: &'a dyn Array) -> Result<Option<Self>> {
        let Some(kind) = ColumnKind::of(array.data_type()) else { return Ok(None); };
        macro_rules! of {
            ($rows:ident, $ty:ty) => { Rows::$rows(page(cast::<PrimitiveArray<$ty>>(array)?)?) };
        }
        let rows = match kind {
            ColumnKind::Boolean => {
                let array = cast::<BooleanArray>(array)?;
                Rows::Bool(bits(array.values())?, valid(array.nulls())?)
            }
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
            ColumnKind::Decimal32(..) => of!(Decimal32, Decimal32Type),
            ColumnKind::Decimal64(..) => of!(Decimal64, Decimal64Type),
            ColumnKind::Decimal128(..) => of!(Decimal128, Decimal128Type),
            ColumnKind::Decimal256(..) => of!(Decimal256, Decimal256Type),
            ColumnKind::Utf8 => Rows::Text(cast(array)?),
            ColumnKind::Binary => Rows::Bytes(cast(array)?),
            ColumnKind::FixedSizeBinary(_) => Rows::Fixed(cast(array)?),
            _ => return Ok(None),
        };
        Ok(Some(Self { kind, rows }))
    }

    pub fn kind(&self) -> ColumnKind { self.kind }

    /// Tells `step` of each of `rows` in turn. A null, and a row that is absent, has no value.
    #[inline]
    pub fn visit<E>(
        &self, rows: impl IntoIterator<Item = Option<usize>>, mut step: impl FnMut(Result<Option<Raw<'a>>>) -> std::result::Result<(), E>,
    ) -> std::result::Result<(), E> {
        // The type of the values is asked for once, in front of the loop.
        macro_rules! each {
            ($read:expr) => {{
                let read = $read;
                for row in rows { step(match row { Some(row) => read(row), None => Ok(None) })?; }
                Ok(())
            }};
        }
        macro_rules! numbers {
            ($page:expr, $raw:expr) => { each!(|row: usize| Ok($page.get(row).ok_or_else(layout)?.map($raw))) };
        }
        macro_rules! texts {
            ($array:expr, $raw:expr) => {{
                let raw = $raw;
                each!(|row: usize| if row >= $array.len() { Err(layout()) } else if $array.is_null(row) { Ok(None) } else { raw(row).map(Some) })
            }};
        }
        match self.rows {
            Rows::Bool(bits, valid) => each!(|row: usize| {
                let value = bits.get(row).ok_or_else(layout)?;
                let shown = match valid { Some(valid) => valid.get(row).ok_or_else(layout)?, None => true };
                Ok(shown.then_some(Raw::Bool(value)))
            }),
            Rows::I8(page) => numbers!(page, Raw::I8),
            Rows::I16(page) => numbers!(page, Raw::I16),
            Rows::I32(page) => numbers!(page, Raw::I32),
            Rows::I64(page) => numbers!(page, Raw::I64),
            Rows::U8(page) => numbers!(page, Raw::U8),
            Rows::U16(page) => numbers!(page, Raw::U16),
            Rows::U32(page) => numbers!(page, Raw::U32),
            Rows::U64(page) => numbers!(page, Raw::U64),
            Rows::F16(page) => numbers!(page, Raw::F16),
            Rows::F32(page) => numbers!(page, Raw::F32),
            Rows::F64(page) => numbers!(page, Raw::F64),
            Rows::Count32(page) => numbers!(page, Raw::Count32),
            Rows::Count64(page) => numbers!(page, Raw::Count64),
            Rows::DayTime(page) => numbers!(page, Raw::DayTime),
            Rows::MonthDayNano(page) => numbers!(page, Raw::MonthDayNano),
            Rows::Decimal32(page) => numbers!(page, |own: i32| coefficient(own.to_be_bytes())),
            Rows::Decimal64(page) => numbers!(page, |own: i64| coefficient(own.to_be_bytes())),
            Rows::Decimal128(page) => numbers!(page, |own: i128| coefficient(own.to_be_bytes())),
            Rows::Decimal256(page) => numbers!(page, |own: i256| coefficient(own.to_be_bytes())),
            Rows::Text(array) => texts!(array, |row: usize| {
                // Judges the offsets before Arrow follows them.
                bytes::<Utf8Type>(array, row)?;
                Ok(Raw::Text(array.value(row)))
            }),
            Rows::Bytes(array) => texts!(array, |row: usize| bytes::<BinaryType>(array, row).map(Raw::Bytes)),
            Rows::Fixed(array) => texts!(array, |row: usize| fixed_bytes(array, row).map(Raw::Fixed)),
        }
    }

    /// The value of one row, and nothing where it is null.
    #[inline]
    pub fn get(&self, row: usize) -> Result<Option<Raw<'a>>> {
        let mut value = Ok(None);
        let Ok(()) = self.visit(std::iter::once(Some(row)), |raw| { value = raw; Ok::<_, std::convert::Infallible>(()) });
        value
    }
}

/// The value of a cell that is no null. `None` where the column holds no single values of ours.
pub(crate) fn read(array: &dyn Array, row: usize) -> Result<Option<(ColumnKind, Raw<'_>)>> {
    let Some(cells) = Cells::open(array)? else { return Ok(None); };
    Ok(Some((cells.kind, cells.get(row)?.ok_or_else(layout)?)))
}

pub(crate) fn coefficient<'a, const WIDTH: usize>(own: [u8; WIDTH]) -> Raw<'a> {
    let mut bytes = [0; 32];
    bytes.iter_mut().rev().zip(own.iter().rev()).for_each(|(to, byte)| *to = *byte);
    Raw::Coefficient { bytes, width: WIDTH }
}

/// The double that a number is hashed and compared by. An unsigned integer counts as the signed one of its bits, as an
/// opened vector reads it.
trait Number { fn number(self) -> f64; }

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

impl<'a> Raw<'a> {
    /// The double that a number, a date or a time of `kind` is hashed and bounded by. Dates and times count in seconds.
    /// `scale` is that of a decimal. `None` where the value is none of these.
    pub fn as_double(self, kind: ColumnKind, scale: i32) -> Option<f64> {
        let days = |days: i64| days.wrapping_mul(86_400) as f64;
        let seconds = |ticks: f64, unit: TimeUnit| ticks / scalar_unit(unit).units_per_second() as f64;
        Some(match (self, kind) {
            (Self::I8(value), _) => value.number(),
            (Self::I16(value), _) => value.number(),
            (Self::I32(value), _) => value.number(),
            (Self::I64(value), _) => value.number(),
            (Self::U8(value), _) => value.number(),
            (Self::U16(value), _) => value.number(),
            (Self::U32(value), _) => value.number(),
            (Self::U64(value), _) => value.number(),
            (Self::F16(value), _) => value.number(),
            (Self::F32(value), _) => value.number(),
            (Self::F64(value), _) => value.number(),
            (Self::Count32(count), ColumnKind::Date32) => days(i64::from(count)),
            (Self::Count64(millis), ColumnKind::Date64) => days(millis.div_euclid(rtdb_value::calendar::MILLIS_PER_DAY)),
            (Self::Count32(ticks), ColumnKind::Time32(unit)) => seconds(f64::from(ticks), unit),
            (Self::Count64(ticks), ColumnKind::Time64(unit) | ColumnKind::Timestamp { unit, .. } | ColumnKind::Duration(unit)) =>
                seconds(ticks as f64, unit),
            (Self::Coefficient { bytes, width }, _) => {
                let (_, digits) = bytes.split_at(bytes.len().saturating_sub(width));
                rtdb_value::decimal_float::decimal_bytes_to_f64(digits, scale)
            }
            _ => return None,
        })
    }

    /// The bytes of a text or of a binary value.
    pub fn as_bytes(self) -> Option<&'a [u8]> {
        match self {
            Self::Text(text) => Some(text.as_bytes()),
            Self::Bytes(bytes) | Self::Fixed(bytes) => Some(bytes),
            _ => None,
        }
    }

    /// An integer as the signed one of its bits.
    pub fn signed(self) -> Option<i64> {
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

    pub fn unsigned(self) -> Option<u64> {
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
        fn raw(array: &dyn Array) -> Raw<'_> { read(array, 0).unwrap().unwrap().1 }
        assert_eq!(raw(&Int32Array::from(vec![-7])).signed(), Some(-7));
        assert_eq!(raw(&Date32Array::from(vec![-7])).signed(), None);
        let wide = UInt8Array::from(vec![200]);
        assert_eq!((raw(&wide).signed(), raw(&wide).unsigned(), 200u8.number()), (Some(-56), Some(200), -56.0));
        let Raw::Coefficient { bytes, width } = raw(&Decimal32Array::from(vec![-2])) else { panic!("a decimal has a coefficient") };
        assert_eq!((width, &bytes[28..], bytes[27]), (4, &[0xff, 0xff, 0xff, 0xfe][..], 0));
    }

    #[test]
    fn what_lies_under_a_null_is_not_shown() {
        use std::sync::Arc;
        use arrow_buffer::{NullBuffer, OffsetBuffer};

        let nulls = || Some(NullBuffer::from(vec![true, false]));
        let hidden: [arrow_array::ArrayRef; 4] = [
            Arc::new(arrow_array::Float64Array::new(vec![1.0, 7.0].into(), nulls())),
            Arc::new(BooleanArray::new(vec![true, true].into(), nulls())),
            Arc::new(StringArray::new(OffsetBuffer::from_lengths([1, 1]), b"ab".to_vec().into(), nulls())),
            Arc::new(FixedSizeBinaryArray::new(1, b"ab".to_vec().into(), nulls())),
        ];
        for array in &hidden {
            let cells = Cells::open(array.as_ref()).unwrap().unwrap();
            assert!(cells.get(0).unwrap().is_some() && cells.get(1).unwrap().is_none() && cells.get(2).is_err(), "{array:?}");
            assert!(read(array.as_ref(), 1).is_err(), "{array:?}");
        }
    }
}
