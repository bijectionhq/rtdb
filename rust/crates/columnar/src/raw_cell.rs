//! The cells of a column of single values, as its array holds them.
//!
//! [`Cells::open`] selects the Rust representation from the column kind. It judges the parts of
//! the array once, and [`Cells::visit`] reads any rows of it. [`read`] opens a column for one row. So a loop over a column and
//! a reader of one cell take the same step from a row to its value, and there is no second reading that could differ. A row
//! outside the column is an error, a null shows nothing of what lies under it, and neither is ever another value.

#[path = "raw_cell_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod raw_cell_step;
use raw_cell_step as step;

use arrow_array::{Array, BinaryArray, BooleanArray, FixedSizeBinaryArray, PrimitiveArray, StringArray, types::*};
use arrow_buffer::{IntervalDayTime, IntervalMonthDayNano, i256};
use rtdb_value::error::Result;

use crate::{page::{Bits, Page}, parts::{bits, bytes, cast, fixed_bytes, layout, page, valid}};
use rtdb_storage_encoding::{column_type::{ColumnKind, IntervalUnit, TimeUnit}, scalar_table::scalar_unit};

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

// Each primitive page has one reader, even where several Arrow types share its storage.
macro_rules! primitive_columns {
    ($($variant:ident($native:ty) => $raw:expr, { $($kind:pat => $arrow:ty,)+ })+) => {
        #[derive(Clone, Copy)]
        enum Rows<'a> {
            Bool(Bits<'a>, Option<Bits<'a>>),
            $($variant(Page<'a, $native>),)+
            Text(&'a StringArray),
            Bytes(&'a BinaryArray),
            Fixed(&'a FixedSizeBinaryArray),
        }

        impl<'a> Rows<'a> {
            fn open_rows(kind: ColumnKind, array: &'a dyn Array) -> Result<Option<Self>> {
                Ok(Some(match kind {
                    $($($kind => Self::$variant(page(cast::<PrimitiveArray<$arrow>>(array)?)?),)+)+
                    _ => return other_rows(kind, array),
                }))
            }

            #[inline]
            fn visit_rows<E>(
                self, rows: impl IntoIterator<Item = Option<usize>>,
                step: impl FnMut(Result<Option<Raw<'a>>>) -> std::result::Result<(), E>,
            ) -> std::result::Result<(), E> {
                match self {
                    $(Self::$variant(page) => each(rows, step, |row| Ok(page.get(row).ok_or_else(layout)?.map($raw))),)+
                    Self::Bool(bits, valid) => each(rows, step, |row| boolean(bits, valid, row)),
                    Self::Text(array) => each(rows, step, |row| binary_row(array, row, |i| text(array, i))),
                    Self::Bytes(array) => each(rows, step, |row| binary_row(array, row, |i| bytes::<BinaryType>(array, i).map(Raw::Bytes))),
                    Self::Fixed(array) => each(rows, step, |row| binary_row(array, row, |i| fixed_bytes(array, i).map(Raw::Fixed))),
                }
            }
        }
    };
}

primitive_columns! {
    I8(i8) => Raw::I8, {
        ColumnKind::Int8 => Int8Type,
    }
    I16(i16) => Raw::I16, {
        ColumnKind::Int16 => Int16Type,
    }
    I32(i32) => Raw::I32, {
        ColumnKind::Int32 => Int32Type,
    }
    I64(i64) => Raw::I64, {
        ColumnKind::Int64 => Int64Type,
    }
    U8(u8) => Raw::U8, {
        ColumnKind::UInt8 => UInt8Type,
    }
    U16(u16) => Raw::U16, {
        ColumnKind::UInt16 => UInt16Type,
    }
    U32(u32) => Raw::U32, {
        ColumnKind::UInt32 => UInt32Type,
    }
    U64(u64) => Raw::U64, {
        ColumnKind::UInt64 => UInt64Type,
    }
    F16(half::f16) => Raw::F16, {
        ColumnKind::Float16 => Float16Type,
    }
    F32(f32) => Raw::F32, {
        ColumnKind::Float32 => Float32Type,
    }
    F64(f64) => Raw::F64, {
        ColumnKind::Float64 => Float64Type,
    }
    Count32(i32) => Raw::Count32, {
        ColumnKind::Date32 => Date32Type,
        ColumnKind::Time32(TimeUnit::Second) => Time32SecondType,
        ColumnKind::Time32(TimeUnit::Millisecond) => Time32MillisecondType,
        ColumnKind::Interval(IntervalUnit::YearMonth) => IntervalYearMonthType,
    }
    Count64(i64) => Raw::Count64, {
        ColumnKind::Date64 => Date64Type,
        ColumnKind::Time64(TimeUnit::Microsecond) => Time64MicrosecondType,
        ColumnKind::Time64(TimeUnit::Nanosecond) => Time64NanosecondType,
        ColumnKind::Timestamp { unit: TimeUnit::Second, .. } => TimestampSecondType,
        ColumnKind::Timestamp { unit: TimeUnit::Millisecond, .. } => TimestampMillisecondType,
        ColumnKind::Timestamp { unit: TimeUnit::Microsecond, .. } => TimestampMicrosecondType,
        ColumnKind::Timestamp { unit: TimeUnit::Nanosecond, .. } => TimestampNanosecondType,
        ColumnKind::Duration(TimeUnit::Second) => DurationSecondType,
        ColumnKind::Duration(TimeUnit::Millisecond) => DurationMillisecondType,
        ColumnKind::Duration(TimeUnit::Microsecond) => DurationMicrosecondType,
        ColumnKind::Duration(TimeUnit::Nanosecond) => DurationNanosecondType,
    }
    DayTime(IntervalDayTime) => Raw::DayTime, {
        ColumnKind::Interval(IntervalUnit::DayTime) => IntervalDayTimeType,
    }
    MonthDayNano(IntervalMonthDayNano) => Raw::MonthDayNano, {
        ColumnKind::Interval(IntervalUnit::MonthDayNano) => IntervalMonthDayNanoType,
    }
    Decimal32(i32) => |own: i32| coefficient(own.to_be_bytes()), {
        ColumnKind::Decimal32(..) => Decimal32Type,
    }
    Decimal64(i64) => |own: i64| coefficient(own.to_be_bytes()), {
        ColumnKind::Decimal64(..) => Decimal64Type,
    }
    Decimal128(i128) => |own: i128| coefficient(own.to_be_bytes()), {
        ColumnKind::Decimal128(..) => Decimal128Type,
    }
    Decimal256(i256) => |own: i256| coefficient(own.to_be_bytes()), {
        ColumnKind::Decimal256(..) => Decimal256Type,
    }
}

fn other_rows(kind: ColumnKind, array: &dyn Array) -> Result<Option<Rows<'_>>> {
    Ok(Some(match kind {
        ColumnKind::Boolean => boolean_rows(array)?,
        ColumnKind::Utf8 => Rows::Text(cast(array)?),
        ColumnKind::Binary => Rows::Bytes(cast(array)?),
        ColumnKind::FixedSizeBinary(_) => Rows::Fixed(cast(array)?),
        _ => return Ok(None),
    }))
}

fn boolean_rows(array: &dyn Array) -> Result<Rows<'_>> {
    let array = cast::<BooleanArray>(array)?;
    Ok(Rows::Bool(bits(array.values())?, valid(array.nulls())?))
}

#[inline]
fn each<'a, E>(
    rows: impl IntoIterator<Item = Option<usize>>,
    mut step: impl FnMut(Result<Option<Raw<'a>>>) -> std::result::Result<(), E>,
    read: impl Fn(usize) -> Result<Option<Raw<'a>>>,
) -> std::result::Result<(), E> {
    for row in rows {
        step(match row { Some(i) => read(i), None => Ok(None) })?;
    }
    Ok(())
}

fn boolean<'a>(bits: Bits<'a>, valid: Option<Bits<'a>>, row: usize) -> Result<Option<Raw<'a>>> {
    let value = bits.get(row).ok_or_else(layout)?;
    let validity = match valid { Some(mask) => Some(mask.get(row).ok_or_else(layout)?), None => None };
    Ok(step::boolean_value(value, validity).map(Raw::Bool))
}

fn binary_row<'a>(
    array: &dyn Array, row: usize, read: impl FnOnce(usize) -> Result<Raw<'a>>,
) -> Result<Option<Raw<'a>>> {
    if !step::row_exists(row, array.len()) { return Err(layout()); }
    if array.is_null(row) { return Ok(None); }
    read(row).map(Some)
}

fn text(array: &StringArray, row: usize) -> Result<Raw<'_>> {
    // Judge the offsets before Arrow follows them.
    bytes::<Utf8Type>(array, row)?;
    Ok(Raw::Text(array.value(row)))
}

impl<'a> Cells<'a> {
    /// `None` where the column holds no single values of ours.
    pub fn open(array: &'a dyn Array) -> Result<Option<Self>> {
        let Some(kind) = ColumnKind::of(array.data_type()) else { return Ok(None); };
        Ok(Rows::open_rows(kind, array)?.map(|rows| Self { kind, rows }))
    }

    pub fn kind(&self) -> ColumnKind { self.kind }

    /// Tells `step` of each row in turn. Null and absent rows have no value.
    #[inline]
    pub fn visit<E>(
        &self, rows: impl IntoIterator<Item = Option<usize>>, step: impl FnMut(Result<Option<Raw<'a>>>) -> std::result::Result<(), E>,
    ) -> std::result::Result<(), E> {
        self.rows.visit_rows(rows, step)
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

impl<'a> Raw<'a> {
    /// The double that a number, a date or a time of `kind` is hashed and bounded by. Dates and times count in seconds.
    /// `scale` is that of a decimal. `None` where the value is none of these.
    pub fn as_double(self, kind: ColumnKind, scale: i32) -> Option<f64> {
        match self {
            Self::F16(value) => Some(value.to_f64()),
            Self::F32(value) => Some(f64::from(value)),
            Self::F64(value) => Some(value),
            other => other.scaled_number(kind, scale),
        }
    }

    fn scaled_number(self, kind: ColumnKind, scale: i32) -> Option<f64> {
        match self {
            Self::Coefficient { bytes, width } => {
                let digits = bytes.get(step::digits_start(bytes.len(), width)..)?;
                Some(rtdb_storage_encoding::decimal_float::decimal_bytes_to_f64(digits, scale))
            }
            Self::Count32(_) | Self::Count64(_) => self.seconds(kind),
            _ => self.signed().map(|value| value as f64),
        }
    }

    fn seconds(self, kind: ColumnKind) -> Option<f64> {
        let days = |days: i64| days.wrapping_mul(86_400) as f64;
        Some(match (self, kind) {
            (Self::Count32(count), ColumnKind::Date32) => days(i64::from(count)),
            (Self::Count64(millis), ColumnKind::Date64) => days(millis.div_euclid(rtdb_storage_encoding::calendar::MILLIS_PER_DAY)),
            _ => return self.tick_seconds(kind),
        })
    }

    fn tick_seconds(self, kind: ColumnKind) -> Option<f64> {
        let seconds = |ticks: f64, unit: TimeUnit| ticks / scalar_unit(unit).units_per_second() as f64;
        Some(match (self, kind) {
            (Self::Count32(ticks), ColumnKind::Time32(unit)) => seconds(f64::from(ticks), unit),
            (Self::Count64(ticks), ColumnKind::Time64(unit) | ColumnKind::Timestamp { unit, .. } | ColumnKind::Duration(unit)) =>
                seconds(ticks as f64, unit),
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
            _ => return self.signed_bits(),
        })
    }

    fn signed_bits(self) -> Option<i64> {
        Some(match self {
            Self::U8(value) => i64::from(step::signed_byte(value)),
            Self::U16(value) => i64::from(step::signed_short(value)),
            Self::U32(value) => i64::from(step::signed_word(value)),
            Self::U64(value) => step::signed_long(value),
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
        assert_eq!((raw(&wide).signed(), raw(&wide).unsigned(), raw(&wide).as_double(ColumnKind::UInt8, 0)), (Some(-56), Some(200), Some(-56.0)));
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
