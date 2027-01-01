#[path = "scalar_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod scalar_step;

use arrow_array::{
    cast::AsArray,
    types::{
        Date32Type, Date64Type, DurationMicrosecondType, DurationMillisecondType,
        DurationNanosecondType, DurationSecondType, Int8Type, Int16Type, Int32Type, Int64Type,
        IntervalDayTimeType, IntervalMonthDayNanoType, IntervalYearMonthType,
        Time32MillisecondType, Time32SecondType, Time64MicrosecondType, Time64NanosecondType,
        TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
        TimestampSecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
    },
};
use arrow_schema::{
    DataType, IntervalUnit,
    TimeUnit::{Microsecond, Millisecond, Nanosecond, Second},
};

use super::{
    ArrowCell, Format, PgType, SessionEnvironment, TemporalText, TextDialect, Write, date_binary,
    nanos, time_binary, unsupported,
    write_bytes, write_range, write_timestamp,
};

use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{logical::TimeUnit, period_relation::Period}};

pub(in crate::codec) enum TemporalTags {
    Json,
    Transit,
}

enum Temporal<'a> {
    Date(i64),
    Time(i128),
    Timestamp(i64, TimeUnit, Option<&'a str>),
    Duration(i128),
    Interval(i32, i32, i64),
}

impl<'a> Temporal<'a> {
    fn read(ArrowCell { field, array, row }: ArrowCell<'a>) -> Option<Self> {
        macro_rules! get {
            ($ty:ty) => {
                array.as_primitive::<$ty>().value(row)
            };
        }
        Some(match field.data_type() {
            DataType::Date32 => Self::Date(i64::from(get!(Date32Type))),
            DataType::Date64 => {
                Self::Date(get!(Date64Type).div_euclid(rtdb_storage_encoding::calendar::MILLIS_PER_DAY))
            }
            DataType::Time32(Second) => Self::Time(scalar_step::seconds(get!(Time32SecondType))),
            DataType::Time32(Millisecond) => Self::Time(scalar_step::millis(get!(Time32MillisecondType))),
            DataType::Time64(Microsecond) => Self::Time(scalar_step::micros(get!(Time64MicrosecondType))),
            DataType::Time64(Nanosecond) => Self::Time(i128::from(get!(Time64NanosecondType))),
            _ => return Self::read_span(ArrowCell { field, array, row }),
        })
    }

    fn read_span(ArrowCell { field, array, row }: ArrowCell<'a>) -> Option<Self> {
        macro_rules! get {
            ($ty:ty) => {
                array.as_primitive::<$ty>().value(row)
            };
        }
        Some(match field.data_type() {
            DataType::Timestamp(unit, zone) => {
                let (value, unit) = match unit {
                    Second => (get!(TimestampSecondType), TimeUnit::Second),
                    Millisecond => (get!(TimestampMillisecondType), TimeUnit::Millisecond),
                    Microsecond => (get!(TimestampMicrosecondType), TimeUnit::Microsecond),
                    Nanosecond => (get!(TimestampNanosecondType), TimeUnit::Nanosecond),
                };
                Self::Timestamp(value, unit, zone.as_deref())
            }
            DataType::Duration(unit) => {
                let (value, unit) = duration_ticks(array, row, unit);
                Self::Duration(nanos(value, unit))
            }
            _ => return Self::read_interval(ArrowCell { field, array, row }),
        })
    }

    fn read_interval(ArrowCell { field, array, row }: ArrowCell<'a>) -> Option<Self> {
        Some(match field.data_type() {
            DataType::Interval(IntervalUnit::YearMonth) => {
                Self::Interval(array.as_primitive::<IntervalYearMonthType>().value(row), 0, 0)
            }
            DataType::Interval(IntervalUnit::DayTime) => {
                let value = array.as_primitive::<IntervalDayTimeType>().value(row);
                Self::Interval(0, value.days, scalar_step::interval_nanos(value.milliseconds))
            }
            DataType::Interval(IntervalUnit::MonthDayNano) => {
                let value = array.as_primitive::<IntervalMonthDayNanoType>().value(row);
                Self::Interval(value.months, value.days, value.nanoseconds)
            }
            _ => return None,
        })
    }

    fn text(self, tags: TemporalTags) -> Result<(&'static str, TemporalText<'a>)> {
        let tag = |json: &'static str, transit: &'static str| match tags {
            TemporalTags::Json => json,
            TemporalTags::Transit => transit,
        };
        Ok(match self {
            Self::Date(days) => (tag("xt:date", "time/date"), TemporalText::date(days)?),
            Self::Time(value) => (tag("xt:time", "time/time"), TemporalText::time(value, TextDialect::Iso8601)?),
            Self::Timestamp(value, unit, zone) => (
                scalar_step::timestamp_tag(
                    zone.is_some(),
                    tag("xt:timestamp", "time/date-time"),
                    tag("xt:timestamptz", "time/zoned-date-time"),
                ),
                TemporalText::timestamp(value, unit, zone, TextDialect::Iso8601)?,
            ),
            Self::Duration(value) => (tag("xt:duration", "time/duration"), TemporalText::duration(value)?),
            Self::Interval(months, days, nanos) => {
                (tag("xt:interval", "xtdb/interval"), TemporalText::interval(months, days, nanos)?)
            }
        })
    }
}

fn duration_ticks(array: &dyn arrow_array::Array, row: usize, unit: &arrow_schema::TimeUnit) -> (i64, TimeUnit) {
    match unit {
        Second => (array.as_primitive::<DurationSecondType>().value(row), TimeUnit::Second),
        Millisecond => (array.as_primitive::<DurationMillisecondType>().value(row), TimeUnit::Millisecond),
        Microsecond => (array.as_primitive::<DurationMicrosecondType>().value(row), TimeUnit::Microsecond),
        Nanosecond => (array.as_primitive::<DurationNanosecondType>().value(row), TimeUnit::Nanosecond),
    }
}

pub(in crate::codec) fn temporal_text<'a>(
    cell: ArrowCell<'a>, tags: TemporalTags,
) -> Result<Option<(&'static str, TemporalText<'a>)>> {
    Temporal::read(cell).map(|value| value.text(tags)).transpose()
}

pub(super) fn write_scalar(
    ty: PgType,
    format: Format,
    cell: ArrowCell<'_>,
    environment: &SessionEnvironment,
    output: &mut impl Write,
) -> Result<bool> {
    match Temporal::read(cell) {
        Some(value) => write_temporal(ty, format, cell, value, environment, output),
        None => write_other(ty, cell, output),
    }
}

fn write_temporal(
    ty: PgType, format: Format, cell: ArrowCell<'_>, value: Temporal<'_>, environment: &SessionEnvironment, output: &mut impl Write,
) -> Result<bool> {
    match (ty, value) {
        (PgType::Timestamp | PgType::TimestampTz, Temporal::Timestamp(value, unit, zone)) => {
            write_timestamp(format, value, unit, zone, ty == PgType::TimestampTz, environment, output)?
        }
        (PgType::Date, Temporal::Date(days)) => write_date(format, days, output)?,
        (PgType::Time, Temporal::Time(value)) => write_time(format, value, output)?,
        (PgType::Interval, Temporal::Interval(months, days, nanos)) => {
            TemporalText::interval(months, days, scalar_step::whole_micros(nanos))?.write_to(output)?
        }
        (PgType::Duration, Temporal::Duration(value)) => {
            if format == Format::Binary { return Err(unsupported(ty, "binary writer")); }
            TemporalText::duration(value)?.write_to(output)?
        }
        _ => return write_other(ty, cell, output),
    }
    Ok(true)
}

fn write_date(format: Format, days: i64, output: &mut impl Write) -> Result<()> {
    if format == Format::Binary {
        write_bytes(output, &date_binary(days)?)
    } else {
        TemporalText::date(days)?.write_to(output)
    }
}

fn write_time(format: Format, value: i128, output: &mut impl Write) -> Result<()> {
    if format == Format::Binary {
        write_bytes(output, &time_binary(value)?)
    } else {
        TemporalText::time(value, TextDialect::SpaceSeparated)?.write_to(output)
    }
}

fn write_other(ty: PgType, cell: ArrowCell<'_>, output: &mut impl Write) -> Result<bool> {
    match ty {
        PgType::TsTzRange if cell.field.extension_type_name() == Some(rtdb_storage_encoding::extension::ExtensionType::TimestampTzRange.name()) => {
            let Some(period) = range_bounds(cell)? else {
                return Ok(false);
            };
            write_range(period, output)?;
        }
        PgType::Oid | PgType::RegClass | PgType::RegProc
            if cell.field.data_type() == &DataType::Int32 =>
        {
            let number = scalar_step::oid(cell.array.as_primitive::<Int32Type>().value(cell.row));
            write!(output, "{number}").map_err(super::write_error)?;
        }
        _ => return Ok(false),
    }
    Ok(true)
}

pub(super) fn range_bounds(cell: ArrowCell<'_>) -> Result<Option<Period>> {
    let invalid = |why| Anomaly::from_code(rtdb_columnar::errors::TIMESTAMP_RANGE, why);
    let Some(mut bounds) = cell.sequence() else {
        return Ok(None);
    };
    let (Some(lower), Some(upper), None) = (bounds.next(), bounds.next(), bounds.next()) else {
        return Ok(None);
    };
    match scalar_step::bounds(timestamp_bound(lower)?, timestamp_bound(upper)?) {
        Some(Ok((lower, upper))) => match Period::new(Some(lower), Some(upper)) {
            None => Err(invalid("Timestamp range must start before it ends")),
            period => Ok(period),
        },
        Some(Err(())) => Err(invalid("Timestamp range requires two non-null timestamps")),
        None => Ok(None),
    }
}

fn timestamp_bound(bound: ArrowCell<'_>) -> Result<Option<Option<i64>>> {
    let bound = bound.physical()?;
    Ok(if bound.is_null()? {
        Some(None)
    } else if let Some(Temporal::Timestamp(value, _, _)) = Temporal::read(bound) {
        Some(Some(value))
    } else {
        None
    })
}

pub(super) fn json_integer(cell: ArrowCell<'_>) -> Option<i128> {
    let ArrowCell { field, array, row } = cell;
    Some(match field.data_type() {
        DataType::Int8 => array.as_primitive::<Int8Type>().value(row).into(),
        DataType::Int16 => array.as_primitive::<Int16Type>().value(row).into(),
        DataType::Int32 if scalar_step::plain_integer(field.extension_type_name().is_some()) => {
            array.as_primitive::<Int32Type>().value(row).into()
        }
        DataType::Int64 => array.as_primitive::<Int64Type>().value(row).into(),
        _ => return unsigned_integer(cell),
    })
}

fn unsigned_integer(ArrowCell { field, array, row }: ArrowCell<'_>) -> Option<i128> {
    Some(match field.data_type() {
        DataType::UInt8 => array.as_primitive::<UInt8Type>().value(row).into(),
        DataType::UInt16 => array.as_primitive::<UInt16Type>().value(row).into(),
        DataType::UInt32 => array.as_primitive::<UInt32Type>().value(row).into(),
        DataType::UInt64 => array.as_primitive::<UInt64Type>().value(row).into(),
        _ => return None,
    })
}
