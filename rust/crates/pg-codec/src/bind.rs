use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryArray, Date32Array, DurationMicrosecondArray, FixedSizeListArray,
    Float32Array, Float64Array, IntervalMonthDayNanoArray, IntervalYearMonthArray, NullArray,
    Time64NanosecondArray, TimestampMicrosecondArray, builder::FixedSizeBinaryBuilder,
};
use arrow_buffer::IntervalMonthDayNano;
use arrow_schema::{DataType, Field};
use rtdb_value::{error::{Anomaly, Result}, logical::{LogicalType, ScalarType}};
use rtdb_value::{calendar::CivilDate, temporal_text::iso_interval};

use crate::{
    Format, PgType,
    binary::{Input, read_fixed},
    errors::{DATE_OUT_OF_RANGE, iso_refused},
    invalid, text,
};

#[path = "bind_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod bind_step;
use bind_step::{Clock, Plain, Reader, Stamp};

/// The array of one row that a parameter binds, where its type has a reader of its own.
pub(super) fn read_scalar(
    name: &str,
    ty: PgType,
    format: Format,
    bytes: &[u8],
) -> Result<Option<(Field, ArrayRef)>> {
    match bind_step::reader_of(ty, format == Format::Text) {
        Reader::Text(plain) => read_plain(plain, utf8(bytes)?).map(|array| Some(present(name, array))),
        Reader::Clock(clock) => read_clock(clock, format, bytes).map(|array| Some(present(name, array))),
        Reader::Uuid => read_uuid(name, format, bytes).map(Some),
        Reader::Interval => read_interval(name, format, bytes).map(Some),
        Reader::Period => read_period(name, utf8(bytes)?).map(Some),
        Reader::Common => Ok(None),
    }
}

fn utf8(bytes: &[u8]) -> Result<&str> { std::str::from_utf8(bytes).map_err(invalid) }

fn present(name: &str, array: ArrayRef) -> (Field, ArrayRef) {
    (Field::new(name, array.data_type().clone(), false), array)
}

fn read_plain(plain: Plain, text: &str) -> Result<ArrayRef> {
    let array: ArrayRef = match plain {
        Plain::Bytes => Arc::new(BinaryArray::from_vec(vec![text::bytea(text)?.as_ref()])),
        Plain::Real => Arc::new(Float32Array::from(vec![float32(text)?])),
        Plain::Double => Arc::new(Float64Array::from(vec![float64(text)?])),
    };
    Ok(array)
}

fn read_clock(clock: Clock, format: Format, bytes: &[u8]) -> Result<ArrayRef> {
    let array: ArrayRef = match clock {
        Clock::Date => Arc::new(Date32Array::from(vec![read_day(format, bytes)?])),
        Clock::Time => Arc::new(Time64NanosecondArray::from(vec![read_time(format, bytes)?])),
        Clock::Timestamp => read_timestamp(false, format, bytes)?,
        Clock::ZonedTimestamp => read_timestamp(true, format, bytes)?,
        Clock::Duration => Arc::new(DurationMicrosecondArray::from(vec![iso_interval::duration_micros(utf8(bytes)?).map_err(iso_refused)?])),
    };
    Ok(array)
}

fn read_day(format: Format, bytes: &[u8]) -> Result<i32> {
    match format {
        Format::Text => {
            let date = CivilDate::parse_iso(utf8(bytes)?)?;
            bind_step::column_day(date.epoch_day()).ok_or_else(|| Anomaly::from_code(
                DATE_OUT_OF_RANGE, format!("Date {date} is outside the range of its Arrow date type"),
            ))
        }
        Format::Binary => read_fixed(bytes, Input::date_days),
    }
}

fn read_time(format: Format, bytes: &[u8]) -> Result<i64> {
    match format {
        Format::Text => Ok(rtdb_value::calendar::parse_iso_local_time(utf8(bytes)?)? as i64),
        Format::Binary => read_fixed(bytes, Input::time_nanos),
    }
}

fn read_timestamp(zoned: bool, format: Format, bytes: &[u8]) -> Result<ArrayRef> {
    let (value, zone) = match bind_step::stamp_of(zoned, format == Format::Text) {
        Stamp::Unzoned => (read_local(format, bytes)?, None),
        Stamp::Utc => (read_fixed(bytes, Input::timestamp_micros)?, Some("Z".to_owned())),
        Stamp::Named => {
            let (value, zone) = text::zoned_timestamp_micros(utf8(bytes)?)?;
            (value, Some(zone))
        }
    };
    Ok(Arc::new(TimestampMicrosecondArray::from(vec![value]).with_timezone_opt(zone)))
}

fn read_local(format: Format, bytes: &[u8]) -> Result<i64> {
    match format {
        Format::Text => text::local_timestamp_micros(utf8(bytes)?),
        Format::Binary => read_fixed(bytes, Input::timestamp_micros),
    }
}

fn read_uuid(name: &str, format: Format, bytes: &[u8]) -> Result<(Field, ArrayRef)> {
    let value = match format {
        Format::Text => text::parse_uuid(utf8(bytes)?)?,
        Format::Binary => read_fixed(bytes, Input::uuid)?,
    };
    let mut builder = FixedSizeBinaryBuilder::with_capacity(1, 16);
    builder.append_value(value).map_err(invalid)?;
    let field = rtdb_columnar::to_field(name, &LogicalType::Scalar(ScalarType::Uuid))?;
    Ok((field, Arc::new(builder.finish())))
}

fn read_interval(name: &str, format: Format, bytes: &[u8]) -> Result<(Field, ArrayRef)> {
    let (months, days, nanos) = match format {
        Format::Text => iso_interval::parse(utf8(bytes)?).map_err(iso_refused)?,
        Format::Binary => read_fixed(bytes, Input::interval_parts)?,
    };
    let field = rtdb_columnar::to_field(name, &LogicalType::Scalar(text::interval_type(days, nanos)))?;
    let array: ArrayRef = match field.data_type() {
        DataType::Interval(arrow_schema::IntervalUnit::YearMonth) => Arc::new(IntervalYearMonthArray::from(vec![months])),
        _ => Arc::new(IntervalMonthDayNanoArray::from(vec![IntervalMonthDayNano::new(months, days, nanos)])),
    };
    Ok((field, array))
}

/// An empty range has no period, so it binds as a null.
fn read_period(name: &str, text: &str) -> Result<(Field, ArrayRef)> {
    let Some(period) = text::read_tstzrange(text)? else {
        return Ok((rtdb_columnar::to_field(name, &LogicalType::Null)?, Arc::new(NullArray::new(1))));
    };
    let field = text::tstzrange_field(name, false)?;
    let DataType::FixedSizeList(item, width) = field.data_type() else {
        return Err(invalid("A timestamp range needs a fixed-size list layout"));
    };
    let values = TimestampMicrosecondArray::from(vec![period.lower(), period.upper()]).with_timezone("UTC");
    let array = FixedSizeListArray::try_new(Arc::clone(item), *width, Arc::new(values), None).map_err(invalid)?;
    Ok((field, Arc::new(array)))
}

/// A REAL parameter written as text. A number outside the range of REAL is refused.
pub(super) fn float32(input: &str) -> Result<f32> {
    let real = match input.trim().parse::<f32>() {
        Ok(real) => real,
        Err(_) => text::float32(input)?,
    };
    bind_step::unless_lost(rtdb_value::numeric::text_is_lost(input, real), real).ok_or_else(||
        Anomaly::from_code(crate::errors::NUMERIC_OVERFLOW, "The value is outside the range of REAL"))
}

pub(super) fn float64(input: &str) -> Result<f64> {
    if let Ok(value) = input.trim().parse::<f64>() {
        return Ok(value);
    }
    text::float(input)
}
