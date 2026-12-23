//! Temporal and clock scalar callables (Pass I §3.2, X1f/X1f').
//!
//! `CURRENT_TIMESTAMP`, `CURRENT_DATE`, `CURRENT_TIME`, `LOCALDATE`, `LOCALTIME`, `LOCALTIMESTAMP`,
//! and `CURRENT_TIMEZONE` are `Volatility::Stable`, reading `ctx.statement_instant` and `ctx.timezone`.

use rtdb_value::{
    bin_start::bin_start,
    calendar::{CivilDate, CivilDateTime, DateUnit, age::{Age, Apart, age}},
    cut_tick::{Cut, cut_tick},
    decimal_text::DecimalValue,
    division::{self, Refusal},
    error::{Anomaly, Result},
    errors::OVERFLOW_ERROR,
    logical::{IntervalUnit, LogicalType, ScalarType, TimeUnit},
    numeric::integer,
    value::Value,
    zone::ZoneId,
};

use crate::catalog::{Body, ComputeOverload, FunctionDef, Nameable, Params, ResultRule, ScalarId, TypePattern};
use crate::context::EvalContext;
use crate::kernel::{Kernel, RowFn};
use crate::volatility::Volatility;

fn is_null(v: &Value) -> bool {
    matches!(v, Value::Null | Value::Undefined)
}

fn time_err(msg: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, msg)
}

fn overflow() -> Anomaly {
    Anomaly::from_code(OVERFLOW_ERROR, "data exception - overflow error")
}

/// Clock results use the smallest Arrow unit that can carry the declared precision.
pub fn clock_unit(precision: u32) -> TimeUnit {
    match precision {
        0 => TimeUnit::Second,
        1..=3 => TimeUnit::Millisecond,
        4..=6 => TimeUnit::Microsecond,
        _ => TimeUnit::Nanosecond,
    }
}

fn clock_precision(args: &[Value]) -> Result<u32> {
    let Some(value) = args.first() else { return Ok(6); };
    let precision = integer(value).and_then(|value| i64::try_from(value).ok())
        .ok_or_else(|| time_err("Clock precision requires an integer"))?;
    crate::fractional_precision(precision, false)
}

fn clock_ticks(seconds: i64, nanos: u32, precision: u32) -> Result<(i64, TimeUnit)> {
    let unit = clock_unit(precision);
    let per_second = unit.units_per_second();
    let quantum = (per_second / 10i64.pow(precision)).max(1);
    let subsecond = i64::from(nanos) / (1_000_000_000 / per_second) / quantum * quantum;
    let value = seconds.checked_mul(per_second)
        .and_then(|value| value.checked_add(subsecond)).ok_or_else(overflow)?;
    Ok((value, unit))
}

fn eval_current_timestamp(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let instant = ctx.statement_instant.as_instant();
    let (value, unit) = clock_ticks(instant.seconds(), instant.nanos(), clock_precision(args)?)?;
    Ok(Value::Timestamp { value, unit, timezone: Some(ctx.timezone.to_string()) })
}

fn eval_current_date(_args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let local = ctx.timezone.local_datetime(ctx.statement_instant.as_instant())?;
    Ok(Value::calendar_date(local.date(), DateUnit::Day))
}

fn clock_time(seconds: i64, nanos: u32, args: &[Value]) -> Result<Value> {
    let (value, unit) = clock_ticks(seconds, nanos, clock_precision(args)?)?;
    let bit_width = if matches!(unit, TimeUnit::Second | TimeUnit::Millisecond) { 32 } else { 64 };
    Ok(Value::Time { value, unit, bit_width })
}

fn eval_current_time(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let utc = ctx.statement_instant.as_instant();
    clock_time(utc.seconds().rem_euclid(86_400), utc.nanos(), args)
}

fn eval_local_time(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let local = ctx.timezone.local_datetime(ctx.statement_instant.as_instant())?;
    clock_time(i64::from(local.second_of_day()), local.nano(), args)
}

fn eval_local_timestamp(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let local = ctx.timezone.local_datetime(ctx.statement_instant.as_instant())?;
    let (value, unit) = clock_ticks(local.epoch_second(), local.nano(), clock_precision(args)?)?;
    Ok(Value::Timestamp { value, unit, timezone: None })
}

fn eval_current_timezone(_args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Utf8(ctx.timezone.to_string()))
}

fn to_civil_datetime(value: &Value, zone: ZoneId) -> Result<(CivilDateTime, Option<i32>)> {
    match value {
        Value::Date(_) | Value::DateDay(_) | Value::DateMilli(_) => {
            let days = value.date_days().ok_or_else(|| time_err("Invalid date value"))?;
            Ok((CivilDateTime::midnight(CivilDate::from_epoch_day(days)?), None))
        }
        Value::Timestamp { value: ticks, unit, timezone } => {
            let per_sec = unit.units_per_second();
            let secs = ticks.div_euclid(per_sec);
            let nanos = (ticks.rem_euclid(per_sec) * (1_000_000_000 / per_sec)) as u32;
            if timezone.is_some() {
                let offset = zone.offset_at(secs)?.seconds();
                let local = secs.checked_add(i64::from(offset)).ok_or_else(overflow)?;
                Ok((CivilDateTime::from_epoch_second(local, nanos)?, Some(offset)))
            } else {
                Ok((CivilDateTime::from_epoch_second(secs, nanos)?, None))
            }
        }
        _ => Err(time_err("Expected date or timestamp value")),
    }
}

/// The digits of a second that a value of this type holds.
fn fraction_digits(ty: &LogicalType) -> i32 {
    match ty {
        LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Millisecond, .. }) => 3,
        LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, .. }) => 6,
        LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Nanosecond, .. }) => 9,
        _ => 0,
    }
}

/// A decimal of seconds with `whole` digits before the point and those of a microsecond, or of a nanosecond where the
/// source has them.
fn seconds_type(args: &[LogicalType], whole: fn(i32) -> i32) -> Result<LogicalType> {
    let source = super::operand(args, 0)?;
    if matches!(source, LogicalType::Null | LogicalType::Nothing) { return Ok(source.clone()); }
    let bare = match source {
        LogicalType::Maybe(inner) => inner.as_ref(),
        bare => bare,
    };
    let digits = fraction_digits(bare);
    let scale = digits.max(6);
    let result = LogicalType::Scalar(ScalarType::Decimal { precision: whole(digits) + scale, scale, bit_width: 128 });
    Ok(if source.nullable() { result.maybe() } else { result })
}

fn second_type(args: &[LogicalType]) -> Result<LogicalType> { seconds_type(args, |_| 2) }

/// 19 digits hold every 64-bit count of ticks.
fn epoch_type(args: &[LogicalType]) -> Result<LogicalType> { seconds_type(args, |digits| 19 - digits) }

/// `ticks`, each a second divided by ten to the power `digits`, as a decimal of the type `ty`.
fn seconds_value(ticks: i128, digits: i32, ty: LogicalType) -> Result<Value> {
    let LogicalType::Scalar(ScalarType::Decimal { precision, scale, bit_width }) = ty else {
        return Err(time_err("EXTRACT expects a date or a timestamp"));
    };
    let coefficient = ticks * 10_i128.pow((scale - digits).unsigned_abs());
    DecimalValue::new(coefficient.to_be_bytes().to_vec(), precision, scale, bit_width).map(Value::Decimal)
}

/// SQL EXTRACT(SECOND ...): the second of the minute with its fraction.
fn eval_sql_second(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [source] = args else { return Err(time_err("EXTRACT expects 1 source")); };
    if is_null(source) { return Ok(Value::Null); }
    let zone = match source {
        Value::Timestamp { timezone: Some(zone), .. } => ZoneId::parse(zone)?,
        _ => ctx.timezone,
    };
    let (local, _) = to_civil_datetime(source, zone)?;
    let ty = second_type(&[source.logical_type()])?;
    let nanos = i128::from(local.second_of_day() % 60) * 1_000_000_000 + i128::from(local.nano());
    let digits = fraction_digits(&source.logical_type());
    seconds_value(nanos / 10_i128.pow((9 - digits).unsigned_abs()), digits, ty)
}

/// SQL EXTRACT(EPOCH ...): the seconds since 1970 with their fraction.
fn eval_sql_epoch(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    match args {
        [Value::Null | Value::Undefined] => Ok(Value::Null),
        [source @ Value::Timestamp { value, .. }] => {
            let ty = source.logical_type();
            seconds_value(i128::from(*value), fraction_digits(&ty), epoch_type(&[ty.clone()])?)
        }
        _ => Err(time_err("EXTRACT of EPOCH expects a timestamp")),
    }
}

fn seconds_def(id: ScalarId, result: fn(&[LogicalType]) -> Result<LogicalType>, kernel: RowFn) -> FunctionDef {
    FunctionDef {
        id,
        names: Nameable::SyntaxOnly,
        body: Body::Compute(vec![ComputeOverload {
            params: Params::fixed([TypePattern::Temporal]),
            result: ResultRule::Derived(result),
            kernel: Kernel::Elementwise(kernel),
            volatility: Volatility::Stable,
        }]),
    }
}

fn eval_extract(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [field, source] = args else {
        return Err(time_err("EXTRACT expects 2 arguments"));
    };
    if is_null(field) || is_null(source) {
        return Ok(Value::Null);
    }
    let Value::Utf8(field_name) = field else {
        return Err(time_err("EXTRACT field must be text"));
    };
    let zone = match source {
        Value::Timestamp { timezone: Some(zone), .. } => ZoneId::parse(zone)?,
        _ => ctx.timezone,
    };
    let (local, offset_secs) = to_civil_datetime(source, zone)?;
    let (year, month, day) = local.date().ymd();
    let sec_of_day = local.second_of_day();
    let hour = sec_of_day / 3600;
    let minute = (sec_of_day / 60) % 60;
    let second = sec_of_day % 60;
    let nano = local.nano();

    let out: i64 = match field_name.to_ascii_lowercase().as_str() {
        "year" => i64::from(year),
        "quarter" => i64::from((month - 1) / 3 + 1),
        "month" => i64::from(month),
        "day" => i64::from(day),
        "hour" => i64::from(hour),
        "minute" => i64::from(minute),
        "second" => i64::from(second),
        "millisecond" | "milliseconds" => i64::from(second) * 1_000 + i64::from(nano / 1_000_000),
        "microsecond" | "microseconds" => i64::from(second) * 1_000_000 + i64::from(nano / 1_000),
        "nanosecond" | "nanoseconds" => i64::from(second) * 1_000_000_000 + i64::from(nano),
        "week" => {
            let thursday = local.date().plus_days(4 - i64::from(local.date().iso_day_of_week()))?;
            i64::from((thursday.day_of_year() - 1) / 7 + 1)
        }
        "doy" => i64::from(local.date().day_of_year()),
        "isodow" => i64::from(local.date().iso_day_of_week()),
        "dow" => i64::from(local.date().iso_day_of_week() % 7),
        "decade" => i64::from(year.div_euclid(10)),
        "century" => i64::from(if year > 0 { (year - 1) / 100 + 1 } else { year / 100 - 1 }),
        "millennium" => i64::from(if year > 0 { (year - 1) / 1000 + 1 } else { year / 1000 - 1 }),
        "epoch" => {
            if let Some(off) = offset_secs {
                local.epoch_second() - i64::from(off)
            } else {
                local.epoch_second()
            }
        }
        "timezone" => i64::from(offset_secs.unwrap_or(0)),
        "timezone_hour" => i64::from(offset_secs.unwrap_or(0) / 3600),
        "timezone_minute" => i64::from((offset_secs.unwrap_or(0) % 3600) / 60),
        other => return Err(Anomaly::from_code(crate::errors::INVALID_FIELD, format!("Unsupported EXTRACT field: {other}"))),
    };
    Ok(Value::I64(out))
}

fn truncate_interval(value: &Value, precision: &str) -> Option<Result<Value>> {
    let (mut months, mut days, mut clock, ticks_per_millisecond) = match value {
        Value::IntervalYearMonth(months) => (*months, 0, 0, 1_000_000),
        Value::IntervalDayTime { days, milliseconds } => (0, *days, i64::from(*milliseconds), 1),
        Value::IntervalMonthDayMicro { months, days, nanoseconds }
        | Value::IntervalMonthDayNano { months, days, nanoseconds } => (*months, *days, *nanoseconds, 1_000_000),
        _ => return None,
    };
    match precision {
        "millennium" | "century" | "decade" | "year" | "quarter" | "month" => {
            let quantum = match precision { "millennium" => 12_000, "century" => 1_200, "decade" => 120, "year" => 12, "quarter" => 3, _ => 1 };
            months = months / quantum * quantum;
            days = 0;
            clock = 0;
        }
        "week" => { days = days / 7 * 7; clock = 0; }
        "day" => clock = 0,
        _ => {
            let millis = match precision {
                "hour" => 3_600_000,
                "minute" => 60_000,
                "second" => 1_000,
                "millisecond" | "milliseconds" => 1,
                "microsecond" | "microseconds" => 0,
                _ => return Some(Err(Anomaly::from_code(crate::errors::INVALID_FIELD, format!("Unsupported DATE_TRUNC interval precision: {precision}")))),
            };
            let quantum = if millis == 0 { (ticks_per_millisecond / 1_000).max(1) } else { millis * ticks_per_millisecond };
            clock = clock / quantum * quantum;
        }
    }
    Some(Ok(match value {
        Value::IntervalYearMonth(_) => Value::IntervalYearMonth(months),
        Value::IntervalDayTime { .. } => Value::IntervalDayTime { days, milliseconds: clock as i32 },
        Value::IntervalMonthDayMicro { .. } => Value::IntervalMonthDayMicro { months, days, nanoseconds: clock },
        _ => Value::IntervalMonthDayNano { months, days, nanoseconds: clock },
    }))
}

fn eval_date_trunc(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    if args.iter().any(is_null) {
        return Ok(Value::Null);
    }
    let (Some(Value::Utf8(precision)), Some(source)) = (args.first(), args.get(1)) else {
        return Err(time_err("DATE_TRUNC expects (text, temporal[, timezone])"));
    };
    let precision = precision.to_ascii_lowercase();
    if let Some(result) = truncate_interval(source, &precision) { return result; }
    if let Value::Timestamp { value, unit, timezone } = source {
        let fraction = match precision.as_str() {
            "millisecond" | "milliseconds" => Some(1_000),
            "microsecond" | "microseconds" => Some(1_000_000),
            _ => None,
        };
        if let Some(fraction) = fraction {
            let quantum = (unit.units_per_second() / fraction).max(1);
            let value = cut_tick(*value, quantum, Cut::Before).ok_or_else(overflow)?;
            return Ok(Value::Timestamp { value, unit: *unit, timezone: timezone.clone() });
        }
    }
    let zone = match args.get(2) {
        Some(Value::Utf8(z)) => ZoneId::parse(z)?,
        None => match source {
            Value::Timestamp { timezone: Some(zone), .. } => ZoneId::parse(zone)?,
            _ => ctx.timezone,
        },
        _ => return Err(time_err("DATE_TRUNC timezone must be text")),
    };
    let (local, _) = to_civil_datetime(source, zone)?;
    let (year, month, _) = local.date().ymd();
    let sec_of_day = local.second_of_day();
    let hour = sec_of_day / 3600;
    let minute = (sec_of_day / 60) % 60;
    let second = sec_of_day % 60;

    let truncated = match precision.as_str() {
        "year" => CivilDateTime::midnight(CivilDate::from_ymd(year, 1, 1)?),
        "quarter" => CivilDateTime::midnight(CivilDate::from_ymd(year, ((month - 1) / 3) * 3 + 1, 1)?),
        "month" => CivilDateTime::midnight(CivilDate::from_ymd(year, month, 1)?),
        "week" => {
            let back = i64::from(local.date().iso_day_of_week() - 1);
            if source.logical_type() == LogicalType::Scalar(ScalarType::DateDay) {
                i32::try_from(local.date().epoch_day() - back).map_err(|_| overflow())?;
            }
            CivilDateTime::midnight(local.date().plus_days(-back)?)
        }
        "day" => CivilDateTime::midnight(local.date()),
        "hour" => CivilDateTime::new(local.date(), u64::from(hour) * 3_600_000_000_000)?,
        "minute" => CivilDateTime::new(local.date(), u64::from(hour * 3600 + minute * 60) * 1_000_000_000)?,
        "second" => CivilDateTime::new(local.date(), u64::from(hour * 3600 + minute * 60 + second) * 1_000_000_000)?,
        "millisecond" | "milliseconds" => {
            let ms_nanos = (local.nano_of_day() / 1_000_000) * 1_000_000;
            CivilDateTime::new(local.date(), ms_nanos)?
        }
        "microsecond" | "microseconds" => {
            let us_nanos = (local.nano_of_day() / 1_000) * 1_000;
            CivilDateTime::new(local.date(), us_nanos)?
        }
        other => return Err(Anomaly::from_code(crate::errors::INVALID_FIELD, format!("Unsupported DATE_TRUNC precision: {other}"))),
    };

    match source {
        Value::Date(_) | Value::DateDay(_) | Value::DateMilli(_) => {
            let unit = match source.logical_type() {
                LogicalType::Scalar(ScalarType::DateMilli) => {
                    truncated.date().epoch_day().checked_mul(86_400_000).ok_or_else(overflow)?;
                    DateUnit::Millisecond
                }
                _ => {
                    i32::try_from(truncated.date().epoch_day()).map_err(|_| overflow())?;
                    DateUnit::Day
                }
            };
            Ok(Value::calendar_date(truncated.date(), unit))
        }
        Value::Timestamp { value, unit, timezone } => {
            let per_sec = unit.units_per_second();
            let ticks = if timezone.is_some() {
                let offset = zone.offset_at(value.div_euclid(per_sec))?;
                let inst = zone.resolve_local(truncated, Some(offset))?;
                inst.seconds()
                    .checked_mul(per_sec)
                    .and_then(|s| s.checked_add(i64::from(inst.nanos()) / (1_000_000_000 / per_sec)))
                    .ok_or_else(overflow)?
            } else {
                truncated
                    .epoch_second()
                    .checked_mul(per_sec)
                    .and_then(|s| s.checked_add(i64::from(truncated.nano()) / (1_000_000_000 / per_sec)))
                    .ok_or_else(overflow)?
            };
            Ok(Value::Timestamp {
                value: ticks,
                unit: *unit,
                timezone: timezone.clone(),
            })
        }
        _ => Err(time_err("DATE_TRUNC requires date or timestamp")),
    }
}

/// A stride's clock resolution and calendar components. The same stride
/// supplies the quotient's tick width and the origin's calendar shift.
fn bin_stride_type(ty: &LogicalType) -> Option<TimeUnit> {
    match ty {
        LogicalType::Scalar(ScalarType::Duration(unit)) => Some(*unit),
        LogicalType::Scalar(ScalarType::Interval(IntervalUnit::DayTime)) => Some(TimeUnit::Millisecond),
        LogicalType::Scalar(ScalarType::IntervalMonthDayMicro) => Some(TimeUnit::Microsecond),
        LogicalType::Scalar(ScalarType::Interval(IntervalUnit::MonthDayNano)) => Some(TimeUnit::Nanosecond),
        _ => None,
    }
}

fn date_bin_type(args: &[LogicalType]) -> Result<LogicalType> {
    if args.contains(&LogicalType::Nothing) { return Ok(LogicalType::Nothing); }
    if args.contains(&LogicalType::Null) { return Ok(LogicalType::Null); }
    let nonnull = |ty: &LogicalType| match ty {
        LogicalType::Maybe(inner) => inner.as_ref().clone(),
        ty => ty.clone(),
    };
    let stride = bin_stride_type(&nonnull(super::operand(args, 0)?)).ok_or_else(|| time_err("DATE_BIN requires a duration or day-time interval"))?;
    let origin = args.get(2).map(nonnull).unwrap_or_else(tstz_ty);
    let (unit, timezone) = match origin {
        LogicalType::Scalar(ScalarType::Timestamp { unit, timezone }) => (unit.max(stride), timezone),
        LogicalType::Scalar(ScalarType::DateDay | ScalarType::DateMilli) => (stride, None),
        _ => return Err(time_err("DATE_BIN origin must be a date or timestamp")),
    };
    let result = LogicalType::Scalar(ScalarType::Timestamp { unit, timezone });
    Ok(if args.iter().any(LogicalType::nullable) { result.maybe() } else { result })
}

fn bin_ticks(value: &Value, target: TimeUnit, session_zone: Option<&ZoneId>) -> Result<i64> {
    if let Some(day) = value.date_days() {
        return target.midnight_ticks(day);
    }
    let Value::Timestamp { value, unit, timezone } = value else {
        return Err(time_err("DATE_BIN requires date or timestamp coordinates"));
    };
    let local = unit.local_ticks(*value, session_zone.filter(|_| timezone.is_some()))?;
    unit.rescale_ticks(local, target)
}

fn bin_coordinate(value: &Value) -> Result<(TimeUnit, Option<&str>)> {
    match value {
        Value::Timestamp { unit, timezone, .. } => Ok((*unit, timezone.as_deref())),
        value if value.date_days().is_some() => Ok((TimeUnit::Microsecond, None)),
        _ => Err(time_err("DATE_BIN requires date or timestamp coordinates")),
    }
}

fn add_bin_days(ticks: i64, unit: TimeUnit, timezone: Option<&str>, months: i64, days: i64) -> Result<i64> {
    if months == 0 && days == 0 { return Ok(ticks); }
    let hz = unit.units_per_second();
    let seconds = ticks.div_euclid(hz);
    let zone = timezone.map(ZoneId::parse).transpose()?;
    let offset = zone.as_ref().map(|zone| zone.offset_at(seconds)).transpose()?;
    let local = seconds.checked_add(offset.map_or(0, |offset| i64::from(offset.seconds()))).ok_or_else(overflow)?;
    let date = CivilDate::from_epoch_day(local.div_euclid(86_400))?.plus_months(months)?.plus_days(days)?;
    let shifted = TimeUnit::Second.midnight_ticks(date.epoch_day())?
        .checked_add(local.rem_euclid(86_400)).ok_or_else(overflow)?;
    let seconds = match zone {
        Some(zone) => shifted.checked_sub(i64::from(zone.offset_for_local(shifted, offset)?.seconds())).ok_or_else(overflow)?,
        None => shifted,
    };
    seconds.checked_mul(hz).and_then(|seconds| seconds.checked_add(ticks.rem_euclid(hz))).ok_or_else(overflow)
}

fn bin_stride_parts(stride: &Value) -> Result<(i32, i32, i128)> {
    Ok(match stride {
        Value::IntervalMonthDayMicro { months, days, nanoseconds }
        | Value::IntervalMonthDayNano { months, days, nanoseconds } => (*months, *days, i128::from(*nanoseconds)),
        Value::IntervalDayTime { days, milliseconds } => (0, *days, i128::from(*milliseconds) * 1_000_000),
        Value::Duration { value, unit } => (0, 0, i128::from(*value) * i128::from(1_000_000_000 / unit.units_per_second())),
        _ => return Err(time_err("DATE_BIN requires a duration or day-time interval")),
    })
}

fn eval_date_bin(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    if args.iter().any(is_null) { return Ok(Value::Null); }
    let (Some(stride), Some(source)) = (args.first(), args.get(1)) else {
        return Err(time_err("DATE_BIN expects (stride, source[, origin])"));
    };
    let default_origin = Value::Timestamp { value: 0, unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) };
    let origin = args.get(2).unwrap_or(&default_origin);
    let (source_unit, source_zone) = bin_coordinate(source)?;
    let (origin_unit, origin_zone) = bin_coordinate(origin)?;
    let difference_unit = source_unit.max(origin_unit);
    let localize = (source_zone.is_some() != origin_zone.is_some()).then_some(&ctx.timezone);
    let source_ticks = bin_ticks(source, difference_unit, localize)?;
    let origin_ticks = bin_ticks(origin, difference_unit, localize)?;
    let difference = source_ticks.checked_sub(origin_ticks).ok_or_else(overflow)?;

    let stride_unit = bin_stride_type(&stride.logical_type()).ok_or_else(|| time_err("DATE_BIN requires a duration or day-time interval"))?;
    let output_unit = if origin.date_days().is_some() { stride_unit } else { origin_unit.max(stride_unit) };
    let (months, days, nanos) = bin_stride_parts(stride)?;
    if months > 0 {
        return Err(Anomaly::from_code(crate::errors::CANNOT_NORMALIZE_INTERVAL_WITH_MONTHS, "Cannot convert the stride's month component to a fixed number of ticks"));
    }
    let stride_ticks = (i128::from(days) * 86_400_000_000_000 + nanos) / i128::from(1_000_000_000 / difference_unit.units_per_second());
    let stride_ticks = i64::try_from(stride_ticks).map_err(|_| overflow())?;
    let bins = whole_strides(i128::from(difference), i128::from(stride_ticks), "DATE_BIN stride is zero at the comparison precision")?;
    let bins = i64::try_from(bins).map_err(|_| overflow())?;
    let months = i64::from(months).checked_mul(bins).ok_or_else(overflow)?;
    let days = i64::from(days).checked_mul(bins).ok_or_else(overflow)?;
    let origin_ticks = bin_ticks(origin, output_unit, None)?;
    let shifted = add_bin_days(origin_ticks, output_unit, origin_zone, months, days)?;
    let nanos = nanos.checked_mul(i128::from(bins)).ok_or_else(overflow)?;
    let ticks = nanos.div_euclid(i128::from(1_000_000_000 / output_unit.units_per_second()));
    let value = i64::try_from(i128::from(shifted) + ticks).map_err(|_| overflow())?;
    Ok(Value::Timestamp { value, unit: output_unit, timezone: origin_zone.map(str::to_owned) })
}

/// SQL DATE_BIN: the start of the bin that holds the source, at or before it. A day of the stride has 24 hours in every
/// zone, so the bins have one width.
fn eval_sql_date_bin(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    if args.iter().any(is_null) { return Ok(Value::Null); }
    let (Some(stride), Some(source)) = (args.first(), args.get(1)) else {
        return Err(time_err("DATE_BIN expects (stride, source[, origin])"));
    };
    let default_origin = Value::Timestamp { value: 0, unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) };
    let origin = args.get(2).unwrap_or(&default_origin);
    let (source_unit, source_zone) = bin_coordinate(source)?;
    let (origin_unit, origin_zone) = bin_coordinate(origin)?;
    let localize = (source_zone.is_some() != origin_zone.is_some()).then_some(&ctx.timezone);
    let nanos_per = |unit: TimeUnit| i128::from(1_000_000_000 / unit.units_per_second());
    let source_nanos = i128::from(bin_ticks(source, source_unit, localize)?) * nanos_per(source_unit);
    let compared_origin = i128::from(bin_ticks(origin, origin_unit, localize)?) * nanos_per(origin_unit);

    let stride_unit = bin_stride_type(&stride.logical_type()).ok_or_else(|| time_err("DATE_BIN requires a duration or day-time interval"))?;
    let output_unit = if origin.date_days().is_some() { stride_unit } else { origin_unit.max(stride_unit) };
    let (months, days, nanos) = bin_stride_parts(stride)?;
    if months != 0 {
        return Err(Anomaly::from_code(crate::errors::CANNOT_NORMALIZE_INTERVAL_WITH_MONTHS, "Cannot convert the stride's month component to a fixed number of ticks"));
    }
    let stride_nanos = i128::from(days) * 86_400_000_000_000 + nanos;
    if stride_nanos == 0 {
        return Err(Anomaly::from_code(crate::errors::DIVISION_BY_ZERO, "DATE_BIN stride is zero"));
    }
    if stride_nanos < 0 {
        return Err(Anomaly::from_code(crate::errors::INVALID_ARGUMENT, "DATE_BIN stride must be greater than zero"));
    }
    let shift = bin_start(source_nanos, compared_origin, stride_nanos) - compared_origin;
    let origin_nanos = i128::from(bin_ticks(origin, origin_unit, None)?) * nanos_per(origin_unit);
    let ticks = (origin_nanos + shift).div_euclid(nanos_per(output_unit));
    let value = i64::try_from(ticks).map_err(|_| overflow())?;
    Ok(Value::Timestamp { value, unit: output_unit, timezone: origin_zone.map(str::to_owned) })
}

fn eval_integer_date_bin(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    if args.iter().any(is_null) {
        return Ok(Value::Null);
    }
    let [stride, source, origin] = args else {
        return Err(time_err("Integer DATE_BIN expects a stride, source and origin"));
    };
    let (Some(stride), Some(source), Some(origin)) = (integer(stride), integer(source), integer(origin)) else {
        return Err(time_err("Integer DATE_BIN requires integers"));
    };
    let bin = origin + whole_strides(source - origin, stride, "DATE_BIN stride is zero")? * stride;
    i64::try_from(bin).map(Value::I64).map_err(|_| overflow())
}

/// The whole strides between the origin and the source: SQL integer division (verified
/// `rtdb_value::division::quotient`), truncated toward zero, a zero stride refused as division by zero.
fn whole_strides(difference: i128, stride: i128, zero_stride: &'static str) -> Result<i128> {
    division::quotient(difference, stride).map_err(|refusal| match refusal {
        Refusal::ByZero => Anomaly::from_code(crate::errors::DIVISION_BY_ZERO, zero_stride),
        Refusal::Overflow => overflow(),
    })
}

fn age_type(args: &[LogicalType]) -> Result<LogicalType> {
    let nanos = args.iter().flat_map(LogicalType::legs).any(|ty| {
        matches!(ty, LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Nanosecond, .. }))
    });
    let ty = if nanos { ScalarType::Interval(IntervalUnit::MonthDayNano) } else { ScalarType::IntervalMonthDayMicro };
    let ty = LogicalType::Scalar(ty);
    Ok(if args.iter().any(LogicalType::nullable) { ty.maybe() } else { ty })
}

fn eval_age(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    if args.iter().any(is_null) { return Ok(Value::Null); }
    let today;
    let (end, start) = match args {
        [end, start] => (end, start),
        [start] => { today = eval_current_date(&[], ctx)?; (&today, start) }
        _ => return Err(time_err("AGE expects 1 or 2 arguments")),
    };
    let nanos = [end, start].into_iter().any(|value| matches!(value, Value::Timestamp { unit: TimeUnit::Nanosecond, .. }));
    let local = |value| to_civil_datetime(value, ctx.timezone).map(|(local, _)| local);
    let end = local(end)?;
    let start = local(start)?;
    let (ey, em, ed) = end.date().ymd();
    let (sy, sm, sd) = start.date().ymd();
    let (before_year, before_month) = if em == 1 { (ey - 1, 12) } else { (ey, em - 1) };
    let Age { months, days, nanos: clock } = age(Apart {
        months: (i64::from(ey) - i64::from(sy)) * 12 + i64::from(em) - i64::from(sm),
        start_day: i64::from(sd),
        end_day: i64::from(ed),
        // Both clocks are less than a day.
        clock: end.nano_of_day() as i64 - start.nano_of_day() as i64,
        month_before: i64::from(CivilDate::month_length(before_year, before_month)),
        end_month: i64::from(CivilDate::month_length(ey, em)),
    });
    let months = i32::try_from(months).map_err(|_| overflow())?;
    let days = i32::try_from(days).map_err(|_| overflow())?;
    Ok(if nanos {
        Value::IntervalMonthDayNano { months, days, nanoseconds: clock }
    } else {
        Value::IntervalMonthDayMicro { months, days, nanoseconds: clock.div_euclid(1_000) * 1_000 }
    })
}

fn eval_range_bins(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    if args.iter().any(is_null) {
        return Ok(Value::Null);
    }
    let (stride, from, to, origin) = match args {
        [stride, from, to] => (stride, from, to, None),
        [stride, from, to, origin] => (stride, from, to, Some(origin)),
        _ => return Err(time_err("RANGE_BINS expects a stride, two bounds and an optional origin")),
    };
    let (months, days, nanos) = bin_stride_parts(stride)?;
    if months != 0 {
        return Err(Anomaly::from_code(crate::errors::CANNOT_NORMALIZE_INTERVAL_WITH_MONTHS,
            "RANGE_BINS requires a stride without months"));
    }
    let nanos = i128::from(days) * 86_400_000_000_000 + nanos;
    if nanos <= 0 || nanos % 1_000 != 0 {
        return Err(time_err("RANGE_BINS requires a positive stride in whole microseconds"));
    }
    let stride = i64::try_from(nanos / 1_000).map_err(|_| overflow())?;
    let coordinate = |value: &Value| {
        if let Some(day) = value.date_days() {
            return crate::cast::date_timestamp_ticks(day, TimeUnit::Microsecond, Some(&ctx.timezone));
        }
        let Value::Timestamp { value, unit, timezone } = value else {
            return Err(time_err("RANGE_BINS bounds and origin must be dates or timestamps"));
        };
        if timezone.is_some() {
            return unit.timestamp_micros(*value).map(|time| time.0);
        }
        let hz = unit.units_per_second();
        let seconds = value.div_euclid(hz);
        let nanos = (value.rem_euclid(hz) * (1_000_000_000 / hz)) as u32;
        let local = CivilDateTime::from_epoch_second(seconds, nanos)?;
        let instant = ctx.timezone.resolve_local(local, None)?;
        clock_ticks(instant.seconds(), instant.nanos(), 6).map(|(ticks, _)| ticks)
    };
    let from = coordinate(from)?;
    let to = coordinate(to)?;
    let origin = origin.map(coordinate).transpose()?.unwrap_or(0);
    rtdb_value::list_value::ListValue::time_bins(from, to, stride, origin).map(Value::List)
}

fn eval_epoch_nanos_be(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a] = args else { return Err(time_err("epoch_nanos_be expects 1 argument")); };
    if is_null(a) { return Ok(Value::Null); }
    let Value::Timestamp { value, unit, .. } = a else {
        return Err(time_err("epoch_nanos_be requires timestamp input"));
    };
    let nanos = i128::from(*value) * (1_000_000_000 / i128::from(unit.units_per_second()));
    let nanos = i64::try_from(nanos).map_err(|_| overflow())?;
    Ok(Value::Binary(nanos.to_be_bytes().to_vec()))
}

fn tstz_ty() -> LogicalType {
    LogicalType::Scalar(ScalarType::Timestamp {
        unit: TimeUnit::Microsecond,
        timezone: Some("UTC".to_owned()),
    })
}

fn ts_local_ty() -> LogicalType {
    LogicalType::Scalar(ScalarType::Timestamp {
        unit: TimeUnit::Microsecond,
        timezone: None,
    })
}

pub fn defs() -> Vec<FunctionDef> {
    vec![
        FunctionDef {
            id: ScalarId::CurrentTimestamp,
            names: Nameable::with_aliases("current_timestamp", &["now", "transaction_timestamp", "statement_timestamp"]),
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([]),
                    result: ResultRule::Fixed(tstz_ty()),
                    kernel: Kernel::Elementwise(eval_current_timestamp),
                    volatility: Volatility::Stable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Int]),
                    result: ResultRule::Fixed(tstz_ty()),
                    kernel: Kernel::Elementwise(eval_current_timestamp),
                    volatility: Volatility::Stable,
                },
            ]),
        },
        FunctionDef {
            id: ScalarId::CurrentDate,
            names: Nameable::named("current_date"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([]),
                result: ResultRule::Fixed(LogicalType::Scalar(ScalarType::DateDay)),
                kernel: Kernel::Elementwise(eval_current_date),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::CurrentTime,
            names: Nameable::named("current_time"),
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([]),
                    result: ResultRule::Fixed(LogicalType::Scalar(ScalarType::Time { unit: TimeUnit::Microsecond, bit_width: 64 })),
                    kernel: Kernel::Elementwise(eval_current_time),
                    volatility: Volatility::Stable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Int]),
                    result: ResultRule::Fixed(LogicalType::Scalar(ScalarType::Time { unit: TimeUnit::Microsecond, bit_width: 64 })),
                    kernel: Kernel::Elementwise(eval_current_time),
                    volatility: Volatility::Stable,
                },
            ]),
        },
        FunctionDef {
            id: ScalarId::CurrentTimezone,
            names: Nameable::named("current_timezone"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([]),
                result: ResultRule::Fixed(LogicalType::Scalar(ScalarType::Utf8)),
                kernel: Kernel::Elementwise(eval_current_timezone),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::LocalDate,
            names: Nameable::with_aliases("local_date", &["localdate"]),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([]),
                result: ResultRule::Fixed(LogicalType::Scalar(ScalarType::DateDay)),
                kernel: Kernel::Elementwise(eval_current_date),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::LocalTime,
            names: Nameable::with_aliases("local_time", &["localtime"]),
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([]),
                    result: ResultRule::Fixed(LogicalType::Scalar(ScalarType::Time { unit: TimeUnit::Microsecond, bit_width: 64 })),
                    kernel: Kernel::Elementwise(eval_local_time),
                    volatility: Volatility::Stable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Int]),
                    result: ResultRule::Fixed(LogicalType::Scalar(ScalarType::Time { unit: TimeUnit::Microsecond, bit_width: 64 })),
                    kernel: Kernel::Elementwise(eval_local_time),
                    volatility: Volatility::Stable,
                },
            ]),
        },
        FunctionDef {
            id: ScalarId::LocalTimestamp,
            names: Nameable::with_aliases("local_timestamp", &["localtimestamp"]),
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([]),
                    result: ResultRule::Fixed(ts_local_ty()),
                    kernel: Kernel::Elementwise(eval_local_timestamp),
                    volatility: Volatility::Stable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Int]),
                    result: ResultRule::Fixed(ts_local_ty()),
                    kernel: Kernel::Elementwise(eval_local_timestamp),
                    volatility: Volatility::Stable,
                },
            ]),
        },
        FunctionDef {
            id: ScalarId::Extract,
            names: Nameable::named("extract"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Text, TypePattern::Temporal]),
                result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::I64)),
                kernel: Kernel::Elementwise(eval_extract),
                volatility: Volatility::Stable,
            }]),
        },
        seconds_def(ScalarId::SqlSecond, second_type, eval_sql_second),
        seconds_def(ScalarId::SqlEpoch, epoch_type, eval_sql_epoch),
        FunctionDef {
            id: ScalarId::DateTrunc,
            names: Nameable::named("date_trunc"),
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([TypePattern::Text, TypePattern::Temporal]),
                    result: ResultRule::SameAsArg(1),
                    kernel: Kernel::Elementwise(eval_date_trunc),
                    volatility: Volatility::Stable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Text, TypePattern::Interval]),
                    result: ResultRule::SameAsArg(1),
                    kernel: Kernel::Elementwise(eval_date_trunc),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Text, TypePattern::ZonedTimestamp, TypePattern::Text]),
                    result: ResultRule::SameAsArg(1),
                    kernel: Kernel::Elementwise(eval_date_trunc),
                    volatility: Volatility::Immutable,
                },
            ]),
        },
        FunctionDef {
            id: ScalarId::DateBin,
            names: Nameable::named("date_bin"),
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([TypePattern::Any, TypePattern::Temporal]),
                    result: ResultRule::Derived(date_bin_type),
                    kernel: Kernel::Elementwise(eval_date_bin),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Any, TypePattern::Temporal, TypePattern::Temporal]),
                    result: ResultRule::Derived(date_bin_type),
                    kernel: Kernel::Elementwise(eval_date_bin),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Int, TypePattern::Int, TypePattern::Int]),
                    result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::I64)),
                    kernel: Kernel::Elementwise(eval_integer_date_bin),
                    volatility: Volatility::Immutable,
                },
            ]),
        },
        FunctionDef {
            id: ScalarId::SqlDateBin,
            names: Nameable::SyntaxOnly,
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([TypePattern::Any, TypePattern::Temporal]),
                    result: ResultRule::Derived(date_bin_type),
                    kernel: Kernel::Elementwise(eval_sql_date_bin),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Any, TypePattern::Temporal, TypePattern::Temporal]),
                    result: ResultRule::Derived(date_bin_type),
                    kernel: Kernel::Elementwise(eval_sql_date_bin),
                    volatility: Volatility::Immutable,
                },
            ]),
        },
        FunctionDef {
            id: ScalarId::Age,
            names: Nameable::named("age"),
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([TypePattern::Temporal]),
                    result: ResultRule::Derived(age_type),
                    kernel: Kernel::Elementwise(eval_age),
                    volatility: Volatility::Stable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Temporal, TypePattern::Temporal]),
                    result: ResultRule::Derived(age_type),
                    kernel: Kernel::Elementwise(eval_age),
                    volatility: Volatility::Stable,
                },
            ]),
        },
        FunctionDef {
            id: ScalarId::RangeBins,
            names: Nameable::named("range_bins"),
            body: Body::Compute([3, 4].into_iter().map(|arity| ComputeOverload {
                params: Params::fixed(vec![TypePattern::Any; arity]),
                result: ResultRule::FixedNullable(LogicalType::list(range_bin_element_type())),
                kernel: Kernel::Elementwise(eval_range_bins),
                volatility: Volatility::Stable,
            }).collect()),
        },
        FunctionDef {
            id: ScalarId::EpochNanosBe,
            names: Nameable::named("epoch_nanos_be"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Timestamp]),
                result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Binary)),
                kernel: Kernel::Elementwise(eval_epoch_nanos_be),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::AtTimeZone,
            names: Nameable::SyntaxOnly,
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Timestamp, TypePattern::Text]),
                result: ResultRule::FixedNullable(ts_local_ty()),
                kernel: Kernel::Elementwise(|args, ctx| {
                    let [ts, zone] = args else { return Err(time_err("AT TIME ZONE expects 2 arguments")); };
                    if is_null(ts) || is_null(zone) { return Ok(Value::Null); }
                    let Value::Utf8(z) = zone else { return Err(time_err("AT TIME ZONE requires text zone")); };
                    let target = match ts {
                        Value::Timestamp { unit, timezone: Some(_), .. } => {
                            crate::CastTarget::Timestamp { unit: *unit, timezone: crate::CastTimezone::Local, precision: None }
                        }
                        Value::Timestamp { unit, timezone: None, .. } => {
                            crate::CastTarget::Timestamp { unit: *unit, timezone: crate::CastTimezone::Explicit(z.clone()), precision: None }
                        }
                        _ => return Err(time_err("AT TIME ZONE requires a timestamp operand")),
                    };
                    let zctx = crate::context::EvalContext { timezone: rtdb_value::zone::ZoneId::parse(z)?, ..*ctx };
                    crate::CastPlan::plan(&ts.logical_type(), &target)?.apply_value(ts, &zctx)
                }),
                volatility: Volatility::Immutable,
            }]),
        },
    ]
}

/// Struct element type produced by `RANGE_BINS`.
pub fn range_bin_element_type() -> LogicalType {
    rtdb_value::list_value::TimeBins::element_type()
}

/// Validates and parses a timezone string for `DATE_TRUNC`.
pub fn truncation_zone(timezone: &str) -> Result<rtdb_value::zone::ZoneId> {
    rtdb_value::zone::ZoneId::parse(timezone).map_err(|error| {
        rtdb_value::error::Anomaly::from_code(crate::errors::INVALID_TIMEZONE, error.message.unwrap_or_default())
            .with_context("timezone", timezone.into())
    })
}

/// Temporal binary arithmetic type derivation (`+`, `-`, `*`, `/`).
pub fn temporal_arithmetic_type(
    op: TemporalArithOp,
    left: &ScalarType,
    right: &ScalarType,
) -> Option<ScalarType> {
    use rtdb_value::logical::IntervalUnit;
    let is_interval = |t: &ScalarType| matches!(t, ScalarType::Interval(_) | ScalarType::IntervalMonthDayMicro);
    let is_numeric = |t: &ScalarType| {
        matches!(
            t,
            ScalarType::I8
                | ScalarType::I16
                | ScalarType::I32
                | ScalarType::I64
                | ScalarType::U8
                | ScalarType::U16
                | ScalarType::U32
                | ScalarType::U64
                | ScalarType::F16
                | ScalarType::F32
                | ScalarType::F64
                | ScalarType::Decimal { .. }
        )
    };
    let wider_unit = |a: TimeUnit, b: TimeUnit| if a >= b { a } else { b };
    match op {
        TemporalArithOp::Add | TemporalArithOp::Sub => match (left, right) {
            (ScalarType::Timestamp { unit: a, timezone: za }, ScalarType::Timestamp { unit: b, timezone: zb })
                if op == TemporalArithOp::Sub && za.is_some() == zb.is_some() =>
            {
                Some(ScalarType::Duration(wider_unit(*a, *b)))
            }
            (ScalarType::DateDay | ScalarType::DateMilli, ScalarType::DateDay | ScalarType::DateMilli)
                if op == TemporalArithOp::Sub =>
            {
                Some(ScalarType::I32)
            }
            (ScalarType::Time { unit: a, .. }, ScalarType::Time { unit: b, .. })
                if op == TemporalArithOp::Sub =>
            {
                Some(ScalarType::Duration(wider_unit(*a, *b)))
            }
            (ScalarType::Timestamp { unit, timezone }, ScalarType::Duration(d))
            | (ScalarType::Duration(d), ScalarType::Timestamp { unit, timezone })
                if op == TemporalArithOp::Add || matches!(left, ScalarType::Timestamp { .. }) =>
            {
                Some(ScalarType::Timestamp { unit: wider_unit(*unit, *d), timezone: timezone.clone() })
            }
            (ScalarType::Timestamp { unit, timezone }, t)
            | (t, ScalarType::Timestamp { unit, timezone })
                if is_interval(t) && (op == TemporalArithOp::Add || matches!(left, ScalarType::Timestamp { .. })) =>
            {
                let u = if matches!(t, ScalarType::Interval(IntervalUnit::MonthDayNano)) {
                    TimeUnit::Nanosecond
                } else {
                    *unit
                };
                Some(ScalarType::Timestamp { unit: u, timezone: timezone.clone() })
            }
            (ScalarType::DateDay | ScalarType::DateMilli, t) | (t, ScalarType::DateDay | ScalarType::DateMilli)
                if (is_interval(t) || matches!(t, ScalarType::Duration(_)))
                    && (op == TemporalArithOp::Add || matches!(left, ScalarType::DateDay | ScalarType::DateMilli)) =>
            {
                Some(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone: None })
            }
            (ScalarType::Duration(a), ScalarType::Duration(b)) => {
                Some(ScalarType::Duration(wider_unit(*a, *b)))
            }
            (a, b) if is_interval(a) && is_interval(b) => {
                if matches!(a, ScalarType::Interval(IntervalUnit::MonthDayNano))
                    || matches!(b, ScalarType::Interval(IntervalUnit::MonthDayNano))
                {
                    Some(ScalarType::Interval(IntervalUnit::MonthDayNano))
                } else if matches!(a, ScalarType::Interval(IntervalUnit::YearMonth))
                    && matches!(b, ScalarType::Interval(IntervalUnit::YearMonth))
                {
                    Some(ScalarType::Interval(IntervalUnit::YearMonth))
                } else {
                    Some(ScalarType::IntervalMonthDayMicro)
                }
            }
            _ => None,
        },
        TemporalArithOp::Mul => match (left, right) {
            (ScalarType::Duration(u), n) | (n, ScalarType::Duration(u)) if is_numeric(n) => {
                Some(ScalarType::Duration(*u))
            }
            (i, n) | (n, i) if is_interval(i) && is_numeric(n) => Some(i.clone()),
            _ => None,
        },
        TemporalArithOp::Div => match (left, right) {
            (ScalarType::Duration(u), n) if is_numeric(n) => Some(ScalarType::Duration(*u)),
            (i, n) if is_interval(i) && is_numeric(n) => Some(i.clone()),
            _ => None,
        },
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TemporalArithOp {
    Add,
    Sub,
    Mul,
    Div,
}
