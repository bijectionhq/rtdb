//! Temporal and clock scalar callables (Pass I §3.2, X1f/X1f').
//!
//! `CURRENT_TIMESTAMP`, `CURRENT_DATE`, `CURRENT_TIME`, `LOCALDATE`, `LOCALTIME`, `LOCALTIMESTAMP`,
//! and `CURRENT_TIMEZONE` are `Volatility::Stable`, reading `ctx.statement_instant` and `ctx.timezone`.

use rtdb_value::{
    bin_start::bin_start,
    calendar::{CivilDate, CivilDateTime, DateUnit, age::{Age, Apart, age}},
    cut_tick::{Cut, cut_tick},
    decimal_text::DecimalValue,
    error::{Anomaly, Result},
    logical::{IntervalUnit, LogicalType, ScalarType, TimeUnit},
    numeric::integer,
    value::Value,
    zone::ZoneId,
};

use crate::calendar_fields::{Moment, TemporalField, age_start, decade_of, field_named, field_of, quarter_start};
use crate::catalog::{Body, ComputeOverload, FunctionDef, Nameable, Params, ResultRule, ScalarId, TypePattern};
use crate::context::EvalContext;
use crate::errors::overflow;
use crate::kernel::{Kernel, RowFn};
use crate::temporal_step::{self, ClockUnitTag, IntervalMonthField, StrideVerdict};
use crate::volatility::Volatility;

fn is_null(v: &Value) -> bool {
    matches!(v, Value::Null | Value::Undefined)
}

fn time_err(msg: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, msg)
}

/// Clock results use the smallest Arrow unit that can carry the declared precision.
pub fn clock_unit(precision: u32) -> TimeUnit {
    match temporal_step::clock_unit_tag(precision) {
        ClockUnitTag::Second => TimeUnit::Second,
        ClockUnitTag::Millisecond => TimeUnit::Millisecond,
        ClockUnitTag::Microsecond => TimeUnit::Microsecond,
        ClockUnitTag::Nanosecond => TimeUnit::Nanosecond,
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
    let value = temporal_step::clock_tick_value(seconds, nanos, per_second, quantum).ok_or_else(overflow)?;
    Ok((value, unit))
}

fn eval_current_timestamp(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let instant = ctx.statement_instant.as_instant();
    let (value, unit) = clock_ticks(instant.seconds(), instant.nanos(), clock_precision(args)?)?;
    Ok(Value::instant(value, unit, ctx.timezone.to_string()))
}

fn eval_current_date(_args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let local = ctx.timezone.local_datetime(ctx.statement_instant.as_instant())?;
    Ok(Value::calendar_date(local.date(), DateUnit::Day))
}

fn clock_time(seconds: i64, nanos: u32, args: &[Value]) -> Result<Value> {
    let (value, unit) = clock_ticks(seconds, nanos, clock_precision(args)?)?;
    let bit_width = temporal_step::clock_time_bit_width(matches!(unit, TimeUnit::Second | TimeUnit::Millisecond));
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
    Value::timestamp(value, unit, None)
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
        Value::Timestamp { value: ticks, unit, timezone, .. } => {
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

fn time_unit_tag(unit: TimeUnit) -> ClockUnitTag {
    match unit {
        TimeUnit::Second => ClockUnitTag::Second,
        TimeUnit::Millisecond => ClockUnitTag::Millisecond,
        TimeUnit::Microsecond => ClockUnitTag::Microsecond,
        TimeUnit::Nanosecond => ClockUnitTag::Nanosecond,
    }
}

/// The digits of a second that a value of this type holds.
fn fraction_digits(ty: &LogicalType) -> i32 {
    match ty {
        LogicalType::Scalar(ScalarType::Timestamp { unit, .. }) => {
            temporal_step::timestamp_fraction_digits(time_unit_tag(*unit))
        }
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
    let (precision, scale) = temporal_step::seconds_decimal_shape(digits, whole(digits));
    let result = LogicalType::Scalar(ScalarType::Decimal { precision, scale, bit_width: 128 });
    Ok(if source.nullable() { result.maybe() } else { result })
}

fn second_type(args: &[LogicalType]) -> Result<LogicalType> { seconds_type(args, |_| 2) }

/// 19 digits hold every 64-bit count of ticks.
fn epoch_type(args: &[LogicalType]) -> Result<LogicalType> { seconds_type(args, temporal_step::epoch_whole_digits) }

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

fn extract_moment(local: CivilDateTime, offset_secs: Option<i32>) -> Moment {
    let date = local.date();
    let (year, month, day) = date.ymd();
    let offset = match offset_secs { Some(s) => s, None => 0 };
    Moment {
        year, month, day, offset,
        weekday: date.iso_day_of_week(),
        day_of_year: date.day_of_year(),
        week: date.iso_week(),
        second_of_day: local.second_of_day(),
        nano: local.nano(),
        epoch: local.epoch_second() - i64::from(offset),
    }
}

fn source_zone(source: &Value, ctx: &EvalContext<'_>) -> Result<ZoneId> {
    match source {
        Value::Timestamp { timezone: Some(zone), .. } => ZoneId::parse(zone),
        _ => Ok(ctx.timezone),
    }
}

fn eval_extract(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [field, source] = args else { return Err(time_err("EXTRACT expects 2 arguments")); };
    if is_null(field) || is_null(source) { return Ok(Value::Null); }
    let Value::Utf8(field_name) = field else { return Err(time_err("EXTRACT field must be text")); };
    let (local, offset_secs) = to_civil_datetime(source, source_zone(source, ctx)?)?;
    let name = field_name.to_ascii_lowercase();
    let Some(field) = field_named(&name) else {
        return Err(Anomaly::from_code(crate::errors::INVALID_FIELD, format!("Unsupported EXTRACT field: {name}")));
    };
    Ok(Value::I64(field_of(extract_moment(local, offset_secs), field)))
}

/// A 32-bit field of an interval, cut toward zero to a multiple of `step`.
fn cut_field(value: i32, step: i64) -> Result<i32> {
    cut_tick(i64::from(value), step, Cut::TowardZero).and_then(|value| i32::try_from(value).ok()).ok_or_else(overflow)
}

fn interval_month_field(field: Option<TemporalField>) -> Option<IntervalMonthField> {
    match field {
        Some(TemporalField::Millennium) => Some(IntervalMonthField::Millennium),
        Some(TemporalField::Century) => Some(IntervalMonthField::Century),
        Some(TemporalField::Decade) => Some(IntervalMonthField::Decade),
        Some(TemporalField::Year) => Some(IntervalMonthField::Year),
        Some(TemporalField::Quarter) => Some(IntervalMonthField::Quarter),
        Some(TemporalField::Month) => Some(IntervalMonthField::Month),
        _ => None,
    }
}

fn interval_clock_millis(field: Option<TemporalField>, precision: &str) -> Result<i64> {
    match field {
        Some(TemporalField::Hour) => Ok(3_600_000),
        Some(TemporalField::Minute) => Ok(60_000),
        Some(TemporalField::Second) => Ok(1_000),
        Some(TemporalField::Millisecond) => Ok(1),
        Some(TemporalField::Microsecond) => Ok(0),
        _ => Err(Anomaly::from_code(crate::errors::INVALID_FIELD, format!("Unsupported DATE_TRUNC interval precision: {precision}"))),
    }
}

fn rebuild_interval(template: &Value, months: i32, days: i32, clock: i64) -> Value {
    match template {
        Value::IntervalYearMonth(_) => Value::IntervalYearMonth(months),
        Value::IntervalDayTime { .. } => Value::IntervalDayTime { days, milliseconds: clock as i32 },
        Value::IntervalMonthDayMicro { .. } => Value::IntervalMonthDayMicro { months, days, nanoseconds: clock },
        _ => Value::IntervalMonthDayNano { months, days, nanoseconds: clock },
    }
}

fn unpack_interval(value: &Value) -> Option<(i32, i32, i64, i64)> {
    match value {
        Value::IntervalYearMonth(m) => Some((*m, 0, 0, 1_000_000)),
        Value::IntervalDayTime { days, milliseconds } => Some((0, *days, i64::from(*milliseconds), 1)),
        Value::IntervalMonthDayMicro { months, days, nanoseconds }
        | Value::IntervalMonthDayNano { months, days, nanoseconds } => Some((*months, *days, *nanoseconds, 1_000_000)),
        _ => None,
    }
}

/// Each field is cut toward zero, as XTDB cuts it. The fields below the unit become zero.
fn truncate_interval(value: &Value, precision: &str) -> Result<Option<Value>> {
    let Some((mut months, mut days, mut clock, ticks_per_ms)) = unpack_interval(value) else {
        return Ok(None);
    };
    let field = field_named(precision);
    if let Some(mf) = interval_month_field(field) {
        months = cut_field(months, temporal_step::interval_month_quantum(mf))?;
        (days, clock) = (0, 0);
    } else if matches!(field, Some(TemporalField::Week)) {
        days = cut_field(days, 7)?;
        clock = 0;
    } else if matches!(field, Some(TemporalField::Day)) {
        clock = 0;
    } else {
        let quantum = temporal_step::interval_clock_quantum(interval_clock_millis(field, precision)?, ticks_per_ms);
        clock = cut_tick(clock, quantum, Cut::TowardZero).ok_or_else(overflow)?;
    }
    Ok(Some(rebuild_interval(value, months, days, clock)))
}

fn truncate_subsecond_timestamp(source: &Value, field: Option<TemporalField>) -> Result<Option<Value>> {
    let Value::Timestamp { value, unit, timezone, .. } = source else { return Ok(None); };
    let fraction = match field {
        Some(TemporalField::Millisecond) => 1_000,
        Some(TemporalField::Microsecond) => 1_000_000,
        _ => return Ok(None),
    };
    let quantum = temporal_step::trunc_fraction_quantum(unit.units_per_second(), fraction);
    let cut = cut_tick(*value, quantum, Cut::Before).ok_or_else(overflow)?;
    Value::timestamp(cut, *unit, timezone.clone()).map(Some)
}

fn date_trunc_zone(args: &[Value], source: &Value, ctx: &EvalContext<'_>) -> Result<ZoneId> {
    match args.get(2) {
        Some(Value::Utf8(z)) => ZoneId::parse(z),
        None => source_zone(source, ctx),
        _ => Err(time_err("DATE_TRUNC timezone must be text")),
    }
}

fn trunc_first_day(year: i64, month: u32) -> Result<CivilDateTime> {
    CivilDate::from_ymd(i32::try_from(year).map_err(|_| overflow())?, month, 1).map(CivilDateTime::midnight)
}

fn trunc_within_day(local: CivilDateTime, nanos: i64) -> Result<CivilDateTime> {
    let cut = cut_tick(local.nano_of_day() as i64, nanos, Cut::Before).ok_or_else(overflow)?;
    CivilDateTime::new(local.date(), cut as u64)
}

fn trunc_week_field(local: CivilDateTime, source: &Value) -> Result<CivilDateTime> {
    let back = i64::from(local.date().iso_day_of_week() - 1);
    if source.logical_type() == LogicalType::Scalar(ScalarType::DateDay) {
        i32::try_from(local.date().epoch_day() - back).map_err(|_| overflow())?;
    }
    Ok(CivilDateTime::midnight(local.date().plus_days(-back)?))
}

fn trunc_year_scale_field(field: TemporalField, year: i32, month: u32) -> Result<Option<CivilDateTime>> {
    use TemporalField as F;
    match field {
        F::Millennium => trunc_first_day(age_start(year, 1_000), 1).map(Some),
        F::Century => trunc_first_day(age_start(year, 100), 1).map(Some),
        F::Decade => trunc_first_day(decade_of(year) * 10, 1).map(Some),
        F::Year => trunc_first_day(i64::from(year), 1).map(Some),
        F::Quarter => trunc_first_day(i64::from(year), quarter_start(month)).map(Some),
        F::Month => trunc_first_day(i64::from(year), month).map(Some),
        _ => Ok(None),
    }
}

fn trunc_calendar_field(field: Option<TemporalField>, local: CivilDateTime, source: &Value) -> Result<Option<CivilDateTime>> {
    let Some(field) = field else { return Ok(None); };
    let (year, month, _) = local.date().ymd();
    if let Some(dt) = trunc_year_scale_field(field, year, month)? { return Ok(Some(dt)); }
    match field {
        TemporalField::Week => trunc_week_field(local, source).map(Some),
        TemporalField::Day => Ok(Some(CivilDateTime::midnight(local.date()))),
        _ => Ok(None),
    }
}

fn trunc_clock_field(field: Option<TemporalField>, local: CivilDateTime, precision: &str) -> Result<CivilDateTime> {
    use TemporalField as F;
    match field {
        Some(F::Hour) => trunc_within_day(local, 3_600_000_000_000),
        Some(F::Minute) => trunc_within_day(local, 60_000_000_000),
        Some(F::Second) => trunc_within_day(local, 1_000_000_000),
        Some(F::Millisecond) => trunc_within_day(local, 1_000_000),
        Some(F::Microsecond) => trunc_within_day(local, 1_000),
        _ => Err(Anomaly::from_code(crate::errors::INVALID_FIELD, format!("Unsupported DATE_TRUNC precision: {precision}"))),
    }
}

fn rebuild_truncated_temporal(source: &Value, truncated: CivilDateTime, zone: ZoneId) -> Result<Value> {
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
        Value::Timestamp { value, unit, timezone, .. } => {
            let per_sec = unit.units_per_second();
            let (secs, nanos) = if timezone.is_some() {
                let offset = zone.offset_at(value.div_euclid(per_sec))?;
                let inst = zone.resolve_local(truncated, Some(offset))?;
                (inst.seconds(), inst.nanos())
            } else {
                (truncated.epoch_second(), truncated.nano())
            };
            let ticks = secs.checked_mul(per_sec)
                .and_then(|s| s.checked_add(i64::from(nanos) / (1_000_000_000 / per_sec)))
                .ok_or_else(overflow)?;
            Value::timestamp(ticks, *unit, timezone.clone())
        }
        _ => Err(time_err("DATE_TRUNC requires date or timestamp")),
    }
}

fn eval_date_trunc(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    if args.iter().any(is_null) { return Ok(Value::Null); }
    let (Some(Value::Utf8(precision)), Some(source)) = (args.first(), args.get(1)) else {
        return Err(time_err("DATE_TRUNC expects (text, temporal[, timezone])"));
    };
    let precision = precision.to_ascii_lowercase();
    if let Some(result) = truncate_interval(source, &precision)? { return Ok(result); }
    let field = field_named(&precision);
    if let Some(result) = truncate_subsecond_timestamp(source, field)? { return Ok(result); }
    let zone = date_trunc_zone(args, source, ctx)?;
    let (local, _) = to_civil_datetime(source, zone)?;
    let truncated = match trunc_calendar_field(field, local, source)? {
        Some(dt) => dt,
        None => trunc_clock_field(field, local, &precision)?,
    };
    rebuild_truncated_temporal(source, truncated, zone)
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

fn strip_maybe(ty: &LogicalType) -> LogicalType {
    match ty {
        LogicalType::Maybe(inner) => inner.as_ref().clone(),
        ty => ty.clone(),
    }
}

fn date_bin_type(args: &[LogicalType]) -> Result<LogicalType> {
    if args.contains(&LogicalType::Nothing) { return Ok(LogicalType::Nothing); }
    if args.contains(&LogicalType::Null) { return Ok(LogicalType::Null); }
    let stride = bin_stride_type(&strip_maybe(super::operand(args, 0)?))
        .ok_or_else(|| time_err("DATE_BIN requires a duration or day-time interval"))?;
    let origin = match args.get(2) { Some(ty) => strip_maybe(ty), None => tstz_ty() };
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
    let Value::Timestamp { value, unit, timezone, .. } = value else {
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

fn bin_stride_parts(stride: &Value) -> Result<(i32, i32, i128)> {
    Ok(match stride {
        Value::IntervalMonthDayMicro { months, days, nanoseconds }
        | Value::IntervalMonthDayNano { months, days, nanoseconds } => (*months, *days, i128::from(*nanoseconds)),
        Value::IntervalDayTime { days, milliseconds } => (0, *days, i128::from(*milliseconds) * 1_000_000),
        Value::Duration { value, unit } => (0, 0, i128::from(*value) * i128::from(1_000_000_000 / unit.units_per_second())),
        _ => return Err(time_err("DATE_BIN requires a duration or day-time interval")),
    })
}

fn bin_stride_nanos(stride: &Value) -> Result<(TimeUnit, i128)> {
    let stride_unit = bin_stride_type(&stride.logical_type())
        .ok_or_else(|| time_err("DATE_BIN requires a duration or day-time interval"))?;
    let (months, days, nanos) = bin_stride_parts(stride)?;
    if months != 0 {
        return Err(Anomaly::from_code(
            crate::errors::CANNOT_NORMALIZE_INTERVAL_WITH_MONTHS,
            "Cannot convert the stride's month component to a fixed number of ticks",
        ));
    }
    let stride_nanos = i128::from(days) * 86_400_000_000_000 + nanos;
    positive_stride(stride_nanos)?;
    Ok((stride_unit, stride_nanos))
}

/// The start of the bin that holds the source, at or before it, exact to the nanosecond. A day of the stride has 24 hours in
/// every zone, so the bins have one width.
fn eval_date_bin(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    if args.iter().any(is_null) { return Ok(Value::Null); }
    let (Some(stride), Some(source)) = (args.first(), args.get(1)) else {
        return Err(time_err("DATE_BIN expects (stride, source[, origin])"));
    };
    let default_origin = Value::instant(0, TimeUnit::Microsecond, "UTC");
    let origin = match args.get(2) { Some(o) => o, None => &default_origin };
    let (source_unit, source_zone) = bin_coordinate(source)?;
    let (origin_unit, origin_zone) = bin_coordinate(origin)?;
    let localize = temporal_step::date_bin_localize_needed(source_zone.is_some(), origin_zone.is_some())
        .then_some(&ctx.timezone);
    let nanos_per = |unit: TimeUnit| i128::from(1_000_000_000 / unit.units_per_second());
    let source_nanos = i128::from(bin_ticks(source, source_unit, localize)?) * nanos_per(source_unit);
    let compared_origin = i128::from(bin_ticks(origin, origin_unit, localize)?) * nanos_per(origin_unit);
    let (stride_unit, stride_nanos) = bin_stride_nanos(stride)?;
    let output_unit = if origin.date_days().is_some() { stride_unit } else { origin_unit.max(stride_unit) };
    let shift = bin_start(source_nanos, compared_origin, stride_nanos) - compared_origin;
    let origin_nanos = i128::from(bin_ticks(origin, origin_unit, None)?) * nanos_per(origin_unit);
    let value = i64::try_from((origin_nanos + shift).div_euclid(nanos_per(output_unit))).map_err(|_| overflow())?;
    Value::timestamp(value, output_unit, origin_zone.map(str::to_owned))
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
    positive_stride(stride)?;
    let bin = bin_start(source, origin, stride);
    i64::try_from(bin).map(Value::I64).map_err(|_| overflow())
}

fn positive_stride(stride: i128) -> Result<()> {
    match temporal_step::positive_stride_verdict(stride) {
        StrideVerdict::Zero => Err(Anomaly::from_code(crate::errors::DIVISION_BY_ZERO, "DATE_BIN stride is zero")),
        StrideVerdict::Negative => Err(Anomaly::from_code(crate::errors::INVALID_ARGUMENT, "DATE_BIN stride must be greater than zero")),
        StrideVerdict::Positive => Ok(()),
    }
}

fn age_type(args: &[LogicalType]) -> Result<LogicalType> {
    let nanos = args.iter().flat_map(LogicalType::legs).any(|ty| {
        matches!(ty, LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Nanosecond, .. }))
    });
    let ty = if nanos { ScalarType::Interval(IntervalUnit::MonthDayNano) } else { ScalarType::IntervalMonthDayMicro };
    let ty = LogicalType::Scalar(ty);
    Ok(if args.iter().any(LogicalType::nullable) { ty.maybe() } else { ty })
}

fn compute_age_parts(end: CivilDateTime, start: CivilDateTime) -> Result<(i32, i32, i64)> {
    let ((ey, em, ed), (sy, sm, sd)) = (end.date().ymd(), start.date().ymd());
    let (before_year, before_month) = temporal_step::age_prev_month(ey, em as u8);
    let Age { months, days, nanos: clock } = age(Apart {
        months: (i64::from(ey) - i64::from(sy)) * 12 + i64::from(em) - i64::from(sm),
        start_day: i64::from(sd),
        end_day: i64::from(ed),
        // Both clocks are less than a day.
        clock: end.nano_of_day() as i64 - start.nano_of_day() as i64,
        month_before: i64::from(CivilDate::month_length(before_year, u32::from(before_month))),
        end_month: i64::from(CivilDate::month_length(ey, em)),
    });
    Ok((i32::try_from(months).map_err(|_| overflow())?, i32::try_from(days).map_err(|_| overflow())?, clock))
}

fn eval_age(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    if args.iter().any(is_null) { return Ok(Value::Null); }
    let today;
    let (end, start) = match args {
        [end, start] => (end, start),
        [start] => { today = eval_current_date(&[], ctx)?; (&today, start) }
        _ => return Err(time_err("AGE expects 1 or 2 arguments")),
    };
    let nanos = [end, start].into_iter().any(|v| matches!(v, Value::Timestamp { unit: TimeUnit::Nanosecond, .. }));
    let (end_dt, _) = to_civil_datetime(end, ctx.timezone)?;
    let (start_dt, _) = to_civil_datetime(start, ctx.timezone)?;
    let (months, days, clock) = compute_age_parts(end_dt, start_dt)?;
    Ok(if nanos {
        Value::IntervalMonthDayNano { months, days, nanoseconds: clock }
    } else {
        Value::IntervalMonthDayMicro { months, days, nanoseconds: clock.div_euclid(1_000) * 1_000 }
    })
}

fn range_bin_coordinate(value: &Value, ctx: &EvalContext<'_>) -> Result<i128> {
    if let Some(day) = value.date_days() {
        return crate::cast::date_timestamp_ticks(day, TimeUnit::Microsecond, Some(&ctx.timezone))
            .map(|micros| i128::from(micros) * 1_000);
    }
    let Value::Timestamp { value, unit, timezone, .. } = value else {
        return Err(time_err("RANGE_BINS bounds and origin must be dates or timestamps"));
    };
    let hz = unit.units_per_second();
    if timezone.is_some() {
        return Ok(i128::from(*value) * i128::from(1_000_000_000 / hz));
    }
    let local = CivilDateTime::from_epoch_second(value.div_euclid(hz), (value.rem_euclid(hz) * (1_000_000_000 / hz)) as u32)?;
    let instant = ctx.timezone.resolve_local(local, None)?;
    Ok(i128::from(instant.seconds()) * 1_000_000_000 + i128::from(instant.nanos()))
}

fn range_bin_stride_micros(stride: &Value) -> Result<i64> {
    let (months, days, nanos) = bin_stride_parts(stride)?;
    if months != 0 {
        return Err(Anomaly::from_code(
            crate::errors::CANNOT_NORMALIZE_INTERVAL_WITH_MONTHS,
            "RANGE_BINS requires a stride without months",
        ));
    }
    let total = i128::from(days) * 86_400_000_000_000 + nanos;
    if total <= 0 || total % 1_000 != 0 {
        return Err(time_err("RANGE_BINS requires a positive stride in whole microseconds"));
    }
    temporal_step::range_bins_stride_micros(total).ok_or_else(overflow)
}

/// The bins of one width over a range, each with the share of the range that it holds, exact to the nanosecond. A bin
/// starts and ends at a whole microsecond, so a stride or an origin inside one is refused.
fn eval_range_bins(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    if args.iter().any(is_null) { return Ok(Value::Null); }
    let (stride, from, to, origin) = match args {
        [stride, from, to] => (stride, from, to, None),
        [stride, from, to, origin] => (stride, from, to, Some(origin)),
        _ => return Err(time_err("RANGE_BINS expects a stride, two bounds and an optional origin")),
    };
    let stride = range_bin_stride_micros(stride)?;
    let from = range_bin_coordinate(from, ctx)?;
    let to = range_bin_coordinate(to, ctx)?;
    let origin_nanos = match origin { Some(o) => range_bin_coordinate(o, ctx)?, None => 0 };
    if origin_nanos % 1_000 != 0 {
        return Err(time_err("RANGE_BINS requires an origin at a whole microsecond"));
    }
    let origin = temporal_step::range_bins_origin_micros(origin_nanos).ok_or_else(overflow)?;
    rtdb_value::list_value::ListValue::time_bins(from, to, stride, origin).map(Value::List)
}

fn eval_epoch_nanos_be(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a] = args else { return Err(time_err("epoch_nanos_be expects 1 argument")); };
    if is_null(a) { return Ok(Value::Null); }
    let Value::Timestamp { value, unit, .. } = a else {
        return Err(time_err("epoch_nanos_be requires timestamp input"));
    };
    let nanos = temporal_step::epoch_nanos_checked(*value, unit.units_per_second()).ok_or_else(overflow)?;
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

fn eval_at_time_zone(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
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
}

fn clock_defs() -> Vec<FunctionDef> {
    let time_ty = LogicalType::Scalar(ScalarType::Time { unit: TimeUnit::Microsecond, bit_width: 64 });
    vec![
        FunctionDef {
            id: ScalarId::CurrentTimestamp,
            names: Nameable::with_aliases("current_timestamp", &["now", "transaction_timestamp", "statement_timestamp"]),
            body: Body::Compute(vec![
                ComputeOverload { params: Params::fixed([]), result: ResultRule::Fixed(tstz_ty()), kernel: Kernel::Elementwise(eval_current_timestamp), volatility: Volatility::Stable },
                ComputeOverload { params: Params::fixed([TypePattern::Int]), result: ResultRule::Fixed(tstz_ty()), kernel: Kernel::Elementwise(eval_current_timestamp), volatility: Volatility::Stable },
            ]),
        },
        FunctionDef {
            id: ScalarId::CurrentDate,
            names: Nameable::named("current_date"),
            body: Body::Compute(vec![ComputeOverload { params: Params::fixed([]), result: ResultRule::Fixed(LogicalType::Scalar(ScalarType::DateDay)), kernel: Kernel::Elementwise(eval_current_date), volatility: Volatility::Stable }]),
        },
        FunctionDef {
            id: ScalarId::CurrentTime,
            names: Nameable::named("current_time"),
            body: Body::Compute(vec![
                ComputeOverload { params: Params::fixed([]), result: ResultRule::Fixed(time_ty.clone()), kernel: Kernel::Elementwise(eval_current_time), volatility: Volatility::Stable },
                ComputeOverload { params: Params::fixed([TypePattern::Int]), result: ResultRule::Fixed(time_ty.clone()), kernel: Kernel::Elementwise(eval_current_time), volatility: Volatility::Stable },
            ]),
        },
        FunctionDef {
            id: ScalarId::CurrentTimezone,
            names: Nameable::named("current_timezone"),
            body: Body::Compute(vec![ComputeOverload { params: Params::fixed([]), result: ResultRule::Fixed(LogicalType::Scalar(ScalarType::Utf8)), kernel: Kernel::Elementwise(eval_current_timezone), volatility: Volatility::Stable }]),
        },
        FunctionDef {
            id: ScalarId::LocalDate,
            names: Nameable::with_aliases("local_date", &["localdate"]),
            body: Body::Compute(vec![ComputeOverload { params: Params::fixed([]), result: ResultRule::Fixed(LogicalType::Scalar(ScalarType::DateDay)), kernel: Kernel::Elementwise(eval_current_date), volatility: Volatility::Stable }]),
        },
        FunctionDef {
            id: ScalarId::LocalTime,
            names: Nameable::with_aliases("local_time", &["localtime"]),
            body: Body::Compute(vec![
                ComputeOverload { params: Params::fixed([]), result: ResultRule::Fixed(time_ty.clone()), kernel: Kernel::Elementwise(eval_local_time), volatility: Volatility::Stable },
                ComputeOverload { params: Params::fixed([TypePattern::Int]), result: ResultRule::Fixed(time_ty), kernel: Kernel::Elementwise(eval_local_time), volatility: Volatility::Stable },
            ]),
        },
        FunctionDef {
            id: ScalarId::LocalTimestamp,
            names: Nameable::with_aliases("local_timestamp", &["localtimestamp"]),
            body: Body::Compute(vec![
                ComputeOverload { params: Params::fixed([]), result: ResultRule::Fixed(ts_local_ty()), kernel: Kernel::Elementwise(eval_local_timestamp), volatility: Volatility::Stable },
                ComputeOverload { params: Params::fixed([TypePattern::Int]), result: ResultRule::Fixed(ts_local_ty()), kernel: Kernel::Elementwise(eval_local_timestamp), volatility: Volatility::Stable },
            ]),
        },
    ]
}

fn extract_and_trunc_defs() -> Vec<FunctionDef> {
    vec![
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
                ComputeOverload { params: Params::fixed([TypePattern::Text, TypePattern::Temporal]), result: ResultRule::SameAsArg(1), kernel: Kernel::Elementwise(eval_date_trunc), volatility: Volatility::Stable },
                ComputeOverload { params: Params::fixed([TypePattern::Text, TypePattern::Interval]), result: ResultRule::SameAsArg(1), kernel: Kernel::Elementwise(eval_date_trunc), volatility: Volatility::Immutable },
                ComputeOverload { params: Params::fixed([TypePattern::Text, TypePattern::ZonedTimestamp, TypePattern::Text]), result: ResultRule::SameAsArg(1), kernel: Kernel::Elementwise(eval_date_trunc), volatility: Volatility::Immutable },
            ]),
        },
    ]
}

fn bin_and_age_defs() -> Vec<FunctionDef> {
    vec![
        FunctionDef {
            id: ScalarId::DateBin,
            names: Nameable::named("date_bin"),
            body: Body::Compute(vec![
                ComputeOverload { params: Params::fixed([TypePattern::Any, TypePattern::Temporal]), result: ResultRule::Derived(date_bin_type), kernel: Kernel::Elementwise(eval_date_bin), volatility: Volatility::Immutable },
                ComputeOverload { params: Params::fixed([TypePattern::Any, TypePattern::Temporal, TypePattern::Temporal]), result: ResultRule::Derived(date_bin_type), kernel: Kernel::Elementwise(eval_date_bin), volatility: Volatility::Immutable },
                ComputeOverload { params: Params::fixed([TypePattern::Int, TypePattern::Int, TypePattern::Int]), result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::I64)), kernel: Kernel::Elementwise(eval_integer_date_bin), volatility: Volatility::Immutable },
            ]),
        },
        FunctionDef {
            id: ScalarId::Age,
            names: Nameable::named("age"),
            body: Body::Compute(vec![
                ComputeOverload { params: Params::fixed([TypePattern::Temporal]), result: ResultRule::Derived(age_type), kernel: Kernel::Elementwise(eval_age), volatility: Volatility::Stable },
                ComputeOverload { params: Params::fixed([TypePattern::Temporal, TypePattern::Temporal]), result: ResultRule::Derived(age_type), kernel: Kernel::Elementwise(eval_age), volatility: Volatility::Stable },
            ]),
        },
        FunctionDef {
            id: ScalarId::RangeBins,
            names: Nameable::named("range_bins"),
            body: Body::Compute([3, 4].into_iter().map(|arity| ComputeOverload {
                params: Params::Fixed(vec![TypePattern::Any; arity]),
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
                kernel: Kernel::Elementwise(eval_at_time_zone),
                volatility: Volatility::Immutable,
            }]),
        },
    ]
}

pub fn defs() -> Vec<FunctionDef> {
    let mut out = clock_defs();
    out.extend(extract_and_trunc_defs());
    out.extend(bin_and_age_defs());
    out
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

/// (Unrun.)
#[cfg(test)]
#[test]
fn a_bin_is_exact_to_the_nanosecond_whatever_the_unit_of_its_source() {
    let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let allocation = rtdb_budget::allocation::AllocationScope::new(&budget).unwrap();
    let ctx = EvalContext {
        budget: &budget,
        allocation: &allocation,
        cancellation: &crate::NeverCancelled,
        statement_instant: crate::StatementInstant::pinned(rtdb_value::instant_text::Instant::new(0, 0).unwrap()),
        timezone: ZoneId::utc(),
        entropy: None,
        names: &crate::EmptyCatalogNames,
        text_scores: None,
        snapshot_token: None,
        principal: Some("test"),
        database: "xtdb",
        search_path: &[],
        server_version: "test",
    };
    let stride = Value::Duration { value: 1_500, unit: TimeUnit::Nanosecond };
    for (source, start) in [(10, 9_000), (0, 0), (-1, -1_500)] {
        let bin = eval_date_bin(&[stride.clone(), Value::instant(source, TimeUnit::Microsecond, "UTC")], &ctx).unwrap();
        assert_eq!(bin, Value::instant(start, TimeUnit::Nanosecond, "UTC"));
    }
}
