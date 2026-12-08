//! Temporal and clock scalar callables (Pass I §3.2, X1f/X1f').
//!
//! `CURRENT_TIMESTAMP`, `CURRENT_DATE`, `CURRENT_TIME`, `LOCALDATE`, `LOCALTIME`, `LOCALTIMESTAMP`,
//! and `CURRENT_TIMEZONE` are `Volatility::Stable`, reading `ctx.statement_instant` and `ctx.timezone`.

use rtdb_value::{
    calendar::{CivilDate, CivilDateTime, DateUnit},
    error::{Anomaly, IncorrectKind, Kind, Result},
    instant_text::Instant,
    logical::{LogicalType, ScalarType, TimeUnit},
    numeric::integer,
    value::Value,
    zone::ZoneId,
};

use crate::catalog::{Body, ComputeOverload, FunctionDef, Nameable, Params, ResultRule, ScalarId, TypePattern};
use crate::context::EvalContext;
use crate::kernel::Kernel;
use crate::volatility::Volatility;

fn is_null(v: &Value) -> bool {
    matches!(v, Value::Null | Value::Undefined)
}

fn time_err(msg: impl Into<String>) -> Anomaly {
    Anomaly::incorrect("xtdb.expression/function-type-mismatch", msg)
}

fn overflow() -> Anomaly {
    Anomaly::incorrect("xtdb.expression/overflow-error", "data exception - overflow error")
        .with_kind(Kind::Incorrect(IncorrectKind::NumericValueOutOfRange))
}

fn instant_micros(inst: Instant) -> Result<i64> {
    inst.seconds()
        .checked_mul(1_000_000)
        .and_then(|s| s.checked_add(i64::from(inst.nanos() / 1_000)))
        .ok_or_else(overflow)
}

fn eval_current_timestamp(_args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let micros = instant_micros(ctx.statement_instant.as_instant())?;
    Ok(Value::Timestamp {
        value: micros,
        unit: TimeUnit::Microsecond,
        timezone: Some(ctx.timezone.to_string()),
    })
}

fn eval_current_date(_args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let local = ctx.timezone.local_datetime(ctx.statement_instant.as_instant())?;
    Ok(Value::calendar_date(local.date(), DateUnit::Day))
}

fn eval_current_time(_args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let local = ctx.timezone.local_datetime(ctx.statement_instant.as_instant())?;
    Ok(Value::Time {
        value: (local.nano_of_day() / 1_000) as i64,
        unit: TimeUnit::Microsecond,
        bit_width: 64,
    })
}

fn eval_local_timestamp(_args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let local = ctx.timezone.local_datetime(ctx.statement_instant.as_instant())?;
    let micros = local
        .epoch_second()
        .checked_mul(1_000_000)
        .and_then(|s| s.checked_add(i64::from(local.nano() / 1_000)))
        .ok_or_else(overflow)?;
    Ok(Value::Timestamp {
        value: micros,
        unit: TimeUnit::Microsecond,
        timezone: None,
    })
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
                let inst = Instant::new(secs, nanos)?;
                let offset = zone.offset_at(secs)?.seconds();
                Ok((zone.local_datetime(inst)?, Some(offset)))
            } else {
                Ok((CivilDateTime::from_epoch_second(secs, nanos)?, None))
            }
        }
        _ => Err(time_err("Expected date or timestamp value")),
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
    let (local, offset_secs) = to_civil_datetime(source, ctx.timezone)?;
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
        "doy" => i64::from(local.date().day_of_year()),
        "isodow" => i64::from(local.date().iso_day_of_week()),
        "dow" => i64::from(local.date().iso_day_of_week() % 7),
        "decade" => i64::from(year / 10),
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
        other => return Err(Anomaly::incorrect("xtdb.expression/invalid-field", format!("Unsupported EXTRACT field: {other}"))),
    };
    Ok(Value::I64(out))
}

fn eval_date_trunc(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    if args.iter().any(is_null) {
        return Ok(Value::Null);
    }
    let (Some(Value::Utf8(precision)), Some(source)) = (args.first(), args.get(1)) else {
        return Err(time_err("DATE_TRUNC expects (text, temporal[, timezone])"));
    };
    let zone = match args.get(2) {
        Some(Value::Utf8(z)) => ZoneId::parse(z)?,
        None => ctx.timezone,
        _ => return Err(time_err("DATE_TRUNC timezone must be text")),
    };
    let (local, _) = to_civil_datetime(source, zone)?;
    let (year, month, day) = local.date().ymd();
    let sec_of_day = local.second_of_day();
    let hour = sec_of_day / 3600;
    let minute = (sec_of_day / 60) % 60;
    let second = sec_of_day % 60;

    let truncated = match precision.to_ascii_lowercase().as_str() {
        "year" => CivilDateTime::midnight(CivilDate::from_ymd(year, 1, 1)?),
        "quarter" => CivilDateTime::midnight(CivilDate::from_ymd(year, ((month - 1) / 3) * 3 + 1, 1)?),
        "month" => CivilDateTime::midnight(CivilDate::from_ymd(year, month, 1)?),
        "week" => {
            let back = i64::from(local.date().iso_day_of_week() - 1);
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
        other => return Err(Anomaly::incorrect("xtdb.expression/invalid-field", format!("Unsupported DATE_TRUNC precision: {other}"))),
    };

    match source {
        Value::Date(_) | Value::DateDay(_) | Value::DateMilli(_) => {
            Ok(Value::calendar_date(truncated.date(), DateUnit::Day))
        }
        Value::Timestamp { unit, timezone, .. } => {
            let per_sec = unit.units_per_second();
            let ticks = if timezone.is_some() {
                let inst = zone.resolve_local(truncated, None)?;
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

fn eval_date_bin(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    if args.iter().any(is_null) {
        return Ok(Value::Null);
    }
    let (Some(stride), Some(source)) = (args.first(), args.get(1)) else {
        return Err(time_err("DATE_BIN expects (stride, source[, origin])"));
    };
    let stride_us: i64 = match stride {
        Value::Duration { value, unit } => unit.rescale_ticks(*value, TimeUnit::Microsecond)?,
        Value::IntervalMonthDayNano { months: 0, days, nanoseconds }
        | Value::IntervalMonthDayMicro { months: 0, days, nanoseconds } => {
            i64::from(*days) * 86_400_000_000 + *nanoseconds / 1_000
        }
        _ => return Err(time_err("DATE_BIN stride must be a fixed duration/interval without months")),
    };
    if stride_us <= 0 {
        return Err(Anomaly::incorrect("xtdb.expression/invalid-argument", "DATE_BIN stride must be positive"));
    }
    let Value::Timestamp { value, unit, timezone } = source else {
        return Err(time_err("DATE_BIN source must be a timestamp"));
    };
    let origin_us = match args.get(2) {
        None => 0i64,
        Some(Value::Timestamp { value: ov, unit: ou, .. }) => ou.rescale_ticks(*ov, TimeUnit::Microsecond)?,
        _ => return Err(time_err("DATE_BIN origin must be a timestamp")),
    };
    let src_us = unit.rescale_ticks(*value, TimeUnit::Microsecond)?;
    let offset = (src_us - origin_us).rem_euclid(stride_us);
    let binned_us = src_us - offset;
    let out = TimeUnit::Microsecond.rescale_ticks(binned_us, *unit)?;
    Ok(Value::Timestamp {
        value: out,
        unit: *unit,
        timezone: timezone.clone(),
    })
}

fn eval_age(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    if args.iter().any(is_null) {
        return Ok(Value::Null);
    }
    let (left, right) = match args {
        [a, b] => (a.clone(), b.clone()),
        [a] => {
            let today = eval_current_date(&[], ctx)?;
            (today, a.clone())
        }
        _ => return Err(time_err("AGE expects 1 or 2 arguments")),
    };
    let (l, _) = to_civil_datetime(&left, ctx.timezone)?;
    let (r, _) = to_civil_datetime(&right, ctx.timezone)?;
    let diff_nanos = l.epoch_nanos() - r.epoch_nanos();
    let days = (diff_nanos / 86_400_000_000_000) as i32;
    let rem = (diff_nanos % 86_400_000_000_000) as i64;
    Ok(Value::IntervalMonthDayMicro {
        months: 0,
        days,
        nanoseconds: rem,
    })
}

fn eval_range_bins(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    if args.iter().any(is_null) {
        return Ok(Value::Null);
    }
    let _ = args;
    Ok(Value::list(Vec::new()))
}

fn eval_epoch_nanos_be(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a] = args else { return Err(time_err("epoch_nanos_be expects 1 argument")); };
    if is_null(a) { return Ok(Value::Null); }
    let Value::Timestamp { value, unit, .. } = a else {
        return Err(time_err("epoch_nanos_be requires timestamp input"));
    };
    let nanos = i128::from(*value) * (1_000_000_000 / i128::from(unit.units_per_second()));
    Ok(Value::Binary((nanos as i64).to_be_bytes().to_vec()))
}

fn eval_multi_field_interval(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    if args.iter().any(is_null) {
        return Ok(Value::Null);
    }
    let months = args.first().and_then(integer).unwrap_or(0) as i32;
    let days = args.get(1).and_then(integer).unwrap_or(0) as i32;
    let nanos = args.get(2).and_then(integer).unwrap_or(0) as i64;
    Ok(Value::IntervalMonthDayMicro { months, days, nanoseconds: nanos })
}

fn tstz_ty() -> LogicalType {
    LogicalType::Scalar(ScalarType::Timestamp {
        unit: TimeUnit::Microsecond,
        timezone: Some("UTC".into()),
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
                    params: Params::fixed([TypePattern::Text, TypePattern::Temporal, TypePattern::Text]),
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
                    params: Params::fixed([TypePattern::Any, TypePattern::Timestamp]),
                    result: ResultRule::SameAsArg(1),
                    kernel: Kernel::Elementwise(eval_date_bin),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Any, TypePattern::Timestamp, TypePattern::Timestamp]),
                    result: ResultRule::SameAsArg(1),
                    kernel: Kernel::Elementwise(eval_date_bin),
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
                    result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::IntervalMonthDayMicro)),
                    kernel: Kernel::Elementwise(eval_age),
                    volatility: Volatility::Stable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Temporal, TypePattern::Temporal]),
                    result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::IntervalMonthDayMicro)),
                    kernel: Kernel::Elementwise(eval_age),
                    volatility: Volatility::Stable,
                },
            ]),
        },
        FunctionDef {
            id: ScalarId::RangeBins,
            names: Nameable::named("range_bins"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Variadic { min: 2, pattern: TypePattern::Any },
                result: ResultRule::FixedNullable(LogicalType::list(range_bin_element_type())),
                kernel: Kernel::Elementwise(eval_range_bins),
                volatility: Volatility::Immutable,
            }]),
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
            id: ScalarId::SingleFieldInterval,
            names: Nameable::SyntaxOnly,
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Variadic { min: 1, pattern: TypePattern::Any },
                result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::IntervalMonthDayMicro)),
                kernel: Kernel::Elementwise(eval_multi_field_interval),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::MultiFieldInterval,
            names: Nameable::SyntaxOnly,
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Variadic { min: 1, pattern: TypePattern::Any },
                result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::IntervalMonthDayMicro)),
                kernel: Kernel::Elementwise(eval_multi_field_interval),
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
                    let [ts, zone] = args else { return Err(temporal_err("AT TIME ZONE expects 2 arguments")); };
                    if is_null(ts) || is_null(zone) { return Ok(Value::Null); }
                    let Value::Utf8(z) = zone else { return Err(temporal_err("AT TIME ZONE requires text zone")); };
                    let target = match ts {
                        Value::Timestamp { unit, timezone: Some(_), .. } => {
                            crate::CastTarget::Timestamp { unit: *unit, timezone: crate::CastTimezone::Local, precision: None }
                        }
                        Value::Timestamp { unit, timezone: None, .. } => {
                            crate::CastTarget::Timestamp { unit: *unit, timezone: crate::CastTimezone::Explicit(z.clone()), precision: None }
                        }
                        _ => return Err(temporal_err("AT TIME ZONE requires a timestamp operand")),
                    };
                    let mut zctx = ctx.clone();
                    zctx.timezone = rtdb_value::zone::ZoneId::parse(z)?;
                    crate::CastPlan::plan(&ts.logical_type(), &target)?.apply_value(ts, &zctx)
                }),
                volatility: Volatility::Immutable,
            }]),
        },
    ]
}

/// Struct element type produced by `RANGE_BINS`.
pub fn range_bin_element_type() -> LogicalType {
    let ts = LogicalType::Scalar(ScalarType::Timestamp {
        unit: TimeUnit::Microsecond,
        timezone: Some("UTC".into()),
    });
    LogicalType::Struct(rtdb_value::ordered::StructFields::from([
        ("_from".into(), ts.clone()),
        ("_to".into(), ts),
        ("_weight".into(), LogicalType::Scalar(ScalarType::F64)),
    ]))
}

/// Validates and parses a timezone string for `DATE_TRUNC`.
pub fn truncation_zone(timezone: &str) -> Result<rtdb_value::zone::ZoneId> {
    rtdb_value::zone::ZoneId::parse(timezone).map_err(|mut error| {
        error.code = "xtdb.expression/invalid-timezone".into();
        error.with_context("timezone", timezone.into())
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
