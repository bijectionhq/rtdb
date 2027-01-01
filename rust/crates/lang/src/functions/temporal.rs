//! Temporal and clock scalar callables (Pass I §3.2, X1f/X1f').
//!
//! `CURRENT_TIMESTAMP`, `CURRENT_DATE`, `CURRENT_TIME`, `LOCALDATE`, `LOCALTIME`, `LOCALTIMESTAMP`,
//! and `CURRENT_TIMEZONE` are `Volatility::Stable`, reading `ctx.statement_instant` and `ctx.timezone`.

#[cfg(feature = "eval")]
mod execution;
#[cfg(feature = "eval")]
use execution::{
    eval_current_timestamp, eval_current_date, eval_current_time, eval_local_time, eval_local_timestamp,
    eval_current_timezone, eval_sql_second, eval_sql_epoch, eval_extract, eval_date_trunc, eval_date_bin,
    eval_integer_date_bin, eval_age, eval_range_bins, eval_epoch_nanos_be, eval_at_time_zone,
};
use crate::temporal_step::{self, ClockUnitTag};
use rtdb_storage_encoding::logical::{LogicalType, ScalarType, TimeUnit, IntervalUnit};
use rtdb_value::error::{Anomaly, Result};
use crate::catalog::{Body, ComputeOverload, FunctionDef, Nameable, Params, ResultRule, ScalarId, TypePattern};
use crate::kernel::{Kernel, RowFn};
use crate::volatility::Volatility;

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
    if crate::types::is_null_only(source) { return Ok(source.clone()); }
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
    Ok(nullable_temporal(args, bin_output_type(origin, stride)?))
}

fn bin_output_type(origin: LogicalType, stride: TimeUnit) -> Result<LogicalType> {
    let (unit, timezone) = match origin {
        LogicalType::Scalar(ScalarType::Timestamp { unit, timezone }) => (unit.max(stride), timezone),
        LogicalType::Scalar(ScalarType::DateDay | ScalarType::DateMilli) => (stride, None),
        _ => return Err(time_err("DATE_BIN origin must be a date or timestamp")),
    };
    Ok(LogicalType::Scalar(ScalarType::Timestamp { unit, timezone }))
}

fn nullable_temporal(args: &[LogicalType], result: LogicalType) -> LogicalType {
    if args.iter().any(LogicalType::nullable) { result.maybe() } else { result }
}

fn age_type(args: &[LogicalType]) -> Result<LogicalType> {
    let nanos = args.iter().flat_map(LogicalType::legs).any(|ty| {
        matches!(ty, LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Nanosecond, .. }))
    });
    let ty = if nanos { ScalarType::Interval(IntervalUnit::MonthDayNano) } else { ScalarType::IntervalMonthDayMicro };
    let ty = LogicalType::Scalar(ty);
    Ok(nullable_temporal(args, ty))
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

fn clock_defs() -> Vec<FunctionDef> {
    let time_ty = LogicalType::Scalar(ScalarType::Time { unit: TimeUnit::Microsecond, bit_width: 64 });
    let clock = |params, ty, read| super::overload(
        params, ResultRule::Fixed(ty), Kernel::Elementwise(read), Volatility::Stable,
    );
    vec![
        super::compute(ScalarId::CurrentTimestamp, Nameable::with_aliases("current_timestamp", &["now", "transaction_timestamp", "statement_timestamp"]), vec![
            clock(Params::fixed([]), tstz_ty(), callback!(eval_current_timestamp)),
            clock(Params::fixed([TypePattern::Int]), tstz_ty(), callback!(eval_current_timestamp)),
        ]),
        super::compute(ScalarId::CurrentDate, Nameable::named("current_date"), vec![clock(Params::fixed([]), LogicalType::Scalar(ScalarType::DateDay), callback!(eval_current_date))]),
        super::compute(ScalarId::CurrentTime, Nameable::named("current_time"), vec![
            clock(Params::fixed([]), time_ty.clone(), callback!(eval_current_time)),
            clock(Params::fixed([TypePattern::Int]), time_ty.clone(), callback!(eval_current_time)),
        ]),
        super::compute(ScalarId::CurrentTimezone, Nameable::named("current_timezone"), vec![clock(Params::fixed([]), LogicalType::Scalar(ScalarType::Utf8), callback!(eval_current_timezone))]),
        super::compute(ScalarId::LocalDate, Nameable::with_aliases("local_date", &["localdate"]), vec![clock(Params::fixed([]), LogicalType::Scalar(ScalarType::DateDay), callback!(eval_current_date))]),
        super::compute(ScalarId::LocalTime, Nameable::with_aliases("local_time", &["localtime"]), vec![
            clock(Params::fixed([]), time_ty.clone(), callback!(eval_local_time)),
            clock(Params::fixed([TypePattern::Int]), time_ty, callback!(eval_local_time)),
        ]),
        super::compute(ScalarId::LocalTimestamp, Nameable::with_aliases("local_timestamp", &["localtimestamp"]), vec![
            clock(Params::fixed([]), ts_local_ty(), callback!(eval_local_timestamp)),
            clock(Params::fixed([TypePattern::Int]), ts_local_ty(), callback!(eval_local_timestamp)),
        ]),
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
                kernel: Kernel::Elementwise(callback!(eval_extract)),
                volatility: Volatility::Stable,
            }]),
        },
        seconds_def(ScalarId::SqlSecond, second_type, callback!(eval_sql_second)),
        seconds_def(ScalarId::SqlEpoch, epoch_type, callback!(eval_sql_epoch)),
        FunctionDef {
            id: ScalarId::DateTrunc,
            names: Nameable::named("date_trunc"),
            body: Body::Compute(vec![
                ComputeOverload { params: Params::fixed([TypePattern::Text, TypePattern::Temporal]), result: ResultRule::SameAsArg(1), kernel: Kernel::Elementwise(callback!(eval_date_trunc)), volatility: Volatility::Stable },
                ComputeOverload { params: Params::fixed([TypePattern::Text, TypePattern::Interval]), result: ResultRule::SameAsArg(1), kernel: Kernel::Elementwise(callback!(eval_date_trunc)), volatility: Volatility::Immutable },
                ComputeOverload { params: Params::fixed([TypePattern::Text, TypePattern::ZonedTimestamp, TypePattern::Text]), result: ResultRule::SameAsArg(1), kernel: Kernel::Elementwise(callback!(eval_date_trunc)), volatility: Volatility::Immutable },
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
                ComputeOverload { params: Params::fixed([TypePattern::Any, TypePattern::Temporal]), result: ResultRule::Derived(date_bin_type), kernel: Kernel::Elementwise(callback!(eval_date_bin)), volatility: Volatility::Immutable },
                ComputeOverload { params: Params::fixed([TypePattern::Any, TypePattern::Temporal, TypePattern::Temporal]), result: ResultRule::Derived(date_bin_type), kernel: Kernel::Elementwise(callback!(eval_date_bin)), volatility: Volatility::Immutable },
                ComputeOverload { params: Params::fixed([TypePattern::Int, TypePattern::Int, TypePattern::Int]), result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::I64)), kernel: Kernel::Elementwise(callback!(eval_integer_date_bin)), volatility: Volatility::Immutable },
            ]),
        },
        FunctionDef {
            id: ScalarId::Age,
            names: Nameable::named("age"),
            body: Body::Compute(vec![
                ComputeOverload { params: Params::fixed([TypePattern::Temporal]), result: ResultRule::Derived(age_type), kernel: Kernel::Elementwise(callback!(eval_age)), volatility: Volatility::Stable },
                ComputeOverload { params: Params::fixed([TypePattern::Temporal, TypePattern::Temporal]), result: ResultRule::Derived(age_type), kernel: Kernel::Elementwise(callback!(eval_age)), volatility: Volatility::Stable },
            ]),
        },
        FunctionDef {
            id: ScalarId::RangeBins,
            names: Nameable::named("range_bins"),
            body: Body::Compute([3, 4].into_iter().map(|arity| ComputeOverload {
                params: Params::Fixed(vec![TypePattern::Any; arity]),
                result: ResultRule::FixedNullable(LogicalType::list(range_bin_element_type())),
                kernel: Kernel::Elementwise(callback!(eval_range_bins)),
                volatility: Volatility::Stable,
            }).collect()),
        },
        FunctionDef {
            id: ScalarId::EpochNanosBe,
            names: Nameable::named("epoch_nanos_be"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Timestamp]),
                result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Binary)),
                kernel: Kernel::Elementwise(callback!(eval_epoch_nanos_be)),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::AtTimeZone,
            names: Nameable::SyntaxOnly,
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Timestamp, TypePattern::Text]),
                result: ResultRule::FixedNullable(ts_local_ty()),
                kernel: Kernel::Elementwise(callback!(eval_at_time_zone)),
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
    rtdb_storage_encoding::list_value::TimeBins::element_type()
}

/// Validates and parses a timezone string for `DATE_TRUNC`.
pub fn truncation_zone(timezone: &str) -> Result<rtdb_storage_encoding::zone::ZoneId> {
    rtdb_storage_encoding::zone::ZoneId::parse(timezone).map_err(|error| {
        rtdb_value::error::Anomaly::from_code(crate::errors::INVALID_TIMEZONE, error.message.unwrap_or_default())
            .with_context("timezone", timezone.into())
    })
}

/// Validates and canonicalizes an IANA or fixed-offset timezone string.
pub fn normalize_timezone(timezone: &str) -> Result<String> {
    Ok(rtdb_storage_encoding::zone::ZoneId::parse(timezone)?.to_string())
}
