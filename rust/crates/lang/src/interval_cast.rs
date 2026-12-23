//! SQL interval conversion under a bound qualifier.

use bigdecimal::RoundingMode;
use num_traits::ToPrimitive;
use regex::Regex;
use rtdb_value::{
    error::{Anomaly, Result},
    errors::OVERFLOW_ERROR,
    logical::{IntervalUnit, LogicalType, ScalarType},
    numeric::integer,
    temporal_text::interval_parts,
    value::Value,
};

use crate::{EvalContext, IntervalField as F, IntervalQualifier, errors};

fn interval_overflow() -> Anomaly {
    Anomaly::from_code(OVERFLOW_ERROR, "data exception - overflow error")
}

#[derive(Clone, Copy)]
struct IntervalParts {
    months: i32,
    days: i32,
    nanos: i64,
}

const SECOND: i128 = 1_000_000_000;
const DAY: i128 = 86_400 * SECOND;

pub(crate) fn cast(
    value: &Value,
    qualifier: &IntervalQualifier,
    context: &EvalContext<'_>,
) -> Result<Value> {
    let source = value.logical_type();
    qualifier.validate_source(&source)?;
    let LogicalType::Scalar(target) = qualifier.result_type(&source) else {
        return Err(Anomaly::from_code(errors::INVALID_CAST, "The interval qualifier does not yield an interval"));
    };
    let parts = if let Value::Utf8(text) = value {
        let scratch = context.allocation.scratch();
        scratch.reserve(text.len().checked_mul(8).ok_or_else(interval_overflow)?)?;
        if qualifier.end.is_some() {
            multi(text, qualifier)?
        } else {
            single(text, qualifier.start)?
        }
    } else if let Some(value) = integer(value) {
        integer_interval(
            i64::try_from(value).map_err(|_| interval_overflow())?,
            qualifier.start,
        )?
    } else if let Value::Duration { value, unit } = value {
        let nanos = i128::from(*value) * (SECOND / i128::from(unit.units_per_second()));
        let nanos = if matches!(target, ScalarType::IntervalMonthDayMicro) {
            nanos / 1000 * 1000
        } else {
            nanos
        };
        normalize(
            IntervalParts {
                months: 0,
                days: 0,
                nanos: i64::try_from(nanos).map_err(|_| interval_overflow())?,
            },
            qualifier,
        )?
    } else if let Some((months, days, nanos)) = interval_parts(value) {
        normalize(
            IntervalParts {
                months,
                days,
                nanos,
            },
            qualifier,
        )?
    } else {
        return Err(Anomaly::from_code(
            errors::INVALID_CAST,
            "Cannot cast this value to an interval",
        ));
    };
    let IntervalParts {
        months,
        days,
        nanos: nanoseconds,
    } = parts;
    Ok(match target {
        ScalarType::Interval(IntervalUnit::YearMonth) => Value::IntervalYearMonth(months),
        ScalarType::Interval(IntervalUnit::MonthDayNano) => Value::IntervalMonthDayNano {
            months,
            days,
            nanoseconds,
        },
        ScalarType::IntervalMonthDayMicro => Value::IntervalMonthDayMicro {
            months,
            days,
            nanoseconds,
        },
        _ => return Err(Anomaly::from_code(errors::INVALID_CAST, "The interval qualifier does not yield an interval")),
    })
}

fn integer_interval(value: i64, field: F) -> Result<IntervalParts> {
    let mut result = IntervalParts {
        months: 0,
        days: 0,
        nanos: 0,
    };
    match field {
        F::Year => {
            result.months = i32::try_from(value)
                .map_err(|_| interval_overflow())?
                .checked_mul(12)
                .ok_or_else(interval_overflow)?
        }
        F::Month => result.months = i32::try_from(value).map_err(|_| interval_overflow())?,
        F::Day => result.days = i32::try_from(value).map_err(|_| interval_overflow())?,
        F::Hour | F::Minute | F::Second => {
            result.nanos = i64::try_from(
                i128::from(value)
                    * SECOND
                    * match field {
                        F::Hour => 3600,
                        F::Minute => 60,
                        _ => 1,
                    },
            )
            .map_err(|_| interval_overflow())?
        }
    }
    Ok(result)
}

fn single(text: &str, field: F) -> Result<IntervalParts> {
    if field != F::Second {
        let invalid = || {
            Anomaly::from_code(errors::INVALID_INTERVAL, "Parse error. Single field INTERVAL string must contain a positive or negative integer.").with_context("interval", text.into())
        };
        let normalized = rtdb_value::decimal_text::decimal_spelling(text).map_err(|_| invalid())?;
        let value = normalized.ascii().parse::<i32>().map_err(|_| invalid())?;
        return integer_interval(i64::from(value), field);
    }
    let decimal = rtdb_value::decimal_text::parse_decimal(text).map_err(|_| {
        Anomaly::from_code(errors::INVALID_INTERVAL, "Parse error. SECOND INTERVAL string must contain a positive or negative integer or decimal.")
            .with_context("interval", text.into())
    })?;
    let (coefficient, scale) = decimal.as_bigint_and_scale();
    let nanos = if coefficient.bits() == 0 || scale > 9 && (scale - 9) as u64 >= coefficient.bits()
    {
        0
    } else {
        if scale < -10 {
            return Err(interval_overflow());
        }
        decimal
            .with_scale_round(9, RoundingMode::Down)
            .into_bigint_and_exponent()
            .0
            .to_i64()
            .ok_or_else(interval_overflow)?
    };
    Ok(IntervalParts {
        months: 0,
        days: 0,
        nanos,
    })
}

fn normalize(parts: IntervalParts, qualifier: &IntervalQualifier) -> Result<IntervalParts> {
    if qualifier.year_month() {
        let months = match (qualifier.start, qualifier.end) {
            (F::Year, None) => parts.months / 12 * 12,
            (F::Year, Some(F::Month)) | (F::Month, None) => parts.months,
            _ => return Err(invalid(qualifier)),
        };
        return Ok(IntervalParts {
            months,
            days: 0,
            nanos: 0,
        });
    }
    if parts.months != 0 {
        return Err(Anomaly::from_code(
            errors::CANNOT_NORMALIZE_INTERVAL_WITH_MONTHS,
            "Cannot normalize month-day-micro/nano interval with non-zero month component",
        ));
    }
    let nanos = i128::from(parts.nanos);
    let whole_days = nanos / DAY;
    let days = i128::from(parts.days);
    let second_precision = || {
        alter_interval_precision(
            nanos,
            qualifier
                .fractional_precision
                .ok_or_else(interval_overflow)?,
        )
    };
    let (days, nanos) = match (qualifier.start, qualifier.end) {
        (F::Day, None) => (days + whole_days, 0),
        (F::Day, Some(F::Hour)) => (
            days + whole_days,
            nanos / (3600 * SECOND) % 24 * 3600 * SECOND,
        ),
        (F::Day, Some(F::Minute)) => (
            days + whole_days,
            nanos / (60 * SECOND) % 1440 * 60 * SECOND,
        ),
        (F::Day, Some(F::Second)) => (days + whole_days, second_precision()? - whole_days * DAY),
        (F::Hour, None) => (0, nanos / (3600 * SECOND) * 3600 * SECOND + days * DAY),
        (F::Hour, Some(F::Minute)) | (F::Minute, None) => {
            (0, nanos / (60 * SECOND) * 60 * SECOND + days * DAY)
        }
        (F::Hour | F::Minute, Some(F::Second)) | (F::Second, None) => {
            (0, second_precision()? + days * DAY)
        }
        _ => return Err(invalid(qualifier)),
    };
    Ok(IntervalParts {
        months: 0,
        days: i32::try_from(days).map_err(|_| interval_overflow())?,
        nanos: i64::try_from(nanos).map_err(|_| interval_overflow())?,
    })
}

fn alter_interval_precision(nanos: i128, precision: i64) -> Result<i128> {
    let precision = crate::fractional_precision(precision, true)?;
    let factor = 10i128.pow(9 - precision);
    Ok(nanos.div_euclid(factor) * factor)
}

fn invalid(qualifier: &IntervalQualifier) -> Anomaly {
    Anomaly::from_code(
        errors::INVALID_INTERVAL_STRING,
        "Cannot parse interval, incorrect format.",
    )
    .with_context("start-unit", qualifier.start.name().into())
    .with_context("end-unit", qualifier.end.map(|end| end.name()).into())
}

fn multi(text: &str, qualifier: &IntervalQualifier) -> Result<IntervalParts> {
    let pattern = match (qualifier.start, qualifier.end) {
        (F::Year, Some(F::Month)) => r"^([-+]?)([0-9]+)-([0-9]+)$",
        (F::Day, Some(F::Hour)) => r"^([-+]?)([0-9]+) ([0-9]+)$",
        (F::Day, Some(F::Minute)) => r"^([-+]?)([0-9]+) ([0-9]+):([0-9]+)$",
        (F::Day, Some(F::Second)) => r"^([-+]?)([0-9]+) ([0-9]+):([0-9]+):([0-9]+)(?:\.([0-9]+))?$",
        (F::Hour, Some(F::Minute)) => r"^([-+]?)([0-9]+):([0-9]+)$",
        (F::Hour, Some(F::Second)) => r"^([-+]?)([0-9]+):([0-9]+):([0-9]+)(?:\.([0-9]+))?$",
        (F::Minute, Some(F::Second)) => r"^([-+]?)([0-9]+):([0-9]+)(?:\.([0-9]+))?$",
        _ => return Err(invalid(qualifier)),
    };
    let regex = Regex::new(pattern)
        .map_err(|error| Anomaly::from_code(errors::REGEX_LIMIT, error.to_string()))?;
    let captures = regex.captures(text).ok_or_else(|| invalid(qualifier))?;
    let part = |index| -> Result<i128> {
        captures
            .get(index)
            .ok_or_else(|| invalid(qualifier))?
            .as_str()
            .parse::<i32>()
            .map(i128::from)
            .map_err(|_| interval_overflow())
    };
    let sign = if captures.get(1).is_some_and(|sign| sign.as_str() == "-") { -1i128 } else { 1 };
    let (months, days, seconds, fraction): (i128, i128, i128, Option<regex::Match<'_>>) =
        match (qualifier.start, qualifier.end) {
            (F::Year, Some(F::Month)) => (part(2)? * 12 + part(3)?, 0, 0, None),
            (F::Day, Some(F::Hour)) => (0, part(2)?, part(3)? * 3600, None),
            (F::Day, Some(F::Minute)) => (0, part(2)?, part(3)? * 3600 + part(4)? * 60, None),
            (F::Day, Some(F::Second)) => (
                0,
                part(2)?,
                part(3)? * 3600 + part(4)? * 60 + part(5)?,
                captures.get(6),
            ),
            (F::Hour, Some(F::Minute)) => (0, 0, part(2)? * 3600 + part(3)? * 60, None),
            (F::Hour, Some(F::Second)) => (
                0,
                0,
                part(2)? * 3600 + part(3)? * 60 + part(4)?,
                captures.get(5),
            ),
            (F::Minute, Some(F::Second)) => (0, 0, part(2)? * 60 + part(3)?, captures.get(4)),
            _ => return Err(invalid(qualifier)),
        };
    let fraction = if let Some(fraction) = fraction {
        let precision = crate::fractional_precision(
            qualifier
                .fractional_precision
                .ok_or_else(interval_overflow)?,
            true,
        )?;
        let digits = fraction.as_str();
        let count = digits.len().min(precision as usize);
        let value = digits
            .bytes()
            .take(count)
            .fold(0i128, |value, digit| value * 10 + i128::from(digit - b'0'));
        value * 10i128.pow(9 - count as u32)
    } else {
        0
    };
    let nanos = i64::try_from(seconds * SECOND + fraction).map_err(|_| interval_overflow())?;
    Ok(IntervalParts {
        months: i32::try_from(sign * months).map_err(|_| interval_overflow())?,
        days: i32::try_from(sign * days).map_err(|_| interval_overflow())?,
        nanos: if sign < 0 {
            nanos.checked_neg().ok_or_else(interval_overflow)?
        } else {
            nanos
        },
    })
}
