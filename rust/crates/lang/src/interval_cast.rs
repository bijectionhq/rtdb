//! SQL interval conversion under a bound qualifier.

use bigdecimal::RoundingMode;
use num_traits::ToPrimitive;
use regex::Regex;
use rtdb_value::{
    cut_tick::{Cut, cut_tick},
    day_carry::{DAY, carried},
    error::{Anomaly, Result},
    logical::{IntervalUnit, LogicalType, ScalarType},
    numeric::integer,
    temporal_text::interval_parts,
    value::Value,
};

use crate::{EvalContext, IntervalField as F, IntervalQualifier, errors::{self, overflow}, interval_fields::{Fields, IntervalParts, measured}};

const SECOND: i128 = 1_000_000_000;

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
        scratch.reserve(text.len().checked_mul(8).ok_or_else(overflow)?)?;
        let read = if qualifier.end.is_some() { multi(text, qualifier)? } else { single(text, qualifier.start)? };
        normalize(read, qualifier)?
    } else if let Some(value) = integer(value) {
        integer_interval(
            i64::try_from(value).map_err(|_| overflow())?,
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
                nanos: i64::try_from(nanos).map_err(|_| overflow())?,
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
    let none = Fields::default();
    measured(false, match field {
        F::Year => Fields { years: value, ..none },
        F::Month => Fields { months: value, ..none },
        F::Day => Fields { days: value, ..none },
        F::Hour => Fields { hours: value, ..none },
        F::Minute => Fields { minutes: value, ..none },
        F::Second => Fields { seconds: value, ..none },
    }).ok_or_else(overflow)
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
            return Err(overflow());
        }
        decimal
            .with_scale_round(9, RoundingMode::Down)
            .into_bigint_and_exponent()
            .0
            .to_i64()
            .ok_or_else(overflow)?
    };
    Ok(IntervalParts {
        months: 0,
        days: 0,
        nanos,
    })
}

/// The interval in the fields of the qualifier. An interval and the text of one both pass here, so one interval has one
/// result, and a negative one becomes the negative of what its size becomes.
fn normalize(parts: IntervalParts, qualifier: &IntervalQualifier) -> Result<IntervalParts> {
    if qualifier.year_month() {
        let months = match (qualifier.start, qualifier.end) {
            (F::Year, None) => {
                let years = cut_tick(i64::from(parts.months), 12, Cut::TowardZero).ok_or_else(overflow)?;
                i32::try_from(years).map_err(|_| overflow())?
            }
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
    let tick = match qualifier.end.unwrap_or(qualifier.start) {
        F::Day => DAY,
        F::Hour => DAY / 24,
        F::Minute => DAY / 1440,
        F::Second => {
            let digits = qualifier.fractional_precision.ok_or_else(overflow)?;
            10i64.pow(9 - crate::fractional_precision(digits, true)?)
        }
        F::Year | F::Month => return Err(invalid(qualifier)),
    };
    let (days, nanos) = if qualifier.start == F::Day {
        carried(parts.days, parts.nanos, tick).ok_or_else(overflow)?
    } else {
        let cut = cut_tick(parts.nanos, tick, Cut::TowardZero).ok_or_else(overflow)?;
        let nanos = i128::from(cut) + i128::from(parts.days) * i128::from(DAY);
        (0, i64::try_from(nanos).map_err(|_| overflow())?)
    };
    Ok(IntervalParts { months: 0, days, nanos })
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
    let part = |index| -> Result<i64> {
        captures
            .get(index)
            .ok_or_else(|| invalid(qualifier))?
            .as_str()
            .parse::<i32>()
            .map(i64::from)
            .map_err(|_| overflow())
    };
    let negative = captures.get(1).is_some_and(|sign| sign.as_str() == "-");
    let none = Fields::default();
    let (fields, fraction): (Fields, Option<regex::Match<'_>>) = match (qualifier.start, qualifier.end) {
        (F::Year, Some(F::Month)) => (Fields { years: part(2)?, months: part(3)?, ..none }, None),
        (F::Day, Some(F::Hour)) => (Fields { days: part(2)?, hours: part(3)?, ..none }, None),
        (F::Day, Some(F::Minute)) => (Fields { days: part(2)?, hours: part(3)?, minutes: part(4)?, ..none }, None),
        (F::Day, Some(F::Second)) =>
            (Fields { days: part(2)?, hours: part(3)?, minutes: part(4)?, seconds: part(5)?, ..none }, captures.get(6)),
        (F::Hour, Some(F::Minute)) => (Fields { hours: part(2)?, minutes: part(3)?, ..none }, None),
        (F::Hour, Some(F::Second)) => (Fields { hours: part(2)?, minutes: part(3)?, seconds: part(4)?, ..none }, captures.get(5)),
        (F::Minute, Some(F::Second)) => (Fields { minutes: part(2)?, seconds: part(3)?, ..none }, captures.get(4)),
        _ => return Err(invalid(qualifier)),
    };
    // A digit behind the ninth is less than a nanosecond.
    let billionths = fraction.map_or(0, |fraction| {
        let digits = fraction.as_str().bytes().chain(std::iter::repeat(b'0'));
        digits.take(9).fold(0i64, |value, digit| value * 10 + i64::from(digit - b'0'))
    });
    measured(negative, Fields { billionths, ..fields }).ok_or_else(overflow)
}
