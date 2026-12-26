//! SQL interval conversion under a bound qualifier.

use bigdecimal::RoundingMode;
use num_traits::ToPrimitive;
use regex::Regex;
use rtdb_value::{
    cut_tick::{Cut, cut_tick},
    day_carry::carried,
    error::{Anomaly, Result},
    logical::{IntervalUnit, LogicalType, ScalarType},
    numeric::integer,
    temporal_text::interval_parts,
    value::Value,
};

use crate::{
    EvalContext, IntervalField as F, IntervalQualifier,
    errors::{self, overflow},
    interval_fields::{
        Fields, IntervalParts, IntervalText, Normalization, SecondScale, compound, compound_pattern, duration_nanos,
        fraction_slot, integer_interval, interval_scratch, interval_text, measured, negative_sign, normalization,
        second_fraction, second_scale, whole_field, whole_slot, with_days,
    },
};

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
        scratch.reserve(interval_scratch(text.len()).ok_or_else(overflow)?)?;
        let read = match interval_text(qualifier.start, qualifier.end) {
            IntervalText::Qualified => multi(text, qualifier)?,
            IntervalText::Whole(field) => whole_text(text, field)?,
            IntervalText::Seconds => seconds_text(text)?,
        };
        normalize(read, qualifier)?
    } else if let Some(value) = integer(value) {
        integer_interval(value, qualifier.start).ok_or_else(overflow)?
    } else if let Value::Duration { value, unit } = value {
        let micros = matches!(target, ScalarType::IntervalMonthDayMicro);
        let nanos = duration_nanos(unit.nanos(*value), micros).ok_or_else(overflow)?;
        normalize(
            IntervalParts {
                months: 0,
                days: 0,
                nanos,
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

fn whole_text(text: &str, field: F) -> Result<IntervalParts> {
    let invalid = || {
        Anomaly::from_code(errors::INVALID_INTERVAL, "Parse error. Single field INTERVAL string must contain a positive or negative integer.").with_context("interval", text.into())
    };
    let normalized = rtdb_value::decimal_text::decimal_spelling(text).map_err(|_| invalid())?;
    let value = normalized.ascii().parse::<i32>().map_err(|_| invalid())?;
    integer_interval(i128::from(value), field).ok_or_else(overflow)
}

fn seconds_text(text: &str) -> Result<IntervalParts> {
    let decimal = rtdb_value::decimal_text::parse_decimal(text).map_err(|_| {
        Anomaly::from_code(errors::INVALID_INTERVAL, "Parse error. SECOND INTERVAL string must contain a positive or negative integer or decimal.")
            .with_context("interval", text.into())
    })?;
    let (coefficient, scale) = decimal.as_bigint_and_scale();
    let nanos = match second_scale(coefficient.bits(), scale) {
        SecondScale::Zero => 0,
        SecondScale::Overflow => return Err(overflow()),
        SecondScale::Truncate => decimal
            .with_scale_round(9, RoundingMode::Down)
            .into_bigint_and_exponent()
            .0
            .to_i64()
            .ok_or_else(overflow)?,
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
    use Normalization as N;
    let (tick, carry) = match normalization(qualifier.start, qualifier.end, parts.months) {
        N::Years => {
            let years = cut_tick(i64::from(parts.months), 12, Cut::TowardZero).ok_or_else(overflow)?;
            let months = i32::try_from(years).map_err(|_| overflow())?;
            return Ok(IntervalParts { months, days: 0, nanos: 0 });
        }
        N::Months => return Ok(IntervalParts { months: parts.months, days: 0, nanos: 0 }),
        N::Invalid => return Err(invalid(qualifier)),
        N::HasMonths => return Err(Anomaly::from_code(
            errors::CANNOT_NORMALIZE_INTERVAL_WITH_MONTHS,
            "Cannot normalize month-day-micro/nano interval with non-zero month component",
        )),
        N::Clock { tick, carry } => (tick, carry),
        N::Fractional { carry } => {
            let digits = qualifier.fractional_precision.ok_or_else(overflow)?;
            let (_, tick) = crate::cast_step::fraction_unit(crate::fractional_precision(digits, true)?);
            (tick, carry)
        }
    };
    let (days, nanos) = if carry {
        carried(parts.days, parts.nanos, tick).ok_or_else(overflow)?
    } else {
        let cut = cut_tick(parts.nanos, tick, Cut::TowardZero).ok_or_else(overflow)?;
        (0, with_days(parts.days, cut).ok_or_else(overflow)?)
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
    let shape = compound(qualifier.start, qualifier.end).ok_or_else(|| invalid(qualifier))?;
    let regex = Regex::new(compound_pattern(shape))
        .map_err(|error| Anomaly::from_code(errors::REGEX_LIMIT, error.to_string()))?;
    let captures = regex.captures(text).ok_or_else(|| invalid(qualifier))?;
    let part = |unit| -> Result<i64> {
        let Some(index) = whole_slot(shape, unit) else { return Ok(0) };
        let field = captures.get(index).ok_or_else(|| invalid(qualifier))?;
        whole_field(field.as_str().as_bytes()).ok_or_else(overflow)
    };
    let negative = negative_sign(captures.get(1).map(|sign| sign.as_str()));
    let fields = Fields {
        years: part(F::Year)?, months: part(F::Month)?, days: part(F::Day)?,
        hours: part(F::Hour)?, minutes: part(F::Minute)?, seconds: part(F::Second)?,
        billionths: match fraction_slot(shape).and_then(|index| captures.get(index)) {
            None => 0,
            Some(part) => second_fraction(part.as_str().as_bytes()).ok_or_else(|| invalid(qualifier))?,
        },
    };
    measured(negative, fields).ok_or_else(overflow)
}

#[cfg(test)]
#[test]
fn whole_fields_reject_fractions_and_seconds_truncate_toward_zero() {
    assert!(whole_text("1.5", F::Minute).is_err());
    assert_eq!(whole_text("-2", F::Year), Ok(IntervalParts { months: -24, days: 0, nanos: 0 }));
    assert_eq!(seconds_text("-1.0000000019"), Ok(IntervalParts { months: 0, days: 0, nanos: -1_000_000_001 }));
}

#[cfg(test)]
#[test]
fn each_compound_reads_its_own_whole_fields_and_fraction_under_one_sign() {
    use F::*;
    for (start, end, text, months, days, nanos) in [
        (Year, Month, "-2-3", -27, 0, 0),
        (Day, Hour, "+1 2", 0, 1, 7_200_000_000_000),
        (Day, Minute, "1 2:3", 0, 1, 7_380_000_000_000),
        (Day, Second, "-1 2:3:4.5", 0, -1, -7_384_500_000_000),
        (Hour, Minute, "2:3", 0, 0, 7_380_000_000_000),
        (Hour, Second, "2:3:4.000000005", 0, 0, 7_384_000_000_005),
        (Minute, Second, "3:4.56", 0, 0, 184_560_000_000),
        (Minute, Second, "3:4", 0, 0, 184_000_000_000),
    ] {
        let qualifier = IntervalQualifier { start, end: Some(end), leading_precision: None, fractional_precision: None };
        assert_eq!(multi(text, &qualifier), Ok(IntervalParts { months, days, nanos }));
        assert!(multi(&format!("{text}:"), &qualifier).is_err());
    }
    assert_eq!(compound(Year, Some(Day)), None);
    assert_eq!(compound(Hour, Some(Day)), None);
    assert_eq!(compound(Second, None), None);
}
