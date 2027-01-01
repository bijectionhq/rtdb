//! SQL interval conversion under a bound qualifier.

use bigdecimal::RoundingMode;
use num_traits::ToPrimitive;
use regex::Regex;
use {rtdb_storage_encoding::{
    cut_tick::{Cut, cut_tick},
    day_carry::carried,
    numeric::integer,
    temporal_text::interval_parts,
    value::Value,
}, rtdb_value::error::{Anomaly, Result}};

use crate::{
    EvalContext, IntervalField as F, IntervalQualifier,
    errors::{self, overflow},
    types_step::IntervalResultUnit,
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
    let target = qualifier.result_unit(&source);
    let parts = if let Value::Utf8(text) = value {
        normalized_text(text, qualifier, context)?
    } else if let Some(value) = integer(value) {
        integer_interval(value, qualifier.start).ok_or_else(overflow)?
    } else {
        normalize(temporal_parts(value, target)?, qualifier)?
    };
    Ok(interval_value(parts, target))
}

fn temporal_parts(value: &Value, target: IntervalResultUnit) -> Result<IntervalParts> {
    if let Value::Duration { value, unit } = value {
        let micros = matches!(target, IntervalResultUnit::MonthDayMicro);
        let nanos = duration_nanos(unit.nanos(*value), micros).ok_or_else(overflow)?;
        return Ok(IntervalParts { months: 0, days: 0, nanos });
    }
    let (months, days, nanos) = interval_parts(value).ok_or_else(|| {
        Anomaly::from_code(errors::INVALID_CAST, "Cannot cast this value to an interval")
    })?;
    Ok(IntervalParts { months, days, nanos })
}

fn normalized_text(text: &str, qualifier: &IntervalQualifier, context: &EvalContext<'_>) -> Result<IntervalParts> {
    let scratch = context.allocation.scratch();
    scratch.reserve(interval_scratch(text.len()).ok_or_else(overflow)?)?;
    let read = match interval_text(qualifier.start, qualifier.end) {
        IntervalText::Qualified => multi(text, qualifier)?,
        IntervalText::Whole(field) => whole_text(text, field)?,
        IntervalText::Seconds => seconds_text(text)?,
    };
    normalize(read, qualifier)
}

fn interval_value(parts: IntervalParts, target: IntervalResultUnit) -> Value {
    let IntervalParts {
        months,
        days,
        nanos: nanoseconds,
    } = parts;
    match target {
        IntervalResultUnit::YearMonth => Value::IntervalYearMonth(months),
        IntervalResultUnit::MonthDayNano => Value::IntervalMonthDayNano {
            months,
            days,
            nanoseconds,
        },
        IntervalResultUnit::MonthDayMicro => Value::IntervalMonthDayMicro {
            months,
            days,
            nanoseconds,
        },
    }
}

fn whole_text(text: &str, field: F) -> Result<IntervalParts> {
    let invalid = || {
        Anomaly::from_code(errors::INVALID_INTERVAL, "Parse error. Single field INTERVAL string must contain a positive or negative integer.").with_context("interval", text.into())
    };
    let normalized = rtdb_storage_encoding::decimal_text::decimal_spelling(text).map_err(|_| invalid())?;
    let value = normalized.ascii().parse::<i32>().map_err(|_| invalid())?;
    integer_interval(i128::from(value), field).ok_or_else(overflow)
}

fn seconds_text(text: &str) -> Result<IntervalParts> {
    let decimal = rtdb_storage_encoding::decimal_text::parse_decimal(text).map_err(|_| {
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
    match normalization(qualifier.start, qualifier.end, parts.months) {
        policy @ (N::Years | N::Months) => month_parts(parts.months, policy),
        refusal @ (N::Invalid | N::HasMonths) => Err(normalization_error(refusal, qualifier)),
        N::Clock { tick, carry } => clock_parts(parts, tick, carry),
        N::Fractional { carry } => fractional_parts(parts, qualifier, carry),
    }
}

fn month_parts(months: i32, policy: Normalization) -> Result<IntervalParts> {
    let months = if matches!(policy, Normalization::Years) {
        let years = cut_tick(i64::from(months), 12, Cut::TowardZero).ok_or_else(overflow)?;
        i32::try_from(years).map_err(|_| overflow())?
    } else {
        months
    };
    Ok(IntervalParts { months, days: 0, nanos: 0 })
}

fn fractional_parts(parts: IntervalParts, qualifier: &IntervalQualifier, carry: bool) -> Result<IntervalParts> {
    let digits = qualifier.fractional_precision.ok_or_else(overflow)?;
    let (_, tick) = crate::cast_step::fraction_unit(crate::fractional_precision(digits, true)?);
    clock_parts(parts, tick, carry)
}

fn clock_parts(parts: IntervalParts, tick: i64, carry: bool) -> Result<IntervalParts> {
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

fn normalization_error(refusal: Normalization, qualifier: &IntervalQualifier) -> Anomaly {
    if matches!(refusal, Normalization::HasMonths) {
        Anomaly::from_code(
            errors::CANNOT_NORMALIZE_INTERVAL_WITH_MONTHS,
            "Cannot normalize month-day-micro/nano interval with non-zero month component",
        )
    } else {
        invalid(qualifier)
    }
}
