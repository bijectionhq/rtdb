use crate::{Edn, EdnKind, error};
use bigdecimal::BigDecimal;
use num_bigint::{BigInt, Sign};
use num_rational::BigRational;
use num_traits::{ToPrimitive, Zero};
use rtdb_value::{decimal_text::DecimalValue, exact_ticks::exact_ticks, id::Keyword, error::Result, errors::OVERFLOW_ERROR, logical::TimeUnit, value::Value};
use std::str::FromStr;

pub(crate) fn value(form: &Edn) -> Result<Value> {
    Ok(match &form.kind {
        EdnKind::Nil => Value::Null,
        EdnKind::Bool(value) => Value::Bool(*value),
        EdnKind::Integer(value) => Value::I64(*value),
        EdnKind::Float(value) => Value::F64(*value),
        EdnKind::Decimal(value) => decimal(value)?,
        EdnKind::BigInteger(value) => Value::I64(BigInt::from_str(value).ok().and_then(|value| value.to_i64()).ok_or_else(|| error(crate::errors::INVALID_LITERAL, "Integer exceeds signed 64 bits"))?),
        EdnKind::Ratio(_) => return Err(error(crate::errors::INVALID_LITERAL, "XTDB vectors do not support ratio objects")),
        EdnKind::String(value) => Value::Utf8(value.clone()),
        EdnKind::Keyword(value) => Value::Keyword(Keyword::from_name(value)),
        EdnKind::Character(_) => return Err(error(crate::errors::INVALID_LITERAL, "XTDB vectors do not support character objects")),
        EdnKind::Tagged { tag, value: literal } => tagged(tag, literal)?,
        _ => return Err(error(crate::errors::INVALID_LITERAL, "Form is an expression rather than a literal value")),
    })
}

/// A constant rational form can be rendered directly to text without placing a ratio in a vector.
pub(crate) fn rational_text(form: &Edn) -> Result<Option<String>> {
    fn contains_ratio(form: &Edn) -> bool {
        match &form.kind {
            EdnKind::Ratio(_) => true,
            EdnKind::List(parts) => parts.iter().any(contains_ratio),
            _ => false,
        }
    }
    if !contains_ratio(form) { return Ok(None); }
    Ok(rational_value(form)?.map(|value| value.to_string()))
}

/// The most bits of a part of a constant ratio, about four times what a literal may have. Each step of the arithmetic reduces the
/// ratio, in time that grows with the square of its bits.
const MAX_RATIO_BITS: u64 = 16 * 1024;

fn within_limit(value: BigRational) -> Result<BigRational> {
    if value.numer().bits().max(value.denom().bits()) > MAX_RATIO_BITS {
        return Err(error(crate::errors::INVALID_LITERAL, "A constant ratio has at most 16384 bits in each part"));
    }
    Ok(value)
}

fn rational_value(form: &Edn) -> Result<Option<BigRational>> {
    let value = match &form.kind {
        EdnKind::Integer(value) => BigRational::from_integer((*value).into()),
        EdnKind::BigInteger(value) | EdnKind::Ratio(value) => value.parse().map_err(|_| error(crate::errors::INVALID_LITERAL, "Invalid rational literal"))?,
        EdnKind::List(parts) => {
            let Some((operator, inputs)) = parts.split_first() else { return Ok(None); };
            let Some(operator @ ("+" | "-" | "*" | "/")) = operator.symbol() else { return Ok(None); };
            let Some(inputs) = inputs.iter().map(rational_value).collect::<Result<Option<Vec<_>>>>()? else { return Ok(None); };
            let mut inputs = inputs.into_iter();
            let divide = |left: BigRational, right: BigRational| {
                if right.is_zero() { return Err(error(rtdb_lang::errors::DIVISION_BY_ZERO, "data exception - division by zero")); }
                within_limit(left / right)
            };
            match operator {
                "+" => inputs.try_fold(BigRational::zero(), |left, right| within_limit(left + right))?,
                "*" => inputs.try_fold(BigRational::from_integer(1.into()), |left, right| within_limit(left * right))?,
                "-" | "/" => {
                    let Some(first) = inputs.next() else { return Ok(None); };
                    if inputs.len() == 0 {
                        if operator == "-" { -first } else { divide(BigRational::from_integer(1.into()), first)? }
                    } else if operator == "-" {
                        inputs.try_fold(first, |left, right| within_limit(left - right))?
                    } else {
                        inputs.try_fold(first, divide)?
                    }
                }
                _ => return Err(error(crate::errors::INVALID_LITERAL, "Invalid rational operator")),
            }
        }
        _ => return Ok(None),
    };
    Ok(Some(value))
}

fn decimal(text: &str) -> Result<Value> {
    let spelling = rtdb_value::decimal_text::decimal_spelling(text)?;
    let scale = spelling.scale();
    let decimal = BigDecimal::from_str(spelling.ascii()).map_err(|error_value| error(crate::errors::INVALID_LITERAL, error_value.to_string()))?;
    let (coefficient, _) = decimal.as_bigint_and_exponent();
    let digits = coefficient.to_str_radix(10).trim_start_matches('-').len();
    let (precision, bit_width) = if digits <= 32 { (32, 128) } else if digits <= 64 { (64, 256) } else { return Err(error(crate::errors::INVALID_LITERAL, "Decimal precision exceeds 64 digits")); };
    let coefficient_bytes = coefficient.to_signed_bytes_be();
    let width = usize::from(bit_width / 8);
    let padding = width.checked_sub(coefficient_bytes.len()).ok_or_else(|| error(crate::errors::INVALID_LITERAL, "Decimal coefficient exceeds physical width"))?;
    let mut bytes = Vec::with_capacity(width);
    bytes.resize(padding, if coefficient.sign() == Sign::Minus { 255 } else { 0 });
    bytes.extend_from_slice(&coefficient_bytes);
    Ok(Value::Decimal(DecimalValue::new(bytes, precision, scale, bit_width)?))
}

fn string(form: &Edn) -> Result<&str> {
    if let EdnKind::String(value) = &form.kind { Ok(value) }
    else { Err(error(crate::errors::INVALID_LITERAL, "Tagged literal requires a string payload")) }
}

fn tagged(tag: &str, form: &Edn) -> Result<Value> {
    match tag {
        "uuid" => uuid::Uuid::parse_str(string(form)?).map(|value| Value::Uuid(*value.as_bytes())).map_err(|e| error(crate::errors::INVALID_LITERAL, e.to_string())),
        "bytes" => {
            let value = string(form)?;
            if value.len() % 2 != 0 || !value.is_ascii() { return Err(error(crate::errors::INVALID_LITERAL, "Byte literal must contain pairs of hexadecimal digits")); }
            Ok(Value::Binary(value.as_bytes().chunks(2).map(|pair| {
                let digits = std::str::from_utf8(pair).map_err(|e| error(crate::errors::INVALID_LITERAL, e.to_string()))?;
                u8::from_str_radix(digits, 16).map_err(|e| error(crate::errors::INVALID_LITERAL, e.to_string()))
            }).collect::<Result<_>>()?))
        }
        "xt/uri" => { let text = string(form)?; rtdb_value::uri::UriParts::parse(text)?; Ok(Value::Uri(text.into())) },
        "xt/date" | "xt/local-date" => {
            let date = rtdb_value::calendar::CivilDate::parse_iso(string(form)?)?;
            Ok(Value::calendar_date(date, rtdb_value::calendar::DateUnit::Day))
        }
        "xt/date-time" | "xt/local-date-time" | "xt/ldt" => {
            let timestamp = rtdb_value::sql_time::parse_sql_local_datetime(string(form)?)?;
            let (value, unit) = rtdb_value::instant_text::Instant::new(timestamp.epoch_second(), timestamp.nano())?.exact_ticks()?;
            Value::timestamp(value, unit, None)
        }
        "xt/time" => {
            Ok(Value::Time { value: rtdb_value::calendar::parse_iso_local_time(string(form)?)? as i64, unit: TimeUnit::Nanosecond, bit_width: 64 })
        }
        "inst" => {
            let text = string(form)?;
            let full_date = match text.as_bytes() {
                [year @ .., b'-', m1, m2] if year.len() == 4 && year.iter().all(u8::is_ascii_digit)
                    && m1.is_ascii_digit() && m2.is_ascii_digit() => Some(format!("{text}-01")),
                year if year.len() == 4 && year.iter().all(u8::is_ascii_digit) => Some(format!("{text}-01-01")),
                _ => None,
            };
            let instant = rtdb_value::sql_time::parse_sql_timestamp_instant(full_date.as_deref().unwrap_or(text), "UTC")?;
            let (value, unit) = instant.exact_ticks()?;
            Ok(Value::instant(value, unit, "UTC"))
        }
        "xt/instant" | "xt/zoned-date-time" | "xt/zdt" | "xt/offset-date-time" | "xt/odt" => {
            let text = string(form)?;
            let (instant, zone) = rtdb_value::sql_time::parse_sql_zoned_datetime(text)?;
            let timezone = if tag == "xt/instant" {
                "UTC".into()
            } else if matches!(tag, "xt/offset-date-time" | "xt/odt") {
                zone.offset_at(instant.seconds())?.to_string()
            } else {
                zone.to_string()
            };
            let (value, unit) = instant.exact_ticks()?;
            Ok(Value::instant(value, unit, timezone))
        }
        "xt/duration" => {
            let IsoParts { months, days, nanos, components } = iso_interval(string(form)?)?;
            if components == 0 { return Err(error(crate::errors::INVALID_LITERAL, "Incomplete ISO duration")); }
            if months != 0 { return Err(error(crate::errors::INVALID_LITERAL, "Duration cannot contain calendar months")); }
            let too_long = || error(crate::errors::INVALID_LITERAL, "Duration exceeds a 64-bit count of its precision");
            let nanos = days.checked_mul(86_400_000_000_000).and_then(|day_nanos| day_nanos.checked_add(nanos)).ok_or_else(too_long)?;
            let (value, unit) = exact_ticks(nanos).ok_or_else(too_long)?;
            Ok(Value::Duration { value, unit })
        }
        "xt/interval" => {
            let IsoParts { months, days, nanos, .. } = iso_interval(string(form)?)?;
            let overflow = |_| interval_overflow();
            Ok(interval(i32::try_from(months).map_err(overflow)?, i32::try_from(days).map_err(overflow)?, i64::try_from(nanos).map_err(overflow)?))
        }
        "xt/period-duration" => {
            let Some([period, duration]) = form.vector() else { return Err(error(crate::errors::INVALID_LITERAL, "Period-duration requires two strings")); };
            let IsoParts { months, days, .. } = iso_interval(string(period)?)?;
            let IsoParts { months: duration_months, days: duration_days, nanos, .. } = iso_interval(string(duration)?)?;
            if duration_months != 0 { return Err(error(crate::errors::INVALID_LITERAL, "Duration cannot contain calendar months")); }
            // A PeriodDuration reaches past what an interval vector holds; the reference raises the
            // projection's overflow error when it emits such a literal.
            let overflow = |_| expression_overflow();
            let months = i32::try_from(months).map_err(overflow)?;
            let days = i32::try_from(days).map_err(overflow)?;
            let nanoseconds = duration_days.checked_mul(86_400_000_000_000).and_then(|day_nanos| day_nanos.checked_add(nanos)).ok_or_else(expression_overflow)?;
            let nanoseconds = i64::try_from(nanoseconds).map_err(overflow)?;
            Ok(if days == 0 && nanoseconds == 0 { Value::IntervalYearMonth(months) }
                else if months == 0 && nanoseconds % 1_000_000 == 0 { Value::IntervalMonthDayMicro { months, days, nanoseconds } }
                else { Value::IntervalMonthDayNano { months, days, nanoseconds } })
        }
        "xt/tstz-range" => {
            let Some([lower, upper]) = form.vector() else { return Err(error(crate::errors::INVALID_LITERAL, "Timestamp range requires two endpoints")); };
            let endpoint = |form: &Edn, default| -> Result<i64> {
                if matches!(form.kind, EdnKind::Nil) { return Ok(default); }
                let (value, unit) = match &form.kind {
                    EdnKind::String(value) => rtdb_value::sql_time::parse_sql_zoned_datetime(value)?.0.exact_ticks()?,
                    _ => match value(form)? {
                        Value::Timestamp { value, unit, .. } => (value, unit),
                        _ => return Err(error(crate::errors::INVALID_LITERAL, "Timestamp range endpoint must be temporal")),
                    },
                };
                if unit != TimeUnit::Microsecond {
                    return Err(error(crate::errors::INVALID_LITERAL, "Timestamp range endpoint must be a whole microsecond"));
                }
                Ok(value)
            };
            let lower = endpoint(lower, i64::MIN)?;
            let upper = endpoint(upper, i64::MAX)?;
            if lower > upper { return Err(error(crate::errors::INVALID_LITERAL, "Timestamp range is reversed")); }
            Ok(Value::TimestampTzRange { lower, upper })
        }
        _ => Err(error(crate::errors::UNKNOWN_TAG, format!("No supported XTDB value reader for #{tag}"))),
    }
}

fn interval(months: i32, days: i32, nanoseconds: i64) -> Value {
    if days == 0 && nanoseconds == 0 { Value::IntervalYearMonth(months) }
    else if nanoseconds % 1000 == 0 { Value::IntervalMonthDayMicro { months, days, nanoseconds } }
    else { Value::IntervalMonthDayNano { months, days, nanoseconds } }
}

/// Unbounded parts: each caller owns the range its value type admits.
struct IsoParts { months: i128, days: i128, nanos: i128, components: usize }

/// `P` and `PT` read as zero, since `Interval.ZERO` prints as `P`.
fn iso_interval(text: &str) -> Result<IsoParts> {
    let (sign, text) = if let Some(text) = text.strip_prefix('-') { (-1i128, text) } else { (1, text.strip_prefix('+').unwrap_or(text)) };
    let text = text.strip_prefix('P').ok_or_else(|| error(crate::errors::INVALID_LITERAL, "ISO interval requires P"))?;
    let mut time = false;
    let mut start = 0;
    let mut months = 0i128;
    let mut days = 0i128;
    let mut nanos = 0i128;
    let mut components = 0;
    let mut previous = None;
    for (offset, ch) in text.char_indices() {
        if ch == 'T' {
            if time || start != offset { return Err(error(crate::errors::INVALID_LITERAL, "Invalid ISO interval time separator")); }
            time = true;
            start = offset + 1;
        } else if ch.is_ascii_alphabetic() {
            let number = text.get(start..offset).ok_or_else(|| error(crate::errors::INVALID_LITERAL, "Invalid interval component"))?;
            let rank = match (time, ch) { (false, 'Y') => 0, (false, 'M') => 1, (false, 'W') => 2, (false, 'D') => 3, (true, 'H') => 4, (true, 'M') => 5, (true, 'S') => 6, _ => return Err(error(crate::errors::INVALID_LITERAL, "Invalid ISO interval unit")) };
            if previous.is_some_and(|previous| previous >= rank) { return Err(error(crate::errors::INVALID_LITERAL, "Repeated or out-of-order interval component")); }
            previous = Some(rank);
            let integer = || number.parse::<i128>().map_err(|_| error(crate::errors::INVALID_LITERAL, "Invalid interval component"));
            match (time, ch) {
                (false, 'Y') => months = months.checked_add(integer()?.checked_mul(12).ok_or_else(interval_overflow)?).ok_or_else(interval_overflow)?,
                (false, 'M') => months = months.checked_add(integer()?).ok_or_else(interval_overflow)?,
                (false, 'W') => days = days.checked_add(integer()?.checked_mul(7).ok_or_else(interval_overflow)?).ok_or_else(interval_overflow)?,
                (false, 'D') => days = days.checked_add(integer()?).ok_or_else(interval_overflow)?,
                (true, 'H' | 'M') => {
                    let unit = if ch == 'H' { 3_600_000_000_000 } else { 60_000_000_000 };
                    nanos = nanos.checked_add(integer()?.checked_mul(unit).ok_or_else(interval_overflow)?).ok_or_else(interval_overflow)?;
                }
                (true, 'S') => {
                    if number.split_once('.').or_else(|| number.split_once(',')).is_some_and(|(_, fraction)| fraction.len() > 9) {
                        return Err(error(crate::errors::INVALID_LITERAL, "Interval seconds allow at most nine fractional digits"));
                    }
                    let number = BigDecimal::from_str(&number.replace(',', ".")).map_err(|e| error(crate::errors::INVALID_LITERAL, e.to_string()))?;
                    let component = (number * BigDecimal::from(1_000_000_000i64)).to_i128().ok_or_else(interval_overflow)?;
                    nanos = nanos.checked_add(component).ok_or_else(interval_overflow)?;
                }
                _ => return Err(error(crate::errors::INVALID_LITERAL, "Invalid ISO interval unit")),
            }
            components += 1;
            start = offset + ch.len_utf8();
        }
    }
    if start != text.len() { return Err(error(crate::errors::INVALID_LITERAL, "Incomplete ISO interval")); }
    Ok(IsoParts { months: months * sign, days: days * sign, nanos: nanos * sign, components })
}

fn interval_overflow() -> rtdb_value::error::Anomaly { error(crate::errors::INVALID_LITERAL, "Interval exceeds its physical representation") }
fn expression_overflow() -> rtdb_value::error::Anomaly { error(OVERFLOW_ERROR, "data exception - overflow error") }
