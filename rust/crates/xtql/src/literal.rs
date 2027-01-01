#[path = "literal_step.rs"]
#[allow(clippy::indexing_slicing, reason = "The year check guards each digit by the four-byte length.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod literal_step;

use crate::{Edn, EdnKind, error, xtql_step::{self, IntervalVariant}};
use bigdecimal::BigDecimal;
use literal_step::Operator;
use num_bigint::Sign;
use num_rational::BigRational;
use num_traits::{ToPrimitive, Zero};
use {rtdb_storage_encoding::{decimal_text::DecimalValue, exact_ticks::exact_ticks, id::Keyword, logical::TimeUnit, period_relation::Period, value::Value}, rtdb_value::{error::Result, errors::OVERFLOW_ERROR}};
use std::str::FromStr;

pub(crate) fn value(form: &Edn) -> Result<Value> {
    Ok(match &form.kind {
        EdnKind::Nil => Value::Null,
        EdnKind::Bool(value) => Value::Bool(*value),
        EdnKind::Integer(value) => Value::I64(*value),
        EdnKind::Float(value) => Value::F64(*value),
        kind => return text_value(kind),
    })
}

fn text_value(kind: &EdnKind) -> Result<Value> {
    Ok(match kind {
        EdnKind::String(value) => Value::Utf8(value.clone()),
        EdnKind::Keyword(value) => Value::Keyword(Keyword::from_name(value)),
        EdnKind::Tagged { tag, value: literal } => tagged(tag, literal)?,
        kind => return extended_value(kind),
    })
}

fn extended_value(kind: &EdnKind) -> Result<Value> {
    match kind {
        EdnKind::Decimal(value) => decimal(value),
        EdnKind::BigInteger(value) => value.parse().map(Value::I64)
            .map_err(|_| error(crate::errors::INVALID_LITERAL, "Integer exceeds signed 64 bits")),
        EdnKind::Ratio(_) => Err(error(crate::errors::INVALID_LITERAL, "XTDB vectors do not support ratio objects")),
        EdnKind::Character(_) => Err(error(crate::errors::INVALID_LITERAL, "XTDB vectors do not support character objects")),
        _ => Err(error(crate::errors::INVALID_LITERAL, "Form is an expression rather than a literal value")),
    }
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

fn within_limit(value: BigRational) -> Result<BigRational> {
    if !xtql_step::ratio_bits_within_limit(value.numer().bits(), value.denom().bits()) {
        return Err(error(crate::errors::INVALID_LITERAL, "A constant ratio has at most 16384 bits in each part"));
    }
    Ok(value)
}

fn rational_value(form: &Edn) -> Result<Option<BigRational>> {
    let value = match &form.kind {
        EdnKind::Integer(value) => BigRational::from_integer((*value).into()),
        EdnKind::BigInteger(value) | EdnKind::Ratio(value) => value.parse().map_err(|_| error(crate::errors::INVALID_LITERAL, "Invalid rational literal"))?,
        EdnKind::List(parts) => return rational_list(parts),
        _ => return Ok(None),
    };
    Ok(Some(value))
}

fn rational_list(parts: &[Edn]) -> Result<Option<BigRational>> {
    let Some((head, inputs)) = parts.split_first() else { return Ok(None); };
    let Some([byte]) = head.symbol().map(str::as_bytes) else { return Ok(None); };
    let Some(operator) = literal_step::operator(*byte) else { return Ok(None); };
    let Some(values) = inputs.iter().map(rational_value).collect::<Result<Option<Vec<_>>>>()? else { return Ok(None); };
    rational_fold(operator, values)
}

fn divide(left: BigRational, right: BigRational) -> Result<BigRational> {
    if right.is_zero() { return Err(error(rtdb_lang::errors::DIVISION_BY_ZERO, "data exception - division by zero")); }
    within_limit(left / right)
}

fn rational_fold(operator: Operator, values: Vec<BigRational>) -> Result<Option<BigRational>> {
    let mut inputs = values.into_iter();
    use literal_step::Fold;
    match literal_step::fold_seed(operator, inputs.len()) {
        Fold::Sum => inputs.try_fold(BigRational::zero(), |left, right| within_limit(left + right)).map(Some),
        Fold::Product => inputs.try_fold(BigRational::from_integer(1.into()), |left, right| within_limit(left * right)).map(Some),
        Fold::Difference(unary) => difference(inputs, unary),
        Fold::Quotient(unary) => quotient(inputs, unary),
        Fold::Empty => Ok(None),
    }
}

fn difference(mut inputs: std::vec::IntoIter<BigRational>, unary: bool) -> Result<Option<BigRational>> {
    let Some(first) = inputs.next() else { return Ok(None); };
    if unary { return Ok(Some(-first)); }
    inputs.try_fold(first, |left, right| within_limit(left - right)).map(Some)
}

fn quotient(mut inputs: std::vec::IntoIter<BigRational>, unary: bool) -> Result<Option<BigRational>> {
    let Some(first) = inputs.next() else { return Ok(None); };
    if unary { return divide(BigRational::from_integer(1.into()), first).map(Some); }
    inputs.try_fold(first, divide).map(Some)
}

fn decimal(text: &str) -> Result<Value> {
    let spelling = rtdb_storage_encoding::decimal_text::decimal_spelling(text)?;
    let scale = spelling.scale();
    let decimal = BigDecimal::from_str(spelling.ascii()).map_err(|error_value| error(crate::errors::INVALID_LITERAL, error_value.to_string()))?;
    let (coefficient, _) = decimal.as_bigint_and_exponent();
    let digits = coefficient.to_str_radix(10).trim_start_matches('-').len();
    let (precision, bit_width) = xtql_step::decimal_storage_layout(digits)
        .ok_or_else(|| error(crate::errors::INVALID_LITERAL, "Decimal precision exceeds 64 digits"))?;
    let coefficient_bytes = coefficient.to_signed_bytes_be();
    let width = literal_step::decimal_width(bit_width);
    let padding = literal_step::sign_padding(width, coefficient_bytes.len()).ok_or_else(|| error(crate::errors::INVALID_LITERAL, "Decimal coefficient exceeds physical width"))?;
    let mut bytes = Vec::with_capacity(width);
    bytes.resize(padding, literal_step::sign_byte(coefficient.sign() == Sign::Minus));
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
        "bytes" => binary_value(form),
        "xt/uri" => { let text = string(form)?; rtdb_storage_encoding::uri::UriParts::parse(text)?; Ok(Value::Uri(text.into())) },
        _ => temporal_value(tag, form),
    }
}

fn temporal_value(tag: &str, form: &Edn) -> Result<Value> {
    match tag {
        "xt/date" | "xt/local-date" => {
            let date = rtdb_storage_encoding::calendar::CivilDate::parse_iso(string(form)?)?;
            Ok(Value::calendar_date(date, rtdb_storage_encoding::calendar::DateUnit::Day))
        }
        "xt/date-time" | "xt/local-date-time" | "xt/ldt" => {
            let timestamp = rtdb_storage_encoding::sql_time::parse_sql_local_datetime(string(form)?)?;
            let (value, unit) = rtdb_storage_encoding::instant_text::Instant::new(timestamp.epoch_second(), timestamp.nano())?.exact_ticks()?;
            Value::timestamp(value, unit, None)
        }
        "xt/time" => {
            Ok(Value::Time { value: rtdb_storage_encoding::calendar::parse_iso_local_time(string(form)?)? as i64, unit: TimeUnit::Nanosecond, bit_width: 64 })
        }
        _ => instant_or_span(tag, form),
    }
}

fn instant_or_span(tag: &str, form: &Edn) -> Result<Value> {
    match tag {
        "inst" => utc_instant(form),
        "xt/instant" | "xt/zoned-date-time" | "xt/zdt" | "xt/offset-date-time" | "xt/odt" => zoned_instant(tag, form),
        _ => span_value(tag, form),
    }
}

fn span_value(tag: &str, form: &Edn) -> Result<Value> {
    match tag {
        "xt/duration" => duration(form),
        "xt/interval" => interval_value(form),
        "xt/period-duration" => period_duration(form),
        "xt/tstz-range" => timestamp_range(form),
        _ => Err(error(crate::errors::UNKNOWN_TAG, format!("No supported XTDB value reader for #{tag}"))),
    }
}

fn interval_value(form: &Edn) -> Result<Value> {
    let IsoParts { months, days, nanos, .. } = iso_interval(string(form)?)?;
    let overflow = |_| interval_overflow();
    Ok(interval(i32::try_from(months).map_err(overflow)?, i32::try_from(days).map_err(overflow)?, i64::try_from(nanos).map_err(overflow)?))
}

fn binary_value(form: &Edn) -> Result<Value> {
    let value = string(form)?;
    if !xtql_step::hex_bytes_valid(value.len(), value.is_ascii()) { return Err(error(crate::errors::INVALID_LITERAL, "Byte literal must contain pairs of hexadecimal digits")); }
    Ok(Value::Binary(value.as_bytes().chunks(2).map(|pair| {
        let digits = std::str::from_utf8(pair).map_err(|e| error(crate::errors::INVALID_LITERAL, e.to_string()))?;
        u8::from_str_radix(digits, 16).map_err(|e| error(crate::errors::INVALID_LITERAL, e.to_string()))
    }).collect::<Result<_>>()?))
}

fn utc_instant(form: &Edn) -> Result<Value> {
    let text = string(form)?;
    let full_date = complete_date(text);
    let instant = rtdb_storage_encoding::sql_time::parse_sql_timestamp_instant(full_date.as_deref().unwrap_or(text), "UTC")?;
    let (value, unit) = instant.exact_ticks()?;
    Ok(Value::instant(value, unit, "UTC"))
}

fn complete_date(text: &str) -> Option<String> {
    match text.as_bytes() {
        [year @ .., b'-', m1, m2] if literal_step::short_month(year, *m1, *m2) => Some(format!("{text}-01")),
        year if literal_step::short_year(year) => Some(format!("{text}-01-01")),
        _ => None,
    }
}

fn zoned_instant(tag: &str, form: &Edn) -> Result<Value> {
    let text = string(form)?;
    let (instant, zone) = rtdb_storage_encoding::sql_time::parse_sql_zoned_datetime(text)?;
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

fn duration(form: &Edn) -> Result<Value> {
    let IsoParts { months, days, nanos, components } = iso_interval(string(form)?)?;
    if !xtql_step::duration_components_valid(components, months) {
        return Err(error(crate::errors::INVALID_LITERAL, if components == 0 { "Incomplete ISO duration" } else { "Duration cannot contain calendar months" }));
    }
    let too_long = || error(crate::errors::INVALID_LITERAL, "Duration exceeds a 64-bit count of its precision");
    let nanos = days.checked_mul(86_400_000_000_000).and_then(|day_nanos| day_nanos.checked_add(nanos)).ok_or_else(too_long)?;
    let (value, unit) = exact_ticks(nanos).ok_or_else(too_long)?;
    Ok(Value::Duration { value, unit })
}

fn period_duration(form: &Edn) -> Result<Value> {
    let Some([period, duration]) = form.vector() else { return Err(error(crate::errors::INVALID_LITERAL, "Period-duration requires two strings")); };
    let IsoParts { months, days, .. } = iso_interval(string(period)?)?;
    let IsoParts { months: duration_months, days: duration_days, nanos, .. } = iso_interval(string(duration)?)?;
    if !literal_step::duration_months_allowed(duration_months) { return Err(error(crate::errors::INVALID_LITERAL, "Duration cannot contain calendar months")); }
    // A PeriodDuration reaches past what an interval vector holds; the reference raises the
    // projection's overflow error when it emits such a literal.
    let overflow = |_| expression_overflow();
    let months = i32::try_from(months).map_err(overflow)?;
    let days = i32::try_from(days).map_err(overflow)?;
    let nanoseconds = duration_days.checked_mul(86_400_000_000_000).and_then(|day_nanos| day_nanos.checked_add(nanos)).ok_or_else(expression_overflow)?;
    let nanoseconds = i64::try_from(nanoseconds).map_err(overflow)?;
    Ok(interval_fields(months, days, nanoseconds, true))
}

fn interval_fields(months: i32, days: i32, nanoseconds: i64, period: bool) -> Value {
    match xtql_step::interval_variant_kind(months, days, nanoseconds, period) {
        IntervalVariant::YearMonth => Value::IntervalYearMonth(months),
        IntervalVariant::MonthDayMicro => Value::IntervalMonthDayMicro { months, days, nanoseconds },
        IntervalVariant::MonthDayNano => Value::IntervalMonthDayNano { months, days, nanoseconds },
    }
}

fn timestamp_range(form: &Edn) -> Result<Value> {
    let Some([lower, upper]) = form.vector() else { return Err(error(crate::errors::INVALID_LITERAL, "Timestamp range requires two endpoints")); };
    Period::new(endpoint(lower)?, endpoint(upper)?).map(Value::TimestampTzRange)
        .ok_or_else(|| error(crate::errors::INVALID_LITERAL, "Timestamp range must start before it ends"))
}

fn endpoint(form: &Edn) -> Result<Option<i64>> {
    let (value, unit) = match &form.kind {
        EdnKind::Nil => return Ok(None),
        EdnKind::String(value) => rtdb_storage_encoding::sql_time::parse_sql_zoned_datetime(value)?.0.exact_ticks()?,
        _ => timestamp_fields(value(form)?)?,
    };
    if unit != TimeUnit::Microsecond {
        return Err(error(crate::errors::INVALID_LITERAL, "Timestamp range endpoint must be a whole microsecond"));
    }
    Ok(Some(value))
}

fn timestamp_fields(value: Value) -> Result<(i64, TimeUnit)> {
    match value {
        Value::Timestamp { value, unit, .. } => Ok((value, unit)),
        _ => Err(error(crate::errors::INVALID_LITERAL, "Timestamp range endpoint must be temporal")),
    }
}

fn interval(months: i32, days: i32, nanoseconds: i64) -> Value {
    interval_fields(months, days, nanoseconds, false)
}

/// Unbounded parts: each caller owns the range its value type admits.
struct IsoParts { months: i128, days: i128, nanos: i128, components: usize }

/// `P` and `PT` read as zero, since `Interval.ZERO` prints as `P`.
fn iso_interval(text: &str) -> Result<IsoParts> {
    let (sign, text) = interval_sign(text);
    let text = text.strip_prefix('P').ok_or_else(|| error(crate::errors::INVALID_LITERAL, "ISO interval requires P"))?;
    let (parts, start) = scan_interval(text)?;
    finish_interval(parts, sign, start, text.len())
}

fn scan_interval(text: &str) -> Result<(IsoParts, usize)> {
    let mut time = false;
    let mut start = 0;
    let mut parts = IsoParts { months: 0, days: 0, nanos: 0, components: 0 };
    let mut previous = None;
    for (offset, ch) in text.char_indices() {
        use literal_step::Scan;
        match interval_action(time, start, offset, ch)? {
            Scan::Separator => time = true,
            Scan::Digit => continue,
            Scan::Unit => {
                let number = text.get(start..offset).ok_or_else(|| error(crate::errors::INVALID_LITERAL, "Invalid interval component"))?;
                previous = Some(component_rank(previous, time, ch)?);
                add_component(&mut parts, time, ch, number)?;
                parts.components += 1;
            }
        }
        start = offset + ch.len_utf8();
    }
    Ok((parts, start))
}

fn interval_action(time: bool, start: usize, offset: usize, ch: char) -> Result<literal_step::Scan> {
    literal_step::scan(time, start, offset, ch, ch.is_ascii_alphabetic())
        .ok_or_else(|| error(crate::errors::INVALID_LITERAL, "Invalid ISO interval time separator"))
}

fn component_rank(previous: Option<u8>, time: bool, ch: char) -> Result<u8> {
    let rank = xtql_step::iso_unit_rank(time, ch as u8).ok_or_else(|| error(crate::errors::INVALID_LITERAL, "Invalid ISO interval unit"))?;
    if !xtql_step::iso_rank_strictly_increasing(previous, rank) { return Err(error(crate::errors::INVALID_LITERAL, "Repeated or out-of-order interval component")); }
    Ok(rank)
}

fn finish_interval(parts: IsoParts, sign: i128, start: usize, len: usize) -> Result<IsoParts> {
    if !literal_step::complete(start, len) { return Err(error(crate::errors::INVALID_LITERAL, "Incomplete ISO interval")); }
    let IsoParts { months, days, nanos, components } = parts;
    Ok(IsoParts { months: months * sign, days: days * sign, nanos: nanos * sign, components })
}

fn interval_sign(text: &str) -> (i128, &str) {
    if let Some(rest) = text.strip_prefix('-') { (-1, rest) } else { (1, text.strip_prefix('+').unwrap_or(text)) }
}

fn add_component(parts: &mut IsoParts, time: bool, ch: char, number: &str) -> Result<()> {
    use literal_step::Component;
    let component = literal_step::component(time, ch)
        .ok_or_else(|| error(crate::errors::INVALID_LITERAL, "Invalid ISO interval unit"))?;
    let (total, delta) = match component {
        Component::Months(scale) => (&mut parts.months, scaled_component(number, scale)?),
        Component::Days(scale) => (&mut parts.days, scaled_component(number, scale)?),
        Component::Time(hours) => (&mut parts.nanos, scaled_component(number, literal_step::time_scale(hours))?),
        Component::Seconds => (&mut parts.nanos, seconds_component(number)?),
    };
    *total = total.checked_add(delta).ok_or_else(interval_overflow)?;
    Ok(())
}

fn scaled_component(number: &str, scale: i128) -> Result<i128> {
    let value = number.parse::<i128>().map_err(|_| error(crate::errors::INVALID_LITERAL, "Invalid interval component"))?;
    value.checked_mul(scale).ok_or_else(interval_overflow)
}

fn seconds_component(number: &str) -> Result<i128> {
    let fraction = number.split_once('.').or_else(|| number.split_once(','));
    if fraction.is_some_and(|(_, digits)| !xtql_step::iso_seconds_fraction_valid(digits.len())) {
        return Err(error(crate::errors::INVALID_LITERAL, "Interval seconds allow at most nine fractional digits"));
    }
    let decimal = BigDecimal::from_str(&number.replace(',', ".")).map_err(|e| error(crate::errors::INVALID_LITERAL, e.to_string()))?;
    (decimal * BigDecimal::from(1_000_000_000i64)).to_i128().ok_or_else(interval_overflow)
}

fn interval_overflow() -> rtdb_value::error::Anomaly { error(crate::errors::INVALID_LITERAL, "Interval exceeds its physical representation") }
fn expression_overflow() -> rtdb_value::error::Anomaly { error(OVERFLOW_ERROR, "data exception - overflow error") }
