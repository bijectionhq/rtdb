use rtdb_value::value::Value;

use crate::transit::refusal::TransitRefusal;

pub(crate) fn matches_interval(text: &str) -> bool {
    let Some(text) = text.strip_prefix('-').unwrap_or(text).strip_prefix('P') else { return false; };
    let (period, time) = text.split_once('T').map_or((text, ""), |parts| parts);
    period.bytes().all(|byte| byte.is_ascii_digit() || b"-YMWD".contains(&byte))
        && time.bytes().all(|byte| byte.is_ascii_digit() || b"-HMS.".contains(&byte))
}

pub(crate) fn period_duration(period: &str, text: &str) -> Result<Value, TransitRefusal> {
    let (negative, period) = period
        .strip_prefix('-')
        .map_or((false, period.strip_prefix('+').unwrap_or(period)), |period| (true, period));
    let period = period
        .strip_prefix(['P', 'p'])
        .filter(|period| !period.is_empty())
        .ok_or_else(|| malformed("Period requires an ISO component"))?;
    let (months, days) = period_parts(period, negative)?;
    let months = i32::try_from(months).map_err(|_| malformed("Interval months overflow"))?;
    let (seconds, nanos) = duration(text)?;
    if days == 0 && seconds == 0 && nanos == 0 {
        return Ok(Value::IntervalYearMonth(months));
    }
    if months == 0 {
        let nanoseconds = duration_nanos(seconds, nanos)?;
        return Ok(if nanoseconds % 1_000_000 == 0 {
            Value::IntervalMonthDayMicro { months: 0, days, nanoseconds }
        } else {
            Value::IntervalMonthDayNano { months: 0, days, nanoseconds }
        });
    }
    let (days, nanoseconds) = match duration_nanos(seconds, nanos) {
        Ok(nanoseconds) => (days, nanoseconds),
        Err(_) => {
            let extra_days = seconds / 86_400;
            let total_days = i64::from(days)
                .checked_add(extra_days)
                .and_then(|value| i32::try_from(value).ok())
                .ok_or_else(|| malformed("Interval days overflow"))?;
            (total_days, duration_nanos(seconds % 86_400, nanos)?)
        }
    };
    Ok(Value::IntervalMonthDayNano { months, days, nanoseconds })
}

fn malformed(message: impl Into<String>) -> TransitRefusal {
    TransitRefusal::Malformed(message.into())
}

fn period_parts(period: &str, negative: bool) -> Result<(i64, i32), TransitRefusal> {
    let (mut years, mut months, mut weeks, mut days) = (0i32, 0i32, 0i32, 0i32);
    let mut remaining = period;
    let mut previous = None;
    while !remaining.is_empty() {
        let (number, unit) = component(&mut remaining)?;
        let (index, field) = match unit.to_ascii_uppercase() {
            b'Y' => (0, &mut years),
            b'M' => (1, &mut months),
            b'W' => (2, &mut weeks),
            b'D' => (3, &mut days),
            _ => return Err(malformed("Invalid ISO period unit")),
        };
        ordered(&mut previous, index)?;
        signed_digits(number)?;
        let value = number.parse::<i32>().map_err(|error| malformed(error.to_string()))?;
        *field = if negative {
            value.checked_neg().ok_or_else(|| malformed("Interval period overflow"))?
        } else {
            value
        };
    }
    let months = i64::from(years)
        .checked_mul(12)
        .and_then(|years| years.checked_add(i64::from(months)))
        .ok_or_else(|| malformed("Interval months overflow"))?;
    let days = weeks
        .checked_mul(7)
        .and_then(|weeks| days.checked_add(weeks))
        .ok_or_else(|| malformed("Interval days overflow"))?;
    Ok((months, days))
}

fn duration_nanos(seconds: i64, fraction: u32) -> Result<i64, TransitRefusal> {
    i64::try_from(i128::from(seconds) * 1_000_000_000 + i128::from(fraction))
        .map_err(|_| malformed("Interval duration nanoseconds overflow"))
}

fn duration(text: &str) -> Result<(i64, u32), TransitRefusal> {
    let (negative, text) = text
        .strip_prefix('-')
        .map_or((false, text.strip_prefix('+').unwrap_or(text)), |text| (true, text));
    let text = text
        .strip_prefix(['P', 'p'])
        .ok_or_else(|| malformed("Duration requires an ISO-8601 P prefix"))?;
    let (date, time) = text
        .split_once(['T', 't'])
        .map_or((text, None), |(date, time)| (date, Some(time)));
    if (time == Some("") && text.ends_with(['T', 't'])) || (date.is_empty() && time.is_none_or(str::is_empty)) {
        return Err(malformed("Duration requires a component"));
    }
    let days = if date.is_empty() {
        0
    } else {
        let number = date
            .strip_suffix(['D', 'd'])
            .ok_or_else(|| malformed("Duration date part requires days"))?;
        signed_digits(number)?;
        number
            .parse::<i64>()
            .map_err(|error| malformed(error.to_string()))?
            .checked_mul(86_400)
            .ok_or_else(|| malformed("Duration days overflow"))?
    };
    duration_parts(time.unwrap_or(""), days, negative)
}

fn duration_parts(time: &str, days: i64, negative: bool) -> Result<(i64, u32), TransitRefusal> {
    let (mut hours, mut minutes, mut seconds) = (0i64, 0i64, 0i64);
    let mut fraction = 0i32;
    let mut remaining = time;
    let mut previous = None;
    while !remaining.is_empty() {
        let (number, unit) = component(&mut remaining)?;
        let (index, field, multiplier) = match unit.to_ascii_uppercase() {
            b'H' => (0, &mut hours, 3600),
            b'M' => (1, &mut minutes, 60),
            b'S' => (2, &mut seconds, 1),
            _ => return Err(malformed("Invalid ISO duration unit")),
        };
        ordered(&mut previous, index)?;
        let (whole, fractional) = if unit.eq_ignore_ascii_case(&b'S') {
            number
                .split_once(['.', ','])
                .map_or((number, None), |(whole, fractional)| (whole, Some(fractional)))
        } else {
            (number, None)
        };
        signed_digits(whole)?;
        *field = whole
            .parse::<i64>()
            .map_err(|error| malformed(error.to_string()))?
            .checked_mul(multiplier)
            .ok_or_else(|| malformed("Interval seconds overflow"))?;
        if let Some(digits) = fractional {
            if digits.len() > 9 || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
                return Err(malformed("Interval seconds allow at most nine fractional digits"));
            }
            fraction = digits.bytes().fold(0i32, |value, byte| value * 10 + i32::from(byte - b'0'))
                * 10i32.pow(9 - digits.len() as u32);
            if whole.starts_with('-') {
                fraction = -fraction;
            }
        }
    }
    let seconds = minutes
        .checked_add(seconds)
        .and_then(|minutes| hours.checked_add(minutes))
        .and_then(|seconds| days.checked_add(seconds))
        .and_then(|seconds| seconds.checked_add(i64::from(fraction.div_euclid(1_000_000_000))))
        .ok_or_else(|| malformed("Duration seconds overflow"))?;
    let fraction = fraction.rem_euclid(1_000_000_000) as u32;
    if !negative {
        return Ok((seconds, fraction));
    }
    let (seconds, fraction) = if fraction == 0 {
        (-i128::from(seconds), 0)
    } else {
        (-i128::from(seconds) - 1, 1_000_000_000 - fraction)
    };
    Ok((
        i64::try_from(seconds).map_err(|_| malformed("Duration seconds overflow"))?,
        fraction,
    ))
}

fn component<'a>(remaining: &mut &'a str) -> Result<(&'a str, u8), TransitRefusal> {
    let input = *remaining;
    let tail = input.trim_start_matches(|character: char| !character.is_ascii_alphabetic());
    let mut rest = tail.chars();
    let unit = rest
        .next()
        .and_then(|unit| u8::try_from(unit).ok())
        .ok_or_else(|| malformed("Unterminated ISO interval component"))?;
    *remaining = rest.as_str();
    Ok((input.split_at(input.len() - tail.len()).0, unit))
}

fn signed_digits(number: &str) -> Result<(), TransitRefusal> {
    let digits = number.strip_prefix(['-', '+']).unwrap_or(number);
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(malformed("Invalid ISO interval number"));
    }
    Ok(())
}

fn ordered(previous: &mut Option<usize>, index: usize) -> Result<(), TransitRefusal> {
    if previous.is_some_and(|previous| previous >= index) {
        return Err(malformed("Repeated or out-of-order interval component"));
    }
    *previous = Some(index);
    Ok(())
}
