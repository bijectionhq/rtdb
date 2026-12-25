use rtdb_value::error::Result;
use crate::codec_step;
use crate::errors::{invalid, temporal_overflow};

pub(crate) fn parse(text: &str) -> Result<(i32, i32, i64)> {
    let (negative, text) = text.strip_prefix('-').map_or((false, text), |text| (true, text));
    let text = text.strip_prefix('P').ok_or_else(|| invalid("Interval requires an ISO-8601 P prefix"))?;
    let (period, time) = text.split_once('T').map_or((text, ""), |parts| parts);
    let (months, days) = period_parts(period, negative, false)?;
    let months = i32::try_from(months).map_err(invalid)?;
    let (seconds, fraction) = duration_parts(time, 0, negative, false)?;
    let nanos = duration_nanos(seconds, fraction)?;
    Ok((months, days, nanos))
}

fn period_parts(period: &str, negative: bool, period_syntax: bool) -> Result<(i64, i32)> {
    let (mut years, mut months, mut weeks, mut days) = (0i32, 0i32, 0i32, 0i32);
    let mut remaining = period;
    let mut previous = None;
    while !remaining.is_empty() {
        let (number, unit) = component(&mut remaining)?;
        let unit = if period_syntax { unit.to_ascii_uppercase() } else { unit };
        let (index, field) = match unit { b'Y' => (0, &mut years), b'M' => (1, &mut months), b'W' => (2, &mut weeks), b'D' => (3, &mut days), _ => return Err(invalid("Invalid ISO period unit")) };
        ordered(&mut previous, index)?;
        signed_digits(number, period_syntax)?;
        let value = number.parse::<i32>().map_err(invalid)?;
        *field = if negative { value.checked_neg().ok_or_else(|| invalid("Interval period overflow"))? } else { value };
    }
    let months = i64::from(years) * 12 + i64::from(months);
    let days = weeks.checked_mul(7).and_then(|weeks| days.checked_add(weeks)).ok_or_else(|| invalid("Interval days overflow"))?;
    Ok((months, days))
}

pub(crate) fn duration_micros(text: &str) -> Result<i64> {
    let (seconds, nanos) = duration(text)?;
    seconds
        .checked_mul(1_000_000)
        .and_then(|micros| micros.checked_add(i64::from(nanos / 1000)))
        .ok_or_else(|| temporal_overflow("Duration microseconds overflow"))
}

fn duration_nanos(seconds: i64, fraction: u32) -> Result<i64> {
    i64::try_from(i128::from(seconds) * 1_000_000_000 + i128::from(fraction)).map_err(invalid)
}

fn duration(text: &str) -> Result<(i64, u32)> {
    let (negative, text) = text.strip_prefix('-').map_or((false, text.strip_prefix('+').unwrap_or(text)), |text| (true, text));
    let text = text.strip_prefix(['P', 'p']).ok_or_else(|| invalid("Duration requires an ISO-8601 P prefix"))?;
    let (date, time) = text.split_once(['T', 't']).map_or((text, None), |(date, time)| (date, Some(time)));
    if (time == Some("") && text.ends_with('T')) || (date.is_empty() && time.is_none_or(str::is_empty)) { return Err(invalid("Duration requires a component")); }
    let days = if date.is_empty() { 0 } else {
        let number = date.strip_suffix(['D', 'd']).ok_or_else(|| invalid("Duration date part requires days"))?;
        signed_digits(number, true)?;
        number.parse::<i64>().map_err(invalid)?.checked_mul(86_400).ok_or_else(|| invalid("Duration days overflow"))?
    };
    duration_parts(time.unwrap_or(""), days, negative, true)
}

fn duration_parts(time: &str, days: i64, negative: bool, duration_syntax: bool) -> Result<(i64, u32)> {
    let (mut hours, mut minutes, mut seconds) = (0i64, 0i64, 0i64);
    let mut fraction = 0i32;
    let mut remaining = time;
    let mut previous = None;
    while !remaining.is_empty() {
        let (number, unit) = component(&mut remaining)?;
        let unit = if duration_syntax { unit.to_ascii_uppercase() } else { unit };
        let (index, field, multiplier) = match unit { b'H' => (0, &mut hours, 3600), b'M' => (1, &mut minutes, 60), b'S' => (2, &mut seconds, 1), _ => return Err(invalid("Invalid ISO duration unit")) };
        ordered(&mut previous, index)?;
        let parts = if duration_syntax { number.split_once(['.', ',']) } else { number.split_once('.') };
        let (whole, fractional) = match parts {
            Some((whole, fractional)) if unit == b'S' => (whole, Some(fractional)),
            _ => (number, None),
        };
        signed_digits(whole, duration_syntax)?;
        *field = whole.parse::<i64>().map_err(invalid)?.checked_mul(multiplier).ok_or_else(|| invalid("Interval seconds overflow"))?;
        if let Some(digits) = fractional {
            if digits.len() > 9 || !digits.bytes().all(|byte| byte.is_ascii_digit()) { return Err(invalid("Interval seconds allow at most nine fractional digits")); }
            fraction = digits.bytes().fold(0i32, |value, byte| value * 10 + i32::from(byte - b'0')) * 10i32.pow(9 - digits.len() as u32);
            if whole.starts_with('-') { fraction = -fraction; }
        }
    }
    let seconds = minutes.checked_add(seconds).and_then(|minutes| hours.checked_add(minutes)).and_then(|seconds| days.checked_add(seconds))
        .and_then(|seconds| seconds.checked_add(i64::from(fraction.div_euclid(1_000_000_000)))).ok_or_else(|| invalid("Duration seconds overflow"))?;
    let fraction = fraction.rem_euclid(1_000_000_000) as u32;
    if !negative { return Ok((seconds, fraction)); }
    let (seconds, fraction) = if fraction == 0 { (-i128::from(seconds), 0) } else { (-i128::from(seconds) - 1, 1_000_000_000 - fraction) };
    Ok((i64::try_from(seconds).map_err(invalid)?, fraction))
}

fn component<'a>(remaining: &mut &'a str) -> Result<(&'a str, u8)> {
    let input = *remaining;
    let number = input.trim_start_matches(|character: char| !character.is_ascii_alphabetic());
    let mut rest = number.chars();
    let unit = rest.next().ok_or_else(|| invalid("Unterminated ISO interval component"))?;
    *remaining = rest.as_str();
    Ok((input.split_at(input.len() - number.len()).0, u8::try_from(unit).map_err(invalid)?))
}

fn signed_digits(number: &str, plus: bool) -> Result<()> {
    let digits = number.strip_prefix('-').or_else(|| if plus { number.strip_prefix('+') } else { None }).unwrap_or(number);
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) { return Err(invalid("Invalid ISO interval number")); }
    Ok(())
}

fn ordered(previous: &mut Option<usize>, index: usize) -> Result<()> {
    if !codec_step::interval_component_order_ok(*previous, index) { return Err(invalid("Repeated or out-of-order interval component")); }
    *previous = Some(index);
    Ok(())
}
