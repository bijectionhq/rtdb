//! SQL and ISO temporal literal parsing and query-clock resolution (Pass H D22).
//!
//! What stands in the bytes is read and proved here: the date, the clock, the offset, and the local time that they name.
//! The name of a region, the words of a message and the text of a SQL DATE or TIME are not. Within the module a refusal
//! is a [`TimestampParseError`]. It becomes an [`Anomaly`] in `into_anomaly`, `into_date_time_parse` and `invalid` alone.

use {crate::{
    calendar::{CivilDate, CivilDateTime, calendar_step},
    instant_text::Instant,
    logical::TimeUnit,
    zone::{FixedOffset, ZoneId},
}, rtdb_value::{
    error::{Anomaly, Result},
    timestamp::Timestamp,
}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fields;
use fields::{TimestampParseError, clock_prefix, date_prefix, invalid, local_of, offset, timestamp_offset};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sql_time_step;
use sql_time_step as step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sql_time_w29_step;
use sql_time_w29_step as placed;

struct ParsedTimestamp<'a> {
    local: CivilDateTime,
    has_clock: bool,
    zone: Option<&'a str>,
    offset: Option<FixedOffset>,
}

impl TimestampParseError {
    fn into_anomaly(self, source: &str) -> Anomaly {
        match self.parse_message(source) {
            Some(message) => Anomaly::from_code(rtdb_value::errors::INVALID_DATE_TIME,
                format!("invalid timestamp: {message}"),
            )
            .with_context("timestamp", source.into()),
            None => invalid(),
        }
    }

    fn into_date_time_parse(self, source: &str) -> Anomaly {
        match self.parse_message(source) {
            Some(message) => Anomaly::from_code(rtdb_value::errors::DATE_TIME_PARSE, message)
                .with_context("date-time", source.replace(' ', "T").into()),
            None => invalid(),
        }
    }

    fn parse_message(self, source: &str) -> Option<String> {
        let mut text = source.replace(' ', "T");
        if let Some((index, _)) = text.char_indices().nth(64) {
            text.truncate(index);
            text.push_str("...");
        }
        let description = match self {
            Self::Expected(index) => format!(" at index {index}"),
            Self::Trailing(index) => format!(", unparsed text found at index {index}"),
            Self::InvalidField { field, range, value } => {
                format!(": Invalid value for {field} (valid values {range}): {value}")
            }
            Self::OffsetFields => ": Value out of range: Hour[0-23], Minute[0-59], Second[0-59]".into(),
            Self::OffsetRange => ": Zone offset not in valid range: -18:00 to +18:00".into(),
            Self::DateOverflow => return None,
        };
        Some(format!("Text '{text}' could not be parsed{description}"))
    }
}

fn scan_timestamp(text: &str) -> std::result::Result<ParsedTimestamp<'_>, TimestampParseError> {
    let bytes = text.as_bytes();
    let (year, month, day, date_end) = date_prefix(bytes)?;
    let clock = clock_prefix(bytes, date_end);
    let (offset, mut end) = timestamp_offset(bytes, clock.map_or(date_end, |(_, end)| end))?;
    let mut zone = None;
    if placed::opens_region(bytes.get(end).copied())
        && let Some((name, _)) = text.get(end + 1..).and_then(|rest| rest.split_once(']'))
        && ZoneId::parse(name).is_ok()
    {
        zone = Some(name);
        end = placed::behind_region(end, name.len());
    }
    if !placed::reads_whole(end, bytes.len()) {
        return Err(TimestampParseError::Trailing(text.char_indices().take_while(|(at, _)| *at < end).count()));
    }

    let local = local_of(year, month, day, clock.map(|(fields, _)| fields))?;
    Ok(ParsedTimestamp {
        local,
        has_clock: clock.is_some(),
        zone,
        offset,
    })
}

fn parse(text: &str) -> Result<ParsedTimestamp<'_>> {
    scan_timestamp(text).map_err(|_| invalid())
}

impl ParsedTimestamp<'_> {
    fn has_zone(&self) -> bool { step::names_zone(self.zone.is_some(), self.offset.is_some()) }

    fn instant(&self, default_zone: &str) -> Result<Instant> {
        if step::offset_decides(self.has_clock, self.zone.is_some())
            && let Some(offset) = self.offset
        {
            return Instant::new(
                placed::utc_second(self.local.epoch_second(), offset.seconds()),
                self.local.nano(),
            );
        }
        ZoneId::parse(self.zone.unwrap_or(default_zone))
            .map_err(|_| invalid())?
            .resolve_local(self.local, None)
    }
}

/// Parses a timestamp string or `infinity`/`-infinity` into epoch microseconds.
pub fn parse_timestamp(text: &str, timezone: &str) -> Result<Timestamp> {
    if text == "infinity" {
        return Ok(Timestamp::MAX);
    }
    if text == "-infinity" {
        return Ok(Timestamp::MIN);
    }
    parse_sql_timestamp_instant(text, timezone)?.as_micros()
}

/// Resolves the SQL timestamp grammar to an instant, using `default_zone` when no offset or region is present.
pub fn parse_sql_timestamp_instant(text: &str, default_zone: &str) -> Result<Instant> {
    scan_timestamp(text)
        .map_err(|error| error.into_date_time_parse(text))?
        .instant(default_zone)
}

/// Extracts local date/time fields from the SQL timestamp grammar without applying an offset or region.
pub fn parse_sql_local_datetime(text: &str) -> Result<CivilDateTime> {
    let parsed = parse(text)?;
    if !parsed.has_clock {
        return Err(invalid());
    }
    Ok(parsed.local)
}

/// Resolves a SQL timestamp carrying an explicit offset or region into its instant and normalized zone.
pub fn parse_sql_zoned_datetime(text: &str) -> Result<(Instant, ZoneId)> {
    let parsed = parse(text)?;
    let zone = if let Some(zone) = parsed.zone {
        ZoneId::parse(zone)?
    } else if let Some(offset) = parsed.offset {
        ZoneId::parse(&offset.to_string())?
    } else {
        return Err(invalid());
    };
    Ok((parsed.instant("UTC")?, zone))
}

/// Parses text of a type of microseconds, and cuts it there. A literal keeps its nanoseconds ([`parse_sql_timestamp_literal`]).
pub fn parse_sql_timestamp_micros(text: &str) -> Result<(i64, Option<String>)> {
    let (instant, timezone) = instant_and_zone(text)?;
    Ok((instant.as_micros()?.0, timezone))
}

/// Parses a SQL timestamp literal into its exact ticks ([`Instant::exact_ticks`]) and its optional zone.
pub fn parse_sql_timestamp_literal(text: &str) -> Result<(i64, TimeUnit, Option<String>)> {
    let (instant, timezone) = instant_and_zone(text)?;
    let (value, unit) = instant.exact_ticks()?;
    Ok((value, unit, timezone))
}

/// The instant of a timestamp with a zone, or a local time read as if in UTC.
fn instant_and_zone(text: &str) -> Result<(Instant, Option<String>)> {
    let parsed = parse(text)?;
    let timezone = parsed.zone.map(str::to_owned).or_else(|| parsed.offset.map(|offset| offset.to_string()));
    let instant = if timezone.is_some() {
        parsed.instant("UTC")?
    } else {
        Instant::new(parsed.local.epoch_second(), parsed.local.nano())?
    };
    Ok((instant, timezone))
}

/// Parses the SQL timestamp grammar with full nanosecond precision for casts.
pub fn parse_sql_timestamp_cast(text: &str, zoned: bool) -> Result<i128> {
    let parsed = scan_timestamp(text).map_err(|error| error.into_anomaly(text))?;
    if step::misses_zone(zoned, parsed.has_zone()) {
        return Err(invalid());
    }
    if zoned {
        let instant = parsed.instant("UTC")?;
        return Ok(calendar_step::epoch_nanos_at(instant.seconds(), instant.nanos()));
    }
    let local = if let Some(name) = parsed.zone {
        let instant = parsed.instant("UTC")?;
        ZoneId::parse(name).map_err(|_| invalid())?.local_datetime(instant)?
    } else {
        parsed.local
    };
    Ok(local.epoch_nanos())
}

/// Parses a SQL DATE literal.
pub fn parse_sql_date_literal(text: &str) -> Result<CivilDate> {
    CivilDate::parse_iso(text).map_err(|_| match date_field_message(text) {
        Some(message) => Anomaly::from_code(rtdb_value::errors::DATE_TIME_PARSE,
            format!("Text '{text}' could not be parsed: {message}"),
        ),
        None => invalid(),
    })
}

fn date_field_message(text: &str) -> Option<String> {
    const MONTHS: [&str; 12] = [
        "JANUARY", "FEBRUARY", "MARCH", "APRIL", "MAY", "JUNE", "JULY", "AUGUST", "SEPTEMBER",
        "OCTOBER", "NOVEMBER", "DECEMBER",
    ];
    let (year, month, day) = date_fields(text)?;
    let Some(name) = step::month_index(month).and_then(|index| MONTHS.get(index)) else {
        return Some(format!("Invalid value for MonthOfYear (valid values 1 - 12): {month}"));
    };
    if !step::day_possible(day) {
        return Some(format!("Invalid value for DayOfMonth (valid values 1 - 28/31): {day}"));
    }
    if step::day_exists(day, CivilDate::month_length(year, month)) {
        return None;
    }
    Some(if step::leap_day(month, day) {
        format!("Invalid date 'February 29' as '{year}' is not a leap year")
    } else {
        format!("Invalid date '{name} {day}'")
    })
}

/// The year, the month and the day that a text writes between its last two minus signs.
fn date_fields(text: &str) -> Option<(i32, u32, u32)> {
    let mut parts = text.rsplitn(3, '-');
    let (day, month, year) = (parts.next()?, parts.next()?, parts.next()?);
    if !step::date_sized(month.len(), day.len()) {
        return None;
    }
    Some((year.parse().ok()?, month.parse().ok()?, day.parse().ok()?))
}

/// Validates SQL TIME literal spelling, including optional offset and fractional seconds.
pub fn validate_sql_time_literal(text: &str) -> Result<()> {
    let clock = time_clock(text)?;
    let (clock, fraction) = match clock.split_once('.') {
        Some((clock, fraction)) => (clock, Some(fraction)),
        None => (clock, None),
    };
    let mut fields = clock.split(':');
    let (hours, minutes, seconds) = (time_field(fields.next())?, time_field(fields.next())?, time_field(fields.next())?);
    if fields.next().is_some() {
        return Err(invalid());
    }
    let nanos = fraction.map(fraction_nanos).transpose()?.unwrap_or(0);
    if !step::time_in_day(hours, minutes, seconds, nanos) {
        return Err(invalid());
    }
    Ok(())
}

/// The part of a TIME in front of its offset.
fn time_clock(text: &str) -> Result<&str> {
    match text.find(['+', '-']).and_then(|at| text.split_at_checked(at)) {
        Some((clock, zone)) if step::time_offset_admitted(zone.len(), offset(zone).is_some()) => Ok(clock),
        Some(_) => Err(invalid()),
        None => Ok(text),
    }
}

/// An hour, a minute or a second of a TIME.
fn time_field(value: Option<&str>) -> Result<u32> {
    let value = value.ok_or_else(invalid)?;
    if !step::time_field_sized(value.len()) || !calendar_step::all_digits(value.as_bytes()) {
        return Err(invalid());
    }
    value.parse().map_err(|_| invalid())
}

/// The billionths that a fraction writes. One of more than nine digits counts for none.
fn fraction_nanos(fraction: &str) -> Result<i64> {
    if fraction.is_empty() || !calendar_step::all_digits(fraction.as_bytes()) {
        return Err(invalid());
    }
    let value = fraction.parse::<i64>().map_err(|_| invalid())?;
    Ok(step::fraction_scale(fraction.len()).map_or(0, |places| value * 10i64.pow(places)))
}

/// Resolves a query CLOCK_TIME string, resolving bare dates at midnight in `default_zone`.
pub fn parse_query_clock(text: &str, default_zone: &str) -> Result<Instant> {
    let parsed = parse(text)?;
    if !parsed.has_zone() {
        return ZoneId::parse(default_zone)?
            .resolve_local(CivilDateTime::midnight(parsed.local.date()), None);
    }
    parsed.instant(default_zone)
}
