//! Validate the whole scalar before writing its first byte.
//! Calendar conversions, zone rules and signed duration digits belong to storage encoding.

use std::fmt::{self, Display};
use std::io::Write;

use rtdb_storage_encoding::{
    calendar::{CivilDate, CivilDateTime, NANOS_PER_DAY},
    logical::TimeUnit,
    temporal_text::{DurationLiteral, TextDialect, nanos},
    zone::{FixedOffset, ZoneId},
};
use rtdb_value::error::{Anomaly, Result};

const SECOND: i128 = 1_000_000_000;

pub(in crate::codec) struct TemporalText<'a>(Form<'a>);

enum Form<'a> {
    Date(CivilDate),
    Time(Clock),
    Timestamp {
        date: CivilDate,
        clock: Clock,
        offset: Option<FixedOffset>,
        name: Option<&'a str>,
    },
    Duration(DurationLiteral),
    Interval { months: i32, days: i32, time: Option<DurationLiteral> },
}

struct Clock {
    second: u32,
    fraction: u32,
    dialect: TextDialect,
}

fn invalid(error: impl Display) -> Anomaly {
    Anomaly::from_code(rtdb_value::errors::TEMPORAL_TEXT, error.to_string())
}

fn duration(value: i128) -> Result<DurationLiteral> {
    let seconds = i64::try_from(value.div_euclid(SECOND)).map_err(invalid)?;
    DurationLiteral::try_from((seconds, value.rem_euclid(SECOND) as u32)).map_err(invalid)
}

fn named_zone(name: &str, dialect: TextDialect) -> bool {
    dialect == TextDialect::Iso8601 && name != "Z" && !name.starts_with(['+', '-'])
}

impl<'a> TemporalText<'a> {
    pub(in crate::codec) fn date(days: i64) -> Result<Self> {
        Ok(Self(Form::Date(CivilDate::from_epoch_day(days)?)))
    }

    pub(in crate::codec) fn time(value: i128, dialect: TextDialect) -> Result<Self> {
        if !(0..i128::from(NANOS_PER_DAY)).contains(&value) {
            return Err(invalid("Time is outside a day"));
        }
        Ok(Self(Form::Time(Clock {
            second: (value / SECOND) as u32,
            fraction: (value % SECOND) as u32,
            dialect,
        })))
    }

    pub(in crate::codec) fn timestamp(
        value: i64, unit: TimeUnit, zone: Option<&'a str>, dialect: TextDialect,
    ) -> Result<Self> {
        let total = nanos(value, unit);
        let seconds = i64::try_from(total.div_euclid(SECOND)).map_err(invalid)?;
        let offset = zone.map(ZoneId::parse).transpose()?
            .map(|zone| zone.offset_at(seconds)).transpose()?;
        let local = CivilDateTime::from_epoch_second(
            seconds.checked_add(i64::from(offset.map_or(0, FixedOffset::seconds)))
                .ok_or_else(|| invalid("Timestamp offset overflow"))?,
            total.rem_euclid(SECOND) as u32,
        )?;
        let fraction = match dialect {
            TextDialect::Iso8601 => local.nano(),
            TextDialect::SpaceSeparated => local.nano() / 1000 * 1000,
        };
        Ok(Self(Form::Timestamp {
            date: local.date(),
            clock: Clock { second: local.second_of_day(), fraction, dialect },
            offset,
            name: zone.filter(|name| named_zone(name, dialect)),
        }))
    }

    pub(in crate::codec) fn without_zone_name(mut self) -> Self {
        if let Form::Timestamp { name, .. } = &mut self.0 {
            *name = None;
        }
        self
    }

    pub(in crate::codec) fn duration(value: i128) -> Result<Self> {
        Ok(Self(Form::Duration(duration(value)?)))
    }

    pub(in crate::codec) fn interval(months: i32, days: i32, nanos: i64) -> Result<Self> {
        let time = (nanos != 0).then(|| duration(i128::from(nanos))).transpose()?;
        Ok(Self(Form::Interval { months, days, time }))
    }

    pub(in crate::codec) fn write_to(self, output: &mut impl Write) -> Result<()> {
        write!(output, "{self}").map_err(super::write_error)
    }
}

impl Display for Clock {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        let second = self.second % 60;
        let iso = self.dialect == TextDialect::Iso8601;
        write!(out, "{:02}:{:02}", self.second / 3600, self.second / 60 % 60)?;
        if iso && second == 0 && self.fraction == 0 {
            return Ok(());
        }
        write!(out, ":{second:02}")?;
        write_fraction(out, self.fraction, iso)
    }
}

fn write_fraction(out: &mut fmt::Formatter<'_>, mut value: u32, iso: bool) -> fmt::Result {
    if value == 0 { return Ok(()); }
    let (divisor, digits) = if iso { (1000, 3) } else { (10, 1) };
    let mut width = 9;
    while value % divisor == 0 {
        value /= divisor;
        width -= digits;
    }
    write!(out, ".{value:0width$}")
}

/// The interval has already written the duration's leading P.
struct TimePart<'a, 'b>(&'a mut fmt::Formatter<'b>);

impl fmt::Write for TimePart<'_, '_> {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        self.0.write_str(text.trim_start_matches('P'))
    }
}

impl Display for TemporalText<'_> {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            Form::Date(date) => date.fmt(out),
            Form::Time(clock) => clock.fmt(out),
            Form::Timestamp { date, clock, offset, name } => write_timestamp(out, date, clock, *offset, *name),
            Form::Duration(duration) => duration.fmt(out),
            Form::Interval { months, days, time } => write_interval(out, *months, *days, time.as_ref()),
        }
    }
}

fn write_timestamp(
    out: &mut fmt::Formatter<'_>, date: &CivilDate, clock: &Clock, offset: Option<FixedOffset>, name: Option<&str>,
) -> fmt::Result {
    let iso = clock.dialect == TextDialect::Iso8601;
    let separator = if iso { 'T' } else { ' ' };
    write!(out, "{date}{separator}{clock}")?;
    if let Some(offset) = offset { write_offset(out, offset, iso)?; }
    if let Some(name) = name { write!(out, "[{name}]")?; }
    Ok(())
}

fn write_offset(out: &mut fmt::Formatter<'_>, offset: FixedOffset, iso: bool) -> fmt::Result {
    if !iso && offset == FixedOffset::UTC { out.write_str("+00:00") }
    else { offset.fmt(out) }
}

fn write_interval(out: &mut fmt::Formatter<'_>, months: i32, days: i32, time: Option<&DurationLiteral>) -> fmt::Result {
    use fmt::Write as _;
    out.write_str("P")?;
    if months / 12 != 0 { write!(out, "{}Y", months / 12)?; }
    if months % 12 != 0 { write!(out, "{}M", months % 12)?; }
    if days != 0 { write!(out, "{days}D")?; }
    if let Some(duration) = time { write!(TimePart(out), "{duration}")?; }
    Ok(())
}

impl serde::Serialize for TemporalText<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_storage_encoding::temporal_text as reference;

    fn same(text: Result<TemporalText<'_>>, reference: Result<String>) {
        assert_eq!(text.as_ref().map(ToString::to_string), reference.as_ref().cloned());
        if let (Ok(text), Ok(reference)) = (text, reference) {
            assert_eq!(serde_json::to_vec(&text).unwrap(), serde_json::to_vec(&reference).unwrap());
            let mut bytes = [0; 96];
            let mut output = bytes.as_mut_slice();
            text.write_to(&mut output).unwrap();
            let left = output.len();
            assert_eq!(&bytes[..bytes.len() - left], reference.as_bytes());
        }
    }

    #[test]
    fn date_time_and_timestamp_match_both_dialects_at_boundaries() {
        for day in [i64::MIN, -719_528, -1, 0, 2_932_897, i64::MAX] {
            same(TemporalText::date(day), reference::date(day));
        }
        for dialect in [TextDialect::Iso8601, TextDialect::SpaceSeparated] {
            for value in [
                -1, 0, 1, 10, 1000, 1_000_000, 120_000_000, 12_340_000, 123_400_000, 123_456_780,
                60 * SECOND, i128::from(NANOS_PER_DAY) - 1, i128::from(NANOS_PER_DAY),
            ] {
                same(TemporalText::time(value, dialect), reference::time_text(value, dialect == TextDialect::SpaceSeparated));
            }
            for (value, unit) in [
                (-1, TimeUnit::Nanosecond),
                (0, TimeUnit::Second),
                (-2_147_483_647_111_157_001, TimeUnit::Nanosecond),
                (1_711_846_799_999, TimeUnit::Millisecond),
                (1_711_846_800_000_001, TimeUnit::Microsecond),
                (i64::MIN, TimeUnit::Second),
                (i64::MAX, TimeUnit::Second),
            ] {
                for zone in [None, Some("Z"), Some("UTC"), Some("+01:02:03"), Some("-05:30"), Some("Europe/Paris"), Some("bad zone")] {
                    same(
                        TemporalText::timestamp(value, unit, zone, dialect),
                        reference::timestamp_with_dialect(value, unit, zone, dialect),
                    );
                }
            }
        }
    }

    #[test]
    fn durations_and_mixed_periods_keep_one_designator_and_all_fraction_digits() {
        for ticks in [i64::MIN, -3_600_000_000_001, -1, 0, 1, 60_000_000_000, i64::MAX] {
            for unit in [TimeUnit::Second, TimeUnit::Millisecond, TimeUnit::Microsecond, TimeUnit::Nanosecond] {
                let total = nanos(ticks, unit);
                same(TemporalText::duration(total), Ok(reference::format_iso_duration(total)));
            }
            for (months, days) in [(0, 0), (14, -3), (-24, 4), (i32::MIN, i32::MAX)] {
                same(TemporalText::interval(months, days, ticks), Ok(reference::interval(months, days, ticks)));
            }
        }
    }
}
