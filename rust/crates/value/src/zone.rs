use std::{fmt, sync::OnceLock};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
use crate::error::{Anomaly, Result};
use crate::{calendar::{CivilDate, CivilDateTime}, instant_text::Instant};
use crate::tzdb::{self, Database, Rule, Rules};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod offsets;
#[cfg(verus_keep_ghost)]
pub use offsets::{Zone, a_later_reading_never_resolves_earlier, changes, in_gap, resolves, steady, unchanged, whole};

const MIN_INSTANT_SECOND: i64 = -31_557_014_167_219_200;
const MAX_INSTANT_SECOND: i64 = 31_556_889_864_403_199;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::INVALID_TIMEZONE)))]
fn invalid(message: impl crate::error::Wording) -> Anomaly { Anomaly::from_code(crate::errors::INVALID_TIMEZONE, message) }
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::ZONE_TIME_OVERFLOW)))]
pub(crate) fn overflow() -> Anomaly { Anomaly::from_code(crate::errors::ZONE_TIME_OVERFLOW, "Temporal value exceeds its calendar representation") }

/// An integral UTC offset in the inclusive range −18 through +18 hours.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct FixedOffset(i32);

#[cfg(verus_keep_ghost)]
verus! {

impl FixedOffset {
    /// Seconds east of UTC.
    pub closed spec fn east(self) -> int { self.0 as int }
}

}

impl FixedOffset {
    pub const UTC: Self = Self(0);
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl FixedOffset {
    /// Validates seconds east of UTC.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        -64_800 <= seconds <= 64_800 ==> (out matches Ok(offset) && offset.east() == seconds),
        !(-64_800 <= seconds <= 64_800) ==> (out matches Err(refusal) && refusal.raised_by(crate::errors::INVALID_TIMEZONE)),
    ))]
    pub fn from_seconds(seconds: i32) -> Result<Self> {
        if seconds < -64_800 || 64_800 < seconds { return Err(invalid("Zone offset not in valid range: -18:00 to +18:00")); }
        Ok(Self(seconds))
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.east()))]
    pub fn seconds(self) -> i32 { self.0 }
}

impl FixedOffset {
    /// Parses Java `ZoneOffset.of` spellings: `Z`, signed hours, compact hour/minute/second, or colon-separated forms.
    pub fn parse(text: &str) -> Result<Self> {
        if text == "Z" { return Ok(Self::UTC); }
        let invalid_format = || invalid(format!("Invalid ID for ZoneOffset, invalid format: {text}"));
        let mut units = [0u16; 9];
        let mut len = 0;
        for unit in text.encode_utf16() {
            *units.get_mut(len).ok_or_else(invalid_format)? = unit;
            len += 1;
        }
        if len == 2 {
            units[2] = units[1];
            units[1] = u16::from(b'0');
            len = 3;
        }
        let shown = || char::decode_utf16(units.iter().copied().take(len))
            .map(|unit| unit.unwrap_or(char::REPLACEMENT_CHARACTER)).collect::<String>();
        let fail = |reason| invalid(format!("Invalid ID for ZoneOffset, {reason}: {}", shown()));
        let pair = |colon: Option<u16>, first: u16, second: u16| {
            if colon.is_some_and(|unit| unit != u16::from(b':')) {
                return Err(fail("colon not found when expected"));
            }
            let digit = |value| (u16::from(b'0')..=u16::from(b'9')).contains(&value);
            if !digit(first) || !digit(second) { return Err(fail("non numeric characters found")); }
            Ok(i32::from(first - u16::from(b'0')) * 10 + i32::from(second - u16::from(b'0')))
        };
        let (hours, minutes, seconds) = match len {
            3 => (pair(None, units[1], units[2])?, 0, 0),
            5 => (pair(None, units[1], units[2])?, pair(None, units[3], units[4])?, 0),
            6 => (pair(None, units[1], units[2])?, pair(Some(units[3]), units[4], units[5])?, 0),
            7 => (pair(None, units[1], units[2])?, pair(None, units[3], units[4])?, pair(None, units[5], units[6])?),
            9 => (pair(None, units[1], units[2])?, pair(Some(units[3]), units[4], units[5])?, pair(Some(units[6]), units[7], units[8])?),
            _ => return Err(invalid_format()),
        };
        let sign = match units[0] {
            value if value == u16::from(b'+') => 1,
            value if value == u16::from(b'-') => -1,
            _ => return Err(fail("plus/minus not found when expected")),
        };
        for (name, offset, limit) in [("hours", hours, 18), ("minutes", minutes, 59), ("seconds", seconds, 59)] {
            if offset > limit {
                return Err(invalid(format!("Zone offset {name} not in valid range: value {} is not in the range -{limit} to {limit}", sign * offset)));
            }
        }
        Self::from_seconds(sign * (hours * 3600 + minutes * 60 + seconds))
    }
}

impl fmt::Display for FixedOffset {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0 == 0 { return out.write_str("Z"); }
        let value = self.0.abs();
        write!(out, "{}{:02}:{:02}", if self.0 < 0 { '-' } else { '+' }, value / 3600, value / 60 % 60)?;
        if value % 60 != 0 { write!(out, ":{:02}", value % 60)?; }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Prefix { None, Utc, Gmt, Ut }
impl Prefix { fn text(self) -> &'static str { match self { Self::None => "", Self::Utc => "UTC", Self::Gmt => "GMT", Self::Ut => "UT" } } }

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum ZoneKind { Fixed { offset: FixedOffset, prefix: Prefix }, Region(Region) }

/// A region of the process's zone database, identified by its name, which is unique within that one database.
#[derive(Clone, Copy)]
struct Region { name: &'static str, rules: &'static Rules }
impl PartialEq for Region { fn eq(&self, other: &Self) -> bool { self.name == other.name } }
impl Eq for Region {}
impl std::hash::Hash for Region { fn hash<H: std::hash::Hasher>(&self, state: &mut H) { self.name.hash(state); } }
impl fmt::Debug for Region { fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result { out.debug_tuple("Region").field(&self.name).finish() } }

/// A validated timezone backed by the process's zone database or a fixed UTC offset.
/// After the first region lookup loads the database, lookups allocate no memory and perform no I/O; names and rules remain valid for the process lifetime.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ZoneId { kind: ZoneKind }

impl ZoneId {
    /// Parses Java `ZoneId.of` names without the optional short-ID alias map.
    /// Unknown names and invalid offset spellings return `rtdb.value/invalid-timezone`; a region name, when the zone database cannot be loaded, `rtdb/tzdb-unavailable`.
    pub fn parse(name: &str) -> Result<Self> {
        for (text, prefix) in [("UTC", Prefix::Utc), ("GMT", Prefix::Gmt), ("UT", Prefix::Ut)] {
            if let Some(suffix) = name.strip_prefix(text) {
                if suffix.is_empty() { return Ok(Self { kind: ZoneKind::Fixed { offset: FixedOffset::UTC, prefix } }); }
                if suffix.starts_with(['+', '-']) {
                    let offset = FixedOffset::parse(suffix).map_err(|_| invalid(format!("Invalid ID for offset-based ZoneId: {name}")))?;
                    return Ok(Self { kind: ZoneKind::Fixed { offset, prefix } });
                }
            }
        }
        if name.encode_utf16().nth(1).is_none() || name.starts_with(['+', '-']) {
            return Ok(Self { kind: ZoneKind::Fixed { offset: FixedOffset::parse(name)?, prefix: Prefix::None } });
        }
        let database = database()?;
        let index = database.zones.binary_search_by(|zone| zone.name.as_str().cmp(name)).map_err(|_| {
            let mut bytes = name.bytes();
            if bytes.next().is_some_and(|byte| byte.is_ascii_alphabetic())
                && bytes.all(|byte| byte.is_ascii_alphanumeric() || b"/~._+-".contains(&byte)) {
                invalid(format!("Unknown time-zone ID: {name}"))
            } else {
                invalid(format!("Invalid ID for region-based ZoneId, invalid format: {name}"))
            }
        })?;
        let (name, rules) = database.zones.get(index).and_then(|zone| Some((zone.name.as_str(), database.rules.get(zone.rules)?)))
            .ok_or_else(|| Anomaly::from_code(crate::errors::TZDB_UNAVAILABLE, format!("The time-zone database holds no rules for {name}")))?;
        Ok(Self { kind: ZoneKind::Region(Region { name, rules }) })
    }

    pub fn utc() -> Self { Self { kind: ZoneKind::Fixed { offset: FixedOffset::UTC, prefix: Prefix::Utc } } }

    /// Returns a fixed offset when this zone has no historical or recurring wall-clock changes.
    pub fn fixed_offset(self) -> Option<FixedOffset> {
        match self.kind {
            ZoneKind::Fixed { offset, .. } => Some(offset),
            ZoneKind::Region(Region { rules, .. }) => rules.fixed.then_some(FixedOffset(rules.initial)),
        }
    }

    /// Fixed offsets and fixed-rule regions accept every signed64 epoch second.
    /// Regions with transitions require Java Instant bounds; recurring-rule construction also requires a valid calendar date.
    pub fn offset_at(self, epoch_second: i64) -> Result<FixedOffset> {
        match self.kind {
            ZoneKind::Fixed { offset, .. } => Ok(offset),
            ZoneKind::Region(Region { rules, .. }) => {
                if self.fixed_offset().is_some() { return Ok(FixedOffset(rules.initial)); }
                if !(MIN_INSTANT_SECOND..=MAX_INSTANT_SECOND).contains(&epoch_second) { return Err(overflow()); }
                rules.offset_at(epoch_second).map(FixedOffset)
            }
        }
    }

    /// Resolves a local-clock second to its offset, preferring a valid supplied offset during overlaps.
    /// Without a preference overlaps use the earlier offset; gaps use the offset before the transition.
    pub fn offset_for_local(self, local_second: i64, preferred: Option<FixedOffset>) -> Result<FixedOffset> {
        if let Some(offset) = self.fixed_offset() { return Ok(offset); }
        offsets::taken_by(|second| self.seconds_at(second), local_second, preferred.map(|offset| offset.0)).map(FixedOffset)
    }

    /// The offset at an instant as [`offsets`] reads it: a function of the instant alone, within 18 hours.
    fn seconds_at(self, second: i128) -> Result<i32> {
        self.offset_at(i64::try_from(second).map_err(|_| overflow())?).map(FixedOffset::seconds)
    }

    /// The instant whose local date lies `months` and then `days` after that of the instant `second`, at the same time of day.
    /// A day that the month lacks becomes its last day. Where the clock shows that reading twice, the offset of `second`
    /// is kept if it is one of the two, and else the earlier instant is taken; where the clock skips it, the reading moves
    /// forward by the length of the gap.
    pub fn moved(self, second: i64, months: i64, days: i64) -> Result<i64> {
        offsets::moved(|second| self.seconds_at(second), second, months, days)
    }

    /// Resolves a local date-time to an instant, moving readings in a gap forward by the gap length.
    /// Nanoseconds are preserved; an overlap honors a valid preferred offset.
    pub fn resolve_local(self, local: CivilDateTime, preferred: Option<FixedOffset>) -> Result<Instant> {
        let offset = self.offset_for_local(local.epoch_second(), preferred)?;
        Instant::new(local.epoch_second().checked_sub(i64::from(offset.0)).ok_or_else(overflow)?, local.nano())
    }

    /// Converts an instant to the zone's local date-time, failing beyond the calendar range.
    pub fn local_datetime(self, instant: Instant) -> Result<CivilDateTime> {
        let offset = self.offset_at(instant.seconds())?;
        CivilDateTime::from_epoch_second(instant.seconds().checked_add(i64::from(offset.0)).ok_or_else(overflow)?, instant.nanos())
    }

    /// The offset at which a local-clock second resolves and, if no clock in the zone showed it, the transition that skipped it.
    pub(crate) fn locate(self, local_second: i64) -> Result<(FixedOffset, Option<i64>)> {
        if let Some(offset) = self.fixed_offset() { return Ok((offset, None)); }
        let (offset, skipped) = offsets::located(|second| self.seconds_at(second), local_second)?;
        Ok((FixedOffset(offset), skipped))
    }

    /// Resolves the first valid instant of a calendar day.
    /// A midnight gap starts at the transition instant, including transitions that skip an entire date.
    pub fn start_of_day(self, date: CivilDate) -> Result<i64> {
        let midnight = date.epoch_day() * 86_400;
        let (offset, skipped) = self.locate(midnight)?;
        Ok(skipped.unwrap_or(midnight - i64::from(offset.0)))
    }
}

impl fmt::Display for ZoneId {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.kind {
            ZoneKind::Region(Region { name, .. }) => out.write_str(name),
            ZoneKind::Fixed { offset, prefix } => {
                out.write_str(prefix.text())?;
                if offset != FixedOffset::UTC || prefix == Prefix::None { write!(out, "{offset}")?; }
                Ok(())
            }
        }
    }
}

/// The version of the bundled time-zone rules.
/// - Errors: `rtdb/tzdb-unavailable` when the zone database cannot be loaded.
pub fn tzdb_version() -> Result<&'static str> { Ok(database()?.version.as_str()) }

/// The OpenJDK `tzdb.dat` the build selected and validated.
static BUNDLED_TZDB: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/tzdb.dat"));

static DATABASE: OnceLock<Result<Database>> = OnceLock::new();

fn database() -> Result<&'static Database> {
    DATABASE.get_or_init(|| tzdb::decode(BUNDLED_TZDB).map_err(|message| {
        Anomaly::from_code(crate::errors::TZDB_UNAVAILABLE, format!("Unable to load TZDB time-zone rules from the bundled tzdb.dat: {message}"))
    })).as_ref().map_err(Clone::clone)
}

impl Rules {
    fn offset_at(&self, second: i64) -> Result<i32> {
        let Some(&(last, last_offset)) = self.transitions.last() else { return Ok(self.initial); };
        if second > last && !self.recurring.is_empty() {
            let year = CivilDate::from_epoch_day((second + i64::from(last_offset)).div_euclid(86_400))?.year();
            let mut offset = last_offset;
            for rule in &self.recurring {
                if second < rule.epoch_second(year)? { return Ok(rule.before); }
                offset = rule.after;
            }
            return Ok(offset);
        }
        Ok(offsets::in_force(&self.transitions, second).unwrap_or(self.initial))
    }
}

impl Rule {
    fn epoch_second(&self, year: i32) -> Result<i64> {
        let day = if self.day < 0 { CivilDate::month_length(year, u32::from(self.month)) as i32 + 1 + i32::from(self.day) } else { i32::from(self.day) };
        let mut date = CivilDate::from_ymd(year, u32::from(self.month), day as u32)?;
        if self.weekday != 0 {
            let difference = i64::from(self.weekday) - i64::from(date.iso_day_of_week());
            date = date.plus_days(if self.day < 0 { -(-difference).rem_euclid(7) } else { difference.rem_euclid(7) })?;
        }
        if self.end_of_day { date = date.plus_days(1)?; }
        let offset = match self.definition { 0 => 0, 1 => self.before, _ => self.standard };
        Ok(date.epoch_day() * 86_400 + i64::from(self.second) - i64::from(offset))
    }
}

include!(concat!(env!("OUT_DIR"), "/tzdb.rs"));

/// Version and digest of the checked-in IANA time-zone database bundled in `rtdb-value`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TzdbVersion {
    pub version: &'static str,
    pub sha256: &'static str,
}

pub const TZDB: TzdbVersion = TzdbVersion { version: TZDB_VERSION, sha256: TZDB_SHA256 };

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_bundled_tzdb_is_the_one_the_build_selected() {
        assert!(database().unwrap().zones.iter().any(|zone| zone.name == "Europe/Paris"));
        assert_eq!(tzdb_version().unwrap(), TZDB_VERSION);
    }

    /// The premise `offsets::steady` for the zones that ship, through one whole cycle of the calendar.
    #[test]
    fn no_zone_changes_twice_within_three_days() {
        let database = database().unwrap();
        for zone in &database.zones {
            let rules = &database.rules[zone.rules];
            let mut changes: Vec<i64> = rules.transitions.iter().map(|(second, _)| *second).collect();
            if let Some(&last) = changes.last() {
                let year = CivilDate::from_epoch_day(last.div_euclid(86_400)).unwrap().year();
                changes.extend((year..=year + 400).flat_map(|year| rules.recurring.iter().map(move |rule| rule.epoch_second(year).unwrap()))
                    .filter(|second| *second > last));
            }
            assert!(changes.is_sorted_by(|one, next| next - one >= 259_200), "{}", zone.name);
        }
    }
}
