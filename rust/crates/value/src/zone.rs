use std::{fmt, sync::OnceLock};
use crate::error::{Anomaly, Result};
use crate::{calendar::{CivilDate, CivilDateTime}, instant_text::Instant};
use crate::tzdb::{self, Database, Rule, Rules};

const MIN_INSTANT_SECOND: i64 = -31_557_014_167_219_200;
const MAX_INSTANT_SECOND: i64 = 31_556_889_864_403_199;

fn invalid(message: impl crate::error::Wording) -> Anomaly { Anomaly::from_code(crate::errors::INVALID_TIMEZONE, message) }
fn overflow() -> Anomaly { Anomaly::from_code(crate::errors::ZONE_TIME_OVERFLOW, "Temporal value exceeds its calendar representation") }

/// An integral UTC offset in the inclusive range −18 through +18 hours.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FixedOffset(i32);

impl FixedOffset {
    pub const UTC: Self = Self(0);
    /// Validates seconds east of UTC.
    pub fn from_seconds(seconds: i32) -> Result<Self> {
        if !(-64_800..=64_800).contains(&seconds) { return Err(invalid("Zone offset not in valid range: -18:00 to +18:00")); }
        Ok(Self(seconds))
    }
    pub fn seconds(self) -> i32 { self.0 }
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

    /// Returns the standard offset at a Java Instant epoch second, excluding daylight saving.
    /// Region inputs outside Java Instant's range return `rtdb.value/time-overflow`; fixed offsets accept every signed64 second.
    pub fn standard_offset_at(self, epoch_second: i64) -> Result<FixedOffset> {
        match self.kind {
            ZoneKind::Fixed { offset,.. } => Ok(offset),
            ZoneKind::Region(Region { rules, .. }) => {
                if !(MIN_INSTANT_SECOND..=MAX_INSTANT_SECOND).contains(&epoch_second) { return Err(overflow()); }
                Ok(FixedOffset(rules.standard_at(epoch_second)))
            }
        }
    }

    /// Returns the savings in seconds at the latest historical wall-clock transition at or before the input that has nonzero savings.
    /// Recurring future rules are excluded, matching traversal of Java `ZoneRules.getTransitions`.
    /// Returns zero when no such transition exists and uses the same input-range checks as `standard_offset_at`.
    pub fn historical_daylight_savings_before(self, epoch_second: i64) -> Result<i32> {
        let ZoneKind::Region(Region { rules, .. }) = self.kind else { return Ok(0); };
        if !(MIN_INSTANT_SECOND..=MAX_INSTANT_SECOND).contains(&epoch_second) { return Err(overflow()); }
        Ok(rules.transitions.iter().rev().filter(|(second,_)|*second <= epoch_second).find_map(|(second,offset)| {
            let saving = offset - rules.standard_at(*second);
            (saving != 0).then_some(saving)
        }).unwrap_or(0))
    }

    /// Resolves a local-clock second to its offset, preferring a valid supplied offset during overlaps.
    /// Without a preference overlaps use the earlier offset; gaps use the offset before the transition.
    pub fn offset_for_local(self, local_second: i64, preferred: Option<FixedOffset>) -> Result<FixedOffset> {
        if let Some(offset) = self.fixed_offset() { return Ok(offset); }
        let before = self.offset_at(local_second.wrapping_sub(64_800))?;
        let after = self.offset_at(local_second.wrapping_add(64_800))?;
        if before == after { return Ok(before); }
        let before_valid = self.offset_at(local_second.wrapping_sub(i64::from(before.0)))? == before;
        let after_valid = self.offset_at(local_second.wrapping_sub(i64::from(after.0)))? == after;
        Ok(if after_valid && (!before_valid || preferred == Some(after)) { after } else { before })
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
        let offset = self.offset_for_local(local_second, None)?;
        let ZoneKind::Region(Region { rules, .. }) = self.kind else { return Ok((offset, None)); };
        let resolved = local_second.checked_sub(i64::from(offset.0)).ok_or_else(overflow)?;
        if self.offset_at(resolved)? == offset { return Ok((offset, None)); }
        let year = CivilDate::from_epoch_day(local_second.div_euclid(86_400))?.year();
        Ok((offset, rules.gap_transition(local_second, year)?))
    }

    /// One instant for every reading that a transition skipped: the transition itself. Any other instant stands for itself.
    /// A skipped reading resolves to an instant less than the gap's length after its transition, which is at most a day.
    pub fn gap_representative(self, second: i64) -> i64 {
        let ZoneKind::Region(Region { rules, .. }) = self.kind else { return second; };
        let offsets = self.offset_at(second.saturating_sub(86_400)).and_then(|before| Ok((before, self.offset_at(second)?)));
        let Ok((before, after)) = offsets else { return second; };
        if after <= before { return second; }
        let skipped = second.saturating_add(i64::from(before.0));
        CivilDate::from_epoch_day(skipped.div_euclid(86_400))
            .and_then(|date| rules.gap_transition(skipped, date.year()))
            .ok().flatten().unwrap_or(second)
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

/// Iterates the zone database's region identifiers, including its retained aliases, in lexical order.
/// - Errors: `rtdb/tzdb-unavailable` when the zone database cannot be loaded.
pub fn timezone_names() -> Result<impl ExactSizeIterator<Item = &'static str>> { Ok(database()?.zones.iter().map(|zone| zone.name.as_str())) }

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

/// The offset after the last of `transitions` at or before `second`, if there is one.
fn offset_after(transitions: &[(i64, i32)], second: i64) -> Option<i32> {
    let last = transitions.partition_point(|(transition, _)| *transition <= second).checked_sub(1)?;
    transitions.get(last).map(|(_, offset)| *offset)
}

impl Rules {
    fn standard_at(&self, second: i64) -> i32 {
        offset_after(&self.standards, second).unwrap_or(self.standard_initial)
    }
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
        Ok(offset_after(&self.transitions, second).unwrap_or(self.initial))
    }
    fn gap_transition(&self, local: i64, year: i32) -> Result<Option<i64>> {
        let mut before = self.initial;
        for &(second, after) in &self.transitions {
            if after > before && (second + i64::from(before)..second + i64::from(after)).contains(&local) { return Ok(Some(second)); }
            before = after;
        }
        for rule in &self.recurring {
            let second = rule.epoch_second(year)?;
            if rule.after > rule.before && (second + i64::from(rule.before)..second + i64::from(rule.after)).contains(&local) { return Ok(Some(second)); }
        }
        Ok(None)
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
}
