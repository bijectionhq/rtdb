use std::{fmt, sync::OnceLock};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
use crate::error::{Anomaly, Result};
use crate::{calendar::{CivilDate, CivilDateTime}, instant_text::Instant};
use crate::tzdb::{self, Database, Rules};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod offsets;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod yearly;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod zone_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod zone_w35_step;
#[cfg(verus_keep_ghost)]
pub use offsets::{Zone, a_later_reading_never_resolves_earlier, changes, in_gap, resolves, steady, unchanged, whole};

use zone_step::{Part, Place, Suffix};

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
        let spelling = Spelling::read(text).ok_or_else(invalid_format)?;
        let form = zone_step::form_of(spelling.length).ok_or_else(invalid_format)?;
        let hours = spelling.number(Some(Place { colon: None, digits: 1 }))?;
        let (minutes, seconds) = (spelling.number(form.minutes)?, spelling.number(form.seconds)?);
        let sign = zone_step::sign_of(spelling.unit(0)).ok_or_else(|| spelling.refused("plus/minus not found when expected"))?;
        if let Some(part) = zone_step::first_excess(hours, minutes, seconds) {
            return Err(match part {
                Part::Hours => beyond("hours", sign * hours, 18),
                Part::Minutes => beyond("minutes", sign * minutes, 59),
                Part::Seconds => beyond("seconds", sign * seconds, 59),
            });
        }
        Self::from_seconds(zone_step::total_seconds(sign, hours, minutes, seconds))
    }
}

fn beyond(name: &str, value: i32, limit: i32) -> Anomaly {
    invalid(format!("Zone offset {name} not in valid range: value {value} is not in the range -{limit} to {limit}"))
}

/// The UTF-16 units of an offset, with an hour of one digit padded to two.
struct Spelling { units: [u16; 9], length: usize }

impl Spelling {
    /// `None` for a text longer than every spelling.
    fn read(text: &str) -> Option<Self> {
        let mut units = [0u16; 9];
        let mut length = 0;
        for unit in text.encode_utf16() {
            *units.get_mut(length)? = unit;
            length += 1;
        }
        if zone_w35_step::lacks_a_digit(length) {
            units[2] = units[1];
            units[1] = u16::from(b'0');
            length = 3;
        }
        Some(Self { units, length })
    }

    /// The unit at `at`, which is zero behind the end.
    fn unit(&self, at: usize) -> u16 { self.units.get(at).copied().unwrap_or_default() }

    /// The number at `place`, zero for a part that the spelling leaves out.
    fn number(&self, place: Option<Place>) -> Result<i32> {
        let Some(place) = place else { return Ok(0) };
        if !zone_step::colon_stands(place.colon.map(|at| self.unit(at))) { return Err(self.refused("colon not found when expected")); }
        zone_step::pair_value(self.unit(place.digits), self.unit(place.digits + 1)).ok_or_else(|| self.refused("non numeric characters found"))
    }

    fn refused(&self, reason: &str) -> Anomaly {
        let shown = char::decode_utf16(self.units.iter().copied().take(self.length))
            .map(|unit| unit.unwrap_or(char::REPLACEMENT_CHARACTER)).collect::<String>();
        invalid(format!("Invalid ID for ZoneOffset, {reason}: {shown}"))
    }
}

impl fmt::Display for FixedOffset {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0 == 0 { return out.write_str("Z"); }
        let clock = zone_step::clock_of(self.0);
        write!(out, "{}{:02}:{:02}", if clock.negative { '-' } else { '+' }, clock.hours, clock.minutes)?;
        if clock.seconds != 0 { write!(out, ":{:02}", clock.seconds)?; }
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
            if let Some(zone) = Self::prefixed(name, text, prefix)? { return Ok(zone); }
        }
        if zone_w35_step::names_offset(name.encode_utf16().nth(1).is_some(), name.starts_with(['+', '-'])) {
            return Ok(Self { kind: ZoneKind::Fixed { offset: FixedOffset::parse(name)?, prefix: Prefix::None } });
        }
        Self::region(name)
    }

    /// The zone of `name` if it is `text` alone or `text` and an offset.
    fn prefixed(name: &str, text: &str, prefix: Prefix) -> Result<Option<Self>> {
        let Some(suffix) = name.strip_prefix(text) else { return Ok(None) };
        let offset = match zone_step::suffix_of(suffix.is_empty(), suffix.starts_with(['+', '-'])) {
            Suffix::Nothing => FixedOffset::UTC,
            Suffix::Offset => FixedOffset::parse(suffix).map_err(|_| invalid(format!("Invalid ID for offset-based ZoneId: {name}")))?,
            Suffix::Other => return Ok(None),
        };
        Ok(Some(Self { kind: ZoneKind::Fixed { offset, prefix } }))
    }

    fn region(name: &str) -> Result<Self> {
        let database = database()?;
        let index = database.zones.binary_search_by(|zone| zone.name.as_str().cmp(name)).map_err(|_| unknown_region(name))?;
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
                if !zone_step::is_instant(epoch_second) { return Err(overflow()); }
                yearly::offset_at(rules.initial, &rules.transitions, &rules.recurring, epoch_second).map(FixedOffset)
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
        Instant::new(zone_step::instant_of(local.epoch_second(), offset.0).ok_or_else(overflow)?, local.nano())
    }

    /// Converts an instant to the zone's local date-time, failing beyond the calendar range.
    pub fn local_datetime(self, instant: Instant) -> Result<CivilDateTime> {
        let offset = self.offset_at(instant.seconds())?;
        CivilDateTime::from_epoch_second(zone_step::clock_at(instant.seconds(), offset.0).ok_or_else(overflow)?, instant.nanos())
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
        Ok(zone_step::day_start(midnight, offset.0, skipped))
    }
}

fn unknown_region(name: &str) -> Anomaly {
    if name.as_bytes().split_first().is_some_and(|(first, rest)| zone_step::is_region_name(*first, rest)) {
        invalid(format!("Unknown time-zone ID: {name}"))
    } else {
        invalid(format!("Invalid ID for region-based ZoneId, invalid format: {name}"))
    }
}

impl fmt::Display for ZoneId {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.kind {
            ZoneKind::Region(Region { name, .. }) => out.write_str(name),
            ZoneKind::Fixed { offset, prefix } => {
                out.write_str(prefix.text())?;
                if zone_step::shows_offset(offset == FixedOffset::UTC, prefix != Prefix::None) { write!(out, "{offset}")?; }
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

    /// The premise of the laws in `yearly` and `offsets`, asked of each zone that ships. A new edition of the data must pass it.
    #[test]
    fn every_zone_changes_at_most_once_within_three_days() {
        let database = database().unwrap();
        for zone in &database.zones {
            let rules = &database.rules[zone.rules];
            assert!(yearly::is_calm(rules.initial, &rules.transitions, &rules.recurring), "{}", zone.name);
        }
    }
}
