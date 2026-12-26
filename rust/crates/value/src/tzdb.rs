//! OpenJDK's `tzdb.dat` format, decoded by the build script to validate the bundled file and by the zone database at runtime.
//! The build script includes it by path, with `byte_reader` and `field`, so it uses nothing else of the crate.

#[path = "tzdb_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod tzdb_step;
use tzdb_step as step;

#[path = "tzdb_w29_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod tzdb_w29_step;
use tzdb_w29_step as form;

use std::collections::BTreeMap;

use crate::byte_reader::{Misread, Reader};

pub const MAX_BYTES: usize = 1_048_576;

/// The last version of a `tzdb.dat`: its regions in lexical order and the rules they share.
#[derive(Debug)]
pub struct Database {
    pub version: String,
    pub zones: Vec<Zone>,
    pub rules: Vec<Rules>,
}

/// A region identifier and the index of its rules.
#[derive(Debug)]
pub struct Zone { pub name: String, pub rules: usize }

#[derive(Debug)]
pub struct Rules { pub initial: i32, pub fixed: bool, pub transitions: Vec<(i64, i32)>, pub recurring: Vec<Rule> }

#[derive(Debug)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Rule { pub month: u8, pub day: i8, pub weekday: u8, pub second: u32, pub end_of_day: bool, pub definition: u8, pub standard: i32, pub before: i32, pub after: i32 }

fn refused(why: Misread) -> String {
    match why {
        Misread::Truncated => "Truncated TZDB data",
        Misread::Limit => "TZDB count exceeds format bound",
        Misread::Trailing => "Trailing TZDB data",
    }.into()
}

fn byte(reader: &mut Reader<'_>) -> Result<u8, String> { reader.u8().map_err(refused) }

fn short(reader: &mut Reader<'_>) -> Result<usize, String> { reader.u16_be().map(usize::from).map_err(refused) }

fn int(reader: &mut Reader<'_>) -> Result<i32, String> { reader.u32_be().map(|bits| bits as i32).map_err(refused) }

fn long(reader: &mut Reader<'_>) -> Result<i64, String> { reader.u64_be().map(|bits| bits as i64).map_err(refused) }

fn counted(reader: &mut Reader<'_>, maximum: usize) -> Result<usize, String> {
    let count = short(reader)?;
    if step::exceeds(count, maximum) { return Err(refused(Misread::Limit)); }
    Ok(count)
}

fn text(reader: &mut Reader<'_>) -> Result<String, String> {
    let bytes = reader.prefixed16_be(255).map_err(refused)?;
    let graphic = bytes.iter().all(|byte| step::graphic(*byte));
    if !form::is_identifier(bytes.len(), graphic) { return Err("TZDB identifiers must be nonempty printable ASCII".into()); }
    Ok(std::str::from_utf8(bytes).map_err(|error| error.to_string())?.into())
}

fn epoch_second(reader: &mut Reader<'_>) -> Result<i64, String> {
    let first = byte(reader)?;
    if form::epoch_follows(first) { return long(reader); }
    Ok(step::compact_epoch(first, byte(reader)?, byte(reader)?))
}

fn offset(reader: &mut Reader<'_>) -> Result<i32, String> {
    checked_offset(match form::short_offset(byte(reader)?) {
        Some(quarters) => step::quarter_hours(quarters),
        None => int(reader)?,
    })
}

/// The offset before the first transition, then each transition with the offset after it.
fn transitions(reader: &mut Reader<'_>) -> Result<(i32, Vec<(i64, i32)>), String> {
    let count = usize::try_from(int(reader)?).map_err(|_| "Negative transition count")?;
    if step::exceeds(count, 1024) { return Err("Too many TZDB transitions".into()); }
    let times = (0..count).map(|_| epoch_second(reader)).collect::<Result<Vec<_>, _>>()?;
    if !times.is_sorted_by(|earlier, later| step::ordered(*earlier, *later)) { return Err("Unordered TZDB transitions".into()); }
    let initial = offset(reader)?;
    let transitions = times.into_iter().map(|second| Ok((second, offset(reader)?))).collect::<Result<Vec<_>, String>>()?;
    Ok((initial, transitions))
}

fn rule(reader: &mut Reader<'_>) -> Result<Rule, String> {
    let form::RuleFields { month, day, weekday, time, definition, standard, before, after } = form::rule_fields(int(reader)? as u32);
    if !step::calendar_rule(month, day) || !step::clock_rule(time, definition) {
        return Err("Invalid TZDB recurring rule".into());
    }
    let second = transition_clock(reader, time)?;
    let standard = checked_offset(if form::standard_is_word(standard) { int(reader)? } else { step::standard_offset(standard) })?;
    let before = wall_offset(reader, standard, before)?;
    let after = wall_offset(reader, standard, after)?;
    if !form::changes_offset(before, after) { return Err("TZDB transition must change offset".into()); }
    Ok(Rule { month, day, weekday, second, end_of_day: form::ends_day(time), definition, standard, before, after })
}

fn transition_clock(reader: &mut Reader<'_>, time: u8) -> Result<u32, String> {
    let second = if form::clock_is_word(time) {
        u32::try_from(int(reader)?).map_err(|_| "Negative transition clock")?
    } else {
        step::hour_second(time)
    };
    if !step::in_day(second) { return Err("TZDB transition clock exceeds a day".into()); }
    Ok(second)
}

fn wall_offset(reader: &mut Reader<'_>, standard: i32, code: u8) -> Result<i32, String> {
    checked_offset(if form::wall_is_word(code) { int(reader)? } else { step::wall_offset(standard, code) })
}

fn decode_rules(reader: &mut Reader<'_>) -> Result<Rules, String> {
    if !form::opens_record(byte(reader)?) { return Err("TZDB rule is not a ZoneRules record".into()); }
    let (standard_initial, standards) = transitions(reader)?;
    let (initial, transitions) = transitions(reader)?;
    let mut before = initial;
    for &(second, after) in &transitions {
        checked_local_transition(second, before)?;
        checked_local_transition(second, after)?;
        before = after;
    }
    let count = byte(reader)?;
    if !form::recurring_fit(count) { return Err("Too many recurring TZDB rules".into()); }
    let recurring: Vec<_> = (0..count).map(|_| rule(reader)).collect::<Result<_, _>>()?;
    if reader.finish().is_err() { return Err("Trailing ZoneRules bytes".into()); }
    let fixed = step::fixed(standards.len(), transitions.len(), recurring.len(), standard_initial, initial);
    Ok(Rules { initial, fixed, transitions, recurring })
}

fn checked_offset(offset: i32) -> Result<i32, String> {
    if !step::offset_allowed(offset) { return Err("TZDB offset exceeds eighteen hours".into()); }
    Ok(offset)
}

fn checked_local_transition(second: i64, offset: i32) -> Result<(), String> {
    if step::local_allowed(second, offset) { Ok(()) }
    else { Err("TZDB wall transition exceeds the LocalDateTime calendar range".into()) }
}

/// Decodes OpenJDK's TZDB format version 1 from at most one MiB.
/// Returns the last version's complete region mapping and validated transition records.
/// Each version's alias table is validated before accepting the input.
/// Malformed lengths, identifiers, offsets and transition encodings return a diagnostic string.
/// Both local endpoints of each wall transition must fit Java LocalDateTime's calendar range.
pub fn decode(bytes: &[u8]) -> Result<Database, String> {
    if step::exceeds(bytes.len(), MAX_BYTES) { return Err("TZDB input exceeds one MiB".into()); }
    let reader = &mut Reader::new(bytes);
    if !form::opens_record(byte(reader)?) || text(reader)? != "TZDB" { return Err("Unsupported TZDB file format".into()); }
    let versions = counted(reader, 16)?;
    if !form::holds_one(versions) { return Err("TZDB file has no versions".into()); }
    let mut version = String::new();
    for _ in 0..versions { version = text(reader)?; }
    let count = counted(reader, 4096)?;
    let regions = (0..count).map(|_| text(reader)).collect::<Result<Vec<_>, _>>()?;
    let count = counted(reader, 4096)?;
    let mut rules = Vec::with_capacity(count);
    for _ in 0..count {
        let record = reader.prefixed16_be(usize::MAX).map_err(refused)?;
        rules.push(decode_rules(&mut Reader::new(record))?);
    }
    let zones = read_zones(reader, versions, &regions, rules.len())?;
    read_aliases(reader, versions, regions.len())?;
    reader.finish().map_err(refused)?;
    Ok(Database { version, zones, rules })
}

fn read_zones(reader: &mut Reader<'_>, versions: usize, regions: &[String], rules: usize) -> Result<Vec<Zone>, String> {
    let mut zones = BTreeMap::new();
    for _ in 0..versions {
        zones.clear();
        let count = counted(reader, 4096)?;
        for _ in 0..count {
            let region = regions.get(short(reader)?).ok_or("Unknown TZDB region index")?.clone();
            let rule = short(reader)?;
            if !step::mapping_valid(rule, rules) || zones.insert(region, rule).is_some() { return Err("Invalid or duplicate TZDB region mapping".into()); }
        }
    }
    if !form::holds_one(zones.len()) { return Err("TZDB version contains no zones".into()); }
    Ok(zones.into_iter().map(|(name, rules)| Zone { name, rules }).collect())
}

fn read_aliases(reader: &mut Reader<'_>, versions: usize, regions: usize) -> Result<(), String> {
    for _ in 0..versions {
        let aliases = counted(reader, regions)?;
        for _ in 0..aliases {
            let alias = short(reader)?;
            let target = short(reader)?;
            if !step::alias_valid(alias, target, regions) {
                return Err("Unknown TZDB alias region index".into());
            }
        }
    }
    Ok(())
}
