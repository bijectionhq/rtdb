//! OpenJDK's `tzdb.dat` format, decoded by the build script to validate the bundled file and by the zone database at runtime.
//! The build script includes it by path, with `byte_reader` and `field`, so it uses nothing else of the crate.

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
    if count > maximum { return Err(refused(Misread::Limit)); }
    Ok(count)
}

fn text(reader: &mut Reader<'_>) -> Result<String, String> {
    let bytes = reader.prefixed16_be(255).map_err(refused)?;
    if bytes.is_empty() || !bytes.iter().all(|byte| byte.is_ascii_graphic()) { return Err("TZDB identifiers must be nonempty printable ASCII".into()); }
    Ok(std::str::from_utf8(bytes).map_err(|error| error.to_string())?.into())
}

fn epoch_second(reader: &mut Reader<'_>) -> Result<i64, String> {
    let first = byte(reader)?;
    if first == 255 { return long(reader); }
    let compressed = (i64::from(first) << 16) | (i64::from(byte(reader)?) << 8) | i64::from(byte(reader)?);
    Ok(compressed * 900 - 4_575_744_000)
}

fn offset(reader: &mut Reader<'_>) -> Result<i32, String> {
    let byte = byte(reader)? as i8;
    let offset = if byte == 127 { int(reader)? } else { i32::from(byte) * 900 };
    checked_offset(offset)
}

/// The offset before the first transition, then each transition with the offset after it.
fn transitions(reader: &mut Reader<'_>) -> Result<(i32, Vec<(i64, i32)>), String> {
    let count = usize::try_from(int(reader)?).map_err(|_| "Negative transition count")?;
    if count > 1024 { return Err("Too many TZDB transitions".into()); }
    let times = (0..count).map(|_| epoch_second(reader)).collect::<Result<Vec<_>, _>>()?;
    if !times.is_sorted_by(|earlier, later| earlier < later) { return Err("Unordered TZDB transitions".into()); }
    let initial = offset(reader)?;
    let transitions = times.into_iter().map(|second| Ok((second, offset(reader)?))).collect::<Result<Vec<_>, String>>()?;
    Ok((initial, transitions))
}

fn rule(reader: &mut Reader<'_>) -> Result<Rule, String> {
    let bits = int(reader)? as u32;
    let month = (bits >> 28) as u8;
    let day = ((bits >> 22) & 63) as i8 - 32;
    let weekday = ((bits >> 19) & 7) as u8;
    let time = ((bits >> 14) & 31) as u8;
    let definition = ((bits >> 12) & 3) as u8;
    let standard = ((bits >> 4) & 255) as i32;
    let before = ((bits >> 2) & 3) as i32;
    let after = (bits & 3) as i32;
    if !(1..=12).contains(&month) || !(-28..=31).contains(&day) || day == 0 || definition > 2 || (time > 24 && time != 31) { return Err("Invalid TZDB recurring rule".into()); }
    let second = if time == 31 { u32::try_from(int(reader)?).map_err(|_| "Negative transition clock")? } else { u32::from(time % 24) * 3600 };
    if second >= 86_400 { return Err("TZDB transition clock exceeds a day".into()); }
    let standard = checked_offset(if standard == 255 { int(reader)? } else { (standard - 128) * 900 })?;
    let before = checked_offset(if before == 3 { int(reader)? } else { standard + before * 1800 })?;
    let after = checked_offset(if after == 3 { int(reader)? } else { standard + after * 1800 })?;
    if before == after { return Err("TZDB transition must change offset".into()); }
    Ok(Rule { month, day, weekday, second, end_of_day: time == 24, definition, standard, before, after })
}

fn decode_rules(reader: &mut Reader<'_>) -> Result<Rules, String> {
    if byte(reader)? != 1 { return Err("TZDB rule is not a ZoneRules record".into()); }
    let (standard_initial, standards) = transitions(reader)?;
    let (initial, transitions) = transitions(reader)?;
    let mut before = initial;
    for &(second, after) in &transitions {
        checked_local_transition(second, before)?;
        checked_local_transition(second, after)?;
        before = after;
    }
    let count = byte(reader)?;
    if count > 16 { return Err("Too many recurring TZDB rules".into()); }
    let recurring: Vec<_> = (0..count).map(|_| rule(reader)).collect::<Result<_, _>>()?;
    if reader.finish().is_err() { return Err("Trailing ZoneRules bytes".into()); }
    let fixed = standards.is_empty() && transitions.is_empty() && recurring.is_empty() && standard_initial == initial;
    Ok(Rules { initial, fixed, transitions, recurring })
}

fn checked_offset(offset: i32) -> Result<i32, String> {
    if !(-64_800..=64_800).contains(&offset) { return Err("TZDB offset exceeds eighteen hours".into()); }
    Ok(offset)
}

fn checked_local_transition(second: i64, offset: i32) -> Result<(), String> {
    const MIN_LOCAL_SECOND: i64 = -365_243_219_162 * 86_400;
    const MAX_LOCAL_SECOND: i64 = 365_241_780_471 * 86_400 + 86_399;
    match second.checked_add(i64::from(offset)) {
        Some(local) if (MIN_LOCAL_SECOND..=MAX_LOCAL_SECOND).contains(&local) => Ok(()),
        _ => Err("TZDB wall transition exceeds the LocalDateTime calendar range".into()),
    }
}

/// Decodes OpenJDK's TZDB format version 1 from at most one MiB.
/// Returns the last version's complete region mapping and validated transition records.
/// Each version's alias table is validated before accepting the input.
/// Malformed lengths, identifiers, offsets and transition encodings return a diagnostic string.
/// Both local endpoints of each wall transition must fit Java LocalDateTime's calendar range.
pub fn decode(bytes: &[u8]) -> Result<Database, String> {
    if bytes.len() > MAX_BYTES { return Err("TZDB input exceeds one MiB".into()); }
    let reader = &mut Reader::new(bytes);
    if byte(reader)? != 1 || text(reader)? != "TZDB" { return Err("Unsupported TZDB file format".into()); }
    let versions = counted(reader, 16)?;
    if versions == 0 { return Err("TZDB file has no versions".into()); }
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
    let mut zones = BTreeMap::new();
    for _ in 0..versions {
        zones.clear();
        let count = counted(reader, 4096)?;
        for _ in 0..count {
            let region = regions.get(short(reader)?).ok_or("Unknown TZDB region index")?.clone();
            let rule = short(reader)?;
            if rule >= rules.len() || zones.insert(region, rule).is_some() { return Err("Invalid or duplicate TZDB region mapping".into()); }
        }
    }
    if zones.is_empty() { return Err("TZDB version contains no zones".into()); }
    for _ in 0..versions {
        let aliases = counted(reader, regions.len())?;
        for _ in 0..aliases {
            let alias = short(reader)?;
            let target = short(reader)?;
            if alias >= regions.len() || target >= regions.len() {
                return Err("Unknown TZDB alias region index".into());
            }
        }
    }
    reader.finish().map_err(refused)?;
    let zones = zones.into_iter().map(|(name, rules)| Zone { name, rules }).collect();
    Ok(Database { version, zones, rules })
}
