//! OpenJDK's `tzdb.dat` format, decoded by the build script to validate the bundled file and by the zone database at runtime.
//! Self-contained so that the build script can include it by path.

use std::collections::BTreeMap;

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
pub struct Rules { pub initial: i32, pub fixed: bool, pub standard_initial: i32, pub standards: Vec<(i64,i32)>, pub transitions: Vec<(i64, i32)>, pub recurring: Vec<Rule> }

#[derive(Debug)]
pub struct Rule { pub month: u8, pub day: i8, pub weekday: u8, pub second: u32, pub end_of_day: bool, pub definition: u8, pub standard: i32, pub before: i32, pub after: i32 }

struct Reader<'a> { bytes: &'a [u8], position: usize }

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Self { Self { bytes, position: 0 } }
    fn take(&mut self, count: usize) -> Result<&'a [u8], String> {
        let end = self.position.checked_add(count).ok_or("TZDB length overflow")?;
        let bytes = self.bytes.get(self.position..end).ok_or("Truncated TZDB data")?;
        self.position = end;
        Ok(bytes)
    }
    fn array<const N: usize>(&mut self) -> Result<[u8; N], String> {
        self.take(N)?.try_into().map_err(|_| String::from("Truncated TZDB data"))
    }
    fn byte(&mut self) -> Result<u8, String> { Ok(u8::from_be_bytes(self.array()?)) }
    fn short(&mut self) -> Result<usize, String> { Ok(usize::from(u16::from_be_bytes(self.array()?))) }
    fn int(&mut self) -> Result<i32, String> { Ok(i32::from_be_bytes(self.array()?)) }
    fn long(&mut self) -> Result<i64, String> { Ok(i64::from_be_bytes(self.array()?)) }
    fn count(&mut self, maximum: usize) -> Result<usize, String> {
        let count = self.short()?;
        if count > maximum { return Err("TZDB count exceeds format bound".into()); }
        Ok(count)
    }
    fn text(&mut self) -> Result<String, String> {
        let size = self.count(255)?;
        let bytes = self.take(size)?;
        if bytes.is_empty() || !bytes.iter().all(|byte| byte.is_ascii_graphic()) { return Err("TZDB identifiers must be nonempty printable ASCII".into()); }
        Ok(std::str::from_utf8(bytes).map_err(|error| error.to_string())?.into())
    }
    fn epoch_second(&mut self) -> Result<i64, String> {
        let first = self.byte()?;
        if first == 255 { return self.long(); }
        let compressed = (i64::from(first) << 16) | (i64::from(self.byte()?) << 8) | i64::from(self.byte()?);
        Ok(compressed * 900 - 4_575_744_000)
    }
    fn offset(&mut self) -> Result<i32, String> {
        let byte = self.byte()? as i8;
        let offset = if byte == 127 { self.int()? } else { i32::from(byte) * 900 };
        checked_offset(offset)
    }
    /// The offset before the first transition, then each transition with the offset after it.
    fn transitions(&mut self) -> Result<(i32, Vec<(i64, i32)>), String> {
        let count = usize::try_from(self.int()?).map_err(|_| "Negative transition count")?;
        if count > 1024 { return Err("Too many TZDB transitions".into()); }
        let times = (0..count).map(|_| self.epoch_second()).collect::<Result<Vec<_>, _>>()?;
        if !times.is_sorted_by(|earlier, later| earlier < later) { return Err("Unordered TZDB transitions".into()); }
        let initial = self.offset()?;
        let transitions = times.into_iter().map(|second| Ok((second, self.offset()?))).collect::<Result<Vec<_>, String>>()?;
        Ok((initial, transitions))
    }
    fn rule(&mut self) -> Result<Rule, String> {
        let bits = self.int()? as u32;
        let month = (bits >> 28) as u8;
        let day = ((bits >> 22) & 63) as i8 - 32;
        let weekday = ((bits >> 19) & 7) as u8;
        let time = ((bits >> 14) & 31) as u8;
        let definition = ((bits >> 12) & 3) as u8;
        let standard = ((bits >> 4) & 255) as i32;
        let before = ((bits >> 2) & 3) as i32;
        let after = (bits & 3) as i32;
        if !(1..=12).contains(&month) || !(-28..=31).contains(&day) || day == 0 || definition > 2 || (time > 24 && time != 31) { return Err("Invalid TZDB recurring rule".into()); }
        let second = if time == 31 { u32::try_from(self.int()?).map_err(|_| "Negative transition clock")? } else { u32::from(time % 24) * 3600 };
        if second >= 86_400 { return Err("TZDB transition clock exceeds a day".into()); }
        let standard = checked_offset(if standard == 255 { self.int()? } else { (standard - 128) * 900 })?;
        let before = checked_offset(if before == 3 { self.int()? } else { standard + before * 1800 })?;
        let after = checked_offset(if after == 3 { self.int()? } else { standard + after * 1800 })?;
        if before == after { return Err("TZDB transition must change offset".into()); }
        Ok(Rule { month, day, weekday, second, end_of_day: time == 24, definition, standard, before, after })
    }
    fn rules(&mut self) -> Result<Rules, String> {
        if self.byte()? != 1 { return Err("TZDB rule is not a ZoneRules record".into()); }
        let (standard_initial, standards) = self.transitions()?;
        let (initial, transitions) = self.transitions()?;
        let mut before = initial;
        for &(second, after) in &transitions {
            checked_local_transition(second, before)?;
            checked_local_transition(second, after)?;
            before = after;
        }
        let count = self.byte()?;
        if count > 16 { return Err("Too many recurring TZDB rules".into()); }
        let recurring: Vec<_> = (0..count).map(|_| self.rule()).collect::<Result<_, _>>()?;
        if self.position != self.bytes.len() { return Err("Trailing ZoneRules bytes".into()); }
        let fixed = standards.is_empty() && transitions.is_empty() && recurring.is_empty() && standard_initial == initial;
        Ok(Rules { initial, fixed, standard_initial, standards, transitions, recurring })
    }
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
    let mut reader = Reader::new(bytes);
    if reader.byte()? != 1 || reader.text()? != "TZDB" { return Err("Unsupported TZDB file format".into()); }
    let versions = reader.count(16)?;
    if versions == 0 { return Err("TZDB file has no versions".into()); }
    let mut version = String::new();
    for _ in 0..versions { version = reader.text()?; }
    let count = reader.count(4096)?;
    let regions = (0..count).map(|_| reader.text()).collect::<Result<Vec<_>, _>>()?;
    let count = reader.count(4096)?;
    let mut rules = Vec::with_capacity(count);
    for _ in 0..count {
        let size = reader.short()?;
        rules.push(Reader::new(reader.take(size)?).rules()?);
    }
    let mut zones = BTreeMap::new();
    for _ in 0..versions {
        zones.clear();
        let count = reader.count(4096)?;
        for _ in 0..count {
            let region = regions.get(reader.short()?).ok_or("Unknown TZDB region index")?.clone();
            let rule = reader.short()?;
            if rule >= rules.len() || zones.insert(region, rule).is_some() { return Err("Invalid or duplicate TZDB region mapping".into()); }
        }
    }
    if zones.is_empty() { return Err("TZDB version contains no zones".into()); }
    for _ in 0..versions {
        let aliases = reader.count(regions.len())?;
        for _ in 0..aliases {
            let alias = reader.short()?;
            let target = reader.short()?;
            if alias >= regions.len() || target >= regions.len() {
                return Err("Unknown TZDB alias region index".into());
            }
        }
    }
    if reader.position != bytes.len() { return Err("Trailing TZDB data".into()); }
    let zones = zones.into_iter().map(|(name, rules)| Zone { name, rules }).collect();
    Ok(Database { version, zones, rules })
}
