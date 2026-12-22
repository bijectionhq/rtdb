//! Storage keys for table files, compacted tries, and their derived artefacts.

use std::{fmt, str::FromStr};

use rtdb_value::{
    calendar::CivilDate,
    coord::Version,
    error::{Anomaly, Result},
    ordered_hex::{invalid_storage_key, lex_hex, parse_lex_hex},
    timestamp::Timestamp,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::derived::{BuildId, DerivedOrigin, FormatGeneration, KindId, OwnerView, ReadPattern};

fn nonnegative(value: i64, name: &str) -> Result<u64> {
    u64::try_from(value).map_err(|_| Anomaly::from_code(crate::errors::NEGATIVE_POSITION, format!("{name} must be non-negative")))
}

fn signed_position(value: &str) -> Result<i64> {
    i64::try_from(parse_lex_hex(value)?).map_err(|_| invalid_storage_key(value))
}

/// The physical file format of a persisted table data file.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
pub enum DataFormat {
    /// Arrow IPC file (`tables/<slug>/data/<trie>.arrow`).
    #[default]
    ArrowIpc,
    /// Apache Parquet file (`tables/<slug>/data/<trie>.parquet`).
    Parquet,
}

impl DataFormat {
    /// File extension without the leading dot (`"arrow"` or `"parquet"`).
    pub const fn extension(self) -> &'static str {
        match self {
            Self::ArrowIpc => "arrow",
            Self::Parquet => "parquet",
        }
    }

    /// Infers the format from a storage key's file extension, or `None` if unrecognized.
    pub fn from_key(key: &str) -> Option<Self> {
        if key.ends_with(".parquet") {
            Some(Self::Parquet)
        } else if key.ends_with(".arrow") {
            Some(Self::ArrowIpc)
        } else {
            None
        }
    }

    /// Sniffs the format from the leading file magic (`ARROW1` or `PAR1`), or `None` if unrecognized.
    pub fn from_magic(prefix: &[u8]) -> Option<Self> {
        if prefix.starts_with(b"PAR1") {
            Some(Self::Parquet)
        } else if prefix.starts_with(b"ARROW1") {
            Some(Self::ArrowIpc)
        } else {
            None
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize)]
pub struct TableSlug(String);

/// A loose data or metadata file of a compacted primary trie.
pub fn is_compacted_primary_file(key: &str) -> bool {
    let Some((_, name)) = key.strip_prefix("tables/").and_then(|tail| tail.split_once('/')) else { return false; };
    let trie = if let Some(file) = name.strip_prefix("data/") {
        file.strip_suffix(".arrow").or_else(|| file.strip_suffix(".parquet"))
    } else if let Some(file) = name.strip_prefix("meta/") {
        file.strip_suffix(".arrow")
    } else {
        None
    };
    trie.and_then(|trie| trie.parse::<TrieKey>().ok())
        .is_some_and(|trie| trie.level() > 0)
}

/// A primary file or recorded artefact owned by one compacted trie.
pub fn is_compacted_catalog_file(key: &str) -> bool {
    if is_compacted_primary_file(key) { return true; }
    let Some((slug, _)) = key.strip_prefix("tables/").and_then(|tail| tail.split_once('/')) else { return false; };
    TableSlug::recorded(slug).ok().and_then(|slug| slug.parse_artefact_key(key))
        .is_some_and(|(owner, _, _, _)| matches!(owner, ArtefactOwner::Trie(trie) if trie.level() > 0))
}

/// What a derived file's records and object key name its definition by: the ordinal its definition row was allocated,
/// and the layout its kind wrote the file in. Neither is chosen by a user, so neither names an index.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ArtefactId {
    pub ordinal: u32,
    pub encoding: String,
}

/// The ordinal of a derived file the system defines rather than a definition row; no allocated ordinal is below
/// `catalog::FIRST_TABLE_OID`.
pub const BUILT_IN_ARTEFACT_ORDINAL: u32 = 0;

impl ArtefactId {
    pub fn new(ordinal: u32, encoding: impl Into<String>) -> Self { Self { ordinal, encoding: encoding.into() } }

    pub fn built_in(encoding: impl Into<String>) -> Self { Self::new(BUILT_IN_ARTEFACT_ORDINAL, encoding) }

    /// The same definition's file in a sibling layout of its kind.
    pub fn suffixed(&self, suffix: &str) -> Self { Self::new(self.ordinal, format!("{}{suffix}", self.encoding)) }
}

impl fmt::Display for ArtefactId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { write!(f, "{}~{}", self.ordinal, self.encoding) }
}

impl FromStr for ArtefactId {
    type Err = Anomaly;

    fn from_str(id: &str) -> Result<Self> {
        let (ordinal, encoding) = id.split_once('~').ok_or_else(|| invalid_storage_key(id))?;
        let parsed = Self::new(ordinal.parse().map_err(|_| invalid_storage_key(id))?, encoding);
        if parsed.to_string() != id { return Err(invalid_storage_key(id)); }
        Ok(parsed)
    }
}

impl TableSlug {
    pub fn recorded(slug: impl Into<String>) -> Result<Self> {
        let slug = slug.into();
        if slug.is_empty() || matches!(slug.as_str(), "." | "..") || slug.contains(['/', '\\', '\0']) {
            return Err(invalid_storage_key(&slug));
        }
        Ok(Self(slug))
    }

    pub fn for_oid(oid: u32) -> Self { Self(oid.to_string()) }

    pub fn as_str(&self) -> &str { &self.0 }

    pub fn table_prefix(&self) -> String { format!("tables/{}", self.0) }

    pub fn data_key(&self, trie: &TrieKey) -> String { self.data_key_with_format(trie, DataFormat::ArrowIpc) }

    pub fn data_key_with_format(&self, trie: &TrieKey, format: DataFormat) -> String {
        format!("{}/data/{trie}.{}", self.table_prefix(), format.extension())
    }

    pub fn parquet_data_key(&self, trie: &TrieKey) -> String {
        self.data_key_with_format(trie, DataFormat::Parquet)
    }

    pub fn metadata_key(&self, trie: &TrieKey) -> String { format!("{}/meta/{trie}.arrow", self.table_prefix()) }

    /// Every artefact derived from one trie lives under this prefix, so collecting the trie can list and delete them all.
    pub fn artefact_prefix(&self, trie: &TrieKey) -> String { self.owner_prefix(&ArtefactOwner::Trie(trie.clone())) }

    /// Every artefact derived from a partition group's data files lives under this prefix, so collecting its last member can list and delete them all.
    pub fn group_artefact_prefix(&self, group: &PartGroup) -> String { self.owner_prefix(&ArtefactOwner::Group(group.clone())) }

    fn owner_prefix(&self, owner: &ArtefactOwner) -> String {
        match owner {
            ArtefactOwner::Pack(_) => format!("{}/{owner}", self.packs_prefix()),
            _ => format!("{}/artefacts/{owner}", self.table_prefix()),
        }
    }

    pub fn packs_prefix(&self) -> String { format!("{}/artefacts/packs", self.table_prefix()) }

    /// Every artefact of the table, under each of its tries' and partition groups' prefixes.
    pub fn artefacts_prefix(&self) -> String { format!("{}/artefacts", self.table_prefix()) }

    /// The owner, kind, artefact id and version an artefact key was made from, or `None` for a key `owner_artefact_key` does not make.
    pub fn parse_artefact_key(&self, key: &str) -> Option<(ArtefactOwner, String, ArtefactId, i64)> {
        let rest = key.strip_prefix(&self.artefacts_prefix())?.strip_prefix('/')?;
        let rest = rest.strip_prefix("packs/").unwrap_or(rest);
        let mut parts = rest.split('/');
        let (owner, kind, file, None) = (parts.next()?, parts.next()?, parts.next()?, parts.next()) else { return None };
        let (id, version) = file.strip_suffix(".bin")?.rsplit_once("-v")?;
        let (owner, id, version) = (owner.parse::<ArtefactOwner>().ok()?, id.parse::<ArtefactId>().ok()?, version.parse::<i64>().ok()?);
        (self.owner_artefact_key(&owner, kind, &id, version).ok()? == key).then(|| (owner, kind.to_string(), id, version))
    }

    pub fn artefact_key(&self, trie: &TrieKey, kind: &str, id: &ArtefactId, definition_version: i64) -> Result<String> {
        self.owner_artefact_key(&ArtefactOwner::Trie(trie.clone()), kind, id, definition_version)
    }

    pub fn owner_artefact_key(&self, owner: &ArtefactOwner, kind: &str, id: &ArtefactId, definition_version: i64) -> Result<String> {
        for component in [kind, id.encoding.as_str()] {
            if component.is_empty() || matches!(component, "." | "..") || component.contains(['/', '\\', '\0']) { return Err(invalid_storage_key(component)); }
        }
        Ok(format!("{}/{kind}/{id}-v{definition_version}.bin", self.owner_prefix(owner)))
    }

}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize)]
pub struct TrieKey {
    level: i64,
    recency: Option<CivilDate>,
    part: Vec<u8>,
    /// The `hi` of the tail the trie's rows were first flushed from.
    through: Version,
    /// The naming epoch the trie was planned in; a compactor reset starts a new one, so no name is ever published twice.
    epoch: u64,
}

impl TrieKey {
    pub fn new(level: i64, recency: Option<CivilDate>, part: Vec<u8>, through: Version) -> Result<Self> {
        nonnegative(level, "trie level")?;
        if part.iter().any(|bucket| *bucket > 3) || recency.is_some_and(|date| date.year() < 0) {
            return Err(Anomaly::from_code(crate::errors::INVALID_TRIE_KEY, "Trie partitions use base-four buckets and recency years must be non-negative"));
        }
        Ok(Self { level, recency, part, through, epoch: 0 })
    }

    /// The key of a compaction output at `level` over `inputs`: its `through` is the highest of theirs, so it is at least
    /// the position of every row it holds, and a reader resuming after a position never skips it while it holds a later row.
    pub fn compacted<'a>(level: i64, recency: Option<CivilDate>, part: Vec<u8>, inputs: impl IntoIterator<Item = &'a TrieKey>) -> Result<Self> {
        let through = inputs.into_iter().map(TrieKey::through).max()
            .ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_TRIE_KEY, "A compaction output has no input"))?;
        if level < 1 {
            return Err(Anomaly::from_code(crate::errors::INVALID_TRIE_KEY, "A compaction output is above level 0"));
        }
        Self::new(level, recency, part, through)
    }

    /// The same position planned in `epoch`.
    pub fn with_epoch(self, epoch: u64) -> Self { Self { epoch, ..self } }
    pub fn epoch(&self) -> u64 { self.epoch }

    pub fn l0(through: Version) -> Result<Self> { Self::l0_in(Vec::new(), through) }
    /// The key of a level-0 file all of whose rows fall in the trie partition `part`: a shard flushing placed rows names
    /// its places' common prefix (SHARD-v1 §11 F7), and every other flush the empty partition, as [`TrieKey::l0`] does.
    pub fn l0_in(part: Vec<u8>, through: Version) -> Result<Self> { Self::new(0, None, part, through) }
    pub fn level(&self) -> i64 { self.level }
    pub fn recency(&self) -> Option<CivilDate> { self.recency }
    /// Whether a version in this file can be current at a valid and a system time both at or after `floor`: a version's
    /// recency is the last instant at which it can, and a historical file holds none past its date. A file without a
    /// date bounds nothing.
    pub fn may_hold_at(&self, floor: Timestamp) -> bool {
        crate::dated_file::may_hold(self.date_micros(), floor.0)
    }
    /// The instant from which no version in this file is current: its date, or the end of time where it has none.
    pub fn current_until(&self) -> Timestamp { self.date_micros().map_or(Timestamp::MAX, Timestamp) }
    fn date_micros(&self) -> Option<i64> { self.recency.and_then(|date| date.epoch_day().checked_mul(86_400_000_000)) }
    pub fn part(&self) -> &[u8] { &self.part }
    pub fn through(&self) -> Version { self.through }

    /// The precedence of this persisted source when event IID and system time are equal.
    pub fn scan_precedence(&self) -> (i64, Version, CivilDate, &[u8]) {
        (self.level, self.through, self.recency.unwrap_or(CivilDate::MAX), &self.part)
    }

    /// The partition group of a tiered trie: a current trie at level 2 and up, or a historical one at level 3 and up (trie-cat.allium: InsertTrie_General).
    /// Level 0, level 1 and the levelled level-2 historical tries belong to none.
    pub fn part_group(&self) -> Option<PartGroup> {
        let tiered = self.level >= 3 || (self.level == 2 && self.recency.is_none());
        let (_, parent) = self.part.split_last().filter(|_| tiered)?;
        Some(PartGroup { parent: Self { part: parent.to_vec(), ..self.clone() } })
    }
}

/// How many sibling tries complete a tiered partition group, one per IID bucket under their parent part.
pub const BRANCH_FACTOR: u8 = 4;

/// The sibling outputs of tiered compaction at one block: the same level, recency and parent part, one per bucket.
/// They become live together; each is superseded on its own.
/// Its key is its members' with `g` for `l` and the members' own bucket dropped, e.g. `g02-rc-b05` for `l02-rc-p0-b05` to `l02-rc-p3-b05`.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize)]
pub struct PartGroup { parent: TrieKey }

impl PartGroup {
    pub fn level(&self) -> i64 { self.parent.level }
    pub fn recency(&self) -> Option<CivilDate> { self.parent.recency }
    pub fn through(&self) -> Version { self.parent.through }
    /// In bucket order.
    pub fn members(&self) -> Vec<TrieKey> {
        (0..BRANCH_FACTOR).map(|bucket| {
            let mut part = self.parent.part.clone();
            part.push(bucket);
            TrieKey { part, ..self.parent.clone() }
        }).collect()
    }
}

impl fmt::Display for PartGroup {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        let parent = self.parent.to_string();
        write!(output, "g{}", &parent[1..])
    }
}

impl FromStr for PartGroup {
    type Err = Anomaly;

    fn from_str(key: &str) -> Result<Self> {
        let parent: TrieKey = format!("l{}", key.strip_prefix('g').ok_or_else(|| invalid_storage_key(key))?).parse()?;
        let mut member = parent.clone();
        member.part.push(0);
        member.part_group().filter(|group| group.parent == parent).ok_or_else(|| invalid_storage_key(key))
    }
}

/// What an artefact is derived from, and so the prefix its objects live under.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize)]
pub enum ArtefactOwner { Trie(TrieKey), Group(PartGroup), Pack(ArtefactPack) }

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize)]
pub struct ArtefactPack(Vec<TrieKey>);

impl ArtefactPack {
    pub const MAX_MEMBERS: usize = 8;

    pub fn new(mut members: Vec<TrieKey>) -> Result<Self> {
        members.sort_by(|a, b| a.part().cmp(b.part()));
        let length = members.iter().map(|key| key.to_string().len() + 1).sum::<usize>();
        if !(2..=Self::MAX_MEMBERS).contains(&members.len()) || length > 512
            || members.iter().any(|key| key.level() == 0 || key.recency() != members[0].recency())
            || members.windows(2).any(|pair| pair[1].part().starts_with(pair[0].part())) {
            return Err(Anomaly::from_code(crate::errors::INVALID_ARTEFACT_PACK, "An artefact pack needs bounded, disjoint primary members with a shared recency"));
        }
        Ok(Self(members))
    }

    pub fn members(&self) -> &[TrieKey] { &self.0 }
    pub fn recency(&self) -> Option<CivilDate> { self.0[0].recency() }
}

impl ArtefactOwner {
    /// The tries whose data files the artefact is derived from.
    pub fn tries(&self) -> Vec<TrieKey> {
        match self { Self::Trie(trie) => vec![trie.clone()], Self::Group(group) => group.members(), Self::Pack(pack) => pack.members().to_vec() }
    }
}

impl fmt::Display for ArtefactOwner {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Trie(trie) => trie.fmt(output), Self::Group(group) => group.fmt(output),
            Self::Pack(pack) => {
                output.write_str("pack")?;
                for key in pack.members() { write!(output, "~{key}")?; }
                Ok(())
            }
        }
    }
}

impl FromStr for ArtefactOwner {
    type Err = Anomaly;

    fn from_str(key: &str) -> Result<Self> {
        if let Some(members) = key.strip_prefix("pack~") {
            if members.len() > 512 || members.split('~').count() > ArtefactPack::MAX_MEMBERS { return Err(invalid_storage_key(key)); }
            let pack = ArtefactPack::new(members.split('~').map(str::parse).collect::<Result<Vec<_>>>()?)?;
            let owner = Self::Pack(pack);
            if owner.to_string() != key { return Err(invalid_storage_key(key)); }
            Ok(owner)
        } else if key.starts_with('g') { key.parse().map(Self::Group) } else { key.parse().map(Self::Trie) }
    }
}

impl fmt::Display for TrieKey {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(output, "l{}-r", lex_hex(self.level as u64))?;
        match self.recency {
            None => output.write_str("c")?,
            Some(date) => write!(output, "{:04}{:02}{:02}", date.year(), date.month(), date.day())?,
        }
        if !self.part.is_empty() {
            output.write_str("-p")?;
            for bucket in &self.part { write!(output, "{bucket}")?; }
        }
        write!(output, "-b{}", lex_hex(self.through.0))?;
        if self.epoch != 0 { write!(output, "-e{}", lex_hex(self.epoch))?; }
        Ok(())
    }
}

impl FromStr for TrieKey {
    type Err = Anomaly;

    fn from_str(key: &str) -> Result<Self> {
        let mut parts: Vec<_> = key.split('-').collect();
        let epoch = match parts.last().and_then(|last| last.strip_prefix('e')) {
            Some(epoch) => {
                let epoch = signed_position(epoch)?;
                if epoch <= 0 { return Err(invalid_storage_key(key)); }
                parts.pop();
                epoch as u64
            }
            None => 0,
        };
        if !(parts.len() == 3 || parts.len() == 4) { return Err(invalid_storage_key(key)); }
        let level = signed_position(parts[0].strip_prefix('l').ok_or_else(|| invalid_storage_key(key))?)?;
        let recency = parts[1].strip_prefix('r').ok_or_else(|| invalid_storage_key(key))?;
        let recency = if recency == "c" {
            None
        } else {
            let recency = recency.strip_prefix('+').unwrap_or(recency);
            if !(5..=13).contains(&recency.len()) || !recency.bytes().all(|c| c.is_ascii_digit()) { return Err(invalid_storage_key(key)); }
            let split = recency.len() - 4;
            let year = recency[..split].parse::<i32>().map_err(|_| invalid_storage_key(key))?;
            let month = recency[split..split + 2].parse::<u32>().map_err(|_| invalid_storage_key(key))?;
            let day = recency[split + 2..].parse::<u32>().map_err(|_| invalid_storage_key(key))?;
            if !(1..=12).contains(&month) || !(1..=31).contains(&day) { return Err(invalid_storage_key(key)); }
            Some(CivilDate::from_ymd(year, month, day.min(CivilDate::month_length(year, month))).map_err(|_| invalid_storage_key(key))?)
        };
        let part = if parts.len() == 4 {
            let digits = parts[2].strip_prefix('p').ok_or_else(|| invalid_storage_key(key))?;
            if digits.is_empty() || !digits.bytes().all(|c| (b'0'..=b'3').contains(&c)) { return Err(invalid_storage_key(key)); }
            digits.bytes().map(|c| c - b'0').collect()
        } else { Vec::new() };
        let through = parse_lex_hex(parts.last().unwrap().strip_prefix('b').ok_or_else(|| invalid_storage_key(key))?)?;
        Ok(Self::new(level, recency, part, Version(through))?.with_epoch(epoch))
    }
}

pub fn oversized_key(payload_id: &str) -> Result<String> {
    if payload_id.is_empty() || payload_id.contains(['/', '\\', '\0']) || matches!(payload_id, "." | "..") {
        return Err(invalid_storage_key(payload_id));
    }
    Ok(format!("oversized/{payload_id}.binpb"))
}

#[cfg(test)]
mod catalog_retirement_tests {
    use super::*;

    #[test]
    fn trie_keys_and_artefact_packs_report_their_invalid_input_codes() {
        let invalid_trie = TrieKey::l0_in(vec![BRANCH_FACTOR], Version(0)).unwrap_err();
        assert_eq!(invalid_trie.code, crate::errors::INVALID_TRIE_KEY);
        assert_eq!(TrieKey::compacted(1, None, vec![], []).unwrap_err().code,
            crate::errors::INVALID_TRIE_KEY);
        assert_eq!(ArtefactPack::new(vec![]).unwrap_err().code,
            crate::errors::INVALID_ARTEFACT_PACK);

        let overflowing_level = format!("l{}-rc-b00", lex_hex(i64::MAX as u64 + 1));
        assert_eq!(overflowing_level.parse::<TrieKey>().unwrap_err().code,
            invalid_storage_key("").code);
    }

    #[test]
    fn artefact_keys_hold_no_index_name() {
        let slug = TableSlug::for_oid(16_384);
        let id = ArtefactId::new(16_390, "standard.a1p2f16");
        let trie: TrieKey = "l00-rc-b00".parse().unwrap();
        let key = slug.artefact_key(&trie, "search", &id, 7).unwrap();
        assert_eq!(key, "tables/16384/artefacts/l00-rc-b00/search/16390~standard.a1p2f16-v7.bin");
        assert_eq!(slug.parse_artefact_key(&key), Some((ArtefactOwner::Trie(trie), "search".into(), id.clone(), 7)));
        assert!("my_index~standard.a1p2f16".parse::<ArtefactId>().is_err(), "an id naming an index is not an artefact id");
    }

    #[test]
    fn compacted_artifact_scope_covers_only_its_recorded_trie() {
        assert!(is_compacted_catalog_file("tables/docs/artefacts/l01-rc-b00/search/16384~f16-v1.bin"));
        assert!(!is_compacted_catalog_file("tables/docs/artefacts/l00-rc-b00/search/16384~f16-v1.bin"));
        assert!(!is_compacted_catalog_file("tables/docs/artefacts/packs/pack~l02-rc-p0-b00~l02-rc-p1-b00/search/16384~f16-v1.bin"));
    }

    #[test]
    fn data_format_keys_and_compacted_primary_classification() {
        let slug = TableSlug::for_oid(16_384);
        let l0: TrieKey = "l00-rc-b00".parse().unwrap();
        let l2: TrieKey = "l02-r20260501-p03-b110".parse().unwrap();
        assert_eq!(slug.data_key(&l2), "tables/16384/data/l02-r20260501-p03-b110.arrow");
        assert_eq!(slug.data_key_with_format(&l2, DataFormat::ArrowIpc), "tables/16384/data/l02-r20260501-p03-b110.arrow");
        assert_eq!(slug.data_key_with_format(&l2, DataFormat::Parquet), "tables/16384/data/l02-r20260501-p03-b110.parquet");
        assert_eq!(slug.parquet_data_key(&l2), "tables/16384/data/l02-r20260501-p03-b110.parquet");
        assert_eq!(DataFormat::from_key(&slug.data_key(&l2)), Some(DataFormat::ArrowIpc));
        assert_eq!(DataFormat::from_key(&slug.parquet_data_key(&l2)), Some(DataFormat::Parquet));
        assert_eq!(DataFormat::from_key("tables/16384/data/l02-rc-b00.bin"), None);
        assert_eq!(DataFormat::from_magic(b"ARROW1\x00\x00"), Some(DataFormat::ArrowIpc));
        assert_eq!(DataFormat::from_magic(b"PAR1rest"), Some(DataFormat::Parquet));
        assert_eq!(DataFormat::from_magic(b"NOPE"), None);

        assert!(is_compacted_primary_file(&slug.data_key(&l2)));
        assert!(is_compacted_primary_file(&slug.parquet_data_key(&l2)));
        assert!(is_compacted_primary_file(&slug.metadata_key(&l2)));
        assert!(!is_compacted_primary_file(&slug.data_key(&l0)));
        assert!(!is_compacted_primary_file(&slug.parquet_data_key(&l0)));
        assert!(!is_compacted_primary_file("tables/16384/meta/l02-r20260501-p03-b110.parquet"));
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum ObjectKind {
    File,
    Manifest,
}

impl ObjectKind {
    fn path(self) -> &'static str {
        match self {
            Self::File => "file",
            Self::Manifest => "manifest",
        }
    }
}

/// A SHA-256 digest of the complete stored ciphertext identifies the expected bytes.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ObjectId {
    pub database: Uuid,
    pub kind: ObjectKind,
    pub epoch: u64,
    pub seq: u64,
    pub digest: [u8; 32],
}

impl fmt::Display for ObjectId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "db/{}/{}/{}/{}/",
            self.database,
            self.kind.path(),
            self.epoch,
            self.seq
        )?;
        for byte in self.digest {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

impl FromStr for ObjectId {
    type Err = Anomaly;

    fn from_str(key: &str) -> Result<Self> {
        fn parse(key: &str) -> Option<ObjectId> {
            let mut parts = key.split('/');
            if parts.next()? != "db" {
                return None;
            }
            let database = parts.next()?.parse().ok()?;
            let kind = match parts.next()? {
                "file" => ObjectKind::File,
                "manifest" => ObjectKind::Manifest,
                _ => return None,
            };
            let epoch = parts.next()?.parse().ok()?;
            let seq = parts.next()?.parse().ok()?;
            let hex = parts.next()?;
            if hex.len() != 64 || !hex.is_ascii() || parts.next().is_some() {
                return None;
            }
            let mut digest = [0; 32];
            for (i, byte) in digest.iter_mut().enumerate() {
                *byte = u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).ok()?;
            }
            Some(ObjectId {
                database,
                kind,
                epoch,
                seq,
                digest,
            })
        }

        parse(key)
            .filter(|id| id.to_string() == key)
            .ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_LOG_ENVELOPE, "Expected a canonical epoch-scoped object key"))
    }
}

macro_rules! named_by_artefact_id {
    ($($record:ty),*) => {$(
        impl $record {
            /// The definition and layout the record names, by ordinal and encoding.
            pub fn artefact_id(&self) -> ArtefactId { ArtefactId::new(self.definition_ordinal(), self.encoding()) }

            pub fn names(&self, id: &ArtefactId) -> bool { self.definition_ordinal() == id.ordinal && self.encoding() == id.encoding }

            /// Whether the record names a definition at all: an empty encoding names none.
            pub fn names_any(&self) -> bool { self.definition_ordinal.is_some() && !self.encoding().is_empty() && self.encoding().len() <= 512 }
        }
    )*};
}

named_by_artefact_id!(crate::trie::proto::ArtefactRecord);

/// The owner of a record on `trie`'s entry: the trie, or its partition group for a group-scoped record.
pub fn artefact_owner(trie: &TrieKey, record: &crate::trie::proto::ArtefactRecord) -> Result<ArtefactOwner> {
    match record.scope() {
        crate::trie::proto::ArtefactScope::Trie => Ok(ArtefactOwner::Trie(trie.clone())),
        crate::trie::proto::ArtefactScope::PartGroup => trie.part_group().map(ArtefactOwner::Group)
            .ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_ARTEFACT_SCOPE, format!("Trie {trie} belongs to no partition group"))),
        crate::trie::proto::ArtefactScope::Pack => {
            if record.pack_members.len() > ArtefactPack::MAX_MEMBERS { return Err(invalid_storage_key("artefact pack members")); }
            let members = record.pack_members.iter().map(|key| key.parse()).collect::<Result<Vec<_>>>()?;
            let pack = ArtefactPack::new(members)?;
            if !pack.members().contains(trie) || !pack.members().iter().map(ToString::to_string).eq(record.pack_members.iter().cloned()) {
                return Err(invalid_storage_key("artefact pack owner"));
            }
            Ok(ArtefactOwner::Pack(pack))
        }
    }
}

/// The host-owned object key for a derived record: `tables/{slug}/artefacts/{owner}/{kind}/{origin}/{build}.{format}`.
///
/// Plug-ins never format or parse this key; every build mints a fresh [`BuildId`], so no two builds share an address.
pub fn derived_object_key(
    slug: &TableSlug,
    owner: &ArtefactOwner,
    kind: &KindId,
    origin: DerivedOrigin,
    build: BuildId,
    format: FormatGeneration,
) -> String {
    format!(
        "{}/artefacts/{owner}/{kind}/{}/{build}.{format}",
        slug.table_prefix(),
        origin.key_segment(),
    )
}

impl crate::trie::proto::ArtefactRecord {
    /// The resolved [`OwnerView`] this record was built over (X8''', X8'''').
    pub fn typed_owner_view(&self) -> OwnerView {
        OwnerView::from_metadata_overlay(self.owner_view.as_deref())
    }

    /// The declared read pattern of this derived object, defaulting to `Whole` when unset.
    pub fn declared_read_pattern(&self) -> ReadPattern {
        match self.read_pattern {
            Some(1) => ReadPattern::Ranged,
            _ => ReadPattern::Whole,
        }
    }

    /// The typed format generation of this derived record, when recorded and non-zero.
    pub fn typed_format_generation(&self) -> Option<FormatGeneration> {
        self.format_generation.and_then(FormatGeneration::new)
    }

    /// The unique build identity minted when this record's object was built, if recorded.
    pub fn typed_build_id(&self) -> Result<Option<BuildId>> {
        self.build_id.as_deref().map(BuildId::from_slice).transpose()
    }
}

/// The object a record on `trie`'s entry names: under the trie's own prefix, or under its partition group's for a group-scoped record.
pub fn recorded_artefact_key(slug: &TableSlug, trie: &TrieKey, record: &crate::trie::proto::ArtefactRecord) -> Result<String> {
    slug.owner_artefact_key(&artefact_owner(trie, record)?, record.kind(), &record.artefact_id(), record.definition_version())
}

#[cfg(test)]
mod artefact_record_tests {
    use super::*;

    #[test]
    fn artefact_records_hold_no_index_name() {
        let id = ArtefactId::new(16_390, "standard.a1p2f16");
        let record = crate::trie::proto::ArtefactRecord {
            kind: Some("search".into()), definition_ordinal: Some(id.ordinal), encoding: Some(id.encoding.clone()),
            definition_version: Some(7), ..Default::default()
        };
        assert_eq!(record.artefact_id(), id);
        let encoded = prost::Message::encode_to_vec(&record);
        assert!(!encoded.windows(b"my_index".len()).any(|window| window == b"my_index"), "a record carries no index name");
    }
}
