use std::fmt;
use std::str::FromStr;

use rtdb_types::kernel::{Incarnation, ObjectName};
use rtdb_types::{Anomaly, CivilDate, Result, StorageEpoch, StorageVersion, kernel::Pos};
use serde::Serialize;
use uuid::{Uuid, Variant};

pub const CURRENT_STORAGE_VERSION: StorageVersion = StorageVersion(6);

/// Retirement intents and installed receipts belong to the residence that writes them.
pub const TRIE_RETIREMENT_DIRECTORY: &str = "~trie-retirements";

pub fn is_trie_retirement_object(key: &str) -> bool {
    key == TRIE_RETIREMENT_DIRECTORY || key.strip_prefix(TRIE_RETIREMENT_DIRECTORY)
        .is_some_and(|suffix| suffix.starts_with('/'))
}

/// Independently derived ordered indexes belong to one source history.
pub const ORDERED_INDEX_ROOT: &str = "ordered-index/v2";

pub fn is_ordered_index_object(name: &str) -> bool {
    name == ORDERED_INDEX_ROOT || name.strip_prefix(ORDERED_INDEX_ROOT)
        .is_some_and(|suffix| suffix.starts_with('/'))
}


pub fn lex_hex(value: u64) -> String {
    let body = format!("{value:x}");
    format!("{:x}{body}", body.len() - 1)
}

pub fn parse_lex_hex(value: &str) -> Result<u64> {
    let bytes = value.as_bytes();
    if bytes.len() < 2 || !bytes.iter().all(u8::is_ascii_hexdigit) {
        return Err(invalid_key(value));
    }
    let expected = (bytes[0] as char).to_digit(16).unwrap_or_default() as usize + 1;
    if bytes.len() != expected + 1 {
        return Err(invalid_key(value));
    }
    let number = u64::from_str_radix(&value[1..], 16).map_err(|_| invalid_key(value))?;
    if lex_hex(number) != value.to_ascii_lowercase() {
        return Err(invalid_key(value));
    }
    Ok(number)
}

fn nonnegative(value: i64, name: &str) -> Result<u64> {
    u64::try_from(value).map_err(|_| Anomaly::incorrect("rtdb.format/negative-position", format!("{name} must be non-negative")))
}

fn signed_position(value: &str) -> Result<i64> {
    i64::try_from(parse_lex_hex(value)?).map_err(|_| invalid_key(value))
}

fn invalid_key(value: &str) -> Anomaly {
    Anomaly::incorrect("rtdb.format/invalid-key", format!("Invalid storage key: {value}"))
}

/// The immutable address of an allocation within one storage root.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct PhysicalObjectName {
    pub incarnation: Uuid,
    pub sequence: u64,
}

impl PhysicalObjectName {
    /// Maps the allocation to its identity in the shared history.
    pub fn history_name(self) -> ObjectName {
        let mut bytes = [0; 32];
        bytes[16..].copy_from_slice(self.incarnation.as_bytes());
        ObjectName {
            incarnation: Incarnation(bytes),
            seq: self.sequence,
        }
    }

    /// Resolves an allocation made by a UUID v4 producer in the default storage namespace.
    pub fn from_history_name(name: ObjectName) -> Option<Self> {
        let (prefix, uuid) = name.incarnation.0.split_at(16);
        let incarnation = Uuid::from_bytes(uuid.try_into().expect("allocation UUID width"));
        (prefix == [0; 16]
            && incarnation.get_variant() == Variant::RFC4122
            && incarnation.get_version_num() == 4)
            .then_some(Self {
                incarnation,
                sequence: name.seq,
            })
    }
}

/// The store key of a published object: flush and compaction outputs, and the files derived from them, are named under
/// a producer's allocation, not under their table's slug.
pub fn published_object_key(name: ObjectName) -> Result<String> {
    PhysicalObjectName::from_history_name(name).map(|name| name.to_string()).ok_or_else(|| Anomaly::incorrect(
        "rtdb.format/unresolvable-object-name", "A published object name is not a default-producer allocation"))
}

impl fmt::Display for PhysicalObjectName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "~objects/{}/{}",
            self.incarnation.simple(),
            lex_hex(self.sequence),
        )
    }
}

impl FromStr for PhysicalObjectName {
    type Err = Anomaly;

    fn from_str(key: &str) -> Result<Self> {
        let (incarnation, sequence) = key
            .strip_prefix("~objects/")
            .and_then(|tail| tail.split_once('/'))
            .ok_or_else(|| invalid_key(key))?;
        let name = Self {
            incarnation: Uuid::parse_str(incarnation).map_err(|_| invalid_key(key))?,
            sequence: parse_lex_hex(sequence).map_err(|_| invalid_key(key))?,
        };
        if name.to_string() != key {
            return Err(invalid_key(key));
        }
        Ok(name)
    }
}

pub fn storage_root(version: StorageVersion, epoch: StorageEpoch, partition: u32, partitions: u32) -> Result<String> {
    Ok(StorageRoot::partitioned(version, epoch, partition, partitions)?.key())
}

/// Where one partition's objects live in a store: the storage version and epoch, and the partition when there are several.
/// Every object key a database writes is relative to its root, and a provider's configured prefix goes above it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StorageRoot { version: u64, epoch: u64, partition: u32, partitions: u32 }

impl StorageRoot {
    pub fn new(version: StorageVersion, epoch: StorageEpoch) -> Result<Self> { Self::partitioned(version, epoch, 0, 1) }

    pub fn partitioned(version: StorageVersion, epoch: StorageEpoch, partition: u32, partitions: u32) -> Result<Self> {
        if partitions == 0 {
            return Err(Anomaly::incorrect("xtdb/invalid-total-partitions", "totalPartitions must be >= 1, got 0")
                .with_context("total-partitions", partitions.into()));
        }
        if partition >= partitions {
            return Err(Anomaly::incorrect(
                "xtdb/invalid-partition",
                format!("partition must be in 0..<{partitions}, got {partition}"),
            )
            .with_context("partition", partition.into())
            .with_context("total-partitions", partitions.into()));
        }
        Ok(Self { version: nonnegative(i64::from(version.0), "storage version")?, epoch: nonnegative(i64::from(epoch.0), "storage epoch")?, partition, partitions })
    }

    /// The root as a key prefix: `v06`, `v06_e110`, `parts/2/v06`.
    pub fn key(&self) -> String {
        let mut root = format!("v{}", lex_hex(self.version));
        if self.epoch > 0 { root.push_str(&format!("_e{}", lex_hex(self.epoch))); }
        if self.partitions == 1 { root } else { format!("parts/{}/{root}", self.partition) }
    }

    /// `root` (a root's key) under a provider's configured prefix, if it has a non-empty one.
    pub fn under_prefix(prefix: Option<&str>, root: &str) -> String {
        match prefix { Some(prefix) if !prefix.is_empty() => format!("{prefix}/{root}"), _ => root.to_owned() }
    }
}

pub fn require_readable_version(version: StorageVersion) -> Result<()> {
    if version == CURRENT_STORAGE_VERSION {
        Ok(())
    } else {
        Err(Anomaly::unsupported("rtdb.format/storage-version", format!("Unsupported storage version {}", version.0)))
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize)]
pub struct TableSlug(String);

pub fn skipped_tx_key(position: rtdb_types::SourcePosition) -> String {
    let digits = position.0.to_string();
    format!("skipped-txs/{}{digits}", digits.len() - 1)
}

pub fn skipped_tx_position(path: &str) -> Option<rtdb_types::SourcePosition> {
    let name = path.strip_prefix("skipped-txs/")?;
    (1..=2).find_map(|width| {
        let (_, digits) = name.split_at_checked(width)?;
        let position = digits.parse::<i64>().ok().filter(|position| *position >= 0)?;
        let source = rtdb_types::SourcePosition(position);
        (skipped_tx_key(source) == path).then_some(source)
    })
}

/// A loose data or metadata file of a compacted primary trie.
pub fn is_compacted_primary_file(key: &str) -> bool {
    let Some((_, name)) = key.strip_prefix("tables/").and_then(|tail| tail.split_once('/')) else { return false; };
    name.strip_prefix("data/").or_else(|| name.strip_prefix("meta/"))
        .and_then(|file| file.strip_suffix(".arrow"))
        .and_then(|trie| trie.parse::<TrieKey>().ok())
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
        let (ordinal, encoding) = id.split_once('~').ok_or_else(|| invalid_key(id))?;
        let parsed = Self::new(ordinal.parse().map_err(|_| invalid_key(id))?, encoding);
        if parsed.to_string() != id { return Err(invalid_key(id)); }
        Ok(parsed)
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

named_by_artefact_id!(crate::log::proto::ArtefactRecord, crate::log::proto::SearchRun, crate::log::proto::TermDirectoryRoot);

pub const SPATIAL_ARTEFACT_KIND: &str = "spatial";
const SPATIAL_POSTING_ENCODING: &str = "f3";

pub fn spatial_posting_id(ordinal: u32) -> ArtefactId { ArtefactId::new(ordinal, SPATIAL_POSTING_ENCODING) }

pub fn is_ranged_spatial_artefact(key: &str) -> bool {
    let Some((prefix, _)) = key.strip_prefix("tables/").and_then(|tail| tail.split_once("/spatial/")) else { return false; };
    let Some((slug, _)) = prefix.split_once("/artefacts/") else { return false; };
    TableSlug::recorded(slug).ok().and_then(|slug| slug.parse_artefact_key(key))
        .is_some_and(|(owner, kind, id, _)| matches!(owner, ArtefactOwner::Trie(_))
            && kind == SPATIAL_ARTEFACT_KIND && id.encoding == SPATIAL_POSTING_ENCODING)
}

/// Serving catalog paths covered by the bounded exact reader inventory.
pub fn is_catalog_retirement_file(key: &str) -> bool {
    is_compacted_catalog_file(key)
}

impl TableSlug {
    pub fn recorded(slug: impl Into<String>) -> Result<Self> {
        let slug = slug.into();
        if slug.is_empty() || matches!(slug.as_str(), "." | "..") || slug.contains(['/', '\\', '\0']) {
            return Err(invalid_key(&slug));
        }
        Ok(Self(slug))
    }

    pub fn for_oid(oid: u32) -> Self { Self(oid.to_string()) }

    pub fn as_str(&self) -> &str { &self.0 }

    pub fn table_prefix(&self) -> String { format!("tables/{}", self.0) }

    pub fn data_key(&self, trie: &TrieKey) -> String { format!("{}/data/{trie}.arrow", self.table_prefix()) }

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
            if component.is_empty() || matches!(component, "." | "..") || component.contains(['/', '\\', '\0']) { return Err(invalid_key(component)); }
        }
        Ok(format!("{}/{kind}/{id}-v{definition_version}.bin", self.owner_prefix(owner)))
    }

    /// The object a record on `trie`'s entry names: under the trie's own prefix, or under its partition group's for a group-scoped record.
    pub fn recorded_artefact_key(&self, trie: &TrieKey, record: &crate::log::proto::ArtefactRecord) -> Result<String> {
        self.owner_artefact_key(&ArtefactOwner::of(trie, record)?, record.kind(), &record.artefact_id(), record.definition_version())
    }

}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize)]
pub struct TrieKey {
    level: i64,
    recency: Option<CivilDate>,
    part: Vec<u8>,
    /// The `hi` of the tail the trie's rows were first flushed from.
    through: Pos,
    /// The naming epoch the trie was planned in; a compactor reset starts a new one, so no name is ever published twice.
    epoch: u64,
}

impl TrieKey {
    pub fn new(level: i64, recency: Option<CivilDate>, part: Vec<u8>, through: Pos) -> Result<Self> {
        nonnegative(level, "trie level")?;
        if part.iter().any(|bucket| *bucket > 3) || recency.is_some_and(|date| date.year() < 0) {
            return Err(Anomaly::incorrect("rtdb.format/invalid-trie-key", "Trie partitions use base-four buckets and recency years must be non-negative"));
        }
        Ok(Self { level, recency, part, through, epoch: 0 })
    }

    /// The key of a compaction output at `level` over `inputs`: its `through` is the highest of theirs, so it is at least
    /// the position of every row it holds, and a reader resuming after a position never skips it while it holds a later row.
    pub fn compacted<'a>(level: i64, recency: Option<CivilDate>, part: Vec<u8>, inputs: impl IntoIterator<Item = &'a TrieKey>) -> Result<Self> {
        let through = inputs.into_iter().map(TrieKey::through).max()
            .ok_or_else(|| Anomaly::incorrect("rtdb.format/invalid-trie-key", "A compaction output has no input"))?;
        if level < 1 {
            return Err(Anomaly::incorrect("rtdb.format/invalid-trie-key", "A compaction output is above level 0"));
        }
        Self::new(level, recency, part, through)
    }

    /// The same position planned in `epoch`.
    pub fn with_epoch(self, epoch: u64) -> Self { Self { epoch, ..self } }
    pub fn epoch(&self) -> u64 { self.epoch }

    pub fn l0(through: Pos) -> Result<Self> { Self::new(0, None, Vec::new(), through) }
    pub fn level(&self) -> i64 { self.level }
    pub fn recency(&self) -> Option<CivilDate> { self.recency }
    pub fn part(&self) -> &[u8] { &self.part }
    pub fn through(&self) -> Pos { self.through }

    /// The precedence of this persisted source when event IID and system time are equal.
    pub fn scan_precedence(&self) -> (i64, Pos, CivilDate, &[u8]) {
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
    pub fn through(&self) -> Pos { self.parent.through }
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
        let parent: TrieKey = format!("l{}", key.strip_prefix('g').ok_or_else(|| invalid_key(key))?).parse()?;
        let mut member = parent.clone();
        member.part.push(0);
        member.part_group().filter(|group| group.parent == parent).ok_or_else(|| invalid_key(key))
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
            return Err(Anomaly::incorrect("rtdb.format/invalid-artefact-pack", "An artefact pack needs bounded, disjoint primary members with a shared recency"));
        }
        Ok(Self(members))
    }

    pub fn members(&self) -> &[TrieKey] { &self.0 }
    pub fn recency(&self) -> Option<CivilDate> { self.0[0].recency() }
}

impl ArtefactOwner {
    /// The owner of a record on `trie`'s entry: the trie, or its partition group for a group-scoped record.
    pub fn of(trie: &TrieKey, record: &crate::log::proto::ArtefactRecord) -> Result<Self> {
        match record.scope() {
            crate::log::proto::ArtefactScope::Trie => Ok(Self::Trie(trie.clone())),
            crate::log::proto::ArtefactScope::PartGroup => trie.part_group().map(Self::Group)
                .ok_or_else(|| Anomaly::incorrect("rtdb.format/invalid-artefact-scope", format!("Trie {trie} belongs to no partition group"))),
            crate::log::proto::ArtefactScope::Pack => {
                if record.pack_members.len() > ArtefactPack::MAX_MEMBERS { return Err(invalid_key("artefact pack members")); }
                let members = record.pack_members.iter().map(|key| key.parse()).collect::<Result<Vec<_>>>()?;
                let pack = ArtefactPack::new(members)?;
                if !pack.members().contains(trie) || !pack.members().iter().map(ToString::to_string).eq(record.pack_members.iter().cloned()) {
                    return Err(invalid_key("artefact pack owner"));
                }
                Ok(Self::Pack(pack))
            }
        }
    }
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
            if members.len() > 512 || members.split('~').count() > ArtefactPack::MAX_MEMBERS { return Err(invalid_key(key)); }
            let pack = ArtefactPack::new(members.split('~').map(str::parse).collect::<Result<Vec<_>>>()?)?;
            let owner = Self::Pack(pack);
            if owner.to_string() != key { return Err(invalid_key(key)); }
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
                if epoch <= 0 { return Err(invalid_key(key)); }
                parts.pop();
                epoch as u64
            }
            None => 0,
        };
        if !(parts.len() == 3 || parts.len() == 4) { return Err(invalid_key(key)); }
        let level = signed_position(parts[0].strip_prefix('l').ok_or_else(|| invalid_key(key))?)?;
        let recency = parts[1].strip_prefix('r').ok_or_else(|| invalid_key(key))?;
        let recency = if recency == "c" {
            None
        } else {
            let recency = recency.strip_prefix('+').unwrap_or(recency);
            if !(5..=13).contains(&recency.len()) || !recency.bytes().all(|c| c.is_ascii_digit()) { return Err(invalid_key(key)); }
            let split = recency.len() - 4;
            let year = recency[..split].parse::<i32>().map_err(|_| invalid_key(key))?;
            let month = recency[split..split + 2].parse::<u32>().map_err(|_| invalid_key(key))?;
            let day = recency[split + 2..].parse::<u32>().map_err(|_| invalid_key(key))?;
            if !(1..=12).contains(&month) || !(1..=31).contains(&day) { return Err(invalid_key(key)); }
            Some(CivilDate::from_ymd(year, month, day.min(CivilDate::month_length(year, month))).map_err(|_| invalid_key(key))?)
        };
        let part = if parts.len() == 4 {
            let digits = parts[2].strip_prefix('p').ok_or_else(|| invalid_key(key))?;
            if digits.is_empty() || !digits.bytes().all(|c| (b'0'..=b'3').contains(&c)) { return Err(invalid_key(key)); }
            digits.bytes().map(|c| c - b'0').collect()
        } else { Vec::new() };
        let through = parse_lex_hex(parts.last().unwrap().strip_prefix('b').ok_or_else(|| invalid_key(key))?)?;
        Ok(Self::new(level, recency, part, Pos(through))?.with_epoch(epoch))
    }
}

pub fn oversized_key(payload_id: &str) -> Result<String> {
    if payload_id.is_empty() || payload_id.contains(['/', '\\', '\0']) || matches!(payload_id, "." | "..") {
        return Err(invalid_key(payload_id));
    }
    Ok(format!("oversized/{payload_id}.binpb"))
}

#[cfg(test)]
mod catalog_retirement_tests {
    use super::*;

    #[test]
    fn physical_keys_have_one_encoding_per_allocation() {
        let incarnation = Uuid::from_u128(0xa);
        for sequence in [0, 15, 16, u64::MAX] {
            let name = PhysicalObjectName {
                incarnation,
                sequence,
            };
            assert_eq!(
                name.to_string().parse::<PhysicalObjectName>().unwrap(),
                name
            );
        }
        for alias in [
            "~objects/0000000000000000000000000000000A/00",
            "~objects/00000000-0000-0000-0000-00000000000a/00",
            "~objects/0000000000000000000000000000000a/100",
            "~objects/0000000000000000000000000000000a/00/extra",
            "tables/public$docs/data/l00-rc-b00.arrow",
        ] {
            assert!(alias.parse::<PhysicalObjectName>().is_err(), "{alias}");
        }
    }

    #[test]
    fn physical_keys_preserve_fresh_allocation_identity_in_history() {
        let key = "~objects/00000000000040008000000000000001/110";
        let name = key.parse::<PhysicalObjectName>().unwrap();
        let history = name.history_name();
        assert_eq!(&history.incarnation.0[..16], &[0; 16]);
        assert_eq!(PhysicalObjectName::from_history_name(history), Some(name));
        let mut nonlocal = history;
        nonlocal.incarnation.0[0] = 1;
        assert_eq!(PhysicalObjectName::from_history_name(nonlocal), None);
        let reserved = ObjectName {
            incarnation: Incarnation([0; 32]),
            ..history
        };
        assert_eq!(PhysicalObjectName::from_history_name(reserved), None);
        assert_eq!(published_object_key(history).unwrap(), key);
        assert!(published_object_key(reserved).is_err());
    }

    #[test]
    fn artefact_keys_and_records_hold_no_index_name() {
        let slug = TableSlug::for_oid(16_384);
        let id = ArtefactId::new(16_390, "standard.a1p2f16");
        let trie: TrieKey = "l00-rc-b00".parse().unwrap();
        let key = slug.artefact_key(&trie, "search", &id, 7).unwrap();
        assert_eq!(key, "tables/16384/artefacts/l00-rc-b00/search/16390~standard.a1p2f16-v7.bin");
        assert_eq!(slug.parse_artefact_key(&key), Some((ArtefactOwner::Trie(trie), "search".into(), id.clone(), 7)));
        let record = crate::log::proto::ArtefactRecord {
            kind: Some("search".into()), definition_ordinal: Some(id.ordinal), encoding: Some(id.encoding.clone()),
            definition_version: Some(7), ..Default::default()
        };
        assert_eq!(record.artefact_id(), id);
        let encoded = prost::Message::encode_to_vec(&record);
        assert!(!encoded.windows(b"my_index".len()).any(|window| window == b"my_index"), "a record carries no index name");
        assert!("my_index~standard.a1p2f16".parse::<ArtefactId>().is_err(), "an id naming an index is not an artefact id");
    }

    #[test]
    fn compacted_artifact_scope_covers_only_its_recorded_trie() {
        assert!(is_compacted_catalog_file("tables/docs/artefacts/l01-rc-b00/search/16384~f16-v1.bin"));
        assert!(!is_compacted_catalog_file("tables/docs/artefacts/l00-rc-b00/search/16384~f16-v1.bin"));
        assert!(!is_compacted_catalog_file("tables/docs/artefacts/packs/pack~l02-rc-p0-b00~l02-rc-p1-b00/search/16384~f16-v1.bin"));
    }
}
