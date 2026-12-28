//! Storage keys for table files, compacted tries, and their derived artefacts.

use std::{fmt, str::FromStr};

use rtdb_storage_encoding::coord::Version;
use rtdb_value::{
    calendar::CivilDate,
    error::{Anomaly, Result},
    ordered_hex::invalid_storage_key,
    timestamp::Timestamp,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{derived::{BuildId, DerivedOrigin, FormatGeneration, OwnerView}, table_keys_step, table_name::{self, Owner, Place}, trie_place};
use rtdb_schema_vocab::index_declaration::KindId;

fn nonnegative(value: i64, name: &str) -> Result<u64> {
    u64::try_from(value).map_err(|_| Anomaly::from_code(crate::errors::NEGATIVE_POSITION, format!("{name} must be non-negative")))
}

/// The physical file format of a persisted table data file.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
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
        match table_keys_step::format_from_ext(key.ends_with(".parquet"), key.ends_with(".arrow")) {
            table_keys_step::FormatKind::Parquet => Some(Self::Parquet),
            table_keys_step::FormatKind::ArrowIpc => Some(Self::ArrowIpc),
            table_keys_step::FormatKind::Unknown => None,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize)]
pub struct TableSlug(String);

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
    pub fn new(ordinal: u32, encoding: impl rtdb_value::error::Wording) -> Self { Self { ordinal, encoding: encoding.worded() } }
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

/// Whether `text` names one directory or file of a path.
fn path_component(text: &str) -> bool {
    table_keys_step::path_component_valid(
        text.is_empty(),
        matches!(text, "." | ".."),
        text.contains(['/', '\\', '\0']),
    )
}

impl TableSlug {
    pub fn recorded(slug: impl Into<String>) -> Result<Self> {
        let slug = slug.into();
        if !path_component(&slug) {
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

    pub fn metadata_key(&self, trie: &TrieKey) -> String { format!("{}/meta/{trie}.arrow", self.table_prefix()) }

    /// Every artefact derived from one trie lives under this prefix, so collecting the trie can list and delete them all.
    pub fn artefact_prefix(&self, trie: &TrieKey) -> String { self.owner_prefix(&ArtefactOwner::Trie(trie.clone())) }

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
        let (packed, name) = rest.strip_prefix("packs/").map_or((false, rest), |name| (true, name));
        let read = table_name::read_artefact(name.as_bytes())?;
        let owner = ArtefactOwner::of_named(read.owner)?;
        if !table_keys_step::artefact_packed_matches(packed, matches!(owner, ArtefactOwner::Pack(_))) { return None; }
        let (kind, encoding) = (name.get(read.kind.0..read.kind.1)?, name.get(read.encoding.0..read.encoding.1)?);
        if !path_component(kind) || !path_component(encoding) { return None; }
        Some((owner, kind.to_owned(), ArtefactId::new(read.ordinal, encoding), read.version))
    }

    pub fn artefact_key(&self, trie: &TrieKey, kind: &str, id: &ArtefactId, definition_version: i64) -> Result<String> {
        self.owner_artefact_key(&ArtefactOwner::Trie(trie.clone()), kind, id, definition_version)
    }

    pub fn owner_artefact_key(&self, owner: &ArtefactOwner, kind: &str, id: &ArtefactId, definition_version: i64) -> Result<String> {
        for component in [kind, id.encoding.as_str()] {
            if !path_component(component) { return Err(invalid_storage_key(component)); }
        }
        let name = table_name::write_artefact(
            &owner.named(), kind.as_bytes(), id.ordinal, id.encoding.as_bytes(), definition_version,
        );
        let name = spelled(name).map_err(|_| invalid_storage_key(kind))?;
        Ok(match owner {
            ArtefactOwner::Pack(_) => format!("{}/{name}", self.packs_prefix()),
            _ => format!("{}/{name}", self.artefacts_prefix()),
        })
    }

}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize)]
pub struct TrieKey {
    level: i64,
    recency: Option<CivilDate>,
    part: Vec<u8>,
    /// The `hi` of the tail the trie's rows were first flushed from.
    through: Version,
    /// Which file of its date it is, where one merge or two merges of one slot leave several there. It is part of the position:
    /// only one live file of a table has a position.
    ordinal: u64,
    /// The naming epoch the trie was planned in; a compactor reset starts a new one, so no name is ever published twice.
    epoch: u64,
}

impl TrieKey {
    pub fn new(level: i64, recency: Option<CivilDate>, part: Vec<u8>, through: Version) -> Result<Self> {
        nonnegative(level, "trie level")?;
        if !table_keys_step::trie_key_parts_valid(
            trie_place::in_buckets(&part),
            recency.is_some_and(|date| date.year() < 0),
        ) {
            return Err(Anomaly::from_code(crate::errors::INVALID_TRIE_KEY, "Trie partitions use base-four buckets and recency years must be non-negative"));
        }
        Ok(Self { level, recency, part, through, ordinal: 0, epoch: 0 })
    }

    /// The key of a compaction output at `level` over `inputs`: its `through` is the highest of theirs, so it is at least
    /// the position of every row it holds, and a reader resuming after a position never skips it while it holds a later row.
    pub fn compacted<'a>(level: i64, recency: Option<CivilDate>, part: Vec<u8>, inputs: impl IntoIterator<Item = &'a TrieKey>) -> Result<Self> {
        let throughs: Vec<u64> = inputs.into_iter().map(|input| input.through.0).collect();
        let through = trie_place::last_of(&throughs).map(Version)
            .ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_TRIE_KEY, "A compaction output has no input"))?;
        if !table_keys_step::compacted_level_valid(level) {
            return Err(Anomaly::from_code(crate::errors::INVALID_TRIE_KEY, "A compaction output is above level 0"));
        }
        Self::new(level, recency, part, through)
    }

    /// The same position in the first epoch, by which the files of one position are matched.
    pub fn position(&self) -> Self { Self { epoch: 0, ..self.clone() } }

    /// The same position planned in the epoch after `epoch`. A name holds an epoch up to `i64::MAX`.
    pub fn after_epoch(self, epoch: u64) -> Result<Self> {
        let epoch = trie_place::epoch_after(epoch)
            .ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_TRIE_KEY, "The naming epoch is at its limit"))?;
        Ok(Self { epoch, ..self })
    }

    /// The same position in the next epoch: the name of a file that replaces this one in place.
    pub fn renewed(&self) -> Result<Self> { self.clone().after_epoch(self.epoch) }

    /// The key of the output `nth` of its date, for a merge that is planned to write `planned`.
    pub fn beside(self, planned: &Self, nth: u64) -> Result<Self> {
        let ordinal = table_keys_step::beside_ordinal(planned.ordinal, nth)
            .ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_TRIE_KEY, "The ordinal of a file is at its limit"))?;
        Ok(Self { epoch: planned.epoch, ordinal, ..self })
    }

    /// This key with the ordinal `ordinal`.
    pub fn at_ordinal(self, ordinal: u64) -> Self { Self { ordinal, ..self } }
    pub fn ordinal(&self) -> u64 { self.ordinal }
    pub fn epoch(&self) -> u64 { self.epoch }

    pub fn l0(through: Version) -> Result<Self> { Self::l0_in(Vec::new(), through) }
    /// The key of a level-0 file all of whose rows fall in the trie partition `part`: a shard flushing placed rows names
    /// its places' common prefix (SHARD-v1 §11 F7), and every other flush the empty partition, as [`TrieKey::l0`] does.
    pub fn l0_in(part: Vec<u8>, through: Version) -> Result<Self> { Self::new(0, None, part, through) }
    /// What the name of this key says.
    fn place(&self) -> Place {
        Place {
            level: self.level as u64,
            date: self.recency.map(|date| (date.year() as u32, date.month(), date.day())),
            part: self.part.clone(), through: self.through.0, ordinal: self.ordinal, epoch: self.epoch,
        }
    }

    fn parse_place_recency(date: Option<(u32, u32, u32)>) -> Option<Option<CivilDate>> {
        match date {
            Some((year, month, day)) => {
                let year = i32::try_from(year).ok()?;
                Some(Some(CivilDate::from_ymd(year, month, day).ok()?))
            }
            None => Some(None),
        }
    }

    /// The key at a place, `None` for a date that no calendar has and for a number that no key takes.
    fn at_place(place: Place) -> Option<Self> {
        let recency = Self::parse_place_recency(place.date)?;
        let level = i64::try_from(place.level).ok()?;
        let _epoch = i64::try_from(place.epoch).ok()?;
        let key = Self::new(level, recency, place.part, Version(place.through)).ok()?;
        Some(Self { ordinal: place.ordinal, epoch: place.epoch, ..key })
    }

    /// The key that the whole of `name` says behind `lead`.
    fn read(name: &str, lead: u8) -> Option<Self> {
        let plain = name.replacen("-r+", "-r", 1);
        let (place, end) = table_name::read_place(plain.as_bytes(), 0, lead)?;
        let key = Self::at_place(place)?;
        let valid = table_keys_step::read_key_exact(
            end,
            plain.len(),
            plain.len() == name.len(),
            key.recency.is_some_and(|date| date.year() > 9999),
        );
        valid.then_some(key)
    }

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
    fn date_micros(&self) -> Option<i64> { crate::dated_file::date_end(self.recency.map(CivilDate::epoch_day)) }
    pub fn part(&self) -> &[u8] { &self.part }
    pub fn through(&self) -> Version { self.through }

    /// The precedence of this persisted source when event IID and system time are equal. The ordinal comes last, so two live
    /// files never tie.
    pub fn scan_precedence(&self) -> (i64, Version, CivilDate, &[u8], u64) {
        (self.level, self.through, self.recency.unwrap_or(CivilDate::MAX), &self.part, self.ordinal)
    }

    /// The partition group of a tiered trie: a current trie at level 2 and up, or a historical one at level 3 and up (trie-cat.allium: InsertTrie_General).
    /// Level 0, level 1 and the levelled level-2 historical tries belong to none.
    pub fn part_group(&self) -> Option<PartGroup> {
        let part = trie_place::shared_part(self.level, self.recency.is_some(), &self.part)?;
        Some(PartGroup { parent: Self { part, ..self.clone() } })
    }
}

/// How many sibling tries complete a tiered partition group, one per IID bucket under their parent part.
pub const BRANCH_FACTOR: u8 = trie_place::BUCKETS;

/// The sibling outputs of tiered compaction at one block: the same level, recency and parent part, one per bucket.
/// They become live together; each is superseded on its own.
/// Its key is its members' with `g` for `l` and the members' own bucket dropped, e.g. `g02-rc-b05` for `l02-rc-p0-b05` to `l02-rc-p3-b05`.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize)]
pub struct PartGroup { parent: TrieKey }

impl PartGroup {
    /// The group of the siblings under `parent`, `None` where no merge writes such siblings.
    fn under(parent: TrieKey) -> Option<Self> {
        let mut member = parent.clone();
        member.part.push(0);
        member.part_group().filter(|group| group.parent == parent)
    }

    pub fn level(&self) -> i64 { self.parent.level }
    pub fn recency(&self) -> Option<CivilDate> { self.parent.recency }
    pub fn through(&self) -> Version { self.parent.through }
    /// In bucket order.
    pub fn members(&self) -> Vec<TrieKey> {
        trie_place::siblings(&self.parent.part).into_iter().map(|part| TrieKey { part, ..self.parent.clone() }).collect()
    }
}

impl fmt::Display for PartGroup {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut text = Vec::new();
        table_name::push_place(&mut text, table_name::GROUP, &self.parent.place());
        output.write_str(&spelled(text)?)
    }
}

impl FromStr for PartGroup {
    type Err = Anomaly;

    fn from_str(key: &str) -> Result<Self> {
        TrieKey::read(key, table_name::GROUP).and_then(Self::under).ok_or_else(|| invalid_storage_key(key))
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
        let recency = members.first().map(TrieKey::recency);
        let length = members.iter().map(|key| key.to_string().len() + 1).sum::<usize>();
        let has_invalid = members.iter().any(|key| key.level() == 0 || Some(key.recency()) != recency);
        let parts: Vec<&[u8]> = members.iter().map(TrieKey::part).collect();
        if !table_keys_step::artefact_pack_valid(
            members.len(),
            Self::MAX_MEMBERS,
            length,
            has_invalid,
            trie_place::all_apart(&parts),
        ) {
            return Err(Anomaly::from_code(crate::errors::INVALID_ARTEFACT_PACK, "An artefact pack needs bounded, disjoint primary members with a shared recency"));
        }
        Ok(Self(members))
    }

    pub fn members(&self) -> &[TrieKey] { &self.0 }
    pub fn recency(&self) -> Option<CivilDate> { self.0.first().and_then(TrieKey::recency) }
}

impl ArtefactOwner {
    /// What the name of this owner says.
    fn named(&self) -> Owner {
        match self {
            Self::Trie(trie) => Owner::Trie(trie.place()),
            Self::Group(group) => Owner::Group(group.parent.place()),
            Self::Pack(pack) => Owner::Pack(pack.members().iter().map(TrieKey::place).collect()),
        }
    }

    /// The owner that a name says. A pack names its members in their order.
    fn of_named(owner: Owner) -> Option<Self> {
        match owner {
            Owner::Trie(place) => TrieKey::at_place(place).map(Self::Trie),
            Owner::Group(place) => TrieKey::at_place(place).and_then(PartGroup::under).map(Self::Group),
            Owner::Pack(places) => {
                let members = places.into_iter().map(TrieKey::at_place).collect::<Option<Vec<_>>>()?;
                let pack = ArtefactPack::new(members.clone()).ok()?;
                (pack.members() == members).then_some(Self::Pack(pack))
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
        let mut text = Vec::new();
        table_name::push_owner(&mut text, &self.named());
        output.write_str(&spelled(text)?)
    }
}

impl FromStr for ArtefactOwner {
    type Err = Anomaly;

    fn from_str(key: &str) -> Result<Self> {
        match table_keys_step::owner_parse_kind(key.starts_with("pack"), key.starts_with('g')) {
            table_keys_step::OwnerParseKind::Pack => {
                let owner = table_name::read_owner(key.as_bytes(), 0).filter(|(_, end)| *end == key.len());
                owner.and_then(|(owner, _)| Self::of_named(owner)).ok_or_else(|| invalid_storage_key(key))
            }
            table_keys_step::OwnerParseKind::Group => key.parse().map(Self::Group),
            table_keys_step::OwnerParseKind::Trie => key.parse().map(Self::Trie),
        }
    }
}

/// The text that a writer of names gave.
fn spelled(text: Vec<u8>) -> std::result::Result<String, fmt::Error> { String::from_utf8(text).map_err(|_| fmt::Error) }

impl fmt::Display for TrieKey {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut text = Vec::new();
        table_name::push_place(&mut text, table_name::TRIE, &self.place());
        output.write_str(&spelled(text)?)
    }
}

/// A key has the one spelling that [`TrieKey`] displays. Only a date beyond the year 9999 may also carry a plus sign, which
/// the builds before June 2025 wrote.
impl FromStr for TrieKey {
    type Err = Anomaly;

    fn from_str(key: &str) -> Result<Self> { Self::read(key, table_name::TRIE).ok_or_else(|| invalid_storage_key(key)) }
}

#[cfg(test)]
mod catalog_retirement_tests {
    use rtdb_value::ordered_hex::lex_hex;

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
    fn data_format_keys_name_their_format() {
        let slug = TableSlug::for_oid(16_384);
        let l2: TrieKey = "l02-r20260501-p03-b110".parse().unwrap();
        assert_eq!(slug.data_key(&l2), "tables/16384/data/l02-r20260501-p03-b110.arrow");
        assert_eq!(slug.data_key_with_format(&l2, DataFormat::ArrowIpc), "tables/16384/data/l02-r20260501-p03-b110.arrow");
        assert_eq!(slug.data_key_with_format(&l2, DataFormat::Parquet), "tables/16384/data/l02-r20260501-p03-b110.parquet");
        assert_eq!(DataFormat::from_key(&slug.data_key(&l2)), Some(DataFormat::ArrowIpc));
        assert_eq!(DataFormat::from_key(&slug.data_key_with_format(&l2, DataFormat::Parquet)), Some(DataFormat::Parquet));
        assert_eq!(DataFormat::from_key("tables/16384/data/l02-rc-b00.bin"), None);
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

fn parse_object_kind(kind: &str) -> Option<ObjectKind> {
    match kind {
        "file" => Some(ObjectKind::File),
        "manifest" => Some(ObjectKind::Manifest),
        _ => None,
    }
}

fn parse_hex_digest(hex: &str, has_trailing: bool) -> Option<[u8; 32]> {
    if !table_keys_step::object_id_hex_valid(hex.len(), hex.is_ascii(), has_trailing) {
        return None;
    }
    let mut digest = [0; 32];
    for (i, byte) in digest.iter_mut().enumerate() {
        *byte = u8::from_str_radix(hex.get(2 * i..2 * i + 2)?, 16).ok()?;
    }
    Some(digest)
}

fn parse_object_id_numbers(epoch: &str, seq: &str) -> Option<(u64, u64)> {
    Some((epoch.parse().ok()?, seq.parse().ok()?))
}

impl FromStr for ObjectId {
    type Err = Anomaly;

    fn from_str(key: &str) -> Result<Self> {
        fn parse(key: &str) -> Option<ObjectId> {
            let mut parts = key.split('/');
            if parts.next()? != "db" { return None; }
            let database = parts.next()?.parse().ok()?;
            let kind = parse_object_kind(parts.next()?)?;
            let (epoch, seq) = parse_object_id_numbers(parts.next()?, parts.next()?)?;
            let hex = parts.next()?;
            let digest = parse_hex_digest(hex, parts.next().is_some())?;
            Some(ObjectId { database, kind, epoch, seq, digest })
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

            pub fn names(&self, id: &ArtefactId) -> bool {
                table_keys_step::artefact_record_names(self.definition_ordinal(), id.ordinal, self.encoding() == id.encoding)
            }
        }
    )*};
}

named_by_artefact_id!(crate::trie::proto::ArtefactRecord);

/// The owner of a record on `trie`'s entry: the trie, or its partition group for a group-scoped record.
pub fn artefact_owner(trie: &TrieKey, record: &crate::trie::proto::ArtefactRecord) -> Result<ArtefactOwner> {
    // A record that lost its scope would name the object of one trie where it stands for a group.
    let scope = record.scope.and_then(|scope| crate::trie::proto::ArtefactScope::try_from(scope).ok())
        .ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_ARTEFACT_SCOPE, format!("A derived file of trie {trie} states no known scope")))?;
    match scope {
        crate::trie::proto::ArtefactScope::Trie => Ok(ArtefactOwner::Trie(trie.clone())),
        crate::trie::proto::ArtefactScope::PartGroup => trie.part_group().map(ArtefactOwner::Group)
            .ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_ARTEFACT_SCOPE, format!("Trie {trie} belongs to no partition group"))),
        crate::trie::proto::ArtefactScope::Pack => {
            if !table_keys_step::pack_members_len_valid(record.pack_members.len(), ArtefactPack::MAX_MEMBERS) {
                return Err(invalid_storage_key("artefact pack members"));
            }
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

    /// The typed format generation of this derived record, when recorded and non-zero.
    pub fn typed_format_generation(&self) -> Option<FormatGeneration> {
        self.format_generation.and_then(FormatGeneration::new)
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
