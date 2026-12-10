//! The record kinds SHARD-v1 and SHARD-v2 reserve for a database of more than one stream (v1 §2, §8, §9; v2 §4).
//! A database of one stream writes none of them, and its replay refuses each with [`SHARD_RECORD_UNSUPPORTED`].

use rtdb_value::error::Anomaly;
use uuid::Uuid;

/// The code of the refusal a database of one stream gives every [`ShardRecord`].
pub const SHARD_RECORD_UNSUPPORTED: &str = "rtdb.format/shard-record-unsupported";

/// Where a record's state lives once a database has more than one stream (SHARD-v1 §7).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecordScope {
    /// A record of home's own stream that every shard applies at its version: a keyed row or a definition the whole
    /// database reads.
    Global,
    /// A record of the stream that appended it, which no other shard applies.
    Stream,
}

/// A shard of one database: a serial writer and its version-monotone stream.
/// Home, whose head is the database's identity, is shard 0, the stream tag a frame elides.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize)]
pub struct ShardId(pub u32);

impl ShardId {
    pub const HOME: Self = Self(0);
}

/// A unit of ownership: the 4-byte iid prefixes of the placed tables in `[start, end)`, `end` `None` reaching the top
/// of the prefix space, or `Home`, which owns every row of an undeclared table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PlaceRange {
    Home,
    Prefixes { start: [u8; 4], end: Option<[u8; 4]> },
}

impl PlaceRange {
    /// The trie partition every placed iid of the range falls in (SHARD-v1 §8, §11 F7): the longest base-four path, two
    /// bits a level from the most significant, that every prefix in `[start, end)` starts with. `Home`'s, and an empty
    /// range's, is empty.
    pub fn part(&self) -> Vec<u8> {
        let Self::Prefixes { start, end } = self else { return Vec::new() };
        let first = u32::from_be_bytes(*start);
        let last = end.map_or(Some(u32::MAX), |end| u32::from_be_bytes(end).checked_sub(1));
        let Some(last) = last.filter(|&last| last >= first) else { return Vec::new() };
        let digit = |prefix: u32, level: u32| ((prefix >> (30 - 2 * level)) & 3) as u8;
        (0..16).map(|level| (digit(first, level), digit(last, level))).take_while(|(low, high)| low == high).map(|(low, _)| low).collect()
    }
}

/// The trie partition a shard owning `places` flushes its placed tables' level-0 files under: the longest path every
/// range's [`PlaceRange::part`] starts with. A shard owning `Home` or nothing flushes under the empty path, as the one
/// shard of a database of one shard does.
pub fn places_part(places: &[PlaceRange]) -> Vec<u8> {
    let mut parts = places.iter().map(PlaceRange::part);
    let Some(mut common) = parts.next() else { return Vec::new() };
    for part in parts {
        let shared = common.iter().zip(&part).take_while(|(left, right)| left == right).count();
        common.truncate(shared);
    }
    common
}

/// The decision a coordinator's [`ShardRecord::Xact`] records (SHARD-v2 §4 X3). `Refuse` covers the timed window and the
/// transaction's own refusals, and carries no writes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum XactOutcome {
    Commit,
    Refuse,
}

/// A participant's writes in a coordinator's `Xact`: the encoded transaction record of its share, empty for a participant
/// that writes nothing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Share {
    pub shard: ShardId,
    pub payload: Vec<u8>,
}

/// The unflushed tail a shard takes over at a `Place`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AdoptedTail {
    /// Stage 1: the giver's frames at log positions `first..=last` of the shared log, read in place.
    Reference { first: u64, last: u64 },
    /// Stage 2: the giver's frames, copied, at most `U` bytes of them.
    Copied(Vec<Vec<u8>>),
}

/// What a participant's copy of the decision at `v` holds (SHARD-v2 §4 X4).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CopyKind {
    /// The `Xact` copy: the participant's share of a committed transaction, empty where it writes nothing.
    Xact { share: Vec<u8> },
    /// The `Refuse` copy of a refused transaction: it carries no writes.
    Refuse,
    /// The `Void` copy of a voided `v`, which exists only when the coordinator failed before its `Xact` was durable
    /// (X7).
    Void,
}

/// One entry of a home [`ShardRecord::Mark`]: the last version granted to `shard`, at which it owes a record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MarkGrant {
    pub shard: ShardId,
    pub version: u64,
    /// Set where `version` is one at which `shard` owes the copy of a cross-shard transaction (SHARD-v2 §3, a predicted
    /// participant): the transaction's coordinator. A reseated home reads its open transactions from these entries.
    pub owed: Option<ShardId>,
}

/// What a [`ShardRecord::Mark`] lists of the shards' last grants (SHARD-v2 §3). A delta lists only the grants that
/// changed since the previous Mark, in order; a full Mark lists the last grant of every shard, and so does the Mark
/// folded into each home root checkpoint, so a reader starting at a root never scans back to genesis.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LastGrant {
    Delta(Vec<MarkGrant>),
    Full(Vec<MarkGrant>),
}

impl LastGrant {
    pub fn grants(&self) -> &[MarkGrant] {
        match self {
            Self::Delta(grants) | Self::Full(grants) => grants,
        }
    }

    pub fn is_full(&self) -> bool { matches!(self, Self::Full(_)) }
}

/// A record kind reserved for a database of more than one stream.
/// Every version field is a `Version`, never a log position, except where a field says so.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ShardRecord {
    /// SHARD-v2 §4 X3: the coordinator's one record of the cross-shard transaction granted `(v, v + 1)`, appended at
    /// `v + 1`. It covers both versions and is the commit point: the record becoming durable decides the transaction
    /// (X7). `coordinator` is the shard whose stream holds it. `writes` names every participant, the coordinator included, with its share (an empty payload where it
    /// writes nothing), so a successor learns the participants from the record. A `Refuse` carries empty payloads.
    Xact { v: u64, transaction: [u8; 32], coordinator: ShardId, outcome: XactOutcome, writes: Vec<Share> },
    /// SHARD-v2 §4 X4: a participant's copy of the decision at `v`, written before any later frame of its stream.
    /// Idempotent, keyed by `v`.
    Copy { v: u64, kind: CopyKind },
    /// From this record's version, `places` belong to `shard` under its epoch `epoch`, and `seat`, the node that holds
    /// the shard's writer, is recorded in the same record (SHARD-v2 R4): the placement map names the node with the
    /// shard's owner, so a node's claim to run a shard is checked against what home's log recorded. A failover is a
    /// `Place` over the same ranges at `epoch + 1` that names the successor's node. `None` for a shard that runs in
    /// home's process (it has no node of its own) and at N = 1, where no `Place` is written.
    Place { places: Vec<PlaceRange>, shard: ShardId, epoch: u64, seat: Option<String> },
    /// The receiving shard takes over `from`'s unflushed tail for the places the `Place` at version `place` moved, and
    /// `root`, the top-page digest of `from`'s catalog root, on a merge. Idempotent, keyed by `place`.
    Adopted { place: u64, from: ShardId, root: Option<[u8; 32]>, tail: AdoptedTail },
    /// Stage 2: home is about to create `shard`'s own database `database`.
    Prepare { shard: ShardId, database: Uuid },
    /// Above this record's version, `shard`'s versions are in its own database `database`.
    Stream { shard: ShardId, database: Uuid },
    /// SHARD-v2 §3: home's completeness record. `w` is the highest version granted when it was written: every grant at
    /// or below `w` is accounted for in `last_grant`. No version above `lease_v` and no system time above `lease_t`, in
    /// UTC microseconds, is granted to a shard writing its own database until a later Mark makes a later lease durable
    /// (V7). It replaces SHARD-v1's `VersionLease`.
    Mark { w: u64, lease_v: u64, lease_t: i64, last_grant: LastGrant },
}

impl ShardRecord {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Xact { .. } => "Xact",
            Self::Copy { .. } => "Copy",
            Self::Place { .. } => "Place",
            Self::Adopted { .. } => "Adopted",
            Self::Prepare { .. } => "Prepare",
            Self::Stream { .. } => "Stream",
            Self::Mark { .. } => "Mark",
        }
    }

    /// Placement, the stream move and the Mark are home's global records; the cross-shard protocol and the
    /// adopted tail belong to the stream that appends them.
    pub fn scope(&self) -> RecordScope {
        match self {
            Self::Place { .. } | Self::Prepare { .. } | Self::Stream { .. } | Self::Mark { .. } => RecordScope::Global,
            Self::Xact { .. } | Self::Copy { .. } | Self::Adopted { .. } => RecordScope::Stream,
        }
    }

    /// The share of a cross-shard transaction this record folds on the stream that holds it, and the version it folds at: a
    /// committed `Xact` folds its coordinator's own share (it lies on the coordinator's stream), and an `Xact` copy the participant's, each at `v`, the
    /// transaction's one serialization point on every participant. `None` for a record that folds no share: a refused
    /// or voided decision, and a participant that writes nothing.
    pub fn share_of(&self) -> Option<(u64, &[u8])> {
        match self {
            Self::Copy { v, kind: CopyKind::Xact { share } } if !share.is_empty() => Some((*v, share.as_slice())),
            Self::Xact { v, outcome: XactOutcome::Commit, coordinator, writes, .. } => writes.iter()
                .find(|share| share.shard == *coordinator && !share.payload.is_empty())
                .map(|share| (*v, share.payload.as_slice())),
            _ => None,
        }
    }

    /// The refusal a database of one stream gives this record, wherever it would write, replay or fold it.
    pub fn unsupported(&self) -> Anomaly {
        Anomaly::from_code(crate::errors::SHARD_RECORD_UNSUPPORTED, format!("A shard {} record is not supported at N = 1", self.name()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_place_range_s_part_is_the_base_four_path_every_prefix_in_it_shares() {
        assert!(PlaceRange::Home.part().is_empty());
        let quarter = PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) };
        assert_eq!(quarter.part(), vec![1]);
        let sixteenth = PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x50, 0, 0, 0]) };
        assert_eq!(sixteenth.part(), vec![1, 0]);
        let one = PlaceRange::Prefixes { start: [0x1b, 0, 0, 0xe4], end: Some([0x1b, 0, 0, 0xe5]) };
        assert_eq!(one.part(), vec![0, 1, 2, 3, 0, 0, 0, 0, 0, 0, 0, 0, 3, 2, 1, 0], "one place is its whole prefix");
        let top = PlaceRange::Prefixes { start: [0xc0, 0, 0, 0], end: None };
        assert_eq!(top.part(), vec![3]);
        let straddling = PlaceRange::Prefixes { start: [0x3f, 0, 0, 0], end: Some([0x41, 0, 0, 0]) };
        assert!(straddling.part().is_empty());
        assert!(PlaceRange::Prefixes { start: [1, 0, 0, 0], end: Some([1, 0, 0, 0]) }.part().is_empty(), "an empty range");

        assert!(places_part(&[]).is_empty());
        assert_eq!(places_part(&[sixteenth.clone()]), vec![1, 0]);
        assert_eq!(places_part(&[sixteenth, quarter.clone()]), vec![1]);
        assert!(places_part(&[quarter, PlaceRange::Home]).is_empty());
    }

    #[test]
    fn a_level_0_key_names_its_places_partition_and_home_s_is_today_s() {
        use rtdb_columnar::object_keys::TrieKey;
        use rtdb_value::coord::Version;
        let sixteenth = PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x50, 0, 0, 0]) };
        let key = TrieKey::l0_in(sixteenth.part(), Version(5)).unwrap();
        assert_eq!(key.part(), &[1, 0][..]);
        assert_eq!(key.level(), 0);
        assert_eq!(key.to_string().parse::<TrieKey>().unwrap(), key);
        assert_eq!(TrieKey::l0_in(PlaceRange::Home.part(), Version(5)).unwrap(), TrieKey::l0(Version(5)).unwrap());
    }
}
