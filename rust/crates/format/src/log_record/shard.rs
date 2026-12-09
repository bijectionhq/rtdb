//! The record kinds SHARD-v1 reserves for a database of more than one stream (§2, §6, §8, §9).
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
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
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

/// One key a cross-shard transaction may write on a participant: an iid of the table with catalog oid `table_oid`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HoldKey {
    pub table_oid: u32,
    pub iid: [u8; 16],
}

/// The iids `[start, end)` of one table, `end` `None` reaching the top: the range of a `Range`, `Count` or `Receipt`
/// read a cross-shard transaction made on a participant, which its writes there may derive from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HoldRange {
    pub table_oid: u32,
    pub start: [u8; 16],
    pub end: Option<[u8; 16]>,
}

/// `H_p`: a superset of a cross-shard transaction's writes on one participant (SHARD-v1 §6).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Hold {
    pub keys: Vec<HoldKey>,
    pub ranges: Vec<HoldRange>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShardOutcome {
    Committed,
    Refused,
}

/// A participant's writes in a coordinator's `Settle`: the encoded transaction record of its share.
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

/// A record kind reserved for a database of more than one stream.
/// Every version field is a `Version`, never a log position, except where a field says so.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ShardRecord {
    /// A participant's slot for the cross-shard transaction `transaction` serialized at version `slot`, coordinated by
    /// `coordinator` under its epoch `coordinator_epoch`. It installs `hold`.
    Slot { slot: u64, transaction: [u8; 32], coordinator: ShardId, coordinator_epoch: u64, hold: Hold },
    /// The coordinator's commit point for the transaction at `slot`, appended at `slot + 1`, carrying each
    /// participant's share. Distinct from [`super::Record::Settle`], a timed write's terminal.
    Settle { slot: u64, transaction: [u8; 32], outcome: ShardOutcome, shares: Vec<Share> },
    /// A participant applies its share of the committed transaction at `slot` and releases its hold.
    Apply { slot: u64, share: Vec<u8> },
    /// A participant voids its slot at `slot` and releases its hold.
    Void { slot: u64 },
    /// From this record's version, `places` belong to `shard` under its epoch `epoch`.
    Place { places: Vec<PlaceRange>, shard: ShardId, epoch: u64 },
    /// The receiving shard takes over `from`'s unflushed tail for the places the `Place` at version `place` moved, and
    /// `root`, the top-page digest of `from`'s catalog root, on a merge. Idempotent, keyed by `place`.
    Adopted { place: u64, from: ShardId, root: Option<[u8; 32]>, tail: AdoptedTail },
    /// Stage 2: home is about to create `shard`'s own database `database`.
    Prepare { shard: ShardId, database: Uuid },
    /// Above this record's version, `shard`'s versions are in its own database `database`.
    Stream { shard: ShardId, database: Uuid },
    /// Stage 2: no version above `through_version` and no system time above `through_micros`, in UTC microseconds, is
    /// granted until a later lease is durable.
    VersionLease { through_version: u64, through_micros: i64 },
}

impl ShardRecord {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Slot { .. } => "Slot",
            Self::Settle { .. } => "Settle",
            Self::Apply { .. } => "Apply",
            Self::Void { .. } => "Void",
            Self::Place { .. } => "Place",
            Self::Adopted { .. } => "Adopted",
            Self::Prepare { .. } => "Prepare",
            Self::Stream { .. } => "Stream",
            Self::VersionLease { .. } => "VersionLease",
        }
    }

    /// Placement, the stream move and the version lease are home's global records; the cross-shard protocol and the
    /// adopted tail belong to the stream that appends them.
    pub fn scope(&self) -> RecordScope {
        match self {
            Self::Place { .. } | Self::Prepare { .. } | Self::Stream { .. } | Self::VersionLease { .. } => RecordScope::Global,
            Self::Slot { .. } | Self::Settle { .. } | Self::Apply { .. } | Self::Void { .. } | Self::Adopted { .. } => RecordScope::Stream,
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
