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
        Anomaly::unsupported(SHARD_RECORD_UNSUPPORTED, format!("A shard {} record is not supported at N = 1", self.name()))
    }
}
