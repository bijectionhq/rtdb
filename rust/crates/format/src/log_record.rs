//! RTDB's versioned plaintext log records.

mod wire;

use crate::catalog::entry::DroppedSketches;
use rtdb_columnar::object_keys::{ObjectId, ObjectKind};

use prost::Message;
use crate::log_record::restore::RestoreScopeChange;
use crate::log_record::shard::{RecordScope, ShardRecord};
use rtdb_value::lineage::ForkFilter;
use {rtdb_value::{error::{Anomaly, Result}, coord::{Lsn, Version}, position::WireBasis as Basis}, rtdb_budget::kernel};
use uuid::Uuid;

use crate::PublishRecord;

const RECORD_HEADER: &[u8] = b"RTDBR\x02";

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Pin {
    pub id: Uuid,
    pub manifest: ObjectId,
    /// UTC microseconds. Expiry closes admission. Unpin records release of custody.
    pub until: Option<i64>,
}

/// The requested retention census and the ordered writer's lower time bound.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StorePurgeClock {
    pub census_micros: i64,
    pub lower_bound_micros: i64,
}

impl StorePurgeClock {
    pub fn covers_census(self) -> bool {
        (0..=self.lower_bound_micros.max(0)).contains(&self.census_micros)
    }
}

/// The fork a `Restored` record keeps the undone head in, and the name the control plane binds it to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeptFork {
    pub child: Uuid,
    pub name: String,
}

/// The persisted census snapshot digest for one shard, written before appending the record that installs it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PersistedCensus {
    pub shard: crate::log_record::shard::ShardId,
    pub digest: [u8; 32],
}

/// All fields measured in log positions are unsigned LSN values.
/// All wall-clock fields are UTC microseconds.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Record {
    /// One batch. Storage dependencies of the resolved transactions are enumerated in `objects`.
    Tx {
        payload: Vec<u8>,
        objects: Vec<ObjectId>,
    },
    /// Files a flush or a compaction added to one table's catalog, with each output's catalog descriptor.
    Publish(PublishRecord),
    /// A catalog root covering every position through `through`.
    RootPublish(kernel::RootPublish),
    /// Files garbage collection deleted.
    Removed {
        names: Vec<kernel::ObjectName>,
    },
    Pin(Pin),
    Unpin {
        id: Uuid,
    },
    /// Settles the timed transaction at version `tx`, a record of this stream.
    Settle {
        tx: Version,
    },
    /// Refuses the timed transaction at version `tx`, a record of this stream.
    Refuse {
        tx: Version,
    },
    /// Establishes the activation scope of a fresh immutable application history.
    Commissioned,
    /// Store versions are transaction versions in `since`'s database id (engine audit A13).
    StorePurgeFloor {
        since: Basis,
        keep_from: Version,
    },
    StorePurgeReclaim {
        since: Basis,
        keep_from: Version,
        clock: StorePurgeClock,
    },
    /// A sharing fork: the database id `child` starts from this database id's catalog root published at `at`, whose top
    /// page digest is `root`. `at` is the log position the root covers, its object name (engine audit A10).
    Fork {
        child: Uuid,
        at: Lsn,
        root: [u8; 32],
    },
    /// Drops the pin a `Fork` holds for `child`: the child has a registered root of its own, or has been disposed.
    ForkReleased {
        child: Uuid,
    },
    /// A created database's first record: binds its immutable database id, history id and birth writer epoch
    /// in its singleton birth batch's signed frame header.
    Created {
        database: Uuid,
        history: Uuid,
        writer_epoch: u64,
    },
    /// A fork child's first record: its basis is `parent`'s catalog root published at `at`, pinned by its digest `root`,
    /// read as of the parent's system time `cap`, in microseconds, when the fork is at a cut below the root.
    /// `at` is the log position the parent root covers; the child's own log starts right after it (engine audit A10).
    Forked {
        parent: Uuid,
        at: Lsn,
        root: [u8; 32],
        cap: Option<i64>,
        filter: Option<ForkFilter>,
    },
    /// No current file is a fork ancestor's under a cap at or below `at` any more: the child has rewritten every file
    /// its caps named, so its reads skip nothing more. `at` is a cap, a cut, so a version (engine audit A11), unlike a
    /// pinned root's `at`, the log position its `RootPublish` covers.
    ForkMaterialized {
        at: Version,
    },
    /// Holds this database's history from system time `time`, in microseconds, under `name` until `expires`.
    /// `after` is the feed cursor a feed hold was taken from, which identifies a repeat of it.
    /// `original_at` is the first record's version on renewal, including when this append witnesses the previous expiry.
    /// A feed cursor is a version (engine audit A14).
    HistoryPin {
        name: String,
        time: i64,
        expires: i64,
        after: Option<Version>,
        original_at: Option<Version>,
    },
    /// Drops the pin `name`.
    HistoryPinReleased {
        name: String,
    },
    /// Restores this database in place, at its head at position `at` whose root's top-page digest is `root`, to its
    /// batch at `position` at system time `cap`, in microseconds: every batch in `(position, at)` is undone and
    /// refuses `Undone`, and the log goes on. `kept` is the fork the record pins that root for, to keep the undone head
    /// under a name. `position` is the version of the batch restored to; `at` is the log position the head's root
    /// covers (engine audit A9). `previous_marker` names the immediately preceding `Restored` record's marker version,
    /// or `None` for the first restore after birth, so the restore chain walks back to `HeadEvidence.birth`.
    Restored {
        cap: i64,
        position: Version,
        at: Lsn,
        root: [u8; 32],
        kept: Option<KeptFork>,
        scope_change: Option<RestoreScopeChange>,
        previous_marker: Option<Version>,
        census: Vec<PersistedCensus>,
    },
    /// From here on, a reader needs format `version` or newer; an older reader stops at this record.
    FormatFloor {
        version: u64,
    },
    /// The pending receipt at `at` is armed by the entry at `ledger_at` and the masking mark observed after publishing it.
    /// `at` is the erase transaction's version (engine audit A12).
    EraseRecorded {
        at: Version,
        ledger_at: u64,
        masked_through: u64,
    },
    /// An erase job's keyring swap punctured objects for the erase at version `erase` in the line of `issuer`, this
    /// database or an ancestor of it: a cut below this record may have read a page that no longer opens. Masking.
    Punctured {
        issuer: Uuid,
        erase: Version,
    },
    /// Inherited erasure or custody revocation masks from ancestors that have taken effect on this database's fold
    /// and logical census, advancing its head version as an ordered erase effect. Masking.
    LineageMask {
        erases: Vec<([u8; 16], u64)>,
        revocations: Vec<([u8; 16], u64)>,
        census: Vec<PersistedCensus>,
    },
    /// From here on, compaction keeps the versions superseded within the last `micros` of system time in the current
    /// files.
    HistoryWindow {
        micros: u64,
    },
    CensusRegister {
        previous: u32,
        declaration: crate::census::CensusRegister,
        census: Vec<PersistedCensus>,
    },
    /// A flush cut froze the live rows through the transaction at version `through_tx` and the fold at the record before this one,
    /// the committed tip `T` the cut's root covers: later rows go to a new live segment, and the cut's `Publish` records
    /// and its `RootPublish` through `T` follow. `seal` is the cutting writer's committed seal over `T`, a batch end of
    /// its own segment, from which any later writer builds the root's checkpoint.
    FlushCut {
        through_tx: Version,
        seal: [u8; BATCH_SEAL_BYTES],
    },
    /// Carries nothing of its own. A writer appends it when no other append follows its newest within β, so that
    /// append's keeper-witnessed interval folds into a signed entry's header.
    Beacon,
    /// Each table's column sketches are dropped here, for the erases another database of the lineage issued at or
    /// below `through`: from this position every replica's catalog holds none of the sketches it held before.
    SketchesDropped {
        tables: Vec<DroppedSketches>,
    },
    /// A record kind reserved for a database of more than one stream, which a database of one stream never writes and
    /// refuses to replay.
    Shard(ShardRecord),
}

/// The bytes of a [`Record::FlushCut`]'s seal: Logkeeper's batch seal, `last ‖ previous_last ‖ previous ‖ chain ‖ commit ‖
/// signature`.
pub const BATCH_SEAL_BYTES: usize = 8 + 8 + 32 + 32 + 32 + 8 + 64;

impl Record {
    /// The `Publish` record of `publication`, whose outputs the descriptors `outputs` name, in order.
    pub fn publish(publication: &kernel::Publication, outputs: Vec<crate::log::proto::publication::File>) -> Result<Self> {
        PublishRecord::new(publication, outputs).map(Self::Publish)
    }

    /// The `Publish` record adding derived files to live tries: see `crate::derived_publication`.
    pub fn derived(table_oid: u32, base: Version,
        derivations: Vec<(kernel::ObjectName, Vec<crate::log::proto::publication::DerivedFile>)>) -> Result<Self>
    {
        crate::derived_publication(table_oid, base, derivations).map(Self::Publish)
    }

    pub fn permits_fresh_restore(&self) -> bool {
        matches!(self, Self::Commissioned)
    }

    /// Where the record's state lives once a database has more than one stream, derived from its kind alone: a
    /// keyed row or a definition every shard reads is global, and everything else belongs to its stream (SHARD-v1 §7).
    pub fn scope(&self) -> RecordScope {
        match self {
            // Rows, their catalog, their stores' purges and their writer's own terminals and beacons belong to the
            // stream that owns the rows.
            Self::Tx { .. } | Self::Publish(_) | Self::RootPublish(_) | Self::Removed { .. } | Self::FlushCut { .. }
            | Self::SketchesDropped { .. } | Self::Settle { .. } | Self::Refuse { .. } | Self::StorePurgeFloor { .. }
            | Self::StorePurgeReclaim { .. } | Self::Beacon => RecordScope::Stream,
            // Retention (object pins, history pins, the window), the lineage, the format floor, restores, the erase
            // ledger and masking are database-wide.
            Self::Pin(_) | Self::Unpin { .. } | Self::HistoryPin { .. } | Self::HistoryPinReleased { .. }
            | Self::HistoryWindow { .. } | Self::CensusRegister { .. } | Self::Commissioned | Self::Created { .. } | Self::Fork { .. } | Self::ForkReleased { .. }
            | Self::Forked { .. } | Self::ForkMaterialized { .. } | Self::Restored { .. } | Self::FormatFloor { .. }
            | Self::EraseRecorded { .. } | Self::Punctured { .. } | Self::LineageMask { .. } => RecordScope::Global,
            Self::Shard(record) => record.scope(),
        }
    }
}

impl Record {
    pub fn encode(&self) -> Result<Vec<u8>> {
        let wire = wire::Record::try_from(self)?;
        Ok(encode(RECORD_HEADER, wire))
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        decode::<wire::Record>(RECORD_HEADER, bytes)?.try_into()
    }
}

fn encode(header: &[u8], wire: impl Message) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(header.len() + wire.encoded_len());
    bytes.extend_from_slice(header);
    wire.encode_raw(&mut bytes);
    bytes
}

fn decode<T: Message + Default>(header: &[u8], bytes: &[u8]) -> Result<T> {
    let payload = bytes
        .strip_prefix(header)
        .ok_or_else(|| invalid("Unknown log format or version"))?;
    T::decode(payload).map_err(|err| invalid(err.to_string()))
}

fn require_kind(id: ObjectId, kind: ObjectKind) -> Result<ObjectId> {
    if id.kind != kind {
        return Err(invalid("Unexpected storage object kind"));
    }
    Ok(id)
}

pub(crate) fn invalid(message: impl Into<String>) -> Anomaly {
    Anomaly::fault("rtdb.format/invalid-log-envelope", message)
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod fuzz;

pub mod restore;

pub mod shard;
