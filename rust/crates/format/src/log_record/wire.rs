use prost::{Message, Oneof};
use crate::log_record::restore::{DeclaredLossBasis, RestoreCutProof, RestoreScopeChange, RestoredCutSeal};
use rtdb_value::{error::{Anomaly, Result}, coord::{Lsn, Version}, position::WireBasis as Basis};
use uuid::Uuid;

use super::{ObjectKind, invalid, require_kind};
use crate::fork_filter::WireForkFilter;
use crate::log::proto;

mod shard;

#[derive(Message)]
pub(super) struct Record {
    // Exactly the tags of `Kind`'s variants: prost decodes only the tags listed here into the oneof, and panics on a
    // listed tag no variant has. The tags left out belonged to removed records and stay unused.
    #[prost(oneof = "Kind", tags = "1, 4, 5, 7, 8, 14, 15, 16, 21, 22, 23, 24, 26, 28, 29, 31, 32, 33, 34, 36, 37, 38, 39, 42, 43, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55")]
    kind: Option<Kind>,
}

#[derive(Oneof)]
enum Kind {
    #[prost(message, tag = "1")]
    Tx(Tx),
    #[prost(message, tag = "4")]
    Pin(Pin),
    #[prost(message, tag = "5")]
    Unpin(Unpin),
    #[prost(message, tag = "7")]
    Settle(TimedDecision),
    #[prost(message, tag = "8")]
    Refuse(TimedDecision),
    #[prost(message, tag = "14")]
    Commissioned(Commissioned),
    #[prost(message, tag = "15")]
    StorePurgeFloor(StorePurgeFloor),
    #[prost(message, tag = "16")]
    StorePurgeReclaim(StorePurgeReclaim),
    #[prost(message, tag = "21")]
    Publish(proto::Publication),
    #[prost(message, tag = "22")]
    RootPublish(proto::CheckpointPublish),
    #[prost(message, tag = "23")]
    Removed(proto::Removed),
    #[prost(message, tag = "24")]
    Fork(Fork),
    #[prost(message, tag = "26")]
    FormatFloor(FormatFloor),
    #[prost(message, tag = "28")]
    HistoryWindow(HistoryWindow),
    #[prost(message, tag = "29")]
    ForkReleased(ForkReleased),
    #[prost(message, tag = "31")]
    FlushCut(FlushCut),
    #[prost(message, tag = "32")]
    ForkMaterialized(ForkMaterialized),
    #[prost(message, tag = "33")]
    HistoryPin(HistoryPin),
    #[prost(message, tag = "34")]
    HistoryPinReleased(HistoryPinReleased),
    #[prost(message, tag = "55")]
    Restored(Restored),
    #[prost(message, tag = "42")]
    Forked(Forked),
    #[prost(message, tag = "36")]
    Beacon(Beacon),
    #[prost(message, tag = "37")]
    EraseRecorded(EraseRecorded),
    #[prost(message, tag = "38")]
    SketchesDropped(SketchesDropped),
    #[prost(message, tag = "39")]
    Punctured(Punctured),
    // The record kinds SHARD-v1 reserves for a database of more than one stream.
    #[prost(message, tag = "43")]
    Slot(shard::Slot),
    #[prost(message, tag = "44")]
    ShardSettle(shard::ShardSettle),
    #[prost(message, tag = "45")]
    Apply(shard::Apply),
    #[prost(message, tag = "46")]
    Void(shard::Void),
    #[prost(message, tag = "47")]
    Place(shard::Place),
    #[prost(message, tag = "48")]
    Adopted(shard::Adopted),
    #[prost(message, tag = "49")]
    Prepare(shard::ShardDatabase),
    #[prost(message, tag = "50")]
    Stream(shard::ShardDatabase),
    #[prost(message, tag = "51")]
    VersionLease(shard::VersionLease),
    #[prost(message, tag = "52")]
    Created(Created),
    #[prost(message, tag = "53")]
    CensusRegister(CensusRegister),
    #[prost(message, tag = "54")]
    LineageMask(LineageMask),
}

#[derive(Message)]
struct LineageMask {
    #[prost(message, repeated, tag = "1")]
    erases: Vec<LineageMaskEntry>,
    #[prost(message, repeated, tag = "2")]
    revocations: Vec<LineageMaskEntry>,
    #[prost(message, repeated, tag = "3")]
    census: Vec<PersistedCensus>,
}

#[derive(Message)]
struct LineageMaskEntry {
    #[prost(bytes = "vec", tag = "1")]
    database_id: Vec<u8>,
    #[prost(uint64, tag = "2")]
    position: u64,
}

#[derive(Message)]
struct CensusRegister {
    #[prost(uint32, tag = "1")]
    previous: u32,
    #[prost(uint32, tag = "2")]
    version: u32,
    #[prost(message, repeated, tag = "3")]
    groups: Vec<CensusGroup>,
    #[prost(message, repeated, tag = "4")]
    census: Vec<PersistedCensus>,
    #[prost(message, repeated, tag = "5")]
    counters: Vec<CensusCounter>,
}

#[derive(Message)]
struct PersistedCensus {
    #[prost(uint32, tag = "1")]
    shard: u32,
    #[prost(bytes = "vec", tag = "2")]
    digest: Vec<u8>,
}

#[derive(Message)]
struct CensusGroup {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(bytes = "vec", tag = "2")]
    prefix: Vec<u8>,
}

#[derive(Message)]
struct CensusCounter {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(string, tag = "2")]
    schema: String,
    #[prost(string, tag = "3")]
    table: String,
    #[prost(bytes = "vec", tag = "4")]
    key: Vec<u8>,
    #[prost(string, tag = "5")]
    field: String,
}

#[derive(Message)]
struct Punctured {
    #[prost(bytes = "vec", tag = "1")]
    issuer: Vec<u8>,
    #[prost(uint64, tag = "2")]
    erase: u64,
}

#[derive(Message)]
struct SketchesDropped {
    #[prost(message, repeated, tag = "1")]
    tables: Vec<DroppedSketches>,
}

#[derive(Message)]
struct DroppedSketches {
    #[prost(uint32, tag = "1")]
    oid: u32,
    #[prost(int64, tag = "2")]
    through: i64,
}

#[derive(Message)]
struct EraseRecorded {
    #[prost(uint64, tag = "1")]
    at: u64,
    #[prost(uint64, optional, tag = "2")]
    ledger_at: Option<u64>,
    #[prost(uint64, optional, tag = "3")]
    masked_through: Option<u64>,
}

#[derive(Message)]
struct Restored {
    #[prost(int64, tag = "1")]
    cap: i64,
    #[prost(uint64, tag = "2")]
    position: u64,
    #[prost(uint64, tag = "3")]
    at: u64,
    #[prost(bytes, tag = "4")]
    root: Vec<u8>,
    #[prost(bytes, tag = "5")]
    kept: Vec<u8>,
    #[prost(string, tag = "6")]
    kept_name: String,
    #[prost(message, optional, tag = "7")]
    scope_change: Option<RestoreScope>,
    #[prost(message, repeated, tag = "8")]
    census: Vec<PersistedCensus>,
    #[prost(uint64, optional, tag = "9")]
    previous_marker: Option<u64>,
}

#[derive(Message)]
struct RestoreScope {
    #[prost(bytes, tag = "1")]
    database: Vec<u8>,
    #[prost(bytes, tag = "2")]
    retry_digest: Vec<u8>,
    #[prost(uint64, tag = "3")]
    predecessor_epoch: u64,
    #[prost(uint64, tag = "4")]
    successor_epoch: u64,
    #[prost(string, tag = "5")]
    pool: String,
    #[prost(string, tag = "6")]
    cell: String,
    #[prost(int64, optional, tag = "7")]
    cut_time_micros: Option<i64>,
    #[prost(bytes, optional, tag = "9")]
    kept_database: Option<Vec<u8>>,
    #[prost(oneof = "RestoreProof", tags = "8, 10, 11, 12")]
    proof: Option<RestoreProof>,
}

#[derive(Oneof)]
enum RestoreProof {
    #[prost(message, tag = "8")]
    Exact(RestoreSeal),
    #[prost(bytes, tag = "10")]
    ForkBirth(Vec<u8>),
    #[prost(message, tag = "11")]
    DeclaredLoss(RestoreLoss),
    #[prost(message, tag = "12")]
    Genesis(RestoreGenesis),
}

#[derive(Message)]
struct RestoreGenesis {}

#[derive(Message)]
struct RestoreLoss {
    #[prost(bytes, tag = "1")]
    predecessor: Vec<u8>,
    #[prost(bytes, tag = "2")]
    basis: Vec<u8>,
}

#[derive(Message)]
struct RestoreSeal {
    #[prost(bytes, tag = "1")]
    frame_digest: Vec<u8>,
    #[prost(bytes, tag = "2")]
    sealed: Vec<u8>,
}

impl From<&RestoreScopeChange> for RestoreScope {
    fn from(scope: &RestoreScopeChange) -> Self {
        Self {
            database: scope.database.to_vec(),
            retry_digest: scope.retry_digest.to_vec(),
            predecessor_epoch: scope.predecessor_epoch,
            successor_epoch: scope.successor_epoch,
            pool: scope.pool.clone(),
            cell: scope.cell.clone(),
            cut_time_micros: scope.cut_time_micros,
            proof: scope.proof.as_ref().map(|proof| match proof {
                RestoreCutProof::Genesis => RestoreProof::Genesis(RestoreGenesis {}),
                RestoreCutProof::Exact(seal) => RestoreProof::Exact(RestoreSeal {
                    frame_digest: seal.frame_digest.to_vec(), sealed: seal.sealed.clone(),
                }),
                RestoreCutProof::ForkBirth(birth) => RestoreProof::ForkBirth(birth.clone()),
                RestoreCutProof::DeclaredLoss(loss) => RestoreProof::DeclaredLoss(RestoreLoss {
                    predecessor: loss.predecessor.to_vec(), basis: loss.basis.clone(),
                }),
            }),
            kept_database: scope.kept_database.map(|database| database.to_vec()),
        }
    }
}

impl TryFrom<RestoreScope> for RestoreScopeChange {
    type Error = Anomaly;

    fn try_from(scope: RestoreScope) -> Result<Self> {
        let malformed = || invalid("A restore has an invalid scope or receipt");
        if scope.predecessor_epoch == 0 || scope.successor_epoch <= scope.predecessor_epoch
            || scope.pool.is_empty() || scope.cell.is_empty()
        {
            return Err(malformed());
        }
        let proof = match scope.proof.ok_or_else(malformed)? {
            RestoreProof::Genesis(_) => RestoreCutProof::Genesis,
            RestoreProof::Exact(seal) => RestoreCutProof::Exact(RestoredCutSeal {
                frame_digest: seal.frame_digest.try_into().map_err(|_| malformed())?, sealed: seal.sealed,
            }),
            RestoreProof::ForkBirth(birth) => RestoreCutProof::ForkBirth(birth),
            RestoreProof::DeclaredLoss(loss) => RestoreCutProof::DeclaredLoss(DeclaredLossBasis {
                predecessor: loss.predecessor.try_into().map_err(|_| malformed())?, basis: loss.basis,
            }),
        };
        Ok(Self {
            database: scope.database.try_into().map_err(|_| malformed())?,
            retry_digest: scope.retry_digest.try_into().map_err(|_| malformed())?,
            predecessor_epoch: scope.predecessor_epoch,
            successor_epoch: scope.successor_epoch,
            pool: scope.pool,
            cell: scope.cell,
            cut_time_micros: scope.cut_time_micros,
            proof: Some(proof),
            kept_database: scope.kept_database.map(|database| database.try_into().map_err(|_| malformed())).transpose()?,
        })
    }
}

#[derive(Message)]
struct HistoryPin {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(int64, tag = "2")]
    time: i64,
    #[prost(int64, tag = "3")]
    expires: i64,
    #[prost(uint64, optional, tag = "4")]
    after: Option<u64>,
    #[prost(uint64, optional, tag = "5")]
    original_at: Option<u64>,
}

#[derive(Message)]
struct HistoryPinReleased {
    #[prost(string, tag = "1")]
    name: String,
}

#[derive(Message)]
struct ForkMaterialized {
    #[prost(uint64, tag = "1")]
    at: u64,
}

#[derive(Message)]
struct Beacon {}

#[derive(Message)]
struct FlushCut {
    #[prost(uint64, tag = "1")]
    tx_lsn: u64,
    #[prost(bytes = "vec", tag = "2")]
    seal: Vec<u8>,
}


#[derive(Message)]
struct HistoryWindow {
    #[prost(uint64, tag = "1")]
    micros: u64,
}

#[derive(Message)]
struct ForkReleased {
    #[prost(bytes, tag = "1")]
    child: Vec<u8>,
}

#[derive(Message)]
struct FormatFloor {
    #[prost(uint64, tag = "1")]
    version: u64,
}

#[derive(Message)]
struct Fork {
    #[prost(bytes, tag = "1")]
    database_id: Vec<u8>,
    #[prost(uint64, tag = "2")]
    at: u64,
    #[prost(bytes, tag = "3")]
    root: Vec<u8>,
}

#[derive(Message)]
struct Forked {
    #[prost(bytes, tag = "1")]
    parent: Vec<u8>,
    #[prost(uint64, tag = "2")]
    at: u64,
    #[prost(bytes, tag = "3")]
    root: Vec<u8>,
    #[prost(int64, optional, tag = "4")]
    cap: Option<i64>,
    #[prost(message, optional, tag = "5")]
    filter: Option<WireForkFilter>,
}

#[derive(Message)]
struct Created {
    #[prost(bytes = "vec", tag = "1")]
    database: Vec<u8>,
    #[prost(bytes = "vec", tag = "2")]
    history: Vec<u8>,
    #[prost(uint64, tag = "3")]
    writer_epoch: u64,
}

#[derive(Message)]
struct Commissioned {}

#[derive(Message)]
struct Tx {
    #[prost(bytes, tag = "1")]
    payload: Vec<u8>,
    #[prost(string, repeated, tag = "2")]
    objects: Vec<String>,
}

#[derive(Message)]
struct Pin {
    #[prost(bytes, tag = "1")]
    id: Vec<u8>,
    #[prost(string, tag = "2")]
    manifest: String,
    #[prost(sint64, optional, tag = "3")]
    until: Option<i64>,
}

#[derive(Message)]
struct Unpin {
    #[prost(bytes, tag = "1")]
    id: Vec<u8>,
}

#[derive(Message)]
struct StorePurgeFloor {
    #[prost(bytes, tag = "1")]
    since: Vec<u8>,
    #[prost(uint64, tag = "2")]
    keep_from: u64,
}

#[derive(Message)]
struct StorePurgeReclaim {
    #[prost(bytes, tag = "1")]
    since: Vec<u8>,
    #[prost(uint64, tag = "2")]
    keep_from: u64,
    #[prost(sint64, optional, tag = "3")]
    census_micros: Option<i64>,
    #[prost(sint64, optional, tag = "4")]
    lower_bound_micros: Option<i64>,
}

#[derive(Message)]
struct TimedDecision {
    #[prost(uint64, tag = "1")]
    tx_lsn: u64,
}

impl TryFrom<&super::Record> for Record {
    type Error = Anomaly;

    fn try_from(record: &super::Record) -> Result<Self> {
        use super::Record::*;
        let kind = match record {
            Tx { payload, objects } => Kind::Tx(self::Tx {
                payload: payload.clone(),
                objects: objects.iter().map(ToString::to_string).collect(),
            }),
            Publish(record) => {
                record.check_planned()?;
                Kind::Publish(record.into())
            }
            RootPublish(root_publish) => Kind::RootPublish(root_publish.clone().try_into()?),
            Removed { names } => Kind::Removed(proto::Removed {
                names: names.iter().copied().map(Into::into).collect(),
            }),
            Pin(pin) => Kind::Pin(pin.try_into()?),
            Unpin { id } => Kind::Unpin(self::Unpin {
                id: id.as_bytes().to_vec(),
            }),
            Settle { tx } => Kind::Settle(TimedDecision { tx_lsn: tx.0 }),
            Refuse { tx } => Kind::Refuse(TimedDecision { tx_lsn: tx.0 }),
            Commissioned => Kind::Commissioned(self::Commissioned {}),
            Created { database, history, writer_epoch } => {
                if database.is_nil() || history.is_nil() || *writer_epoch == 0 {
                    return Err(invalid("A created birth record names a nonzero database, history and writer epoch"));
                }
                Kind::Created(self::Created {
                    database: database.as_bytes().to_vec(),
                    history: history.as_bytes().to_vec(),
                    writer_epoch: *writer_epoch,
                })
            }
            StorePurgeFloor { since, keep_from } => Kind::StorePurgeFloor(self::StorePurgeFloor {
                since: since.to_bytes().to_vec(),
                keep_from: keep_from.0,
            }),
            StorePurgeReclaim { since, keep_from, clock } => {
                if !clock.covers_census() {
                    return Err(invalid("The Store purge census is ahead of its lower clock bound"));
                }
                Kind::StorePurgeReclaim(self::StorePurgeReclaim {
                    since: since.to_bytes().to_vec(), keep_from: keep_from.0,
                    census_micros: Some(clock.census_micros), lower_bound_micros: Some(clock.lower_bound_micros),
                })
            },
            Fork { child, at, root } => Kind::Fork(self::Fork { database_id: child.as_bytes().to_vec(), at: at.0, root: root.to_vec() }),
            ForkReleased { child } => Kind::ForkReleased(self::ForkReleased { child: child.as_bytes().to_vec() }),
            Forked { parent, at, root, cap, filter } => Kind::Forked(self::Forked {
                parent: parent.as_bytes().to_vec(), at: at.0, root: root.to_vec(), cap: *cap,
                filter: filter.as_ref().map(WireForkFilter::try_from).transpose()?,
            }),
            ForkMaterialized { at } => Kind::ForkMaterialized(self::ForkMaterialized { at: at.0 }),
            HistoryPin { name, time, expires, after, original_at } => Kind::HistoryPin(self::HistoryPin {
                name: name.clone(), time: *time, expires: *expires, after: after.map(|after| after.0),
                original_at: original_at.map(|at| at.0),
            }),
            HistoryPinReleased { name } => Kind::HistoryPinReleased(self::HistoryPinReleased { name: name.clone() }),
            Restored { cap, position, at, root, kept, scope_change, previous_marker, census } => {
                if previous_marker.is_some_and(|marker| marker.0 == 0) {
                    return Err(invalid("A restore predecessor marker must be nonzero"));
                }
                Kind::Restored(self::Restored {
                    cap: *cap, position: position.0, at: at.0, root: root.to_vec(),
                    kept: kept.as_ref().map_or_else(Vec::new, |kept| kept.child.as_bytes().to_vec()),
                    kept_name: kept.as_ref().map_or_else(String::new, |kept| kept.name.clone()),
                    scope_change: scope_change.as_ref().map(RestoreScope::from),
                    census: encode_census(census)?,
                    previous_marker: previous_marker.map(|marker| marker.0),
                })
            }
            FormatFloor { version } => Kind::FormatFloor(self::FormatFloor { version: *version }),
            HistoryWindow { micros } => Kind::HistoryWindow(self::HistoryWindow { micros: *micros }),
            CensusRegister { previous, declaration, census } => Kind::CensusRegister(self::CensusRegister {
                previous: *previous,
                version: declaration.version(),
                groups: declaration.groups().iter().map(|group| CensusGroup {
                    name: group.name.clone(), prefix: group.prefix.clone(),
                }).collect(),
                census: encode_census(census)?,
                counters: declaration.counters().iter().map(|counter| CensusCounter {
                    name: counter.name.clone(), schema: counter.table.schema.clone(), table: counter.table.table.clone(),
                    key: counter.key.clone(), field: counter.field.clone(),
                }).collect(),
            }),
            FlushCut { through_tx, seal } => Kind::FlushCut(self::FlushCut { tx_lsn: through_tx.0, seal: seal.to_vec() }),
            Beacon => Kind::Beacon(self::Beacon {}),
            EraseRecorded { at, ledger_at, masked_through } => Kind::EraseRecorded(self::EraseRecorded {
                at: at.0, ledger_at: Some(*ledger_at), masked_through: Some(*masked_through),
            }),
            Punctured { issuer, erase } => Kind::Punctured(self::Punctured { issuer: issuer.as_bytes().to_vec(), erase: erase.0 }),
            LineageMask { erases, revocations, census } => Kind::LineageMask(self::LineageMask {
                erases: erases.iter().map(|(database_id, position)| LineageMaskEntry {
                    database_id: database_id.to_vec(), position: *position,
                }).collect(),
                revocations: revocations.iter().map(|(database_id, position)| LineageMaskEntry {
                    database_id: database_id.to_vec(), position: *position,
                }).collect(),
                census: encode_census(census)?,
            }),
            SketchesDropped { tables } => Kind::SketchesDropped(self::SketchesDropped {
                tables: tables.iter().map(|table| self::DroppedSketches { oid: table.oid, through: table.through }).collect(),
            }),
            Shard(record) => shard::encode(record),
        };
        Ok(Self { kind: Some(kind) })
    }
}

impl TryFrom<Record> for super::Record {
    type Error = Anomaly;

    fn try_from(record: Record) -> Result<Self> {
        Ok(
            match record
                .kind
                .ok_or_else(|| invalid("Log record has no recognised kind"))?
            {
                Kind::Tx(tx) => Self::Tx {
                    payload: tx.payload,
                    objects: tx
                        .objects
                        .iter()
                        .map(|key| key.parse())
                        .collect::<Result<_>>()?,
                },
                Kind::Publish(publication) => {
                    let record: crate::PublishRecord = publication.try_into()?;
                    record.check_planned()?;
                    Self::Publish(record)
                }
                Kind::RootPublish(root_publish) => Self::RootPublish(root_publish.try_into()?),
                Kind::Removed(removed) => Self::Removed {
                    names: rtdb_budget::kernel::Removed::try_from(removed)?.names,
                },
                Kind::Pin(pin) => Self::Pin(pin.try_into()?),
                Kind::Unpin(unpin) => Self::Unpin {
                    id: uuid(&unpin.id)?,
                },
                Kind::Settle(decision) => Self::Settle {
                    tx: Version(decision.tx_lsn),
                },
                Kind::Refuse(decision) => Self::Refuse {
                    tx: Version(decision.tx_lsn),
                },
                Kind::Commissioned(_) => Self::Commissioned,
                Kind::Created(created) => {
                    let database = uuid(&created.database)?;
                    let history = uuid(&created.history)?;
                    if database.is_nil() || history.is_nil() || created.writer_epoch == 0 {
                        return Err(invalid("A created birth record names a nonzero database, history and writer epoch"));
                    }
                    Self::Created { database, history, writer_epoch: created.writer_epoch }
                }
                Kind::StorePurgeFloor(floor) => Self::StorePurgeFloor {
                    since: Basis::from_bytes(&floor.since)
                        .map_err(|_| invalid("The store purge floor has an invalid basis"))?,
                    keep_from: Version(floor.keep_from),
                },
                Kind::StorePurgeReclaim(floor) => {
                    let clock = super::StorePurgeClock {
                        census_micros: floor.census_micros.ok_or_else(|| invalid("A Store purge records its census clock"))?,
                        lower_bound_micros: floor.lower_bound_micros.ok_or_else(|| invalid("A Store purge records its lower clock bound"))?,
                    };
                    if !clock.covers_census() {
                        return Err(invalid("The Store purge census is ahead of its lower clock bound"));
                    }
                    Self::StorePurgeReclaim {
                        since: Basis::from_bytes(&floor.since)
                            .map_err(|_| invalid("The store purge floor has an invalid basis"))?,
                        keep_from: Version(floor.keep_from), clock,
                    }
                },
                Kind::Fork(fork) => Self::Fork {
                    child: uuid(&fork.database_id)?, at: Lsn(fork.at),
                    root: fork.root.try_into().map_err(|_| invalid("A fork root digest has 32 bytes"))?,
                },
                Kind::ForkReleased(released) => Self::ForkReleased { child: uuid(&released.child)? },
                Kind::Forked(fork) => Self::Forked {
                    parent: uuid(&fork.parent)?, at: Lsn(fork.at),
                    root: fork.root.try_into().map_err(|_| invalid("A fork root digest has 32 bytes"))?, cap: fork.cap,
                    filter: fork.filter.map(TryInto::try_into).transpose()?,
                },
                Kind::ForkMaterialized(materialized) => Self::ForkMaterialized { at: Version(materialized.at) },
                Kind::HistoryPin(pin) => Self::HistoryPin {
                    name: pin.name, time: pin.time, expires: pin.expires, after: pin.after.map(Version),
                    original_at: pin.original_at.map(Version),
                },
                Kind::HistoryPinReleased(released) => Self::HistoryPinReleased { name: released.name },
                Kind::Restored(restored) => {
                    if restored.previous_marker == Some(0) {
                        return Err(invalid("A restore predecessor marker must be nonzero"));
                    }
                    Self::Restored {
                        cap: restored.cap, position: Version(restored.position), at: Lsn(restored.at),
                        scope_change: restored.scope_change.map(RestoreScopeChange::try_from).transpose()?,
                        root: restored.root.try_into().map_err(|_| invalid("A restored root digest has 32 bytes"))?,
                        kept: match (restored.kept.is_empty(), restored.kept_name.is_empty()) {
                            (true, true) => None,
                            (false, false) => Some(super::KeptFork { child: uuid(&restored.kept)?, name: restored.kept_name }),
                            _ => return Err(invalid("A kept fork has both a child and a name")),
                        },
                        previous_marker: restored.previous_marker.map(Version),
                        census: decode_census(restored.census)?,
                    }
                }
                Kind::FormatFloor(floor) => Self::FormatFloor { version: floor.version },
                Kind::HistoryWindow(window) => Self::HistoryWindow { micros: window.micros },
                Kind::CensusRegister(register) => Self::CensusRegister {
                    previous: register.previous,
                    declaration: crate::census::CensusRegister::with_counters(
                        register.version,
                        register.groups.into_iter().map(|group| crate::census::CensusGroup {
                            name: group.name, prefix: group.prefix,
                        }).collect(),
                        register.counters.into_iter().map(|counter| crate::census::CensusCounter {
                            name: counter.name, table: rtdb_value::id::TableRef::new(counter.schema, counter.table),
                            key: counter.key, field: counter.field,
                        }).collect(),
                    )?,
                    census: decode_census(register.census)?,
                },
                Kind::FlushCut(cut) => Self::FlushCut {
                    through_tx: Version(cut.tx_lsn),
                    seal: cut.seal.try_into().map_err(|_| invalid("A flush cut's seal has a batch seal's bytes"))?,
                },
                Kind::Beacon(_) => Self::Beacon,
                Kind::EraseRecorded(recorded) => Self::EraseRecorded {
                    at: Version(recorded.at),
                    ledger_at: recorded.ledger_at.ok_or_else(|| invalid("An erase acknowledgement names its ledger entry"))?,
                    masked_through: recorded.masked_through.ok_or_else(|| invalid("An erase acknowledgement carries its observed masking mark"))?,
                },
                Kind::Punctured(punctured) => Self::Punctured {
                    issuer: Uuid::from_slice(&punctured.issuer).map_err(|_| invalid("A puncture names its issuer by 16 bytes"))?,
                    erase: Version(punctured.erase),
                },
                Kind::LineageMask(mask) => {
                    if mask.erases.is_empty() && mask.revocations.is_empty() {
                        return Err(invalid("A lineage mask names at least one ancestor erase or revocation"));
                    }
                    let decode_entry = |entry: LineageMaskEntry| -> Result<([u8; 16], u64)> {
                        let database_id: [u8; 16] = entry.database_id.try_into()
                            .map_err(|_| invalid("A lineage mask names its ancestor by 16 bytes"))?;
                        Ok((database_id, entry.position))
                    };
                    Self::LineageMask {
                        erases: mask.erases.into_iter().map(decode_entry).collect::<Result<_>>()?,
                        revocations: mask.revocations.into_iter().map(decode_entry).collect::<Result<_>>()?,
                        census: decode_census(mask.census)?,
                    }
                }
                Kind::SketchesDropped(dropped) => {
                    if dropped.tables.is_empty() {
                        return Err(invalid("A sketch drop names no table"));
                    }
                    Self::SketchesDropped {
                        tables: dropped.tables.into_iter().map(|table| crate::catalog::entry::DroppedSketches { oid: table.oid, through: table.through }).collect(),
                    }
                }
                Kind::Slot(slot) => Self::Shard(shard::slot(slot)?),
                Kind::ShardSettle(settle) => Self::Shard(shard::settle(settle)?),
                Kind::Apply(apply) => Self::Shard(shard::apply(apply)),
                Kind::Void(void) => Self::Shard(shard::void(void)),
                Kind::Place(place) => Self::Shard(shard::placed(place)?),
                Kind::Adopted(adopted) => Self::Shard(shard::adopted(adopted)?),
                Kind::Prepare(prepare) => Self::Shard(shard::prepare(prepare)?),
                Kind::Stream(stream) => Self::Shard(shard::stream(stream)?),
                Kind::VersionLease(lease) => Self::Shard(shard::lease(lease)),
            },
        )
    }
}

impl TryFrom<&super::Pin> for Pin {
    type Error = Anomaly;

    fn try_from(pin: &super::Pin) -> Result<Self> {
        Ok(Self {
            id: pin.id.as_bytes().to_vec(),
            manifest: require_kind(pin.manifest, ObjectKind::Manifest)?.to_string(),
            until: pin.until,
        })
    }
}

impl TryFrom<Pin> for super::Pin {
    type Error = Anomaly;

    fn try_from(pin: Pin) -> Result<Self> {
        Ok(Self {
            id: uuid(&pin.id)?,
            manifest: require_kind(pin.manifest.parse()?, ObjectKind::Manifest)?,
            until: pin.until,
        })
    }
}

fn uuid(bytes: &[u8]) -> Result<Uuid> {
    Uuid::from_slice(bytes).map_err(|err| invalid(err.to_string()))
}

fn encode_census(census: &[super::PersistedCensus]) -> Result<Vec<PersistedCensus>> {
    if census.is_empty() {
        return Err(invalid("A census-changing record carries its persisted census snapshots"));
    }
    let mut seen = std::collections::BTreeSet::new();
    let mut encoded = Vec::with_capacity(census.len());
    for entry in census {
        if !seen.insert(entry.shard) {
            return Err(invalid("A record names a shard's persisted census more than once"));
        }
        encoded.push(PersistedCensus { shard: entry.shard.0, digest: entry.digest.to_vec() });
    }
    Ok(encoded)
}

fn decode_census(census: Vec<PersistedCensus>) -> Result<Vec<super::PersistedCensus>> {
    if census.is_empty() {
        return Err(invalid("A census-changing record carries its persisted census snapshots"));
    }
    let mut seen = std::collections::BTreeSet::new();
    let mut decoded = Vec::with_capacity(census.len());
    for entry in census {
        let shard = crate::log_record::shard::ShardId(entry.shard);
        if !seen.insert(shard) {
            return Err(invalid("A record names a shard's persisted census more than once"));
        }
        let digest = entry.digest.try_into().map_err(|_| invalid("A persisted census digest has 32 bytes"))?;
        decoded.push(super::PersistedCensus { shard, digest });
    }
    Ok(decoded)
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::encoding::{DecodeContext, WireType, encode_key, encode_varint};

    fn field(tag: u32) -> Vec<u8> {
        let mut bytes = Vec::new();
        encode_key(tag, WireType::LengthDelimited, &mut bytes);
        encode_varint(0, &mut bytes);
        bytes
    }

    #[test]
    fn the_envelope_decodes_into_its_oneof_exactly_the_tags_of_kinds_variants() {
        // prost's generated `Kind::merge` panics on a tag no variant has, so it names the variants' tags.
        let variants: Vec<u32> = (1..=128)
            .filter(|&tag| {
                std::panic::catch_unwind(|| {
                    let mut kind = None;
                    Kind::merge(&mut kind, tag, WireType::LengthDelimited, &mut &[0u8][..], DecodeContext::default())
                }).is_ok()
            })
            .collect();
        assert!(variants.contains(&1), "{variants:?}");
        for tag in 1..=128 {
            let decoded = std::panic::catch_unwind(|| Record::decode(&field(tag)[..]))
                .unwrap_or_else(|_| panic!("the envelope lists tag {tag}, which no variant has"))
                .unwrap();
            assert_eq!(decoded.kind.is_some(), variants.contains(&tag), "tag {tag}");
        }
    }
}
