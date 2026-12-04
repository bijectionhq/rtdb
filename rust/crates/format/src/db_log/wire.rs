use prost::{Message, Oneof};
use rtdb_types::applied_cut::{RestoreScopeChange, RestoredCutSeal};
use rtdb_types::{Anomaly, Result, rtdb_v1::Basis};
use uuid::Uuid;

use super::{ObjectKind, invalid, require_kind};
use crate::log::proto;

#[derive(Message)]
pub(super) struct Record {
    // Exactly the tags of `Kind`'s variants: prost decodes only the tags listed here into the oneof, and panics on a
    // listed tag no variant has. The tags left out belonged to removed records and stay unused.
    #[prost(oneof = "Kind", tags = "1, 4, 5, 7, 8, 14, 15, 16, 17, 21, 22, 23, 24, 25, 26, 28, 29, 31, 32, 33, 34, 36, 37, 38, 39, 41")]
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
    #[prost(message, tag = "17")]
    StoreHold(StoreHold),
    #[prost(message, tag = "21")]
    Publish(proto::Publication),
    #[prost(message, tag = "22")]
    RootPublish(proto::CheckpointPublish),
    #[prost(message, tag = "23")]
    Removed(proto::Removed),
    #[prost(message, tag = "24")]
    Fork(Fork),
    #[prost(message, tag = "25")]
    Forked(Fork),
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
    #[prost(message, tag = "41")]
    Restored(Restored),
    #[prost(message, tag = "36")]
    Beacon(Beacon),
    #[prost(message, tag = "37")]
    EraseRecorded(EraseRecorded),
    #[prost(message, tag = "38")]
    SketchesDropped(SketchesDropped),
    #[prost(message, tag = "39")]
    Punctured(Punctured),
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
    #[prost(message, optional, tag = "8")]
    exact_cut: Option<RestoreSeal>,
    #[prost(bytes, optional, tag = "9")]
    kept_database: Option<Vec<u8>>,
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
            exact_cut: scope.exact_cut.as_ref().map(|seal| RestoreSeal {
                frame_digest: seal.frame_digest.to_vec(), sealed: seal.sealed.clone(),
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
        Ok(Self {
            database: scope.database.try_into().map_err(|_| malformed())?,
            retry_digest: scope.retry_digest.try_into().map_err(|_| malformed())?,
            predecessor_epoch: scope.predecessor_epoch,
            successor_epoch: scope.successor_epoch,
            pool: scope.pool,
            cell: scope.cell,
            cut_time_micros: scope.cut_time_micros,
            exact_cut: scope.exact_cut.map(|seal| {
                seal.frame_digest.try_into().map(|frame_digest| RestoredCutSeal { frame_digest, sealed: seal.sealed })
                    .map_err(|_| malformed())
            }).transpose()?,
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

/// `Fork` names the child in `database id`, `Forked` the parent and, for a fork at a cut below the root, its cap.
#[derive(Message)]
struct Fork {
    #[prost(bytes, tag = "1")]
    database_id: Vec<u8>,
    #[prost(uint64, tag = "2")]
    at: u64,
    #[prost(bytes, tag = "3")]
    root: Vec<u8>,
    #[prost(int64, optional, tag = "4")]
    cap: Option<i64>,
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
struct StoreHold {
    #[prost(sint64, optional, tag = "1")]
    lower_bound_micros: Option<i64>,
    #[prost(oneof = "HoldChange", tags = "2, 3, 4")]
    change: Option<HoldChange>,
}

#[derive(Oneof)]
enum HoldChange {
    #[prost(message, tag = "2")]
    Retain(OrderedStoreHold),
    #[prost(message, tag = "3")]
    Release(OrderedStoreHold),
    #[prost(message, tag = "4")]
    DrainedWatch(DrainedWatchTurn),
}

#[derive(Message)]
struct DrainedWatchTurn {
    #[prost(message, optional, tag = "1")]
    turn: Option<OrderedStoreHold>,
    #[prost(bytes, tag = "2")]
    signature: Vec<u8>,
}

#[derive(Message)]
struct OrderedStoreHold {
    #[prost(bytes, tag = "1")]
    basis: Vec<u8>,
    #[prost(bytes, tag = "2")]
    id: Vec<u8>,
    #[prost(bytes, tag = "3")]
    reader: Vec<u8>,
    #[prost(sint64, optional, tag = "4")]
    expires_at_micros: Option<i64>,
    #[prost(bool, optional, tag = "5")]
    change_history: Option<bool>,
    #[prost(message, optional, tag = "6")]
    watch_turn: Option<OrderedStoreWatchTurn>,
}

#[derive(Message)]
struct OrderedStoreWatchTurn {
    #[prost(bytes, tag = "1")]
    receipt: Vec<u8>,
    #[prost(bytes, tag = "2")]
    receiver: Vec<u8>,
    #[prost(bytes, tag = "3")]
    drain_key: Vec<u8>,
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
            Settle { tx_lsn } => Kind::Settle(TimedDecision { tx_lsn: *tx_lsn }),
            Refuse { tx_lsn } => Kind::Refuse(TimedDecision { tx_lsn: *tx_lsn }),
            Commissioned => Kind::Commissioned(self::Commissioned {}),
            StorePurgeFloor { since, keep_from } => Kind::StorePurgeFloor(self::StorePurgeFloor {
                since: since.to_bytes().to_vec(),
                keep_from: *keep_from,
            }),
            StorePurgeReclaim { since, keep_from, clock } => {
                if !clock.covers_census() {
                    return Err(invalid("The Store purge census is ahead of its lower clock bound"));
                }
                Kind::StorePurgeReclaim(self::StorePurgeReclaim {
                    since: since.to_bytes().to_vec(), keep_from: *keep_from,
                    census_micros: Some(clock.census_micros), lower_bound_micros: Some(clock.lower_bound_micros),
                })
            },
            Fork { child, at, root } => Kind::Fork(self::Fork { database_id: child.as_bytes().to_vec(), at: *at, root: root.to_vec(), cap: None }),
            ForkReleased { child } => Kind::ForkReleased(self::ForkReleased { child: child.as_bytes().to_vec() }),
            Forked { parent, at, root, cap } => Kind::Forked(self::Fork { database_id: parent.as_bytes().to_vec(), at: *at, root: root.to_vec(), cap: *cap }),
            ForkMaterialized { at } => Kind::ForkMaterialized(self::ForkMaterialized { at: *at }),
            HistoryPin { name, time, expires, after } => Kind::HistoryPin(self::HistoryPin { name: name.clone(), time: *time, expires: *expires, after: *after }),
            HistoryPinReleased { name } => Kind::HistoryPinReleased(self::HistoryPinReleased { name: name.clone() }),
            Restored { cap, position, at, root, kept, scope_change } => Kind::Restored(self::Restored {
                cap: *cap, position: *position, at: *at, root: root.to_vec(),
                kept: kept.as_ref().map_or_else(Vec::new, |kept| kept.child.as_bytes().to_vec()),
                kept_name: kept.as_ref().map_or_else(String::new, |kept| kept.name.clone()),
                scope_change: scope_change.as_ref().map(RestoreScope::from),
            }),
            FormatFloor { version } => Kind::FormatFloor(self::FormatFloor { version: *version }),
            HistoryWindow { micros } => Kind::HistoryWindow(self::HistoryWindow { micros: *micros }),
            FlushCut { tx_lsn, seal } => Kind::FlushCut(self::FlushCut { tx_lsn: *tx_lsn, seal: seal.to_vec() }),
            Beacon => Kind::Beacon(self::Beacon {}),
            EraseRecorded { at } => Kind::EraseRecorded(self::EraseRecorded { at: *at }),
            Punctured { issuer, erase } => Kind::Punctured(self::Punctured { issuer: issuer.as_bytes().to_vec(), erase: *erase }),
            SketchesDropped { tables } => Kind::SketchesDropped(self::SketchesDropped {
                tables: tables.iter().map(|table| self::DroppedSketches { oid: table.oid, through: table.through }).collect(),
            }),
            StoreHold { change, lower_bound_micros } => Kind::StoreHold(self::StoreHold {
                lower_bound_micros: Some(*lower_bound_micros),
                change: Some(match change {
                    super::StoreHoldChange::Retain(hold) => HoldChange::Retain(hold.into()),
                    super::StoreHoldChange::Release(hold) => HoldChange::Release(hold.into()),
                    super::StoreHoldChange::DrainedWatch { turn, signature } => HoldChange::DrainedWatch(DrainedWatchTurn {
                        turn: Some(turn.into()), signature: signature.to_vec(),
                    }),
                }),
            }),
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
                    names: rtdb_types::kernel::Removed::try_from(removed)?.names,
                },
                Kind::Pin(pin) => Self::Pin(pin.try_into()?),
                Kind::Unpin(unpin) => Self::Unpin {
                    id: uuid(&unpin.id)?,
                },
                Kind::Settle(decision) => Self::Settle {
                    tx_lsn: decision.tx_lsn,
                },
                Kind::Refuse(decision) => Self::Refuse {
                    tx_lsn: decision.tx_lsn,
                },
                Kind::Commissioned(_) => Self::Commissioned,
                Kind::StorePurgeFloor(floor) => Self::StorePurgeFloor {
                    since: Basis::from_bytes(&floor.since)
                        .map_err(|_| invalid("The store purge floor has an invalid basis"))?,
                    keep_from: floor.keep_from,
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
                        keep_from: floor.keep_from, clock,
                    }
                },
                Kind::Fork(fork) => Self::Fork {
                    child: uuid(&fork.database_id)?, at: fork.at,
                    root: fork.root.try_into().map_err(|_| invalid("A fork root digest has 32 bytes"))?,
                },
                Kind::ForkReleased(released) => Self::ForkReleased { child: uuid(&released.child)? },
                Kind::Forked(fork) => Self::Forked {
                    parent: uuid(&fork.database_id)?, at: fork.at,
                    root: fork.root.try_into().map_err(|_| invalid("A fork root digest has 32 bytes"))?, cap: fork.cap,
                },
                Kind::ForkMaterialized(materialized) => Self::ForkMaterialized { at: materialized.at },
                Kind::HistoryPin(pin) => Self::HistoryPin { name: pin.name, time: pin.time, expires: pin.expires, after: pin.after },
                Kind::HistoryPinReleased(released) => Self::HistoryPinReleased { name: released.name },
                Kind::Restored(restored) => Self::Restored {
                    cap: restored.cap, position: restored.position, at: restored.at,
                    scope_change: restored.scope_change.map(RestoreScopeChange::try_from).transpose()?,
                    root: restored.root.try_into().map_err(|_| invalid("A restored root digest has 32 bytes"))?,
                    kept: match (restored.kept.is_empty(), restored.kept_name.is_empty()) {
                        (true, true) => None,
                        (false, false) => Some(super::KeptFork { child: uuid(&restored.kept)?, name: restored.kept_name }),
                        _ => return Err(invalid("A kept fork has both a child and a name")),
                    },
                },
                Kind::FormatFloor(floor) => Self::FormatFloor { version: floor.version },
                Kind::HistoryWindow(window) => Self::HistoryWindow { micros: window.micros },
                Kind::FlushCut(cut) => Self::FlushCut {
                    tx_lsn: cut.tx_lsn,
                    seal: cut.seal.try_into().map_err(|_| invalid("A flush cut's seal has a batch seal's bytes"))?,
                },
                Kind::Beacon(_) => Self::Beacon,
                Kind::EraseRecorded(recorded) => Self::EraseRecorded { at: recorded.at },
                Kind::Punctured(punctured) => Self::Punctured {
                    issuer: Uuid::from_slice(&punctured.issuer).map_err(|_| invalid("A puncture names its issuer by 16 bytes"))?,
                    erase: punctured.erase,
                },
                Kind::SketchesDropped(dropped) => {
                    if dropped.tables.is_empty() {
                        return Err(invalid("A sketch drop names no table"));
                    }
                    Self::SketchesDropped {
                        tables: dropped.tables.into_iter().map(|table| rtdb_types::catalog::DroppedSketches { oid: table.oid, through: table.through }).collect(),
                    }
                }
                Kind::StoreHold(hold) => Self::StoreHold {
                    lower_bound_micros: hold.lower_bound_micros.ok_or_else(|| invalid("A Store hold records its lower clock bound"))?,
                    change: match hold.change.ok_or_else(|| invalid("A Store hold records its ordered change"))? {
                        HoldChange::Retain(hold) => super::StoreHoldChange::Retain(hold.try_into()?),
                        HoldChange::Release(hold) => super::StoreHoldChange::Release(hold.try_into()?),
                        HoldChange::DrainedWatch(drained) => super::StoreHoldChange::DrainedWatch {
                            turn: drained.turn.ok_or_else(|| invalid("Store watch drain names its original turn"))?.try_into()?,
                            signature: drained.signature.try_into().map_err(|_| invalid("A Store watch drain signature has 64 bytes"))?,
                        },
                    },
                },
            },
        )
    }
}

impl From<&super::OrderedStoreHold> for OrderedStoreHold {
    fn from(hold: &super::OrderedStoreHold) -> Self {
        Self { basis: hold.basis.to_bytes().to_vec(), id: hold.id.to_vec(), reader: hold.reader.to_vec(),
            expires_at_micros: Some(hold.expires_at_micros), change_history: Some(hold.change_history),
            watch_turn: hold.watch_turn.map(|turn| OrderedStoreWatchTurn {
                receipt: turn.receipt.to_vec(), receiver: turn.receiver.session.to_vec(),
                drain_key: turn.receiver.drain_key.to_vec(),
            }) }
    }
}

impl TryFrom<OrderedStoreHold> for super::OrderedStoreHold {
    type Error = Anomaly;

    fn try_from(hold: OrderedStoreHold) -> Result<Self> {
        Ok(Self {
            basis: Basis::from_bytes(&hold.basis).map_err(|_| invalid("A Store hold names its exact basis"))?,
            id: hold.id.try_into().map_err(|_| invalid("A Store hold ID has 16 bytes"))?,
            reader: hold.reader.try_into().map_err(|_| invalid("A Store hold reader has 32 bytes"))?,
            expires_at_micros: hold.expires_at_micros.ok_or_else(|| invalid("A Store hold has an absolute deadline"))?,
            change_history: hold.change_history.ok_or_else(|| invalid("A Store hold names its retention coverage"))?,
            watch_turn: hold.watch_turn.map(|turn| -> Result<super::OrderedStoreWatchTurn> {
                Ok(super::OrderedStoreWatchTurn {
                    receipt: turn.receipt.try_into().map_err(|_| invalid("A Store watch receipt ID has 16 bytes"))?,
                    receiver: super::StoreWatchReceiver {
                        session: turn.receiver.try_into().map_err(|_| invalid("A Store watch receiver has 16 bytes"))?,
                        drain_key: turn.drain_key.try_into().map_err(|_| invalid("A Store watch drain key has 32 bytes"))?,
                    },
                })
            }).transpose()?,
        })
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
