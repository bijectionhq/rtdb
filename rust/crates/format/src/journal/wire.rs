use prost::{Message, Oneof};
use rtdb_types::{Anomaly, Result, rtdb_v1::Basis};
use uuid::Uuid;

use super::{ObjectKind, invalid, require_kind};
use crate::log::proto;

#[derive(Message)]
pub(super) struct Record {
    // 2 was Checkpoint, 12 RankedCatalog and 13 Recovered: their tags stay unused.
    #[prost(oneof = "Kind", tags = "1, 3, 4, 5, 6, 7, 8, 9, 10, 11, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29")]
    kind: Option<Kind>,
}

#[derive(Oneof)]
enum Kind {
    #[prost(message, tag = "1")]
    Tx(Tx),
    #[prost(message, tag = "3")]
    Lease(Lease),
    #[prost(message, tag = "4")]
    Pin(Pin),
    #[prost(message, tag = "5")]
    Unpin(Unpin),
    #[prost(message, tag = "6")]
    KeyRotate(KeyRotate),
    #[prost(message, tag = "7")]
    Settle(TimedDecision),
    #[prost(message, tag = "8")]
    Refuse(TimedDecision),
    #[prost(message, tag = "9")]
    KeyRetirement(KeyRetirement),
    #[prost(message, tag = "10")]
    WriterRelease(Lease),
    #[prost(message, tag = "11")]
    DeploymentRetirement(Lease),
    #[prost(message, tag = "14")]
    Commissioned(Commissioned),
    #[prost(message, tag = "15")]
    StorePurgeFloor(StorePurgeFloor),
    #[prost(message, tag = "16")]
    StorePurgeReclaim(StorePurgeReclaim),
    #[prost(message, tag = "17")]
    StoreHold(StoreHold),
    #[prost(message, tag = "18")]
    Hold(Hold),
    #[prost(message, tag = "19")]
    Unhold(Unhold),
    #[prost(message, tag = "20")]
    HoldingRelease(HoldingRelease),
    #[prost(message, tag = "21")]
    Publish(proto::Publication),
    #[prost(message, tag = "22")]
    Announce(proto::CheckpointAnnounce),
    #[prost(message, tag = "23")]
    Removed(proto::Removed),
    #[prost(message, tag = "24")]
    Fork(Fork),
    #[prost(message, tag = "25")]
    Forked(Fork),
    #[prost(message, tag = "26")]
    FormatFloor(FormatFloor),
    #[prost(message, tag = "27")]
    GrantAnchor(GrantAnchor),
    #[prost(message, tag = "28")]
    HistoryWindow(HistoryWindow),
    #[prost(message, tag = "29")]
    ForkReleased(ForkReleased),
    #[prost(message, tag = "30")]
    NoticeApplied(NoticeApplied),
    #[prost(message, tag = "31")]
    FlushCut(FlushCut),
    #[prost(message, tag = "32")]
    ForkMaterialized(ForkMaterialized),
    #[prost(message, tag = "33")]
    HistoryPin(HistoryPin),
    #[prost(message, tag = "34")]
    HistoryPinReleased(HistoryPinReleased),
    #[prost(message, tag = "35")]
    Restored(Restored),
    #[prost(message, tag = "36")]
    Beacon(Beacon),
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
}

#[derive(Message)]
struct NoticeApplied {
    #[prost(bytes, tag = "1")]
    ancestor: Vec<u8>,
    #[prost(uint64, tag = "2")]
    position: u64,
    #[prost(int64, tag = "3")]
    erase_by: i64,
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
struct GrantAnchor {
    #[prost(oneof = "AnchorChange", tags = "1, 2")]
    change: Option<AnchorChange>,
}

#[derive(Oneof)]
enum AnchorChange {
    #[prost(message, tag = "1")]
    Issued(GrantIssued),
    #[prost(message, tag = "2")]
    Settled(GrantSettled),
}

#[derive(Message)]
struct GrantIssued {
    #[prost(string, tag = "1")]
    ledger: String,
    #[prost(bytes, tag = "2")]
    domain: Vec<u8>,
    #[prost(uint64, tag = "3")]
    generation: u64,
    #[prost(bytes, tag = "4")]
    digest: Vec<u8>,
}

#[derive(Message)]
struct GrantSettled {
    #[prost(bytes, tag = "1")]
    digest: Vec<u8>,
}

fn grant_digest(bytes: Vec<u8>) -> Result<[u8; 32]> {
    bytes.try_into().map_err(|_| invalid("A grant digest has 32 bytes"))
}

#[derive(Message)]
struct FormatFloor {
    #[prost(uint64, tag = "1")]
    version: u64,
}

/// `Fork` names the child in `incarnation`, `Forked` the parent and, for a fork at a cut below the root, its cap.
#[derive(Message)]
struct Fork {
    #[prost(bytes, tag = "1")]
    incarnation: Vec<u8>,
    #[prost(uint64, tag = "2")]
    at: u64,
    #[prost(bytes, tag = "3")]
    root: Vec<u8>,
    #[prost(int64, optional, tag = "4")]
    cap: Option<i64>,
}

#[derive(Message)]
struct Hold {
    #[prost(bytes, tag = "1")]
    id: Vec<u8>,
    #[prost(uint64, tag = "2")]
    from: u64,
    #[prost(sint64, optional, tag = "3")]
    until: Option<i64>,
}

#[derive(Message)]
struct Unhold {
    #[prost(bytes, tag = "1")]
    id: Vec<u8>,
}

#[derive(Message)]
struct HoldingRelease {
    #[prost(bytes, tag = "1")]
    hold: Vec<u8>,
    #[prost(sint64, tag = "2")]
    lease_until: i64,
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
struct Lease {
    #[prost(sint64, tag = "1")]
    until: i64,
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
struct KeyRotate {
    #[prost(uint64, tag = "1")]
    generation: u64,
    #[prost(uint64, tag = "2")]
    at: u64,
}

#[derive(Message)]
struct KeyRetirement {
    #[prost(uint64, tag = "1")]
    generation: u64,
    #[prost(uint64, tag = "2")]
    rotation_lsn: u64,
    #[prost(sint64, tag = "3")]
    observed_at: i64,
    #[prost(sint64, optional, tag = "4")]
    unreadable_by: Option<i64>,
    #[prost(bool, tag = "5")]
    armed: bool,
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
            Publish(record) => Kind::Publish(record.into()),
            Announce(announce) => Kind::Announce(announce.clone().try_into()?),
            Removed { names } => Kind::Removed(proto::Removed {
                names: names.iter().copied().map(Into::into).collect(),
            }),
            Lease { until } => Kind::Lease(self::Lease { until: *until }),
            Pin(pin) => Kind::Pin(pin.try_into()?),
            Unpin { id } => Kind::Unpin(self::Unpin {
                id: id.as_bytes().to_vec(),
            }),
            KeyRotate { generation, at } => Kind::KeyRotate(self::KeyRotate {
                generation: *generation,
                at: *at,
            }),
            Settle { tx_lsn } => Kind::Settle(TimedDecision { tx_lsn: *tx_lsn }),
            Refuse { tx_lsn } => Kind::Refuse(TimedDecision { tx_lsn: *tx_lsn }),
            KeyRetirement { generation, rotation_lsn, observed_at, unreadable_by, armed } => {
                Kind::KeyRetirement(self::KeyRetirement {
                    generation: *generation,
                    rotation_lsn: *rotation_lsn,
                    observed_at: *observed_at,
                    unreadable_by: *unreadable_by,
                    armed: *armed,
                })
            }
            WriterRelease { lease_until } => Kind::WriterRelease(self::Lease { until: *lease_until }),
            HoldingRelease { hold, lease_until } => Kind::HoldingRelease(self::HoldingRelease {
                hold: hold.to_vec(), lease_until: *lease_until,
            }),
            DeploymentRetirement { lease_until } => Kind::DeploymentRetirement(self::Lease { until: *lease_until }),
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
            Hold(hold) => Kind::Hold(hold.into()),
            Unhold { id } => Kind::Unhold(self::Unhold { id: id.to_vec() }),
            Fork { child, at, root } => Kind::Fork(self::Fork { incarnation: child.as_bytes().to_vec(), at: *at, root: root.to_vec(), cap: None }),
            ForkReleased { child } => Kind::ForkReleased(self::ForkReleased { child: child.as_bytes().to_vec() }),
            Forked { parent, at, root, cap } => Kind::Forked(self::Fork { incarnation: parent.as_bytes().to_vec(), at: *at, root: root.to_vec(), cap: *cap }),
            ForkMaterialized { at } => Kind::ForkMaterialized(self::ForkMaterialized { at: *at }),
            HistoryPin { name, time, expires, after } => Kind::HistoryPin(self::HistoryPin { name: name.clone(), time: *time, expires: *expires, after: *after }),
            HistoryPinReleased { name } => Kind::HistoryPinReleased(self::HistoryPinReleased { name: name.clone() }),
            Restored { cap, position, at, root, kept } => Kind::Restored(self::Restored {
                cap: *cap, position: *position, at: *at, root: root.to_vec(),
                kept: kept.as_ref().map_or_else(Vec::new, |kept| kept.child.as_bytes().to_vec()),
                kept_name: kept.as_ref().map_or_else(String::new, |kept| kept.name.clone()),
            }),
            FormatFloor { version } => Kind::FormatFloor(self::FormatFloor { version: *version }),
            HistoryWindow { micros } => Kind::HistoryWindow(self::HistoryWindow { micros: *micros }),
            FlushCut { tx_lsn } => Kind::FlushCut(self::FlushCut { tx_lsn: *tx_lsn }),
            Beacon => Kind::Beacon(self::Beacon {}),
            NoticeApplied { ancestor, position, erase_by } => Kind::NoticeApplied(self::NoticeApplied {
                ancestor: ancestor.as_bytes().to_vec(), position: *position, erase_by: *erase_by,
            }),
            GrantAnchor(anchor) => Kind::GrantAnchor(self::GrantAnchor {
                change: Some(match anchor {
                    super::GrantAnchor::Issued { ledger, key, digest } => AnchorChange::Issued(GrantIssued {
                        ledger: ledger.clone(), domain: key.domain.to_vec(), generation: key.generation, digest: digest.to_vec(),
                    }),
                    super::GrantAnchor::Settled { digest } => AnchorChange::Settled(GrantSettled { digest: digest.to_vec() }),
                }),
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
                .ok_or_else(|| invalid("Journal record has no recognised kind"))?
            {
                Kind::Tx(tx) => Self::Tx {
                    payload: tx.payload,
                    objects: tx
                        .objects
                        .iter()
                        .map(|key| key.parse())
                        .collect::<Result<_>>()?,
                },
                Kind::Publish(publication) => Self::Publish(publication.try_into()?),
                Kind::Announce(announce) => Self::Announce(announce.try_into()?),
                Kind::Removed(removed) => Self::Removed {
                    names: rtdb_types::kernel::Removed::try_from(removed)?.names,
                },
                Kind::Lease(lease) => Self::Lease { until: lease.until },
                Kind::Pin(pin) => Self::Pin(pin.try_into()?),
                Kind::Unpin(unpin) => Self::Unpin {
                    id: uuid(&unpin.id)?,
                },
                Kind::KeyRotate(rotation) => Self::KeyRotate {
                    generation: rotation.generation,
                    at: rotation.at,
                },
                Kind::Settle(decision) => Self::Settle {
                    tx_lsn: decision.tx_lsn,
                },
                Kind::Refuse(decision) => Self::Refuse {
                    tx_lsn: decision.tx_lsn,
                },
                Kind::KeyRetirement(retirement) => Self::KeyRetirement {
                    generation: retirement.generation,
                    rotation_lsn: retirement.rotation_lsn,
                    observed_at: retirement.observed_at,
                    unreadable_by: retirement.unreadable_by,
                    armed: retirement.armed,
                },
                Kind::WriterRelease(release) => Self::WriterRelease { lease_until: release.until },
                Kind::HoldingRelease(release) => Self::HoldingRelease {
                    hold: release.hold.try_into().map_err(|_| invalid("A journal hold ID has 16 bytes"))?,
                    lease_until: release.lease_until,
                },
                Kind::DeploymentRetirement(retirement) => Self::DeploymentRetirement { lease_until: retirement.until },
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
                Kind::Hold(hold) => Self::Hold(hold.try_into()?),
                Kind::Unhold(unhold) => Self::Unhold {
                    id: unhold.id.try_into().map_err(|_| invalid("A journal hold ID has 16 bytes"))?,
                },
                Kind::Fork(fork) => Self::Fork {
                    child: uuid(&fork.incarnation)?, at: fork.at,
                    root: fork.root.try_into().map_err(|_| invalid("A fork root digest has 32 bytes"))?,
                },
                Kind::ForkReleased(released) => Self::ForkReleased { child: uuid(&released.child)? },
                Kind::Forked(fork) => Self::Forked {
                    parent: uuid(&fork.incarnation)?, at: fork.at,
                    root: fork.root.try_into().map_err(|_| invalid("A fork root digest has 32 bytes"))?, cap: fork.cap,
                },
                Kind::ForkMaterialized(materialized) => Self::ForkMaterialized { at: materialized.at },
                Kind::HistoryPin(pin) => Self::HistoryPin { name: pin.name, time: pin.time, expires: pin.expires, after: pin.after },
                Kind::HistoryPinReleased(released) => Self::HistoryPinReleased { name: released.name },
                Kind::Restored(restored) => Self::Restored {
                    cap: restored.cap, position: restored.position, at: restored.at,
                    root: restored.root.try_into().map_err(|_| invalid("A restored root digest has 32 bytes"))?,
                    kept: match (restored.kept.is_empty(), restored.kept_name.is_empty()) {
                        (true, true) => None,
                        (false, false) => Some(super::KeptFork { child: uuid(&restored.kept)?, name: restored.kept_name }),
                        _ => return Err(invalid("A kept fork has both a child and a name")),
                    },
                },
                Kind::FormatFloor(floor) => Self::FormatFloor { version: floor.version },
                Kind::HistoryWindow(window) => Self::HistoryWindow { micros: window.micros },
                Kind::FlushCut(cut) => Self::FlushCut { tx_lsn: cut.tx_lsn },
                Kind::Beacon(_) => Self::Beacon,
                Kind::NoticeApplied(applied) => Self::NoticeApplied {
                    ancestor: uuid(&applied.ancestor)?, position: applied.position, erase_by: applied.erase_by,
                },
                Kind::GrantAnchor(anchor) => Self::GrantAnchor(match anchor.change.ok_or_else(|| invalid("A grant anchor records its change"))? {
                    AnchorChange::Issued(issued) => super::GrantAnchor::Issued {
                        ledger: issued.ledger,
                        key: super::GrantKey {
                            domain: issued.domain.try_into().map_err(|_| invalid("A grant's key domain has 32 bytes"))?,
                            generation: issued.generation,
                        },
                        digest: grant_digest(issued.digest)?,
                    },
                    AnchorChange::Settled(settled) => super::GrantAnchor::Settled { digest: grant_digest(settled.digest)? },
                }),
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

impl From<&super::Hold> for Hold {
    fn from(hold: &super::Hold) -> Self {
        Self { id: hold.id.to_vec(), from: hold.from, until: hold.until }
    }
}

impl TryFrom<Hold> for super::Hold {
    type Error = Anomaly;

    fn try_from(hold: Hold) -> Result<Self> {
        Ok(Self {
            id: hold.id.try_into().map_err(|_| invalid("A journal hold ID has 16 bytes"))?,
            from: hold.from,
            until: hold.until,
        })
    }
}

fn uuid(bytes: &[u8]) -> Result<Uuid> {
    Uuid::from_slice(bytes).map_err(|err| invalid(err.to_string()))
}
