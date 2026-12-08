//! The wire messages of the record kinds SHARD-v1 reserves, at tags 43 to 51 of the envelope's oneof.

use prost::{Message, Oneof};
use rtdb_value::error::Result;

use super::{Kind, invalid};
use crate::log_record::shard::{
    AdoptedTail, Hold, HoldKey, HoldRange, PlaceRange, Share, ShardId, ShardOutcome, ShardRecord,
};

const COMMITTED: u32 = 1;
const REFUSED: u32 = 2;

#[derive(Message)]
pub(super) struct Slot {
    #[prost(uint64, tag = "1")]
    slot: u64,
    #[prost(bytes = "vec", tag = "2")]
    transaction: Vec<u8>,
    #[prost(uint32, tag = "3")]
    coordinator: u32,
    #[prost(uint64, tag = "4")]
    coordinator_epoch: u64,
    #[prost(message, optional, tag = "5")]
    hold: Option<WireHold>,
}

#[derive(Message)]
struct WireHold {
    #[prost(message, repeated, tag = "1")]
    keys: Vec<WireHoldKey>,
    #[prost(message, repeated, tag = "2")]
    ranges: Vec<WireHoldRange>,
}

#[derive(Message)]
struct WireHoldKey {
    #[prost(uint32, tag = "1")]
    table_oid: u32,
    #[prost(bytes = "vec", tag = "2")]
    iid: Vec<u8>,
}

#[derive(Message)]
struct WireHoldRange {
    #[prost(uint32, tag = "1")]
    table_oid: u32,
    #[prost(bytes = "vec", tag = "2")]
    start: Vec<u8>,
    #[prost(bytes = "vec", optional, tag = "3")]
    end: Option<Vec<u8>>,
}

#[derive(Message)]
pub(super) struct ShardSettle {
    #[prost(uint64, tag = "1")]
    slot: u64,
    #[prost(bytes = "vec", tag = "2")]
    transaction: Vec<u8>,
    #[prost(uint32, tag = "3")]
    outcome: u32,
    #[prost(message, repeated, tag = "4")]
    shares: Vec<WireShare>,
}

#[derive(Message)]
struct WireShare {
    #[prost(uint32, tag = "1")]
    shard: u32,
    #[prost(bytes = "vec", tag = "2")]
    payload: Vec<u8>,
}

#[derive(Message)]
pub(super) struct Apply {
    #[prost(uint64, tag = "1")]
    slot: u64,
    #[prost(bytes = "vec", tag = "2")]
    share: Vec<u8>,
}

#[derive(Message)]
pub(super) struct Void {
    #[prost(uint64, tag = "1")]
    slot: u64,
}

#[derive(Message)]
pub(super) struct Place {
    #[prost(message, repeated, tag = "1")]
    places: Vec<WirePlaceRange>,
    #[prost(uint32, tag = "2")]
    shard: u32,
    #[prost(uint64, tag = "3")]
    epoch: u64,
}

#[derive(Message)]
struct WirePlaceRange {
    #[prost(oneof = "PlaceSpan", tags = "1, 2")]
    span: Option<PlaceSpan>,
}

#[derive(Oneof)]
enum PlaceSpan {
    #[prost(message, tag = "1")]
    Home(HomePlace),
    #[prost(message, tag = "2")]
    Prefixes(PrefixRange),
}

#[derive(Message)]
struct HomePlace {}

#[derive(Message)]
struct PrefixRange {
    #[prost(bytes = "vec", tag = "1")]
    start: Vec<u8>,
    #[prost(bytes = "vec", optional, tag = "2")]
    end: Option<Vec<u8>>,
}

#[derive(Message)]
pub(super) struct Adopted {
    #[prost(uint64, tag = "1")]
    place: u64,
    #[prost(uint32, tag = "2")]
    from: u32,
    #[prost(bytes = "vec", optional, tag = "3")]
    root: Option<Vec<u8>>,
    #[prost(oneof = "WireAdoptedTail", tags = "4, 5")]
    tail: Option<WireAdoptedTail>,
}

#[derive(Oneof)]
enum WireAdoptedTail {
    #[prost(message, tag = "4")]
    Reference(TailReference),
    #[prost(message, tag = "5")]
    Copied(CopiedTail),
}

#[derive(Message)]
struct TailReference {
    #[prost(uint64, tag = "1")]
    first: u64,
    #[prost(uint64, tag = "2")]
    last: u64,
}

#[derive(Message)]
struct CopiedTail {
    #[prost(bytes = "vec", repeated, tag = "1")]
    frames: Vec<Vec<u8>>,
}

/// `Prepare` and `Stream`: a shard and the database that holds its own stream.
#[derive(Message)]
pub(super) struct ShardDatabase {
    #[prost(uint32, tag = "1")]
    shard: u32,
    #[prost(bytes = "vec", tag = "2")]
    database: Vec<u8>,
}

#[derive(Message)]
pub(super) struct VersionLease {
    #[prost(uint64, tag = "1")]
    through_version: u64,
    #[prost(int64, tag = "2")]
    through_micros: i64,
}

pub(super) fn encode(record: &ShardRecord) -> Kind {
    match record {
        ShardRecord::Slot { slot, transaction, coordinator, coordinator_epoch, hold } => Kind::Slot(Slot {
            slot: *slot, transaction: transaction.to_vec(), coordinator: coordinator.0,
            coordinator_epoch: *coordinator_epoch, hold: Some(WireHold::from(hold)),
        }),
        ShardRecord::Settle { slot, transaction, outcome, shares } => Kind::ShardSettle(ShardSettle {
            slot: *slot, transaction: transaction.to_vec(),
            outcome: match outcome { ShardOutcome::Committed => COMMITTED, ShardOutcome::Refused => REFUSED },
            shares: shares.iter().map(|share| WireShare { shard: share.shard.0, payload: share.payload.clone() }).collect(),
        }),
        ShardRecord::Apply { slot, share } => Kind::Apply(Apply { slot: *slot, share: share.clone() }),
        ShardRecord::Void { slot } => Kind::Void(Void { slot: *slot }),
        ShardRecord::Place { places, shard, epoch } => Kind::Place(Place {
            places: places.iter().map(|place| WirePlaceRange { span: Some(match place {
                PlaceRange::Home => PlaceSpan::Home(HomePlace {}),
                PlaceRange::Prefixes { start, end } => PlaceSpan::Prefixes(PrefixRange {
                    start: start.to_vec(), end: end.map(|end| end.to_vec()),
                }),
            }) }).collect(),
            shard: shard.0, epoch: *epoch,
        }),
        ShardRecord::Adopted { place, from, root, tail } => Kind::Adopted(Adopted {
            place: *place, from: from.0, root: root.map(|root| root.to_vec()),
            tail: Some(match tail {
                AdoptedTail::Reference { first, last } => WireAdoptedTail::Reference(TailReference { first: *first, last: *last }),
                AdoptedTail::Copied(frames) => WireAdoptedTail::Copied(CopiedTail { frames: frames.clone() }),
            }),
        }),
        ShardRecord::Prepare { shard, database } => Kind::Prepare(ShardDatabase { shard: shard.0, database: database.as_bytes().to_vec() }),
        ShardRecord::Stream { shard, database } => Kind::Stream(ShardDatabase { shard: shard.0, database: database.as_bytes().to_vec() }),
        ShardRecord::VersionLease { through_version, through_micros } => Kind::VersionLease(VersionLease {
            through_version: *through_version, through_micros: *through_micros,
        }),
    }
}

impl From<&Hold> for WireHold {
    fn from(hold: &Hold) -> Self {
        Self {
            keys: hold.keys.iter().map(|key| WireHoldKey { table_oid: key.table_oid, iid: key.iid.to_vec() }).collect(),
            ranges: hold.ranges.iter().map(|range| WireHoldRange {
                table_oid: range.table_oid, start: range.start.to_vec(), end: range.end.map(|end| end.to_vec()),
            }).collect(),
        }
    }
}

fn transaction(bytes: Vec<u8>) -> Result<[u8; 32]> {
    bytes.try_into().map_err(|_| invalid("A cross-shard record names its transaction by 32 bytes"))
}

fn iid(bytes: Vec<u8>) -> Result<[u8; 16]> {
    bytes.try_into().map_err(|_| invalid("A hold names an iid by 16 bytes"))
}

fn prefix(bytes: Vec<u8>) -> Result<[u8; 4]> {
    bytes.try_into().map_err(|_| invalid("A place range is bounded by 4-byte prefixes"))
}

fn hold(hold: WireHold) -> Result<Hold> {
    Ok(Hold {
        keys: hold.keys.into_iter().map(|key| Ok(HoldKey { table_oid: key.table_oid, iid: iid(key.iid)? }))
            .collect::<Result<_>>()?,
        ranges: hold.ranges.into_iter().map(|range| {
            let start = iid(range.start)?;
            let end = range.end.map(iid).transpose()?;
            if end.is_some_and(|end| end <= start) {
                return Err(invalid("A hold range ends after it starts"));
            }
            Ok(HoldRange { table_oid: range.table_oid, start, end })
        }).collect::<Result<_>>()?,
    })
}

fn place(place: WirePlaceRange) -> Result<PlaceRange> {
    match place.span.ok_or_else(|| invalid("A place range is home or a prefix range"))? {
        PlaceSpan::Home(_) => Ok(PlaceRange::Home),
        PlaceSpan::Prefixes(range) => {
            let start = prefix(range.start)?;
            let end = range.end.map(prefix).transpose()?;
            if end.is_some_and(|end| end <= start) {
                return Err(invalid("A place range ends after it starts"));
            }
            Ok(PlaceRange::Prefixes { start, end })
        }
    }
}

pub(super) fn slot(slot: Slot) -> Result<ShardRecord> {
    Ok(ShardRecord::Slot {
        slot: slot.slot, transaction: transaction(slot.transaction)?, coordinator: ShardId(slot.coordinator),
        coordinator_epoch: slot.coordinator_epoch,
        hold: hold(slot.hold.ok_or_else(|| invalid("A slot carries its hold"))?)?,
    })
}

pub(super) fn settle(settle: ShardSettle) -> Result<ShardRecord> {
    let outcome = match settle.outcome {
        COMMITTED => ShardOutcome::Committed,
        REFUSED => ShardOutcome::Refused,
        _ => return Err(invalid("A cross-shard settle is committed or refused")),
    };
    Ok(ShardRecord::Settle {
        slot: settle.slot, transaction: transaction(settle.transaction)?, outcome,
        shares: settle.shares.into_iter().map(|share| Share { shard: ShardId(share.shard), payload: share.payload }).collect(),
    })
}

pub(super) fn apply(apply: Apply) -> ShardRecord {
    ShardRecord::Apply { slot: apply.slot, share: apply.share }
}

pub(super) fn void(void: Void) -> ShardRecord {
    ShardRecord::Void { slot: void.slot }
}

pub(super) fn placed(record: Place) -> Result<ShardRecord> {
    if record.places.is_empty() {
        return Err(invalid("A placement names at least one place"));
    }
    Ok(ShardRecord::Place {
        places: record.places.into_iter().map(place).collect::<Result<_>>()?,
        shard: ShardId(record.shard), epoch: record.epoch,
    })
}

pub(super) fn adopted(adopted: Adopted) -> Result<ShardRecord> {
    Ok(ShardRecord::Adopted {
        place: adopted.place, from: ShardId(adopted.from),
        root: adopted.root.map(|root| root.try_into().map_err(|_| invalid("An adopted root digest has 32 bytes"))).transpose()?,
        tail: match adopted.tail.ok_or_else(|| invalid("An adoption carries its tail"))? {
            WireAdoptedTail::Reference(range) if range.first <= range.last =>
                AdoptedTail::Reference { first: range.first, last: range.last },
            WireAdoptedTail::Reference(_) => return Err(invalid("An adopted tail ends before it starts")),
            WireAdoptedTail::Copied(copied) => AdoptedTail::Copied(copied.frames),
        },
    })
}

pub(super) fn prepare(prepare: ShardDatabase) -> Result<ShardRecord> {
    Ok(ShardRecord::Prepare { shard: ShardId(prepare.shard), database: uuid(&prepare.database)? })
}

pub(super) fn stream(stream: ShardDatabase) -> Result<ShardRecord> {
    Ok(ShardRecord::Stream { shard: ShardId(stream.shard), database: uuid(&stream.database)? })
}

pub(super) fn lease(lease: VersionLease) -> ShardRecord {
    ShardRecord::VersionLease { through_version: lease.through_version, through_micros: lease.through_micros }
}

fn uuid(bytes: &[u8]) -> Result<uuid::Uuid> {
    uuid::Uuid::from_slice(bytes).map_err(|err| invalid(err.to_string()))
}
