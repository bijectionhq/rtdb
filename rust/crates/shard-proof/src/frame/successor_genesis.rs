//! The canonical rtdb.shard.lineage.PlacedSuccessor opening.

use logkeeper_contract::{Lsn, SegmentId};
use prost::Message;
use rtdb_history::{
    frame_header::{FrameHeader, SuccessorGenesis},
    lineage::{ForkOrigin, ForkPoint, ForkedBirth, LossStart},
};
use rtdb_value::{coord::{Cut, DatabaseId, TimedCut, Version}, error::{Anomaly, Result}, timestamp::Timestamp};

const PREFIX: [u8; 2] = [10, 0x80];
const COMMON_PREFIX_BYTES: usize = 50;

#[derive(Clone, PartialEq, Message)]
struct PlacedSuccessor {
    #[prost(bytes, tag = "1")]
    child: Vec<u8>,
    #[prost(bytes, tag = "2")]
    lost: Vec<u8>,
    #[prost(bytes, tag = "3")]
    inherited: Vec<u8>,
    #[prost(uint64, optional, tag = "4")]
    first_version: Option<u64>,
    #[prost(bytes, tag = "5")]
    composed_root: Vec<u8>,
}

fn invalid() -> Anomaly {
    Anomaly::from_code(rtdb_history::errors::FRAME_HEADER, "Invalid placed successor genesis")
}

pub fn encode_successor_genesis(
    opening: SuccessorGenesis, segment: SegmentId, digest: [u8; 32],
) -> Result<FrameHeader> {
    let ForkOrigin::SucceedsLoss { lost, start: LossStart::At(point) } = opening.birth.origin()
    else { return Err(invalid()); };
    if point.filter.is_some() || point.cut.basis.database != lost || opening.first <= point.cut.basis.version() {
        return Err(invalid());
    }
    opening.coordinates()?;
    let mut inherited = Vec::with_capacity(24);
    inherited.extend(opening.at.0.to_be_bytes());
    inherited.extend(point.cut.basis.position().to_be_bytes());
    inherited.extend(point.cut.system_time.0.to_be_bytes());
    let wire = PlacedSuccessor {
        child: opening.birth.child().0.to_vec(), lost: lost.0.to_vec(), inherited,
        first_version: Some(opening.first.0), composed_root: opening.composed_root.to_vec(),
    };
    let mut bytes = PREFIX.to_vec();
    bytes.extend(segment.0.to_be_bytes());
    bytes.extend(digest);
    wire.encode(&mut bytes).map_err(|_| invalid())?;
    FrameHeader::decode_genesis(&bytes)
}

pub fn decode_successor_genesis(header: &FrameHeader) -> Result<Option<SuccessorGenesis>> {
    if !header.is_successor_genesis() { return Ok(None); }
    let bytes = header.extension_bytes().ok_or_else(invalid)?;
    let body = bytes.get(COMMON_PREFIX_BYTES..).ok_or_else(invalid)?;
    let wire = PlacedSuccessor::decode(body).map_err(|_| invalid())?;
    if wire.encode_to_vec() != body { return Err(invalid()); }
    let child = DatabaseId(wire.child.try_into().map_err(|_| invalid())?);
    let lost = DatabaseId(wire.lost.try_into().map_err(|_| invalid())?);
    let mut inherited = wire.inherited.as_slice();
    let at = Lsn(u64::from_be_bytes(take(&mut inherited)?));
    let version = u64::from_be_bytes(take(&mut inherited)?);
    let time = Timestamp(i64::from_be_bytes(take(&mut inherited)?));
    if !inherited.is_empty() || at.0 == 0 { return Err(invalid()); }
    let first = Version(wire.first_version.ok_or_else(invalid)?);
    if first <= Version(version) { return Err(invalid()); }
    let start = LossStart::At(ForkPoint { cut: TimedCut { basis: Cut::new(lost.0, version), system_time: time }, filter: None });
    let opening = SuccessorGenesis {
        birth: ForkedBirth::new(child, ForkOrigin::SucceedsLoss { lost, start })?,
        at, first,
        composed_root: wire.composed_root.try_into().map_err(|_| invalid())?,
    };
    opening.coordinates()?;
    Ok(Some(opening))
}

fn take<const N: usize>(bytes: &mut &[u8]) -> Result<[u8; N]> {
    let (value, rest) = bytes.split_first_chunk().ok_or_else(invalid)?;
    *bytes = rest;
    Ok(*value)
}
