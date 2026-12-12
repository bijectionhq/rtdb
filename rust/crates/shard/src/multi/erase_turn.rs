//! Soft-state identifiers used by the scoped erase coordinator and Home (R87 §2.10-E).

use std::collections::BTreeSet;

use rtdb_format::log_record::shard::ShardId;
use rtdb_value::{coord::WriterEpoch, id::Place, unit_digest::UnitAnchorKey};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EraseTicket {
    pub home_epoch: WriterEpoch,
    pub seq: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EraseTurn {
    pub ticket: EraseTicket,
    pub k: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ErasePlan {
    pub coordinator: ShardId,
    pub plan: [u8; 32],
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AskEraseTurn {
    pub run: ErasePlan,
    pub coordinator_epoch: u64,
    pub home_epoch: WriterEpoch,
    pub units: Vec<UnitAnchorKey>,
    pub places_hint: BTreeSet<Place>,
    pub participants: BTreeSet<ShardId>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AwaitEraseTurn {
    pub run: ErasePlan,
    pub coordinator_epoch: u64,
    pub ticket: EraseTicket,
    pub k_seen: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EraseTurnAnswer {
    Turn(EraseTurn),
    Parked(EraseTicket),
    Granted(EraseTicket),
    AskAgain,
}
