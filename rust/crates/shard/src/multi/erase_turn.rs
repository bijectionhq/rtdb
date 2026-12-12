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

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EraseXactAsk {
    pub xact: crate::XactAsk,
    pub run: ErasePlan,
    pub turn: EraseTurn,
    pub units: Vec<UnitAnchorKey>,
    pub frozen: Option<FrozenErase>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FrozenErase {
    pub attempt: rtdb_format::log_record::shard::FreezeAttempt,
    pub since: rtdb_value::timestamp::Timestamp,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EraseGrant {
    Framed(crate::Granted),
    Deferred { disposition: EraseDeferred, joined: crate::Granted },
}

impl EraseGrant {
    pub(crate) fn granted_mut(&mut self) -> &mut crate::Granted {
        match self {
            Self::Framed(granted) | Self::Deferred { joined: granted, .. } => granted,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EraseDeferred {
    Current(EraseTurnAnswer),
    Refreeze(EraseTurn),
}

#[derive(Clone, Copy)]
pub(in crate) struct EraseWork<'a> {
    pub run: ErasePlan,
    pub turn: EraseTurn,
    pub units: &'a [UnitAnchorKey],
    pub frozen: Option<FrozenErase>,
    pub hold: Option<[u8; 32]>,
}

pub(in crate) enum EraseCross {
    Done(rtdb_tx::transact::Receipt),
    Deferred(EraseDeferred),
    Replan(BTreeSet<ShardId>),
}
