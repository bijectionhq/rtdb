use rtdb_value::{error::Anomaly, timestamp::Timestamp, position::WireBasis as Basis};
use logkeeper_contract::{DurablePoint, Lsn, RootBasis};
use serde::{Deserialize, Serialize};

/// An applied transaction cut: the position a request reads or writes at, and its system time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cut {
    pub basis: Basis,
    pub system_time: Timestamp,
}

/// What a change feed reports of a restore it reads across: the batch at `position` at system time `cap` it went back
/// to, and the position `at` of its record.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreMark {
    pub position: u64,
    pub cap: Timestamp,
    pub at: u64,
}

/// What one change-feed page over `(after, upper]` reports of the restores: the marker it delivers ahead of any
/// batch, and the position it reads through. A page stops at the next restore's `position`, recorded as `stop`, so
/// that the next page from there reports that restore before reading past its record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FeedBound {
    pub restored: Option<RestoreMark>,
    pub through: u64,
    pub stop: Option<RestoreMark>,
}

/// The scope and surviving cut authenticated by a scoped restore record.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreScopeChange {
    pub database: [u8; 16],
    pub retry_digest: [u8; 32],
    pub predecessor_epoch: u64,
    pub successor_epoch: u64,
    pub pool: String,
    pub cell: String,
    pub cut_time_micros: Option<i64>,
    pub proof: Option<RestoreCutProof>,
    pub kept_database: Option<[u8; 16]>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoredCutSeal {
    pub frame_digest: [u8; 32],
    pub sealed: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RestoreCutProof {
    Genesis,
    Exact(RestoredCutSeal),
    ForkBirth(Vec<u8>),
    DeclaredLoss(DeclaredLossBasis),
}

impl RestoreCutProof {
    pub fn authenticates(&self, database: [u8; 16], position: u64, time_micros: Option<i64>) -> bool {
        match self {
            Self::Genesis => position == 0 && time_micros.is_none(),
            Self::Exact(exact) => position > 0 && crate::writer_seal::WriterSeal::decode(&exact.sealed).is_some_and(|seal| {
                crate::log_address::database(&seal.genesis.db).into_bytes() == database
                    && seal.seal.is_some_and(|batch| batch.span_valid(seal.genesis.base)
                        && batch.holds(Lsn(position)) && batch.verifies_batch(&seal.genesis.header()))
            }),
            Self::ForkBirth(proof) => crate::sealed_frame::SealedBirth::decode(proof).is_ok_and(|birth| {
                birth.frame.opening.header.birth.is_some_and(|birth| birth.cut.child.into_bytes() == database
                    && birth.cut.parent != birth.cut.child && birth.cut.position == position && birth.cut.time_micros == time_micros)
            }),
            Self::DeclaredLoss(loss) => loss.predecessor != database && loss.covers(position),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeclaredLossBasis {
    pub predecessor: [u8; 16],
    pub basis: Vec<u8>,
}

impl DeclaredLossBasis {
    pub fn covers(&self, position: u64) -> bool {
        let Some(RootBasis::Lost { durable, .. }) = RootBasis::decode(&self.basis) else { return false };
        match durable {
            DurablePoint::Empty => position == 0,
            DurablePoint::Fork { cap, .. } => position == cap.0,
            DurablePoint::Checkpoint(checkpoint) =>
                crate::log_address::database(&checkpoint.db).into_bytes() == self.predecessor && position == checkpoint.through.0,
        }
    }
}

pub fn history_window(floor: Timestamp) -> Anomaly {
    Anomaly::incorrect(rtdb_value::error::HISTORY_WINDOW,
        format!("The read's system time is before the database's retained history; the earliest readable system time is {} microseconds since the epoch", floor.0))
        .with_context("earliest-system-time", floor.0.into())
}

#[cfg(test)]
#[test]
fn applied_cut_keeps_the_database_position_and_time() {
    let cut = Cut { basis: Basis::new([3; 16], 4), system_time: Timestamp(7) };
    let encoded = serde_json::to_value(cut).unwrap();
    assert_eq!(encoded["basis"], serde_json::to_value(cut.basis).unwrap());
    assert_eq!(encoded["system_time"], serde_json::to_value(Timestamp(7)).unwrap());
    assert_eq!(serde_json::from_value::<Cut>(encoded).unwrap(), cut);
}
