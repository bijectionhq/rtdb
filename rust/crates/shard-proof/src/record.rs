//! The placed codec of the critical operation family.

mod operation;
pub mod position;
mod wire;

pub use operation::*;

use prost::Message;
use rtdb_format::log_record::{ContinuingRecord, Record, RecordFacts, RecordProjection, reservation::ReservationRecord, shard::ShardId};
use rtdb_value::{error::{Anomaly, Result}, schema::{Framed, Schema, behind_schema}};

pub struct PlacedRecordFacts;

impl PlacedRecordFacts {
    pub fn encode(&self, record: &ShardRecord) -> Result<Record> {
        Record::try_decode(&wire::Record::from_shard(record)?.encode_to_vec())
    }

    pub fn open(&self, operation: &Record) -> Result<ShardRecord> {
        let Record::Extension { .. } = operation else {
            return Err(invalid("A Beacon carries no operation section"));
        };
        let bytes = Schema::encode(operation)?;
        let record = ShardRecord::try_from(wire::Record::decode_live(&bytes)?)?;
        if wire::Record::from_shard(&record)?.encode_to_vec() != bytes {
            return Err(invalid("Noncanonical shard operation"));
        }
        Ok(record)
    }
}

impl RecordFacts for PlacedRecordFacts {
    fn require_extension(&self) -> Result<()> {
        Ok(())
    }

    fn receipt_extension_len(&self, bytes: &[u8]) -> Result<usize> {
        crate::XactOpening::retained_len(bytes)
    }

    fn validate_receipt_extension(&self, bytes: &[u8], basis: u64) -> Result<()> {
        crate::XactOpening::from_retained(bytes, basis).map(drop)
    }

    fn validate_positioned_extension(&self, extension: &Record, header: &[u8], at: u64) -> Result<()> {
        let header = crate::PlacedFrameHeader::decode(header)?;
        position::check_positioned_operation(&self.open(extension)?, &header, logkeeper_contract::Lsn(at))
    }

    fn project_extension(&self, extension: &Record) -> Result<RecordProjection> {
        use RecordProjection::{Commit, Copy, None, Structural};
        let record = self.open(extension)?;
        Ok(match record {
            ShardRecord::Xact { outcome: XactOutcome::Commit, writes, coordinator, .. } => {
                let mut local = Option::None;
                let transactions = writes.into_iter().filter(|share| !share.payload.is_empty()).enumerate()
                    .map(|(index, share)| {
                        if share.shard == coordinator { local = Some(index); }
                        rtdb_format::log_record::TransactionPayload { payload: share.payload, sections: share.sections }
                    }).collect();
                Commit { local, transactions }
            }
            ShardRecord::Copy { kind, .. } => Copy(match kind {
                CopyKind::Xact { share, sections } if !share.is_empty() =>
                    Some(rtdb_format::log_record::TransactionPayload { payload: share, sections }),
                _ => None,
            }),
            ShardRecord::Xact { .. } | ShardRecord::Held { .. } => None,
            ShardRecord::Place { .. } | ShardRecord::Stream { .. } => Structural { visible: true },
            ShardRecord::Adopted { .. } | ShardRecord::Prepare { .. } | ShardRecord::Mark { .. }
            | ShardRecord::Adoption { .. } | ShardRecord::ScopedGrant { .. } | ShardRecord::Lease { .. }
            | ShardRecord::FenceIntent { .. } | ShardRecord::LossBatch { .. } | ShardRecord::LossOwnerDecided { .. }
            | ShardRecord::ShardLossDeclared { .. } | ShardRecord::ShardSuccession { .. } | ShardRecord::OwnerSegment { .. }
            | ShardRecord::ScanCovered { .. } | ShardRecord::CutoverChecked { .. } => Structural { visible: false },
        })
    }
}

/// Continuing records decoded and interpreted by the shard runtime.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PlacedRecord {
    Beacon,
    Reservation(ReservationRecord),
    Shard(ShardRecord),
}

impl PlacedRecord {
    pub fn scope(&self) -> RecordScope {
        match self {
            Self::Beacon => RecordScope::Stream,
            Self::Reservation(_) => RecordScope::Global,
            Self::Shard(record) => record.scope(),
        }
    }

    pub fn encode_opaque(&self) -> Result<ContinuingRecord> {
        Ok(match self {
            Self::Beacon => ContinuingRecord::Beacon,
            Self::Reservation(record) => ContinuingRecord::Reservation(record.clone()),
            Self::Shard(record) => ContinuingRecord::Extension(PlacedRecordFacts.encode(record)?),
        })
    }

    pub fn open_opaque(record: &ContinuingRecord) -> Result<Self> {
        Ok(match record {
            ContinuingRecord::Beacon => Self::Beacon,
            ContinuingRecord::Reservation(record) => Self::Reservation(record.clone()),
            ContinuingRecord::Extension(record) => Self::Shard(PlacedRecordFacts.open(record)?),
        })
    }
}

/// Classification used only by the placed Xact cutover scan.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum XactCutoverScan {
    Ready,
    Decision { coordinator: ShardId, v: u64 },
    KindAbsent { coordinator: ShardId, v: u64 },
    Mark { through: u64, last_grant: LastGrant },
    ScopedGrant { coordinator: ShardId, v: u64, marked: u64 },
    Adopted { from: ShardId, copied: Vec<Vec<u8>> },
    Placement(Box<ShardRecord>),
}

/// Classify one operation section without returning a legacy Xact to a replay reader.
pub fn scan_xact_cutover(section: &Framed) -> Result<XactCutoverScan> {
    if section.family() != Record::NAME {
        return Err(Anomaly::from_code(rtdb_value::errors::WRONG_FAMILY, "The Xact cutover scan expects a shard operation"));
    }
    if !Record::reads(section.schema()) {
        return Err(behind_schema(section.family(), section.schema()));
    }
    let bytes = section.bytes();
    Record::try_decode(bytes)?;
    let wire = wire::Record::decode_live(bytes)?;
    if wire.encode_to_vec() != bytes {
        return Err(invalid("Noncanonical shard operation at the Xact cutover"));
    }
    wire.scan_xact_cutover()
}

fn invalid(message: impl Into<String>) -> Anomaly {
    Anomaly::from_code(rtdb_format::errors::INVALID_LOG_ENVELOPE, message)
}

#[cfg(test)]
mod tests;
