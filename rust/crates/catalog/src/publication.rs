use rtdb_fold_core::erasure::LedgerMark;
use crate::PublishRecord;
use rtdb_value::error::Result;
use rtdb_value::{coord::Version, object::ObjectName};

/// The outcome of deciding a publication against a table's catalog.
/// Every variant other than `Applied` leaves the catalog unchanged.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Decision {
    Applied,
    AlreadyApplied,
    TableRetired,
    Empty,
    BaseNotBeforePublication,
    InputNotLive(ObjectName),
    OutputNotFresh(ObjectName),
    InvalidHeldEvidence(ObjectName),
    TailMismatch,
    InvalidErasureWitness(Version),
    InvalidErasurePosition { erase: Version, applying: Version, catalog: Version },
    ErasedSincePlan(Version),
    /// The record's count of an input is not the count the catalog holds for it, or leaves out a row for a reason the
    /// catalog knows not to apply.
    Unaccounted { name: ObjectName, recorded: u64, read: u64 },
    TaintedInput { name: ObjectName, erase: Version },
    MarkerAboveFloor,
    FloorBeyondCut { floor: Version, at: Version },
    IncompleteBelow(ObjectName),
    HorizonInputMissing(ObjectName),
    /// A `Removed` record names a file that is still live.
    RemovedLive(ObjectName),
    /// SHARD-v2 R60 P1 (R1): an input admitted before the `Place` of a merge still pending at this version reads cells the
    /// merge moves; it is decided again once the merge's `Adopted` composed it.
    MergePending(Version),
    /// SHARD-v2 R60 P1 (T2): an input's owned-cells mask changed after the publication's planning cut.
    InputMaskChanged(ObjectName),
}


/// A publication planned against the erase ledgers the builder read.
#[derive(Clone)]
pub struct PublicationRequest {
    record: PublishRecord,
    planned: LedgerMark,
}

impl PublicationRequest {
    pub fn prepare(record: PublishRecord, planned: LedgerMark) -> Result<Self> {
        Ok(Self { record: record.planned_under(&planned.0)?, planned })
    }

    pub fn record(&self) -> &PublishRecord { &self.record }

    /// The newest entry of each erase ledger the build applied.
    pub fn planned(&self) -> &LedgerMark { &self.planned }

    pub fn witnessing_erase(self, erase: Version) -> Result<Self> {
        Ok(Self { record: self.record.witnessing_erase(erase)?, planned: self.planned })
    }

    pub fn into_parts(self) -> (PublishRecord, LedgerMark) { (self.record, self.planned) }
}
