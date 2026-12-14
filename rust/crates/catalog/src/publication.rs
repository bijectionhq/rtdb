use rtdb_fold_core::erasure::LedgerMark;
use crate::PublishRecord;
use rtdb_value::error::Result;
use {rtdb_value::{id::TableRef, coord::Version}, rtdb_value::object::ObjectName};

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
    TaintedInput { name: ObjectName, erase: Version },
    MarkerAboveFloor,
    FloorBeyondCut { floor: Version, at: Version },
    IncompleteBelow(ObjectName),
    HorizonInputMissing(ObjectName),
    HorizonUnflushed,
    /// A `Removed` record names a file that is still live.
    RemovedLive(ObjectName),
    /// The table's leaf pages are not resident: load them with `BoundedCatalog::tries` first.
    NotResident(TableRef),
    /// The table has no oid: no transaction registered it.
    Unregistered(TableRef),
    /// A publication names an oid the registry gives no table.
    UnregisteredOid(u32),
    /// SHARD-v2 R60 P1 (R1): an input admitted before the `Place` of a merge still pending at this version reads cells the
    /// merge moves; it is decided again once the merge's `Adopted` composed it.
    MergePending(Version),
    /// SHARD-v2 R60 P1 (T2): an input's owned-cells mask changed after the publication's planning cut.
    InputMaskChanged(ObjectName),
    /// SHARD-v2 R60 P1: a merge's `Adopted` names a `Place` this catalog holds no pending merge of, nor a composed one.
    MergeNotPending(Version),
}


/// A publication planned against the erase ledgers the builder read.
pub struct PublicationRequest {
    record: PublishRecord,
    planned: LedgerMark,
}

impl PublicationRequest {
    pub fn new(record: PublishRecord, planned: LedgerMark) -> Self {
        Self { record, planned }
    }

    pub fn record(&self) -> &PublishRecord { &self.record }

    pub fn planned(&self) -> &LedgerMark { &self.planned }

    pub fn planned_record(&self) -> Result<PublishRecord> {
        self.record.clone().planned_under(&self.planned.0)
    }

    pub fn into_planned(self) -> Result<(PublishRecord, LedgerMark)> {
        Ok((self.record.planned_under(&self.planned.0)?, self.planned))
    }
}
