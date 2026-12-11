use rtdb_fold_core::erasure::LedgerMark;
use crate::catalog::PublishRecord;
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};

use crate::catalog::BoundedCatalog;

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

/// The catalog and the limits that must hold at the ordering point.
pub struct PublicationView<'a> {
    pub catalog: &'a BoundedCatalog,
    pub compaction_horizon: Timestamp,
    pub last_restore: Option<Version>,
}

impl PublicationView<'_> {
    pub fn decide(&self, at: Version, record: &PublishRecord) -> Result<Decision> {
        check_bounds(record, self.compaction_horizon, self.last_restore)?;
        Ok(self.catalog.decide(at, record))
    }
}

fn check_bounds(record: &PublishRecord, compaction_horizon: Timestamp, last_restore: Option<Version>) -> Result<()> {
    let publication = record.publication();
    if publication.horizon.is_some_and(|horizon| horizon > compaction_horizon) {
        return Err(Anomaly::from_code(crate::errors::HORIZON_ABOVE_HOLDS,
            "The publication drops versions a hold or the history floor still keeps"));
    }
    if !publication.inputs.is_empty() && last_restore.is_some_and(|at| publication.base.0 < at.0) {
        return Err(Anomaly::from_code(crate::errors::PUBLISH_BEFORE_RESTORE,
            "The job was planned before a restore, so it read the restored files uncapped"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use {crate::catalog::publish::Publication};
    use rtdb_value::coord::Lsn;

    fn record(inputs: Vec<ObjectName>, horizon: Option<Timestamp>) -> PublishRecord {
        PublishRecord::new(&Publication {
            table_oid: 1, base: Lsn(4), inputs, horizon,
            tail: None, outputs: Vec::new(), drop_markers_below: None, absorbs_erase: None,
        }, Vec::new()).unwrap()
    }

    #[test]
    fn a_publication_cannot_pass_the_held_horizon_or_use_inputs_built_before_restore() {
        let input = ObjectName { space: rtdb_value::object::ObjectSpace::from_bytes([1; 32]), seq: 0 };
        let rewrite = record(vec![input], Some(Timestamp(10)));
        assert_eq!(
            check_bounds(&rewrite, Timestamp(9), None).unwrap_err().code.name,
            "rtdb/horizon-above-holds",
        );
        assert_eq!(
            check_bounds(&rewrite, Timestamp(10), Some(Version(5))).unwrap_err().code.name,
            "rtdb/publish-before-restore",
        );
        assert!(check_bounds(&rewrite, Timestamp(10), Some(Version(4))).is_ok());
        assert!(check_bounds(&record(Vec::new(), None), Timestamp(9), Some(Version(5))).is_ok());
    }
}
