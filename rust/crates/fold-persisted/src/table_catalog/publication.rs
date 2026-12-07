use rtdb_fold_core::erase_mask::LedgerMark;
use rtdb_format::PublishRecord;
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};

use crate::pages::BoundedCatalog;

use {rtdb_value::{id::TableRef, coord::Version}, rtdb_budget::kernel::ObjectName};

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
    TailMismatch,
    InvalidErasureWitness(Version),
    InvalidErasurePosition { erase: Version, applying: Version, catalog: Version },
    ErasedSincePlan(Version),
    TaintedInput { name: ObjectName, erase: Version },
    /// An output's custody index excludes a group its publication's filter set does not name.
    UnbackedCustodyExclusion(ObjectName),
    MarkerAboveFloor,
    FloorBeyondCut { floor: Version, at: Version },
    IncompleteBelow(ObjectName),
    HorizonInputMissing(ObjectName),
    /// A `Removed` record names a file that is still live.
    RemovedLive(ObjectName),
    /// The table's leaf pages are not resident: load them with `BoundedCatalog::tries` first.
    NotResident(TableRef),
    /// The table has no oid: no transaction registered it.
    Unregistered(TableRef),
    /// A publication names an oid the registry gives no table.
    UnregisteredOid(u32),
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
        return Err(Anomaly::incorrect("rtdb/horizon-above-holds",
            "The publication drops versions a hold or the history floor still keeps"));
    }
    if !publication.inputs.is_empty() && last_restore.is_some_and(|at| publication.base.0 < at.0) {
        return Err(Anomaly::incorrect("rtdb/publish-before-restore",
            "The job was planned before a restore, so it read the restored files uncapped"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_budget::kernel::{DatabaseId, Publication};
    use rtdb_value::coord::Lsn;

    fn record(inputs: Vec<ObjectName>, horizon: Option<Timestamp>) -> PublishRecord {
        PublishRecord::new(&Publication {
            table_oid: 1, base: Lsn(4), inputs, horizon,
            tail: None, outputs: Vec::new(), drop_markers_below: None, absorbs_erase: None,
        }, Vec::new()).unwrap()
    }

    #[test]
    fn a_publication_cannot_pass_the_held_horizon_or_use_inputs_built_before_restore() {
        let input = ObjectName { database_id: DatabaseId([1; 32]), seq: 0 };
        let rewrite = record(vec![input], Some(Timestamp(10)));
        assert_eq!(
            check_bounds(&rewrite, Timestamp(9), None).unwrap_err().code,
            "rtdb/horizon-above-holds",
        );
        assert_eq!(
            check_bounds(&rewrite, Timestamp(10), Some(Version(5))).unwrap_err().code,
            "rtdb/publish-before-restore",
        );
        assert!(check_bounds(&rewrite, Timestamp(10), Some(Version(4))).is_ok());
        assert!(check_bounds(&record(Vec::new(), None), Timestamp(9), Some(Version(5))).is_ok());
    }
}
