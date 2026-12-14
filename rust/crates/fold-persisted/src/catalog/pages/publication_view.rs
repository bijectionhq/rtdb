use rtdb_catalog::{Decision, PublishRecord};
use rtdb_value::{coord::Version, error::{Anomaly, Result}, timestamp::Timestamp};
use crate::catalog::BoundedCatalog;

/// The catalog and the limits that must hold at the ordering point.
pub struct PublicationView<'a> {
    pub catalog: &'a BoundedCatalog,
    pub compaction_horizon: Timestamp,
    pub last_restore: Option<Version>,
}

impl PublicationView<'_> {
    pub fn decide(&self, at: Version, record: &PublishRecord) -> Result<Decision> {
        check_bounds(record, self.compaction_horizon, self.last_restore)?;
        self.catalog.decide(at, record).into_table()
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
    use rtdb_catalog::publish::Publication;
    use rtdb_value::object::ObjectName;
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
