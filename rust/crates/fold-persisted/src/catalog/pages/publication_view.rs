use rtdb_catalog::{Decision, PublicationRequest, PublishRecord, account::Grants};
use rtdb_fold_core::{erasure::LedgerMark, temporal::time_map::is_receipts_table};
use rtdb_storage_encoding::coord::Version;
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_storage_encoding::id::TableRef};
use crate::{catalog::BoundedCatalog, history::DbHead};
use super::publication_step::{Bounds, bounds, permits_drop, permits_reclaim};

/// The catalog and the limits that must hold at the ordering point.
pub struct PublicationView<'a> {
    pub catalog: &'a BoundedCatalog,
    pub meta: &'a DbHead,
    pub compaction_horizon: Timestamp,
}

impl PublicationView<'_> {
    pub fn decide(&self, at: Version, request: &PublicationRequest) -> Result<Decision> {
        let record = request.record();
        let last_restore = self.meta.last_restore_marker();
        check_bounds(record, self.compaction_horizon, last_restore, self.meta.effective_retry_floor())?;
        let decision = self.catalog.decide(at, record).into_table()?;
        if decision != Decision::Applied { return Ok(decision); }
        if !drops_only_dead(self.catalog, self.meta, record, self.compaction_horizon) {
            return Err(Anomaly::from_code(crate::errors::HORIZON_ABOVE_HOLDS,
                "The publication drops rows of a table that a read before its last drop can still show"));
        }
        // The catalog alone compared the counts, on every replay too. The reasons it cannot judge are judged here, once,
        // before the record is ordered.
        let unaccounted = self.catalog.unaccounted(record, |table, capped_at, erase| {
            granted(table, self.meta.inherited_file_cap(table, capped_at).is_some(), erase, request.planned())
        }).map_err(|refusal| Anomaly::from_code(crate::errors::UNREGISTERED_TABLE, format!("A rewrite's table has no catalog: {:?}", refusal.0)))?;
        Ok(unaccounted.unwrap_or(decision))
    }
}

/// The reasons that the head and the planned ledgers leave open for a row of a file of `table`, where `recorded` says
/// whether an input records an erase.
///
/// An erase that a rewrite read was in one of its inputs when that input was published, or an erase patched it in. A patch
/// belongs to an entry of a ledger of the lineage, and an entry past the planned ones refuses the record before it is
/// ordered. So where the planned ledgers hold no entry, no page was patched, and the inputs' own records decide.
fn granted(table: &TableRef, capped: bool, recorded: bool, planned: &LedgerMark) -> Grants {
    let receipts = is_receipts_table(table);
    let erased = planned.has_erase();
    let grants = Grants { cap: capped, retry_floor: receipts, mask: erased, marker: recorded || erased, ..Grants::every() };
    if receipts { grants.of_receipts() } else { grants }
}

/// Whether every receipt `record` leaves out had a horizon that `retry_floor`, the bound a head folded, already passed.
/// A head below it would report such a key absent and could decide it again, so replay asks this of each record it reads.
pub fn reclaims_below(record: &PublishRecord, retry_floor: Option<Timestamp>) -> bool {
    permits_reclaim(record.retry_floor().map(|floor| (floor.0).0), retry_floor.map(|time| time.0))
}

/// Whether every row that `record` leaves out as hidden by a drop is below what the definitions of `meta` hide from each
/// read at or after `horizon`. A bound that no head gives any more only refuses the record. Replay asks this again.
pub fn drops_only_dead(catalog: &BoundedCatalog, meta: &DbHead, record: &PublishRecord, horizon: Timestamp) -> bool {
    let claim = record.dropped_below().map(|below| (below.0).0);
    let dead = claim.and_then(|_| catalog.published_table(record).ok()).and_then(|table| meta.dead_below(table, horizon));
    permits_drop(claim, dead.map(|at| at.0))
}

fn check_bounds(
    record: &PublishRecord, compaction_horizon: Timestamp, last_restore: Option<Version>, retry_floor: Option<Timestamp>,
) -> Result<()> {
    let publication = record.publication();
    match bounds(
        publication.horizon.map(|first| first.0), compaction_horizon.0, !publication.inputs.is_empty(), publication.base.0,
        last_restore.map(|at| at.0),
    ) {
        Bounds::Kept => {}
        Bounds::AboveHolds => return Err(Anomaly::from_code(crate::errors::HORIZON_ABOVE_HOLDS,
            "The publication drops versions a hold or the history floor still keeps")),
        Bounds::BeforeRestore => return Err(Anomaly::from_code(crate::errors::PUBLISH_BEFORE_RESTORE,
            "The job was planned before a restore, so it read the restored files uncapped")),
    }
    if !reclaims_below(record, retry_floor) {
        return Err(Anomaly::from_code(crate::errors::HORIZON_ABOVE_HOLDS,
            "The publication drops receipts whose retries this database has not witnessed to be over"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_catalog::publish::Publication;
    use rtdb_storage_encoding::object::ObjectName;
    use rtdb_storage_encoding::coord::Lsn;

    fn record(inputs: Vec<ObjectName>, horizon: Option<Timestamp>) -> PublishRecord {
        PublishRecord::fixture(&Publication {
            table_oid: 1, base: Lsn(4), inputs, horizon,
            tail: None, outputs: Vec::new(), absorbs_erase: None,
        }, Vec::new()).unwrap()
    }

    #[test]
    fn a_publication_cannot_pass_the_held_horizon_or_use_inputs_built_before_restore() {
        let input = ObjectName { space: rtdb_storage_encoding::object::ObjectSpace::from_bytes([1; 32]), seq: 0 };
        let rewrite = record(vec![input], Some(Timestamp(10)));
        assert_eq!(
            check_bounds(&rewrite, Timestamp(9), None, None).unwrap_err().code.name,
            "rtdb/horizon-above-holds",
        );
        assert_eq!(
            check_bounds(&rewrite, Timestamp(10), Some(Version(5)), None).unwrap_err().code.name,
            "rtdb/publish-before-restore",
        );
        assert!(check_bounds(&rewrite, Timestamp(10), Some(Version(4)), None).is_ok());
        assert!(check_bounds(&record(Vec::new(), None), Timestamp(9), Some(Version(5)), None).is_ok());
    }

    #[test]
    fn a_rewrite_needs_evidence_for_each_bound_it_uses() {
        assert!(permits_reclaim(None, None));
        assert!(!permits_reclaim(Some(i64::MIN), None));
        assert!(permits_reclaim(Some(-1), Some(-1)));
        assert!(!permits_reclaim(Some(0), Some(-1)));
        assert!(permits_drop(None, None));
        assert!(!permits_drop(Some(0), None));
        assert!(permits_drop(Some(0), Some(0)));
        assert!(!permits_drop(Some(u64::MAX), Some(u64::MAX - 1)));
        assert!(permits_drop(Some(u64::MAX), Some(u64::MAX)));
    }

    #[test]
    fn a_receipt_is_reclaimed_only_below_the_time_the_writer_witnessed() {
        let input = ObjectName { space: rtdb_storage_encoding::object::ObjectSpace::from_bytes([1; 32]), seq: 0 };
        let mut wire = record(vec![input], None).wire().clone();
        wire.retry_floor = Some(20);
        let reclaimed = PublishRecord::try_from(wire).unwrap();
        for (witnessed, refused) in [(None, true), (Some(Timestamp(19)), true), (Some(Timestamp(20)), false)] {
            assert_eq!(check_bounds(&reclaimed, Timestamp(0), None, witnessed).is_err(), refused);
        }
    }

    #[test]
    fn a_reason_stays_open_only_where_the_head_or_the_ledgers_give_it() {
        let docs = TableRef::new("public", "docs");
        let receipts = rtdb_fold_core::temporal::time_map::receipts_table();
        let (clean, erased) = (LedgerMark(vec![([1; 16], None)]), LedgerMark(vec![([1; 16], Some(3))]));
        let every = Grants::every();
        let later = LedgerMark(vec![([1; 16], None), ([2; 16], Some(0))]);
        assert_eq!(granted(&docs, true, false, &later), Grants { retry_floor: false, ..every });
        assert_eq!(granted(&receipts, true, false, &later), every.of_receipts());
        assert_eq!(granted(&docs, true, false, &erased), Grants { retry_floor: false, ..every }, "a patched page holds an erase no file records");
        assert_eq!(granted(&docs, false, true, &clean), Grants { cap: false, mask: false, retry_floor: false, ..every });
        assert_eq!(granted(&docs, false, false, &clean), Grants { cap: false, mask: false, marker: false, retry_floor: false, ..every });
        assert_eq!(granted(&receipts, true, true, &erased), every.of_receipts());
    }
}
