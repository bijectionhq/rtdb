//! The production producer of a cold manifest's erase settlement (`spec/erasure.allium` `SettleColdErasure`).
//!
//! An erase steps its table's `last_erase`; a hot file admitted before it is rewritten, but a cold run is never rewritten
//! into the hot catalog. The erase job reaches it where it lies, through the issuer's lineage successors, and its audit
//! reads it as every database of the subtree reads it. Once that audit settled every erase of the database's ledger after
//! a manifest's settlement, the manifest's successor advances `erase_settled_through` to the table's latest erase, so
//! sections and backfills over its runs plan again.
//!
//! The successor is a record that waits (`Logkeeper.Settlement`, `RTDB.Log.Settle.coldSettle`): one line per such erase,
//! proved at the keeper-witnessed time its audit settled it with this database covered; written only once every line is
//! proved ([`rtdb_catalog::ColdEraseSettlement::settle`], its one decider), dated by the latest proof.

#[path = "cold_erasure_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cold_erasure_step;

use std::sync::Arc;

use rtdb_catalog::{ColdEraseSettlement, ColdManifestSummary, ColdPlan, PublishRecord};
use rtdb_fold_persisted::head::HeadState;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::{coord::Version, error::Result, id::TableRef, timestamp::Timestamp};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use rtdb_fold_core::erasure::LedgerMark;

use super::{DomainJobs, JobRequest, JobRoot};

/// The erase job's evidence of what it covered, read as stored: owned by the erasure subsystem, whose progress records
/// this crate cannot name.
#[async_trait::async_trait]
pub trait ErasureCoverage: Send + Sync {
    /// The lines a cold manifest of `table` settled through `after` waits on to settle through `through`, the table's
    /// latest erase: each erase of `database`'s ledger at a position in `(after, through]` that names `table` (an erase
    /// whose entry retirement already collected owes no line: only a landed purge receipt retires it), and `through` itself, in increasing
    /// position order. Each carries the keeper-witnessed time the erase job's audit settled the erase with `database`
    /// covered, or `None` while it has not, or while a root of `database` owes the erase a job that no audit judged. The caller
    /// asks after the root it plans over was published. An offload asks the same for files admitted at `after` or later. Refuses a ledger that lacks an entry in that range.
    async fn lines(
        &self, store: &UnitStore, domain: &str, database: Uuid, table: &TableRef, after: Version, through: Version,
    ) -> Result<Vec<(u64, Option<Timestamp>)>>;
}

impl DomainJobs {
    /// The manifests of `table`'s cold archive at `head` whose erase settlement lags the table's latest erase: each owes
    /// a settlement before any section or backfill over its runs plans.
    pub(in crate::jobs) fn owed_cold_erasure<'a>(head: &'a HeadState, table: &TableRef) -> Vec<&'a ColdManifestSummary> {
        let latest = head.catalog().last_erase(table).map(|erase| erase.0);
        let Some((archive, erase)) = cold_erasure_step::archive_at(head.cold_archive(table), latest) else {
            return Vec::new();
        };
        archive.manifests.iter().filter_map(|summary| {
            cold_erasure_step::owed(summary, summary.needs_erasure_settlement(Version(erase)))
        }).collect()
    }

    /// The requests settling each manifest [`Self::owed_cold_erasure`] names, at `root` under `ledger`.
    pub(in crate::jobs) fn cold_erasure_requests(
        db_id: Uuid, root: JobRoot, ledger: &LedgerMark, head: &HeadState, table: &TableRef,
    ) -> Vec<JobRequest> {
        Self::owed_cold_erasure(head, table).into_iter()
            .map(|summary| JobRequest::cold_erasure(
                *db_id.as_bytes(), root, ledger.clone(), table.clone(), summary.manifest_key.to_string(),
            ))
            .collect()
    }

    fn cold_target<'a>(
        head: &'a HeadState, table: &TableRef, manifest: &str,
    ) -> Option<(&'a ColdManifestSummary, u64, u64)> {
        let latest = head.catalog().last_erase(table).map(|erase| erase.0);
        let (archive, erase) = cold_erasure_step::archive_at(head.cold_archive(table), latest)?;
        archive.manifests.iter().find_map(|summary| {
            let owed = cold_erasure_step::owed(summary, summary.needs_erasure_settlement(Version(erase)));
            let named = cold_erasure_step::key_matches(summary.manifest_key.as_str().as_bytes(), manifest.as_bytes());
            cold_erasure_step::coverage(cold_erasure_step::target(owed, named), summary.erase_settled_through.0, erase)
        })
    }

    /// Builds the successor of `table`'s cold manifest `manifest` settling its runs' erasure through the table's latest
    /// erase, once every line is proved; `None` while one is owed, or once the manifest no longer lags.
    #[expect(clippy::too_many_arguments, reason = "the job's coordinates and its publication store, as `execute_job` holds them")]
    pub(in crate::jobs) async fn build_cold_erasure(
        &self, db_id: Uuid, root: JobRoot, head: &HeadState, table: &TableRef, manifest: &str,
        store: &Arc<UnitStore>, cancellation: &CancellationToken,
    ) -> Result<Option<PublishRecord>> {
        let catalog = head.catalog();
        let Some((summary, after, through)) = Self::cold_target(head, table, manifest) else { return Ok(None) };
        let lines = self.coverage.lines(
            self.store.as_ref(), self.domain.as_str(), db_id, table, Version(after), Version(through),
        ).await?;
        let settlement = ColdEraseSettlement::settle(Version(through), lines)?;
        let Some((summary, settled)) = cold_erasure_step::successor(summary, settlement) else { return Ok(None) };
        let loaded = self.cold_predecessor(summary).await?;
        let successor_key = rtdb_blob::key::ObjectKey::new(store.object_allocator()?.allocate()?.to_string()).map_err(crate::invalid)?;
        let oid = catalog.table_catalog().require_entry(table)?.oid;
        let record = PublishRecord::cold_erase_settlement_of(
            oid, catalog.at(), ColdPlan {
                database: *db_id.as_bytes(), table, root: root.planned(), manifest_key: &summary.manifest_key, manifest: &loaded,
            }, &successor_key, &settled,
        )?;
        cold_erasure_step::staged(Self::stage_cold_successor(store, record, cancellation).await)
    }
}
