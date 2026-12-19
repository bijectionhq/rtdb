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

use std::sync::Arc;

use rtdb_catalog::{ColdEraseSettlement, ColdManifestSummary, PublishRecord};
use rtdb_fold_persisted::head::HeadState;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::{coord::Version, error::{Anomaly, Result}, id::TableRef, timestamp::Timestamp};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use rtdb_fold_core::erasure::LedgerMark;

use super::{DomainJobs, JobRequest, JobRoot};
use crate::allocation::FreshNames;

/// The erase job's evidence of what it covered, read as stored: owned by the erasure subsystem, whose progress records
/// this crate cannot name.
#[async_trait::async_trait]
pub trait ErasureCoverage: Send + Sync {
    /// The lines a cold manifest of `table` settled through `after` waits on to settle through `through`, the table's
    /// latest erase: each erase of `database`'s ledger at a position in `(after, through]` that names `table` (an erase
    /// whose entry retirement already collected owes no line: only a landed purge receipt retires it), and `through` itself, in increasing
    /// position order. Each carries the keeper-witnessed time the erase job's audit settled the erase with `database`
    /// covered, or `None` while it has not.
    async fn lines(
        &self, store: &UnitStore, domain: &str, database: Uuid, table: &TableRef, after: Version, through: Version,
    ) -> Result<Vec<(u64, Option<Timestamp>)>>;
}

impl DomainJobs {
    /// The manifests of `table`'s cold archive at `head` whose erase settlement lags the table's latest erase: each owes
    /// a settlement before any section or backfill over its runs plans.
    pub(in crate::jobs) fn owed_cold_erasure<'a>(head: &'a HeadState, table: &TableRef) -> Vec<&'a ColdManifestSummary> {
        let catalog = head.catalog();
        if catalog.retirement(table).is_some() { return Vec::new(); }
        let Some(erase) = catalog.last_erase(table) else { return Vec::new() };
        head.cold_archive(table).map_or_else(Vec::new, |archive| archive.unsettled_manifests(erase))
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

    /// Builds the successor of `table`'s cold manifest `manifest` settling its runs' erasure through the table's latest
    /// erase, once every line is proved; `None` while one is owed, or once the manifest no longer lags.
    #[expect(clippy::too_many_arguments, reason = "the job's coordinates and its publication store, as `execute_job` holds them")]
    pub(in crate::jobs) async fn build_cold_erasure(
        &self, db_id: Uuid, root: JobRoot, head: &HeadState, table: &TableRef, manifest: &str,
        store: &Arc<UnitStore>, cancellation: &CancellationToken,
    ) -> Result<Option<PublishRecord>> {
        let catalog = head.catalog();
        let Some(erase) = catalog.last_erase(table) else { return Ok(None) };
        let Some(summary) = Self::owed_cold_erasure(head, table).into_iter()
            .find(|summary| summary.manifest_key.as_str() == manifest).cloned()
            else { return Ok(None) };
        let lines = self.coverage.lines(
            self.store.as_ref(), self.domain.as_str(), db_id, table, summary.erase_settled_through, erase,
        ).await?;
        let Some(settled) = ColdEraseSettlement::settle(erase, lines)? else { return Ok(None) };
        let loaded = rtdb_catalog::read_cold_manifest(self.store.as_ref(), &summary.manifest_key, &self.memory).await?;
        if loaded.summary(summary.manifest_key.clone())? != summary {
            return Err(Anomaly::from_code(rtdb_catalog::errors::COLD_MANIFEST, "A cold manifest differs from its root's archive"));
        }
        let successor_key = rtdb_blob::key::ObjectKey::new(FreshNames::new().next().to_string()).map_err(crate::invalid)?;
        let oid = catalog.table_catalog().require_entry(table)?.oid;
        let record = PublishRecord::cold_erase_settlement_of(
            oid, catalog.at(), *db_id.as_bytes(), table, root.digest, root.through, root.frontier(),
            &summary.manifest_key, &loaded, &successor_key, &settled,
        )?;
        let successor = &record.cold_successor().expect("a cold manifest's successor").successor;
        rtdb_catalog::put_cold_manifest(store.as_ref(), successor_key, successor).await?;
        if cancellation.is_cancelled() { return Err(crate::closed()); }
        Ok(Some(record))
    }
}
