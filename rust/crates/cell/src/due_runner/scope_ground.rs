//! What a node runs a database's scoped-erase jobs over (SHARD-v2 §5.1 R56): the purge receipts the shard writer's jobs read
//! through ([`rtdb_shard::PurgeReceipts`]), read from the erase ledger and the erase's progress records, the settlement the adapter
//! answers `Purged` by ([`rtdb_database::purge_landed`], R1), so a receipt that landed is the one a caller of `erase_status` is
//! given.
//!
//! The anchor table a root names is written by the shard runtime's own flush from the compacted live rows (SHARD-v2 §5.1 §2), so
//! the node supplies no ground for it. The rows a database wrote before its first `Place` are registered by home's scan at its
//! first split, which runs in the shard runtime ([`rtdb_shard::HomeFiles`]), not here.

use std::collections::BTreeSet;
use std::sync::Arc;

use async_trait::async_trait;
use rtdb_shard::PurgeReceipts;
use rtdb_value::{error::Result, unit_digest::UnitAnchorKey};
use rtdb_writer::{DatabaseOpener, due::PlacedScopeJobDue};
use uuid::Uuid;

/// The purge receipts of one database's erases, read from its erase ledger and progress records alone (SHARD-v2 §2, R1).
pub(crate) struct LedgerReceipts {
    opener: DatabaseOpener,
    issuer: Uuid,
}

impl LedgerReceipts {
    pub(crate) fn for_issuer(opener: DatabaseOpener, issuer: Uuid) -> Self { Self { opener, issuer } }
}

#[async_trait]
impl PurgeReceipts for LedgerReceipts {
    async fn purged(&self, positions: &BTreeSet<u64>) -> Result<BTreeSet<u64>> {
        let site = self.opener.reader_database(self.issuer).await?.erase_site().await?;
        let mut landed = BTreeSet::new();
        for position in positions {
            if rtdb_database::purge_landed(&site, *position).await? {
                landed.insert(*position);
            }
        }
        Ok(landed)
    }
}

/// Runs an exact due at the currently held Home seat.
pub(crate) async fn run(
    writer: &rtdb_writer::WriterHandle, opener: &DatabaseOpener, issuer: Uuid, due: &PlacedScopeJobDue,
) -> Result<super::node_executor::ScopeJobLeft> {
    use rtdb_shard::{ScopeJobs, WriterShards as _};

    let jobs = ScopeJobs { receipts: Arc::new(LedgerReceipts::for_issuer(opener.clone(), issuer)) };
    writer.run_scope_job(*due, jobs).await.map(job_left)
}

pub(crate) fn job_left(report: rtdb_shard::JobsReport) -> super::node_executor::ScopeJobLeft {
    use super::node_executor::ScopeJobLeft;

    if report.elsewhere {
        return ScopeJobLeft::Elsewhere;
    }
    match (report.until, report.waiting) {
        (Some(until), _) => ScopeJobLeft::Until(until.0),
        (None, true) => ScopeJobLeft::Waiting,
        (None, false) => ScopeJobLeft::Nothing,
    }
}

/// Reaches the pool's compaction dues from durable progress without taking a writer seat.
pub(crate) struct ScopeSettlement(DatabaseOpener);

impl ScopeSettlement {
    pub(crate) fn over(opener: DatabaseOpener) -> Self { Self(opener) }
}

#[async_trait]
impl rtdb_erasure::SettlementInputs for ScopeSettlement {
    async fn written(&self, issuer: Uuid, erase: u64, retired_anchors: Option<&BTreeSet<UnitAnchorKey>>) -> Result<()> {
        after_settlement_input(&self.0, issuer, erase, retired_anchors).await
    }
}

/// Rechecks the affected purge receipts after an input became durable. A later erase's discharge can also settle an
/// earlier erase's receipt, so the existing compaction keys nominate earlier receipts to recheck.
pub(crate) async fn after_settlement_input(
    opener: &DatabaseOpener, issuer: Uuid, changed: u64, retired_anchors: Option<&BTreeSet<UnitAnchorKey>>,
) -> Result<()> {
    use logkeeper_contract::{Head, Refusal};
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_store::register::Db;

    let (Some(reporter), Some(pools)) = (opener.due_reporter(), opener.owner_pool_resolver()) else { return Ok(()) };
    let changed_anchors = match retired_anchors {
        Some(anchors) => anchors.clone(),
        None => settlement_anchors(opener, issuer, changed).await?,
    };
    use rtdb_writer::due::OwedScope;
    let existing: Vec<_> = reporter.armed_scope_jobs(issuer).await?.into_iter()
        .filter(|due| due.job == OwedScope::Compaction).collect();
    if existing.is_empty() && changed_anchors.is_empty() {
        return Ok(());
    }
    let positions: BTreeSet<_> = existing.iter().map(|due| due.erase).filter(|erase| *erase <= changed)
        .chain(std::iter::once(changed)).collect();
    let site = opener.reader_database(issuer).await?.erase_site().await?;
    for erase in positions {
        if !rtdb_database::purge_landed(&site, erase).await? { continue; }
        let now = opener.settings().wall.now().as_micros();
        for due in reporter.armed_scope_jobs(issuer).await?.into_iter().filter(|due| due.job == OwedScope::Compaction && due.erase == erase) {
            reporter.arm_scope_job(issuer, due, now).await?;
        }
        let anchors = if erase == changed { changed_anchors.clone() } else { settlement_anchors(opener, issuer, erase).await? };
        if anchors.is_empty() { continue; }
        let log = pools.owner_pool(Db(issuer), issuer).await?.database(issuer);
        let observed = match log.head().await {
            Ok(observed) if !matches!(&observed.value, Head::End { .. }) => observed,
            Ok(_) | Err(Refusal::NotFound) => continue,
            Err(error) => return Err(rtdb_log::log_error(error)),
        };
        let buffers = opener.buffers();
        let durable = opener.reader_at_head(log, observed, buffers.object_store().as_ref(), None).await?
            .confirmed_head().await?;
        let placement = durable.meta.shard_placement();
        let owners: BTreeSet<_> = anchors.iter().map(|anchor| placement.owner(anchor.cell()).shard).collect();
        for shard in owners {
            let database = if shard == ShardId::HOME { issuer } else {
                placement.stream_of(shard).ok_or_else(|| rtdb_value::error::Anomaly::from_code(
                    rtdb_writer::errors::INCOMPLETE, "The current anchor owner has no stream database",
                ))?.database()
            };
            let due = PlacedScopeJobDue::compaction(shard, database, erase);
            reporter.arm_scope_job(issuer, due, now).await?;
        }
    }
    Ok(())
}

async fn settlement_anchors(opener: &DatabaseOpener, issuer: Uuid, at: u64) -> Result<BTreeSet<UnitAnchorKey>> {
    match rtdb_fold_persisted::ledger::erase_ledger::written_entry(opener.store(), opener.domain_name(), issuer, at).await {
        Ok(entry) => Ok(entry.map(|entry| entry.anchors).unwrap_or_default()),
        Err(error) if error.code == rtdb_fold_persisted::errors::ERASE_RETIRED => Ok(BTreeSet::new()),
        Err(error) => Err(error),
    }
}
