//! The maintenance of a shard's own catalog (SHARD-v2 §2, §5.1 K11): each shard other than home flushes into a catalog of its
//! own, so its files are compacted, rewritten by the physical removal of closed units and given their derived files there, by
//! its own writer, as home's are in home's catalog.
//!
//! - **Planning.** The database's job loop plans at home's root and then at the newest root each shard running here published
//!   ([`Sharded::owner_job_roots`]); a worker reads that root under the shard's catalog id and builds the job over its files. Every
//!   output a job writes carries its Bloom filter and its exact `unit.set` sidecar as at home (a compaction's, and the K11
//!   rewrite's, are written beside their data object), so no file of a shard's catalog stays a K11 candidate for every unit.
//! - **Publication.** A job's output, or a derived file, is decided by the shard's writer over the shard's catalog at rest, at the
//!   position just above both the shard's applied cut and its catalog's last fold, exactly as home's writer decides one over
//!   home's catalog ([`Sharded::decide_owner_job`]). The erase ledgers are read last, after every other await: a ledger that
//!   moved past the job's plan refuses it `rtdb/publish-ledger-overtaken`, and nothing is folded. An applied one is folded into
//!   the shard's head and rooted at once ([`Sharded::root_owner_job`]): a shard appends no `Publish`, so its root, which home's
//!   next root of roots lists, is what makes it durable, and a crash before it leaves objects no root reaches, which collection
//!   removes as it removes those of a job lost mid-build.
//!
//! A shard seated on another node is not maintained here: its own node's writer runs its jobs. At N = 1 there is no shard other
//! than home and none of this runs.

use rtdb_fold_core::erasure::LedgerMark;
use rtdb_fold_persisted::{
    catalog::{CatalogEvent, Decision, PublicationView, PublishRecord},
    head::HeadState,
};
use rtdb_format::log_record::shard::ShardId;
use rtdb_maintenance::jobs::JobRoot;
use rtdb_value::{coord::Version, error::Result, timestamp::Timestamp};

use super::{Sharded, invalid};

impl Sharded {
    /// The newest root of each shard other than home whose writer runs in this process, as its own catalog holds it: what the
    /// job loop plans that shard's maintenance at, under the database writer's compaction `horizon` and `epoch`.
    pub(crate) fn owner_job_roots(&self, horizon: Timestamp, epoch: u64) -> Vec<JobRoot> {
        self.roots.iter()
            .filter(|(shard, _)| **shard != ShardId::HOME && (self.writers.contains_key(*shard) || self.lanes.contains_key(*shard)))
            .map(|(shard, root)| JobRoot::of_owner(root, self.owner_horizon(*shard, horizon), epoch))
            .collect()
    }

    /// `horizon`, the database writer's compaction horizon, held at or below every pin `owner` keeps in its own head (R76): a named
    /// history hold is the owner's own durable floor, so no job planned or published at its catalog passes the hold's time, whatever
    /// home's horizon says. A shard whose head is not to be read is planned under `horizon` alone.
    fn owner_horizon(&self, owner: ShardId, horizon: Timestamp) -> Timestamp {
        let head = self.writers.get(&owner).map(|writer| writer.head().clone())
            .or_else(|| self.lanes.get(&owner).and_then(|lane| lane.reader().head()));
        head.map_or(horizon, |head| crate::multi::floors::named_floor::owner_horizon(&head.meta, horizon))
    }

    /// Decides `record`, a job's output planned at the own root of `owner`, over that shard's catalog at rest, under `horizon`:
    /// the shard's writer decides it as home's decides one over home's catalog, just above both its applied cut and its catalog's
    /// last fold. Answers the decision and, where it applies, the shard's head with it folded, which nothing installs yet: the
    /// caller reads the erase ledgers last and roots it ([`Self::root_owner_job`]).
    pub(crate) async fn decide_owner_job(
        &mut self, owner: ShardId, record: &PublishRecord, horizon: Timestamp,
    ) -> Result<(Decision, Option<HeadState>)> {
        if owner == ShardId::HOME {
            return Err(invalid("Home's catalog takes its publications through home's writer"));
        }
        self.rest().await?;
        let writer = self.writers.get(&owner).ok_or_else(|| invalid("No writer of that shard runs here"))?;
        let event = CatalogEvent::Publish(record.clone());
        let head = writer.head().make_event_resident(&event).await?;
        rtdb_tx::typed::derive::TypedProjections.check_section_publication(&head, self.factory.buffers(), record).await?;
        let at = Version(writer.applied_through().0.max(head.catalog().at().0).saturating_add(1));
        let last_restore = head.meta.restores().last().map(|restore| Version(restore.at));
        let horizon = crate::multi::floors::named_floor::owner_horizon(&head.meta, horizon);
        let decision = PublicationView { catalog: head.catalog(), compaction_horizon: horizon, last_restore }.decide(at, record)?;
        if decision != Decision::Applied {
            return Ok((decision, None));
        }
        let folded = head.step(at, &event)?;
        Ok((decision, Some(folded)))
    }

    /// Installs `folded`, `owner`'s head with a job's output folded ([`Self::decide_owner_job`]), and roots it: the shard's root
    /// names the output, and home's root of roots lists that root, so the output is durable and a replay opens the shard over it.
    pub(crate) async fn root_owner_job(&mut self, owner: ShardId, folded: HeadState) -> Result<()> {
        let writer = self.writers.get_mut(&owner).ok_or_else(|| invalid("No writer of that shard runs here"))?;
        writer.rebase(folded)?;
        self.flush_shard(owner).await?;
        self.publish().await?;
        Ok(())
    }

    /// The head of `shard`, at rest or as its lane last published it: what a test reads a shard's own catalog from.
    #[cfg(test)]
    pub(crate) fn owner_head(&self, shard: ShardId) -> Option<HeadState> {
        self.writers.get(&shard).map(|writer| writer.head().clone())
            .or_else(|| self.lanes.get(&shard).and_then(|lane| lane.reader().head()))
    }
}

/// Publishes `record`, a job's output planned at the own root of `owner` under the erase ledgers as `planned` records them, into
/// that shard's catalog ([`rtdb_writer::plane::Plane::publish_owner_job`]): decided at the shard's writer, refused
/// `rtdb/publish-ledger-overtaken` where a ledger of the chain moved past `planned` (read last, after every other await), and
/// otherwise held unrooted at `planned` until the database's next root covers it, folded and rooted.
pub(crate) async fn publish_owner_job(
    core: &mut rtdb_writer::WriterCore, owner: ShardId, record: PublishRecord, planned: LedgerMark, horizon: Timestamp,
) -> Result<Decision> {
    use super::ShardedCore as _;
    let (decision, folded) = core.sharded_or_refuse()?.decide_owner_job(owner, &record, horizon).await?;
    let Some(folded) = folded else { return Ok(decision) };
    let ancestors = folded.meta.ancestors().iter().map(|ancestor| uuid::Uuid::from_bytes(ancestor.database_id)).collect();
    if core.ledger_overtaken(ancestors, &planned).await? {
        return Err(rtdb_fold_persisted::ledger::erase_ledger::overtaken_refusal());
    }
    core.erasure_work().masked_under(&planned);
    core.sharded_or_refuse()?.root_owner_job(owner, folded).await?;
    Ok(decision)
}
