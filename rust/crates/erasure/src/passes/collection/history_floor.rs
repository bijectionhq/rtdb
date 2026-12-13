use logkeeper_contract::{Head, Versioned};
use rtdb_fold_persisted::durable_roots::{self, ColdRoot, RootRef};
use rtdb_format::log_record::shard::ShardId;
use rtdb_log::{DatabaseLog, restorable_floor::RetainedHistory};
use rtdb_unit_store::reclaim_ledger::segment_collection_frontier;
use rtdb_value::coord::Version;

use super::*;

/// A shard's settled prefix on Home's version line.
/// SHARD supplies this after joining all storage incarnations of the shard through the named placement epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShardCollectionEvidence {
    pub shard: ShardId,
    pub owner_epoch: u64,
    pub collected_before: Version,
}

fn certified_collection_version(
    candidate: Version, already_collected: Version, settled: logkeeper_contract::Lsn, bound: logkeeper_contract::Lsn,
) -> Option<Version> {
    (settled >= bound && candidate > already_collected).then_some(candidate)
}

impl ByReachability {
    /// A due wakes a cold database only when an explicit raise needs writer work.
    pub async fn history_writer_needed(&self, storage: &ErasureStorage, log: &DatabaseLog, head: &Versioned<Head>) -> Result<bool> {
        let history = RetainedHistory::from_head(head).map_err(rtdb_log::log_error)?;
        if matches!(head.value, Head::End { .. }) || history.in_force.position == history.collected_before {
            return Ok(false);
        }
        let store = storage.store().as_ref();
        let db = log.database();
        let Some(ColdRoot::Root(root)) = durable_roots::newest_cold(store, db).await? else { return Ok(false) };
        let reader = Reclamation::over(storage, KeeperTime::new(log));
        let catalog = reader.collection_catalog(db, &root).await?;
        let Some(meta) = storage.open_head(&catalog)? else { return Ok(false) };
        let Some(raised) = meta.raised_floor() else { return Ok(false) };
        if catalog.listed_roots().len() != 0 || meta.placed() {
            return Ok(false);
        }
        let at = raised.position.min(history.in_force.position);
        if at <= history.collected_before { return Ok(false); }
        if !root_serves_pruned_floor(&root, &catalog, at, raised.time).await? || meta.fork_edge().is_some() {
            return Ok(true);
        }
        if let Some(checkpoint) = head.value.checkpoint() {
            return Ok(log.parked_undropped(checkpoint).await.map_err(rtdb_log::log_error)?.is_some());
        }
        Ok(false)
    }
}

impl Reclamation<'_> {
    /// Publishes a clean pass's evidence on the observed head.
    /// Returns whether collection still owes work on the explicit raise in that head's catalog.
    pub(super) async fn certify_history_collection(
        &self, log: &DatabaseLog, head: &Versioned<Head>, retirements_pending: usize,
        shards: &[ShardCollectionEvidence],
    ) -> Result<bool> {
        if matches!(head.value, Head::End { .. }) { return Ok(false); }
        let history = RetainedHistory::from_head(head).map_err(rtdb_log::log_error)?;
        if history.in_force.position == history.collected_before { return Ok(false); }
        let db = log.database();
        let store = self.storage.store().as_ref();
        let records = CollectionRecords::new(store);
        let Some(registry) = records.read_root_register(db).await? else { return Ok(false) };
        let objects = durable_roots::root_objects(store, db).await?;
        let Some(newest) = objects.iter().rev().find_map(|(_, root)| match root {
            ColdRoot::Root(root) if registry.root_published().any(|at| at == root_identity(root)) => Some(root),
            _ => None,
        }) else { return Ok(false) };
        let catalog = self.collection_catalog(db, newest).await?;
        let Some(meta) = self.storage.open_head(&catalog)? else { return Ok(false) };
        let Some(raised) = meta.raised_floor() else { return Ok(false) };
        let required = if !meta.placed() && catalog.listed_roots().len() == 0 {
            raised.position.min(history.in_force.position)
        } else if history.in_force.time_micros == Some(raised.time.0) {
            history.in_force.position
        } else {
            return Ok(true);
        };
        if required <= history.collected_before { return Ok(false); }
        if meta.placed() && !self.lost_owners_settled(db, meta.succeeds_loss()).await? {
            return Ok(true);
        }
        let archive = rtdb_unit_store::seal_archive::Archive::new(store, self.storage.domain_name(), db);
        let Some(archive_bound) = archive_floor_bound(&archive, Some(head), self.storage.frame_facts()).await? else { return Ok(true); };
        if retirements_pending != 0
            || meta.fork_edge().is_some()
            || self.storage.fork_staging(rtdb_store::register::Db(db))?.has_writers().await?
            || !archive.retired(archive_bound).await?.is_empty()
            || !root_serves_pruned_floor(newest, &catalog, required, raised.time).await?
        {
            return Ok(true);
        }
        for (_, root) in &objects {
            match root {
                ColdRoot::Root(root) if root_identity(root) == root_identity(newest) => {}
                ColdRoot::Root(root) => {
                    if root.root_publish.writer_history_floor < required {
                        return Ok(true);
                    }
                    let copy = match self.collection_catalog(db, root).await {
                        Ok(copy) => copy,
                        Err(error) if error.category() == rtdb_value::error::AnomalyCategory::NotFound => return Ok(true),
                        Err(error) => return Err(error),
                    };
                    if !root_serves_pruned_floor(root, &copy, required, raised.time).await? {
                        return Ok(true);
                    }
                }
                ColdRoot::Empty { .. } => {}
                ColdRoot::Fork(_) => return Ok(true),
            }
        }
        let mut candidate = Version(required);
        let Some(epochs) = self.storage.head_codec().collection_epochs(&meta, &catalog) else {
            return Ok(true);
        };
        for (shard, epoch) in epochs {
            let Some(evidence) = shards.iter().find(|proof| proof.shard == shard && proof.owner_epoch == epoch) else {
                return Ok(true);
            };
            candidate = candidate.min(evidence.collected_before);
        }
        let now = self.time.witness_scope().await?;
        let retirements = records.segment_retirements(db).await?.into_iter().map(|(_, record)| record).collect();
        let settled_lsn = segment_collection_frontier(logkeeper_contract::Lsn(0), now, retirements);
        let Some(candidate) = certified_collection_version(
            candidate, Version(history.collected_before), settled_lsn, archive_bound,
        ) else { return Ok(true); };
        let settled = log.record_collection(head, candidate.0).await.map_err(rtdb_log::write_error)?;
        Ok(settled.collected_before < required)
    }

    /// Whether every retired owner of the lost home `db` succeeds has a published disposal receipt whose key leases are past (SHARD-v2
    /// R60 §2 H5, R1): the receipt of `db`'s history floor claims no copy below it is readable, and an undisposed owner of the lost home
    /// still holds files `db`'s catalog named. True for a database that succeeds no lost home of shards.
    pub(super) async fn lost_owners_settled(&self, db: Uuid, predecessor: Option<[u8; 16]>) -> Result<bool> {
        let Some(lost) = predecessor.map(Uuid::from_bytes) else { return Ok(true); };
        let lineage = self.storage.head_codec().successor_lineage().ok_or_else(|| {
            rtdb_value::error::Anomaly::from_code(rtdb_fold_persisted::errors::FORMAT_UNSUPPORTED,
                "The collection proof requires its installed lineage interpreter")
        })?;
        let store = self.storage.store().as_ref();
        let retired = lineage.retired_members(store, db, lost).await?;
        if retired.is_empty() {
            return Ok(true);
        }
        let records = CollectionRecords::new(store);
        let now = self.time.witness_scope().await?;
        for owner in retired {
            match records.disposal_settled(owner).await? {
                Some(settled) if settled.lease_deadline.judge(now) == rtdb_log::Verdict::Past => {}
                _ => return Ok(false),
            }
        }
        Ok(true)
    }

    pub(super) async fn collection_catalog(&self, db: Uuid, root: &RootRef) -> Result<BoundedCatalog> {
        let cache = crate::storage::page_cache(self.storage.options().cache_bytes, &self.storage.options().memory);
        BoundedCatalog::install(
            root_ref(db, root.root_publish.through, root.root_publish.root), self.storage.store().clone(),
            self.storage.object_names(db).await?, cache, self.storage.head_codec(),
        ).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use logkeeper_contract::Lsn as LogLsn;

    #[test]
    fn a_collection_receipt_requires_the_physical_prefix_under_its_version() {
        assert_eq!(certified_collection_version(Version(47), Version(42), LogLsn(6), LogLsn(7)), None);
        assert_eq!(certified_collection_version(Version(47), Version(42), LogLsn(7), LogLsn(7)), Some(Version(47)));
        assert_eq!(certified_collection_version(Version(47), Version(42), LogLsn(49), LogLsn(50)), None);
        assert_eq!(certified_collection_version(Version(42), Version(42), LogLsn(50), LogLsn(50)), None);
    }
}

pub(super) fn root_identity(root: &RootRef) -> RegisteredRoot {
    (root.root_publish.through.0, root.root_publish.root)
}

pub(super) async fn root_serves_pruned_floor(
    root: &RootRef, catalog: &BoundedCatalog, position: u64, time: Timestamp,
) -> Result<bool> {
    if root.root_publish.writer_history_floor < position || root.root_publish.reader_lease_floor < time {
        return Ok(false);
    }
    catalog.history_pruned_through(time).await
}
