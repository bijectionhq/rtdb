use logkeeper_contract::{Head, Versioned};
use rtdb_fold_persisted::placed_roots::{self, ColdRoot, RootRef};
use rtdb_format::log_record::shard::ShardId;
use rtdb_log::{DatabaseLog, restorable_floor::RetainedHistory};
use rtdb_unit_store::collection::segment_collection_frontier;
use rtdb_value::coord::Lsn;

use super::*;

/// A shard's settled prefix on the home head's position line.
/// SHARD supplies this after joining all storage incarnations of the shard through the named placement epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShardCollectionEvidence {
    pub shard: ShardId,
    pub placement_epoch: u64,
    pub collected_before: Lsn,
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
        let Some(ColdRoot::Root(root)) = placed_roots::newest_cold(store, db).await? else { return Ok(false) };
        let reader = Reclamation::over(storage, KeeperTime::new(log));
        let catalog = reader.collection_catalog(db, &root).await?;
        let Some(meta) = catalog.head_image()? else { return Ok(false) };
        let Some(raised) = meta.raised_floor() else { return Ok(false) };
        if !catalog.shard_roots().is_empty() || meta.shard_placement().shards().next().is_some() {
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
        let objects = placed_roots::root_objects(store, db).await?;
        let Some(newest) = objects.iter().rev().find_map(|(_, root)| match root {
            ColdRoot::Root(root) if registry.root_published().any(|at| at == root_identity(root)) => Some(root),
            _ => None,
        }) else { return Ok(false) };
        let catalog = self.collection_catalog(db, newest).await?;
        let Some(meta) = catalog.head_image()? else { return Ok(false) };
        let Some(raised) = meta.raised_floor() else { return Ok(false) };
        let required = if meta.shard_placement().shards().next().is_none() && catalog.shard_roots().is_empty() {
            raised.position.min(history.in_force.position)
        } else if history.in_force.time_micros == Some(raised.time.0) {
            history.in_force.position
        } else {
            return Ok(true);
        };
        if required <= history.collected_before { return Ok(false); }
        if retirements_pending != 0
            || meta.fork_edge().is_some()
            || self.storage.fork_staging(rtdb_store::register::Db(db))?.has_writers().await?
            || !rtdb_unit_store::seal_archive::Archive::new(store, self.storage.domain_name(), db).retired(required).await?.is_empty()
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
        let mut candidate = required;
        // The placement epochs retain every named shard, including a shard that gave all its places away.
        for shard in meta.shard_placement().shards().chain(catalog.shard_roots().iter().map(|root| root.shard)) {
            let Some(epoch) = meta.shard_placement().epoch(shard) else { return Ok(true) };
            let Some(evidence) = shards.iter().find(|proof| proof.shard == shard && proof.placement_epoch == epoch) else {
                return Ok(true);
            };
            candidate = candidate.min(evidence.collected_before.0);
        }
        let lineage = lineage::lineage(store, db).await?;
        let local_start = match lineage.born_of.map(|parent| parent.birth) {
            Some(lineage::Birth::Fork { at, .. }) => at.saturating_add(1),
            Some(lineage::Birth::DeclaredLoss) | None => 1,
        };
        let now = self.time.bounded().await?;
        let retirements = records.segment_retirements(db).await?.into_iter().map(|(_, record)| record).collect();
        candidate = candidate.min(segment_collection_frontier(history.collected_before, local_start, now, retirements));
        if candidate <= history.collected_before {
            return Ok(true);
        }
        let settled = log.record_collection(head, candidate).await.map_err(rtdb_log::write_error)?;
        Ok(settled.collected_before < required)
    }

    async fn collection_catalog(&self, db: Uuid, root: &RootRef) -> Result<BoundedCatalog> {
        let cache = crate::storage::page_cache(self.storage.options().cache_bytes, &self.storage.options().memory);
        BoundedCatalog::install(
            root_ref(db, root.root_publish.through.0, root.root_publish.root), self.storage.store().clone(),
            self.storage.object_names(db).await?, cache,
        ).await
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
