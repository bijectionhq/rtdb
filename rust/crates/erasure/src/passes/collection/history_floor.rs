use logkeeper_contract::{Head, Versioned};
use rtdb_fold_persisted::durable_roots::{self, ColdRoot, RootRef};
use rtdb_log::{DatabaseLog, restorable_floor::RetainedHistory};
use rtdb_reclaim_ledger::collection::segment_collection_frontier;
use rtdb_value::coord::Version;

use super::*;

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
        let at = raised.position.min(history.in_force.position);
        if at <= history.collected_before { return Ok(false); }
        if !root_serves_pruned_floor(&root, &catalog, at, raised.time).await? || meta.fork_edge().is_some() {
            return Ok(true);
        }
        if let Some(checkpoint) = head.value.checkpoint() {
            match log.probe_parked_retirement(checkpoint).await.map_err(rtdb_log::log_error)? {
                None | Some(rtdb_log::SegmentRetirementProbe::Tombstoned { opened: None }) => {}
                Some(rtdb_log::SegmentRetirementProbe::Tombstoned { opened: Some(mut current) }) => {
                    while matches!(current.genesis.predecessor, logkeeper_contract::Predecessor::Segment { .. }) {
                        match log.probe_predecessor_retirement(&current).await.map_err(rtdb_log::log_error)? {
                            None | Some(rtdb_log::SegmentRetirementProbe::Tombstoned { opened: None }) => break,
                            Some(rtdb_log::SegmentRetirementProbe::Tombstoned { opened: Some(older) }) => {
                                current = older;
                            }
                            Some(rtdb_log::SegmentRetirementProbe::Undropped { .. }) => return Ok(true),
                            Some(rtdb_log::SegmentRetirementProbe::Unresolved { key, keeper }) => {
                                return Err(rtdb_log::log_error(
                                    rtdb_log::SegmentRetirementProbe::unresolved_refusal(&key, keeper.as_ref()),
                                ));
                            }
                        }
                    }
                }
                Some(rtdb_log::SegmentRetirementProbe::Undropped { .. }) => return Ok(true),
                Some(rtdb_log::SegmentRetirementProbe::Unresolved { key, keeper }) => {
                    return Err(rtdb_log::log_error(
                        rtdb_log::SegmentRetirementProbe::unresolved_refusal(&key, keeper.as_ref()),
                    ));
                }
            }
        }
        let records = CollectionRecords::new(store);
        Ok(!records.outstanding_segment_drops(db).await?.is_empty()
            || !records.retired_key_leases(db).await?.pending_segments.is_empty()
            || records.key_sweep_cursor(db).await?.is_some())
    }
}

impl Reclamation<'_> {
    /// Publishes a clean pass's evidence on the observed head.
    /// Returns whether collection still owes work on the explicit raise in that head's catalog.
    pub(super) async fn certify_history_collection(
        &self, log: &DatabaseLog, head: &Versioned<Head>, retirements_pending: usize,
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
        let required = raised.position.min(history.in_force.position);
        if required <= history.collected_before { return Ok(false); }
        let archive = rtdb_reclaim_ledger::seal_archive::Archive::new(store, self.storage.domain_name(), db, log.verifier.replication());
        let Some(archive_bound) = archive_floor_bound(&archive, Some(head), self.storage.frame_facts()).await? else { return Ok(true); };
        if retirements_pending != 0
            || meta.fork_edge().is_some()
            || self.fork_uploads_in_flight(db).await?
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
                // A birth root that names a catalog holds history below any floor a root of its own could serve.
                ColdRoot::Fork(_) | ColdRoot::Imported(_) => return Ok(true),
            }
        }
        let now = self.time.witness_scope().await?;
        if records.retired_key_leases(db).await?.holds_unbounded(now) {
            return Ok(true);
        }
        let retirements = records.segment_retirements(db).await?.into_iter().map(|(_, record)| record).collect();
        let settled_lsn = segment_collection_frontier(logkeeper_contract::Lsn(0), now, retirements);
        let Some(candidate) = certified_collection_version(
            Version(required), Version(history.collected_before), settled_lsn, archive_bound,
        ) else { return Ok(true); };
        let settled = log.record_collection(head, candidate.0).await.map_err(rtdb_log::write_error)?;
        Ok(settled.collected_before < required)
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
