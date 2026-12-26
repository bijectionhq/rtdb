use logkeeper_contract::{Head, Versioned};
use rtdb_fold_persisted::{durable_roots::{ColdRoot, ParentRoots, RootRef}, history::DbHead};
use rtdb_log::{DatabaseLog, restorable_floor::RetainedHistory};
use rtdb_reclaim_ledger::collection::segment_collection_frontier;
use rtdb_value::coord::Version;

use super::*;

fn certified_collection_version(
    candidate: Version, already_collected: Version, settled: logkeeper_contract::Lsn, bound: logkeeper_contract::Lsn,
) -> Option<Version> {
    rtdb_reclaim::history::certified_history_version(candidate.0, already_collected.0, settled.0, bound.0).map(Version)
}

/// What an owed collection needs of the database's writer.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HistoryWriter {
    NotNeeded,
    /// Writer work for an explicit raise of the restore floor.
    Prune,
    /// A new root in the place of this one, the newest published, whose object does not open. `None` is the birth root of
    /// a database that has published none.
    ReplaceRoot(Option<RegisteredRoot>),
}

impl ByReachability {
    /// A due wakes a cold database only when an explicit raise needs writer work, or when the object of its newest root is
    /// damaged: the wake stores that root again from the head, and the park after it cuts the next one. A database that is
    /// awake cuts a new root when its writer learns which one is damaged.
    ///
    /// A parked segment that no keeper describes is judged as the writer judges it: from the archive, once its keepers'
    /// stores are proven gone. Without that proof no writer could drop it, so none is woken, and the collection stays owed.
    pub async fn history_writer_needed(
        &self, storage: &ErasureStorage, log: &DatabaseLog, head: &Versioned<Head>, destroyed: &dyn rtdb_log::unread::DestroyedStores,
    ) -> Result<HistoryWriter> {
        if matches!(head.value, Head::End { .. }) { return Ok(HistoryWriter::NotNeeded); }
        let store = storage.store().as_ref();
        let db = log.database();
        let cut = read_cut(store, db).await?;
        let covered = match covered_root(store, db, &cut).await? {
            Covered::Image(covered) => covered,
            Covered::Damaged(damaged, _) => return Ok(HistoryWriter::ReplaceRoot(damaged)),
        };
        let history = RetainedHistory::from_head(head).map_err(rtdb_log::log_error)?;
        if history.in_force.position == history.collected_before { return Ok(HistoryWriter::NotNeeded); }
        let Some(ColdRoot::Root(root)) = covered else { return Ok(HistoryWriter::NotNeeded) };
        let reader = Reclamation::over(storage, KeeperTime::new(log));
        let catalog = reader.collection_catalog(db, &root).await?;
        let Some(meta) = storage.open_head(&catalog)? else { return Ok(HistoryWriter::NotNeeded) };
        let Some(raised) = meta.raised_floor() else { return Ok(HistoryWriter::NotNeeded) };
        let at = raised.position.min(history.in_force.position);
        if at <= history.collected_before { return Ok(HistoryWriter::NotNeeded); }
        if !root_serves_pruned_floor(&root, &catalog, at, raised.time).await? || meta.fork_edge().is_some() {
            return Ok(HistoryWriter::Prune);
        }
        let barrier = if let Some(checkpoint) = head.value.checkpoint() {
            // A park can stop before its root object is stored, and then only the head holds the root.
            let roots = ParentRoots::cached();
            roots.remember(log.db.clone(), &head.value, log.verifier.as_ref());
            roots.read_objects(Arc::clone(storage.store()))?;
            let descriptions = rtdb_reclaim_ledger::segment_description::SegmentDescriptions {
                store, domain: storage.domain_name(), destroyed,
            };
            match descriptions.probe_parked(log, checkpoint, &roots, &descriptions.source(log)).await.map_err(rtdb_log::log_error)? {
                None => None,
                Some(rtdb_log::SegmentRetirementProbe::Tombstoned { .. }) => Some(checkpoint),
                Some(rtdb_log::SegmentRetirementProbe::Undropped { .. }) => return Ok(HistoryWriter::Prune),
                Some(rtdb_log::SegmentRetirementProbe::Unresolved { key: rtdb_log::SegmentKeyState::Live, .. }) => {
                    return Ok(HistoryWriter::NotNeeded);
                }
                Some(rtdb_log::SegmentRetirementProbe::Unresolved { key, keeper }) => {
                    return Err(rtdb_log::log_error(
                        rtdb_log::SegmentRetirementProbe::unresolved_refusal(&key, keeper.as_ref()),
                    ));
                }
            }
        } else {
            None
        };
        let records = CollectionRecords::new(store);
        let retirements = records.segment_retirements(db).await?;
        if let Some(checkpoint) = barrier {
            // A header commits to its predecessor by digest only. Even
            // a readable genesis can end at another parked checkpoint.
            let header = checkpoint.genesis();
            if !rtdb_reclaim_ledger::collection::journal_tiles_predecessor_prefix(
                &retirements, Uuid::from_u128(header.id().0), header.base.0, checkpoint.through.0,
            ) {
                return Ok(HistoryWriter::Prune);
            }
        }
        let owed = retirements.iter().any(|(_, row)| !matches!(row.state, rtdb_reclaim_ledger::collection::SegmentRetirementState::Settled(_)))
            || !records.retired_key_leases(db).await?.pending_segments.is_empty()
            || records.key_sweep_cursor(db).await?.is_some();
        Ok(if owed { HistoryWriter::Prune } else { HistoryWriter::NotNeeded })
    }
}

impl ByReachability {
    /// The members of `db`'s fork family whose newest root does not open. A pass over one member reads the roots of the
    /// others, so any of them can stop it with [`crate::errors::ROOT_DAMAGED`], and only its own collection ends that.
    pub async fn damaged_members(&self, storage: &ErasureStorage, db: Uuid) -> Result<Vec<Uuid>> {
        let store = storage.store().as_ref();
        let founder = rtdb_lineage::lineage_secrets::lineage_of(store, db).await?;
        let members: BTreeSet<Uuid> = lineage::descendants(store, founder).await?.into_iter().chain([founder, db]).collect();
        let mut damaged = Vec::new();
        for member in members {
            if storage.disposed(member).await? || CollectionRecords::new(store).has_final_retirement(member).await? { continue; }
            if let Covered::Damaged(..) = covered_root(store, member, &read_cut(store, member).await?).await? {
                damaged.push(member);
            }
        }
        Ok(damaged)
    }
}

impl Reclamation<'_> {
    /// Publishes a clean pass's evidence on the observed head.
    /// Returns whether collection still owes work on the explicit raise in that head's catalog.
    pub(super) fn certify_history_collection<'b>(
        &'b self, log: &'b DatabaseLog, head: &'b Versioned<Head>, retirements_pending: usize,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<bool>> + Send + 'b>> {
        Box::pin(async move {
        if matches!(head.value, Head::End { .. }) { return Ok(false); }
        let history = RetainedHistory::from_head(head).map_err(rtdb_log::log_error)?;
        if history.in_force.position == history.collected_before { return Ok(false); }
        let db = log.database();
        let store = self.storage.store().as_ref();
        let records = CollectionRecords::new(store);
        let Some(register) = records.read_root_register(db).await? else { return Ok(true) };
        let inventory = RootInventory::read(store, db, &register).await?;
        if !inventory.missing.is_empty() || !inventory.damaged.is_empty() { return Ok(true); }
        let Some((_, newest)) = inventory.selected() else { return Ok(true) };
        let catalog = self.collection_catalog(db, newest).await?;
        let Some(meta) = self.storage.open_head(&catalog)? else { return Ok(false) };
        let Some(raised) = meta.raised_floor() else { return Ok(false) };
        let required = raised.position.min(history.in_force.position);
        if required <= history.collected_before { return Ok(false); }
        let archive = rtdb_reclaim_ledger::seal_archive::Archive::new(store, self.storage.domain_name(), db, log.verifier.now().replication());
        // An archived run keeps the versions that ended before the floor: no pruning rewrite replaces it.
        if archives_below(&meta, raised.time) { return Ok(true); }
        let Some(archive_bound) = archive_floor_bound(&archive, Some(head), self.storage.frame_facts()).await? else { return Ok(true); };
        let owed = records.segments_owed_a_drop(log, &head.value).await?;
        if retirements_pending != 0
            || meta.fork_edge().is_some()
            || self.fork_uploads_in_flight(db).await?
            || !archive.retired(archive.evidence_bound(archive_bound, self.witnessed_lower(db).await, &owed).await?.before).await?.is_empty()
            || !root_serves_pruned_floor(newest, &catalog, required, raised.time).await?
        {
            return Ok(true);
        }
        for (_, root) in &inventory.objects {
            match root {
                ColdRoot::Root(root) if root == newest => {}
                ColdRoot::Root(root) => {
                    if root.root_publish.writer_history_floor < required {
                        return Ok(true);
                    }
                    let copy = match self.collection_catalog(db, root).await {
                        Ok(copy) => copy,
                        Err(error) if error.category() == rtdb_value::error::AnomalyCategory::NotFound => return Ok(true),
                        Err(error) => return Err(error),
                    };
                    if !root_serves_pruned_floor(root, &copy, required, raised.time).await?
                        || self.storage.open_head(&copy)?.is_some_and(|meta| archives_below(&meta, raised.time))
                    {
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
        let retirements = records.segment_retirements(db).await?;
        let settled_lsn = segment_collection_frontier(now, &retirements);
        let Some(candidate) = certified_collection_version(
            Version(required), Version(history.collected_before), settled_lsn, archive_bound,
        ) else { return Ok(true); };
        if records.read_root_register(db).await?.as_ref() != Some(&register) { return Ok(true); }
        let settled = log.record_collection(head, candidate.0).await.map_err(rtdb_log::write_error)?;
        Ok(settled.collected_before < required)
        })
    }


    pub(super) async fn collection_catalog(&self, db: Uuid, root: &RootRef) -> Result<BoundedCatalog> {
        let cache = crate::storage::page_cache(self.storage.options());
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

/// Whether the image of a root names a cold run, of any table, that can hold a version that ended before `floor`.
fn archives_below(meta: &DbHead, floor: Timestamp) -> bool {
    meta.archived_manifests().any(|summary| !summary.holds_none_below(floor))
}

/// Whether `root` serves the raised floor from pruned live files. It says nothing of the archived runs its image names.
pub(super) async fn root_serves_pruned_floor(
    root: &RootRef, catalog: &BoundedCatalog, position: u64, time: Timestamp,
) -> Result<bool> {
    if rtdb_reclaim::history::below_history_floor(
        root.root_publish.writer_history_floor, position, Some(root.root_publish.reader_lease_floor.0), time.0,
    ) {
        return Ok(false);
    }
    catalog.history_pruned_through(time).await
}
