use rtdb_log::physical::{Head, Versioned};
use rtdb_fold_persisted::{durable_roots::{ColdRoot, RootRef, StoredRoots}, history::{DbHead, RaisedFloor}};
use rtdb_log::{DatabaseLog, restorable_floor::RetainedHistory};
use rtdb_reclaim_ledger::collection::segment_collection_frontier;
use rtdb_value::coord::Version;

use super::*;

#[path = "history_floor_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod history_floor_step;
use history_floor_step::{JournalCheck, RetainedCopy, prune_journal};

fn certified_collection_version(
    candidate: Version, already_collected: Version, settled: rtdb_log::physical::Lsn, bound: rtdb_log::physical::Lsn,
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
    /// damaged: the head names that root by its digest alone, so only a writer can cut a new one. A database that is
    /// awake cuts it when its writer learns which one is damaged.
    ///
    /// A parked segment that no keeper describes is judged as the writer judges it: from the archive, once its keepers'
    /// stores are proven gone. Without that proof no writer could drop it, so none is woken, and the collection stays owed.
    pub async fn history_writer_needed(
        &self, storage: &ErasureStorage, log: &DatabaseLog, head: &Versioned<Head>, destroyed: &dyn rtdb_log::unread::DestroyedStores,
    ) -> Result<HistoryWriter> {
        if matches!(head.value, Head::Ended { .. }) { return Ok(HistoryWriter::NotNeeded); }
        let store = storage.store().as_ref();
        let db = log.database();
        let cut = read_cut(store, db).await?;
        let covered = match covered_root(store, db, &cut).await? {
            Covered::Image(covered) => covered,
            Covered::Damaged(damaged, _) => return Ok(HistoryWriter::ReplaceRoot(damaged)),
        };
        let history = RetainedHistory::from_head(head).map_err(rtdb_log::log_error)?;
        if history_floor_step::caught_up(history.in_force.position, history.collected_before) { return Ok(HistoryWriter::NotNeeded); }
        let Some(ColdRoot::Root(root)) = covered else { return Ok(HistoryWriter::NotNeeded) };
        let reader = Reclamation::over(storage, KeeperTime::new(log));
        reader.writer_for_root(log, head, destroyed, &root, history).await
    }
}

impl Reclamation<'_> {
    async fn writer_for_root(
        &self, log: &DatabaseLog, head: &Versioned<Head>, destroyed: &dyn rtdb_log::unread::DestroyedStores,
        root: &RootRef, history: RetainedHistory,
    ) -> Result<HistoryWriter> {
        let catalog = self.collection_catalog(log.database(), root).await?;
        let Some(meta) = self.storage.open_head(&catalog)? else { return Ok(HistoryWriter::NotNeeded) };
        let Some(raised) = meta.raised_floor() else { return Ok(HistoryWriter::NotNeeded) };
        let Some(at) = history_floor_step::collection_target(raised.position, history.in_force.position, history.collected_before)
            else { return Ok(HistoryWriter::NotNeeded) };
        let serves = root_serves_pruned_floor(root, &catalog, at, raised.time).await?;
        if history_floor_step::writer_must_prune(serves, meta.fork_edge().is_some()) {
            return Ok(HistoryWriter::Prune);
        }
        self.parked_writer(log, head, destroyed).await
    }

    async fn parked_writer(
        &self, log: &DatabaseLog, head: &Versioned<Head>, destroyed: &dyn rtdb_log::unread::DestroyedStores,
    ) -> Result<HistoryWriter> {
        let storage = self.storage;
        let store = storage.store().as_ref();
        let barrier = if let Some(checkpoint) = head.value.checkpoint() {
            // The object of a parked root goes once a newer root replaces it. Every other failure to read it back stays one.
            let root = match rtdb_log::ProvenRoot::of_checkpoint(&StoredRoots(store), checkpoint).await {
                Ok(root) => Some(root),
                Err(rtdb_log::physical::Refusal::NotFound) => None,
                Err(error) => return Err(rtdb_log::log_error(error)),
            };
            let descriptions = rtdb_reclaim_ledger::segment_description::SegmentDescriptions {
                store, domain: storage.domain_name(), destroyed,
            };
            match descriptions.probe_parked(log, checkpoint, root.as_ref(), &descriptions.source(log)).await.map_err(rtdb_log::log_error)? {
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
        journal_writer(store, log.database(), barrier).await
    }
}

async fn journal_writer(store: &UnitStore, db: Uuid, barrier: Option<&rtdb_log::physical::Checkpoint>) -> Result<HistoryWriter> {
    let records = CollectionRecords::new(store);
    let retirements = records.segment_retirements(db).await?;
    let tiled = barrier.is_none_or(|checkpoint| {
        // A header commits to its predecessor by digest only. Even
        // a readable genesis can end at another parked checkpoint.
        let header = checkpoint.genesis();
        rtdb_reclaim_ledger::collection::journal_tiles_predecessor_prefix(
            &retirements, Uuid::from_u128(header.id().0), header.base.0, checkpoint.through.0,
        )
    });
    let settled = retirements.iter().all(|(_, row)| matches!(row.state, rtdb_reclaim_ledger::collection::SegmentRetirementState::Settled(_)));
    if prune_journal(JournalCheck::Retirements { tiled, settled }) { return Ok(HistoryWriter::Prune); }
    let pending = records.retired_key_leases(db).await?.pending_segments.len();
    if prune_journal(JournalCheck::Leases { pending }) { return Ok(HistoryWriter::Prune); }
    let cursor = records.key_sweep_cursor(db).await?.is_some();
    Ok(if prune_journal(JournalCheck::Sweep { cursor }) { HistoryWriter::Prune } else { HistoryWriter::NotNeeded })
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

struct RaisedRoot<'a> {
    newest: &'a RootRef,
    catalog: BoundedCatalog,
    meta: DbHead,
    raised: RaisedFloor,
    required: u64,
}

struct HistoryPass<'a> {
    log: &'a DatabaseLog,
    head: &'a Versioned<Head>,
    history: RetainedHistory,
    register: RootRegister,
    retirements_pending: usize,
}

impl Reclamation<'_> {
    /// Publishes a clean pass's evidence on the observed head.
    /// Returns whether collection still owes work on the explicit raise in that head's catalog.
    pub(super) fn certify_history_collection<'b>(
        &'b self, log: &'b DatabaseLog, head: &'b Versioned<Head>, retirements_pending: usize,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<bool>> + Send + 'b>> {
        Box::pin(async move {
            if matches!(head.value, Head::Ended { .. }) { return Ok(false); }
            let history = RetainedHistory::from_head(head).map_err(rtdb_log::log_error)?;
            if history_floor_step::caught_up(history.in_force.position, history.collected_before) { return Ok(false); }
            let db = log.database();
            let store = self.storage.store().as_ref();
            let records = CollectionRecords::new(store);
            let Some(register) = records.read_root_register(db).await? else { return Ok(true) };
            let inventory = RootInventory::read(store, db, &register).await?;
            if history_floor_step::inventory_incomplete(inventory.missing.len(), inventory.damaged.len()) { return Ok(true); }
            let pass = HistoryPass { log, head, history, register, retirements_pending };
            self.certify_inventory(pass, &inventory).await
        })
    }

    async fn certify_inventory(&self, pass: HistoryPass<'_>, inventory: &RootInventory) -> Result<bool> {
        let db = pass.log.database();
        let history = &pass.history;
        let Some((_, newest)) = inventory.selected() else { return Ok(true) };
        let catalog = self.collection_catalog(db, newest).await?;
        let Some(meta) = self.storage.open_head(&catalog)? else { return Ok(false) };
        let Some(raised) = meta.raised_floor() else { return Ok(false) };
        let Some(required) = history_floor_step::collection_target(raised.position, history.in_force.position, history.collected_before)
            else { return Ok(false) };
        let log = pass.log;
        let head = pass.head;
        let store = self.storage.store().as_ref();
        let archive = rtdb_reclaim_ledger::seal_archive::Archive::new(store, self.storage.domain_name(), db, log.verifier.now().replication());
        // An archived run keeps the versions that ended before the floor: no pruning rewrite replaces it.
        if archives_below(&meta, raised.time) { return Ok(true); }
        let Some(archive_bound) = archive_floor_bound(&archive, Some(head), self.storage.frame_facts()).await? else { return Ok(true); };
        let root = RaisedRoot { newest, catalog, meta, raised, required };
        self.certify_raised(pass, inventory, root, archive, archive_bound).await
    }

    async fn certify_raised(
        &self, pass: HistoryPass<'_>, inventory: &RootInventory, root: RaisedRoot<'_>,
        archive: rtdb_reclaim_ledger::seal_archive::Archive<'_>, archive_bound: Lsn,
    ) -> Result<bool> {
        let RaisedRoot { newest, catalog, meta, raised, required } = root;
        let HistoryPass { log, head, retirements_pending, .. } = pass;
        let db = log.database();
        let records = CollectionRecords::new(self.storage.store().as_ref());
        let owed = records.segments_owed_a_drop(log, &head.value).await?;
        if !history_floor_step::can_review_history(retirements_pending, meta.fork_edge().is_some())
            || self.fork_uploads_in_flight(db).await?
            || !archive.retired(archive.evidence_bound(archive_bound, self.witnessed_lower(db).await, &owed).await?.before).await?.is_empty()
            || !root_serves_pruned_floor(newest, &catalog, required, raised.time).await?
        {
            return Ok(true);
        }
        if self.other_roots_block(db, inventory, newest, required, raised).await? { return Ok(true); }
        self.record_history(pass, required, archive_bound).await
    }

    async fn other_roots_block(
        &self, db: Uuid, inventory: &RootInventory, newest: &RootRef, required: u64, raised: RaisedFloor,
    ) -> Result<bool> {
        for (_, root) in &inventory.objects {
            let copy = match root {
                ColdRoot::Root(root) if root == newest => RetainedCopy::Selected,
                ColdRoot::Root(root) => self.read_copy(db, root, required, raised).await?,
                ColdRoot::Empty { .. } => RetainedCopy::Empty,
                ColdRoot::Fork(_) | ColdRoot::Imported(_) => RetainedCopy::Birth,
            };
            if history_floor_step::retained_blocks(copy) { return Ok(true); }
        }
        Ok(false)
    }

    async fn read_copy(&self, db: Uuid, root: &RootRef, required: u64, raised: RaisedFloor) -> Result<RetainedCopy> {
        if history_floor_step::older_copy_blocks(root.root_publish.writer_history_floor, required) {
            return Ok(RetainedCopy::Unconfirmed);
        }
        let copy = match self.collection_catalog(db, root).await {
            Ok(copy) => copy,
            Err(error) if error.category() == rtdb_value::error::AnomalyCategory::NotFound => return Ok(RetainedCopy::Unconfirmed),
            Err(error) => return Err(error),
        };
        if !root_serves_pruned_floor(root, &copy, required, raised.time).await? {
            return Ok(RetainedCopy::Unconfirmed);
        }
        let archive_below = self.storage.open_head(&copy)?.is_some_and(|meta| archives_below(&meta, raised.time));
        Ok(RetainedCopy::Pruned { archive_below })
    }

    async fn record_history(&self, pass: HistoryPass<'_>, required: u64, archive_bound: Lsn) -> Result<bool> {
        let HistoryPass { log, head, history, register, .. } = pass;
        let db = log.database();
        let records = CollectionRecords::new(self.storage.store().as_ref());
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
        Ok(history_floor_step::still_owed(settled.collected_before, required))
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
    fn a_tiled_prefix_does_not_discharge_outstanding_key_work() {
        assert!(prune_journal(JournalCheck::Retirements { tiled: false, settled: true }));
        assert!(prune_journal(JournalCheck::Retirements { tiled: true, settled: false }));
        assert!(!prune_journal(JournalCheck::Retirements { tiled: true, settled: true }));
        assert!(prune_journal(JournalCheck::Leases { pending: 1 }));
        assert!(!prune_journal(JournalCheck::Leases { pending: 0 }));
        assert!(prune_journal(JournalCheck::Sweep { cursor: true }));
        assert!(!prune_journal(JournalCheck::Sweep { cursor: false }));
    }

    #[test]
    fn no_other_copy_can_stand_in_for_an_unconfirmed_or_archived_one() {
        use history_floor_step::{can_review_history, retained_blocks};
        assert!(can_review_history(0, false));
        assert!(!can_review_history(0, true));
        assert!(!can_review_history(1, false));
        let clean = RetainedCopy::Pruned { archive_below: false };
        assert!(![RetainedCopy::Selected, RetainedCopy::Empty, clean].into_iter().any(retained_blocks));
        for held in [RetainedCopy::Birth, RetainedCopy::Unconfirmed, RetainedCopy::Pruned { archive_below: true }] {
            assert!([clean, held, clean].into_iter().any(retained_blocks));
        }
    }

    #[test]
    fn collection_stops_at_the_first_of_the_catalog_and_active_floors() {
        use history_floor_step::collection_target;

        assert_eq!(collection_target(7, 9, 6), Some(7));
        assert_eq!(collection_target(9, 7, 6), Some(7));
        assert_eq!(collection_target(7, 9, 7), None);
        assert_eq!(collection_target(9, 7, 7), None);
        assert_eq!(collection_target(u64::MAX, u64::MAX, u64::MAX - 1), Some(u64::MAX));
    }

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
    meta.archived_manifests().any(|summary| history_floor_step::archive_blocks(summary.holds_none_below(floor)))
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
