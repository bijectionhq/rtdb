use rtdb_reclaim_ledger::deadline::RetirementClock;
use rtdb_fold_persisted::{durable_roots::{ColdRoot, RootRef, StoredRoots}, history::{DbHead, RaisedFloor}};
use rtdb_storage_encoding::coord::Version;

use super::*;

use rtdb_writer_retention::standing::CollectionPass;

use rtdb_gc::history_floor_step::{self, LogCheck, RetainedCopy, prune_log};

fn certified_collection_version(
    candidate: Version, already_collected: Version, first_retained: u64, archive_bound: u64,
) -> Option<Version> {
    rtdb_reclaim::history::certified_history_version(candidate.0, already_collected.0, first_retained, archive_bound).map(Version)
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
    /// The log below a parked root needs no writer: any node retires it. Only a new root helps where the archive misses a
    /// record below it, or where the parked root cannot stand for the records.
    pub async fn history_writer_needed(
        &self, storage: &ErasureStorage, log: &Arc<dyn RtdbLog>, db: Uuid,
    ) -> Result<HistoryWriter> {
        let reader = Reclamation::over(storage, Arc::clone(log));
        let Some(seen) = reader.look(db).await?.filter(|seen| !seen.ended()) else { return Ok(HistoryWriter::NotNeeded) };
        reader.writer_for_database(&seen).await
    }
}

impl Reclamation<'_> {
    async fn writer_for_database(&self, seen: &SeenDatabase) -> Result<HistoryWriter> {
        let db = seen.database;
        let store = self.storage.store().as_ref();
        let cut = read_cut(store, db).await?;
        let covered = match covered_root(store, db, &cut).await? {
            Covered::Image(covered) => covered,
            Covered::Damaged(damaged, _) => return Ok(HistoryWriter::ReplaceRoot(damaged)),
        };
        if history_floor_step::caught_up(seen.floor().position, seen.standing.collected_before.0) { return Ok(HistoryWriter::NotNeeded); }
        let Some(ColdRoot::Root(root)) = covered else { return Ok(HistoryWriter::NotNeeded) };
        self.writer_for_root(seen, &root).await
    }
}

impl Reclamation<'_> {
    async fn writer_for_root(
        &self, seen: &SeenDatabase, root: &RootRef,
    ) -> Result<HistoryWriter> {
        let Some(target) = self.raised_target(seen, root).await? else { return Ok(HistoryWriter::NotNeeded) };
        let RaisedRoot { catalog, meta, raised, required, .. } = target;
        let serves = root_serves_pruned_floor(root, &catalog, required, raised.time).await?;
        if history_floor_step::writer_must_prune(serves, meta.fork_edge().is_some()) {
            return Ok(HistoryWriter::Prune);
        }
        self.parked_writer(seen.database).await
    }

    async fn parked_history(&self, database: Uuid, root: DurableRoot) -> Result<LogCheck> {
        let store = self.storage.store().as_ref();
        let records = CollectionRecords::new(store);
        let through = root.cursor().through();
        let accounted = rtdb_reclaim_ledger::seal_archive::AccountedHistory::read(
            store, self.storage.domain_name(), database, through,
        ).await?.is_some();
        let named = accounted && records.trim_basis(
            self.time.as_ref(), TrimEvidence::Parked(root), &StoredRoots(store),
        ).await?.is_ok();
        Ok(LogCheck::Parked { accounted, named })
    }

    async fn parked_writer(&self, database: Uuid) -> Result<HistoryWriter> {
        let store = self.storage.store().as_ref();
        let records = CollectionRecords::new(store);
        let row = records.log_retirement(database).await?;
        let check = match self.parked_root(database).await? {
            Some(root) => {
                let through = root.cursor().through();
                if !collection_w50_step::retire_checkpoint(row.is_owed(), row.through().0, through.0) { return Ok(HistoryWriter::NotNeeded); }
                self.parked_history(database, root).await?
            }
            None => LogCheck::Open { owed: row.is_owed() },
        };
        Ok(if prune_log(check) { HistoryWriter::Prune } else { HistoryWriter::NotNeeded })
    }
}

impl ByReachability {
    /// The members of `db`'s fork family whose newest root does not open. A pass over one member reads the roots of the
    /// others, so any of them can stop it with [`crate::errors::ROOT_DAMAGED`], and only its own collection ends that.
    pub async fn damaged_members(&self, storage: &ErasureStorage, db: Uuid) -> Result<Vec<Uuid>> {
        let store = storage.store().as_ref();
        let founder = rtdb_unit_store::birth_records::lineage_of(store, db).await?;
        let members: BTreeSet<Uuid> = lineage::descendants(store, founder).await?.into_iter().chain([founder, db]).collect();
        let mut damaged = Vec::new();
        for member in members {
            if Self::damaged_member(storage, member).await? {
                damaged.push(member);
            }
        }
        Ok(damaged)
    }

    async fn damaged_member(storage: &ErasureStorage, member: Uuid) -> Result<bool> {
        let store = storage.store().as_ref();
        if storage.disposed(member).await? || CollectionRecords::new(store).has_final_retirement(member).await? { return Ok(false); }
        Ok(matches!(covered_root(store, member, &read_cut(store, member).await?).await?, Covered::Damaged(..)))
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
    seen: &'a SeenDatabase,
    register: RootRegister,
    retirements_pending: usize,
}

impl Reclamation<'_> {
    /// Publishes a clean pass's evidence on the record that the pass read.
    /// Returns whether collection still owes work on the explicit raise in the newest catalog.
    pub(super) fn certify_history_collection<'b>(
        &'b self, seen: &'b SeenDatabase, retirements_pending: usize,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<bool>> + Send + 'b>> {
        Box::pin(async move {
            let caught_up = history_floor_step::caught_up(seen.floor().position, seen.standing.collected_before.0);
            if !collection_w50_step::history_pending(seen.ended(), caught_up) { return Ok(false); }
            let db = seen.database;
            let store = self.storage.store().as_ref();
            let records = CollectionRecords::new(store);
            let Some(register) = records.read_root_register(db).await? else { return Ok(true) };
            let inventory = RootInventory::read(store, db, &register).await?;
            if history_floor_step::inventory_incomplete(inventory.missing.len(), inventory.damaged.len()) { return Ok(true); }
            let pass = HistoryPass { seen, register, retirements_pending };
            self.certify_inventory(pass, &inventory).await
        })
    }

    async fn raised_target<'a>(&self, seen: &SeenDatabase, newest: &'a RootRef) -> Result<Option<RaisedRoot<'a>>> {
        let catalog = self.collection_catalog(seen.database, newest).await?;
        let Some(meta) = self.storage.open_head(&catalog)? else { return Ok(None) };
        let Some(raised) = meta.raised_floor() else { return Ok(None) };
        let Some(required) = history_floor_step::collection_target(raised.position, seen.floor().position, seen.standing.collected_before.0)
            else { return Ok(None) };
        Ok(Some(RaisedRoot { newest, catalog, meta, raised, required }))
    }

    async fn certify_inventory(&self, pass: HistoryPass<'_>, inventory: &RootInventory) -> Result<bool> {
        let seen = pass.seen;
        let db = seen.database;
        let Some((_, newest)) = inventory.selected() else { return Ok(true) };
        let Some(root) = self.raised_target(seen, newest).await? else { return Ok(false) };
        let store = self.storage.store().as_ref();
        let archive = rtdb_reclaim_ledger::seal_archive::Archive::new(store, self.storage.domain_name(), db, self.time.as_ref());
        // An archived run keeps the versions that ended before the floor: no pruning rewrite replaces it.
        if archives_below(&root.meta, root.raised.time) { return Ok(true); }
        let Some(archive_bound) = archive_floor_bound(Some(seen)) else { return Ok(true); };
        self.certify_raised(pass, inventory, root, archive, archive_bound).await
    }

    async fn certify_raised(
        &self, pass: HistoryPass<'_>, inventory: &RootInventory, root: RaisedRoot<'_>,
        archive: rtdb_reclaim_ledger::seal_archive::Archive<'_>, archive_bound: Lsn,
    ) -> Result<bool> {
        let db = pass.seen.database;
        if !self.can_certify(db, &root, pass.retirements_pending, archive, archive_bound).await? { return Ok(true); }
        let RaisedRoot { newest, raised, required, .. } = root;
        if self.other_roots_block(db, inventory, newest, required, raised).await? { return Ok(true); }
        self.record_history(pass, required, archive_bound.0).await
    }

    async fn can_certify(
        &self, db: Uuid, root: &RaisedRoot<'_>, pending: usize,
        archive: rtdb_reclaim_ledger::seal_archive::Archive<'_>, bound: Lsn,
    ) -> Result<bool> {
        if !history_floor_step::can_review_history(pending, root.meta.fork_edge().is_some()) { return Ok(false); }
        let evidence = archive.evidence_bound(bound, self.witnessed_lower(db).await).await?;
        if !archive.retired(evidence.before).await?.is_empty() { return Ok(false); }
        root_serves_pruned_floor(root.newest, &root.catalog, root.required, root.raised.time).await
    }

    async fn other_roots_block(
        &self, db: Uuid, inventory: &RootInventory, newest: &RootRef, required: u64, raised: RaisedFloor,
    ) -> Result<bool> {
        for (_, root) in &inventory.objects {
            let copy = self.retained_copy(db, root, newest, required, raised).await?;
            if history_floor_step::retained_blocks(copy) { return Ok(true); }
        }
        Ok(false)
    }

    async fn retained_copy(
        &self, db: Uuid, root: &ColdRoot, newest: &RootRef, required: u64, raised: RaisedFloor,
    ) -> Result<RetainedCopy> {
        Ok(match root {
            ColdRoot::Root(root) if root == newest => RetainedCopy::Selected,
            ColdRoot::Root(root) => self.read_copy(db, root, required, raised).await?,
            ColdRoot::Empty { .. } => RetainedCopy::Empty,
            ColdRoot::Fork(_) | ColdRoot::Imported(_) => RetainedCopy::Birth,
        })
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
        self.pruned_copy(root, &copy, required, raised).await
    }

    async fn pruned_copy(&self, root: &RootRef, copy: &BoundedCatalog, required: u64, raised: RaisedFloor) -> Result<RetainedCopy> {
        if !root_serves_pruned_floor(root, copy, required, raised.time).await? {
            return Ok(RetainedCopy::Unconfirmed);
        }
        let archive_below = self.storage.open_head(copy)?.is_some_and(|meta| archives_below(&meta, raised.time));
        Ok(RetainedCopy::Pruned { archive_below })
    }

    async fn record_history(&self, pass: HistoryPass<'_>, required: u64, archive_bound: u64) -> Result<bool> {
        let HistoryPass { seen, register, .. } = pass;
        let db = seen.database;
        let records = CollectionRecords::new(self.storage.store().as_ref());
        let now = self.time.observe().await?;
        if records.retired_key_leases(db).await?.holds_unbounded(now) {
            return Ok(true);
        }
        // The first position that somebody can still read, or could be asked for.
        let first = records.log_retirement(db).await?.first_retained(now);
        let Some(candidate) = certified_collection_version(
            Version(required), seen.standing.collected_before, first.position, archive_bound,
        ) else { return Ok(true); };
        if records.read_root_register(db).await?.as_ref() != Some(&register) { return Ok(true); }
        let window = self.time.time_window().await?;
        let lease_end = rtdb_reclaim_ledger::deadline::Deadline::after_key_lease(window.into())?.as_timestamp();
        let pass = CollectionPass { before: candidate, now: window, lease_end };
        let settled = self.storage.standings().record_collection(db, seen.standing.revision, pass).await
            .map_err(MutationError::anomaly)?;
        Ok(history_floor_step::still_owed(settled.collected_before.0, required))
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

    #[test]
    fn a_writer_is_woken_for_the_log_only_where_no_other_node_can_retire_it() {
        assert!(prune_log(LogCheck::Open { owed: true }));
        assert!(!prune_log(LogCheck::Open { owed: false }));
        assert!(!prune_log(LogCheck::Parked { accounted: true, named: true }));
        assert!(prune_log(LogCheck::Parked { accounted: false, named: true }));
        assert!(prune_log(LogCheck::Parked { accounted: true, named: false }));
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
        assert_eq!(certified_collection_version(Version(47), Version(42), 6, 7), None);
        assert_eq!(certified_collection_version(Version(47), Version(42), 7, 7), Some(Version(47)));
        assert_eq!(certified_collection_version(Version(47), Version(42), 49, 50), None);
        assert_eq!(certified_collection_version(Version(42), Version(42), 50, 50), None);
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
