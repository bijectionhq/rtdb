//! Physical removal of closed units from a database's data and derived files (SHARD-v2 §5.1 K11, X20).
//!
//! An erase by unit closes the unit: every read masks it at once. Its rows are removed from storage by the erase's own reported
//! versions first, and then, independently of whether those reports were complete, by this pass: it finds the live files that
//! truly hold a closed unit, and plans a rewrite of each through the erasure mask.
//!
//! The pass keeps, per catalog and table, an exact inverted index from each unit to the live files whose exact sets hold it
//! ([`UnitSegmentIndex`]). Once per deadline window `W` it collects the closed units whose rewrite deadline (`erase_by` less the
//! rewrite bound, less `W`) falls in the next window, then
//!
//! 1. registers each live file the index does not yet hold under its current descriptor, reading the file's exact set once in
//!    the file's life, and retires every file the catalog no longer holds, which prunes it from the units it held;
//! 2. looks each due unit up in the index, so the files it rewrites are exactly the files that hold a due unit, found at a cost
//!    of those files rather than of every file of the database;
//! 3. judges a file whose exact set is missing, damaged or never written by its Bloom filter, fail-safe: a filter hit, no
//!    filter at all, or one that cannot be read makes it a candidate.
//!
//! Each table and each file is judged by itself. What cannot be read is named beside the files found ([`Scan`]), and nothing
//! is then said to be in time.
//!
//! Closing a unit writes nothing to the index, so an erase commits in constant time. The index lives while its database has a
//! closed unit and is rebuilt from the files' sets after a restart.

use std::{collections::{BTreeMap, BTreeSet}, sync::{Arc, Mutex, MutexGuard, OnceLock}};

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_core::erasure::{ErasurePolicy, LineageErasures};
use rtdb_fold_persisted::catalog::{BoundedCatalog, CatalogFile};
use rtdb_catalog::{
    FailSafe, SegmentEvidence, UnitSegmentIndex, UnitSet, proto::publication, read_unit_set,
    unit_fingerprint,
};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_storage_encoding::{coord::{SpaceId, Version}, object::ObjectName, key_id::KeyId};
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_storage_encoding::id::TableRef};

use rtdb_file_rewrite::unit_search::{Due, earliest_due};
use crate::{standing_step::{Owed, all_in_time}, walk::{each, unless_failed}};

#[path = "unit_purge_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unit_purge_step;

use unit_purge_step::Owing;

/// One live file that holds a closed unit, as the removal pass found it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Hit {
    /// The earliest rewrite deadline of the units the file holds: its rewrite is taken up in the order of it.
    pub rewrite_deadline: Timestamp,
    /// The earliest legal deadline of those units: the time by which the file must have been rewritten.
    pub erase_by: Timestamp,
    /// The bytes a rewrite of the file reads.
    pub bytes: u64,
}

impl Hit {
    fn of(owing: Owing) -> Self {
        Self { rewrite_deadline: Timestamp(owing.rewrite), erase_by: Timestamp(owing.erase_by), bytes: owing.bytes }
    }

    fn owing(&self) -> Owing { Owing { bytes: self.bytes, erase_by: self.erase_by.0, rewrite: self.rewrite_deadline.0 } }
}

/// The live files of a catalog that hold a closed unit, by the name of their data object.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UnitHits(BTreeMap<ObjectName, Hit>);

impl UnitHits {
    /// No file holds a closed unit.
    pub fn none() -> Self { Self::default() }

    /// The hits `files` name, by the sequence of each file's data object, for a test of the projection.
    #[cfg(test)]
    pub(crate) fn of(files: impl IntoIterator<Item = (u64, Hit)>) -> Self {
        Self(files.into_iter().map(|(seq, hit)| (ObjectName { space: rtdb_storage_encoding::object::ObjectSpace::from_bytes([1; 32]), seq }, hit)).collect())
    }

    pub fn get(&self, file: &ObjectName) -> Option<&Hit> { self.0.get(file) }

    pub fn is_empty(&self) -> bool { self.0.is_empty() }

    pub fn len(&self) -> usize { self.0.len() }

    pub fn iter(&self) -> impl Iterator<Item = (&ObjectName, &Hit)> + '_ { self.0.iter() }

    /// The hits of the files that are not in `aside`.
    pub(crate) fn without(&self, aside: &BTreeSet<ObjectName>) -> Self {
        Self(self.0.iter().filter(|(file, _)| !aside.contains(file)).map(|(file, hit)| (*file, *hit)).collect())
    }

    /// Whether every rewrite the hits owe is projected to finish by its file's legal deadline, were they rewritten earliest
    /// deadline first from `now` at the policy's throughput: the projection the throttle is judged by.
    pub fn finish_within(&self, now: Timestamp, policy: &ErasurePolicy) -> bool {
        let mut order: Vec<&Hit> = self.0.values().collect();
        order.sort_by_key(|hit| (hit.rewrite_deadline, hit.erase_by));
        let order: Vec<Owed> = order.into_iter().map(|hit| Owed { bytes: hit.bytes, erase_by: hit.erase_by.0 }).collect();
        all_in_time(&order, now.0, policy.rewrite_throughput)
    }
}

/// What a scan found, and what it could not judge.
#[derive(Default)]
pub struct Scan {
    pub hits: UnitHits,
    /// The tables with a file, or files, that could not be judged, each with the first thing that was wrong.
    pub unread: Vec<(TableRef, Anomaly)>,
    /// The earliest legal deadline among the units that were looked for, by which an unread table may owe a rewrite.
    pub erase_by: Option<Timestamp>,
}

impl Scan {
    /// The files found, for a caller that needs every file judged.
    pub fn whole(self) -> Result<UnitHits> { unless_failed(self.hits, self.unread) }
}

/// One live file as the index last registered it.
struct Registered {
    /// The descriptor it was registered under: a successor that changes its unit evidence registers it again.
    descriptor: Arc<publication::File>,
    /// The bytes a rewrite of the file reads.
    bytes: u64,
}

/// What one file's registration reads: its exact set, or the fail-safe evidence it is judged by instead.
enum Standing {
    Indexed(UnitSet),
    Unindexed(FailSafe),
}

/// One table's live files as the pass last reached them: the exact index over those whose sets it holds, and the fail-safe
/// evidence of the rest.
#[derive(Default)]
struct TableSegments {
    /// The newest catalog version the table was reconciled at: an older snapshot judges misses privately.
    at: Option<Version>,
    files: BTreeMap<ObjectName, Registered>,
    units: UnitSegmentIndex,
    unindexed: BTreeMap<ObjectName, FailSafe>,
}

impl TableSegments {
    fn is_ahead_of(&self, snapshot: Version) -> bool { unit_purge_step::is_ahead(self.at.map(|at| at.0), snapshot.0) }

    /// Whether `file` is registered under evidence its current `descriptor` still carries.
    fn holds(&self, file: &ObjectName, descriptor: &Arc<publication::File>) -> bool {
        self.files.get(file).is_some_and(|held| Arc::ptr_eq(&held.descriptor, descriptor) || unit_purge_step::is_current(
            held.descriptor.same_unit_evidence(descriptor),
            self.unindexed.contains_key(file).then(|| held.descriptor.unit_filter == descriptor.unit_filter),
            length_of(&held.descriptor) == length_of(descriptor),
        ))
    }

    fn register(&mut self, file: ObjectName, descriptor: Arc<publication::File>, bytes: u64, standing: Standing) {
        match standing {
            Standing::Indexed(set) => {
                self.unindexed.remove(&file);
                self.units.register(file, set);
            }
            Standing::Unindexed(evidence) => {
                self.units.retire(&file);
                self.unindexed.insert(file, evidence);
            }
        }
        self.files.insert(file, Registered { descriptor, bytes });
    }

    /// A file remains live if the scan held its evidence or asked for it, even when that read failed.
    fn retire_absent(&mut self, held: &BTreeSet<ObjectName>, missing: &BTreeSet<ObjectName>) {
        self.files.retain(|file, _| {
            if held.contains(file) || missing.contains(file) { return true; }
            self.units.retire(file);
            self.unindexed.remove(file);
            false
        });
    }

    /// Adds to `hits` each file of `live` that holds one of the `due` units, at the earliest legal deadline among them: the
    /// files the index resolves each due unit to, and the unindexed files whose fail-safe evidence admits one.
    fn judge(&self, live: &BTreeSet<ObjectName>, due: &DueWindow<'_>, policy: &ErasurePolicy, hits: &mut BTreeMap<ObjectName, Hit>) {
        for (file, erase_by) in self.earliest(live, due) {
            let bytes = unit_purge_step::bytes_of(self.files.get(&file).map(|held| held.bytes));
            let found = Owing { bytes, erase_by, rewrite: policy.rewrite_deadline(Timestamp(erase_by)).0 };
            hits.entry(file)
                .and_modify(|hit| *hit = Hit::of(unit_purge_step::owing(Some(hit.owing()), found)))
                .or_insert_with(|| Hit::of(unit_purge_step::owing(None, found)));
        }
    }

    /// The earliest legal deadline among the `due` units that each file of `live` may hold.
    fn earliest(&self, live: &BTreeSet<ObjectName>, due: &DueWindow<'_>) -> BTreeMap<ObjectName, i64> {
        let mut earliest = self.indexed_earliest(live, due.all);
        for (file, evidence) in self.unindexed.iter().filter(|(file, _)| live.contains(file)) {
            if let Some(erase_by) = admitted_due(evidence, due) { bring_forward(&mut earliest, *file, erase_by); }
        }
        earliest
    }

    /// The same for the files that the exact index resolves the units to.
    fn indexed_earliest(&self, live: &BTreeSet<ObjectName>, due: &[Due]) -> BTreeMap<ObjectName, i64> {
        let mut earliest = BTreeMap::new();
        if self.units.unit_count() == 0 { return earliest; }
        for &Due { unit, erase_by } in due {
            let files = self.units.segments_for(unit_fingerprint(&unit)).into_iter().flat_map(|files| files.iter());
            for file in files.filter(|file| live.contains(file)) { bring_forward(&mut earliest, file, erase_by); }
        }
        earliest
    }
}

/// The live files of one table that the index holds under their current descriptors, and those that it does not.
fn split_held<'a>(segments: Option<&TableSegments>, files: &'a [CatalogFile]) -> (BTreeSet<ObjectName>, Vec<&'a CatalogFile>) {
    let mut live = BTreeSet::new();
    let mut unheld = Vec::new();
    for file in files {
        let name = file.meta.object.name;
        if segments.is_some_and(|segments| segments.holds(&name, &file.descriptor)) {
            live.insert(name);
        } else {
            unheld.push(file);
        }
    }
    (live, unheld)
}

/// All tables in one scan ask about the same units.
/// Only a positive filter with more than one candidate needs a deadline order.
struct DueWindow<'a> {
    all: &'a [Due],
    earliest: Option<i64>,
    ordered: OnceLock<Vec<&'a Due>>,
}

impl<'a> DueWindow<'a> {
    fn new(all: &'a [Due]) -> Self {
        Self { all, earliest: earliest_due(all, |_| true), ordered: OnceLock::new() }
    }

    fn by_deadline(&self) -> &[&'a Due] {
        self.ordered.get_or_init(|| {
            let mut ordered: Vec<_> = self.all.iter().collect();
            ordered.sort_unstable_by_key(|due| due.erase_by);
            ordered
        })
    }
}

/// A batch hits if any member hits.
/// Start with a known hit and discard the earlier half only on definite negative evidence.
/// Equal deadlines need no further probes, even if only one member hits.
fn first_admitted(mut candidates: &[&Due], mut admits: impl FnMut(&[&Due]) -> bool) -> Option<i64> {
    while let Some(mid) = unit_purge_step::probe_split(
        candidates.len(), candidates.first()?.erase_by, candidates.last()?.erase_by,
    ) {
        let (early, late) = candidates.split_at(mid);
        candidates = unit_purge_step::admitted_half(admits(early), early, late);
    }
    Some(candidates.first()?.erase_by)
}

/// A missing or unreadable filter rules out no unit.
/// A readable filter is decoded once for a miss and at most once per bisection on a hit.
fn admitted_due(evidence: &FailSafe, due: &DueWindow<'_>) -> Option<i64> {
    if matches!(evidence, FailSafe::Unbounded) { return due.earliest; }
    let Ok(answer) = evidence.may_hold(due.all.iter().map(|one| KeyId(one.unit))) else { return due.earliest };
    if !unit_purge_step::may_hold(Some(answer)) { return None; }
    if due.all.len() <= 1 { return due.earliest; }
    first_admitted(due.by_deadline(), |early| {
        unit_purge_step::may_hold(evidence.may_hold(early.iter().map(|one| KeyId(one.unit))).ok())
    })
}

fn bring_forward(earliest: &mut BTreeMap<ObjectName, i64>, file: ObjectName, erase_by: i64) {
    earliest.entry(file)
        .and_modify(|by| *by = unit_purge_step::earlier(Some(*by), erase_by))
        .or_insert_with(|| unit_purge_step::earlier(None, erase_by));
}

fn length_of(file: &publication::File) -> Option<u64> { file.data.as_ref().and_then(|data| data.length) }

/// What the registration of one live file that the index does not hold reads.
async fn standing_of(file: &publication::File, store: &UnitStore, memory: &Arc<MemoryBudget>) -> Result<Standing> {
    let Ok(evidence) = file.segment_evidence() else { return Ok(Standing::Unindexed(file.fail_safe())) };
    Ok(match evidence {
        SegmentEvidence::Exact(set) => read_unit_set(store, &set, memory).await?
            .map_or_else(|| Standing::Unindexed(file.fail_safe()), Standing::Indexed),
        SegmentEvidence::Empty => Standing::Indexed(UnitSet::default()),
        SegmentEvidence::Unindexed(evidence) => Standing::Unindexed(evidence),
    })
}

/// Only scans of the same table in the same catalog share this lock.
#[derive(Default)]
struct TablePurge(Mutex<TableSegments>);

impl TablePurge {
    fn segments(&self) -> MutexGuard<'_, TableSegments> {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

type IndexTables = BTreeMap<SpaceId, BTreeMap<TableRef, Arc<TablePurge>>>;

/// Directory operations return owned handles.
/// Never wait for a table lock or destroy a segment index under the directory lock.
struct PurgeIndexes<'a>(MutexGuard<'a, IndexTables>);

/// The removal pass of one storage domain, which keeps the segment index of each catalog it scans: home's and each shard's own
/// catalog (SHARD-v2 §2) are indexed apart, and a scan of one leaves every other's index as it was.
pub struct UnitPurge {
    policy: ErasurePolicy,
    indexes: Mutex<IndexTables>,
}

impl UnitPurge {
    pub fn new(policy: ErasurePolicy) -> Self { Self { policy, indexes: Mutex::new(BTreeMap::new()) } }

    pub fn policy(&self) -> &ErasurePolicy { &self.policy }

    fn indexes(&self) -> PurgeIndexes<'_> {
        PurgeIndexes(self.indexes.lock().unwrap_or_else(std::sync::PoisonError::into_inner))
    }

    /// The live files of `catalog` that hold a unit `closed` closed whose rewrite falls in the window `now` starts, with the
    /// order and deadline to rewrite them in. With no `now`, every closed unit is due: a worker that builds a job plans it
    /// again over the files the writer's window may not have reached yet.
    pub async fn scan(
        &self, catalog: &BoundedCatalog, closed: &LineageErasures, store: &UnitStore, memory: &Arc<MemoryBudget>, now: Option<Timestamp>,
    ) -> Scan {
        let due = self.due_units(closed, now);
        if due.is_empty() {
            if closed.closed_due().next().is_none() { self.indexes().remove(&catalog.database_id()); }
            return Scan::default();
        }
        let scan = self.scan_tables(catalog, catalog.tables(), &due, store, memory).await;
        self.forget_dropped(catalog);
        scan
    }

    /// The closed units whose rewrite falls in the window that `now` starts, or all of them without a clock.
    fn due_units(&self, closed: &LineageErasures, now: Option<Timestamp>) -> Vec<Due> {
        closed_units(closed)
            .filter(|due| now.is_none_or(|now| self.policy.collected_in_window(Timestamp(due.erase_by), now))).collect()
    }

    /// Forgets the index of each table that `catalog` no longer names, unless a newer catalog reconciled it.
    fn forget_dropped(&self, catalog: &BoundedCatalog) {
        let absent = self.indexes().unlisted_tables(catalog);
        for (table, index) in absent {
            let segments = index.segments();
            if !unit_purge_step::keeps_table(false, segments.is_ahead_of(catalog.at())) {
                self.indexes().forget(catalog.database_id(), &table, &index);
            }
        }
    }

    /// Replans one table over every closed unit, without a clock.
    pub(crate) async fn scan_table(
        &self, catalog: &BoundedCatalog, table: &TableRef, closed: &LineageErasures, store: &UnitStore, memory: &Arc<MemoryBudget>,
    ) -> Scan {
        let due = closed_units(closed).collect::<Vec<_>>();
        if due.is_empty() { return Scan::default(); }
        self.scan_tables(catalog, std::iter::once(table), &due, store, memory).await
    }

    async fn scan_tables<'a>(
        &self, catalog: &BoundedCatalog, tables: impl Iterator<Item = &'a TableRef>, due: &[Due], store: &UnitStore, memory: &Arc<MemoryBudget>,
    ) -> Scan {
        let mut hits = BTreeMap::new();
        let mut unread = Vec::new();
        let due = &DueWindow::new(due);
        let walk = each(tables, move |table| self.scan_one_table(catalog, table, due, store, memory)).await;
        for (table, (found, missed)) in walk.done {
            hits.extend(found);
            unread.extend(missed.map(|error| (table.clone(), error)));
        }
        unread.extend(walk.failed.into_iter().map(|(table, error)| (table.clone(), error)));
        Scan { hits: UnitHits(hits), unread, erase_by: due.earliest.map(Timestamp) }
    }

    /// The files of one table that hold a due unit, with the first failure to judge one of its files.
    ///
    /// Judge cache hits before releasing the lock. A compaction or cache eviction
    /// during sidecar I/O can no longer withdraw evidence from this scan.
    async fn scan_one_table(
        &self, catalog: &BoundedCatalog, table: &TableRef, due: &DueWindow<'_>, store: &UnitStore, memory: &Arc<MemoryBudget>,
    ) -> Result<(BTreeMap<ObjectName, Hit>, Option<Anomaly>)> {
        let mut hits = BTreeMap::new();
        let tries = catalog.tries(table).await?;
        let (live, unheld) = self.judge_held(catalog.database_id(), table, tries.files(), due, &mut hits);
        // A file that cannot be judged now stays unregistered, so the next scan reads it again.
        let missing = unheld.iter().map(|file| file.meta.object.name).collect();
        let walk = each(unheld, move |file| standing_of(&file.descriptor, store, memory)).await;
        self.judge_read(catalog, table, live, &missing, walk.done, due, &mut hits);
        Ok((hits, walk.failed.into_iter().next().map(|(_, error)| error)))
    }

    /// Judges the live files that the index holds under their current descriptors, and names them and the files that it does not.
    fn judge_held<'a>(
        &self, database: SpaceId, table: &TableRef, files: &'a [CatalogFile], due: &DueWindow<'_>, hits: &mut BTreeMap<ObjectName, Hit>,
    ) -> (BTreeSet<ObjectName>, Vec<&'a CatalogFile>) {
        let index = self.indexes().cached(database, table);
        let held = index.as_ref().map(|index| index.segments());
        let (live, unheld) = split_held(held.as_deref(), files);
        if let Some(segments) = held && !live.is_empty() { segments.judge(&live, due, &self.policy, hits); }
        (live, unheld)
    }

    /// Registers what was `read` of the `missing` files, and judges them by it. `live` are the files that the index held.
    #[expect(clippy::too_many_arguments, reason = "One scan's own parts, handed on once.")]
    fn judge_read(
        &self, catalog: &BoundedCatalog, table: &TableRef, live: BTreeSet<ObjectName>, missing: &BTreeSet<ObjectName>,
        read: Vec<(&CatalogFile, Standing)>, due: &DueWindow<'_>, hits: &mut BTreeMap<ObjectName, Hit>,
    ) {
        let index = self.indexes().reconcile_table(catalog.database_id(), table);
        let mut segments = index.segments();
        let mut private = TableSegments::default();
        let target = if segments.is_ahead_of(catalog.at()) {
            drop(segments);
            &mut private
        } else {
            segments.retire_absent(&live, missing);
            segments.at = Some(catalog.at());
            &mut *segments
        };
        for (file, standing) in read {
            let bytes = unit_purge_step::bytes_of(length_of(&file.descriptor));
            target.register(file.meta.object.name, Arc::clone(&file.descriptor), bytes, standing);
        }
        if !missing.is_empty() { target.judge(missing, due, &self.policy, hits); }
    }

    /// The number of files `catalog`'s index holds for `table`, indexed and unindexed: what a test of the pass's
    /// registration observes.
    #[cfg(test)]
    pub(crate) fn registered(&self, catalog: &BoundedCatalog, table: &TableRef) -> (usize, usize) {
        let index = self.indexes().cached(catalog.database_id(), table);
        index.map_or((0, 0), |index| {
            let segments = index.segments();
            (segments.units.len(), segments.unindexed.len())
        })
    }
}

impl PurgeIndexes<'_> {
    fn cached(&self, database: SpaceId, table: &TableRef) -> Option<Arc<TablePurge>> {
        self.0.get(&database)?.get(table).cloned()
    }

    fn reconcile_table(mut self, database: SpaceId, table: &TableRef) -> Arc<TablePurge> {
        if let Some(index) = self.cached(database, table) { return index; }
        let indexes = &mut *self.0;
        let segments = indexes.entry(database).or_default().entry(table.clone()).or_default();
        Arc::clone(segments)
    }

    fn unlisted_tables(self, catalog: &BoundedCatalog) -> Vec<(TableRef, Arc<TablePurge>)> {
        self.0.get(&catalog.database_id()).into_iter().flatten()
            .filter(|(table, _)| !catalog.contains_table(table))
            .map(|(table, index)| (table.clone(), Arc::clone(index))).collect()
    }

    /// The caller holds this table's lock, but another scan may have evicted its entire catalog.
    fn forget(mut self, database: SpaceId, table: &TableRef, index: &Arc<TablePurge>) {
        if let Some(tables) = self.0.get_mut(&database)
            && unit_purge_step::forget_index(tables.get(table).map(|current| Arc::ptr_eq(current, index)))
        {
            tables.remove(table);
        }
    }

    fn remove(mut self, database: &SpaceId) {
        let evicted = self.0.remove(database);
        drop(self);
        drop(evicted);
    }
}

/// The units that `closed` closed, each with its legal deadline.
fn closed_units(closed: &LineageErasures) -> impl Iterator<Item = Due> + '_ {
    closed.closed_due().map(|(unit, erase_by)| Due { unit, erase_by: erase_by.0 })
}

#[cfg(test)]
mod tests {
    use rtdb_fold_core::erasure::EraseInflight;
    use rtdb_catalog::proto::publication;

    use super::*;

    const DAY: i64 = 86_400_000_000;

    fn policy() -> ErasurePolicy {
        ErasurePolicy::new(EraseInflight::DEFAULT).with_bounds(
            std::time::Duration::from_secs(10 * 86_400), std::time::Duration::from_secs(5 * 86_400), std::time::Duration::from_secs(86_400), 1_000_000,
        ).unwrap()
    }

    fn unit(seed: u8) -> KeyId { KeyId::of(&[seed]) }

    fn due(seed: u8, days: i64) -> Due { Due { unit: unit(seed).0, erase_by: days * DAY } }

    fn name(seq: u64) -> ObjectName { ObjectName { space: rtdb_storage_encoding::object::ObjectSpace::from_bytes([1; 32]), seq } }

    #[test]
    fn a_busy_table_leaves_the_directory_and_other_indexes_free_and_cannot_evict_its_replacement() {
        let purge = UnitPurge::new(policy());
        let (home, shard) = (SpaceId([1; 32]), SpaceId([2; 32]));
        let (table, other) = (TableRef::new("public", "one"), TableRef::new("public", "two"));
        let first = purge.indexes().reconcile_table(home, &table);
        let busy = first.segments();
        assert!(purge.indexes.try_lock().is_ok());
        assert!(Arc::ptr_eq(&first, &purge.indexes().reconcile_table(home, &table)));
        let second = purge.indexes().reconcile_table(home, &other);
        let separate = purge.indexes().reconcile_table(shard, &table);
        assert!(second.0.try_lock().is_ok() && separate.0.try_lock().is_ok());

        purge.indexes().remove(&home);
        let replacement = purge.indexes().reconcile_table(home, &table);
        purge.indexes().forget(home, &table, &first);
        drop(busy);
        assert!(!Arc::ptr_eq(&first, &replacement));
        assert!(Arc::ptr_eq(&replacement, &purge.indexes().cached(home, &table).unwrap()));
        assert!(purge.indexes().cached(home, &other).is_none());
        assert!(Arc::ptr_eq(&separate, &purge.indexes().cached(shard, &table).unwrap()));
    }

    #[test]
    fn a_sweep_forgets_absent_indexes_only_through_its_catalog_version() {
        let purge = UnitPurge::new(policy());
        let database = SpaceId([3; 32]);
        let catalog = BoundedCatalog::empty(
            database, rtdb_catalog::TableCatalog::default(), rtdb_unit_store::memory::writer(),
            rtdb_keys::memory::object_name_key(), rtdb_fold_persisted::catalog::PageCache::new(MemoryBudget::new(1 << 20)),
        );
        let (here, ahead) = (TableRef::new("public", "here"), TableRef::new("public", "ahead"));
        purge.indexes().reconcile_table(database, &here).segments().at = Some(catalog.at());
        purge.indexes().reconcile_table(database, &ahead).segments().at = Some(catalog.at().next_or_last());
        purge.forget_dropped(&catalog);
        assert!(purge.indexes().cached(database, &here).is_none());
        assert!(purge.indexes().cached(database, &ahead).is_some());
    }

    #[test]
    fn batched_filter_deadlines_match_individual_probes_and_only_hits_need_an_order() {
        let memory = MemoryBudget::new(1 << 22);
        let mut builder = rtdb_catalog::SegmentUnits::default();
        for seed in [2, 4, 9] { builder.observe_unit(unit(seed), &memory).unwrap(); }
        let filter = FailSafe::Filter(builder.finish().unwrap().filter.into());
        let damaged = FailSafe::Filter(vec![0xff; 3].into());
        let misses = [due(7, 0), due(3, -1), due(8, 1)];
        let window = DueWindow::new(&misses);
        assert_eq!(admitted_due(&filter, &window), None);
        assert_eq!(admitted_due(&damaged, &window), Some(-DAY));
        assert_eq!(admitted_due(&FailSafe::Unbounded, &window), Some(-DAY));
        assert!(window.ordered.get().is_none());
        let mut units = vec![due(4, 10), due(8, -3), due(7, 10), due(9, 0), due(2, 5), due(4, 0), due(3, 5)];
        for _ in 0..units.len() {
            for len in 0..=units.len() {
                let window = DueWindow::new(&units[..len]);
                for evidence in [&filter, &damaged, &FailSafe::Unbounded] {
                    let by_one = earliest_due(window.all, |unit| unit_purge_step::may_hold(evidence.may_hold([KeyId(*unit)]).ok()));
                    assert_eq!(admitted_due(evidence, &window), by_one);
                }
            }
            units.rotate_left(1);
        }
    }

    #[test]
    fn odd_batches_keep_the_middle_candidate_in_the_later_half() {
        let units = [due(1, 3), due(2, 1), due(3, 2)];
        let window = DueWindow::new(&units);
        assert_eq!(first_admitted(&[], |_| false), None);
        for goal in [DAY, 2 * DAY, 3 * DAY] {
            assert_eq!(first_admitted(window.by_deadline(), |early| {
                early.iter().any(|entry| entry.erase_by == goal)
            }), Some(goal));
        }
    }

    #[test]
    fn a_positive_batch_requires_at_most_one_probe_per_halving_and_none_across_tied_deadlines() {
        let units: Vec<_> = (0..1024).rev().map(|by| Due { unit: [0; 32], erase_by: by }).collect();
        let window = DueWindow::new(&units);
        for goal in [0, 511, 512, 1023] {
            let mut probes = 0;
            let answer = first_admitted(window.by_deadline(), |early| {
                probes += 1;
                early.iter().any(|entry| entry.erase_by == goal)
            });
            assert_eq!(answer, Some(goal));
            assert_eq!(probes, 10);
        }
        let tied = [due(1, 0), due(2, 0)];
        assert_eq!(first_admitted(DueWindow::new(&tied).by_deadline(), |_| panic!()), Some(0));
    }

    #[test]
    fn a_filter_that_cannot_be_read_rules_out_no_unit() {
        let file = publication::File { unit_filter: Some(vec![0xff; 3]), ..Default::default() };
        assert!(file.segment_evidence().is_err(), "the filter does not decode");
        let due = [due(1, 10)];
        let mut segments = TableSegments::default();
        let evidence = Standing::Unindexed(file.fail_safe());
        segments.register(name(1), Arc::new(file), 7, evidence);
        let mut hits = BTreeMap::new();
        segments.judge(&BTreeSet::from([name(1)]), &DueWindow::new(&due), &policy(), &mut hits);
        assert_eq!(hits.get(&name(1)).map(|hit| (hit.bytes, hit.erase_by)), Some((7, Timestamp(10 * DAY))));
    }

    #[test]
    fn reconciliation_prunes_only_absent_files_and_joins_each_due_deadline_once_per_file() {
        let mut segments = TableSegments::default();
        let descriptor = Arc::new(publication::File::default());
        for seq in 1..=4 {
            let standing = if seq % 2 == 0 { Standing::Unindexed(FailSafe::Unbounded) }
                else { Standing::Indexed(UnitSet::of_units([unit(1), unit(2)])) };
            segments.register(name(seq), descriptor.clone(), seq, standing);
        }
        segments.retire_absent(&BTreeSet::from([name(1)]), &BTreeSet::from([name(4), name(5)]));
        assert_eq!(segments.files.keys().copied().collect::<Vec<_>>(), [name(1), name(4)]);
        assert_eq!(segments.unindexed.keys().copied().collect::<Vec<_>>(), [name(4)]);
        for seed in [1, 2] {
            let files = segments.units.segments_for(unit_fingerprint(&unit(seed).0)).unwrap();
            assert_eq!(files.iter().collect::<Vec<_>>(), [name(1)]);
        }
        let mut hits = BTreeMap::new();
        let live = (1..=5).map(name).collect();
        segments.judge(&live, &DueWindow::new(&[due(1, 12), due(2, 8), due(1, 11)]), &policy(), &mut hits);
        assert_eq!(hits.keys().copied().collect::<Vec<_>>(), [name(1), name(4)]);
        assert!(hits.iter().all(|(file, hit)| hit.bytes == file.seq && hit.erase_by == Timestamp(8 * DAY)));
    }

    #[test]
    fn eviction_during_a_miss_cannot_withdraw_a_cached_hit_or_relax_a_shared_deadline() {
        let mut segments = TableSegments::default();
        let mut hits = BTreeMap::new();
        let descriptor = Arc::new(publication::File::default());
        let units = [due(1, 7), due(2, 9)];
        let due = DueWindow::new(&units);
        segments.register(name(1), descriptor.clone(), 20, Standing::Indexed(UnitSet::of_units([unit(1)])));
        segments.judge(&BTreeSet::from([name(1)]), &due, &policy(), &mut hits);
        segments.retire_absent(&BTreeSet::new(), &BTreeSet::new());
        segments.register(name(2), descriptor.clone(), 10, Standing::Unindexed(FailSafe::Unbounded));
        segments.judge(&BTreeSet::from([name(2)]), &due, &policy(), &mut hits);
        assert_eq!(hits.len(), 2);
        segments.register(name(1), descriptor, 15, Standing::Indexed(UnitSet::of_units([unit(2)])));
        segments.judge(&BTreeSet::from([name(1)]), &due, &policy(), &mut hits);
        assert_eq!((hits[&name(1)].erase_by, hits[&name(1)].bytes), (Timestamp(7 * DAY), 20));
    }

    #[test]
    fn rewrites_projected_inside_every_deadline_are_within_and_one_past_its_deadline_is_not() {
        let policy = policy();
        let hit = |deadline, bytes| Hit { rewrite_deadline: Timestamp(deadline), erase_by: Timestamp(deadline + 5 * DAY), bytes };
        let within = UnitHits(BTreeMap::from([(name(1), hit(5 * DAY, 3_000_000))]));
        assert!(within.finish_within(Timestamp(0), &policy), "three seconds of rewriting finish inside ten days");
        let behind = UnitHits(BTreeMap::from([(name(1), hit(5 * DAY, 1_000_000 * 86_400 * 11))]));
        assert!(!behind.finish_within(Timestamp(0), &policy), "eleven days of rewriting cannot finish by day ten");
    }

    #[test]
    fn the_projection_orders_rewrites_by_deadline_so_a_late_deadline_waits_behind_an_early_one() {
        let policy = policy();
        let early = Hit { rewrite_deadline: Timestamp(DAY), erase_by: Timestamp(6 * DAY), bytes: 1_000_000 * 86_400 * 5 };
        let late = Hit { rewrite_deadline: Timestamp(4 * DAY), erase_by: Timestamp(9 * DAY), bytes: 1_000_000 * 86_400 * 5 };
        let hits = UnitHits(BTreeMap::from([(name(1), late), (name(2), early)]));
        assert!(!hits.finish_within(Timestamp(0), &policy), "the early file ends on day five, the late one on day ten, past its day nine");
        assert!(UnitHits(BTreeMap::from([(name(2), early)])).finish_within(Timestamp(0), &policy));
    }
}
