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

use std::{collections::{BTreeMap, BTreeSet}, sync::{Arc, Mutex, MutexGuard}};

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_core::erasure::{ErasurePolicy, LineageErasures};
use rtdb_fold_persisted::catalog::{BoundedCatalog, CatalogFile};
use rtdb_catalog::{
    CatalogTrie, FailSafe, SegmentEvidence, UnitSegmentIndex, UnitSet, proto::publication, read_unit_set,
    unit_fingerprint,
};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::{coord::{SpaceId, Version}, error::{Anomaly, Result}, id::TableRef, object::ObjectName, timestamp::Timestamp, unit_digest::UnitDigest};

use crate::{held_step::{Due, earliest_due}, jobs::standing_step::{Owed, all_in_time}, walk::{each, unless_failed}};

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
        Self(files.into_iter().map(|(seq, hit)| (ObjectName { space: rtdb_value::object::ObjectSpace::from_bytes([1; 32]), seq }, hit)).collect())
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

/// A live file that the index does not hold, with its current descriptor.
type UnheldFile = (ObjectName, Arc<publication::File>);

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

    /// Retires every file not in `live`: compaction or a rewrite replaced it, and no unit resolves to it any longer.
    fn retire_absent(&mut self, live: &BTreeSet<ObjectName>) {
        let gone: Vec<ObjectName> = self.files.keys().filter(|file| !live.contains(file)).copied().collect();
        for file in gone {
            self.files.remove(&file);
            self.units.retire(&file);
            self.unindexed.remove(&file);
        }
    }

    /// Adds to `hits` each file of `live` that holds one of the `due` units, at the earliest legal deadline among them: the
    /// files the index resolves each due unit to, and the unindexed files whose fail-safe evidence admits one.
    fn judge(&self, live: &BTreeSet<ObjectName>, due: &[Due], policy: &ErasurePolicy, hits: &mut BTreeMap<ObjectName, Hit>) {
        for (file, erase_by) in self.earliest(live, due) {
            let bytes = unit_purge_step::bytes_of(self.files.get(&file).map(|held| held.bytes));
            let found = Owing { bytes, erase_by, rewrite: policy.rewrite_deadline(Timestamp(erase_by)).0 };
            let owing = unit_purge_step::owing(hits.get(&file).map(Hit::owing), found);
            hits.insert(file, Hit::of(owing));
        }
    }

    /// The earliest legal deadline among the `due` units that each file of `live` may hold.
    fn earliest(&self, live: &BTreeSet<ObjectName>, due: &[Due]) -> BTreeMap<ObjectName, i64> {
        let mut earliest = BTreeMap::new();
        for &Due { unit, erase_by } in due {
            let files = self.units.segments_for(unit_fingerprint(&unit)).into_iter().flat_map(|files| files.iter());
            for file in files.filter(|file| live.contains(file)) { bring_forward(&mut earliest, file, erase_by); }
        }
        for (file, evidence) in self.unindexed.iter().filter(|(file, _)| live.contains(file)) {
            if let Some(erase_by) = admitted_due(evidence, due) { bring_forward(&mut earliest, *file, erase_by); }
        }
        earliest
    }
}

/// The earliest deadline of the `due` units that the fail-safe `evidence` of a file does not rule out.
fn admitted_due(evidence: &FailSafe, due: &[Due]) -> Option<i64> {
    earliest_due(due, |unit: &[u8; 32]| unit_purge_step::may_hold(evidence.may_hold([UnitDigest(*unit)]).ok()))
}

fn bring_forward(earliest: &mut BTreeMap<ObjectName, i64>, file: ObjectName, erase_by: i64) {
    let by = unit_purge_step::earlier(earliest.get(&file).copied(), erase_by);
    earliest.insert(file, by);
}

fn length_of(file: &publication::File) -> Option<u64> { file.data.as_ref().and_then(|data| data.length) }

/// What the registration of one live file that the index does not hold reads.
async fn standing_of(file: &publication::File, table: &TableRef, store: &UnitStore, memory: &Arc<MemoryBudget>) -> Result<Standing> {
    file.require_held_unit_evidence(table)?;
    let evidence = file.segment_evidence().unwrap_or_else(|_| SegmentEvidence::Unindexed(file.fail_safe()));
    Ok(match evidence {
        SegmentEvidence::Exact(set) => match read_unit_set(store, &set, memory).await? {
            Some(set) => Standing::Indexed(set),
            None => Standing::Unindexed(file.fail_safe()),
        },
        SegmentEvidence::Empty => Standing::Indexed(UnitSet::default()),
        SegmentEvidence::Unindexed(evidence) => Standing::Unindexed(evidence),
    })
}

/// The removal pass of one storage domain, which keeps the segment index of each catalog it scans: home's and each shard's own
/// catalog (SHARD-v2 §2) are indexed apart, and a scan of one leaves every other's index as it was.
pub struct UnitPurge {
    policy: ErasurePolicy,
    indexes: Mutex<BTreeMap<SpaceId, BTreeMap<TableRef, TableSegments>>>,
}

impl UnitPurge {
    pub fn new(policy: ErasurePolicy) -> Self { Self { policy, indexes: Mutex::new(BTreeMap::new()) } }

    pub fn policy(&self) -> &ErasurePolicy { &self.policy }

    fn indexes(&self) -> MutexGuard<'_, BTreeMap<SpaceId, BTreeMap<TableRef, TableSegments>>> {
        self.indexes.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The live files of `catalog` that hold a unit `closed` closed whose rewrite falls in the window `now` starts, with the
    /// order and deadline to rewrite them in. With no `now`, every closed unit is due: a worker that builds a job plans it
    /// again over the files the writer's window may not have reached yet.
    pub async fn scan(
        &self, catalog: &BoundedCatalog, closed: &LineageErasures, store: &UnitStore, memory: &Arc<MemoryBudget>, now: Option<Timestamp>,
    ) -> Scan {
        let due: Vec<Due> = closed_units(closed)
            .filter(|due| now.is_none_or(|now| self.policy.collected_in_window(Timestamp(due.erase_by), now))).collect();
        if due.is_empty() {
            if closed.closed_due().next().is_none() { self.indexes().remove(&catalog.database_id()); }
            return Scan::default();
        }
        let scan = self.scan_tables(catalog, catalog.tables(), &due, store, memory).await;
        if let Some(tables) = self.indexes().get_mut(&catalog.database_id()) {
            let named: BTreeSet<&TableRef> = catalog.tables().collect();
            tables.retain(|table, segments| unit_purge_step::keeps_table(named.contains(table), segments.is_ahead_of(catalog.at())));
        }
        scan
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
        let walk = each(tables, move |table| self.scan_one_table(catalog, table, due, store, memory)).await;
        for (table, (found, missed)) in walk.done {
            hits.extend(found);
            unread.extend(missed.map(|error| (table.clone(), error)));
        }
        unread.extend(walk.failed.into_iter().map(|(table, error)| (table.clone(), error)));
        Scan { hits: UnitHits(hits), unread, erase_by: due.iter().map(|due| Timestamp(due.erase_by)).min() }
    }

    /// The files of one table that hold a due unit, with the first failure to judge one of its files.
    ///
    /// Judge cache hits before releasing the lock. A compaction or cache eviction
    /// during sidecar I/O can no longer withdraw evidence from this scan.
    async fn scan_one_table(
        &self, catalog: &BoundedCatalog, table: &TableRef, due: &[Due], store: &UnitStore, memory: &Arc<MemoryBudget>,
    ) -> Result<(BTreeMap<ObjectName, Hit>, Option<Anomaly>)> {
        let mut hits = BTreeMap::new();
        let tries = catalog.tries(table).await?;
        let (live, unheld) = self.judge_held(catalog.database_id(), table, tries.files(), due, &mut hits);
        // A file that cannot be judged now stays unregistered, so the next scan reads it again.
        let walk = each(unheld.iter(), move |(_, descriptor)| standing_of(descriptor, table, store, memory)).await;
        let missing = unheld.iter().map(|(file, _)| *file).collect();
        self.judge_read(catalog, table, live, &missing, walk.done, due, &mut hits);
        Ok((hits, walk.failed.into_iter().next().map(|(_, error)| error)))
    }

    /// Judges the live files that the index holds under their current descriptors, and names them and the files that it does not.
    fn judge_held(
        &self, database: SpaceId, table: &TableRef, files: &[CatalogFile], due: &[Due], hits: &mut BTreeMap<ObjectName, Hit>,
    ) -> (BTreeSet<ObjectName>, Vec<UnheldFile>) {
        let mut live = BTreeSet::new();
        let mut unheld = Vec::new();
        let indexes = self.indexes();
        let held = indexes.get(&database).and_then(|tables| tables.get(table));
        for file in files {
            let name = file.meta.object.name;
            if held.is_some_and(|segments| segments.holds(&name, &file.descriptor)) {
                live.insert(name);
            } else {
                unheld.push((name, Arc::clone(&file.descriptor)));
            }
        }
        if let Some(segments) = held && !live.is_empty() { segments.judge(&live, due, &self.policy, hits); }
        (live, unheld)
    }

    /// Registers what was `read` of the `missing` files, and judges them by it. `live` are the files that the index held.
    #[expect(clippy::too_many_arguments, reason = "One scan's own parts, handed on once.")]
    fn judge_read(
        &self, catalog: &BoundedCatalog, table: &TableRef, mut live: BTreeSet<ObjectName>, missing: &BTreeSet<ObjectName>,
        read: Vec<(&UnheldFile, Standing)>, due: &[Due], hits: &mut BTreeMap<ObjectName, Hit>,
    ) {
        let database = catalog.database_id();
        let mut indexes = self.indexes();
        let segments = indexes.entry(database).or_default().entry(table.clone()).or_default();
        let mut private = TableSegments::default();
        let target = if segments.is_ahead_of(catalog.at()) {
            &mut private
        } else {
            live.extend(missing);
            segments.retire_absent(&live);
            segments.at = Some(catalog.at());
            segments
        };
        for ((file, descriptor), standing) in read {
            target.register(*file, Arc::clone(descriptor), unit_purge_step::bytes_of(length_of(descriptor)), standing);
        }
        if !missing.is_empty() { target.judge(missing, due, &self.policy, hits); }
    }

    /// The number of files `catalog`'s index holds for `table`, indexed and unindexed: what a test of the pass's
    /// registration observes.
    #[cfg(test)]
    pub(crate) fn registered(&self, catalog: &BoundedCatalog, table: &TableRef) -> (usize, usize) {
        self.indexes().get(&catalog.database_id()).and_then(|tables| tables.get(table))
            .map_or((0, 0), |segments| (segments.units.len(), segments.unindexed.len()))
    }
}

/// The units that `closed` closed, each with its legal deadline.
fn closed_units(closed: &LineageErasures) -> impl Iterator<Item = Due> + '_ {
    closed.closed_due().map(|(unit, erase_by)| Due { unit, erase_by: erase_by.0 })
}

/// Whether the Bloom filter of `file` does not rule `unit` out. It rules out nothing if there is none, or if it cannot be read.
fn admitted_by_filter(file: &publication::File, unit: &[u8; 32]) -> bool { file.may_contain_units([UnitDigest(*unit)]).unwrap_or(true) }

/// The earliest deadline of the `due` units that `file` holds, by its Bloom filter and its exact `set`. A file with no set may
/// hold every unit that the filter does not rule out.
fn held_by(file: &publication::File, set: Option<&UnitSet>, due: &[Due]) -> Option<i64> {
    earliest_due(due, |unit: &[u8; 32]| admitted_by_filter(file, unit) && set.is_none_or(|set| set.contains(unit_fingerprint(unit))))
}

/// Whether `file` holds one of the `due` units, and by when the earliest of them must be gone: the Bloom filter first, the exact
/// set only on a hit.
async fn file_hit(file: &publication::File, due: &[Due], store: &UnitStore, memory: &Arc<MemoryBudget>) -> Result<Option<i64>> {
    if held_by(file, None, due).is_none() { return Ok(None); }
    let set = match CatalogTrie::published(file)?.unit_set() {
        Some(set) => read_unit_set(store, set, memory).await?,
        None => None,
    };
    Ok(held_by(file, set.as_ref(), due))
}

/// Whether `file`, a data file with the derived files built over its trie, may hold one of `units` (SHARD-v2 §5.1 K11, R53), by
/// the removal pass's own verdict ([`file_hit`]): its Bloom filter first, its exact set only on a hit, and a file whose filter
/// hits and whose set is missing, damaged or never written may hold them (fail-safe). An erase's purge receipt reads its family
/// window by it.
pub async fn may_hold_units(
    file: &rtdb_catalog::proto::publication::File, units: &[[u8; 32]], store: &UnitStore, memory: &Arc<MemoryBudget>,
) -> Result<bool> {
    let due: Vec<Due> = units.iter().map(|unit| Due { unit: *unit, erase_by: 0 }).collect();
    Ok(file_hit(file, &due, store, memory).await?.is_some())
}

#[cfg(test)]
mod tests {
    use rtdb_fold_core::erasure::EraseInflight;
    use rtdb_catalog::{SegmentUnits, proto::publication};

    use super::*;

    const DAY: i64 = 86_400_000_000;

    fn policy() -> ErasurePolicy {
        ErasurePolicy::new(EraseInflight::DEFAULT).with_bounds(
            std::time::Duration::from_secs(10 * 86_400), std::time::Duration::from_secs(5 * 86_400), std::time::Duration::from_secs(86_400), 1_000_000,
        ).unwrap()
    }

    fn unit(seed: u8) -> UnitDigest { UnitDigest::of(&[seed]) }

    fn due(seed: u8, days: i64) -> Due { Due { unit: unit(seed).0, erase_by: days * DAY } }

    fn name(seq: u64) -> ObjectName { ObjectName { space: rtdb_value::object::ObjectSpace::from_bytes([1; 32]), seq } }

    /// A file whose Bloom filter holds `units`, with no exact set.
    fn bloomed(units: &[u8]) -> publication::File {
        let memory = MemoryBudget::new(1 << 22);
        let mut builder = SegmentUnits::default();
        for &seed in units { builder.observe_unit(unit(seed), &memory).unwrap(); }
        publication::File { unit_filter: Some(builder.finish().unwrap().filter), ..Default::default() }
    }

    #[test]
    fn a_filter_that_cannot_be_read_rules_out_no_unit() {
        let file = publication::File { unit_filter: Some(vec![0xff; 3]), ..Default::default() };
        assert!(file.segment_evidence().is_err(), "the filter does not decode");
        let due = [due(1, 10)];
        assert_eq!(held_by(&file, None, &due), Some(10 * DAY));
        let mut segments = TableSegments::default();
        let evidence = Standing::Unindexed(file.fail_safe());
        segments.register(name(1), Arc::new(file), 7, evidence);
        let mut hits = BTreeMap::new();
        segments.judge(&BTreeSet::from([name(1)]), &due, &policy(), &mut hits);
        assert_eq!(hits.get(&name(1)).map(|hit| (hit.bytes, hit.erase_by)), Some((7, Timestamp(10 * DAY))));
    }

    #[test]
    fn eviction_during_a_miss_cannot_withdraw_a_cached_hit_or_relax_a_shared_deadline() {
        let mut segments = TableSegments::default();
        let mut hits = BTreeMap::new();
        let descriptor = Arc::new(publication::File::default());
        let due = [due(1, 7), due(2, 9)];
        segments.register(name(1), descriptor.clone(), 20, Standing::Indexed(UnitSet::of_units([unit(1)])));
        segments.judge(&BTreeSet::from([name(1)]), &due, &policy(), &mut hits);
        segments.retire_absent(&BTreeSet::new());
        segments.register(name(2), descriptor.clone(), 10, Standing::Unindexed(FailSafe::Unbounded));
        segments.judge(&BTreeSet::from([name(2)]), &due, &policy(), &mut hits);
        assert_eq!(hits.len(), 2);
        segments.register(name(1), descriptor, 15, Standing::Indexed(UnitSet::of_units([unit(2)])));
        segments.judge(&BTreeSet::from([name(1)]), &due, &policy(), &mut hits);
        assert_eq!((hits[&name(1)].erase_by, hits[&name(1)].bytes), (Timestamp(7 * DAY), 20));
    }

    #[test]
    fn a_file_with_no_bloom_filter_is_a_candidate_for_every_due_unit() {
        for due in [due(1, 10), due(2, 7)] {
            assert_eq!(held_by(&publication::File::default(), None, &[due]), Some(due.erase_by), "it holds no negative evidence");
        }
        assert_eq!(held_by(&publication::File::default(), None, &[due(1, 10), due(2, 7)]), Some(7 * DAY));
    }

    #[test]
    fn a_bloom_miss_is_no_hit_and_asks_for_no_set() {
        assert_eq!(held_by(&bloomed(&[1, 2, 3]), None, &[due(9, 10)]), None);
    }

    #[test]
    fn a_bloom_hit_on_a_file_with_no_set_is_a_fail_safe_candidate_at_the_earliest_deadline() {
        assert_eq!(held_by(&bloomed(&[1, 2, 3]), None, &[due(2, 8), due(3, 6)]), Some(6 * DAY));
    }

    #[test]
    fn the_exact_set_drops_a_bloom_false_positive_and_keeps_the_units_it_holds() {
        let set = UnitSet::of_units([unit(1), unit(2)]);
        let file = bloomed(&[2, 3]);
        assert_eq!(held_by(&file, Some(&set), &[due(3, 4), due(2, 9)]), Some(9 * DAY), "only the unit the set holds counts");
        assert_eq!(held_by(&file, Some(&set), &[due(3, 4)]), None, "a Bloom hit the set does not confirm triggers no rewrite");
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
