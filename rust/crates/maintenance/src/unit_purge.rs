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
//! 3. judges a file whose exact set is missing, damaged or never written by its Bloom filter, fail-safe: a filter hit, or no
//!    filter at all, makes it a candidate.
//!
//! Closing a unit writes nothing to the index, so an erase commits in constant time. The index lives while its database has a
//! closed unit and is rebuilt from the files' sets after a restart.

use std::{collections::{BTreeMap, BTreeSet}, sync::{Arc, Mutex, MutexGuard}};

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_core::erasure::{ErasurePolicy, LineageErasures};
use rtdb_fold_persisted::catalog::BoundedCatalog;
use rtdb_format::zone_map::PageDirectoryZoneMaps;
use rtdb_catalog::{CatalogTrie, FailSafe, SegmentEvidence, UnitSegmentIndex, UnitSet, proto::publication, read_unit_set, unit_fingerprint};
use rtdb_unit_store::page_view::{
    affected_pages_from_zone_maps, decide_page_patch_with_existing, patch_ratio_exceeded,
};
pub use rtdb_unit_store::page_view::{
    DEFAULT_MAX_PATCH_RATIO_BPS, PaddedPagePlan, PagePatchCandidate, PagePatchDecision,
    RewriteReason,
};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::{coord::{SpaceId, Version}, error::Result, id::TableRef, object::ObjectName, timestamp::Timestamp, unit_digest::UnitDigest};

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

    /// Whether every rewrite the hits owe is projected to finish by its file's legal deadline, were they rewritten earliest
    /// deadline first from `now` at the policy's throughput: the projection the throttle is judged by.
    pub fn finish_within(&self, now: Timestamp, policy: &ErasurePolicy) -> bool {
        let mut order: Vec<&Hit> = self.0.values().collect();
        order.sort_by_key(|hit| (hit.rewrite_deadline, hit.erase_by));
        let mut bytes = 0u128;
        order.iter().all(|hit| {
            bytes += u128::from(hit.bytes);
            let micros = bytes.saturating_mul(1_000_000) / u128::from(policy.rewrite_throughput.max(1));
            let finish = i128::from(now.0).saturating_add(i128::try_from(micros).unwrap_or(i128::MAX));
            finish <= i128::from(hit.erase_by.0)
        })
    }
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
    /// The newest catalog version the table was reconciled at: an older snapshot registers what it reaches and retires nothing.
    at: Option<Version>,
    files: BTreeMap<ObjectName, Registered>,
    units: UnitSegmentIndex,
    unindexed: BTreeMap<ObjectName, FailSafe>,
}

impl TableSegments {
    /// Whether `file` is registered under evidence its current `descriptor` still carries.
    fn holds(&self, file: &ObjectName, descriptor: &Arc<publication::File>) -> bool {
        self.files.get(file).is_some_and(|held| Arc::ptr_eq(&held.descriptor, descriptor) || held.descriptor.same_unit_evidence(descriptor))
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
    fn judge(&self, live: &BTreeSet<ObjectName>, due: &[Due], policy: &ErasurePolicy, hits: &mut BTreeMap<ObjectName, Hit>) -> Result<()> {
        let mut earliest = BTreeMap::<ObjectName, Timestamp>::new();
        for &(unit, erase_by) in due {
            for file in self.units.segments_for(unit_fingerprint(&unit)).into_iter().flat_map(|files| files.iter()) {
                if live.contains(&file) { earliest.entry(file).and_modify(|at| *at = (*at).min(erase_by)).or_insert(erase_by); }
            }
        }
        for (file, evidence) in self.unindexed.iter().filter(|(file, _)| live.contains(file)) {
            for &(unit, erase_by) in due {
                if evidence.may_hold([UnitDigest(unit)])? {
                    earliest.entry(*file).and_modify(|at| *at = (*at).min(erase_by)).or_insert(erase_by);
                }
            }
        }
        for (file, erase_by) in earliest {
            let bytes = self.files.get(&file).map_or(0, |held| held.bytes);
            hits.insert(file, Hit { rewrite_deadline: policy.rewrite_deadline(erase_by), erase_by, bytes });
        }
        Ok(())
    }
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
    ) -> Result<UnitHits> {
        let due: Vec<Due> = closed.closed_due()
            .filter(|(_, erase_by)| now.is_none_or(|now| self.policy.collected_in_window(*erase_by, now))).collect();
        if due.is_empty() {
            if closed.closed_due().next().is_none() { self.indexes().remove(&catalog.database_id()); }
            return Ok(UnitHits::none());
        }
        let mut hits = BTreeMap::new();
        for table in catalog.tables() {
            self.scan_table_into(catalog, table, &due, store, memory, &mut hits).await?;
        }
        if let Some(tables) = self.indexes().get_mut(&catalog.database_id()) {
            let named: BTreeSet<&TableRef> = catalog.tables().collect();
            tables.retain(|table, segments| named.contains(table) || segments.at.is_some_and(|at| at > catalog.at()));
        }
        Ok(UnitHits(hits))
    }

    /// Replans one table over every closed unit, without a clock.
    pub(crate) async fn scan_table(
        &self, catalog: &BoundedCatalog, table: &TableRef, closed: &LineageErasures, store: &UnitStore, memory: &Arc<MemoryBudget>,
    ) -> Result<UnitHits> {
        let due = closed.closed_due().collect::<Vec<_>>();
        if due.is_empty() { return Ok(UnitHits::none()); }
        let mut hits = BTreeMap::new();
        self.scan_table_into(catalog, table, &due, store, memory, &mut hits).await?;
        Ok(UnitHits(hits))
    }

    /// Reconciles `table`'s index with `catalog` and adds the table's files that hold a `due` unit to `hits`. The sets of the
    /// files the index does not hold yet are read outside the lock; reconciling and judging happen under it, against the
    /// files this catalog holds.
    async fn scan_table_into(
        &self, catalog: &BoundedCatalog, table: &TableRef, due: &[Due], store: &UnitStore, memory: &Arc<MemoryBudget>,
        hits: &mut BTreeMap<ObjectName, Hit>,
    ) -> Result<()> {
        let database = catalog.database_id();
        let tries = catalog.tries(table).await?;
        let live: BTreeSet<ObjectName> = tries.files().iter().map(|file| file.meta.object.name).collect();
        let unheld: Vec<_> = {
            let indexes = self.indexes();
            let held = indexes.get(&database).and_then(|tables| tables.get(table));
            tries.files().iter()
                .filter(|file| !held.is_some_and(|held| held.holds(&file.meta.object.name, &file.descriptor)))
                .map(|file| (file.meta.object.name, Arc::clone(&file.descriptor)))
                .collect()
        };
        let mut registered = Vec::with_capacity(unheld.len());
        for (file, descriptor) in unheld {
            descriptor.require_held_unit_evidence(table)?;
            let standing = match descriptor.segment_evidence()? {
                SegmentEvidence::Exact(set) => match read_unit_set(store, &set, memory).await? {
                    Some(set) => Standing::Indexed(set),
                    None => Standing::Unindexed(descriptor.fail_safe()),
                },
                SegmentEvidence::Empty => Standing::Indexed(UnitSet::default()),
                SegmentEvidence::Unindexed(evidence) => Standing::Unindexed(evidence),
            };
            let bytes = descriptor.data.as_ref().and_then(|data| data.length).unwrap_or(0);
            registered.push((file, descriptor, bytes, standing));
        }
        let mut indexes = self.indexes();
        let segments = indexes.entry(database).or_default().entry(table.clone()).or_default();
        for (file, descriptor, bytes, standing) in registered { segments.register(file, descriptor, bytes, standing); }
        if segments.at.is_none_or(|at| at <= catalog.at()) {
            segments.retire_absent(&live);
            segments.at = Some(catalog.at());
        }
        segments.judge(&live, due, &self.policy, hits)
    }

    /// The number of files `catalog`'s index holds for `table`, indexed and unindexed: what a test of the pass's
    /// registration observes.
    #[cfg(test)]
    pub(crate) fn registered(&self, catalog: &BoundedCatalog, table: &TableRef) -> (usize, usize) {
        self.indexes().get(&catalog.database_id()).and_then(|tables| tables.get(table))
            .map_or((0, 0), |segments| (segments.units.len(), segments.unindexed.len()))
    }
}

type Due = ([u8; 32], Timestamp);

/// The `due` units `file`'s Bloom filter does not rule out: all of them for a file that carries no filter.
fn bloom_hits(file: &rtdb_catalog::proto::publication::File, due: &[Due]) -> Result<Vec<Due>> {
    let mut hits = Vec::new();
    for &(unit, erase_by) in due {
        if file.may_contain_units([UnitDigest(unit)])? { hits.push((unit, erase_by)); }
    }
    Ok(hits)
}

/// The verdict on a file the Bloom filter hit `bloom` units of, given its exact `set`: the earliest legal deadline among the
/// units it truly holds, `exact` where the set confirmed them. A file with no set is a candidate for every unit the filter hit.
fn confirmed(bloom: Vec<Due>, set: Option<&UnitSet>) -> Option<(Timestamp, bool)> {
    let earliest = |units: &[Due]| units.iter().map(|(_, erase_by)| *erase_by).min();
    let Some(set) = set else { return earliest(&bloom).map(|erase_by| (erase_by, false)) };
    let exact: Vec<Due> = bloom.into_iter().filter(|(unit, _)| set.contains(unit_fingerprint(unit))).collect();
    earliest(&exact).map(|erase_by| (erase_by, true))
}

/// Whether `file` holds one of the `due` units, and by when the earliest of them must be gone: the Bloom filter first, the exact
/// set only on a hit.
async fn file_hit(
    file: &rtdb_catalog::proto::publication::File, due: &[Due], store: &UnitStore, memory: &Arc<MemoryBudget>,
) -> Result<Option<(Timestamp, bool)>> {
    let bloom = bloom_hits(file, due)?;
    if bloom.is_empty() { return Ok(None); }
    let set = match CatalogTrie::published(file)?.unit_set() {
        Some(set) => read_unit_set(store, set, memory).await?,
        None => None,
    };
    Ok(confirmed(bloom, set.as_ref()))
}

/// Whether `file`, a data file with the derived files built over its trie, may hold one of `units` (SHARD-v2 §5.1 K11, R53), by
/// the removal pass's own verdict ([`file_hit`]): its Bloom filter first, its exact set only on a hit, and a file whose filter
/// hits and whose set is missing, damaged or never written may hold them (fail-safe). An erase's purge receipt reads its family
/// window by it.
pub async fn may_hold_units(
    file: &rtdb_catalog::proto::publication::File, units: &[[u8; 32]], store: &UnitStore, memory: &Arc<MemoryBudget>,
) -> Result<bool> {
    let due: Vec<Due> = units.iter().map(|unit| (*unit, Timestamp(0))).collect();
    Ok(file_hit(file, &due, store, memory).await?.is_some())
}

/// Selects the zero-based Row Group / page ordinals in `zone_maps` that may hold at least one closed
/// erasure unit in `closed_units`, narrowed first by the file's exact `unit_set` when present.
pub fn select_affected_row_groups(
    zone_maps: &PageDirectoryZoneMaps,
    unit_set: Option<&UnitSet>,
    closed_units: &[[u8; 32]],
) -> Vec<u32> {
    if closed_units.is_empty() {
        return Vec::new();
    }
    let active: Vec<[u8; 32]> = match unit_set {
        Some(set) => closed_units
            .iter()
            .copied()
            .filter(|unit| set.contains(unit_fingerprint(unit)))
            .collect(),
        None => closed_units.to_vec(),
    };
    if active.is_empty() {
        return Vec::new();
    }
    affected_pages_from_zone_maps(zone_maps, &active)
}

/// Plans Row-Group `PageView` redaction vs whole-file rewrite for one cold file using its
/// [`PageDirectoryZoneMaps`] and exact [`UnitSet`].
///
/// - Skips the file immediately with zero page reads when `unit_set` proves no closed unit is present.
/// - Falls back to `FullRewrite(RewriteReason::MissingZoneMaps)` when `zone_maps` is absent and the
///   file cannot be ruled out.
/// - Selects only Row Groups whose `PageZoneMap` may contain a closed erasure unit.
/// - Short-circuits to `FullRewrite(RewriteReason::PatchRatioExceeded)` before invoking
///   `measure_redacted` when the combined patched-page share exceeds `max_patch_ratio_bps` (25% default).
/// - Selects `InPlacePadded` iff every redacted Row Group fits `redacted_len <= orig_len`, computing
///   trailing zero-padding bytes so `PageView`'s exact-plaintext-length invariant holds.
pub fn plan_row_group_patch<F>(
    zone_maps: Option<&PageDirectoryZoneMaps>,
    unit_set: Option<&UnitSet>,
    closed_units: &[[u8; 32]],
    existing_patched: &BTreeSet<u32>,
    max_patch_ratio_bps: u32,
    mut measure_redacted: F,
) -> Result<PagePatchDecision>
where
    F: FnMut(u32) -> Result<(u64, u64)>,
{
    if closed_units.is_empty() {
        return Ok(PagePatchDecision::InPlacePadded { patch_pages: Vec::new() });
    }
    if let Some(set) = unit_set {
        if !closed_units.iter().any(|unit| set.contains(unit_fingerprint(unit))) {
            return Ok(PagePatchDecision::InPlacePadded { patch_pages: Vec::new() });
        }
    }
    let Some(zone_maps) = zone_maps else {
        return Ok(PagePatchDecision::FullRewrite(RewriteReason::MissingZoneMaps));
    };
    let total_pages = zone_maps.pages.len();
    if total_pages == 0 {
        return Ok(PagePatchDecision::FullRewrite(RewriteReason::EmptyUnit));
    }
    let affected = select_affected_row_groups(zone_maps, unit_set, closed_units);
    if affected.is_empty() {
        return Ok(PagePatchDecision::InPlacePadded { patch_pages: Vec::new() });
    }
    let capped_bps = max_patch_ratio_bps.min(rtdb_unit_store::page_view::PATCH_RATIO_DENOMINATOR as u32);
    let mut combined = existing_patched.clone();
    combined.extend(affected.iter().copied());
    if patch_ratio_exceeded(combined.len(), total_pages, capped_bps) {
        return Ok(PagePatchDecision::FullRewrite(RewriteReason::PatchRatioExceeded {
            patched_pages: combined.len(),
            total_pages,
            max_ratio_bps: capped_bps,
        }));
    }
    let mut candidates = Vec::with_capacity(affected.len());
    for page in affected {
        let (orig_len, redacted_len) = measure_redacted(page)?;
        candidates.push(PagePatchCandidate { page, orig_len, redacted_len });
    }
    Ok(decide_page_patch_with_existing(total_pages, existing_patched, &candidates, capped_bps))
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

    fn name(seq: u64) -> ObjectName { ObjectName { space: rtdb_value::object::ObjectSpace::from_bytes([1; 32]), seq } }

    /// A file whose Bloom filter holds `units`, with no exact set.
    fn bloomed(units: &[u8]) -> publication::File {
        let memory = MemoryBudget::new(1 << 22);
        let mut builder = SegmentUnits::default();
        for &seed in units { builder.observe_unit(unit(seed), &memory).unwrap(); }
        publication::File { unit_filter: Some(builder.finish().unwrap().filter), ..Default::default() }
    }

    #[test]
    fn a_file_with_no_bloom_filter_is_a_candidate_for_every_due_unit() {
        let due = [(unit(1).0, Timestamp(10 * DAY)), (unit(2).0, Timestamp(7 * DAY))];
        let hits = bloom_hits(&publication::File::default(), &due).unwrap();
        assert_eq!(hits, due.to_vec(), "it holds no negative evidence");
        assert_eq!(confirmed(hits, None), Some((Timestamp(7 * DAY), false)), "and with no set it is rewritten");
    }

    #[test]
    fn a_bloom_miss_is_no_hit_and_asks_for_no_set() {
        let due = [(unit(9).0, Timestamp(10 * DAY))];
        assert!(bloom_hits(&bloomed(&[1, 2, 3]), &due).unwrap().is_empty());
    }

    #[test]
    fn a_bloom_hit_on_a_file_with_no_set_is_a_fail_safe_candidate_at_the_earliest_deadline() {
        let due = [(unit(2).0, Timestamp(8 * DAY)), (unit(3).0, Timestamp(6 * DAY))];
        let hits = bloom_hits(&bloomed(&[1, 2, 3]), &due).unwrap();
        assert_eq!(confirmed(hits, None), Some((Timestamp(6 * DAY), false)));
    }

    #[test]
    fn the_exact_set_drops_a_bloom_false_positive_and_keeps_the_units_it_holds() {
        let set = UnitSet::of_units([unit(1), unit(2)]);
        let bloom = vec![(unit(3).0, Timestamp(4 * DAY)), (unit(2).0, Timestamp(9 * DAY))];
        assert_eq!(confirmed(bloom.clone(), Some(&set)), Some((Timestamp(9 * DAY), true)), "only the unit the set holds counts");
        assert_eq!(confirmed(vec![bloom[0]], Some(&set)), None, "a Bloom hit the set does not confirm triggers no rewrite");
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

    #[test]
    fn row_group_patch_uses_zone_maps_and_unit_set_for_in_place_padded_or_full_rewrite() {
        use rtdb_format::zone_map::{PageZoneMap, unit_bit};

        let salt = [0x5A; 32];
        let erased = unit(1);
        let erased_bit = unit_bit(&salt, &erased.0);
        let other = (2u8..=255)
            .map(unit)
            .find(|u| unit_bit(&salt, &u.0) != erased_bit)
            .expect("distinct bloom bit for other unit");
        let absent = (2u8..=255)
            .map(unit)
            .find(|u| u != &other && (unit_bit(&salt, &u.0) & (erased_bit | unit_bit(&salt, &other.0))) == 0)
            .expect("disjoint bloom bit for absent unit");

        let page_of = |u: &UnitDigest| PageZoneMap {
            label_bloom_or_bitset: 0,
            erasure_unit_bloom: unit_bit(&salt, &u.0),
            all_erased_before_epoch: None,
            min_valid_from: 0,
            max_valid_to: 100,
            flags: 0,
            single_unit_salted_tag: None,
        };

        // 8 Row Groups; only Row Group 2 and Row Group 6 carry `erased` (2 / 8 = 25% <= 25%).
        let zms = PageDirectoryZoneMaps {
            zone_map_salt: salt,
            pages: vec![
                page_of(&other),
                page_of(&other),
                page_of(&erased),
                page_of(&other),
                page_of(&other),
                page_of(&other),
                page_of(&erased),
                page_of(&other),
            ],
        };
        let set = UnitSet::of_units([erased, other]);
        let empty_existing = BTreeSet::new();

        // 1. Exact UnitSet miss skips all pages without invoking measure_redacted.
        let mut measured = Vec::new();
        let skipped = plan_row_group_patch(
            Some(&zms),
            Some(&set),
            &[absent.0],
            &empty_existing,
            DEFAULT_MAX_PATCH_RATIO_BPS,
            |page| {
                measured.push(page);
                Ok((4096, 2048))
            },
        ).unwrap();
        assert_eq!(skipped, PagePatchDecision::InPlacePadded { patch_pages: Vec::new() });
        assert!(measured.is_empty());

        // 2. <= 25% affected Row Groups and redacted_len <= orig_len -> InPlacePadded with exact zero padding.
        let mut measured = Vec::new();
        let in_place = plan_row_group_patch(
            Some(&zms),
            Some(&set),
            &[erased.0],
            &empty_existing,
            DEFAULT_MAX_PATCH_RATIO_BPS,
            |page| {
                measured.push(page);
                Ok((8192, 6000))
            },
        ).unwrap();
        assert_eq!(measured, vec![2, 6]);
        assert_eq!(
            in_place,
            PagePatchDecision::InPlacePadded {
                patch_pages: vec![
                    PaddedPagePlan { page: 2, orig_len: 8192, redacted_len: 6000, padding_bytes: 2192 },
                    PaddedPagePlan { page: 6, orig_len: 8192, redacted_len: 6000, padding_bytes: 2192 },
                ],
            }
        );

        // 3. Redacted page exceeds orig_len -> FullRewrite(PageGrowth).
        let grown = plan_row_group_patch(
            Some(&zms),
            Some(&set),
            &[erased.0],
            &empty_existing,
            DEFAULT_MAX_PATCH_RATIO_BPS,
            |page| Ok(if page == 6 { (8192, 8193) } else { (8192, 4000) }),
        ).unwrap();
        assert_eq!(
            grown,
            PagePatchDecision::FullRewrite(RewriteReason::PageGrowth {
                page: 6,
                orig_len: 8192,
                redacted_len: 8193,
            })
        );

        // 4. Existing overlay pushes patched share over 25% -> short-circuits before measuring pages.
        let prior = BTreeSet::from([0u32]);
        let mut measured_on_overflow = false;
        let ratio_exceeded = plan_row_group_patch(
            Some(&zms),
            Some(&set),
            &[erased.0],
            &prior,
            DEFAULT_MAX_PATCH_RATIO_BPS,
            |_| {
                measured_on_overflow = true;
                Ok((8192, 4000))
            },
        ).unwrap();
        assert!(!measured_on_overflow, "ratio check short-circuits before page measurement");
        assert_eq!(
            ratio_exceeded,
            PagePatchDecision::FullRewrite(RewriteReason::PatchRatioExceeded {
                patched_pages: 3,
                total_pages: 8,
                max_ratio_bps: DEFAULT_MAX_PATCH_RATIO_BPS,
            })
        );

        // 5. Missing zone maps when UnitSet confirms a closed unit -> FullRewrite(MissingZoneMaps).
        let missing = plan_row_group_patch(
            None,
            Some(&set),
            &[erased.0],
            &empty_existing,
            DEFAULT_MAX_PATCH_RATIO_BPS,
            |_| Ok((8192, 4000)),
        ).unwrap();
        assert_eq!(missing, PagePatchDecision::FullRewrite(RewriteReason::MissingZoneMaps));
    }
}
