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

use rtdb_blob::key::ObjectKey;
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_core::erasure::{ErasurePolicy, LineageErasures};
use rtdb_fold_persisted::catalog::BoundedCatalog;
use rtdb_format::parquet::{
    ParquetEventFile, ParquetWriteOptions, write_patched_footer_padded,
    write_redacted_row_group_padded,
};
use rtdb_format::table_keys::TrieKey;
use rtdb_format::zone_map::PageDirectoryZoneMaps;
use rtdb_catalog::{
    CatalogTrie, ColdManifest, ColdManifestSummary, ColdRunEntry, FailSafe, SegmentEvidence,
    UnitSegmentIndex, UnitSet, proto::publication, put_cold_manifest, read_cold_manifest,
    read_unit_set, unit_fingerprint,
};
use rtdb_store::ObjectRead;
use rtdb_unit_store::page_view::{
    PATCH_RATIO_DENOMINATOR, PageView, PatchPage, affected_pages_from_zone_maps,
    decide_page_patch_with_existing, pack_patch_pages, parquet_footer_page,
    parquet_row_group_page, patch_ratio_exceeded,
};
pub use rtdb_unit_store::page_view::{
    DEFAULT_MAX_PATCH_RATIO_BPS, PaddedPagePlan, PagePatchCandidate, PagePatchDecision,
    RewriteReason,
};
use rtdb_unit_store::{unit_name::UnitName, unit_store::UnitStore};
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

/// Result of attempting in-place Row-Group [`PageView`] redaction on a sealed cold Parquet unit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ParquetPatchOutcome {
    /// No Row Groups contained any closed erasure units; the base file stays untouched.
    Unchanged,
    /// Affected Row Groups and the Parquet footer were zero-padded to exact base lengths, sealed
    /// into `patch_key`, and overlaid onto the base unit via `view`.
    Patched {
        view: PageView,
        patch_key: ObjectKey,
        patched_row_groups: Vec<u32>,
        footer_page: u32,
    },
    /// At least one constraint failed (Row-Group or footer growth, patched share above threshold,
    /// empty unit, or missing zone maps); caller must run a whole-file erasure rewrite.
    FullRewrite(RewriteReason),
}

/// Attempts in-place Row-Group [`PageView`] redaction on a sealed cold Parquet file (`base_key`)
/// using [`write_redacted_row_group_padded`] and [`write_patched_footer_padded`].
///
/// Falls back automatically to [`ParquetPatchOutcome::FullRewrite`] whenever either padded helper
/// returns `None` (outgrown page or footer), cumulative patched Row Groups exceed
/// `max_patch_ratio_bps` (default 25%), the unit is empty, or per-page zone maps are absent.
#[allow(clippy::too_many_arguments)]
pub async fn publish_parquet_row_group_patch<F>(
    store: &UnitStore,
    base_key: ObjectKey,
    patch_key: ObjectKey,
    existing_view: Option<&PageView>,
    zone_maps: Option<&PageDirectoryZoneMaps>,
    unit_set: Option<&UnitSet>,
    closed_units: &[[u8; 32]],
    max_patch_ratio_bps: u32,
    options: ParquetWriteOptions,
    mut redact_row_group: F,
) -> Result<ParquetPatchOutcome>
where
    F: FnMut(u32, arrow_array::RecordBatch) -> Result<arrow_array::RecordBatch>,
{
    if let Some(view) = existing_view
        && view.base() != &base_key
    {
        return Err(crate::invalid("Existing PageView base does not match target Parquet unit"));
    }
    if closed_units.is_empty() {
        return Ok(ParquetPatchOutcome::Unchanged);
    }
    if let Some(set) = unit_set
        && !closed_units.iter().any(|unit| set.contains(unit_fingerprint(unit)))
    {
        return Ok(ParquetPatchOutcome::Unchanged);
    }
    let Some(zone_maps) = zone_maps else {
        return Ok(ParquetPatchOutcome::FullRewrite(RewriteReason::MissingZoneMaps));
    };
    let total_row_groups = zone_maps.pages.len();
    if total_row_groups == 0 {
        return Ok(ParquetPatchOutcome::FullRewrite(RewriteReason::EmptyUnit));
    }
    let affected = select_affected_row_groups(zone_maps, unit_set, closed_units);
    if affected.is_empty() {
        return Ok(ParquetPatchOutcome::Unchanged);
    }
    let total_rg_u32 = u32::try_from(total_row_groups).map_err(crate::invalid)?;
    let mut combined: BTreeSet<u32> = existing_view
        .map(|view| {
            view.pages()
                .keys()
                .copied()
                .filter(|&phys| phys >= 1 && phys <= total_rg_u32)
                .map(|phys| phys - 1)
                .collect()
        })
        .unwrap_or_default();
    combined.extend(affected.iter().copied());
    let capped_bps = max_patch_ratio_bps.min(PATCH_RATIO_DENOMINATOR as u32);
    if patch_ratio_exceeded(combined.len(), total_row_groups, capped_bps) {
        return Ok(ParquetPatchOutcome::FullRewrite(RewriteReason::PatchRatioExceeded {
            patched_pages: combined.len(),
            total_pages: total_row_groups,
            max_ratio_bps: capped_bps,
        }));
    }

    let bytes = match existing_view {
        Some(view) => store.read_view(view).await?,
        None => store.read_object(&base_key, ObjectRead::Whole).await?,
    };
    let mut parquet = ParquetEventFile::from_bytes(bytes)?;
    if parquet.page_count() != total_row_groups {
        return Err(crate::invalid("Parquet Row Group count differs from its PageDirectoryZoneMaps"));
    }
    let schema = parquet.full_schema();
    let footer_page = parquet_footer_page(total_row_groups)
        .ok_or_else(|| crate::invalid("Parquet Row Group count exceeds addressable page ordinal"))?;

    let mut patched_meta = Vec::with_capacity(affected.len());
    let mut patched_rgs = Vec::with_capacity(affected.len());
    for &rg_u32 in &affected {
        let rg_idx = usize::try_from(rg_u32).map_err(crate::invalid)?;
        let range = parquet.page_range(rg_idx)?;
        let orig_len_u64 = range
            .end
            .checked_sub(range.start)
            .ok_or_else(|| crate::invalid("Parquet Row Group byte range is inverted"))?;
        let orig_len = usize::try_from(orig_len_u64).map_err(crate::invalid)?;
        let rg_ordinal = i16::try_from(rg_idx).map_err(crate::invalid)?;
        let orig_batch = parquet.read_page(rg_idx)?;
        let redacted_batch = redact_row_group(rg_u32, orig_batch)?;
        let Some(padded) = write_redacted_row_group_padded(
            schema.as_ref(),
            &redacted_batch,
            range.start,
            orig_len,
            rg_ordinal,
            options,
        )? else {
            return Ok(ParquetPatchOutcome::FullRewrite(RewriteReason::PageGrowth {
                page: rg_u32,
                orig_len: orig_len_u64,
                redacted_len: orig_len_u64.saturating_add(1),
            }));
        };
        patched_meta.push((rg_idx, padded.metadata));
        patched_rgs.push((rg_u32, padded.bytes));
    }

    let footer_range = parquet.layout().footer_page_range();
    let orig_footer_len_u64 = footer_range
        .end
        .checked_sub(footer_range.start)
        .ok_or_else(|| crate::invalid("Parquet footer byte range is inverted"))?;
    let orig_footer_len = usize::try_from(orig_footer_len_u64).map_err(crate::invalid)?;
    let Some(padded_footer) =
        write_patched_footer_padded(parquet.parquet_metadata(), &patched_meta, orig_footer_len)?
    else {
        return Ok(ParquetPatchOutcome::FullRewrite(RewriteReason::PageGrowth {
            page: footer_page,
            orig_len: orig_footer_len_u64,
            redacted_len: orig_footer_len_u64.saturating_add(1),
        }));
    };

    let mut raw_pages = Vec::with_capacity(patched_rgs.len() + 1);
    for (_, rg_bytes) in &patched_rgs {
        raw_pages.push(rg_bytes.clone());
    }
    raw_pages.push(padded_footer);
    let (payload, paging) = pack_patch_pages(&raw_pages);
    let patch_unit = UnitName::new(patch_key.clone()).map_err(crate::invalid)?;
    let _stored = store.put_unit(&patch_unit, &paging, payload).await?;

    let mut overlay = existing_view.map(|view| view.pages().clone()).unwrap_or_default();
    for (local_idx, (rg_u32, _)) in patched_rgs.iter().enumerate() {
        let phys_page = parquet_row_group_page(*rg_u32)
            .ok_or_else(|| crate::invalid("Parquet Row Group page ordinal overflow"))?;
        overlay.insert(
            phys_page,
            PatchPage {
                patch: patch_key.clone(),
                page: u32::try_from(local_idx).map_err(crate::invalid)?,
            },
        );
    }
    let footer_local = u32::try_from(patched_rgs.len()).map_err(crate::invalid)?;
    overlay.insert(
        footer_page,
        PatchPage {
            patch: patch_key.clone(),
            page: footer_local,
        },
    );
    let view = PageView::new(base_key, overlay)?;
    Ok(ParquetPatchOutcome::Patched {
        view,
        patch_key,
        patched_row_groups: affected,
        footer_page,
    })
}

/// Per-run unit and zone-map evidence supplied to [`settle_cold_manifest_erasure`] when deciding
/// whether a shared cold Parquet run can be redacted in place via [`PageView`].
#[derive(Clone, Debug, Default)]
pub struct ColdRunPatchEvidence {
    pub zone_maps: Option<PageDirectoryZoneMaps>,
    pub unit_set: Option<UnitSet>,
}

/// One shared cold run that could not be redacted in place via [`PageView`] and must be scheduled
/// for a full-file erasure rewrite before its manifest can advance `erase_settled_through`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColdFullRewriteRequest {
    pub table: TableRef,
    pub manifest_key: ObjectKey,
    pub trie_key: TrieKey,
    pub data_key: ObjectKey,
    pub meta_key: ObjectKey,
    pub reason: RewriteReason,
}

/// Result of settling physical erasures across one unsettled [`ColdManifest`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColdManifestErasureResult {
    /// Newly published immutable successor manifest and its summary when at least one run changed
    /// (patched via `PageView`, cleared with zero rewrite, or dropped as a retired compartment).
    pub replacement: Option<(ColdManifest, ColdManifestSummary)>,
    /// `true` when every run in the manifest belonged to a retired compartment and was removed
    /// without rewriting any S3 data, leaving the manifest empty so the caller should remove it.
    pub manifest_emptied: bool,
    /// Sealed `PageView` patch objects uploaded during this settlement pass.
    pub published_patches: Vec<ObjectKey>,
    /// Shared runs that triggered [`ParquetPatchOutcome::FullRewrite`] and remain unsettled until
    /// their full-file erasure rewrite completes.
    pub full_rewrites: Vec<ColdFullRewriteRequest>,
    /// Count of runs already settled at or past `target_erase_cut`, skipped with zero I/O.
    pub runs_skipped: usize,
    /// Count of runs settled during this pass (clean check, in-place `PageView` patch, or
    /// compartment crypto-shred drop).
    pub runs_settled: usize,
    /// Count of single-compartment runs dropped directly because their compartment key is retired
    /// in every region.
    pub runs_crypto_shredded: usize,
}

/// Settles physical erasure for one unsettled [`ColdManifest`] (`old_manifest_key`):
///
/// - Skips runs with `erase_settled_through >= target_erase_cut` with zero S3 data reads.
/// - Drops single-compartment runs whose compartment unit is in `retired_compartments` (already
///   retired in all regions) at or below `target_erase_cut` without rewriting Parquet data.
/// - Invokes [`publish_parquet_row_group_patch`] on shared cold Parquet runs, updating each
///   patched [`ColdRunEntry`]'s `page_view` and advancing `erase_settled_through`, or enqueuing a
///   [`ColdFullRewriteRequest`] when [`ParquetPatchOutcome::FullRewrite`] is returned (keeping
///   that run's `erase_settled_through` below `target_erase_cut` so the manifest stays pending).
/// - Publishes the updated immutable [`ColdManifest`] under `new_manifest_key` via
///   [`put_cold_manifest`] whenever at least one run changed.
#[allow(clippy::too_many_arguments)]
pub async fn settle_cold_manifest_erasure<E, P, R>(
    store: &UnitStore,
    memory: &Arc<MemoryBudget>,
    table: &TableRef,
    old_manifest_key: &ObjectKey,
    new_manifest_key: ObjectKey,
    target_erase_cut: Version,
    closed_units: &BTreeSet<UnitDigest>,
    retired_compartments: &BTreeSet<UnitDigest>,
    max_patch_ratio_bps: u32,
    options: ParquetWriteOptions,
    mut load_evidence: E,
    mut next_patch_key: P,
    mut redact_row_group: R,
) -> Result<ColdManifestErasureResult>
where
    E: FnMut(&ColdRunEntry) -> Result<ColdRunPatchEvidence>,
    P: FnMut(&ColdRunEntry) -> Result<ObjectKey>,
    R: FnMut(&ColdRunEntry, u32, arrow_array::RecordBatch) -> Result<arrow_array::RecordBatch>,
{
    let manifest = read_cold_manifest(store, old_manifest_key, memory).await?;
    let closed_slice: Vec<[u8; 32]> = closed_units.iter().map(|unit| unit.0).collect();

    let mut next_entries = Vec::with_capacity(manifest.entries.len());
    let mut published_patches = Vec::new();
    let mut full_rewrites = Vec::new();
    let mut runs_skipped = 0usize;
    let mut runs_settled = 0usize;
    let mut runs_crypto_shredded = 0usize;
    let mut changed = false;

    for entry in manifest.entries {
        if entry.erase_settled_through >= target_erase_cut {
            runs_skipped += 1;
            next_entries.push(entry);
            continue;
        }
        if entry
            .compartment_unit
            .is_some_and(|unit| retired_compartments.contains(&unit))
            && entry.trie_key.through() <= target_erase_cut
        {
            runs_crypto_shredded += 1;
            runs_settled += 1;
            changed = true;
            continue;
        }
        if !entry.is_parquet() {
            full_rewrites.push(ColdFullRewriteRequest {
                table: table.clone(),
                manifest_key: old_manifest_key.clone(),
                trie_key: entry.trie_key.clone(),
                data_key: entry.data_key.clone(),
                meta_key: entry.meta_key.clone(),
                reason: RewriteReason::MissingZoneMaps,
            });
            next_entries.push(entry);
            continue;
        }

        let evidence = load_evidence(&entry)?;
        let patch_key = next_patch_key(&entry)?;
        let outcome = publish_parquet_row_group_patch(
            store,
            entry.data_key.clone(),
            patch_key,
            entry.page_view.as_ref(),
            evidence.zone_maps.as_ref(),
            evidence.unit_set.as_ref(),
            &closed_slice,
            max_patch_ratio_bps,
            options,
            |rg, batch| redact_row_group(&entry, rg, batch),
        )
        .await?;

        match outcome {
            ParquetPatchOutcome::Unchanged => {
                next_entries.push(entry.with_erase_settled_through(target_erase_cut));
                runs_settled += 1;
                changed = true;
            }
            ParquetPatchOutcome::Patched { view, patch_key, .. } => {
                let updated = entry.with_page_view(view)?.with_erase_settled_through(target_erase_cut);
                next_entries.push(updated);
                published_patches.push(patch_key);
                runs_settled += 1;
                changed = true;
            }
            ParquetPatchOutcome::FullRewrite(reason) => {
                full_rewrites.push(ColdFullRewriteRequest {
                    table: table.clone(),
                    manifest_key: old_manifest_key.clone(),
                    trie_key: entry.trie_key.clone(),
                    data_key: entry.data_key.clone(),
                    meta_key: entry.meta_key.clone(),
                    reason,
                });
                next_entries.push(entry);
            }
        }
    }

    if next_entries.is_empty() {
        return Ok(ColdManifestErasureResult {
            replacement: None,
            manifest_emptied: true,
            published_patches,
            full_rewrites,
            runs_skipped,
            runs_settled,
            runs_crypto_shredded,
        });
    }

    let replacement = if changed {
        let next_manifest = ColdManifest::new(next_entries)?;
        let next_summary = put_cold_manifest(store, new_manifest_key, &next_manifest).await?;
        Some((next_manifest, next_summary))
    } else {
        None
    };

    Ok(ColdManifestErasureResult {
        replacement,
        manifest_emptied: false,
        published_patches,
        full_rewrites,
        runs_skipped,
        runs_settled,
        runs_crypto_shredded,
    })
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

    #[tokio::test]
    async fn parquet_row_group_pageview_patch_redacts_in_place_and_falls_back_on_growth_or_ratio() {
        use rtdb_format::{
            EventFile,
            batch::{EventBatch, copy_compaction_batch},
            event::{EventPositionLayout, StoredEvent, StoredOperation},
            parquet::{PARQUET_FILE, write_parquet_pages},
            zone_map::{PageZoneMap, unit_bit},
        };
        use rtdb_value::{
            id::Iid,
            logical::{LogicalType, ScalarType},
            ordered::StructFields,
            position::TxId,
            time::{EventPosition, Interval},
            value::Value,
        };

        let store = rtdb_unit_store::memory::writer();
        let memory = MemoryBudget::new(64 * 1024 * 1024);
        let put_fields = StructFields::from([
            ("_id".into(), LogicalType::Scalar(ScalarType::I64)),
            ("secret".into(), LogicalType::Scalar(ScalarType::Utf8)),
        ]);

        let build_rg = |rg: u8, rows: usize, redact: bool, bloat: bool| -> arrow_array::RecordBatch {
            let events: Vec<StoredEvent> = (0..rows)
                .map(|idx| {
                    let mut iid_bytes = [0u8; 16];
                    iid_bytes[0] = rg;
                    iid_bytes[15] = idx as u8;
                    let operation = if redact {
                        StoredOperation::Redacted
                    } else {
                        let text = if bloat {
                            (0..64)
                                .map(|chunk| format!("{:016x}", (idx as u64).wrapping_mul(6364136223846793005).wrapping_add((chunk as u64).wrapping_mul(1442695040888963407))))
                                .collect::<String>()
                        } else {
                            format!("payload-rg{rg}-row{idx:03}-{:016x}-{:016x}", (idx as u64).wrapping_mul(999_983), (rg as u64 + 1).wrapping_mul(2_654_435_761))
                        };
                        StoredOperation::Put(StructFields::from([
                            ("_id".into(), Value::I64((rg as i64) * 100 + idx as i64)),
                            ("secret".into(), Value::Utf8(text)),
                        ]))
                    };
                    StoredEvent {
                        admission: None,
                        position: Some(EventPosition { transaction: TxId((rg as i64) * 100 + idx as i64 + 1), ordinal: 0 }),
                        origin: None,
                        commit_position: 0,
                        entity_key: None,
                        iid: Iid(iid_bytes),
                        system_from: Timestamp(1_000 + idx as i64),
                        valid_time: Interval::ALL,
                        recency: Some(Timestamp(2_000)),
                        operation,
                    }
                })
                .collect();
            copy_compaction_batch(
                &events,
                Some(put_fields.clone()),
                None,
                true,
                true,
                Some(EventPositionLayout::Positioned),
                &memory,
            )
            .unwrap()
            .as_record_batch()
            .clone()
        };

        let batches = [
            build_rg(0, 16, false, false),
            build_rg(1, 16, false, false),
            build_rg(2, 16, false, false),
            build_rg(3, 16, false, false),
        ];
        let options = ParquetWriteOptions::indexed_cold();
        let parquet_bytes = write_parquet_pages(batches[0].schema_ref(), batches.iter(), options).unwrap();

        let base_key = ObjectKey::new("~objects/00000000000040008000000000000001/01").unwrap();
        let base_unit = UnitName::new(base_key.clone()).unwrap();
        let _stored = store.put_unit(&base_unit, &PARQUET_FILE, bytes::Bytes::from(parquet_bytes)).await.unwrap();

        let salt = [0x91; 32];
        let unit_rg1 = unit(1);
        let bit_rg1 = unit_bit(&salt, &unit_rg1.0);
        let unit_rg2 = (2u8..=255)
            .map(unit)
            .find(|u| unit_bit(&salt, &u.0) != bit_rg1)
            .expect("distinct bloom bit for rg2");
        let bit_rg2 = unit_bit(&salt, &unit_rg2.0);
        let unit_other = (2u8..=255)
            .map(unit)
            .find(|u| (unit_bit(&salt, &u.0) & (bit_rg1 | bit_rg2)) == 0)
            .expect("disjoint bloom bit for other rgs");
        let zm_of = |u: &UnitDigest| PageZoneMap {
            label_bloom_or_bitset: 0,
            erasure_unit_bloom: unit_bit(&salt, &u.0),
            all_erased_before_epoch: None,
            min_valid_from: 0,
            max_valid_to: 100,
            flags: 0,
            single_unit_salted_tag: None,
        };
        let zms = PageDirectoryZoneMaps {
            zone_map_salt: salt,
            pages: vec![zm_of(&unit_other), zm_of(&unit_rg1), zm_of(&unit_rg2), zm_of(&unit_other)],
        };
        let set = UnitSet::of_units([unit_rg1, unit_rg2, unit_other]);

        // 1. Redacting 1 of 4 Row Groups (25% <= 25%) succeeds in place via padded PageView.
        let patch_key = ObjectKey::new("~objects/00000000000040008000000000000001/02").unwrap();
        let outcome = publish_parquet_row_group_patch(
            &store,
            base_key.clone(),
            patch_key.clone(),
            None,
            Some(&zms),
            Some(&set),
            &[unit_rg1.0],
            DEFAULT_MAX_PATCH_RATIO_BPS,
            options,
            |rg, _orig| {
                assert_eq!(rg, 1);
                Ok(build_rg(1, 16, true, false))
            },
        )
        .await
        .unwrap();
        let view = match outcome {
            ParquetPatchOutcome::Patched { view, patched_row_groups, footer_page, .. } => {
                assert_eq!(patched_row_groups, vec![1]);
                assert_eq!(footer_page, 5);
                view
            }
            other => panic!("expected Patched outcome, got {other:?}"),
        };

        // Reading back through UnitStore::read_view yields a valid Parquet file with RG 1 redacted and RGs 0,2,3 intact.
        let composed = store.read_view(&view).await.unwrap();
        let mut reader = EventFile::open(Arc::from(composed.as_ref())).unwrap();
        assert_eq!(reader.page_count(), 4);
        let rg0 = EventBatch::new(reader.read_page(0).unwrap()).unwrap();
        assert!(matches!(rg0.read_event(0).unwrap().operation, StoredOperation::Put(_)));
        let rg1 = EventBatch::new(reader.read_page(1).unwrap()).unwrap();
        assert_eq!(rg1.len(), 16);
        assert!(matches!(rg1.read_event(0).unwrap().operation, StoredOperation::Redacted));
        let rg2 = EventBatch::new(reader.read_page(2).unwrap()).unwrap();
        assert!(matches!(rg2.read_event(0).unwrap().operation, StoredOperation::Put(_)));

        // 2. Patching RG 2 on top of the existing overlay reaches 2/4 = 50% > 25% -> FullRewrite(PatchRatioExceeded).
        let patch_key_2 = ObjectKey::new("~objects/00000000000040008000000000000001/03").unwrap();
        let over_ratio = publish_parquet_row_group_patch(
            &store,
            base_key.clone(),
            patch_key_2.clone(),
            Some(&view),
            Some(&zms),
            Some(&set),
            &[unit_rg2.0],
            DEFAULT_MAX_PATCH_RATIO_BPS,
            options,
            |_rg, _orig| panic!("ratio check must short-circuit before redacting"),
        )
        .await
        .unwrap();
        assert_eq!(
            over_ratio,
            ParquetPatchOutcome::FullRewrite(RewriteReason::PatchRatioExceeded {
                patched_pages: 2,
                total_pages: 4,
                max_ratio_bps: DEFAULT_MAX_PATCH_RATIO_BPS,
            })
        );

        // 3. When a replacement Row Group outgrows its original byte length -> FullRewrite(PageGrowth).
        let grown = publish_parquet_row_group_patch(
            &store,
            base_key,
            patch_key_2,
            None,
            Some(&zms),
            Some(&set),
            &[unit_rg1.0],
            DEFAULT_MAX_PATCH_RATIO_BPS,
            options,
            |_rg, _orig| Ok(build_rg(1, 16, false, true)),
        )
        .await
        .unwrap();
        assert!(matches!(
            grown,
            ParquetPatchOutcome::FullRewrite(RewriteReason::PageGrowth { page: 1, .. })
        ));
    }

    #[tokio::test]
    async fn settle_cold_manifest_erasure_patches_shared_parquet_drops_retired_compartment_and_enqueues_full_rewrite() {
        use rtdb_format::{
            EventFile,
            batch::{EventBatch, copy_compaction_batch},
            event::{EventPositionLayout, StoredEvent, StoredOperation},
            parquet::{PARQUET_FILE, write_parquet_pages},
            zone_map::{PageZoneMap, unit_bit},
        };
        use rtdb_value::{
            calendar::CivilDate,
            id::Iid,
            logical::{LogicalType, ScalarType},
            ordered::StructFields,
            position::TxId,
            time::{EventPosition, Interval},
            value::Value,
        };

        let store = rtdb_unit_store::memory::writer();
        let memory = MemoryBudget::new(64 * 1024 * 1024);
        let table = TableRef::new("public", "cold_events");
        let put_fields = StructFields::from([
            ("_id".into(), LogicalType::Scalar(ScalarType::I64)),
            ("secret".into(), LogicalType::Scalar(ScalarType::Utf8)),
        ]);

        let build_rg = |rg: u8, redact: bool| -> arrow_array::RecordBatch {
            let events: Vec<StoredEvent> = (0..16usize)
                .map(|idx| {
                    let mut iid_bytes = [0u8; 16];
                    iid_bytes[0] = rg;
                    iid_bytes[15] = idx as u8;
                    let operation = if redact {
                        StoredOperation::Redacted
                    } else {
                        let text = format!(
                            "cold-secret-rg{rg}-row{idx:03}-{:016x}-{:016x}",
                            (idx as u64).wrapping_mul(999_983),
                            (rg as u64 + 1).wrapping_mul(2_654_435_761),
                        );
                        StoredOperation::Put(StructFields::from([
                            ("_id".into(), Value::I64((rg as i64) * 100 + idx as i64)),
                            ("secret".into(), Value::Utf8(text)),
                        ]))
                    };
                    StoredEvent {
                        admission: None,
                        position: Some(EventPosition { transaction: TxId((rg as i64) * 100 + idx as i64 + 1), ordinal: 0 }),
                        origin: None,
                        commit_position: 0,
                        entity_key: None,
                        iid: Iid(iid_bytes),
                        system_from: Timestamp(1_000 + idx as i64),
                        valid_time: Interval::ALL,
                        recency: Some(Timestamp(2_000)),
                        operation,
                    }
                })
                .collect();
            copy_compaction_batch(
                &events,
                Some(put_fields.clone()),
                None,
                true,
                true,
                Some(EventPositionLayout::Positioned),
                &memory,
            )
            .unwrap()
            .as_record_batch()
            .clone()
        };

        let batches = [build_rg(0, false), build_rg(1, false), build_rg(2, false), build_rg(3, false)];
        let options = ParquetWriteOptions::indexed_cold();
        let parquet_bytes = write_parquet_pages(batches[0].schema_ref(), batches.iter(), options).unwrap();

        let shared_key = ObjectKey::new("~objects/data/l02-r20240102-b02.parquet").unwrap();
        let shared_unit = UnitName::new(shared_key.clone()).unwrap();
        let _stored = store.put_unit(&shared_unit, &PARQUET_FILE, bytes::Bytes::from(parquet_bytes)).await.unwrap();

        let salt = [0x44; 32];
        let unit_rg1 = unit(10);
        let bit_rg1 = unit_bit(&salt, &unit_rg1.0);
        let unit_rg2 = (11u8..=255)
            .map(unit)
            .find(|u| unit_bit(&salt, &u.0) != bit_rg1)
            .expect("distinct bloom bit for rg2");
        let bit_rg2 = unit_bit(&salt, &unit_rg2.0);
        let unit_other = (11u8..=255)
            .map(unit)
            .find(|u| (unit_bit(&salt, &u.0) & (bit_rg1 | bit_rg2)) == 0)
            .expect("disjoint bloom bit for other rgs");
        let zm_of = |u: &UnitDigest| PageZoneMap {
            label_bloom_or_bitset: 0,
            erasure_unit_bloom: unit_bit(&salt, &u.0),
            all_erased_before_epoch: None,
            min_valid_from: 0,
            max_valid_to: 100,
            flags: 0,
            single_unit_salted_tag: None,
        };
        let zms = PageDirectoryZoneMaps {
            zone_map_salt: salt,
            pages: vec![zm_of(&unit_other), zm_of(&unit_rg1), zm_of(&unit_rg2), zm_of(&unit_other)],
        };
        let unit_set = UnitSet::of_units([unit_rg1, unit_rg2, unit_other]);

        let shredded_tenant = UnitDigest::of(b"retired-compartment");
        let date = CivilDate::from_epoch_day(19_724).unwrap();
        let entry_settled = ColdRunEntry {
            source: None,
            trie_key: TrieKey::new(2, Some(date), Vec::new(), Version(10)).unwrap(),
            data_key: ObjectKey::new("~objects/data/l02-r20240101-b01.parquet").unwrap(),
            meta_key: ObjectKey::new("tables/1/meta/l02-r20240101-b01.arrow").unwrap(),
            min_system_from: Timestamp(100),
            max_system_from: Timestamp(200),
            min_recency: Timestamp(100),
            max_recency: Timestamp(300),
            byte_len: 4_096,
            meta_byte_len: None,
            data_sha256: None,
            meta_sha256: None,
            first: Some(Version(1)),
            compartment_unit: None,
            page_view: None,
            erase_settled_through: Version(100),
            iids: None,
        };
        let entry_shared = ColdRunEntry {
            source: None,
            trie_key: TrieKey::new(2, Some(date), Vec::new(), Version(20)).unwrap(),
            data_key: shared_key.clone(),
            meta_key: ObjectKey::new("tables/1/meta/l02-r20240102-b02.arrow").unwrap(),
            min_system_from: Timestamp(300),
            max_system_from: Timestamp(400),
            min_recency: Timestamp(300),
            max_recency: Timestamp(500),
            byte_len: 8_192,
            meta_byte_len: None,
            data_sha256: None,
            meta_sha256: None,
            first: Some(Version(11)),
            compartment_unit: None,
            page_view: None,
            erase_settled_through: Version(0),
            iids: None,
        };
        let entry_shred = ColdRunEntry {
            source: None,
            trie_key: TrieKey::new(2, Some(date), Vec::new(), Version(30)).unwrap(),
            data_key: ObjectKey::new("~objects/data/l02-r20240103-b03.parquet").unwrap(),
            meta_key: ObjectKey::new("tables/1/meta/l02-r20240103-b03.arrow").unwrap(),
            min_system_from: Timestamp(500),
            max_system_from: Timestamp(600),
            min_recency: Timestamp(500),
            max_recency: Timestamp(700),
            byte_len: 16_384,
            meta_byte_len: None,
            data_sha256: None,
            meta_sha256: None,
            first: Some(Version(21)),
            compartment_unit: Some(shredded_tenant),
            page_view: None,
            erase_settled_through: Version(0),
            iids: None,
        };

        let old_manifest_key = ObjectKey::new("~objects/cold/m-0001.rcm").unwrap();
        let initial_manifest = ColdManifest::new(vec![entry_settled, entry_shared, entry_shred]).unwrap();
        put_cold_manifest(&store, old_manifest_key.clone(), &initial_manifest).await.unwrap();

        let new_manifest_key = ObjectKey::new("~objects/cold/m-0002.rcm").unwrap();
        let patch_key = ObjectKey::new("~objects/patches/p-0001.pages").unwrap();
        let res = settle_cold_manifest_erasure(
            &store,
            &memory,
            &table,
            &old_manifest_key,
            new_manifest_key.clone(),
            Version(100),
            &BTreeSet::from([unit_rg1]),
            &BTreeSet::from([shredded_tenant]),
            DEFAULT_MAX_PATCH_RATIO_BPS,
            options,
            |_entry| Ok(ColdRunPatchEvidence {
                zone_maps: Some(zms.clone()),
                unit_set: Some(unit_set.clone()),
            }),
            |_entry| Ok(patch_key.clone()),
            |_entry, rg, _orig| {
                assert_eq!(rg, 1);
                Ok(build_rg(1, true))
            },
        )
        .await
        .unwrap();

        assert!(!res.manifest_emptied);
        assert_eq!(res.runs_skipped, 1);
        assert_eq!(res.runs_crypto_shredded, 1);
        assert_eq!(res.runs_settled, 2);
        assert_eq!(res.published_patches, vec![patch_key]);
        assert!(res.full_rewrites.is_empty());

        let (updated_manifest, updated_summary) = res.replacement.expect("updated manifest published");
        assert_eq!(updated_manifest.entries.len(), 2);
        assert_eq!(updated_summary.erase_settled_through, Version(100));
        let patched_entry = updated_manifest
            .entries
            .iter()
            .find(|e| e.data_key == shared_key)
            .expect("shared entry kept");
        let view = patched_entry.page_view.as_ref().expect("PageView attached");
        let composed = store.read_view(view).await.unwrap();
        let mut reader = EventFile::open(Arc::from(composed.as_ref())).unwrap();
        let rg1 = EventBatch::new(reader.read_page(1).unwrap()).unwrap();
        assert!(matches!(rg1.read_event(0).unwrap().operation, StoredOperation::Redacted));

        // Second erasure targeting RG 2 pushes cumulative ratio to 2/4 (50% > 25%) -> FullRewrite enqueued.
        let res2 = settle_cold_manifest_erasure(
            &store,
            &memory,
            &table,
            &new_manifest_key,
            ObjectKey::new("~objects/cold/m-0003.rcm").unwrap(),
            Version(150),
            &BTreeSet::from([unit_rg2]),
            &BTreeSet::new(),
            DEFAULT_MAX_PATCH_RATIO_BPS,
            options,
            |entry| {
                if entry.data_key == shared_key {
                    Ok(ColdRunPatchEvidence {
                        zone_maps: Some(zms.clone()),
                        unit_set: Some(unit_set.clone()),
                    })
                } else {
                    Ok(ColdRunPatchEvidence {
                        zone_maps: Some(zms.clone()),
                        unit_set: Some(UnitSet::default()),
                    })
                }
            },
            |_entry| Ok(ObjectKey::new("~objects/patches/p-0002.pages").unwrap()),
            |_entry, _rg, _orig| panic!("ratio overflow must short-circuit before redacting"),
        )
        .await
        .unwrap();

        assert_eq!(res2.full_rewrites.len(), 1);
        assert_eq!(res2.full_rewrites[0].data_key, shared_key);
        assert_eq!(
            res2.full_rewrites[0].reason,
            RewriteReason::PatchRatioExceeded {
                patched_pages: 2,
                total_pages: 4,
                max_ratio_bps: DEFAULT_MAX_PATCH_RATIO_BPS,
            }
        );
        // The already-clean entry advanced to 150 while the shared entry stayed at 100, so the
        // manifest summary's min erase_settled_through remains 100 (< 150) until full rewrite lands.
        let (_, summary2) = res2.replacement.expect("clean entry advanced");
        assert_eq!(summary2.erase_settled_through, Version(100));
    }
}
