//! Cold-tier Parquet promotion policy, Row-Group sizing, and compartment-aligned cold clustering.
//!
//! Hot current files (`rc`) and recent warm historical runs (`r<date>`) stay in Arrow IPC with small
//! ~1,024-row pages for low-latency OLTP point reads. Once a historical run's newest recency bound ages
//! past `ColdTierPolicy::warm_window`, compaction graduates it to cold Parquet (16,384-row Row Groups
//! for indexed tables, 65,536-row Row Groups for append-heavy archives) without dual-format copies.
//!
//! When compartment clustering is enabled, cold compaction partitions single-compartment entities into
//! dedicated cold outputs (preserving canonical ascending `_iid`, descending `_system_from` order) so
//! closing that compartment retires its `keyhome` key in O(1) with zero S3 data rewrite, while shared
//! multi-subject runs stay cleanly separated for Row-Group `PageView` redaction.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use rtdb_blob::key::ObjectKey;
use rtdb_catalog::{
    CatalogTrie, ColdManifestSummary, ColdOffloadOutcome, ColdRunEntry, CompartmentRetirement,
    MAX_COLD_MANIFEST_RUNS, TrieCatalog, put_cold_manifest,
};
pub use rtdb_format::DataFormat;
pub use rtdb_format::parquet::{ARCHIVE_COLD_ROW_GROUP_ROWS, INDEXED_COLD_ROW_GROUP_ROWS};
use rtdb_format::parquet::{DEFAULT_ZSTD_LEVEL, ParquetWriteOptions};
use rtdb_format::table_keys::{TableSlug, TrieKey};
use rtdb_format::trie::FileClass;
use rtdb_format::zone_map::{FLAG_ALL_ROWS_UNIT_BOUND, PageDirectoryZoneMaps, salted_unit_tag};
use rtdb_reclaim::{ColdManifestRef, CompartmentRetirementDecision, plan_compartment_retirement};
use rtdb_unit_store::page_view::PATCH_RATIO_DENOMINATOR;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::calendar::CivilDate;
use rtdb_value::coord::Version;
use rtdb_value::error::Result;
use rtdb_value::id::{Iid, TableRef};
use rtdb_value::object::ObjectName;
use rtdb_value::timestamp::Timestamp;
use rtdb_value::unit_digest::UnitDigest;

use super::decision_step::cold_eligible;

/// Default warm window before aged historical `r<date>` runs graduate to cold Parquet (14 days).
pub const DEFAULT_WARM_WINDOW_MICROS: i64 = 14 * 86_400 * 1_000_000;

/// Minimum target cold Parquet file size (128 MiB).
pub const MIN_TARGET_COLD_FILE_BYTES: u64 = 128 * 1024 * 1024;

/// Default target cold Parquet file size (128 MiB).
pub const DEFAULT_TARGET_COLD_FILE_BYTES: u64 = MIN_TARGET_COLD_FILE_BYTES;

/// Maximum target cold Parquet file size (256 MiB).
pub const MAX_TARGET_COLD_FILE_BYTES: u64 = 256 * 1024 * 1024;

/// Default maximum share of patched pages (25% = 2,500 bps) before `PageView` falls back to a full-file rewrite.
pub const DEFAULT_MAX_PATCH_RATIO_BPS: u32 = rtdb_unit_store::page_view::DEFAULT_MAX_PATCH_RATIO_BPS;

/// Workload profile governing cold Parquet Row Group granularity for a table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColdTableProfile {
    /// Table declares secondary/accelerated indexes or serves selective point/range historical reads.
    Indexed,
    /// Append-heavy archive or time-series table optimized for analytical columnar scans.
    Archive,
}

/// Policy governing cold Parquet promotion, file sizing, Row Group granularity, and `PageView` patching thresholds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ColdTierPolicy {
    /// Duration historical `r<date>` runs remain in the warm Arrow IPC tier before cold Parquet promotion.
    pub warm_window: Duration,
    /// Target size in bytes for cold Parquet files (128–256 MiB).
    pub target_cold_file_bytes: u64,
    /// Maximum share of patched pages in basis points (`0..=10_000`; default `2_500` = 25%) allowed
    /// before Row-Group `PageView` redaction falls back to a full-file rewrite.
    pub max_patch_ratio_bps: u32,
    /// Row Group size for indexed warm/cold tables (default [`INDEXED_COLD_ROW_GROUP_ROWS`]).
    pub indexed_row_group_rows: usize,
    /// Row Group size for append-heavy cold archive / series runs (default [`ARCHIVE_COLD_ROW_GROUP_ROWS`]).
    pub archive_row_group_rows: usize,
    /// Whether cold compaction clusters pure single-compartment rows into dedicated crypto-shreddable runs.
    pub compartment_clustering: bool,
}

impl Default for ColdTierPolicy {
    fn default() -> Self {
        Self {
            warm_window: Duration::from_micros(DEFAULT_WARM_WINDOW_MICROS as u64),
            target_cold_file_bytes: DEFAULT_TARGET_COLD_FILE_BYTES,
            max_patch_ratio_bps: DEFAULT_MAX_PATCH_RATIO_BPS,
            indexed_row_group_rows: INDEXED_COLD_ROW_GROUP_ROWS,
            archive_row_group_rows: ARCHIVE_COLD_ROW_GROUP_ROWS,
            compartment_clustering: true,
        }
    }
}

/// Resolved physical output target for a compaction job.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ColdTarget {
    pub format: DataFormat,
    pub row_group_rows: usize,
    pub compartment_clustered: bool,
}

impl ColdTarget {
    /// Arrow IPC warm/hot target using `page_size` rows per page.
    pub const fn arrow(page_size: usize) -> Self {
        Self {
            format: DataFormat::ArrowIpc,
            row_group_rows: page_size,
            compartment_clustered: false,
        }
    }

    /// Cold Parquet write options matching this target's Row Group size (`16,384` indexed vs `65,536` archive).
    pub const fn parquet_write_options(&self) -> ParquetWriteOptions {
        if self.row_group_rows == ARCHIVE_COLD_ROW_GROUP_ROWS {
            ParquetWriteOptions::archive_cold()
        } else if self.row_group_rows == INDEXED_COLD_ROW_GROUP_ROWS {
            ParquetWriteOptions::indexed_cold()
        } else {
            ParquetWriteOptions {
                max_row_group_rows: self.row_group_rows,
                zstd_level: DEFAULT_ZSTD_LEVEL,
            }
        }
    }
}

/// Builds the canonical table data object key (`tables/<slug>/data/<trie>.arrow` or `.parquet`).
pub fn cold_data_key(slug: &TableSlug, trie: &TrieKey, format: DataFormat) -> Result<ObjectKey> {
    ObjectKey::new(slug.data_key_with_format(trie, format)).map_err(crate::invalid)
}

impl ColdTierPolicy {
    /// Validates that file-size bounds (128–256 MiB), patch ratio (`<= 100%`), warm window, and Row Group sizes are well-formed.
    pub fn validate(&self) -> Result<()> {
        let _ = self.warm_window_micros()?;
        if !(MIN_TARGET_COLD_FILE_BYTES..=MAX_TARGET_COLD_FILE_BYTES).contains(&self.target_cold_file_bytes) {
            return Err(crate::invalid(format!(
                "Cold target file size {} bytes must lie in {}..={} bytes (128-256 MiB)",
                self.target_cold_file_bytes, MIN_TARGET_COLD_FILE_BYTES, MAX_TARGET_COLD_FILE_BYTES
            )));
        }
        if u64::from(self.max_patch_ratio_bps) > PATCH_RATIO_DENOMINATOR {
            return Err(crate::invalid(format!(
                "Cold max_patch_ratio_bps {} exceeds 100% ({PATCH_RATIO_DENOMINATOR})",
                self.max_patch_ratio_bps
            )));
        }
        if self.indexed_row_group_rows == 0 || self.archive_row_group_rows == 0 {
            return Err(crate::invalid("Cold Parquet Row Group size must be positive"));
        }
        Ok(())
    }

    pub fn with_warm_window(mut self, warm_window: Duration) -> Result<Self> {
        self.warm_window = warm_window;
        self.validate()?;
        Ok(self)
    }

    pub fn with_target_cold_file_bytes(mut self, bytes: u64) -> Result<Self> {
        self.target_cold_file_bytes = bytes;
        self.validate()?;
        Ok(self)
    }

    pub fn with_max_patch_ratio_bps(mut self, max_patch_ratio_bps: u32) -> Result<Self> {
        self.max_patch_ratio_bps = max_patch_ratio_bps;
        self.validate()?;
        Ok(self)
    }

    pub fn with_compartment_clustering(mut self, enabled: bool) -> Self {
        self.compartment_clustering = enabled;
        self
    }

    /// The warm window expressed in microseconds, checked against signed 64-bit timestamp arithmetic.
    pub fn warm_window_micros(&self) -> Result<i64> {
        i64::try_from(self.warm_window.as_micros())
            .map_err(|_| crate::invalid("Cold warm window exceeds microsecond timestamp range"))
    }

    /// The configured patch ratio threshold as a fraction in `0.0..=1.0`.
    #[cfg(test)]
    pub fn max_patch_ratio(&self) -> f64 {
        f64::from(self.max_patch_ratio_bps) / (PATCH_RATIO_DENOMINATOR as f64)
    }

    /// Cold Parquet Row Group size for `profile` (`16,384` indexed vs `65,536` archive by default).
    pub const fn row_group_rows(&self, profile: ColdTableProfile) -> usize {
        match profile {
            ColdTableProfile::Indexed => self.indexed_row_group_rows,
            ColdTableProfile::Archive => self.archive_row_group_rows,
        }
    }

    /// Selects the output format, page/Row-Group row count, and compartment-clustering mode for one compaction target.
    ///
    /// - L0 and current (`rc`) outputs always remain Arrow IPC at `warm_page_size`.
    /// - Historical (`r<date>`) runs with `max_recency < now - warm_window` graduate to Parquet with
    ///   profile-selected Row Groups (`16,384` indexed vs `65,536` archive).
    /// - Historical runs within `warm_window` (or without a recency bound) stay in warm Arrow IPC.
    pub fn select_target(
        &self,
        class: FileClass,
        level: u32,
        max_recency: Option<Timestamp>,
        now: Timestamp,
        warm_page_size: usize,
        profile: ColdTableProfile,
    ) -> Result<ColdTarget> {
        let warm_micros = self.warm_window_micros()?;
        let eligible = class == FileClass::Historical
            && level > 0
            && max_recency.is_some_and(|recency| cold_eligible(recency.0, now.0, warm_micros));
        if eligible {
            let row_group_rows = if rtdb_effects::buggify!("maintenance.cold.small_row_group", 200_000) {
                64
            } else {
                self.row_group_rows(profile)
            };
            Ok(ColdTarget {
                format: DataFormat::Parquet,
                row_group_rows,
                compartment_clustered: self.compartment_clustering,
            })
        } else {
            let row_group_rows = if rtdb_effects::buggify!("maintenance.cold.small_warm_page", 150_000) {
                warm_page_size.min(16).max(1)
            } else {
                warm_page_size
            };
            Ok(ColdTarget {
                format: DataFormat::ArrowIpc,
                row_group_rows,
                compartment_clustered: false,
            })
        }
    }

    /// Selects the compaction target directly from a [`TrieKey`], falling back to the historical
    /// partition's conservative recency ceiling when an exact `max_recency` is not supplied.
    pub fn select_target_for_trie(
        &self,
        key: &TrieKey,
        max_recency: Option<Timestamp>,
        now: Timestamp,
        warm_page_size: usize,
        profile: ColdTableProfile,
    ) -> Result<ColdTarget> {
        let level = u32::try_from(key.level()).unwrap_or(u32::MAX);
        let class = if level == 0 {
            FileClass::L0
        } else if key.recency().is_some() {
            FileClass::Historical
        } else {
            FileClass::Current
        };
        let bound = max_recency.or_else(|| key.recency().and_then(partition_ceiling));
        self.select_target(class, level, bound, now, warm_page_size, profile)
    }
}

/// Conservative timestamp ceiling for a historical `r<date>` partition.
pub fn partition_ceiling(date: CivilDate) -> Option<Timestamp> {
    if date.year() < 0 {
        return None;
    }
    date.epoch_day().checked_mul(86_400_000_000).map(Timestamp)
}

/// Selects the cold Parquet Row Group profile for `table` from the head's live table definition:
/// - Tables declaring accelerated or staged side indexes use [`ColdTableProfile::Indexed`] (`16,384` rows).
/// - Unindexed tables with [`rtdb_fold_persisted::meta::HistoryAccess::Archive`] use
///   [`ColdTableProfile::Archive`] (`65,536` rows).
/// - Other tables default to [`ColdTableProfile::Indexed`] (`16,384` rows) for selective `_iid` lookups.
pub fn table_cold_profile(
    meta: &rtdb_fold_persisted::history::DbHead,
    table: &TableRef,
) -> ColdTableProfile {
    if meta.declares_accelerators(table)
        || meta.table(table).is_some_and(|def| !def.staged_side_indexes.is_empty())
    {
        ColdTableProfile::Indexed
    } else if meta
        .table(table)
        .is_some_and(|def| def.history == rtdb_fold_persisted::meta::HistoryAccess::Archive)
    {
        ColdTableProfile::Archive
    } else {
        ColdTableProfile::Indexed
    }
}

/// Stable 32-byte erasure compartment identity (a single erasure unit digest, e.g., tenant/place unit).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CompartmentId(pub UnitDigest);

impl CompartmentId {
    pub const fn new(unit: UnitDigest) -> Self {
        Self(unit)
    }

    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0.0
    }
}

/// One compacted row together with its canonical sort coordinates and attached erasure units.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClusteredRow<T> {
    pub iid: Iid,
    pub system_from: Timestamp,
    pub ordinal: u64,
    pub valid_from: Timestamp,
    /// Exact erasure units attached to this row (`rtdb_catalog::erasure_units_of`).
    pub units: Vec<UnitDigest>,
    pub payload: T,
}

impl<T> ClusteredRow<T> {
    /// Canonical compaction key: ascending `_iid`, descending `_system_from`, descending ordinal, ascending `_valid_from`.
    pub fn canonical_key(&self) -> (Iid, Reverse<i64>, Reverse<u64>, i64) {
        (self.iid, Reverse(self.system_from.0), Reverse(self.ordinal), self.valid_from.0)
    }
}

/// Controls when a single-compartment group is emitted as its own dedicated cold file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CompartmentClusterConfig {
    /// Minimum number of rows a pure single compartment must hold to justify its own cold file.
    /// Smaller compartments coalesce into the shared multi-subject output to avoid tiny S3 objects.
    pub min_compartment_rows: usize,
}

impl Default for CompartmentClusterConfig {
    fn default() -> Self {
        Self { min_compartment_rows: 1 }
    }
}

/// One pure single-compartment cold output whose rows all belong exclusively to `compartment`,
/// ordered strictly in canonical `(iid ASC, system_from DESC, ordinal DESC, valid_from ASC)` order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompartmentRun<T> {
    pub compartment: CompartmentId,
    pub rows: Vec<ClusteredRow<T>>,
}

/// Output of the compartment-aligned cold clustering planner.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColdClusterPlan<T> {
    /// Pure single-compartment runs eligible to be sealed under dedicated compartment `keyhome` keys
    /// for O(1) cryptographic erasure without S3 file rewrites.
    pub compartment_runs: Vec<CompartmentRun<T>>,
    /// Shared multi-subject, unattached, cross-compartment, or below-threshold rows kept together
    /// in canonical compaction order for Row-Group `PageView` redaction.
    pub shared_rows: Vec<ClusteredRow<T>>,
}

/// Partitions compacted cold rows into pure single-compartment runs and a shared multi-subject run.
///
/// Guarantees:
/// - **Entity atomicity:** all retained versions of a single `_iid` stay together; an `_iid` whose
///   rows span multiple compartments or include any unattached/multi-unit row routes to `shared_rows`.
/// - **Canonical order:** every [`CompartmentRun`] and `shared_rows` is strictly sorted by
///   `(iid ASC, system_from DESC, ordinal DESC, valid_from ASC)`.
/// - **Lossless disjoint partition:** every input row appears in exactly one output collection.
pub fn cluster_cold_rows<T>(
    rows: Vec<ClusteredRow<T>>,
    config: CompartmentClusterConfig,
) -> ColdClusterPlan<T> {
    let min_rows = config.min_compartment_rows.max(1);
    let mut by_iid = BTreeMap::<Iid, Vec<ClusteredRow<T>>>::new();
    for row in rows {
        by_iid.entry(row.iid).or_default().push(row);
    }

    let mut per_compartment = BTreeMap::<CompartmentId, Vec<ClusteredRow<T>>>::new();
    let mut shared_rows = Vec::new();

    for (_iid, mut entity_rows) in by_iid {
        entity_rows.sort_by_key(ClusteredRow::canonical_key);
        match exclusive_entity_compartment(&entity_rows) {
            Some(compartment) => {
                per_compartment.entry(compartment).or_default().extend(entity_rows);
            }
            None => {
                shared_rows.extend(entity_rows);
            }
        }
    }

    let mut compartment_runs = Vec::new();
    let mut coalesced_any = false;
    for (compartment, comp_rows) in per_compartment {
        if comp_rows.len() >= min_rows {
            compartment_runs.push(CompartmentRun { compartment, rows: comp_rows });
        } else {
            shared_rows.extend(comp_rows);
            coalesced_any = true;
        }
    }

    if coalesced_any {
        shared_rows.sort_by_key(ClusteredRow::canonical_key);
    }

    ColdClusterPlan { compartment_runs, shared_rows }
}

/// Returns `Some(compartment)` iff every row of `entity_rows` attaches to the exact same single erasure unit.
fn exclusive_entity_compartment<T>(entity_rows: &[ClusteredRow<T>]) -> Option<CompartmentId> {
    let mut sole: Option<UnitDigest> = None;
    for row in entity_rows {
        let mut distinct = row.units.iter().copied();
        let first = distinct.next()?;
        if distinct.any(|other| other != first) {
            return None;
        }
        match sole {
            None => sole = Some(first),
            Some(existing) if existing == first => {}
            Some(_) => return None,
        }
    }
    sole.map(CompartmentId::new)
}

/// Cold run metadata evaluated when planning physical erasure across cold Parquet runs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColdRunDescriptor {
    /// Storage object name of the cold run's primary data file.
    pub object: ObjectName,
    /// Dedicated compartment when the run was sealed under a single-compartment `keyhome` key,
    /// or `None` for shared multi-subject cold runs.
    pub compartment: Option<CompartmentId>,
    /// Whether the run's `UnitSet` / `PageZoneMap` indicates it holds at least one closed erasure unit.
    pub holds_closed_unit: bool,
    /// Data file byte length, used for write-amplification accounting.
    pub byte_len: u64,
}

impl ColdRunDescriptor {
    pub const fn single_compartment(object: ObjectName, compartment: CompartmentId, byte_len: u64) -> Self {
        Self {
            object,
            compartment: Some(compartment),
            holds_closed_unit: false,
            byte_len,
        }
    }

    pub const fn shared(object: ObjectName, holds_closed_unit: bool, byte_len: u64) -> Self {
        Self {
            object,
            compartment: None,
            holds_closed_unit,
            byte_len,
        }
    }
}

/// Pure single-compartment cold run eligible for O(1) cryptographic erasure via `keyhome` key retirement
/// with zero S3 data-file rewrite.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CryptoShredTarget {
    pub object: ObjectName,
    pub compartment: CompartmentId,
    pub byte_len: u64,
}

/// Shared multi-subject cold run that cannot be crypto-shredded as a whole and must undergo
/// Row-Group `PageView` redaction (or full-file rewrite when `PagePatchDecision` requires it).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowGroupRedactionTarget {
    pub object: ObjectName,
    pub byte_len: u64,
}

/// Physical erasure plan partitioning affected cold runs into O(1) `keyhome` crypto-shredding
/// targets and shared Row-Group redaction targets.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CompartmentShredPlan {
    /// Pure single-compartment runs whose compartment is closed: retire via `keyhome` in O(1), zero S3 rewrite.
    pub crypto_shred: Vec<CryptoShredTarget>,
    /// Shared multi-subject runs holding closed units: redact affected Row Groups via `PageView` / rewrite.
    pub row_group_redact: Vec<RowGroupRedactionTarget>,
    /// Cold runs unaffected by `closed_units` (zero I/O).
    pub untouched: usize,
}

impl CompartmentShredPlan {
    pub fn is_empty(&self) -> bool {
        self.crypto_shred.is_empty() && self.row_group_redact.is_empty()
    }

    /// Total cold data bytes erased via O(1) `keyhome` key retirement without rewriting S3 files.
    #[cfg(test)]
    pub fn bytes_avoided_by_crypto_shred(&self) -> u64 {
        self.crypto_shred.iter().fold(0u64, |acc, target| acc.saturating_add(target.byte_len))
    }

    /// Total cold data bytes belonging to shared runs that require Row-Group redaction or rewrite.
    #[cfg(test)]
    pub fn bytes_requiring_redaction(&self) -> u64 {
        self.row_group_redact.iter().fold(0u64, |acc, target| acc.saturating_add(target.byte_len))
    }
}

/// Classifies cold runs against `closed_units`:
/// - A single-compartment run whose compartment is closed routes to `crypto_shred` (O(1) key retirement).
/// - A shared multi-subject run holding a closed unit routes to `row_group_redact`.
/// - A single-compartment run whose compartment is not closed yet defensively reports `holds_closed_unit`
///   routes fail-safe to `row_group_redact`.
/// - All other runs are counted as `untouched`.
pub fn plan_compartment_shred(
    runs: &[ColdRunDescriptor],
    closed_units: &BTreeSet<UnitDigest>,
) -> CompartmentShredPlan {
    let mut plan = CompartmentShredPlan::default();
    if closed_units.is_empty() {
        plan.untouched = runs.len();
        return plan;
    }
    for run in runs {
        match run.compartment {
            Some(compartment) if closed_units.contains(&compartment.0) => {
                plan.crypto_shred.push(CryptoShredTarget {
                    object: run.object,
                    compartment,
                    byte_len: run.byte_len,
                });
            }
            _ if run.holds_closed_unit => {
                plan.row_group_redact.push(RowGroupRedactionTarget {
                    object: run.object,
                    byte_len: run.byte_len,
                });
            }
            _ => {
                plan.untouched += 1;
            }
        }
    }
    plan
}

/// Checks whether `zone_maps` proves that every non-empty page of a cold file belongs exclusively
/// to `unit` (all rows unit-bound with matching `single_unit_salted_tag`).
pub fn zone_maps_pure_compartment(zone_maps: &PageDirectoryZoneMaps, unit: &UnitDigest) -> bool {
    let expected_tag = salted_unit_tag(&zone_maps.zone_map_salt, &unit.0);
    let mut saw_non_empty = false;
    for page in &zone_maps.pages {
        if page.is_empty() {
            continue;
        }
        saw_non_empty = true;
        if (page.flags & FLAG_ALL_ROWS_UNIT_BOUND) == 0 || page.single_unit_salted_tag != Some(expected_tag) {
            return false;
        }
    }
    saw_non_empty
}

/// Projects one [`ColdManifestSummary`] into the pure Band-2 [`ColdManifestRef`] judged by
/// `rtdb-reclaim`'s cold erasure settlement and O(1) compartment retirement decisions.
pub fn cold_manifest_ref(summary: &ColdManifestSummary) -> ColdManifestRef {
    ColdManifestRef {
        manifest_key: summary.manifest_key.clone(),
        min_system_from: summary.min_system_from,
        max_system_from: summary.max_system_from,
        min_recency: summary.min_recency,
        max_recency: summary.max_recency,
        run_count: summary.run_count,
        byte_len: summary.byte_len,
        erase_settled_through: summary.erase_settled_through,
        compartment: summary.compartment,
        max_through: summary.max_through,
    }
}

/// Selects aged historical (`r<date>`, level > 0) hot runs from `tries` eligible to offload out of
/// the active `CatalogTrie` into an immutable [`rtdb_catalog::ColdManifest`] (capped at
/// [`MAX_COLD_MANIFEST_RUNS`] runs per manifest). A run takes its index sections with it on its descriptor
/// (S1 in `spec/index.allium`), and the caller withholds a run that still owes one.
pub fn select_offloadable_cold_runs(
    tries: &[&CatalogTrie],
    policy: &ColdTierPolicy,
    now: Timestamp,
    compartment_units: &BTreeMap<TrieKey, UnitDigest>,
    erase_settled_through: Version,
) -> Result<Vec<ColdRunEntry>> {
    let warm_micros = policy.warm_window_micros()?;
    let mut entries = Vec::new();
    for trie in tries {
        if entries.len() >= MAX_COLD_MANIFEST_RUNS {
            break;
        }
        if trie.key.level() <= 0 {
            continue;
        }
        let Some(date) = trie.key.recency() else {
            continue;
        };
        let Some(ceiling) = partition_ceiling(date) else {
            continue;
        };
        if !cold_eligible(ceiling.0, now.0, warm_micros) {
            continue;
        }
        let (min_system_from, max_system_from) = match trie.metadata.as_ref().and_then(|meta| meta.temporal_metadata.as_ref()) {
            Some(tm) => match (tm.min_system_from, tm.max_system_from) {
                (Some(min_sys), Some(max_sys)) if min_sys <= max_sys => {
                    (Timestamp(min_sys), Timestamp(max_sys))
                }
                _ => (Timestamp(0), ceiling),
            },
            None => (Timestamp(0), ceiling),
        };
        let min_recency = min_system_from.min(ceiling);
        let max_recency = ceiling;
        let compartment = compartment_units.get(&trie.key).copied();
        entries.push(ColdRunEntry::from_catalog_trie(
            trie,
            min_system_from,
            max_system_from,
            min_recency,
            max_recency,
            compartment,
            erase_settled_through,
        )?);
    }
    Ok(entries)
}

/// Atomically builds a [`rtdb_catalog::ColdManifest`] from `runs`, publishes it as an immutable
/// sealed CoW object in `store` via [`put_cold_manifest`], and returns the updated [`TrieCatalog`]
/// outcome with those runs offloaded out of the hot `CatalogTrie`.
pub async fn publish_cold_manifest_offload(
    store: &UnitStore,
    catalog: &TrieCatalog,
    table: &TableRef,
    runs: Vec<ColdRunEntry>,
    manifest_key: ObjectKey,
) -> Result<ColdOffloadOutcome> {
    let outcome = catalog.offload_to_cold_manifest(table, runs, manifest_key.clone())?;
    let _summary = put_cold_manifest(store, manifest_key, &outcome.manifest).await?;
    Ok(outcome)
}

/// Executes O(1) crypto-shredding retirement of pure single-compartment cold manifests for
/// `(table, compartment)` through `rtdb_reclaim::plan_compartment_retirement` and
/// `TrieCatalog::retire_compartment_runs`.
///
/// Enforces `PunctureReachesEveryRegion`: manifests leave `ColdArchiveRoot` only once
/// `key_retired_in_all_regions` is `true`, with zero S3 data-file rewrites.
pub fn retire_compartment_cold_manifests(
    catalog: &TrieCatalog,
    table: &TableRef,
    compartment: CompartmentId,
    erase_cut: Version,
    key_retired_in_all_regions: bool,
) -> (TrieCatalog, CompartmentRetirementDecision, CompartmentRetirement) {
    let refs: Vec<ColdManifestRef> = catalog
        .cold_archive(table)
        .map(|archive| archive.manifests.iter().map(cold_manifest_ref).collect())
        .unwrap_or_default();
    let decision = plan_compartment_retirement(&refs, compartment.0, erase_cut, key_retired_in_all_regions);
    match &decision {
        CompartmentRetirementDecision::RetireManifests(_) => {
            let (next_catalog, retirement) = catalog.retire_compartment_runs(table, compartment.0, erase_cut);
            (next_catalog, decision, retirement)
        }
        CompartmentRetirementDecision::AwaitKeyRetirement
        | CompartmentRetirementDecision::NothingToRetire => {
            (catalog.clone(), decision, CompartmentRetirement::default())
        }
    }
}

/// Retires every pure single-compartment target in `plan.crypto_shred` whose `keyhome` key is
/// confirmed retired in all regions (`retired_in_all_regions`), leaving unretired compartments
/// live and leaving shared multi-subject runs for Row-Group redaction.
pub fn retire_shred_plan_compartments(
    catalog: &TrieCatalog,
    table: &TableRef,
    plan: &CompartmentShredPlan,
    erase_cut: Version,
    retired_in_all_regions: &BTreeSet<UnitDigest>,
) -> (TrieCatalog, Vec<(CompartmentId, CompartmentRetirementDecision, CompartmentRetirement)>) {
    let compartments: BTreeSet<CompartmentId> = plan.crypto_shred.iter().map(|target| target.compartment).collect();
    let mut current = catalog.clone();
    let mut results = Vec::with_capacity(compartments.len());
    for compartment in compartments {
        let key_retired = retired_in_all_regions.contains(&compartment.0);
        let (next, decision, retirement) =
            retire_compartment_cold_manifests(&current, table, compartment, erase_cut, key_retired);
        current = next;
        results.push((compartment, decision, retirement));
    }
    (current, results)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compact::decision_step::{Disposition, disposition_is_cold_candidate};
    use rtdb_format::zone_map::{PageZoneMap, unit_bit};
    use rtdb_value::object::ObjectSpace;

    const DAY_MICROS: i64 = 86_400 * 1_000_000;

    fn iid(byte: u8) -> Iid {
        let mut raw = [0u8; 16];
        raw[15] = byte;
        Iid(raw)
    }

    fn unit(tag: &[u8]) -> UnitDigest {
        UnitDigest::of(tag)
    }

    fn obj(seq: u64) -> ObjectName {
        ObjectName { space: ObjectSpace::from_bytes([7; 32]), seq }
    }

    fn row(entity: u8, system_from: i64, ordinal: u64, valid_from: i64, units: Vec<UnitDigest>, label: &'static str) -> ClusteredRow<&'static str> {
        ClusteredRow {
            iid: iid(entity),
            system_from: Timestamp(system_from),
            ordinal,
            valid_from: Timestamp(valid_from),
            units,
            payload: label,
        }
    }

    #[test]
    fn cold_tier_policy_selects_16k_for_indexed_and_64k_for_archive_on_aged_historical_runs() {
        let policy = ColdTierPolicy::default();
        policy.validate().unwrap();
        assert_eq!(policy.indexed_row_group_rows, 16_384);
        assert_eq!(policy.archive_row_group_rows, 65_536);
        assert_eq!(policy.max_patch_ratio_bps, 2_500);
        assert!((policy.max_patch_ratio() - 0.25).abs() < f64::EPSILON);

        let now = Timestamp(100 * DAY_MICROS);
        let warm_recent = Timestamp(95 * DAY_MICROS); // 5 days old < 14-day warm window
        let exact_boundary = Timestamp(86 * DAY_MICROS); // exactly 14 days old -> stays warm
        let aged_cold = Timestamp(85 * DAY_MICROS); // 15 days old > 14-day warm window

        // L0 and current (rc) always remain Arrow IPC.
        assert_eq!(
            policy.select_target(FileClass::L0, 0, Some(aged_cold), now, 1024, ColdTableProfile::Archive).unwrap(),
            ColdTarget { format: DataFormat::ArrowIpc, row_group_rows: 1024, compartment_clustered: false }
        );
        assert_eq!(
            policy.select_target(FileClass::Current, 1, Some(aged_cold), now, 1024, ColdTableProfile::Indexed).unwrap(),
            ColdTarget { format: DataFormat::ArrowIpc, row_group_rows: 1024, compartment_clustered: false }
        );

        // Warm recent and exact boundary historical runs stay Arrow IPC.
        assert_eq!(
            policy.select_target(FileClass::Historical, 1, Some(warm_recent), now, 1024, ColdTableProfile::Indexed).unwrap(),
            ColdTarget { format: DataFormat::ArrowIpc, row_group_rows: 1024, compartment_clustered: false }
        );
        assert_eq!(
            policy.select_target(FileClass::Historical, 1, Some(exact_boundary), now, 1024, ColdTableProfile::Archive).unwrap(),
            ColdTarget { format: DataFormat::ArrowIpc, row_group_rows: 1024, compartment_clustered: false }
        );

        // Aged historical runs graduate to Parquet with profile-appropriate Row Group sizes.
        assert_eq!(
            policy.select_target(FileClass::Historical, 2, Some(aged_cold), now, 1024, ColdTableProfile::Indexed).unwrap(),
            ColdTarget {
                format: DataFormat::Parquet,
                row_group_rows: INDEXED_COLD_ROW_GROUP_ROWS,
                compartment_clustered: true,
            }
        );
        assert_eq!(
            policy.select_target(FileClass::Historical, 2, Some(aged_cold), now, 1024, ColdTableProfile::Archive).unwrap(),
            ColdTarget {
                format: DataFormat::Parquet,
                row_group_rows: ARCHIVE_COLD_ROW_GROUP_ROWS,
                compartment_clustered: true,
            }
        );

        // TrieKey-based selection infers Historical class and conservative partition ceiling.
        let old_date = CivilDate::from_epoch_day(10).unwrap();
        let trie_key = TrieKey::new(2, Some(old_date), vec![1], Version(42)).unwrap();
        assert_eq!(
            policy.select_target_for_trie(&trie_key, None, now, 1024, ColdTableProfile::Archive).unwrap(),
            ColdTarget {
                format: DataFormat::Parquet,
                row_group_rows: ARCHIVE_COLD_ROW_GROUP_ROWS,
                compartment_clustered: true,
            }
        );
    }

    #[test]
    fn cold_tier_policy_validates_target_file_bytes_and_patch_ratio() {
        let policy = ColdTierPolicy::default();
        assert!(policy.with_target_cold_file_bytes(128 * 1024 * 1024).is_ok());
        assert!(policy.with_target_cold_file_bytes(256 * 1024 * 1024).is_ok());
        assert!(policy.with_target_cold_file_bytes(64 * 1024 * 1024).is_err());
        assert!(policy.with_target_cold_file_bytes(512 * 1024 * 1024).is_err());
        assert!(policy.with_max_patch_ratio_bps(2_500).is_ok());
        assert!(policy.with_max_patch_ratio_bps(10_000).is_ok());
        assert!(policy.with_max_patch_ratio_bps(10_001).is_err());

        // Disposition helper never promotes non-RouteAt dispositions and handles extreme timestamps without overflow.
        assert!(!disposition_is_cold_candidate(Disposition::Current, 100 * DAY_MICROS, 14 * DAY_MICROS));
        assert!(!disposition_is_cold_candidate(Disposition::Masked, 100 * DAY_MICROS, 14 * DAY_MICROS));
        assert!(disposition_is_cold_candidate(Disposition::RouteAt(10 * DAY_MICROS), 100 * DAY_MICROS, 14 * DAY_MICROS));
        assert!(!disposition_is_cold_candidate(Disposition::RouteAt(i64::MIN), i64::MIN, DAY_MICROS));
        assert!(disposition_is_cold_candidate(Disposition::RouteAt(i64::MIN), i64::MAX, DAY_MICROS));
    }

    #[test]
    fn compartment_clustering_separates_pure_compartments_from_shared_and_preserves_canonical_order() {
        let tenant_a = unit(b"tenant-a");
        let tenant_b = unit(b"tenant-b");

        // Deliberately supply rows out of order across entities and versions.
        let input = vec![
            // Entity 3: pure tenant_a, two versions (t=10 and t=30)
            row(3, 10, 1, 0, vec![tenant_a], "e3-old"),
            row(3, 30, 2, 0, vec![tenant_a], "e3-new"),
            // Entity 1: pure tenant_a (should sort before Entity 3 in tenant_a's compartment run)
            row(1, 20, 1, 0, vec![tenant_a], "e1"),
            // Entity 2: pure tenant_b (duplicate identical unit entry deduplicates to single compartment)
            row(2, 50, 1, 0, vec![tenant_b, tenant_b], "e2"),
            // Entity 4: spans tenant_a and tenant_b across two versions -> must stay atomic in shared_rows
            row(4, 15, 1, 0, vec![tenant_a], "e4-a"),
            row(4, 25, 2, 0, vec![tenant_b], "e4-b"),
            // Entity 5: multi-subject row (two distinct units on one row) -> shared_rows
            row(5, 40, 1, 0, vec![tenant_a, tenant_b], "e5-multi"),
            // Entity 6: unattached/public row -> shared_rows
            row(6, 5, 1, 0, vec![], "e6-public"),
        ];

        let plan = cluster_cold_rows(input, CompartmentClusterConfig::default());
        assert_eq!(plan.compartment_runs.len(), 2);

        let run_a = plan.compartment_runs.iter().find(|r| r.compartment == CompartmentId::new(tenant_a)).unwrap();
        let payloads_a: Vec<&str> = run_a.rows.iter().map(|r| r.payload).collect();
        // Ascending _iid (1 then 3), descending _system_from (30 then 10).
        assert_eq!(payloads_a, vec!["e1", "e3-new", "e3-old"]);
        assert!(run_a.rows.windows(2).all(|w| w[0].canonical_key() < w[1].canonical_key()));

        let run_b = plan.compartment_runs.iter().find(|r| r.compartment == CompartmentId::new(tenant_b)).unwrap();
        let payloads_b: Vec<&str> = run_b.rows.iter().map(|r| r.payload).collect();
        assert_eq!(payloads_b, vec!["e2"]);

        let shared_payloads: Vec<&str> = plan.shared_rows.iter().map(|r| r.payload).collect();
        // Ascending _iid (4, 5, 6), with entity 4 ordered descending _system_from (25 then 15).
        assert_eq!(shared_payloads, vec!["e4-b", "e4-a", "e5-multi", "e6-public"]);
        assert!(plan.shared_rows.windows(2).all(|w| w[0].canonical_key() < w[1].canonical_key()));
    }

    #[test]
    fn compartment_clustering_coalesces_tiny_compartments_into_shared_in_iid_order() {
        let tenant_a = unit(b"tenant-a");
        let tenant_b = unit(b"tenant-b");

        let input = vec![
            row(10, 100, 1, 0, vec![tenant_a], "a1"),
            row(11, 100, 1, 0, vec![tenant_a], "a2"),
            row(5, 100, 1, 0, vec![tenant_b], "b1-tiny"),
            row(20, 100, 1, 0, vec![], "public"),
        ];
        let plan = cluster_cold_rows(input, CompartmentClusterConfig { min_compartment_rows: 2 });
        assert_eq!(plan.compartment_runs.len(), 1);
        assert_eq!(plan.compartment_runs[0].compartment, CompartmentId::new(tenant_a));

        let shared_payloads: Vec<&str> = plan.shared_rows.iter().map(|r| r.payload).collect();
        // Coalesced tiny compartment row (iid 5) sorts before public row (iid 20).
        assert_eq!(shared_payloads, vec!["b1-tiny", "public"]);
    }

    #[test]
    fn compartment_shred_plan_separates_o1_crypto_shred_from_row_group_redaction() {
        let tenant_a = CompartmentId::new(unit(b"tenant-a"));
        let tenant_b = CompartmentId::new(unit(b"tenant-b"));

        let runs = vec![
            ColdRunDescriptor::single_compartment(obj(1), tenant_a, 128 * 1024 * 1024),
            ColdRunDescriptor::single_compartment(obj(2), tenant_b, 200 * 1024 * 1024),
            ColdRunDescriptor::shared(obj(3), true, 160 * 1024 * 1024),
            ColdRunDescriptor::shared(obj(4), false, 180 * 1024 * 1024),
            // Defensive fail-safe: non-closed compartment whose metadata unexpectedly reports a closed unit.
            ColdRunDescriptor {
                object: obj(5),
                compartment: Some(tenant_b),
                holds_closed_unit: true,
                byte_len: 64 * 1024 * 1024,
            },
        ];

        let closed = BTreeSet::from([tenant_a.0]);
        let plan = plan_compartment_shred(&runs, &closed);

        assert_eq!(
            plan.crypto_shred,
            vec![CryptoShredTarget { object: obj(1), compartment: tenant_a, byte_len: 128 * 1024 * 1024 }]
        );
        assert_eq!(
            plan.row_group_redact,
            vec![
                RowGroupRedactionTarget { object: obj(3), byte_len: 160 * 1024 * 1024 },
                RowGroupRedactionTarget { object: obj(5), byte_len: 64 * 1024 * 1024 },
            ]
        );
        assert_eq!(plan.untouched, 2);
        assert_eq!(plan.bytes_avoided_by_crypto_shred(), 128 * 1024 * 1024);
        assert_eq!(plan.bytes_requiring_redaction(), 224 * 1024 * 1024);
    }

    #[test]
    fn zone_maps_pure_compartment_verifies_every_non_empty_page() {
        let salt = [0x42; 32];
        let tenant_a = unit(b"tenant-a");
        let tenant_b = unit(b"tenant-b");
        let pure_page = |u: &UnitDigest| PageZoneMap {
            label_bloom_or_bitset: 0,
            erasure_unit_bloom: unit_bit(&salt, &u.0),
            all_erased_before_epoch: None,
            min_valid_from: 0,
            max_valid_to: 100,
            flags: FLAG_ALL_ROWS_UNIT_BOUND,
            single_unit_salted_tag: Some(salted_unit_tag(&salt, &u.0)),
        };

        let pure_file = PageDirectoryZoneMaps {
            zone_map_salt: salt,
            pages: vec![pure_page(&tenant_a), PageZoneMap::empty(), pure_page(&tenant_a)],
        };
        assert!(zone_maps_pure_compartment(&pure_file, &tenant_a));
        assert!(!zone_maps_pure_compartment(&pure_file, &tenant_b));

        let mixed_file = PageDirectoryZoneMaps {
            zone_map_salt: salt,
            pages: vec![pure_page(&tenant_a), pure_page(&tenant_b)],
        };
        assert!(!zone_maps_pure_compartment(&mixed_file, &tenant_a));

        let empty_file = PageDirectoryZoneMaps {
            zone_map_salt: salt,
            pages: vec![PageZoneMap::empty()],
        };
        assert!(!zone_maps_pure_compartment(&empty_file, &tenant_a));
    }

    #[test]
    fn cold_target_write_options_and_table_slug_data_key_use_canonical_format() {
        let indexed = ColdTarget {
            format: DataFormat::Parquet,
            row_group_rows: INDEXED_COLD_ROW_GROUP_ROWS,
            compartment_clustered: true,
        };
        assert_eq!(indexed.parquet_write_options(), ParquetWriteOptions::indexed_cold());

        let archive = ColdTarget {
            format: DataFormat::Parquet,
            row_group_rows: ARCHIVE_COLD_ROW_GROUP_ROWS,
            compartment_clustered: true,
        };
        assert_eq!(archive.parquet_write_options(), ParquetWriteOptions::archive_cold());

        let slug = TableSlug::recorded("public$orders").unwrap();
        let trie = TrieKey::new(2, Some(CivilDate::from_epoch_day(10).unwrap()), vec![], Version(7)).unwrap();
        let parquet_key = cold_data_key(&slug, &trie, DataFormat::Parquet).unwrap();
        let arrow_key = cold_data_key(&slug, &trie, DataFormat::ArrowIpc).unwrap();
        assert!(parquet_key.as_str().ends_with(".parquet"));
        assert!(arrow_key.as_str().ends_with(".arrow"));
    }

    #[tokio::test]
    async fn cold_manifest_offload_and_compartment_o1_crypto_shredding_round_trip() {
        use rtdb_budget::memory::MemoryBudget;
        use rtdb_catalog::{proto::publication, read_cold_manifest};
        use rtdb_value::object::PhysicalObjectName;

        let store = rtdb_unit_store::memory::writer();
        let memory = MemoryBudget::new(8 * 1024 * 1024);
        let table = TableRef::new("public", "events");
        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000001/00".parse().unwrap();
        let phys_obj = |seq: u64, len: u64| Some(publication::PhysicalObject {
            sealed: None,
            name: Some(PhysicalObjectName { sequence: seq, ..producer }.history_name().into()),
            sha256: Some(vec![seq as u8; 32]),
            length: Some(len),
            version: None,
        });

        let old_date = CivilDate::from_epoch_day(10).unwrap();
        let warm_date = CivilDate::from_epoch_day(95).unwrap();
        let old_key_a = TrieKey::new(2, Some(old_date), vec![0], Version(10)).unwrap();
        let old_key_b = TrieKey::new(2, Some(old_date), vec![1], Version(12)).unwrap();
        let warm_key = TrieKey::new(1, Some(warm_date), vec![], Version(20)).unwrap();

        let make_trie = |key: &TrieKey, data_seq: u64, meta_seq: u64| {
            let desc = publication::File {
                data: phys_obj(data_seq, 128 * 1024 * 1024),
                metadata: phys_obj(meta_seq, 4096),
                trie_key: Some(key.to_string()),
                ..Default::default()
            };
            CatalogTrie::published(&desc).unwrap()
        };

        let catalog = TrieCatalog::default()
            .with_live_tries(
                table.clone(),
                vec![
                    make_trie(&old_key_a, 1, 2),
                    make_trie(&old_key_b, 3, 4),
                    make_trie(&warm_key, 5, 6),
                ],
            )
            .unwrap();

        let tenant_a = CompartmentId::new(unit(b"tenant-a"));
        let tenant_b = CompartmentId::new(unit(b"tenant-b"));
        let compartments = BTreeMap::from([
            (old_key_a.clone(), tenant_a.0),
            (old_key_b.clone(), tenant_b.0),
        ]);
        let policy = ColdTierPolicy::default();
        let now = Timestamp(100 * DAY_MICROS);

        let tries: Vec<&CatalogTrie> = catalog.iter_tries(&table).collect();
        let offloadable = select_offloadable_cold_runs(&tries, &policy, now, &compartments, Version(0)).unwrap();
        // Warm run is skipped; only the two aged historical runs are selected.
        assert_eq!(offloadable.len(), 2);

        // Publish each pure single-compartment run into its own compartment-aligned ColdManifest.
        let run_a = offloadable.iter().find(|e| e.trie_key == old_key_a).cloned().unwrap();
        let run_b = offloadable.iter().find(|e| e.trie_key == old_key_b).cloned().unwrap();
        let manifest_a_key = ObjectKey::new("~objects/00000000000040008000000000000001/10").unwrap();
        let manifest_b_key = ObjectKey::new("~objects/00000000000040008000000000000001/11").unwrap();

        let out_a = publish_cold_manifest_offload(&store, &catalog, &table, vec![run_a], manifest_a_key.clone())
            .await
            .unwrap();
        let out_b = publish_cold_manifest_offload(&store, &out_a.catalog, &table, vec![run_b], manifest_b_key.clone())
            .await
            .unwrap();

        // Both manifests read back cleanly from UnitStore and only the warm run remains hot.
        let decoded_a = read_cold_manifest(&store, &manifest_a_key, &memory).await.unwrap();
        assert_eq!(decoded_a.entries.len(), 1);
        assert_eq!(decoded_a.entries[0].compartment_unit, Some(tenant_a.0));
        assert_eq!(out_b.catalog.current_tries(&table).len(), 1);
        assert_eq!(out_b.catalog.cold_archive(&table).unwrap().len(), 2);

        // Plan O(1) compartment crypto-shredding for tenant_a.
        let shred_plan = plan_compartment_shred(
            &[
                ColdRunDescriptor::single_compartment(obj(1), tenant_a, 128 * 1024 * 1024),
                ColdRunDescriptor::single_compartment(obj(3), tenant_b, 128 * 1024 * 1024),
            ],
            &BTreeSet::from([tenant_a.0]),
        );

        // Before keyhome retirement finishes in all regions, manifests MUST remain live.
        let (still_live, pending_results) = retire_shred_plan_compartments(
            &out_b.catalog,
            &table,
            &shred_plan,
            Version(15),
            &BTreeSet::new(),
        );
        assert_eq!(pending_results.len(), 1);
        assert_eq!(pending_results[0].1, CompartmentRetirementDecision::AwaitKeyRetirement);
        assert!(pending_results[0].2.retired_manifests.is_empty());
        assert_eq!(still_live.cold_archive(&table).unwrap().len(), 2);

        // Once keyhome confirms retirement in all regions, tenant_a's manifest retires in O(1) with zero S3 rewrite.
        let (after_retire, retired_results) = retire_shred_plan_compartments(
            &still_live,
            &table,
            &shred_plan,
            Version(15),
            &BTreeSet::from([tenant_a.0]),
        );
        assert_eq!(retired_results.len(), 1);
        assert_eq!(
            retired_results[0].1,
            CompartmentRetirementDecision::RetireManifests(vec![manifest_a_key])
        );
        assert_eq!(retired_results[0].2.retired_manifests.len(), 1);
        assert_eq!(retired_results[0].2.remaining_manifests, 1);
        let remaining_archive = after_retire.cold_archive(&table).unwrap();
        assert_eq!(remaining_archive.len(), 1);
        assert_eq!(remaining_archive.manifests[0].manifest_key, manifest_b_key);
    }

    #[test]
    fn an_aged_historical_run_is_offloaded_with_the_index_sections_it_carries() {
        use rtdb_catalog::proto::publication;
        use rtdb_value::object::PhysicalObjectName;

        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000001/00".parse().unwrap();
        let phys_obj = |seq: u64, len: u64| Some(publication::PhysicalObject {
            sealed: None,
            name: Some(PhysicalObjectName { sequence: seq, ..producer }.history_name().into()),
            sha256: Some(vec![seq as u8; 32]),
            length: Some(len),
            version: None,
        });
        let old_date = CivilDate::from_epoch_day(10).unwrap();
        let plain_key = TrieKey::new(2, Some(old_date), vec![0], Version(10)).unwrap();
        let sectioned_key = TrieKey::new(2, Some(old_date), vec![1], Version(12)).unwrap();
        let plain = CatalogTrie::published(&publication::File {
            data: phys_obj(1, 1024), metadata: phys_obj(2, 256), trie_key: Some(plain_key.to_string()), ..Default::default()
        }).unwrap();
        let sectioned = CatalogTrie::published(&publication::File {
            data: phys_obj(3, 1024), metadata: phys_obj(4, 256), trie_key: Some(sectioned_key.to_string()),
            sections: vec![publication::IndexSection { identity: Some(vec![9; 32]), generation: Some(1), object: phys_obj(5, 64) }],
            ..Default::default()
        }).unwrap();
        assert!(!sectioned.index_sections().sections.is_empty());

        let selected = select_offloadable_cold_runs(
            &[&plain, &sectioned], &ColdTierPolicy::default(), Timestamp(100 * DAY_MICROS), &BTreeMap::new(), Version(0),
        ).unwrap();
        assert_eq!(selected.iter().map(|entry| entry.trie_key.clone()).collect::<Vec<_>>(), vec![plain_key, sectioned_key]);
    }

    #[test]
    fn table_cold_profile_selects_indexed_for_accelerated_tables_and_archive_for_unindexed_archives() {
        use rtdb_fold_persisted::history::DbHead;
        use rtdb_fold_persisted::meta::{BranchTable, HistoryAccess, IndexDefinition};

        let archive = TableRef::new("public", "series_archive");
        let indexed_archive = TableRef::new("public", "indexed_archive");
        let plain = TableRef::new("public", "plain");

        let idx = IndexDefinition { name: "by_v".into(), column: "v".into(), additional_columns: Vec::new() };
        let meta = DbHead::genesis([3; 16])
            .define(archive.clone(), BranchTable { history: HistoryAccess::Archive, ..BranchTable::default() }, Timestamp::MIN)
            .unwrap()
            .define(
                indexed_archive.clone(),
                BranchTable {
                    history: HistoryAccess::Archive,
                    indexes: BTreeMap::from([(idx.name.clone(), idx)]),
                    ..BranchTable::default()
                },
                Timestamp::MIN,
            )
            .unwrap()
            .define(plain.clone(), BranchTable::default(), Timestamp::MIN)
            .unwrap();

        assert_eq!(table_cold_profile(&meta, &archive), ColdTableProfile::Archive);
        assert_eq!(table_cold_profile(&meta, &indexed_archive), ColdTableProfile::Indexed);
        assert_eq!(table_cold_profile(&meta, &plain), ColdTableProfile::Indexed);
        assert_eq!(
            ColdTierPolicy::default().row_group_rows(table_cold_profile(&meta, &archive)),
            ARCHIVE_COLD_ROW_GROUP_ROWS
        );
        assert_eq!(
            ColdTierPolicy::default().row_group_rows(table_cold_profile(&meta, &indexed_archive)),
            INDEXED_COLD_ROW_GROUP_ROWS
        );
    }
}
