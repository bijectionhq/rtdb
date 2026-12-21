//! Covering / index-only scan planning and passive execution over signed index sections.
//!
//! Every secondary-index read chooses a sealed [`IndexCoveragePlan`] before opening any base-table page:
//! - [`IndexCoveragePlan::IndexOnlyCount`]: answers `COUNT(*)` / total directly from live + persisted index
//!   sections with zero base-table page fetches.
//! - [`IndexCoveragePlan::IndexOnlyExists`]: short-circuits at the first live, non-erased, non-expired
//!   matching index entry with zero base-table page fetches.
//! - [`IndexCoveragePlan::IndexOnlyProject`]: reconstructs requested columns (`_id`, `_place`, `_valid_from`,
//!   `_valid_to`, `_expires`, and lossless indexed columns decoded via [`crate::encoding`]) directly from index
//!   entries with zero base-table page fetches.
//! - [`IndexCoveragePlan::LateMaterialize`]: evaluates index predicates and [`crate::zone_map::SectionZoneMap`]
//!   pruning first, collects minimal surviving `(id, place)` handles, and lets the caller fetch only the
//!   required projected base-table columns for surviving rows.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_value::{
    error::{Anomaly, Result},
    index_key::{KeyRange, OrderedField},
};

use crate::{
    derive::carries_valid_slices,
    encoding::{ColumnFidelity, DecodedOrderedEntry, decode_ordered_entry, ordered_entry_layout},
    projection::{Kind, Ordered, Projection, VersionId},
    section::{ContributorDigest, IndexRead, ScanDirection, SignedEntry, ValidSlice},
};

/// System column names recognized by index-only coverage planning.
pub const COL_ID: &str = "_id";
pub const COL_PLACE: &str = "_place";
pub const COL_UNITS: &str = "_units";
pub const COL_VALID_FROM: &str = "_valid_from";
pub const COL_VALID_TO: &str = "_valid_to";
pub const COL_EXPIRES: &str = "_expires";

/// One column that can be reconstructed directly from an ordered index entry without fetching base pages.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CoveredColumn {
    Id,
    Place,
    ValidFrom,
    ValidTo,
    Expires,
    Partition { name: String, ordinal: usize },
    Key { name: String, ordinal: usize },
    Filter { name: String, ordinal: usize },
}

impl CoveredColumn {
    pub fn name(&self) -> &str {
        match self {
            Self::Id => COL_ID,
            Self::Place => COL_PLACE,
            Self::ValidFrom => COL_VALID_FROM,
            Self::ValidTo => COL_VALID_TO,
            Self::Expires => COL_EXPIRES,
            Self::Partition { name, .. } | Self::Key { name, .. } | Self::Filter { name, .. } => name.as_str(),
        }
    }
}

/// Index-side filtering plan attached to [`IndexCoveragePlan::LateMaterialize`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexFilterSpec {
    /// Whether the query's index-covered predicate is already completely enforced by the sought key ranges.
    pub predicate_in_ranges: bool,
    /// Columns whose residual predicates can be evaluated directly against index entries before base-row fetch.
    pub index_evaluable_columns: BTreeSet<String>,
    /// Whether [`crate::zone_map::SectionZoneMap`] pruning may skip non-matching index sections.
    pub use_zone_map_pruning: bool,
}

/// Sealed execution plan for a secondary index read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IndexCoveragePlan {
    /// Answers `COUNT(*)` / total directly from live + persisted index sections (0 base-table page fetches).
    IndexOnlyCount,
    /// Short-circuits at the first live, non-erased, non-expired matching index entry (0 base-table page fetches).
    IndexOnlyExists,
    /// Reconstructs all requested columns directly from decoded index entries (0 base-table page fetches).
    IndexOnlyProject {
        covered_columns: Vec<CoveredColumn>,
    },
    /// Evaluates index predicates and zone-map pruning first, collects minimal surviving `(id, place)` handles,
    /// and fetches only the required projected base-table columns for surviving rows.
    LateMaterialize {
        index_filter: IndexFilterSpec,
        residual_columns: BTreeSet<String>,
        output_columns: BTreeSet<String>,
    },
}

impl IndexCoveragePlan {
    /// Returns `true` iff this plan executes with zero base-table page fetches.
    pub const fn is_index_only(&self) -> bool {
        matches!(
            self,
            Self::IndexOnlyCount | Self::IndexOnlyExists | Self::IndexOnlyProject { .. }
        )
    }
}

/// One column declared in an index along with its encoding fidelity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexColumnDescriptor {
    pub name: String,
    pub fidelity: ColumnFidelity,
}

impl IndexColumnDescriptor {
    pub fn lossless(name: impl Into<String>) -> Self {
        Self { name: name.into(), fidelity: ColumnFidelity::Lossless }
    }

    pub fn lossy(name: impl Into<String>) -> Self {
        Self { name: name.into(), fidelity: ColumnFidelity::Lossy }
    }
}

/// Describes what an index section encodes so [`plan_index_coverage`] can soundly decide coverage.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexCoverageDescriptor {
    /// `true` iff every visible row version produces at most one exact entry (e.g., ordered row indexes).
    /// Must be `false` for multi-posting or partial indexes (`Text`, `Spatial`, `Vector`, `TotalClearance`).
    pub row_exact: bool,
    /// `true` iff entries carry `VersionId` + `ValidSlice` in the key suffix and 8-byte expiry in payload tail.
    pub carries_valid_slices: bool,
    /// Whether the underlying table has declared valid time (`_valid_from`, `_valid_to`).
    pub table_has_valid_time: bool,
    /// Whether the underlying table has declared expiration (`_expires`).
    pub table_has_expires: bool,
    /// Partition columns encoded after `_place` in key order.
    pub partitions: Vec<IndexColumnDescriptor>,
    /// Key columns encoded after partitions in key order.
    pub key_columns: Vec<IndexColumnDescriptor>,
    /// Filter columns encoded in the entry payload prefix.
    pub filter_columns: Vec<IndexColumnDescriptor>,
    /// Whether section-level [`crate::zone_map::SectionZoneMap`] pruning is enabled.
    pub supports_zone_map: bool,
}

impl IndexCoverageDescriptor {
    /// Builds a conservative descriptor from a [`Projection`] and a per-column [`ColumnFidelity`] classifier.
    pub fn from_projection(
        projection: &Projection,
        table_has_valid_time: bool,
        table_has_expires: bool,
        mut fidelity: impl FnMut(&str) -> ColumnFidelity,
    ) -> Self {
        let (row_exact, raw_keys) = match &projection.kind {
            Kind::Ordered(
                Ordered::Rows { columns }
                | Ordered::SlicedRows { columns }
                | Ordered::Total { group_by: columns }
                | Ordered::KeptTotal { group_by: columns }
                | Ordered::ExpiryFoldedTotal { group_by: columns, .. },
            ) => (true, columns.as_slice()),
            Kind::Ordered(Ordered::SqlRows { columns }) => (true, columns.as_slice()),
            Kind::Ordered(Ordered::TotalClearance { .. })
            | Kind::Text { .. }
            | Kind::SqlText { .. }
            | Kind::Spatial { .. }
            | Kind::Vector { .. } => (false, &[][..]),
        };
        let is_sql_rows = matches!(projection.kind, Kind::Ordered(Ordered::SqlRows { .. }));
        let mut classify = |name: &str| {
            // `SqlRows` uses SQL's custom key codec rather than `rtdb_value::index_key::split_ordered_field`;
            // mark as Lossy at the generic `rtdb-index` level unless explicitly described otherwise.
            if is_sql_rows {
                ColumnFidelity::Lossy
            } else {
                fidelity(name)
            }
        };
        let partitions = projection
            .partitions
            .iter()
            .map(|name| IndexColumnDescriptor { name: name.clone(), fidelity: classify(name) })
            .collect();
        let key_columns = raw_keys
            .iter()
            .map(|name| IndexColumnDescriptor { name: name.clone(), fidelity: classify(name) })
            .collect();
        let filter_columns = projection
            .filters
            .iter()
            .map(|name| IndexColumnDescriptor { name: name.clone(), fidelity: classify(name) })
            .collect();
        Self {
            row_exact: row_exact && ordered_entry_layout(projection).is_some(),
            carries_valid_slices: carries_valid_slices(projection),
            table_has_valid_time,
            table_has_expires,
            partitions,
            key_columns,
            filter_columns,
            supports_zone_map: true,
        }
    }

    /// Resolves `column` to a lossless [`CoveredColumn`] if this index can reconstruct it exactly.
    pub fn resolve_covered(&self, column: &str) -> Option<CoveredColumn> {
        match column {
            COL_ID => Some(CoveredColumn::Id),
            COL_PLACE => Some(CoveredColumn::Place),
            COL_VALID_FROM => {
                (!self.table_has_valid_time || self.carries_valid_slices).then_some(CoveredColumn::ValidFrom)
            }
            COL_VALID_TO => {
                (!self.table_has_valid_time || self.carries_valid_slices).then_some(CoveredColumn::ValidTo)
            }
            COL_EXPIRES => {
                (!self.table_has_expires || self.carries_valid_slices).then_some(CoveredColumn::Expires)
            }
            COL_UNITS => None,
            other => {
                if let Some((ordinal, col)) = self
                    .partitions
                    .iter()
                    .enumerate()
                    .find(|(_, col)| col.name == other && col.fidelity.is_lossless())
                {
                    return Some(CoveredColumn::Partition { name: col.name.clone(), ordinal });
                }
                if let Some((ordinal, col)) = self
                    .key_columns
                    .iter()
                    .enumerate()
                    .find(|(_, col)| col.name == other && col.fidelity.is_lossless())
                {
                    return Some(CoveredColumn::Key { name: col.name.clone(), ordinal });
                }
                if let Some((ordinal, col)) = self
                    .filter_columns
                    .iter()
                    .enumerate()
                    .find(|(_, col)| col.name == other && col.fidelity.is_lossless())
                {
                    return Some(CoveredColumn::Filter { name: col.name.clone(), ordinal });
                }
                None
            }
        }
    }

    /// Returns every column that this index can evaluate losslessly on an entry.
    pub fn lossless_column_names(&self) -> BTreeSet<String> {
        let mut names = BTreeSet::from([COL_ID.to_owned(), COL_PLACE.to_owned()]);
        if !self.table_has_valid_time || self.carries_valid_slices {
            names.insert(COL_VALID_FROM.to_owned());
            names.insert(COL_VALID_TO.to_owned());
        }
        if !self.table_has_expires || self.carries_valid_slices {
            names.insert(COL_EXPIRES.to_owned());
        }
        for col in self
            .partitions
            .iter()
            .chain(&self.key_columns)
            .chain(&self.filter_columns)
        {
            if col.fidelity.is_lossless() {
                names.insert(col.name.clone());
            }
        }
        names
    }
}

/// The logical read shape submitted to [`plan_index_coverage`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CoverageQueryShape {
    /// `COUNT(*)` / total cardinality.
    Count,
    /// Existence check (`LIMIT 1` presence test).
    Exists,
    /// Row projection returning the named output columns.
    Project { requested_columns: Vec<String> },
}

/// Complete soundness-checked input to [`plan_index_coverage`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CoverageRequest {
    pub shape: CoverageQueryShape,
    /// `true` iff every predicate conjunct is already enforced by the sought index key ranges.
    pub predicate_in_ranges: bool,
    /// Columns referenced by residual predicates not completely enforced by key ranges.
    pub residual_predicate_columns: BTreeSet<String>,
    /// `true` iff keyless audit proofs are requested (always forces base-table materialization).
    pub require_audit_proof: bool,
    /// `true` iff unindexed live-tail mutations or staged overlays could shadow index entries.
    pub has_unindexed_live_tail_or_overlay: bool,
    /// `true` iff unresolved bitemporal overlaps or multi-cut ranges require base-table temporal resolution.
    pub has_unresolved_bitemporal_overlap: bool,
    /// `true` iff row/label visibility checks depend on a column absent from (or unpinned in) the index.
    pub requires_unindexed_visibility: bool,
    /// `true` iff the caller requires `_units` values or base-row unit attachments not present in the index.
    pub requires_unindexed_erasure_units: bool,
    /// `true` iff the caller requires base-row origin metadata that cannot be recovered from `VersionId`
    /// (e.g., cross-database fork ancestry where `written_basis.database_id` may differ from own database).
    pub requires_base_origin_metadata: bool,
}

/// Plans the strictest sound [`IndexCoveragePlan`] for `request` over `index`.
///
/// Enforces every soundness invariant conservatively: whenever any requirement cannot be proven
/// lossless and complete from the index alone, falls back to [`IndexCoveragePlan::LateMaterialize`].
pub fn plan_index_coverage(
    index: &IndexCoverageDescriptor,
    request: &CoverageRequest,
) -> IndexCoveragePlan {
    let lossless_cols = index.lossless_column_names();
    let index_evaluable_columns: BTreeSet<String> = request
        .residual_predicate_columns
        .intersection(&lossless_cols)
        .cloned()
        .collect();
    let residual_columns: BTreeSet<String> = request
        .residual_predicate_columns
        .difference(&lossless_cols)
        .cloned()
        .collect();

    let all_output_columns = || -> BTreeSet<String> {
        match &request.shape {
            CoverageQueryShape::Count | CoverageQueryShape::Exists => BTreeSet::new(),
            CoverageQueryShape::Project { requested_columns } => requested_columns.iter().cloned().collect(),
        }
    };

    let late_materialize = || IndexCoveragePlan::LateMaterialize {
        index_filter: IndexFilterSpec {
            predicate_in_ranges: request.predicate_in_ranges,
            index_evaluable_columns: index_evaluable_columns.clone(),
            use_zone_map_pruning: index.supports_zone_map,
        },
        residual_columns: residual_columns.clone(),
        output_columns: all_output_columns(),
    };

    // Temporal/expiring tables require sliced entries so expiry and valid-time slices are exact in the section.
    let temporal_exact = (!index.table_has_valid_time && !index.table_has_expires) || index.carries_valid_slices;

    // Global soundness blockers: NEVER activate any IndexOnly* plan when any of these holds.
    if !index.row_exact
        || !temporal_exact
        || request.require_audit_proof
        || request.has_unindexed_live_tail_or_overlay
        || request.has_unresolved_bitemporal_overlap
        || request.requires_unindexed_visibility
        || request.requires_unindexed_erasure_units
        || !residual_columns.is_empty()
    {
        return late_materialize();
    }

    match &request.shape {
        CoverageQueryShape::Count => IndexCoveragePlan::IndexOnlyCount,
        CoverageQueryShape::Exists => IndexCoveragePlan::IndexOnlyExists,
        CoverageQueryShape::Project { requested_columns } => {
            if request.requires_base_origin_metadata {
                return late_materialize();
            }
            let mut covered = Vec::with_capacity(requested_columns.len());
            for col_name in requested_columns {
                let Some(resolved) = index.resolve_covered(col_name) else {
                    return late_materialize();
                };
                covered.push(resolved);
            }
            IndexCoveragePlan::IndexOnlyProject { covered_columns: covered }
        }
    }
}

/// One reconstructed value produced by [`IndexCoveragePlan::IndexOnlyProject`].
#[derive(Clone, Debug, PartialEq)]
pub enum CoveredValue {
    Id(Vec<u8>),
    Place(Vec<u8>),
    ValidFrom(i64),
    ValidTo(Option<i64>),
    Expires(Option<i64>),
    Field(OrderedField),
}

/// One row reconstructed entirely from an ordered index entry with zero base-table fetches.
#[derive(Clone, Debug, PartialEq)]
pub struct ProjectedIndexRow {
    pub version: VersionId,
    pub values: Vec<CoveredValue>,
}

/// Minimal surviving handle collected by [`IndexCoveragePlan::LateMaterialize`] after index-side filtering.
#[derive(Clone, Debug, PartialEq)]
pub struct LateMaterializeHandle {
    pub id: Vec<u8>,
    pub place: Vec<u8>,
    pub version: VersionId,
    pub valid: Option<ValidSlice>,
    pub expires: Option<i64>,
    pub covered_fields: BTreeMap<String, OrderedField>,
}

/// Counters emitted by passive [`IndexCoverageExecutor`] operations for observability and testing.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IndexExecutionStats {
    pub sections_considered: usize,
    pub sections_pruned_zone_map: usize,
    pub entries_examined: usize,
    pub base_table_page_reads: usize,
}

/// Passive executor for [`IndexCoveragePlan`] over an [`IndexRead`].
pub struct IndexCoverageExecutor<'a> {
    descriptor: &'a IndexCoverageDescriptor,
}

impl<'a> IndexCoverageExecutor<'a> {
    pub const fn new(descriptor: &'a IndexCoverageDescriptor) -> Self {
        Self { descriptor }
    }

    fn decode(&self, entry: &SignedEntry) -> Result<DecodedOrderedEntry> {
        decode_ordered_entry(
            entry,
            self.descriptor.partitions.len(),
            self.descriptor.key_columns.len(),
            self.descriptor.filter_columns.len(),
            self.descriptor.carries_valid_slices,
        )
        .ok_or_else(|| {
            Anomaly::from_code(
                crate::errors::CORRUPT_SECTION,
                "Ordered index entry could not be decoded for covering scan",
            )
        })
    }

    fn extract_covered(&self, decoded: &DecodedOrderedEntry, col: &CoveredColumn) -> Result<CoveredValue> {
        Ok(match col {
            CoveredColumn::Id => CoveredValue::Id(decoded.id.clone()),
            CoveredColumn::Place => CoveredValue::Place(decoded.place.clone()),
            CoveredColumn::ValidFrom => CoveredValue::ValidFrom(
                decoded.valid.map_or(i64::MIN, |slice| slice.from),
            ),
            CoveredColumn::ValidTo => CoveredValue::ValidTo(
                decoded.valid.and_then(|slice| (slice.to < i64::MAX).then_some(slice.to)),
            ),
            CoveredColumn::Expires => CoveredValue::Expires(decoded.expires),
            CoveredColumn::Partition { ordinal, .. } => CoveredValue::Field(
                decoded.partitions.get(*ordinal).cloned().ok_or_else(|| {
                    Anomaly::from_code(crate::errors::CORRUPT_SECTION, "Missing partition column in index entry")
                })?,
            ),
            CoveredColumn::Key { ordinal, .. } => CoveredValue::Field(
                decoded.key_values.get(*ordinal).cloned().ok_or_else(|| {
                    Anomaly::from_code(crate::errors::CORRUPT_SECTION, "Missing key column in index entry")
                })?,
            ),
            CoveredColumn::Filter { ordinal, .. } => CoveredValue::Field(
                decoded.filter_values.get(*ordinal).cloned().ok_or_else(|| {
                    Anomaly::from_code(crate::errors::CORRUPT_SECTION, "Missing filter column in index entry")
                })?,
            ),
        })
    }

    /// Executes [`IndexCoveragePlan::IndexOnlyCount`] over `ranges` with zero base-table page reads.
    ///
    /// When `predicate_in_ranges` is `true`, uses exact O(blocks) additive [`IndexRead::count`] summaries.
    /// When `predicate_in_ranges` is `false`, streams live entries and applies `index_predicate` directly
    /// on decoded index entries.
    pub fn execute_count(
        &self,
        read: &IndexRead<'_>,
        ranges: &[KeyRange],
        temporal: Option<(ValidSlice, i64)>,
        predicate_in_ranges: bool,
        mut index_predicate: impl FnMut(&DecodedOrderedEntry) -> bool,
    ) -> Result<(u64, ContributorDigest, IndexExecutionStats)> {
        let (considered, pruned) = read.zone_map_counts();
        let mut stats = IndexExecutionStats {
            sections_considered: considered,
            sections_pruned_zone_map: pruned,
            entries_examined: 0,
            base_table_page_reads: 0,
        };
        let mut total = 0u64;
        let mut contributors = ContributorDigest::default();
        if predicate_in_ranges {
            for range in ranges {
                let (rows, digest) = read.count(range, temporal);
                let added = u64::try_from(rows).map_err(|_| {
                    Anomaly::from_code(crate::errors::CORRUPT_SECTION, "Index count is negative or overflows u64")
                })?;
                total = total.checked_add(added).ok_or_else(|| {
                    Anomaly::from_code(crate::errors::CORRUPT_SECTION, "Index count overflows u64")
                })?;
                contributors = contributors.combine(digest);
            }
            return Ok((total, contributors, stats));
        }

        for range in ranges {
            let iter: Box<dyn Iterator<Item = &SignedEntry> + '_> = match temporal {
                Some((window, now)) => Box::new(read.entries_valid_slices(range, ScanDirection::Forward, window, now)),
                None => Box::new(read.entries(range, ScanDirection::Forward)),
            };
            for entry in iter {
                stats.entries_examined += 1;
                let decoded = self.decode(entry)?;
                if index_predicate(&decoded) {
                    total = total.checked_add(1).ok_or_else(|| {
                        Anomaly::from_code(crate::errors::CORRUPT_SECTION, "Index count overflows u64")
                    })?;
                    contributors = contributors.combine(ContributorDigest::signed(entry));
                }
            }
        }
        Ok((total, contributors, stats))
    }

    /// Executes [`IndexCoveragePlan::IndexOnlyExists`] over `ranges`, short-circuiting at the very first
    /// live, non-erased, non-expired matching index entry (zero base-table page reads).
    pub fn execute_exists(
        &self,
        read: &IndexRead<'_>,
        ranges: &[KeyRange],
        direction: ScanDirection,
        temporal: Option<(ValidSlice, i64)>,
        mut index_predicate: impl FnMut(&DecodedOrderedEntry) -> bool,
    ) -> Result<(bool, IndexExecutionStats)> {
        let (considered, pruned) = read.zone_map_counts();
        let mut stats = IndexExecutionStats {
            sections_considered: considered,
            sections_pruned_zone_map: pruned,
            entries_examined: 0,
            base_table_page_reads: 0,
        };
        for range in ranges {
            let iter: Box<dyn Iterator<Item = &SignedEntry> + '_> = match temporal {
                Some((window, now)) => Box::new(read.entries_valid_slices(range, direction, window, now)),
                None => Box::new(read.entries(range, direction)),
            };
            for entry in iter {
                stats.entries_examined += 1;
                let decoded = self.decode(entry)?;
                if index_predicate(&decoded) {
                    return Ok((true, stats));
                }
            }
        }
        Ok((false, stats))
    }

    /// Executes [`IndexCoveragePlan::IndexOnlyProject`] over `ranges`, reconstructing `covered_columns`
    /// directly from decoded index entries up to `limit` (zero base-table page reads).
    pub fn execute_project(
        &self,
        read: &IndexRead<'_>,
        ranges: &[KeyRange],
        direction: ScanDirection,
        temporal: Option<(ValidSlice, i64)>,
        covered_columns: &[CoveredColumn],
        limit: Option<usize>,
        mut index_predicate: impl FnMut(&DecodedOrderedEntry) -> bool,
    ) -> Result<(Vec<ProjectedIndexRow>, IndexExecutionStats)> {
        let (considered, pruned) = read.zone_map_counts();
        let mut stats = IndexExecutionStats {
            sections_considered: considered,
            sections_pruned_zone_map: pruned,
            entries_examined: 0,
            base_table_page_reads: 0,
        };
        if limit == Some(0) {
            return Ok((Vec::new(), stats));
        }
        let mut rows = Vec::new();
        'ranges: for range in ranges {
            let iter: Box<dyn Iterator<Item = &SignedEntry> + '_> = match temporal {
                Some((window, now)) => Box::new(read.entries_valid_slices(range, direction, window, now)),
                None => Box::new(read.entries(range, direction)),
            };
            for entry in iter {
                stats.entries_examined += 1;
                let decoded = self.decode(entry)?;
                if !index_predicate(&decoded) {
                    continue;
                }
                let mut values = Vec::with_capacity(covered_columns.len());
                for col in covered_columns {
                    values.push(self.extract_covered(&decoded, col)?);
                }
                rows.push(ProjectedIndexRow { version: decoded.version, values });
                if limit.is_some_and(|max| rows.len() >= max) {
                    break 'ranges;
                }
            }
        }
        Ok((rows, stats))
    }

    /// First phase of [`IndexCoveragePlan::LateMaterialize`]: evaluates index predicates and zone-map pruning,
    /// returning minimal surviving `(id, place)` handles plus already-decoded lossless index columns.
    pub fn collect_late_materialize_handles(
        &self,
        read: &IndexRead<'_>,
        ranges: &[KeyRange],
        direction: ScanDirection,
        temporal: Option<(ValidSlice, i64)>,
        limit: Option<usize>,
        mut index_predicate: impl FnMut(&DecodedOrderedEntry) -> bool,
    ) -> Result<(Vec<LateMaterializeHandle>, IndexExecutionStats)> {
        let (considered, pruned) = read.zone_map_counts();
        let mut stats = IndexExecutionStats {
            sections_considered: considered,
            sections_pruned_zone_map: pruned,
            entries_examined: 0,
            base_table_page_reads: 0,
        };
        if limit == Some(0) {
            return Ok((Vec::new(), stats));
        }
        let mut handles = Vec::new();
        'ranges: for range in ranges {
            let iter: Box<dyn Iterator<Item = &SignedEntry> + '_> = match temporal {
                Some((window, now)) => Box::new(read.entries_valid_slices(range, direction, window, now)),
                None => Box::new(read.entries(range, direction)),
            };
            for entry in iter {
                stats.entries_examined += 1;
                let decoded = self.decode(entry)?;
                if !index_predicate(&decoded) {
                    continue;
                }
                let mut covered_fields = BTreeMap::new();
                for (desc, val) in self.descriptor.partitions.iter().zip(decoded.partitions) {
                    if desc.fidelity.is_lossless() {
                        covered_fields.insert(desc.name.clone(), val);
                    }
                }
                for (desc, val) in self.descriptor.key_columns.iter().zip(decoded.key_values) {
                    if desc.fidelity.is_lossless() {
                        covered_fields.insert(desc.name.clone(), val);
                    }
                }
                for (desc, val) in self.descriptor.filter_columns.iter().zip(decoded.filter_values) {
                    if desc.fidelity.is_lossless() {
                        covered_fields.insert(desc.name.clone(), val);
                    }
                }
                handles.push(LateMaterializeHandle {
                    id: decoded.id,
                    place: decoded.place,
                    version: decoded.version,
                    valid: decoded.valid,
                    expires: decoded.expires,
                    covered_fields,
                });
                if limit.is_some_and(|max| handles.len() >= max) {
                    break 'ranges;
                }
            }
        }
        Ok((handles, stats))
    }
}

#[cfg(test)]
mod tests {
    use rtdb_value::{
        id::TableRef,
        index_key::{FieldValue, ordered_place, prefix_range},
    };

    use crate::{
        derive::{IndexTarget, ProjectableImage, derive_event, signed},
        projection::{Kind, Ordered, Projection, RowImage, VersionId},
        section::{EraseMask, IndexDelta, IndexRead, ScanDirection, Section, Sign, ValidSlice},
        zone_map::section_label_bit,
    };

    use super::*;

    struct Row {
        place: Vec<u8>,
        id: Vec<u8>,
        version: VersionId,
        expires: Option<i64>,
        status: String,
        amount: i64,
    }

    impl RowImage for &Row {
        fn place(&self) -> &[u8] { &self.place }
        fn id(&self) -> &[u8] { &self.id }
        fn version(&self) -> VersionId { self.version }
        fn field(&self, column: &str) -> FieldValue<'_> {
            match column {
                "status" => FieldValue::Utf8(&self.status),
                "amount" => FieldValue::Int64(self.amount),
                _ => FieldValue::Null,
            }
        }
    }

    impl ProjectableImage for Row {
        type Backfill = ();
        fn project<'a>(&'a self, _added: &'a [()]) -> impl RowImage + 'a { self }
        fn expires(&self) -> Option<i64> { self.expires }
    }

    fn base_descriptor() -> IndexCoverageDescriptor {
        IndexCoverageDescriptor {
            row_exact: true,
            carries_valid_slices: true,
            table_has_valid_time: true,
            table_has_expires: true,
            partitions: Vec::new(),
            key_columns: vec![
                IndexColumnDescriptor::lossless("status"),
                IndexColumnDescriptor::lossless("amount"),
            ],
            filter_columns: Vec::new(),
            supports_zone_map: true,
        }
    }

    fn base_request(shape: CoverageQueryShape) -> CoverageRequest {
        CoverageRequest {
            shape,
            predicate_in_ranges: true,
            residual_predicate_columns: BTreeSet::new(),
            require_audit_proof: false,
            has_unindexed_live_tail_or_overlay: false,
            has_unresolved_bitemporal_overlap: false,
            requires_unindexed_visibility: false,
            requires_unindexed_erasure_units: false,
            requires_base_origin_metadata: false,
        }
    }

    #[test]
    fn planner_selects_index_only_count_exists_and_project_when_all_soundness_invariants_hold() {
        let index = base_descriptor();
        assert_eq!(
            plan_index_coverage(&index, &base_request(CoverageQueryShape::Count)),
            IndexCoveragePlan::IndexOnlyCount
        );
        assert_eq!(
            plan_index_coverage(&index, &base_request(CoverageQueryShape::Exists)),
            IndexCoveragePlan::IndexOnlyExists
        );
        let project = plan_index_coverage(
            &index,
            &base_request(CoverageQueryShape::Project {
                requested_columns: vec![
                    COL_ID.into(),
                    COL_PLACE.into(),
                    COL_VALID_FROM.into(),
                    COL_VALID_TO.into(),
                    "status".into(),
                    "amount".into(),
                ],
            }),
        );
        assert_eq!(
            project,
            IndexCoveragePlan::IndexOnlyProject {
                covered_columns: vec![
                    CoveredColumn::Id,
                    CoveredColumn::Place,
                    CoveredColumn::ValidFrom,
                    CoveredColumn::ValidTo,
                    CoveredColumn::Key { name: "status".into(), ordinal: 0 },
                    CoveredColumn::Key { name: "amount".into(), ordinal: 1 },
                ],
            }
        );
        assert!(project.is_index_only());
    }

    #[test]
    fn planner_conservatively_falls_back_to_late_materialize_on_every_soundness_blocker() {
        let index = base_descriptor();

        // 1. Residual predicate references unindexed column
        let mut req = base_request(CoverageQueryShape::Count);
        req.predicate_in_ranges = false;
        req.residual_predicate_columns = BTreeSet::from(["status".into(), "notes".into()]);
        let plan = plan_index_coverage(&index, &req);
        assert!(matches!(
            plan,
            IndexCoveragePlan::LateMaterialize { ref residual_columns, .. }
            if residual_columns == &BTreeSet::from(["notes".to_owned()])
        ));

        // 2. Lossy column encoding (e.g. hashed/truncated/collated text)
        let mut lossy_index = base_descriptor();
        lossy_index.key_columns[0] = IndexColumnDescriptor::lossy("status");
        let lossy_project = plan_index_coverage(
            &lossy_index,
            &base_request(CoverageQueryShape::Project {
                requested_columns: vec![COL_ID.into(), "status".into()],
            }),
        );
        assert!(!lossy_project.is_index_only());

        let mut lossy_residual = base_request(CoverageQueryShape::Count);
        lossy_residual.predicate_in_ranges = false;
        lossy_residual.residual_predicate_columns = BTreeSet::from(["status".into()]);
        assert!(!plan_index_coverage(&lossy_index, &lossy_residual).is_index_only());

        // 3. Audit mode
        let mut audit = base_request(CoverageQueryShape::Exists);
        audit.require_audit_proof = true;
        assert!(!plan_index_coverage(&index, &audit).is_index_only());

        // 4. Unindexed live tail / overlay
        let mut overlay = base_request(CoverageQueryShape::Count);
        overlay.has_unindexed_live_tail_or_overlay = true;
        assert!(!plan_index_coverage(&index, &overlay).is_index_only());

        // 5. Unresolved bitemporal overlap
        let mut bitemp = base_request(CoverageQueryShape::Count);
        bitemp.has_unresolved_bitemporal_overlap = true;
        assert!(!plan_index_coverage(&index, &bitemp).is_index_only());

        // 6. Unindexed visibility label column
        let mut vis = base_request(CoverageQueryShape::Exists);
        vis.requires_unindexed_visibility = true;
        assert!(!plan_index_coverage(&index, &vis).is_index_only());

        // 7. Unindexed erasure units or `_units` column requested
        let mut units_req = base_request(CoverageQueryShape::Count);
        units_req.requires_unindexed_erasure_units = true;
        assert!(!plan_index_coverage(&index, &units_req).is_index_only());

        let units_proj = plan_index_coverage(
            &index,
            &base_request(CoverageQueryShape::Project {
                requested_columns: vec![COL_ID.into(), COL_UNITS.into()],
            }),
        );
        assert!(!units_proj.is_index_only());

        // 8. Non-indexed output column requested
        let unindexed_proj = plan_index_coverage(
            &index,
            &base_request(CoverageQueryShape::Project {
                requested_columns: vec![COL_ID.into(), "notes".into()],
            }),
        );
        assert!(matches!(
            unindexed_proj,
            IndexCoveragePlan::LateMaterialize { ref output_columns, .. }
            if output_columns.contains("notes")
        ));

        // 9. Non-row-exact index (e.g., Text/Spatial/Vector)
        let mut text_index = base_descriptor();
        text_index.row_exact = false;
        assert!(!plan_index_coverage(&text_index, &base_request(CoverageQueryShape::Count)).is_index_only());
    }

    #[test]
    fn later_delete_retracts_both_survivors_of_a_split_across_sections() {
        let target = IndexTarget::unrouted(TableRef::new("app", "orders"), 7, Projection {
            kind: Kind::Ordered(Ordered::SlicedRows { columns: vec!["status".into()] }),
            partitions: Vec::new(), filters: Vec::new(), sums: Vec::new(), typed_recipe: None,
        });
        let version = VersionId { iid: [1; 16], system_from: 10, version: 1, ordinal: 0 };
        let row = Row {
            place: b"us".to_vec(), id: b"r1".to_vec(), version, expires: Some(50),
            status: "open".into(), amount: 10,
        };
        let mut held = Vec::new();
        let mut sections = Vec::new();
        for (span, put, stamp) in [
            ((0, 100), Some(row), (1, 10)),
            ((40, 60), None, (2, 20)),
            ((20, 80), None, (3, 30)),
        ] {
            let mut delta = IndexDelta::new();
            derive_event(&mut held, span, put, Some(stamp), std::slice::from_ref(&target), &mut delta);
            let entries = delta.remove(&target.key).unwrap();
            if stamp.0 == 3 {
                let signs: Vec<_> = entries.iter().map(|entry| {
                    let (slice, expiry) = entry.temporal_bounds().unwrap();
                    assert_eq!((entry.version, entry.at, entry.time, expiry), (version, 3, 30, 50));
                    (entry.sign, slice.from, slice.to)
                }).collect();
                assert_eq!(signs, [(Sign::Minus, 0, 40), (Sign::Minus, 60, 100),
                    (Sign::Plus, 0, 20), (Sign::Plus, 80, 100)]);
            }
            sections.push(Section::new(entries));
        }
        let mask = EraseMask::default();
        let range = prefix_range(ordered_place(b"us"));
        let visible = |cut, now| {
            let read = IndexRead::new(&sections, cut, &mask);
            read.scan_valid_slices(&range, ValidSlice { from: 0, to: 100 }, now)
                .map(|entry| entry.temporal_bounds().unwrap().0).collect::<Vec<_>>()
        };
        assert_eq!(visible(1, 30), [ValidSlice { from: 0, to: 100 }]);
        assert_eq!(visible(2, 30), [ValidSlice { from: 0, to: 40 }, ValidSlice { from: 60, to: 100 }]);
        assert_eq!(visible(3, 30), [ValidSlice { from: 0, to: 20 }, ValidSlice { from: 80, to: 100 }]);
        assert!(visible(3, 50).is_empty());
    }

    #[test]
    fn executor_handles_live_persisted_updated_deleted_erased_and_expired_with_zone_map_pruning() {
        let projection = Projection {
            kind: Kind::Ordered(Ordered::SlicedRows {
                columns: vec!["status".into(), "amount".into()],
            }),
            partitions: Vec::new(),
            filters: Vec::new(),
            sums: Vec::new(),
            typed_recipe: None,
        };
        let target = IndexTarget::unrouted(TableRef::new("app", "orders"), 1, projection.clone());
        let make = |id: &[u8], place: &[u8], iid: u8, ver: u64, status: &str, amount: i64, expires: Option<i64>| Row {
            place: place.to_vec(),
            id: id.to_vec(),
            version: VersionId { iid: [iid; 16], system_from: (ver as i64) * 10, version: ver, ordinal: 0 },
            expires,
            status: status.to_owned(),
            amount,
        };

        // Persisted section 0 (place "us"): r1 (updated later), r2 (deleted later), r3 (live), r4 (erased), r5 (expired)
        let r1_old = make(b"r1", b"us", 1, 1, "open", 10, None);
        let r2 = make(b"r2", b"us", 2, 1, "open", 20, None);
        let r3 = make(b"r3", b"us", 3, 1, "open", 30, Some(5_000));
        let r4_erased = make(b"r4", b"us", 4, 1, "open", 40, None);
        let r5_expired = make(b"r5", b"us", 5, 1, "open", 50, Some(100));

        let mut s0_entries = Vec::new();
        for r in [&r1_old, &r2, &r3, &r4_erased, &r5_expired] {
            signed(&target, (1, 10), r, Sign::Plus, &[(100, 1000)], true, &mut s0_entries);
        }
        let s0 = Section::new(s0_entries);

        // Live section 1 (place "us"): update r1 -> amount 99, delete r2, insert r6
        let r1_new = make(b"r1", b"us", 1, 2, "open", 99, None);
        let r6 = make(b"r6", b"us", 6, 2, "closed", 5, None);
        let mut s1_entries = Vec::new();
        signed(&target, (2, 20), &r1_old, Sign::Minus, &[(100, 1000)], true, &mut s1_entries);
        signed(&target, (2, 20), &r1_new, Sign::Plus, &[(100, 1000)], true, &mut s1_entries);
        signed(&target, (2, 20), &r2, Sign::Minus, &[(100, 1000)], true, &mut s1_entries);
        signed(&target, (2, 20), &r6, Sign::Plus, &[(100, 1000)], true, &mut s1_entries);
        let s1 = Section::new(s1_entries);

        // Persisted section 2 (place "eu", different valid window): must be pruned by SectionZoneMap!
        let r_eu = make(b"eu1", b"eu", 7, 1, "open", 77, None);
        let mut s2_entries = Vec::new();
        signed(&target, (1, 10), &r_eu, Sign::Plus, &[(2000, 3000)], true, &mut s2_entries);
        let s2 = Section::new(s2_entries);

        let salt = [0x33u8; 32];
        let sections = [s0, s1, s2];
        let zone_maps: Vec<_> = sections.iter().map(|s| s.zone_map(&salt)).collect();
        let mask = EraseMask::new([r4_erased.version]);
        let window = ValidSlice { from: 200, to: 300 };
        let now = 500;
        let us_mask = Some(section_label_bit(&salt, b"us"));

        let read = IndexRead::new(&sections, 2, &mask).with_zone_maps(&zone_maps, us_mask, Some(window));
        assert_eq!(read.zone_map_counts(), (3, 1), "eu section pruned by SectionZoneMap");

        let descriptor = IndexCoverageDescriptor::from_projection(&projection, true, true, |_| ColumnFidelity::Lossless);
        let executor = IndexCoverageExecutor::new(&descriptor);
        let us_range = [prefix_range(ordered_place(b"us"))];

        // 1. IndexOnlyCount (unfiltered on place "us"): live rows are r1_new, r3, r6 => 3
        let (count_all, _, stats_count) = executor
            .execute_count(&read, &us_range, Some((window, now)), true, |_| true)
            .unwrap();
        assert_eq!(count_all, 3);
        assert_eq!(stats_count.base_table_page_reads, 0);
        assert_eq!(stats_count.sections_pruned_zone_map, 1);

        // 2. IndexOnlyCount with index-covered residual filter (status == "open" && amount >= 30): r1_new(99), r3(30) => 2
        let is_open_ge_30 = |d: &DecodedOrderedEntry| {
            matches!(d.key_values.first(), Some(OrderedField::Utf8(s)) if s == "open")
                && matches!(d.key_values.get(1), Some(OrderedField::Int64(n)) if *n >= 30)
        };
        let (count_filtered, _, stats_f) = executor
            .execute_count(&read, &us_range, Some((window, now)), false, is_open_ge_30)
            .unwrap();
        assert_eq!(count_filtered, 2);
        assert_eq!(stats_f.base_table_page_reads, 0);

        // 3. IndexOnlyExists short-circuits at first live match!
        let (exists, stats_exists) = executor
            .execute_exists(&read, &us_range, ScanDirection::Forward, Some((window, now)), is_open_ge_30)
            .unwrap();
        assert!(exists);
        assert_eq!(stats_exists.base_table_page_reads, 0);
        // Should stop at r3 (after examining r6 "closed" and r3 "open", without scanning r1_new!)
        assert_eq!(stats_exists.entries_examined, 2);

        let (exists_none, _) = executor
            .execute_exists(&read, &us_range, ScanDirection::Forward, Some((window, now)), |d| {
                matches!(d.key_values.get(1), Some(OrderedField::Int64(n)) if *n > 1000)
            })
            .unwrap();
        assert!(!exists_none);

        // 4. IndexOnlyProject reconstructs exact columns in index order with 0 base-table reads
        let covered = vec![
            CoveredColumn::Id,
            CoveredColumn::Place,
            CoveredColumn::ValidFrom,
            CoveredColumn::ValidTo,
            CoveredColumn::Key { name: "status".into(), ordinal: 0 },
            CoveredColumn::Key { name: "amount".into(), ordinal: 1 },
        ];
        let (projected, stats_proj) = executor
            .execute_project(
                &read,
                &us_range,
                ScanDirection::Forward,
                Some((window, now)),
                &covered,
                None,
                is_open_ge_30,
            )
            .unwrap();
        assert_eq!(stats_proj.base_table_page_reads, 0);
        assert_eq!(projected.len(), 2);
        assert_eq!(
            projected[0].values,
            vec![
                CoveredValue::Id(b"r3".to_vec()),
                CoveredValue::Place(b"us".to_vec()),
                CoveredValue::ValidFrom(100),
                CoveredValue::ValidTo(Some(1000)),
                CoveredValue::Field(OrderedField::Utf8("open".into())),
                CoveredValue::Field(OrderedField::Int64(30)),
            ]
        );
        assert_eq!(
            projected[1].values,
            vec![
                CoveredValue::Id(b"r1".to_vec()),
                CoveredValue::Place(b"us".to_vec()),
                CoveredValue::ValidFrom(100),
                CoveredValue::ValidTo(Some(1000)),
                CoveredValue::Field(OrderedField::Utf8("open".into())),
                CoveredValue::Field(OrderedField::Int64(99)),
            ]
        );

        // 5. LateMaterialize collects minimal surviving (id, place) handles after index filter
        let (handles, stats_lm) = executor
            .collect_late_materialize_handles(
                &read,
                &us_range,
                ScanDirection::Forward,
                Some((window, now)),
                None,
                is_open_ge_30,
            )
            .unwrap();
        assert_eq!(stats_lm.base_table_page_reads, 0);
        assert_eq!(handles.len(), 2);
        assert_eq!(handles[0].id, b"r3");
        assert_eq!(handles[0].place, b"us");
        assert_eq!(handles[0].covered_fields.get("amount"), Some(&OrderedField::Int64(30)));
        assert_eq!(handles[1].id, b"r1");
        assert_eq!(handles[1].covered_fields.get("amount"), Some(&OrderedField::Int64(99)));
    }
}
