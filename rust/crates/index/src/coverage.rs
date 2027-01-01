//! Covering / index-only scan planning and passive execution over signed index sections.
//!
//! Every secondary-index read chooses a sealed [`IndexCoveragePlan`] before opening any base-table page:
//! - [`IndexCoveragePlan::IndexOnlyCount`]: answers `COUNT(*)` / total directly from live + persisted index
//!   sections with zero base-table page fetches.
//! - [`IndexCoveragePlan::IndexOnlyExists`]: short-circuits at the first live, non-erased, non-expired
//!   matching index entry with zero base-table page fetches.
//! - [`IndexCoveragePlan::IndexOnlyProject`]: reconstructs requested columns (`_id`, `_key_prefix`, `_valid_from`,
//!   `_valid_to`, `_expires`, and lossless indexed columns decoded via [`crate::encoding`]) directly from index
//!   entries with zero base-table page fetches.
//! - [`IndexCoveragePlan::LateMaterialize`]: evaluates index predicates and [`crate::zone_map::SectionZoneMap`]
//!   pruning first, collects minimal surviving `(id, place)` handles, and lets the caller fetch only the
//!   required projected base-table columns for surviving rows.

use std::collections::BTreeSet;

use rtdb_storage_encoding::index_key::KeyRange;
use rtdb_value::error::{Anomaly, Result};

use crate::{
    answer_rules::{Needs, entries_answer},
    derive::carries_valid_slices,
    encoding::{ColumnFidelity, DecodedOrderedEntry, decode_ordered_entry, ordered_entry_layout},
    projection::{KeyForm, Kind, Ordered, Projection},
    section::{ContributorDigest, IndexRead, ScanDirection, SignedEntry, ValidSlice},
};

#[path = "coverage_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod coverage_step;
use coverage_step as step;
use step::{Asked, CountFault, Held, Route};

/// System column names recognized by index-only coverage planning.
pub const COL_ID: &str = "_id";
pub const COL_UNITS: &str = "_units";
pub const COL_VALID_FROM: &str = "_valid_from";
pub const COL_VALID_TO: &str = "_valid_to";
pub const COL_EXPIRES: &str = rtdb_domain::liveness::EXPIRES;

/// One column that can be reconstructed directly from an ordered index entry without fetching base pages.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CoveredColumn {
    Id,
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
    pub fn lossless(name: impl rtdb_value::error::Wording) -> Self {
        Self { name: name.worded(), fidelity: ColumnFidelity::Lossless }
    }

    pub fn lossy(name: impl rtdb_value::error::Wording) -> Self {
        Self { name: name.worded(), fidelity: ColumnFidelity::Lossy }
    }
}

/// Describes what an index section encodes so [`plan_index_coverage`] can soundly decide coverage.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexCoverageDescriptor {
    /// `true` iff every visible row version produces at most one exact entry (e.g., ordered row indexes).
    /// Must be `false` for multi-posting or partial indexes (`Text`, `Spatial`, `Vector`).
    pub row_exact: bool,
    /// `true` iff entries carry `VersionId` + `ValidSlice` in the key suffix and 8-byte expiry in payload tail.
    pub carries_valid_slices: bool,
    /// Whether the underlying table has declared valid time (`_valid_from`, `_valid_to`).
    pub table_has_valid_time: bool,
    /// Whether the underlying table has declared expiration (`_expires`).
    pub table_has_expires: bool,
    /// Partition columns encoded after `_key_prefix` in key order.
    pub partitions: Vec<IndexColumnDescriptor>,
    /// Key columns encoded after partitions in key order.
    pub key_columns: Vec<IndexColumnDescriptor>,
    /// The form that an entry holds the key columns in.
    pub key_form: KeyForm,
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
        let (one_a_row, keys) = keyed_columns(&projection.kind);
        let is_sql_rows = matches!(projection.kind, Kind::Ordered(Ordered::SqlRows { .. }));
        let mut describe = |names: &[String]| -> Vec<IndexColumnDescriptor> {
            names.iter().map(|name| IndexColumnDescriptor {
                name: name.clone(),
                // `SqlRows` keys hold values `rtdb_storage_encoding::index_key::split_ordered_field` does not decode;
                // mark as Lossy at the generic `rtdb-index` level unless explicitly described otherwise.
                fidelity: if is_sql_rows { ColumnFidelity::Lossy } else { fidelity(name.as_str()) },
            }).collect()
        };
        let partitions = describe(&projection.partitions);
        let key_columns = describe(keys);
        let filter_columns = describe(&projection.filters);
        Self {
            row_exact: step::is_exact(one_a_row, ordered_entry_layout(projection).is_some()),
            carries_valid_slices: carries_valid_slices(projection),
            table_has_valid_time,
            table_has_expires,
            partitions,
            key_columns,
            key_form: projection.key_form(),
            filter_columns,
            supports_zone_map: true,
        }
    }

    /// Resolves `column` to a lossless [`CoveredColumn`] if this index can reconstruct it exactly.
    pub fn resolve_covered(&self, column: &str) -> Option<CoveredColumn> {
        match column {
            COL_ID => Some(CoveredColumn::Id),
            COL_VALID_FROM | COL_VALID_TO => self.valid_endpoint(column),
            COL_EXPIRES => self.held_time(self.table_has_expires, CoveredColumn::Expires),
            COL_UNITS => None,
            declared => self.declared_column(declared),
        }
    }

    fn valid_endpoint(&self, column: &str) -> Option<CoveredColumn> {
        let endpoint = if column == COL_VALID_FROM { CoveredColumn::ValidFrom } else { CoveredColumn::ValidTo };
        self.held_time(self.table_has_valid_time, endpoint)
    }

    fn held_time(&self, declared: bool, column: CoveredColumn) -> Option<CoveredColumn> {
        step::holds_time(declared, self.carries_valid_slices).then_some(column)
    }

    fn declared_column(&self, column: &str) -> Option<CoveredColumn> {
        let place = |columns: &[IndexColumnDescriptor]| {
            columns.iter().position(|held| step::gives_back(held.name == column, held.fidelity.is_lossless()))
        };
        let held = step::first_held(place(&self.partitions), place(&self.key_columns), place(&self.filter_columns))?;
        let name = column.to_owned();
        Some(match held {
            Held::Partition(ordinal) => CoveredColumn::Partition { name, ordinal },
            Held::Key(ordinal) => CoveredColumn::Key { name, ordinal },
            Held::Filter(ordinal) => CoveredColumn::Filter { name, ordinal },
        })
    }

    /// Returns every column that this index can evaluate losslessly on an entry.
    pub fn lossless_column_names(&self) -> BTreeSet<String> {
        [COL_ID, COL_VALID_FROM, COL_VALID_TO, COL_EXPIRES].into_iter()
            .chain(self.partitions.iter().chain(&self.key_columns).chain(&self.filter_columns).map(|column| column.name.as_str()))
            .filter(|name| self.resolve_covered(name).is_some()).map(str::to_owned).collect()
    }
}

/// Whether each row version has at most one entry, and the columns that key it.
fn keyed_columns(kind: &Kind) -> (bool, &[String]) {
    match kind {
        Kind::Ordered(
            Ordered::Rows { columns }
            | Ordered::SlicedRows { columns }
            | Ordered::SqlRows { columns }
            | Ordered::Total { group_by: columns }
            | Ordered::KeptTotal { group_by: columns }
            | Ordered::ExpiryFoldedTotal { group_by: columns, .. },
        ) => (true, columns.as_slice()),
        Kind::Text { .. } | Kind::SqlText { .. } | Kind::Spatial { .. } | Kind::Vector { .. } => (false, &[][..]),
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
    /// `true` iff unindexed live-tail mutations or staged overlays could shadow index entries.
    pub has_unindexed_live_tail_or_overlay: bool,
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
    let lossless = index.lossless_column_names();
    let residual_columns: BTreeSet<String> = request.residual_predicate_columns.difference(&lossless).cloned().collect();
    let covered = covered_output(index, &request.shape);
    let answers = entries_answer(needs(index, request, !residual_columns.is_empty(), covered.is_none()));
    match (step::route(asked(&request.shape), answers), covered) {
        (Route::Count, _) => IndexCoveragePlan::IndexOnlyCount,
        (Route::Exists, _) => IndexCoveragePlan::IndexOnlyExists,
        (Route::Project, Some(covered_columns)) => IndexCoveragePlan::IndexOnlyProject { covered_columns },
        (Route::Project, None) | (Route::Fetch, _) => late_materialize(index, request, &lossless, residual_columns),
    }
}

fn asked(shape: &CoverageQueryShape) -> Asked {
    match shape {
        CoverageQueryShape::Count => Asked::Count,
        CoverageQueryShape::Exists => Asked::Exists,
        CoverageQueryShape::Project { .. } => Asked::Rows,
    }
}

/// The output columns as the entries hold them. None where they lack one.
fn covered_output(index: &IndexCoverageDescriptor, shape: &CoverageQueryShape) -> Option<Vec<CoveredColumn>> {
    match shape {
        CoverageQueryShape::Count | CoverageQueryShape::Exists => Some(Vec::new()),
        CoverageQueryShape::Project { requested_columns } => {
            requested_columns.iter().map(|name| index.resolve_covered(name)).collect()
        }
    }
}

fn needs(index: &IndexCoverageDescriptor, request: &CoverageRequest, unheld_condition: bool, unheld_column: bool) -> Needs {
    Needs {
        one_entry_a_row: index.row_exact,
        // Temporal/expiring tables require sliced entries so expiry and valid-time slices are exact in the section.
        timed: step::is_timed(index.table_has_valid_time, index.table_has_expires),
        entries_are_timed: index.carries_valid_slices,
        unindexed_writes: request.has_unindexed_live_tail_or_overlay,
        hidden_visibility: request.requires_unindexed_visibility,
        units: request.requires_unindexed_erasure_units,
        unheld_condition,
        unheld_column,
        foreign_origin: step::lacks_origin(asked(&request.shape), request.requires_base_origin_metadata),
    }
}

fn late_materialize(
    index: &IndexCoverageDescriptor, request: &CoverageRequest, lossless: &BTreeSet<String>, residual_columns: BTreeSet<String>,
) -> IndexCoveragePlan {
    IndexCoveragePlan::LateMaterialize {
        index_filter: IndexFilterSpec {
            predicate_in_ranges: request.predicate_in_ranges,
            index_evaluable_columns: request.residual_predicate_columns.intersection(lossless).cloned().collect(),
            use_zone_map_pruning: index.supports_zone_map,
        },
        residual_columns,
        output_columns: match &request.shape {
            CoverageQueryShape::Count | CoverageQueryShape::Exists => BTreeSet::new(),
            CoverageQueryShape::Project { requested_columns } => requested_columns.iter().cloned().collect(),
        },
    }
}

/// Counters emitted by passive [`IndexCoverageExecutor`] operations for observability and testing.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IndexExecutionStats {
    pub sections_considered: usize,
    pub sections_pruned_zone_map: usize,
    pub entries_examined: usize,
    pub base_table_page_reads: usize,
}

/// Adds the summaries of `ranges`, without reading an entry.
fn count_summaries(
    read: &IndexRead<'_>, ranges: &[KeyRange], temporal: Option<(ValidSlice, i64)>,
) -> Result<(u64, ContributorDigest)> {
    let mut total = 0u64;
    let mut contributors = ContributorDigest::default();
    for range in ranges {
        let (rows, digest) = read.count(range, temporal);
        total = step::with_range(total, rows).map_err(count_refused)?;
        contributors = contributors.combine(digest);
    }
    Ok((total, contributors))
}

fn count_refused(fault: CountFault) -> Anomaly {
    Anomaly::from_code(crate::errors::CORRUPT_SECTION, match fault {
        CountFault::Range => "Index count is negative or overflows u64",
        CountFault::Total => "Index count overflows u64",
    })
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
            self.descriptor.key_form,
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
        index_predicate: impl FnMut(&DecodedOrderedEntry) -> bool,
    ) -> Result<(u64, ContributorDigest, IndexExecutionStats)> {
        let (considered, pruned) = read.zone_map_counts();
        let mut stats = IndexExecutionStats {
            sections_considered: considered,
            sections_pruned_zone_map: pruned,
            entries_examined: 0,
            base_table_page_reads: 0,
        };
        if predicate_in_ranges {
            let (total, contributors) = count_summaries(read, ranges, temporal)?;
            return Ok((total, contributors, stats));
        }

        let (total, contributors) = self.count_entries(read, ranges, temporal, &mut stats, index_predicate)?;
        Ok((total, contributors, stats))
    }

    fn count_entries(
        &self, read: &IndexRead<'_>, ranges: &[KeyRange], temporal: Option<(ValidSlice, i64)>,
        stats: &mut IndexExecutionStats, mut index_predicate: impl FnMut(&DecodedOrderedEntry) -> bool,
    ) -> Result<(u64, ContributorDigest)> {
        let mut total = 0u64;
        let mut contributors = ContributorDigest::default();
        let entries = ranges.iter().flat_map(|range| -> Box<dyn Iterator<Item = &SignedEntry> + '_> {
            match temporal {
                Some((window, now)) => Box::new(read.entries_valid_slices(range, ScanDirection::Forward, window, now)),
                None => Box::new(read.entries(range, ScanDirection::Forward)),
            }
        });
        for entry in entries {
            stats.entries_examined += 1;
            let decoded = self.decode(entry)?;
            let next = step::count_match(total, index_predicate(&decoded))
                .ok_or_else(|| count_refused(CountFault::Total))?;
            if next != total {
                total = next;
                contributors = contributors.combine(ContributorDigest::signed(entry));
            }
        }
        Ok((total, contributors))
    }
}

#[cfg(test)]
mod tests {
    use rtdb_storage_encoding::{index_key::{FieldValue, OrderedField, ordered_component, prefix_range}, zone_label::label_bit};
    use rtdb_storage_encoding::id::TableRef;

    use crate::{
        derive::{IndexTarget, ProjectableImage, derive_event, signed},
        projection::{Kind, Ordered, Projection, RowImage, VersionId},
        section::{EraseMask, IndexDelta, IndexRead, ScanDirection, Section, Sign, ValidSlice},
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
            key_form: Ordered::SlicedRows { columns: Vec::new() }.key_form(),
            filter_columns: Vec::new(),
            supports_zone_map: true,
        }
    }

    fn base_request(shape: CoverageQueryShape) -> CoverageRequest {
        CoverageRequest {
            shape,
            predicate_in_ranges: true,
            residual_predicate_columns: BTreeSet::new(),
            has_unindexed_live_tail_or_overlay: false,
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

        // 3. Unindexed live tail / overlay
        let mut overlay = base_request(CoverageQueryShape::Count);
        overlay.has_unindexed_live_tail_or_overlay = true;
        assert!(!plan_index_coverage(&index, &overlay).is_index_only());

        // 4. Unindexed scope label column
        let mut vis = base_request(CoverageQueryShape::Exists);
        vis.requires_unindexed_visibility = true;
        assert!(!plan_index_coverage(&index, &vis).is_index_only());

        // 5. Unindexed erasure units or `_units` column requested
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

        // 7. Non-indexed output column requested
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

        // 8. Non-row-exact index (e.g., Text/Spatial/Vector)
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
        let range = prefix_range(ordered_component(b"us"));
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
        let us_mask = Some(label_bit(&salt, b"us"));

        let read = IndexRead::new(&sections, 2, &mask).with_zone_maps(&zone_maps, us_mask, Some(window));
        assert_eq!(read.zone_map_counts(), (3, 1), "eu section pruned by SectionZoneMap");

        let descriptor = IndexCoverageDescriptor::from_projection(&projection, true, true, |_| ColumnFidelity::Lossless);
        let executor = IndexCoverageExecutor::new(&descriptor);
        let us_range = [prefix_range(ordered_component(b"us"))];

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
    }
}
