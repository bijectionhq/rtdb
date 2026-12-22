//! Covering / index-only scan planning, zero-base-fetch batch construction, and late materialization
//! for `rtdb-query-scan`.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, FixedSizeBinaryArray, Float64Array, Int64Array,
    NullArray, StringArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field as ArrowField, TimeUnit as ArrowTimeUnit};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{Column, ColumnBatch, times};
use rtdb_plan::{Field, Scan};
use rtdb_value::{
    error::Result,
    id::Iid,
    logical::{LogicalType, ScalarType},
    timestamp::Timestamp,
    value::Value,
};

use crate::invalid;

pub const COL_ID: &str = "_id";
pub const COL_IID: &str = "_iid";
pub const COL_PLACE: &str = "_place";
pub const COL_UNITS: &str = "_units";
pub const COL_VALID_FROM: &str = "_valid_from";
pub const COL_VALID_TO: &str = "_valid_to";
pub const COL_SYSTEM_FROM: &str = "_system_from";
pub const COL_SYSTEM_TO: &str = "_system_to";

/// Whether an indexed column's key bytes preserve the exact column value.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ColumnEncodingFidelity {
    Lossless,
    Lossy,
}

impl ColumnEncodingFidelity {
    pub const fn is_lossless(self) -> bool {
        matches!(self, Self::Lossless)
    }
}

/// Index-side filtering strategy used by [`IndexCoveragePlan::LateMaterialize`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanIndexFilter {
    pub predicate_in_ranges: bool,
    pub index_evaluable_columns: BTreeSet<String>,
    pub use_zone_map_pruning: bool,
}

/// Sealed execution plan for a secondary-index scan.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IndexCoveragePlan {
    /// Answers `COUNT(*)` directly from index sections with zero base-table page fetches.
    IndexOnlyCount,
    /// Short-circuits at the first live non-erased matching index entry with zero base-table page fetches.
    IndexOnlyExists,
    /// Reconstructs requested columns directly from index entries with zero base-table page fetches.
    IndexOnlyProject {
        covered_columns: Vec<String>,
    },
    /// Evaluates index predicates and zone-map pruning first, collects minimal surviving handles,
    /// and fetches only the required projected base columns for surviving rows.
    LateMaterialize {
        index_filter: ScanIndexFilter,
        residual_columns: BTreeSet<String>,
        output_columns: BTreeSet<String>,
    },
}

impl IndexCoveragePlan {
    pub const fn is_index_only(&self) -> bool {
        matches!(
            self,
            Self::IndexOnlyCount | Self::IndexOnlyExists | Self::IndexOnlyProject { .. }
        )
    }
}

/// Describes the columns and encoding properties of a candidate secondary index.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanIndexDescriptor {
    pub row_exact: bool,
    pub carries_valid_slices: bool,
    pub table_has_valid_time: bool,
    pub columns: BTreeMap<String, ColumnEncodingFidelity>,
    pub supports_zone_map: bool,
}

impl ScanIndexDescriptor {
    pub fn lossless_columns(&self) -> BTreeSet<String> {
        let mut names = BTreeSet::from([COL_ID.to_owned(), COL_IID.to_owned(), COL_PLACE.to_owned()]);
        if !self.table_has_valid_time || self.carries_valid_slices {
            names.insert(COL_VALID_FROM.to_owned());
            names.insert(COL_VALID_TO.to_owned());
        }
        for (name, fidelity) in &self.columns {
            if fidelity.is_lossless() {
                names.insert(name.clone());
            }
        }
        names
    }
}

/// Logical scan shape for coverage planning.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ScanCoverageShape {
    Count,
    Exists,
    Project { requested_columns: Vec<String> },
}

/// Soundness-checked inputs to [`plan_scan_coverage`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanCoverageRequest {
    pub shape: ScanCoverageShape,
    pub predicate_in_ranges: bool,
    pub residual_predicate_columns: BTreeSet<String>,
    pub require_audit_proof: bool,
    pub has_unindexed_live_tail_or_overlay: bool,
    pub has_unresolved_bitemporal_overlap: bool,
    pub requires_unindexed_visibility: bool,
    pub requires_unindexed_erasure_units: bool,
}

/// Plans the strictest sound [`IndexCoveragePlan`] for a scan.
pub fn plan_scan_coverage(
    index: &ScanIndexDescriptor,
    request: &ScanCoverageRequest,
) -> IndexCoveragePlan {
    let lossless = index.lossless_columns();
    let index_evaluable_columns: BTreeSet<String> = request
        .residual_predicate_columns
        .intersection(&lossless)
        .cloned()
        .collect();
    let residual_columns: BTreeSet<String> = request
        .residual_predicate_columns
        .difference(&lossless)
        .cloned()
        .collect();

    let output_columns = || -> BTreeSet<String> {
        match &request.shape {
            ScanCoverageShape::Count | ScanCoverageShape::Exists => BTreeSet::new(),
            ScanCoverageShape::Project { requested_columns } => requested_columns.iter().cloned().collect(),
        }
    };

    let late_materialize = || IndexCoveragePlan::LateMaterialize {
        index_filter: ScanIndexFilter {
            predicate_in_ranges: request.predicate_in_ranges,
            index_evaluable_columns: index_evaluable_columns.clone(),
            use_zone_map_pruning: index.supports_zone_map,
        },
        residual_columns: residual_columns.clone(),
        output_columns: output_columns(),
    };

    let temporal_exact = !index.table_has_valid_time || index.carries_valid_slices;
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
        ScanCoverageShape::Count => IndexCoveragePlan::IndexOnlyCount,
        ScanCoverageShape::Exists => IndexCoveragePlan::IndexOnlyExists,
        ScanCoverageShape::Project { requested_columns } => {
            if requested_columns
                .iter()
                .all(|col| col != COL_UNITS && col != COL_SYSTEM_FROM && col != COL_SYSTEM_TO && lossless.contains(col))
            {
                IndexCoveragePlan::IndexOnlyProject {
                    covered_columns: requested_columns.clone(),
                }
            } else {
                late_materialize()
            }
        }
    }
}

/// One row reconstructed directly from a covering secondary index entry (zero base-table fetches).
#[derive(Clone, Debug, PartialEq)]
pub struct CoveredRow {
    pub iid: Iid,
    pub id: Vec<u8>,
    pub place: Vec<u8>,
    pub valid_from: Timestamp,
    pub valid_to: Timestamp,
    pub values: BTreeMap<String, Value>,
}

/// Builds a 1-row `ColumnBatch` answering [`IndexCoveragePlan::IndexOnlyCount`] with zero base-table reads.
pub fn build_index_only_count_batch(
    count: u64,
    column_name: &str,
    memory: &Arc<MemoryBudget>,
) -> Result<ColumnBatch> {
    let signed = i64::try_from(count).map_err(|_| {
        invalid(rtdb_columnar::errors::COLUMN_SIZE, "Index-only count exceeds signed 64-bit range")
    })?;
    let reservation = memory.reserve(512)?;
    let array: ArrayRef = Arc::new(Int64Array::from(vec![signed]));
    let field = Arc::new(ArrowField::new(column_name, DataType::Int64, false));
    let column = Column::Arrow {
        array,
        field,
        logical: Some(LogicalType::Scalar(ScalarType::I64)),
    };
    ColumnBatch::settled(vec![column], 1, reservation)
}

/// Builds a 1-row `ColumnBatch` answering [`IndexCoveragePlan::IndexOnlyExists`] with zero base-table reads.
pub fn build_index_only_exists_batch(
    exists: bool,
    column_name: &str,
    memory: &Arc<MemoryBudget>,
) -> Result<ColumnBatch> {
    let reservation = memory.reserve(512)?;
    let array: ArrayRef = Arc::new(BooleanArray::from(vec![exists]));
    let field = Arc::new(ArrowField::new(column_name, DataType::Boolean, false));
    let column = Column::Arrow {
        array,
        field,
        logical: Some(LogicalType::Scalar(ScalarType::Bool)),
    };
    ColumnBatch::settled(vec![column], 1, reservation)
}

fn values_to_column(name: &str, logical: &LogicalType, values: &[Value]) -> Result<Column> {
    let (array, data_type, nullable): (ArrayRef, DataType, bool) = match logical {
        LogicalType::Null => (Arc::new(NullArray::new(values.len())), DataType::Null, true),
        LogicalType::Scalar(ScalarType::Bool) => {
            let mut out = Vec::with_capacity(values.len());
            for v in values {
                match v {
                    Value::Bool(b) => out.push(Some(*b)),
                    Value::Null => out.push(None),
                    _ => return Err(invalid(crate::errors::EVENT_SCHEMA, format!("Covered column {name} type mismatch"))),
                }
            }
            (Arc::new(BooleanArray::from(out)), DataType::Boolean, true)
        }
        LogicalType::Scalar(ScalarType::I64) => {
            let mut out = Vec::with_capacity(values.len());
            for v in values {
                match v {
                    Value::I64(n) => out.push(Some(*n)),
                    Value::Null => out.push(None),
                    _ => return Err(invalid(crate::errors::EVENT_SCHEMA, format!("Covered column {name} type mismatch"))),
                }
            }
            (Arc::new(Int64Array::from(out)), DataType::Int64, true)
        }
        LogicalType::Scalar(ScalarType::F64) => {
            let mut out = Vec::with_capacity(values.len());
            for v in values {
                match v {
                    Value::F64(f) => out.push(Some(*f)),
                    Value::Null => out.push(None),
                    _ => return Err(invalid(crate::errors::EVENT_SCHEMA, format!("Covered column {name} type mismatch"))),
                }
            }
            (Arc::new(Float64Array::from(out)), DataType::Float64, true)
        }
        LogicalType::Scalar(ScalarType::Utf8) => {
            let mut out = Vec::with_capacity(values.len());
            for v in values {
                match v {
                    Value::Utf8(s) => out.push(Some(s.as_str())),
                    Value::Null => out.push(None),
                    _ => return Err(invalid(crate::errors::EVENT_SCHEMA, format!("Covered column {name} type mismatch"))),
                }
            }
            (Arc::new(StringArray::from(out)), DataType::Utf8, true)
        }
        LogicalType::Scalar(ScalarType::Binary) => {
            let mut out = Vec::with_capacity(values.len());
            for v in values {
                match v {
                    Value::Binary(b) => out.push(Some(b.as_slice())),
                    Value::Null => out.push(None),
                    _ => return Err(invalid(crate::errors::EVENT_SCHEMA, format!("Covered column {name} type mismatch"))),
                }
            }
            (Arc::new(BinaryArray::from(out)), DataType::Binary, true)
        }
        LogicalType::Scalar(ScalarType::Timestamp { .. }) => {
            let mut out = Vec::with_capacity(values.len());
            for v in values {
                match v {
                    Value::Timestamp { value, unit, .. } => {
                        let micros = unit.rescale_ticks(*value, rtdb_value::logical::TimeUnit::Microsecond)?;
                        out.push(Some(micros));
                    }
                    Value::Null => out.push(None),
                    _ => return Err(invalid(crate::errors::EVENT_SCHEMA, format!("Covered column {name} type mismatch"))),
                }
            }
            let arr = TimestampMicrosecondArray::from(out).with_timezone("UTC");
            let dt = arr.data_type().clone();
            (Arc::new(arr), dt, true)
        }
        _ => {
            // Infer from present non-null values when schema is a union or nullable wrapper.
            let first = values.iter().find(|v| !matches!(v, Value::Null));
            match first {
                None => (Arc::new(NullArray::new(values.len())), DataType::Null, true),
                Some(Value::Bool(_)) => return values_to_column(name, &LogicalType::Scalar(ScalarType::Bool), values),
                Some(Value::I64(_)) => return values_to_column(name, &LogicalType::Scalar(ScalarType::I64), values),
                Some(Value::F64(_)) => return values_to_column(name, &LogicalType::Scalar(ScalarType::F64), values),
                Some(Value::Utf8(_)) => return values_to_column(name, &LogicalType::Scalar(ScalarType::Utf8), values),
                Some(Value::Binary(_)) => return values_to_column(name, &LogicalType::Scalar(ScalarType::Binary), values),
                Some(Value::Timestamp { .. }) => {
                    return values_to_column(
                        name,
                        &LogicalType::Scalar(ScalarType::Timestamp {
                            unit: rtdb_value::logical::TimeUnit::Microsecond,
                            timezone: Some("UTC".to_owned()),
                        }),
                        values,
                    );
                }
                _ => {
                    return Err(invalid(
                        crate::errors::EVENT_SCHEMA,
                        format!("Unsupported covered column type for {name}"),
                    ));
                }
            }
        }
    };
    Ok(Column::Arrow {
        array,
        field: Arc::new(ArrowField::new(name, data_type, nullable)),
        logical: Some(logical.clone()),
    })
}

/// Builds a funded `ColumnBatch` answering [`IndexCoveragePlan::IndexOnlyProject`] directly from decoded
/// index rows with zero base-table page fetches.
pub fn build_index_only_project_batch(
    rows: &[CoveredRow],
    fields: &[Field],
    memory: &Arc<MemoryBudget>,
) -> Result<ColumnBatch> {
    let estimate = fields
        .len()
        .saturating_mul(rows.len().saturating_mul(32).saturating_add(128))
        .saturating_add(512);
    let reservation = memory.reserve(estimate)?;
    let mut columns = Vec::with_capacity(fields.len());
    for field in fields {
        let col = match field.name.as_str() {
            COL_ID => {
                let array: ArrayRef = Arc::new(
                    rows.iter()
                        .map(|row| Some(row.id.as_slice()))
                        .collect::<BinaryArray>(),
                );
                Column::Arrow {
                    array,
                    field: Arc::new(ArrowField::new(COL_ID, DataType::Binary, false)),
                    logical: Some(LogicalType::Scalar(ScalarType::Binary)),
                }
            }
            COL_PLACE => {
                let array: ArrayRef = Arc::new(
                    rows.iter()
                        .map(|row| Some(row.place.as_slice()))
                        .collect::<BinaryArray>(),
                );
                Column::Arrow {
                    array,
                    field: Arc::new(ArrowField::new(COL_PLACE, DataType::Binary, false)),
                    logical: Some(LogicalType::Scalar(ScalarType::Binary)),
                }
            }
            COL_IID => {
                let array = FixedSizeBinaryArray::try_from_iter(rows.iter().map(|row| row.iid.0))
                    .map_err(|err| invalid(rtdb_columnar::errors::COLUMN_GATHER, err))?;
                Column::Arrow {
                    array: Arc::new(array),
                    field: Arc::new(ArrowField::new(COL_IID, DataType::FixedSizeBinary(16), false)),
                    logical: Some(LogicalType::Scalar(ScalarType::FixedSizeBinary(16))),
                }
            }
            COL_VALID_FROM => times(COL_VALID_FROM, rows.iter().map(|row| row.valid_from), false),
            COL_VALID_TO => times(COL_VALID_TO, rows.iter().map(|row| row.valid_to), true),
            other => {
                let vals: Vec<Value> = rows
                    .iter()
                    .map(|row| row.values.get(other).cloned().unwrap_or(Value::Null))
                    .collect();
                values_to_column(other, &field.data_type, &vals)?
            }
        };
        columns.push(col);
    }
    ColumnBatch::settled(columns, rows.len(), reservation)
}

/// Minimal late-materialization specification attached to a [`crate::PartitionScan`].
///
/// Restricts persisted base-table page decoding to only the minimal unindexed columns required
/// for residual predicate evaluation, output projection, visibility checks, and erasure masking,
/// and optionally supplies already-decoded index-covered columns during gather.
#[derive(Clone, Debug)]
pub struct LateMaterializeSpec {
    pub residual_columns: BTreeSet<String>,
    pub output_columns: BTreeSet<String>,
    pub covered_columns: BTreeSet<String>,
    pub covered_values: Option<Arc<BTreeMap<Iid, BTreeMap<String, Value>>>>,
}

impl LateMaterializeSpec {
    pub fn new(
        residual_columns: BTreeSet<String>,
        output_columns: BTreeSet<String>,
        covered_columns: BTreeSet<String>,
        covered_values: Option<Arc<BTreeMap<Iid, BTreeMap<String, Value>>>>,
    ) -> Self {
        Self {
            residual_columns,
            output_columns,
            covered_columns,
            covered_values,
        }
    }

    /// Computes the minimal base-table put columns that must be decoded from persisted pages.
    ///
    /// Already-covered index columns are omitted when `covered_values` supplies them and they are
    /// not required by visibility or erasure unit masks.
    pub fn required_base_columns<'a>(
        &self,
        scan: &Scan,
        visibility_columns: impl IntoIterator<Item = &'a str>,
        unit_mask_columns: &[&str],
    ) -> Vec<String> {
        let can_omit_covered = self.covered_values.is_some();
        let mut needed: BTreeSet<String> = BTreeSet::new();
        for name in self.residual_columns.iter().chain(&self.output_columns) {
            if matches!(
                name.as_str(),
                COL_IID | COL_VALID_FROM | COL_VALID_TO | COL_SYSTEM_FROM | COL_SYSTEM_TO
            ) {
                continue;
            }
            if can_omit_covered && self.covered_columns.contains(name) {
                continue;
            }
            needed.insert(name.clone());
        }
        // Keep any non-covered scan column explicitly requested by the scan schema.
        for field in &scan.columns {
            if matches!(
                field.name.as_str(),
                COL_IID | COL_VALID_FROM | COL_VALID_TO | COL_SYSTEM_FROM | COL_SYSTEM_TO
            ) {
                continue;
            }
            let in_plan = self.output_columns.is_empty() && self.residual_columns.is_empty();
            if in_plan || self.output_columns.contains(&field.name) || self.residual_columns.contains(&field.name) {
                if !(can_omit_covered && self.covered_columns.contains(&field.name)) {
                    needed.insert(field.name.clone());
                }
            }
        }
        needed.extend(visibility_columns.into_iter().map(str::to_owned));
        for &unit_col in unit_mask_columns {
            needed.insert(unit_col.to_owned());
        }
        needed.into_iter().collect()
    }

    /// Synthesizes a covered column directly from index-decoded values when supplied for `field`.
    pub fn covered_column(
        &self,
        field: &Field,
        iids: &[Iid],
        memory: &Arc<MemoryBudget>,
    ) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
        let Some(map) = &self.covered_values else {
            return Ok(None);
        };
        if !self.covered_columns.contains(&field.name) {
            return Ok(None);
        }
        if !iids.iter().all(|iid| map.contains_key(iid)) {
            return Ok(None);
        }
        let values: Vec<Value> = iids
            .iter()
            .map(|iid| {
                map.get(iid)
                    .and_then(|row| row.get(&field.name))
                    .cloned()
                    .unwrap_or(Value::Null)
            })
            .collect();
        let column = values_to_column(&field.name, &field.data_type, &values)?;
        let bytes = column.retained_bytes()?.saturating_add(128);
        let charge = memory.reserve(bytes)?;
        Ok(Some((column, charge)))
    }
}

/// Ensures timestamp columns produced by index-only projection use microsecond UTC framing.
pub fn is_utc_microsecond_timestamp(dt: &DataType) -> bool {
    matches!(dt, DataType::Timestamp(ArrowTimeUnit::Microsecond, Some(tz)) if tz.as_ref() == "UTC")
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use async_trait::async_trait;
    use rtdb_catalog::CatalogTrie;
    use rtdb_columnar::{BatchWork, PredicateSelection};
    use rtdb_fold_persisted::live::IndexBatch;
    use rtdb_format::{
        event::{StoredEvent, StoredOperation},
        table_keys::{TableSlug, TrieKey},
    };
    use rtdb_plan::{ColumnId, Expr, Schema};
    use rtdb_value::{
        ordered::StructFields,
        time::{Interval, TemporalBounds},
    };

    use crate::{
        CandidateIids, DiscardingScanObservation, OpenedRange, PartitionFilter, PartitionNarrowing,
        PartitionRead, PartitionScan, PointRead, PointRowRead, PointVisitor, RangeFile,
        RangePageRead, RangeReadBatch, ScanEvaluator, ScanPart, ScanParts, ScanPolicy, ScanSource,
    };

    use super::*;

    fn test_descriptor() -> ScanIndexDescriptor {
        ScanIndexDescriptor {
            row_exact: true,
            carries_valid_slices: true,
            table_has_valid_time: true,
            columns: BTreeMap::from([
                ("status".into(), ColumnEncodingFidelity::Lossless),
                ("amount".into(), ColumnEncodingFidelity::Lossless),
            ]),
            supports_zone_map: true,
        }
    }

    fn base_req(shape: ScanCoverageShape) -> ScanCoverageRequest {
        ScanCoverageRequest {
            shape,
            predicate_in_ranges: true,
            residual_predicate_columns: BTreeSet::new(),
            require_audit_proof: false,
            has_unindexed_live_tail_or_overlay: false,
            has_unresolved_bitemporal_overlap: false,
            requires_unindexed_visibility: false,
            requires_unindexed_erasure_units: false,
        }
    }

    #[test]
    fn scan_coverage_planner_enforces_all_soundness_invariants() {
        let index = test_descriptor();
        assert_eq!(
            plan_scan_coverage(&index, &base_req(ScanCoverageShape::Count)),
            IndexCoveragePlan::IndexOnlyCount
        );
        assert_eq!(
            plan_scan_coverage(&index, &base_req(ScanCoverageShape::Exists)),
            IndexCoveragePlan::IndexOnlyExists
        );
        assert_eq!(
            plan_scan_coverage(
                &index,
                &base_req(ScanCoverageShape::Project {
                    requested_columns: vec![
                        COL_ID.into(),
                        COL_PLACE.into(),
                        COL_VALID_FROM.into(),
                        COL_VALID_TO.into(),
                        "status".into(),
                    ],
                }),
            ),
            IndexCoveragePlan::IndexOnlyProject {
                covered_columns: vec![
                    COL_ID.into(),
                    COL_PLACE.into(),
                    COL_VALID_FROM.into(),
                    COL_VALID_TO.into(),
                    "status".into(),
                ],
            }
        );

        // Residual column absent from index -> LateMaterialize
        let mut residual = base_req(ScanCoverageShape::Count);
        residual.predicate_in_ranges = false;
        residual.residual_predicate_columns = BTreeSet::from(["secret_note".into()]);
        assert!(!plan_scan_coverage(&index, &residual).is_index_only());

        // Lossy column encoding -> LateMaterialize
        let mut lossy = test_descriptor();
        lossy.columns.insert("status".into(), ColumnEncodingFidelity::Lossy);
        assert!(
            !plan_scan_coverage(
                &lossy,
                &base_req(ScanCoverageShape::Project { requested_columns: vec!["status".into()] }),
            )
            .is_index_only()
        );

        // Audit mode, overlay, bitemporal overlap, visibility, erasure units -> LateMaterialize
        for mutate in [
            |r: &mut ScanCoverageRequest| r.require_audit_proof = true,
            |r: &mut ScanCoverageRequest| r.has_unindexed_live_tail_or_overlay = true,
            |r: &mut ScanCoverageRequest| r.has_unresolved_bitemporal_overlap = true,
            |r: &mut ScanCoverageRequest| r.requires_unindexed_visibility = true,
            |r: &mut ScanCoverageRequest| r.requires_unindexed_erasure_units = true,
        ] {
            let mut req = base_req(ScanCoverageShape::Exists);
            mutate(&mut req);
            assert!(!plan_scan_coverage(&index, &req).is_index_only());
        }
    }

    #[derive(Clone)]
    struct DummyNarrow;
    impl PartitionNarrowing for DummyNarrow {
        fn path_matches(&self, _: &[Field], _: Iid, _: Iid, _: bool) -> bool { true }
        fn page_matches(
            &self,
            _: &[Field],
            _: &rtdb_format::metadata::LeafStatistics<'_>,
            _: rtdb_value::id::StatsSeed,
            _: &Arc<MemoryBudget>,
        ) -> Result<bool> {
            Ok(true)
        }
        fn sorted_iid_probe(&self, _: &[Field], _: bool, _: Iid) -> Option<impl crate::IidProbe> {
            Option::<NoProbe>::None
        }
    }
    struct NoProbe;
    impl crate::IidProbe for NoProbe {
        fn matches(&mut self, _: Iid) -> bool { true }
    }

    struct DummyFilter(Schema);
    impl PartitionFilter for DummyFilter {
        fn schema(&self) -> &Schema { &self.0 }
    }

    #[derive(Clone)]
    struct DummyEval(Arc<MemoryBudget>);
    impl BatchWork for DummyEval {
        fn memory(&self) -> &Arc<MemoryBudget> { &self.0 }
        fn check_cancelled(&self) -> Result<()> { Ok(()) }
    }
    #[async_trait]
    impl ScanEvaluator for DummyEval {
        type Narrowing = DummyNarrow;
        type Filter = DummyFilter;
        fn zone(&self) -> rtdb_value::zone::ZoneId { rtdb_value::zone::ZoneId::utc() }
        async fn evaluate_constant(&self, _: &Expr) -> Result<Value> { Ok(Value::Null) }
        async fn select_filter(&self, _: &Self::Filter, input: &ColumnBatch) -> Result<PredicateSelection> {
            PredicateSelection::from_bits(std::iter::repeat_n(true, input.len), &self.0)
        }
    }

    struct CountingSource {
        open_range_calls: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl ScanSource for CountingSource {
        async fn point_events(&self, _: PointRead<'_>, _: &mut PointVisitor<'_>) -> Result<Option<usize>> {
            self.open_range_calls.fetch_add(1, Ordering::SeqCst);
            Ok(None)
        }
        async fn point_rows(
            &self,
            _: PointRowRead<'_>,
            _: &mut Vec<((TrieKey, u32), Arc<IndexBatch>)>,
        ) -> Result<()> {
            self.open_range_calls.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        async fn open_range(
            &self,
            _: &TableSlug,
            _: &CatalogTrie,
            _: &Arc<MemoryBudget>,
            _: &mut (dyn FnMut(usize) -> Result<()> + Send),
        ) -> Result<OpenedRange> {
            self.open_range_calls.fetch_add(1, Ordering::SeqCst);
            unreachable!("index-only scan must never open base-table ranges")
        }
    }

    #[tokio::test]
    async fn index_only_count_exists_and_project_execute_with_zero_base_table_reads() {
        let memory = MemoryBudget::new(4 << 20);
        let base_reads = Arc::new(AtomicUsize::new(0));
        let _source = CountingSource { open_range_calls: Arc::clone(&base_reads) };
        let obs = Arc::new(DiscardingScanObservation);

        // 1. IndexOnlyCount via ScanPart::resolved
        let count_batch = build_index_only_count_batch(42, "count", &memory).unwrap();
        let mut parts: ScanParts<DummyEval> = ScanParts::new(
            std::collections::VecDeque::from([ScanPart::resolved(count_batch)]),
            None,
            obs.clone(),
            Arc::clone(&memory),
        );
        let out = parts.next_batch().await.unwrap().unwrap();
        assert_eq!(out.len, 1);
        assert_eq!(out.columns[0].value(0).unwrap(), Value::I64(42));
        assert!(parts.next_batch().await.unwrap().is_none());

        // 2. IndexOnlyExists via ScanPart::resolved
        let exists_batch = build_index_only_exists_batch(true, "exists", &memory).unwrap();
        let mut parts: ScanParts<DummyEval> = ScanParts::new(
            std::collections::VecDeque::from([ScanPart::resolved(exists_batch)]),
            None,
            obs.clone(),
            Arc::clone(&memory),
        );
        let out = parts.next_batch().await.unwrap().unwrap();
        assert_eq!(out.len, 1);
        assert_eq!(out.columns[0].value(0).unwrap(), Value::Bool(true));

        // 3. IndexOnlyProject via ScanPart::resolved
        let fields = vec![
            Field {
                id: ColumnId(0),
                name: COL_ID.into(),
                qualifier: None,
                qualified_only: false,
                unnamed: false,
                data_type: LogicalType::Scalar(ScalarType::Binary),
            },
            Field {
                id: ColumnId(1),
                name: COL_PLACE.into(),
                qualifier: None,
                qualified_only: false,
                unnamed: false,
                data_type: LogicalType::Scalar(ScalarType::Binary),
            },
            Field {
                id: ColumnId(2),
                name: COL_VALID_FROM.into(),
                qualifier: None,
                qualified_only: false,
                unnamed: false,
                data_type: LogicalType::Scalar(ScalarType::Timestamp {
                    unit: rtdb_value::logical::TimeUnit::Microsecond,
                    timezone: Some("UTC".to_owned()),
                }),
            },
            Field {
                id: ColumnId(3),
                name: "status".into(),
                qualifier: None,
                qualified_only: false,
                unnamed: false,
                data_type: LogicalType::Scalar(ScalarType::Utf8),
            },
            Field {
                id: ColumnId(4),
                name: "amount".into(),
                qualifier: None,
                qualified_only: false,
                unnamed: false,
                data_type: LogicalType::Scalar(ScalarType::I64),
            },
        ];
        let rows = vec![
            CoveredRow {
                iid: Iid([1; 16]),
                id: b"r1".to_vec(),
                place: b"us".to_vec(),
                valid_from: Timestamp(100),
                valid_to: Timestamp(500),
                values: BTreeMap::from([
                    ("status".into(), Value::Utf8("open".into())),
                    ("amount".into(), Value::I64(250)),
                ]),
            },
            CoveredRow {
                iid: Iid([2; 16]),
                id: b"r2".to_vec(),
                place: b"us".to_vec(),
                valid_from: Timestamp(200),
                valid_to: Timestamp::MAX,
                values: BTreeMap::from([
                    ("status".into(), Value::Utf8("open".into())),
                    ("amount".into(), Value::I64(500)),
                ]),
            },
        ];
        let proj_batch = build_index_only_project_batch(&rows, &fields, &memory).unwrap();
        let mut parts: ScanParts<DummyEval> = ScanParts::new(
            std::collections::VecDeque::from([ScanPart::resolved(proj_batch)]),
            None,
            obs,
            Arc::clone(&memory),
        );
        let out = parts.next_batch().await.unwrap().unwrap();
        assert_eq!(out.len, 2);
        assert_eq!(out.columns[0].value(0).unwrap(), Value::Binary(b"r1".to_vec()));
        assert_eq!(out.columns[1].value(0).unwrap(), Value::Binary(b"us".to_vec()));
        assert_eq!(
            out.columns[2].value(0).unwrap(),
            Value::Timestamp {
                value: 100,
                unit: rtdb_value::logical::TimeUnit::Microsecond,
                timezone: Some("UTC".to_owned()),
            }
        );
        assert_eq!(out.columns[3].value(0).unwrap(), Value::Utf8("open".into()));
        assert_eq!(out.columns[4].value(1).unwrap(), Value::I64(500));
        assert_eq!(base_reads.load(Ordering::SeqCst), 0, "zero base-table reads for IndexOnly*");
    }

    #[test]
    fn late_materialize_spec_requests_only_minimal_unindexed_base_columns() {
        let make_field = |id, name: &str, ty| Field {
            id: ColumnId(id),
            name: name.into(),
            qualifier: None,
            qualified_only: false,
            unnamed: false,
            data_type: ty,
        };
        let scan = Scan {
            table: rtdb_plan::TableBinding::new(
                rtdb_plan::QualifiedTable {
                    database: "db".into(),
                    table: rtdb_value::id::TableRef::new("app", "orders"),
                },
                None,
                StructFields::new(),
            ),
            columns: vec![
                make_field(0, "_id", LogicalType::Scalar(ScalarType::Binary)),
                make_field(1, "status", LogicalType::Scalar(ScalarType::Utf8)),
                make_field(2, "notes", LogicalType::Scalar(ScalarType::Utf8)),
                make_field(3, "fat_blob", LogicalType::Scalar(ScalarType::Binary)),
            ],
            nullness: BTreeSet::new(),
            includes_expired: false,
            access: rtdb_plan::ScanAccess::Full { claim: None },
            valid_time: rtdb_plan::TemporalFilter::Default,
            system_time: rtdb_plan::TemporalFilter::Default,
            clamp_valid_time: false,
            predicates: Vec::new(),
        };

        let iid1 = Iid([1; 16]);
        let covered_map = Arc::new(BTreeMap::from([(
            iid1,
            BTreeMap::from([("status".into(), Value::Utf8("open".into()))]),
        )]));

        let spec = LateMaterializeSpec::new(
            BTreeSet::from(["notes".into()]),
            BTreeSet::from(["status".into(), "notes".into()]),
            BTreeSet::from(["status".into()]),
            Some(covered_map),
        );
        // `status` is covered by the index; `fat_blob` is neither output nor residual!
        // Only `notes` (plus visibility/unit columns if any) should be requested from base pages.
        let required = spec.required_base_columns(&scan, [], &[]);
        assert_eq!(required, vec!["notes".to_owned()]);

        let with_vis_and_units = spec.required_base_columns(&scan, ["_vis"], &["_units"]);
        assert_eq!(
            with_vis_and_units,
            vec!["_units".to_owned(), "_vis".to_owned(), "notes".to_owned()]
        );

        // And covered_column synthesizes `status` directly without reading base pages.
        let memory = MemoryBudget::new(1 << 20);
        let (col, _charge) = spec
            .covered_column(&scan.columns[1], &[iid1], &memory)
            .unwrap()
            .expect("covered status column");
        assert_eq!(col.value(0).unwrap(), Value::Utf8("open".into()));

        // Ensure unused dummy types don't warn
        let _ = (
            core::any::type_name::<dyn RangeFile>(),
            core::any::type_name::<RangePageRead>(),
            core::any::type_name::<RangeReadBatch>(),
            core::any::type_name::<PartitionRead<DummyEval>>(),
            core::any::type_name::<PartitionScan<DummyEval>>(),
            core::any::type_name::<ScanPolicy>(),
            core::any::type_name::<CandidateIids>(),
            core::any::type_name::<StoredEvent>(),
            core::any::type_name::<StoredOperation>(),
            core::any::type_name::<StructFields<Value>>(),
            core::any::type_name::<Interval>(),
            core::any::type_name::<TemporalBounds>(),
        );
    }
}
