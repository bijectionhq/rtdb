//! Unified native RTDB exact ranked state, indexed seeding, incremental maintenance,
//! and refill protocol across all five exact ranked families:
//!
//! * `Spatial` (`Within`, `Intersects`, `Near`, `NearGeometry`, `Knn`)
//! * `Vector` (explicitly exact cosine distance, `Nearness::Exact` / `recall == 1.0`)
//! * `Text` (exact pattern-free BM25 under `Exact` or `PublishedEpoch` corpus statistics)
//! * `Fused` (exact weighted RRF over `2..=32` exact vector, text or spatial distance legs)
//! * `Joined` (partner-aware exact ranked join guard over a left exact ranked state)
//!
//! Seeding and refill operate exclusively over native RTDB indexed queries (`Shape::Spatial`,
//! `Shape::Vector`, `Shape::Text`, and `Shape::Describe` for joined partner schema binding) at
//! one held consistent cut, projecting only the minimal columns required by output, predicates,
//! scoring, vector ceilings, and join keys — never scanning base tables with `Shape::Rows` /
//! `Projection::All` and imposing no artificial row-count cliff.

use rtdb_typed_model::{
    filter::{
        check_order, collect_filter_fields, Column, Filter, Keyset, OrderKey, Predicate, SpatialTests, ValidSelect,
    },
    index_projection::projection as index_projection_of,
    maintained::{text_top_k::TextCorpusMode, top_k::RankedIndexVersion},
    model::{
        ColumnType, F32, F64, MAX_ANSWER_ROWS, MAX_FILTER_TERMS, MAX_KEY_BYTES, Row, TableDef, TableName, TextAnalyzer,
        ValidTime, Value,
    },
    query::{
        equijoin::{shows_right, Mode}, MAX_FUSE_COMPONENTS, MAX_FUSE_WINDOW, Nearness, Projection, Query, Rank,
        RankedCursor, RankedPage, Shape, SpatialArea, SpatialRowScorer, Staged, VectorServed,
    },
    read::{AdapterOrigin, AdapterRow, Described}, request_limit::ranked_window,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ranked_seed_step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ranked_state_step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ranked_state_w29_step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ranked_change_step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ranked_state_w31_step;
use ranked_state_w29_step::Binding;
use ranked_state_w31_step::PageEvidence;
use ranked_change_step::{Cell, Domain, FusedRow, KeyRead, PartnerSeed};

use crate::query::{equijoin::{KeyWithoutOrder, SIDE_LIMIT}, tuple_expr::WrittenValue};

pub use super::fused_top_k::{
    DEFAULT_MAX_PARTNER_FANOUT_PER_KEY, DEFAULT_MAX_TOTAL_PARTNER_ROWS,
};
pub use super::ranked_answer::{RankedEntry, RankedSnapshot};
use super::{
    byte_sums::{admit_bytes, sum_bytes, times},
    fused_top_k::{
        keyset_held_bytes, partner_place, ComputedJoinOutput, FusedLeg, FusedLegChange, FusedLegKind, FusedTopEntry,
        FusedTopKStep, JoinedPartnerRowChange, MaintainedExactFusedTopK, MaintainedRankedJoinState, PartnerPlace,
        PartnerRepairStep, PartnerStored,
    },
    prior::{joined_step, told, voided, JoinedStep, Notice, Prior, Seen, Told, Void}, ranked_answer::digest,
    ranked_plan::check_window,
    text_top_k::{
        analyze_text_row, score_text_candidate, stored_text_entry_extra_size, text_candidate_overhead_bytes,
        ExactTextStep, MaintainedExactTextTopK, TextQuery, TextRowAnalysis, TextStatistics, TextTermSpec,
    },
    top_k::{
        checked_entry_bytes, ranked_index_bytes, ExactVectorCounter, MaintainedTopK, PriorRowState, RankedKey,
        RankedRowChange, RankedRowKey, RefillReason, TopKChange, TopKOrder, TopKStep,
    },
    vector_top_k::{exact_vector_state_from_stored, ExactVectorStep, MaintainedExactVectorTopK, VectorRowState},
};

/// Upper bound on continuation pages fetched for one leg during seeding or refill
/// (protects sparse spatial region cuts from unbounded loops).
pub const MAX_SEED_PAGES: usize = 64;

/// Default initial page reservation tranche (64 KiB) so small ranked watches do not
/// over-reserve the entire memory account before fetching a page.
pub const INITIAL_SEED_PAGE_BYTES: u64 = 64 * 1024;

/// Default initial page reservation tranche (16 KiB) for partner `Shape::Describe` probes.
pub const INITIAL_DESCRIBE_PAGE_BYTES: u64 = 16 * 1024;

/// Maximum ranked hits one non-spatial RTDB ranked page returns (`MAX_RANKED_HITS`).
const RANKED_PAGE_LIMIT: usize = MAX_FUSE_WINDOW as usize;

impl RankedEntry<Row> {
    /// Conservative held memory of this entry (row payload plus origin metadata).
    pub fn held_bytes(&self) -> u64 {
        (self.row.held_bytes() as u64).saturating_add(std::mem::size_of::<AdapterOrigin>() as u64)
    }
}

/// Minimal projection specification for a maintained ranked watch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RankedProjection {
    /// Default columns required by the caller's rendered output when no per-table
    /// override is registered in [`Self::per_table`].
    pub output: Projection,
    /// Optional per-table output projections (used by multi-table `Fused` watches so
    /// each table requests and retains only columns declared on its own `TableDef`).
    pub per_table: BTreeMap<TableName, Projection>,
    /// True iff row commit provenance (`entry.origin` / `_pos`) is observable in the
    /// rendered output and participates in [`RankedAnswerFingerprint`]. `true` for
    /// `Projection::All` or whenever `_pos` is explicitly picked; `false` for narrow
    /// column picks omitting `_pos` so writes to unprojected columns stay `Quiet`.
    ///
    /// The snapshot carries the origins either way, because its reader stamps each row with one. Where they are excluded,
    /// a snapshot that a caller keeps over a `Quiet` step can hold the origin of an earlier version of a row than the one
    /// that shows the same now. A caller that shows an origin or judges by it has to include it.
    pub include_origin: bool,
    /// True iff the corpus statistics of a `Text` watch are observable. Where they are not, the snapshot holds none, and a
    /// change of the corpus that moves no hit and no score is `Quiet`.
    pub include_statistics: bool,
}

impl RankedProjection {
    pub fn all() -> Self {
        Self {
            output: Projection::All,
            per_table: BTreeMap::new(),
            include_origin: true,
            include_statistics: true,
        }
    }

    pub fn columns(columns: BTreeSet<String>) -> Self {
        Self {
            output: Projection::Columns(columns),
            per_table: BTreeMap::new(),
            include_origin: true,
            include_statistics: true,
        }
    }

    pub fn columns_with_origin(columns: BTreeSet<String>, include_origin: bool) -> Self {
        Self {
            output: Projection::Columns(columns),
            per_table: BTreeMap::new(),
            include_origin,
            include_statistics: true,
        }
    }

    pub fn per_table(per_table: BTreeMap<TableName, Projection>, include_origin: bool) -> Self {
        Self {
            output: Projection::Columns(BTreeSet::new()),
            per_table,
            include_origin,
            include_statistics: true,
        }
    }

    pub fn output_for_table(&self, table: &TableName) -> &Projection {
        self.per_table.get(table).unwrap_or(&self.output)
    }
}

/// Column selector for a ranked-join key (supporting `_id`, `_key_prefix`, or any declared field).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JoinKeyColumn {
    /// Opaque native identity.
    Id,
    /// Identity whose bytes encode a logical text key.
    Utf8Id,
    Place,
    Field(String),
    /// A sparse field whose explicit nulls are recorded in a companion column.
    NullableField { name: String, nulls: String },
}

impl JoinKeyColumn {
    fn domain(&self) -> Domain {
        match self {
            Self::Utf8Id => Domain::TextId,
            Self::Id => Domain::Id,
            Self::Place => Domain::Place,
            Self::Field(_) | Self::NullableField { .. } => Domain::Field,
        }
    }

    /// Extract in the partner's physical domain, also used by the seed's IN probe.
    /// Only a declared text identity admits conversion, never a binary or reference cell.
    fn key(&self, row: &Row, target: &Self) -> Result<Option<WrittenValue>, RefillReason> {
        let value = match self {
            Self::Utf8Id => Some(text_identity_key(&row.id, target.domain())?),
            Self::Id => Some(Value::Id(row.id.clone())),
            Self::Place => Some(Value::Binary(row.place.clone())),
            Self::Field(name) | Self::NullableField { name, .. } => field_key(row.columns.get(name), target.domain())?,
        };
        let Some(value) = value else { return Ok(None) };
        let identity = match &value {
            Value::Id(id) => Some(id.len()),
            _ => None,
        };
        if !ranked_change_step::key_admitted(target.domain(), identity, MAX_KEY_BYTES) {
            return Err(RefillReason::InvalidJoinKey);
        }
        WrittenValue::of(value).map(Some).map_err(|_| RefillReason::InvalidJoinKey)
    }

    fn borrowed_bytes(&self, row: &Row) -> Result<u64, RefillReason> {
        match self {
            Self::Id | Self::Utf8Id => value_bytes(row.id.len()),
            Self::Place => value_bytes(row.place.len()),
            Self::Field(name) | Self::NullableField { name, .. } =>
                Ok(row.columns.get(name).unwrap_or(&Value::Null).held_bytes() as u64),
        }
    }

    fn declared_field(&self) -> Option<&str> {
        match self {
            Self::Field(name) | Self::NullableField { name, .. } => Some(name),
            Self::Id | Self::Utf8Id | Self::Place => None,
        }
    }

    fn fields(&self) -> impl Iterator<Item = &str> {
        let nulls = match self {
            Self::NullableField { nulls, .. } => Some(nulls.as_str()),
            Self::Field(_) | Self::Id | Self::Utf8Id | Self::Place => None,
        };
        self.declared_field().into_iter().chain(nulls)
    }

    fn field_bytes(&self) -> Result<u64, RefillReason> {
        self.fields().try_fold(0, |bytes, name| sum_bytes(&[bytes, name.len() as u64, 96]))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpatialLegSpec {
    pub predicate: Predicate,
    pub index: String,
    pub column: String,
    pub area: SpatialArea,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VectorLegSpec {
    pub predicate: Predicate,
    pub index: String,
    pub column: String,
    pub query_vector: Vec<F32>,
    pub within: Option<F64>,
    pub tracks_counters: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TextLegSpec {
    pub predicate: Predicate,
    pub index: String,
    pub column: String,
    pub analyzer: TextAnalyzer,
    pub query_text: String,
}

/// Extract the physical probe from an admitted first page. The enclosing
/// state owns output and windowing, including the fixed depth of fused legs.
/// Never strip a cursor or overlay to make a snapshot maintainable.
fn committed_leg(query: Query) -> Result<(Predicate, Shape), RefillReason> {
    if !ranked_seed_step::committed_start(!query.staged.is_empty(), query.section_after.is_some()) {
        return Err(RefillReason::InvalidSeed);
    }
    match &query.shape {
        Shape::Vector { after: None, project, limit, .. }
        | Shape::Text { after: None, project, limit, .. }
        | Shape::Spatial { after: None, project, limit, .. } if *limit > 0 => validate_projection(project)?,
        _ => return Err(RefillReason::InvalidSeed),
    }
    validate_predicate(&query.predicate)?;
    Ok((query.predicate, query.shape))
}

impl VectorLegSpec {
    /// Bind the column and dimensions of the selected index. An unspecified
    /// mode can resolve to a router and is never evidence of exactness.
    pub fn from_query(
        query: Query, column: &str, dimensions: u16, tracks_counters: bool,
    ) -> Result<Self, RefillReason> {
        let (predicate, shape) = committed_leg(query)?;
        let Shape::Vector { index, vector, near: Some(mode), within, .. } = shape else {
            return Err(RefillReason::InvalidSeed);
        };
        if !ranked_seed_step::exact_probe(mode.requires_exact(), vector.len(), usize::from(dimensions)) {
            return Err(RefillReason::InvalidSeed);
        }
        let leg = Self {
            predicate, index, column: column.to_owned(), query_vector: vector, within, tracks_counters,
        };
        leg.validate_probe()?;
        Ok(leg)
    }

    fn validate_probe(&self) -> Result<(), RefillReason> {
        rtdb_typed_model::query::check_probe(self.query_vector.iter().map(|v| v.0)).map_err(|_| RefillReason::InvalidSeed)?;
        rtdb_typed_model::query::checked_within(self.within.map(|d| d.0)).map_err(|_| RefillReason::InvalidSeed)?;
        Ok(())
    }
}

impl TextLegSpec {
    /// Use the selected index's analyzer. A dynamic term dictionary requires a fresh read.
    pub fn from_query(query: Query, column: &str, analyzer: TextAnalyzer) -> Result<Self, RefillReason> {
        let (predicate, shape) = committed_leg(query)?;
        let Shape::Text { index, query: query_text, .. } = shape else { return Err(RefillReason::InvalidSeed) };
        let leg = Self { predicate, index, column: column.to_owned(), analyzer, query_text };
        leg.analysis()?;
        Ok(leg)
    }
}

impl SpatialLegSpec {
    /// Keep the predicate so the indexed read can evaluate covered terms
    /// against the filter fields declared at the held cut.
    pub fn from_query(query: Query, column: &str) -> Result<Self, RefillReason> {
        let (predicate, shape) = committed_leg(query)?;
        let Shape::Spatial { index, area, .. } = shape else { return Err(RefillReason::InvalidSeed) };
        let leg = Self { predicate, index, column: column.to_owned(), area };
        leg.scorer()?;
        Ok(leg)
    }

    fn scorer(&self) -> Result<SpatialRowScorer, RefillReason> {
        SpatialRowScorer::new(&self.area, &self.column).map_err(|_| RefillReason::InvalidSeed)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FusedLegSpecKind {
    Vector(VectorLegSpec),
    Text(TextLegSpec),
    Spatial(SpatialLegSpec),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FusedLegSpec {
    pub weight: F64,
    pub kind: FusedLegSpecKind,
}

impl FusedLegSpec {
    pub fn predicate(&self) -> &Predicate {
        match &self.kind {
            FusedLegSpecKind::Vector(v) => &v.predicate,
            FusedLegSpecKind::Text(t) => &t.predicate,
            FusedLegSpecKind::Spatial(s) => &s.predicate,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JoinedPartnerSpec {
    pub predicate: Predicate,
    /// Exactly one binding per physical ranked source, shared across repeated legs.
    pub left_key_columns: BTreeMap<TableName, JoinKeyColumn>,
    pub right_key_column: JoinKeyColumn,
    /// Optional index name on the partner table whose projection identity is bound;
    /// when `None`, binds a canonical digest of the partner `TableDef`.
    pub right_index: Option<String>,
    /// Join mode (`Inner`, `Left`, `Semi`, `Anti`).
    pub mode: Mode,
    /// The partner columns an `Inner` or `Left` pair keeps and returns (`All` keeps the
    /// whole row). A narrower projection still fetches the filter, key and order columns
    /// that admission and repair read, and keeps only these. `Semi` and `Anti` keep a marker.
    pub project: Projection,
    /// Ascending RTDB `OrderKey`s matching `right_index` (empty disables partner row caching
    /// and operates in guard-only mode).
    pub right_order: Vec<OrderKey>,
    /// Maximum joined pairs returned per page (`1..=SIDE_LIMIT`; `0` disables partner caching).
    pub pair_limit: usize,
    /// Maximum cached partner rows per resident left join key (`0` disables partner caching).
    pub max_partner_fanout_per_key: usize,
    /// Maximum total cached partner rows across all resident left join keys (`0` disables partner caching).
    pub max_total_partner_rows: usize,
}

impl JoinedPartnerSpec {
    /// Construct a guard-only partner spec (zero partner row caching; matching partner
    /// mutations force rebaseline while unrelated partner commits stay quiet).
    pub fn guard_only(
        predicate: Predicate,
        left_key_columns: BTreeMap<TableName, JoinKeyColumn>,
        right_key_column: JoinKeyColumn,
        right_index: Option<String>,
    ) -> Self {
        Self {
            predicate,
            left_key_columns,
            right_key_column,
            right_index,
            mode: Mode::Inner,
            project: Projection::All,
            right_order: Vec::new(),
            pair_limit: 0,
            max_partner_fanout_per_key: 0,
            max_total_partner_rows: 0,
        }
    }

    fn left_column(&self, table: &TableName) -> Result<&JoinKeyColumn, RefillReason> {
        self.left_key_columns.get(table).ok_or(RefillReason::InvalidJoinKey)
    }

    fn left_key(&self, table: &TableName, row: &Row) -> Result<Option<WrittenValue>, RefillReason> {
        self.left_column(table)?.key(row, &self.right_key_column)
    }

    fn right_key(&self, row: &Row) -> Result<Option<WrittenValue>, RefillReason> {
        let key = self.right_key_column.key(row, &self.right_key_column)?;
        if self.right_key_column.declared_field().is_some()
            && self.left_key_columns.values().any(|key| *key == JoinKeyColumn::Utf8Id)
            && !matches!(key.as_ref().map(WrittenValue::as_value), None | Some(Value::Utf8(_)))
        {
            return Err(RefillReason::InvalidJoinKey);
        }
        Ok(key)
    }

    /// True iff this partner spec carries the ordering and bounds required for bounded
    /// in-memory partner seeding and local partner repair.
    pub fn supports_partner_repair(&self) -> bool {
        ranked_state_step::partner_repair_supported(
            self.right_order.len(),
            self.right_order.iter().all(|key| !key.descending),
            matches!(self.right_key_column, JoinKeyColumn::Place),
            self.pair_limit,
            self.max_partner_fanout_per_key,
            self.max_total_partner_rows,
        )
    }

    /// A pair keeps and returns [`Self::project`]; a semi or anti partner keeps a marker.
    /// The index retains keys and keysets either way, so a narrowed partner also fetches
    /// the filter, key and order columns its admission and repair read.
    fn columns(&self) -> RankedColumns {
        let marker = Projection::Columns(BTreeSet::new());
        let output = if shows_right(self.mode) { &self.project } else { &marker };
        let mut columns = RankedColumns::new(output);
        columns.include_filter(&self.predicate);
        if let Projection::Columns(fetch) = &mut columns.fetch {
            fetch.extend(self.right_key_column.fields().map(str::to_owned));
            for key in &self.right_order {
                if let Column::Field(name) = &key.column {
                    fetch.insert(name.clone());
                }
            }
        }
        columns
    }

    /// The partner row a pair keeps: [`Self::project`] of the fetched row.
    fn kept(&self, row: Row) -> Row {
        self.project.apply(row)
    }
}

/// Physical row payload at each phase. Row identity, origin, score, and
/// ordered partner keys are separate from these columns.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RankedColumns {
    pub fetch: Projection,
    pub retained: Projection,
    /// Completed answer. A guard-only left intermediate also needs its join key.
    pub output: Projection,
}

impl RankedColumns {
    fn new(output: &Projection) -> Self {
        Self { fetch: output.clone(), retained: output.clone(), output: output.clone() }
    }

    fn include_filter(&mut self, predicate: &Predicate) {
        if let Projection::Columns(fetch) = &mut self.fetch
            && let Some(filter) = predicate.row_filter()
        {
            collect_filter_fields(filter, fetch);
        }
    }

    fn retain(&mut self, field: &str) {
        for projection in [&mut self.fetch, &mut self.retained] {
            if let Projection::Columns(names) = projection {
                names.insert(field.to_owned());
            }
        }
    }
}

/// One physical change interest. A self-join shares a feed but keeps distinct
/// indexed reads and payloads for the two roles.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RankedSourceRequirements {
    pub coverage: Predicate,
    pub ranked: Option<RankedColumns>,
    pub partner: Option<RankedColumns>,
}

impl RankedSourceRequirements {
    /// Both sides of a change must support every role on this table.
    pub fn change_projection(&self) -> Projection {
        let mut names = BTreeSet::new();
        for columns in self.ranked.iter().chain(&self.partner) {
            match &columns.fetch {
                Projection::All => return Projection::All,
                Projection::Columns(fields) => names.extend(fields.iter().cloned()),
                Projection::Expiry => return Projection::Expiry,
            }
        }
        Projection::Columns(names)
    }
}

fn include_source<'a>(
    sources: &'a mut BTreeMap<TableName, RankedSourceRequirements>,
    predicate: &Predicate,
    filter: Option<&Filter>,
) -> Result<&'a mut RankedSourceRequirements, RefillReason> {
    use std::collections::btree_map::Entry;
    match sources.entry(predicate.table.clone()) {
        Entry::Vacant(slot) => Ok(slot.insert(RankedSourceRequirements {
            coverage: Predicate {
                table: predicate.table.clone(),
                places: predicate.places.clone(),
                families: predicate.families.clone(),
                valid: predicate.valid,
                filter: filter.cloned(),
            },
            ranked: None,
            partner: None,
        })),
        Entry::Occupied(slot) => {
            let source = slot.into_mut();
            let coverage = &mut source.coverage;
            // Do not turn two differently scoped filters into a cross product.
            if !ranked_seed_step::same_scope(
                coverage.places == predicate.places, coverage.families == predicate.families, coverage.valid == predicate.valid,
            ) {
                return Err(RefillReason::InvalidSeed);
            }
            if coverage.filter.as_ref() != filter {
                coverage.filter = match (coverage.filter.take(), filter) {
                    (Some(existing), Some(other)) => Some(Filter::Or(vec![existing, other.clone()])),
                    _ => None,
                };
            }
            Ok(source)
        }
    }
}

/// Complete declarative specification of a native exact maintained ranked state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RankedStateSpec {
    Spatial {
        leg: SpatialLegSpec,
        limit: usize,
        lookahead: usize,
        projection: RankedProjection,
    },
    Vector {
        leg: VectorLegSpec,
        limit: usize,
        lookahead: usize,
        projection: RankedProjection,
    },
    Text {
        leg: TextLegSpec,
        limit: usize,
        lookahead: usize,
        projection: RankedProjection,
    },
    Fused {
        legs: Vec<FusedLegSpec>,
        limit: usize,
        lookahead: usize,
        require_all: bool,
        projection: RankedProjection,
    },
    Joined {
        left: Box<RankedStateSpec>,
        partner: JoinedPartnerSpec,
    },
}

fn column_bytes(column: &Column) -> u64 {
    match column {
        Column::Field(name) => name.len() as u64,
        _ => 0,
    }
}

fn order_bytes(order: &[OrderKey]) -> Result<u64, RefillReason> {
    order.iter().try_fold(0, |n, key| sum_bytes(&[n, column_bytes(&key.column), 64]))
}

fn filter_bytes(filter: &Filter) -> Result<u64, RefillReason> {
    let extra = match filter {
        Filter::Compare { column, value, .. } | Filter::Contains { column, value }
        | Filter::Prefix { column, prefix: value } =>
            sum_bytes(&[column_bytes(column), value.held_bytes() as u64])?,
        Filter::IsNull(column) => column_bytes(column),
        Filter::Spatial { column, area } => sum_bytes(&[column.len() as u64, area_bytes(area)])?,
        Filter::In { column, values } => values.iter().try_fold(column_bytes(column),
            |n, v| sum_bytes(&[n, v.held_bytes() as u64]))?,
        Filter::Keyset { order, key, .. } => sum_bytes(&[order_bytes(order)?, keyset_held_bytes(key)?])?,
        Filter::And(filters) | Filter::Or(filters) => filters.iter().try_fold(0,
            |n, f| sum_bytes(&[n, filter_bytes(f)?]))?,
        Filter::Not(inner) => filter_bytes(inner)?,
        Filter::PlaceSet { .. } | Filter::PlaceSetUnion { .. } => return Err(RefillReason::InvalidSeed),
    };
    sum_bytes(&[std::mem::size_of::<Filter>() as u64, extra])
}

fn predicate_bytes(predicate: &Predicate) -> Result<u64, RefillReason> {
    let mut bytes = sum_bytes(&[predicate.table.name.len() as u64, predicate.table.schema.len() as u64,
        predicate.filter.as_ref().map(filter_bytes).transpose()?.unwrap_or(0)])?;
    for place in predicate.places.iter().chain(&predicate.families) {
        bytes = sum_bytes(&[bytes, place.len() as u64, 96])?;
    }
    Ok(bytes)
}

fn projection_bytes(projection: &Projection) -> Result<u64, RefillReason> {
    match projection {
        Projection::Columns(names) => names.iter().try_fold(0, |n, name| sum_bytes(&[n, name.len() as u64, 96])),
        Projection::All | Projection::Expiry => Ok(0),
    }
}

fn partner_bytes(partner: &JoinedPartnerSpec) -> Result<u64, RefillReason> {
    sum_bytes(&[predicate_bytes(&partner.predicate)?, order_bytes(&partner.right_order)?,
        partner.left_key_columns.iter().try_fold(0, |bytes, (table, column)| {
            sum_bytes(&[bytes, table.schema.len() as u64, table.name.len() as u64,
                column.field_bytes()?,
                rtdb_typed_model::workspace::entry_bytes::<TableName, JoinKeyColumn>() as u64])
        })?,
        partner.right_key_column.field_bytes()?,
        partner.right_index.as_ref().map_or(0, String::len) as u64])
}

fn area_bytes(area: &SpatialArea) -> u64 {
    match area {
        SpatialArea::Intersects { wkb, .. } | SpatialArea::NearGeometry { wkb, .. } => wkb.len() as u64,
        SpatialArea::Within { .. } | SpatialArea::CoveredByBox { .. } | SpatialArea::Near { .. } | SpatialArea::Knn { .. } => 0,
    }
}

fn spatial_bytes(leg: &SpatialLegSpec) -> Result<u64, RefillReason> {
    sum_bytes(&[predicate_bytes(&leg.predicate)?, leg.index.len() as u64, leg.column.len() as u64, area_bytes(&leg.area)])
}

fn vector_bytes(leg: &VectorLegSpec) -> Result<u64, RefillReason> {
    sum_bytes(&[predicate_bytes(&leg.predicate)?, leg.index.len() as u64, leg.column.len() as u64,
        std::mem::size_of_val(leg.query_vector.as_slice()) as u64])
}

fn text_bytes(leg: &TextLegSpec) -> Result<u64, RefillReason> {
    sum_bytes(&[predicate_bytes(&leg.predicate)?, leg.index.len() as u64, leg.column.len() as u64,
        leg.query_text.len() as u64])
}

impl RankedStateSpec {
    fn fused_bytes(legs: &[FusedLegSpec]) -> Result<u64, RefillReason> {
        let mut bytes = 0;
        for leg in legs {
            let size = match &leg.kind {
                FusedLegSpecKind::Vector(v) => vector_bytes(v)?,
                FusedLegSpecKind::Text(t) => text_bytes(t)?,
                FusedLegSpecKind::Spatial(s) => spatial_bytes(s)?,
            };
            bytes = sum_bytes(&[bytes, size])?;
        }
        Ok(bytes)
    }

    fn joined_bytes(&self, partner: &JoinedPartnerSpec) -> Result<u64, RefillReason> {
        // Each leg holds its own fetch and retained key names.
        let names = |table: &TableName| {
            let right = if table == &partner.predicate.table {
                partner.right_key_column.field_bytes()?
            } else { 0 };
            sum_bytes(&[times(partner.left_column(table)?.field_bytes()?, 2)?, right])
        };
        let hidden = match self {
            Self::Spatial { leg, .. } => names(&leg.predicate.table)?,
            Self::Text { leg, .. } => names(&leg.predicate.table)?,
            Self::Vector { leg, .. } => names(&leg.predicate.table)?,
            Self::Fused { legs, .. } => legs.iter().try_fold(0, |bytes, leg| {
                sum_bytes(&[bytes, names(&leg.predicate().table)?])
            })?,
            Self::Joined { .. } => return Err(RefillReason::InvalidSeed),
        };
        sum_bytes(&[self.operator_bytes()?, times(partner_bytes(partner)?, 4)?, hidden, 2048])
    }

    /// Borrowed preflight before cloning the spec or validating/building any
    /// seed leg. Include the compiled scorer, derived projections and query
    /// operands that survive into the live operator.
    pub fn operator_bytes(&self) -> Result<u64, RefillReason> {
        let (operands, count, projection) = match self {
            Self::Spatial { leg, projection, .. } => (spatial_bytes(leg)?, 1, projection),
            Self::Vector { leg, projection, .. } => (vector_bytes(leg)?, 1, projection),
            Self::Text { leg, projection, .. } => (text_bytes(leg)?, 1, projection),
            Self::Fused { legs, projection, .. } => (Self::fused_bytes(legs)?, legs.len() as u64, projection),
            Self::Joined { left, partner } => return left.joined_bytes(partner),
        };
        let mut columns = projection_bytes(&projection.output)?;
        for (table, projection) in &projection.per_table {
            columns = sum_bytes(&[columns, table.name.len() as u64, table.schema.len() as u64,
                projection_bytes(projection)?, 128])?;
        }
        // Spec, runtime leg, scorer and retained host plan. Each fused leg
        // may carry a separate projection even when payloads are interned.
        sum_bytes(&[times(operands, 4)?, times(sum_bytes(&[columns, 512])?, times(count, 4)?)?])
    }

    pub fn seed_setup_bytes(&self) -> Result<u64, RefillReason> {
        // Validation and fetch projections coexist with the retained operands.
        times(self.operator_bytes()?, 2)
    }

    /// Validate limits, projections, predicates, vector/spatial/text parameters, and nesting.
    pub fn validate(&self) -> Result<(), RefillReason> {
        match self {
            Self::Spatial { leg, limit, lookahead, projection } => {
                check_window(*limit, *lookahead)?;
                validate_ranked_projection(projection)?;
                validate_predicate(&leg.predicate)?;
                leg.scorer()?;
                Ok(())
            }
            Self::Vector { leg, limit, lookahead, projection } => {
                check_window(*limit, *lookahead)?;
                validate_ranked_projection(projection)?;
                validate_vector_leg(leg)
            }
            Self::Text { leg, limit, lookahead, projection } => {
                check_window(*limit, *lookahead)?;
                validate_ranked_projection(projection)?;
                validate_text_leg(leg)
            }
            Self::Fused { legs, limit, lookahead, projection, .. } =>
                Self::validate_fused(legs, *limit, *lookahead, projection),
            Self::Joined { left, partner } => left.validate_join(partner),
        }
    }

    fn validate_fused(legs: &[FusedLegSpec], limit: usize, lookahead: usize, projection: &RankedProjection) -> Result<(), RefillReason> {
        if !ranked_state_step::fused_bounds_valid(legs.len(), MAX_FUSE_COMPONENTS, limit, RANKED_PAGE_LIMIT) {
            return Err(RefillReason::InvalidSeed);
        }
        // A fused leg may keep up to the whole ranked page.
        check_window(RANKED_PAGE_LIMIT, lookahead)?;
        validate_ranked_projection(projection)?;
        if !rtdb_typed_model::query::fuse::valid_weights(legs.iter().map(|leg| leg.weight)) {
            return Err(RefillReason::InvalidSeed);
        }
        for leg in legs {
            match &leg.kind {
                FusedLegSpecKind::Vector(v) => validate_vector_leg(v)?,
                FusedLegSpecKind::Text(t) => validate_text_leg(t)?,
                FusedLegSpecKind::Spatial(s) => {
                    validate_predicate(&s.predicate)?;
                    if s.scorer()?.is_region() { return Err(RefillReason::InvalidSeed); }
                }
            }
        }
        Ok(())
    }

    fn left_tables(&self) -> Result<BTreeSet<&TableName>, RefillReason> {
        Ok(match self {
            Self::Spatial { leg, .. } => [&leg.predicate.table].into(),
            Self::Vector { leg, .. } => [&leg.predicate.table].into(),
            Self::Text { leg, .. } => [&leg.predicate.table].into(),
            Self::Fused { legs, .. } => legs.iter().map(|leg| &leg.predicate().table).collect(),
            Self::Joined { .. } => return Err(RefillReason::InvalidSeed),
        })
    }

    fn validate_join(&self, partner: &JoinedPartnerSpec) -> Result<(), RefillReason> {
        if matches!(self, Self::Joined { .. }) {
            return Err(RefillReason::InvalidSeed);
        }
        self.validate()?;
        validate_predicate(&partner.predicate)?;
        let tables = self.left_tables()?;
        let right_kind = Self::key_kind(&partner.right_key_column);
        if !partner.left_key_columns.keys().eq(tables)
            || partner.left_key_columns.values().any(|column| !ranked_state_step::join_key_kinds_compatible(Self::key_kind(column), right_kind))
        {
            return Err(RefillReason::InvalidJoinKey);
        }
        if !ranked_seed_step::partner_order(partner.right_order.iter().any(|k| k.descending), partner.pair_limit, SIDE_LIMIT) {
            return Err(RefillReason::InvalidSeed);
        }
        Ok(())
    }

    fn key_kind(c: &JoinKeyColumn) -> ranked_state_step::KeyColumnKind {
        match c {
            JoinKeyColumn::Id => ranked_state_step::KeyColumnKind::Id,
            JoinKeyColumn::Utf8Id => ranked_state_step::KeyColumnKind::Utf8Id,
            JoinKeyColumn::Place => ranked_state_step::KeyColumnKind::Place,
            JoinKeyColumn::Field(_) | JoinKeyColumn::NullableField { .. } => ranked_state_step::KeyColumnKind::Field,
        }
    }

    pub fn ranked_projection(&self) -> &RankedProjection {
        match self {
            Self::Spatial { projection, .. }
            | Self::Vector { projection, .. }
            | Self::Text { projection, .. }
            | Self::Fused { projection, .. } => projection,
            Self::Joined { left, .. } => left.ranked_projection(),
        }
    }

    /// One plan for indexed seed/refill and ordered change delivery. Only the
    /// scoring query filters text hits. Corpus changes cover the entire scope.
    pub fn requirements(&self) -> Result<BTreeMap<TableName, RankedSourceRequirements>, RefillReason> {
        self.validate()?;
        let mut sources = BTreeMap::new();
        self.collect_requirements(&mut sources)?;
        Ok(sources)
    }

    /// Adds what one ranked leg reads. A leg with a ceiling keeps its column to judge the rows by.
    fn require_leg(
        &self,
        sources: &mut BTreeMap<TableName, RankedSourceRequirements>,
        predicate: &Predicate,
        field: &str,
        filter: Option<&Filter>,
        ceiling: Option<F64>,
    ) -> Result<(), RefillReason> {
        let source = include_source(sources, predicate, filter)?;
        let columns = source.ranked.get_or_insert_with(|| {
            RankedColumns::new(self.ranked_projection().output_for_table(&predicate.table))
        });
        columns.include_filter(predicate);
        if let Projection::Columns(fetch) = &mut columns.fetch {
            fetch.insert(field.to_owned());
        }
        if ceiling.is_some() {
            columns.retain(field);
        }
        Ok(())
    }

    fn collect_requirements(
        &self,
        sources: &mut BTreeMap<TableName, RankedSourceRequirements>,
    ) -> Result<(), RefillReason> {
        match self {
            Self::Spatial { leg, .. } => self.require_leg(sources, &leg.predicate, &leg.column, leg.predicate.row_filter(), None),
            Self::Vector { leg, .. } => self.require_leg(sources, &leg.predicate, &leg.column, leg.predicate.row_filter(), None),
            Self::Text { leg, .. } => self.require_leg(sources, &leg.predicate, &leg.column, None, None),
            Self::Fused { legs, .. } => legs.iter().try_for_each(|leg| match &leg.kind {
                FusedLegSpecKind::Vector(v) => self.require_leg(sources, &v.predicate, &v.column, v.predicate.row_filter(), v.within),
                FusedLegSpecKind::Text(t) => self.require_leg(sources, &t.predicate, &t.column, None, None),
                FusedLegSpecKind::Spatial(s) => self.require_leg(sources, &s.predicate, &s.column, s.predicate.row_filter(), None),
            }),
            Self::Joined { left, partner } => {
                left.collect_requirements(sources)?;
                partner.collect_requirements(sources)
            }
        }
    }
}

impl JoinedPartnerSpec {
    /// Adds what the join reads to the `sources` of its left side.
    fn collect_requirements(
        &self,
        sources: &mut BTreeMap<TableName, RankedSourceRequirements>,
    ) -> Result<(), RefillReason> {
        for (table, source) in sources.iter_mut() {
            for key in self.left_column(table)?.fields() {
                source.ranked.as_mut().ok_or(RefillReason::InvalidSeed)?.retain(key);
            }
        }
        let source = include_source(sources, &self.predicate, self.predicate.row_filter())?;
        let mut right = self.columns();
        // A shared physical identity must agree on both equality inputs,
        // even if the right role will ultimately keep just a marker.
        if let Some(left) = &mut source.ranked {
            if let Projection::Columns(fields) = &mut left.fetch {
                fields.extend(self.right_key_column.fields().map(str::to_owned));
            }
            if let Projection::Columns(fields) = &mut right.fetch {
                fields.extend(self.left_column(&self.predicate.table)?.fields().map(str::to_owned));
            }
        }
        source.partner = Some(right);
        Ok(())
    }
}

/// The key that a textual identity is in the domain `target`.
fn text_identity_key(id: &[u8], target: Domain) -> Result<Value, RefillReason> {
    let invalid = RefillReason::InvalidJoinKey;
    if !ranked_change_step::is_sized(id.len(), MAX_KEY_BYTES) {
        return Err(invalid);
    }
    let text = std::str::from_utf8(id).map_err(|_| invalid)?;
    match ranked_change_step::identity_read(target) {
        KeyRead::Identity => Ok(Value::Id(id.to_vec())),
        KeyRead::Text => Ok(Value::Utf8(text.to_owned())),
        KeyRead::Nothing | KeyRead::Stored | KeyRead::Refused => Err(invalid),
    }
}

/// The key that a field is in the domain `target`.
fn field_key(cell: Option<&Value>, target: Domain) -> Result<Option<Value>, RefillReason> {
    let (held, text) = match cell {
        None | Some(Value::Null) => (Cell::Absent, ""),
        Some(Value::Utf8(text)) => (Cell::Text, text.as_str()),
        Some(_) => (Cell::Other, ""),
    };
    match ranked_change_step::field_read(held, text.len(), MAX_KEY_BYTES, target) {
        KeyRead::Nothing => Ok(None),
        KeyRead::Identity => Ok(Some(Value::Id(text.as_bytes().to_vec()))),
        KeyRead::Text | KeyRead::Stored => Ok(cell.cloned()),
        KeyRead::Refused => Err(RefillReason::InvalidJoinKey),
    }
}

/// The parts of an admitted page used for seed or refill. Observation
/// dependencies stay with the reader that acquired the page at the held cut.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RankedSeedPage {
    pub rows: Vec<(AdapterRow, F64)>,
    pub resume: Option<RankedCursor>,
    pub meta: Option<rtdb_typed_model::query::RankedPageMeta>,
}

impl From<RankedPage<AdapterRow>> for RankedSeedPage {
    fn from(page: RankedPage<AdapterRow>) -> Self {
        Self { rows: page.rows, resume: page.resume, meta: page.meta }
    }
}

/// Kind of native RTDB read requested by [`RankedSeedStep::Read`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RankedSeedReadKind {
    /// Indexed ranked read (`Shape::Spatial`, `Shape::Vector`, or `Shape::Text`); feed result
    /// into [`RankedSeedSession::ingest_ranked_page`].
    RankedPage,
    /// Partner table schema probe (`Shape::Describe`); feed result into
    /// [`RankedSeedSession::ingest_describe`].
    PartnerDescribe,
    /// Bounded partner table equality-key probe (`Shape::Rows` ordered by `right_order`);
    /// feed result into [`RankedSeedSession::ingest_partner_rows`].
    PartnerRows,
}

/// Next step required to seed or refill a [`MaintainedRankedState`] at one held consistent cut.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RankedSeedStep {
    Read {
        leg_index: usize,
        kind: RankedSeedReadKind,
        query: Query,
        /// Remaining session memory headroom (`max_bytes - retained_bytes`), enabling callers
        /// to reserve memory BEFORE issuing the page read.
        max_page_bytes: u64,
    },
    Ready,
}

enum SeedLegState {
    Spatial {
        leg: SpatialLegSpec,
        scorer: SpatialRowScorer,
        fetch_projection: Projection,
        retained_projection: Projection,
        limit: usize,
        lookahead: usize,
        page_limit: u32,
        after: Option<RankedCursor>,
        pages_fetched: usize,
        version: Option<RankedIndexVersion>,
        seen: BTreeSet<RankedRowKey>,
        shared: bool,
        items: Vec<(RankedRowKey, Rank, Arc<RankedEntry<Row>>)>,
        unseen_cutoff: Option<(Rank, RankedRowKey)>,
        exhausted: bool,
        done: bool,
    },
    Vector {
        leg: VectorLegSpec,
        query_f32: Vec<f32>,
        fetch_projection: Projection,
        retained_projection: Projection,
        shared: bool,
        limit: usize,
        lookahead: usize,
        page_limit: u32,
        after: Option<RankedCursor>,
        pages_fetched: usize,
        version: Option<RankedIndexVersion>,
        served: Option<VectorServed>,
        seen: BTreeSet<RankedRowKey>,
        items: Vec<(RankedRowKey, F64, Arc<RankedEntry<Row>>)>,
        unseen_cutoff: Option<(F64, RankedRowKey)>,
        exhausted: bool,
        done: bool,
    },
    Text {
        leg: TextLegSpec,
        query: TextQuery,
        terms: Vec<TextTermSpec>,
        fetch_projection: Projection,
        retained_projection: Projection,
        shared: bool,
        limit: usize,
        lookahead: usize,
        page_limit: u32,
        after: Option<RankedCursor>,
        pages_fetched: usize,
        version: Option<RankedIndexVersion>,
        mode: Option<TextCorpusMode>,
        statistics: Option<TextStatistics>,
        seen: BTreeSet<RankedRowKey>,
        items: Vec<(RankedRowKey, super::text_top_k::TextCandidate, Arc<RankedEntry<Row>>)>,
        unseen_cutoff: Option<(F64, RankedRowKey)>,
        exhausted: bool,
        done: bool,
    },
    PartnerDescribe {
        partner: JoinedPartnerSpec,
        version: Option<RankedIndexVersion>,
        done: bool,
    },
    PartnerRows {
        partner: JoinedPartnerSpec,
        fetch_projection: Projection,
        after: Option<Keyset>,
        pages_fetched: usize,
        cached_keys: BTreeSet<WrittenValue>,
        prev_keyset: Option<Keyset>,
        partners_by_key: BTreeMap<WrittenValue, BTreeMap<PartnerPlace, PartnerStored<Arc<RankedEntry<Row>>>>>,
        by_row: BTreeMap<RankedRowKey, (WrittenValue, PartnerPlace)>,
        partner_retained_bytes: u64,
        partner_complete: bool,
        done: bool,
    },
}

impl SeedLegState {
    fn observed_items(&self) -> usize {
        match self {
            SeedLegState::Spatial { items, .. } => items.len(),
            SeedLegState::Vector { items, .. } => items.len(),
            SeedLegState::Text { items, .. } => items.len(),
            SeedLegState::PartnerDescribe { .. } => 0,
            SeedLegState::PartnerRows { by_row, .. } => by_row.len(),
        }
    }

    fn window_progress(&self) -> Option<(usize, usize)> {
        let target = match self {
            Self::PartnerDescribe { .. } => return None,
            Self::Spatial { limit, lookahead, .. }
            | Self::Vector { limit, lookahead, .. }
            | Self::Text { limit, lookahead, .. } => ranked_window(*limit, *lookahead)?.1,
            Self::PartnerRows { partner, .. } => ranked_seed_step::partner_target(partner.max_total_partner_rows),
        };
        let observed = self.observed_items();
        Some((ranked_state_step::remaining_window_rows(target, observed), observed))
    }

    fn is_done(&self) -> bool {
        match self {
            Self::Spatial { done, .. }
            | Self::Vector { done, .. }
            | Self::Text { done, .. }
            | Self::PartnerDescribe { done, .. }
            | Self::PartnerRows { done, .. } => *done,
        }
    }

    fn clear(&mut self) {
        match self {
            Self::Spatial { seen, items, unseen_cutoff, done, after, version, pages_fetched, exhausted, .. } => {
                seen.clear();
                *items = Vec::new();
                *unseen_cutoff = None;
                Self::clear_page(after, version, pages_fetched, exhausted, done);
            }
            Self::Vector { seen, items, unseen_cutoff, done, after, version, pages_fetched, exhausted, served, .. } => {
                seen.clear();
                *items = Vec::new();
                *served = None;
                *unseen_cutoff = None;
                Self::clear_page(after, version, pages_fetched, exhausted, done);
            }
            Self::Text { seen, items, unseen_cutoff, done, after, version, pages_fetched, exhausted, statistics, mode, .. } => {
                seen.clear();
                *items = Vec::new();
                *statistics = None;
                *mode = None;
                *unseen_cutoff = None;
                Self::clear_page(after, version, pages_fetched, exhausted, done);
            }
            Self::PartnerDescribe { version, done, .. } => {
                *version = None;
                *done = false;
            }
            Self::PartnerRows {
                after, pages_fetched, cached_keys, prev_keyset, partners_by_key, by_row,
                partner_retained_bytes, partner_complete, done, ..
            } => {
                *after = None;
                *pages_fetched = 0;
                cached_keys.clear();
                *prev_keyset = None;
                partners_by_key.clear();
                by_row.clear();
                *partner_retained_bytes = 0;
                *partner_complete = false;
                *done = false;
            }
        }
    }

    fn clear_page(
        after: &mut Option<RankedCursor>, version: &mut Option<RankedIndexVersion>,
        pages_fetched: &mut usize, exhausted: &mut bool, done: &mut bool,
    ) {
        *after = None;
        *version = None;
        *pages_fetched = 0;
        *exhausted = false;
        *done = false;
    }

    fn seed_query(kind: RankedSeedReadKind, predicate: Predicate, shape: Shape) -> (RankedSeedReadKind, Query) {
        (kind, Query { predicate, shape, staged: Staged::default(), section_after: None })
    }

    fn next_read(&self) -> (RankedSeedReadKind, Query) {
        match self {
            Self::Spatial { leg, fetch_projection, page_limit, after, .. } => Self::seed_query(
                RankedSeedReadKind::RankedPage, leg.predicate.clone(),
                Shape::Spatial {
                    index: leg.index.clone(),
                    area: leg.area.clone(),
                    project: fetch_projection.clone(),
                    limit: *page_limit,
                    after: after.clone(),
                },
            ),
            Self::Vector { leg, fetch_projection, page_limit, after, .. } => Self::seed_query(
                RankedSeedReadKind::RankedPage, leg.predicate.clone(),
                Shape::Vector {
                    index: leg.index.clone(),
                    vector: leg.query_vector.clone(),
                    near: Some(Nearness::Exact),
                    project: fetch_projection.clone(),
                    limit: *page_limit,
                    after: after.clone(),
                    within: leg.within,
                },
            ),
            Self::Text { leg, fetch_projection, page_limit, after, .. } => Self::seed_query(
                RankedSeedReadKind::RankedPage, leg.predicate.clone(),
                Shape::Text {
                    index: leg.index.clone(),
                    query: leg.query_text.clone(),
                    project: fetch_projection.clone(),
                    limit: *page_limit,
                    after: after.clone(),
                },
            ),
            Self::PartnerDescribe { partner, .. } => Self::seed_query(
                RankedSeedReadKind::PartnerDescribe,
                Predicate {
                    table: partner.predicate.table.clone(),
                    places: BTreeSet::new(),
                    families: BTreeSet::new(),
                    valid: ValidSelect::All,
                    filter: None,
                },
                Shape::Describe,
            ),
            Self::PartnerRows { partner, fetch_projection, after, cached_keys, by_row, .. } =>
                Self::partner_read(partner, fetch_projection, after, cached_keys, by_row.len()),
        }
    }

    #[allow(clippy::expect_used, reason = "This leg is not done only while it holds the keys whose predicate `ingest_describe_inner` built and checked.")]
    fn partner_read(
        partner: &JoinedPartnerSpec, fetch_projection: &Projection, after: &Option<Keyset>,
        cached_keys: &BTreeSet<WrittenValue>, observed: usize,
    ) -> (RankedSeedReadKind, Query) {
        let predicate = build_partner_seed_predicate(partner, cached_keys)
            .expect("PartnerRows cached keys validated during describe");
        let remaining = ranked_state_step::remaining_partner_page_limit(
            partner.max_total_partner_rows, observed, MAX_ANSWER_ROWS as usize,
        );
        let limit = u32::try_from(remaining).unwrap_or(MAX_ANSWER_ROWS);
        Self::seed_query(RankedSeedReadKind::PartnerRows, predicate, Shape::Rows {
            project: fetch_projection.clone(), order: partner.right_order.clone(), limit, after: after.clone(),
        })
    }
}

/// Keep the entire fetched image for equality across repeated roles. The
/// payload moves once, split between the live entry and seed-only fields.
struct SharedSeedRow {
    retained: Arc<RankedEntry<Row>>,
    hidden: BTreeMap<String, Value>,
}

type SharedSeedRows = BTreeMap<TableName, BTreeMap<RankedRowKey, SharedSeedRow>>;

impl SharedSeedRow {
    /// Compare the intersection in both directions so an absent cell cannot
    /// masquerade as an explicit null. System fields have passed check_clear_row.
    fn agrees(&self, ranked: &Projection, partner: &Projection, row: &Row, origin: AdapterOrigin) -> bool {
        let retained = &self.retained.row.columns;
        self.retained.origin == origin
            && retained.iter().chain(&self.hidden)
                .all(|(name, value)| !partner.keeps(name) || row.columns.get(name) == Some(value))
            && row.columns.iter().all(|(name, value)| !ranked.keeps(name)
                || retained.get(name).or_else(|| self.hidden.get(name)) == Some(value))
    }
}

fn intern_seed_row(
    rows: &mut SharedSeedRows,
    table: &TableName,
    key: &RankedRowKey,
    mut entry: RankedEntry<Row>,
    projection: &Projection,
    remaining: u64,
) -> Result<(Arc<RankedEntry<Row>>, u64), RefillReason> {
    use std::collections::btree_map::Entry;
    match rows.entry(table.clone()).or_default().entry(key.clone()) {
        Entry::Occupied(slot) => {
            let prior = slot.get();
            let columns = &entry.row.columns;
            if columns.len() != prior.retained.row.columns.len() + prior.hidden.len()
                || prior.hidden.iter().any(|(name, value)| columns.get(name) != Some(value))
            {
                return Err(RefillReason::FusedRankShift);
            }
            entry.row = projection.apply(entry.row);
            if prior.retained.as_ref() != &entry {
                return Err(RefillReason::FusedRankShift);
            }
            Ok((Arc::clone(&prior.retained), 0))
        }
        Entry::Vacant(slot) => {
            // Charge the unsplit row once, including all scoring and filter
            // values, plus the Arc counters and seed-only map header.
            let payload = sum_bytes(&[entry.held_bytes(), 16, std::mem::size_of::<BTreeMap<String, Value>>() as u64])?;
            if payload > remaining {
                return Err(RefillReason::MemoryBound);
            }
            let hidden = entry.row.columns.extract_if(.., |name, _| !projection.keeps(name)).collect();
            let retained = Arc::new(entry);
            slot.insert(SharedSeedRow { retained: Arc::clone(&retained), hidden });
            Ok((retained, payload))
        }
    }
}

/// Pure, sans-IO state machine driving native indexed seeding and refill for any
/// [`RankedStateSpec`] at one held consistent cut under a strict `max_bytes` ceiling.
pub struct RankedSeedSession {
    spec: RankedStateSpec,
    max_bytes: u64,
    retained_bytes: u64,
    shared_rows: SharedSeedRows,
    legs: Vec<SeedLegState>,
}

impl RankedSeedSession {
    pub fn new(spec: RankedStateSpec, max_bytes: u64) -> Result<Self, RefillReason> {
        let requirements = spec.requirements()?;
        let mut legs = Vec::new();
        build_seed_legs(&spec, &requirements, &mut legs)?;
        Ok(Self { spec, max_bytes, retained_bytes: 0, shared_rows: BTreeMap::new(), legs })
    }

    pub fn spec(&self) -> &RankedStateSpec {
        &self.spec
    }

    pub fn max_bytes(&self) -> u64 {
        self.max_bytes
    }

    pub fn retained_bytes(&self) -> u64 {
        self.retained_bytes
    }

    pub fn remaining_bytes(&self) -> u64 {
        ranked_seed_step::remaining(self.max_bytes, self.retained_bytes)
    }

    /// Tighten the session's byte ceiling after a live quota reduction.
    ///
    /// If already-retained seed buffers exceed `next_max_bytes`, all buffered rows are
    /// immediately cleared and `Err(RefillReason::MemoryBound)` is returned.
    pub fn tighten_max_bytes(&mut self, next_max_bytes: u64) -> Result<(), RefillReason> {
        match ranked_state_step::decide_tighten_ceiling(self.max_bytes, next_max_bytes, self.retained_bytes) {
            ranked_state_step::TightenVerdict::Keep(bound) => {
                self.max_bytes = bound;
                Ok(())
            }
            ranked_state_step::TightenVerdict::ClearAndRefuse(bound) => {
                self.max_bytes = bound;
                self.clear();
                Err(RefillReason::MemoryBound)
            }
        }
    }

    /// Suggest a bounded pre-fetch byte tranche for the next page on `leg_index`,
    /// never exceeding `remaining_cap.min(self.remaining_bytes())` and avoiding
    /// over-reserving the full account on small or sparse watches.
    pub fn suggested_page_bytes(&self, leg_index: usize, remaining_cap: u64) -> u64 {
        let cap = ranked_seed_step::page_cap(remaining_cap, self.remaining_bytes());
        if cap == 0 {
            return 0;
        }
        let Some(leg) = self.legs.get(leg_index) else {
            return ranked_seed_step::page_cap(INITIAL_SEED_PAGE_BYTES, cap);
        };
        if matches!(leg, SeedLegState::PartnerDescribe { .. }) {
            return ranked_seed_step::page_cap(INITIAL_DESCRIBE_PAGE_BYTES, cap);
        }
        let Some((remaining_rows, observed_items)) = leg.window_progress() else {
            return ranked_seed_step::page_cap(INITIAL_SEED_PAGE_BYTES, cap);
        };
        if observed_items == 0 {
            return ranked_seed_step::page_cap(INITIAL_SEED_PAGE_BYTES, cap);
        }
        let total_items: usize = self.legs.iter().map(SeedLegState::observed_items).sum();
        super::seed_tranche::tranche(
            cap, self.retained_bytes, total_items, remaining_rows, INITIAL_SEED_PAGE_BYTES, INITIAL_DESCRIBE_PAGE_BYTES,
        )
    }

    /// Dynamic buffers outside operator entries. Walk borrowed keys only, including
    /// the seed-only interning index (never charge its Arc payload a second time).
    pub fn buffered_bytes(&self) -> Result<u64, RefillReason> {
        let mut bytes = self.retained_bytes;
        for (table, rows) in &self.shared_rows {
            bytes = sum_bytes(&[bytes, table.schema.len() as u64, table.name.len() as u64,
                rtdb_typed_model::workspace::entry_bytes::<TableName, BTreeMap<RankedRowKey, SharedSeedRow>>() as u64])?;
            for key in rows.keys() {
                bytes = sum_bytes(&[bytes, key_bytes(key)?,
                    rtdb_typed_model::workspace::entry_bytes::<RankedRowKey, SharedSeedRow>() as u64])?;
            }
        }
        for leg in &self.legs {
            bytes = Self::buffered_page_bytes(leg, bytes)?;
            if let SeedLegState::Text { statistics: Some(stats), .. } = leg {
                bytes = sum_bytes(&[bytes, std::mem::size_of_val(stats.frequencies.as_slice()) as u64])?;
            }
            match leg {
                SeedLegState::Spatial { unseen_cutoff: Some((_, key)), .. }
                | SeedLegState::Text { unseen_cutoff: Some((_, key)), .. }
                | SeedLegState::Vector { unseen_cutoff: Some((_, key)), .. } =>
                    bytes = sum_bytes(&[bytes, key_bytes(key)?])?,
                _ => {}
            }
        }
        Ok(bytes)
    }

    /// The caller holds the page, including its row payload, cursor and metadata.
    /// Reserve only additional keys, slots and scoring scratch before ingest.
    pub fn ranked_growth_bytes(&self, index: usize, page: &RankedSeedPage) -> Result<u64, RefillReason> {
        let (predicate, terms, split) = self.growth_inputs(index)?;
        let mut bytes = 0;
        let mut scratch = 0;
        for ((row, _), _) in &page.rows {
            // Predicate evaluation borrows the row but may clone a field.
            let table = &predicate.table;
            if predicate.filter.is_some() {
                for value in row.columns.values() {
                    scratch = scratch.max(value.held_bytes() as u64);
                }
            }
            // While fields move, old and new map slots can overlap. The page
            // already funds the names and values, which are never cloned.
            if let Some(projection) = split {
                let slots = row.columns.keys().filter(|name| !projection.keeps(name)).count();
                bytes = sum_bytes(&[bytes, times(slots as u64, rtdb_typed_model::workspace::entry_bytes::<String, Value>() as u64)?])?;
            }
            // item, seen, rank comparison, previous rank and optional intern key
            let key = sum_bytes(&[row.id.len() as u64, row.place.len() as u64])?;
            bytes = sum_bytes(&[bytes, times(key, 5)?, table.schema.len() as u64,
                table.name.len() as u64, 1024, times(terms as u64, 32)?])?;
        }
        sum_bytes(&[bytes, scratch])
    }

    /// Predicate construction, Store conversion and in-flight request copies.
    pub fn read_scratch_bytes(&self) -> Result<u64, RefillReason> {
        let Some(next) = self.legs.iter().find(|leg| !leg.is_done()) else { return Ok(0) };
        let mut bytes = Self::query_scratch(next)?;
        match next {
            SeedLegState::PartnerRows { cached_keys, after, .. } => {
                for key in cached_keys {
                    bytes = sum_bytes(&[bytes, key.as_value().held_bytes() as u64, 128])?;
                }
                if let Some(cursor) = after {
                    bytes = sum_bytes(&[bytes, keyset_held_bytes(cursor)?])?;
                }
            }
            SeedLegState::Spatial { after: Some(cursor), .. }
            | SeedLegState::Vector { after: Some(cursor), .. }
            | SeedLegState::Text { after: Some(cursor), .. } => {
                bytes = sum_bytes(&[bytes, rtdb_typed_model::query::checked_ranked_cursor_bytes(cursor).ok_or(RefillReason::MemoryBound)?])?;
            }
            _ => {}
        }
        times(sum_bytes(&[bytes, 512])?, 4)
    }

    /// Bound eligibility, visible keys, operator construction and fused candidates
    /// from borrowed rows. Building a distinct-key set here would itself need a grant.
    pub fn estimated_finish_bytes(&self) -> Result<u64, RefillReason> {
        let (left, partner) = match &self.spec {
            RankedStateSpec::Joined { left, partner } => (left.as_ref(), Some(partner)),
            spec => (spec, None),
        };
        let mut bytes = 64;
        let mut add = |key: &RankedRowKey, row: &Row, table: &TableName| -> Result<(), RefillReason> {
            let identity = sum_bytes(&[key_bytes(key)?, table.schema.len() as u64, table.name.len() as u64])?;
            // Moved payload, overlapping seed vector and ordered operator nodes.
            bytes = sum_bytes(&[bytes, times(identity, 3)?, 512])?;
            if let RankedStateSpec::Fused { legs, .. } = left {
                // candidate map, sorted candidates, current window and current top
                let slot = sum_bytes(&[identity, 256, times(legs.len() as u64, 8)?])?;
                bytes = sum_bytes(&[bytes, times(slot, 4)?])?;
            }
            if let Some(partner) = partner {
                let key = partner.left_column(table)?.borrowed_bytes(row)?;
                bytes = sum_bytes(&[bytes, times(sum_bytes(&[key, 128])?, 3)?])?;
            }
            Ok(())
        };
        for leg in &self.legs {
            Self::visit_seed_rows(leg, &mut add)?;
        }
        bytes = self.add_partner_finish_bytes(bytes, partner)?;
        Ok(bytes)
    }

    fn buffered_page_bytes(leg: &SeedLegState, mut bytes: u64) -> Result<u64, RefillReason> {
        match leg {
            SeedLegState::PartnerDescribe { .. } => {}
            SeedLegState::PartnerRows { cached_keys, prev_keyset, after, .. } => {
                for key in cached_keys {
                    bytes = sum_bytes(&[bytes, key.as_value().held_bytes() as u64, 64])?;
                }
                for cursor in prev_keyset.iter().chain(after) {
                    bytes = sum_bytes(&[bytes, keyset_held_bytes(cursor)?])?;
                }
            }
            SeedLegState::Spatial { seen, after, .. }
            | SeedLegState::Text { seen, after, .. }
            | SeedLegState::Vector { seen, after, .. } => {
                for key in seen {
                    bytes = sum_bytes(&[bytes, key_bytes(key)?, 128])?;
                }
                if let Some(cursor) = after {
                    bytes = sum_bytes(&[bytes, rtdb_typed_model::query::checked_ranked_cursor_bytes(cursor)
                        .ok_or(RefillReason::MemoryBound)?])?;
                }
            }
        }
        Ok(bytes)
    }

    fn growth_inputs(&self, index: usize) -> Result<(&Predicate, usize, Option<&Projection>), RefillReason> {
        Ok(match self.legs.get(index) {
            Some(SeedLegState::Spatial { leg, shared, retained_projection, .. }) =>
                (&leg.predicate, 0, shared.then_some(retained_projection)),
            Some(SeedLegState::Vector { leg, shared, retained_projection, .. }) =>
                (&leg.predicate, 0, shared.then_some(retained_projection)),
            Some(SeedLegState::Text { leg, terms, shared, retained_projection, .. }) =>
                (&leg.predicate, terms.len(), shared.then_some(retained_projection)),
            _ => return Err(RefillReason::InvalidSeed),
        })
    }

    fn query_scratch(next: &SeedLegState) -> Result<u64, RefillReason> {
        Ok(match next {
            SeedLegState::Spatial { leg, fetch_projection, .. } =>
                sum_bytes(&[spatial_bytes(leg)?, projection_bytes(fetch_projection)?])?,
            SeedLegState::Vector { leg, fetch_projection, .. } =>
                sum_bytes(&[vector_bytes(leg)?, projection_bytes(fetch_projection)?])?,
            SeedLegState::Text { leg, fetch_projection, .. } =>
                sum_bytes(&[text_bytes(leg)?, projection_bytes(fetch_projection)?])?,
            SeedLegState::PartnerDescribe { partner, .. } =>
                sum_bytes(&[partner.predicate.table.name.len() as u64, partner.predicate.table.schema.len() as u64])?,
            SeedLegState::PartnerRows { partner, fetch_projection, .. } =>
                sum_bytes(&[times(partner_bytes(partner)?, 2)?, projection_bytes(fetch_projection)?])?,
        })
    }

    fn visit_seed_rows(
        leg: &SeedLegState, add: &mut impl FnMut(&RankedRowKey, &Row, &TableName) -> Result<(), RefillReason>,
    ) -> Result<(), RefillReason> {
        match leg {
            SeedLegState::Spatial { leg, items, .. } => {
                for (key, _, entry) in items { add(key, &entry.row, &leg.predicate.table)?; }
            }
            SeedLegState::Vector { leg, items, .. } => {
                for (key, _, entry) in items { add(key, &entry.row, &leg.predicate.table)?; }
            }
            SeedLegState::Text { leg, items, .. } => {
                for (key, _, entry) in items { add(key, &entry.row, &leg.predicate.table)?; }
            }
            _ => {}
        }
        Ok(())
    }

    fn add_partner_finish_bytes(&self, mut bytes: u64, partner: Option<&JoinedPartnerSpec>) -> Result<u64, RefillReason> {
        if let Some(partner) = partner.filter(|p| p.supports_partner_repair()) {
            let rows = self.legs.iter().find_map(|leg| match leg {
                SeedLegState::PartnerRows { by_row, .. } => Some(by_row.len()),
                _ => None,
            }).unwrap_or(0);
            bytes = sum_bytes(&[bytes, times(rows as u64, 64)?, times(partner.pair_limit as u64, 64)?])?;
        }
        Ok(bytes)
    }

    /// Return the next native RTDB read required at the held cut, or [`RankedSeedStep::Ready`].
    pub fn next_step(&self) -> RankedSeedStep {
        for (leg_index, leg) in self.legs.iter().enumerate() {
            if !leg.is_done() {
                let (kind, query) = leg.next_read();
                return RankedSeedStep::Read {
                    leg_index,
                    kind,
                    query,
                    max_page_bytes: self.remaining_bytes(),
                };
            }
        }
        RankedSeedStep::Ready
    }

    /// Release every buffered row immediately (used on memory refusal or cancellation).
    pub fn clear(&mut self) {
        for leg in &mut self.legs {
            leg.clear();
        }
        self.shared_rows.clear();
        self.retained_bytes = 0;
    }

    /// Ingest the partner `Shape::Describe` answer for a `Joined` watch. `left` holds the definitions of the left tables at the
    /// same cut. A join whose left column can hold a value that the partner's column can't is refused here, and so is one whose
    /// left column has no definition: no row that is written later ends the watch by its type.
    pub fn ingest_describe(
        &mut self,
        leg_index: usize,
        described: &Described,
        left: &[&TableDef],
    ) -> Result<(), RefillReason> {
        if let Err(reason) = ingest_describe_inner(&self.spec, &mut self.legs, leg_index, described, left) {
            self.clear();
            return Err(reason);
        }
        let meta_bytes = u64::try_from(std::mem::size_of::<RankedIndexVersion>()).map_err(|_| {
            self.clear();
            RefillReason::MemoryBound
        })?;
        match admit_bytes(self.retained_bytes, meta_bytes, self.max_bytes) {
            Ok(next) => {
                self.retained_bytes = next;
                Ok(())
            }
            Err(reason) => {
                self.clear();
                Err(reason)
            }
        }
    }

    /// Ingest one native RTDB `Shape::Rows` partner page (`RankedSeedReadKind::PartnerRows`)
    /// at the held cut.
    ///
    /// * Soundness errors (custody/valid-time/expiry, predicate mismatch, key outside
    ///   `cached_keys`, duplicate row, or out-of-order keyset) clear the session and fail closed.
    /// * Bounded capacity overflow (`max_partner_fanout_per_key`, `max_total_partner_rows`,
    ///   `MAX_SEED_PAGES`, or `max_bytes` during partner seeding) degrades cleanly to guard-only
    ///   mode (`partner_complete = false`), releasing all buffered partner bytes from
    ///   `self.retained_bytes` while preserving the completed left legs.
    ///
    /// The caller already owns the decoded page. Grant cumulative extra bytes
    /// above that page and the prior session before even constructing a key.
    pub fn ingest_partner_rows(
        &mut self,
        leg_index: usize,
        rows: Vec<AdapterRow>,
        resume: Option<Keyset>,
        grant: impl FnMut(u64) -> bool,
    ) -> Result<(), RefillReason> {
        match ingest_partner_rows_inner(self, leg_index, rows, resume, grant) {
            Ok(next_retained) => {
                self.retained_bytes = next_retained;
                Ok(())
            }
            Err(reason) => {
                self.clear();
                Err(reason)
            }
        }
    }

    /// Ingest one native RTDB indexed ranked page (`Shape::Spatial`, exact `Shape::Vector`,
    /// or exact pattern-free `Shape::Text`) at the held cut.
    ///
    /// Enforces scope-safe `RankedPage.meta`, index-version consistency across pages,
    /// unit/valid-time/expiry clearness, exact score agreement, and pre-insertion memory bounds.
    pub fn ingest_ranked_page(
        &mut self,
        leg_index: usize,
        page: impl Into<RankedSeedPage>,
        vector_served: Option<VectorServed>,
    ) -> Result<(), RefillReason> {
        let page = page.into();
        let Some(meta) = page.meta else {
            self.clear();
            return Err(RefillReason::IndexVersionChanged);
        };
        let Some(leg) = self.legs.get_mut(leg_index) else {
            self.clear();
            return Err(RefillReason::InvalidSeed);
        };
        if leg.is_done() {
            self.clear();
            return Err(RefillReason::InvalidSeed);
        }

        let max_bytes = self.max_bytes;
        let retained = self.retained_bytes;

        match ingest_ranked_page_inner(
            leg,
            &meta,
            page.rows,
            page.resume,
            vector_served,
            &mut self.shared_rows,
            retained,
            max_bytes,
        ) {
            Ok(next_retained) => {
                self.retained_bytes = next_retained;
                Ok(())
            }
            Err(reason) => {
                self.clear();
                Err(reason)
            }
        }
    }

    /// Finalize a completed seed session into a live [`MaintainedRankedState`] by moving
    /// all retained rows (zero per-leg row clones).
    pub fn finish(mut self) -> Result<MaintainedRankedState, RefillReason> {
        if !matches!(self.next_step(), RankedSeedStep::Ready) {
            return Err(RefillReason::InvalidSeed);
        }
        // Drop seed-only fields before constructing the standing operators.
        self.shared_rows.clear();
        let max_bytes = self.max_bytes;
        let spec = self.spec;
        let mut legs = self.legs.into_iter();
        let inner = build_inner_from_seed(&spec, max_bytes, &mut legs)?;
        if legs.next().is_some() {
            return Err(RefillReason::InvalidSeed);
        }
        let retained = inner.checked_retained_bytes()?;
        if retained > max_bytes {
            return Err(RefillReason::MemoryBound);
        }
        let fingerprint = compute_answer_fingerprint(&inner, spec.ranked_projection());
        Ok(MaintainedRankedState {
            spec,
            max_bytes,
            inner,
            retained,
            cached_fingerprint: fingerprint,
            poisoned: None,
        })
    }
}

/// 32-byte canonical digest of a [`MaintainedRankedState`]'s observable top-`limit` answer
/// (including order, scores, origins, output-projected columns, truncation, and served counters).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct RankedAnswerFingerprint([u8; 32]);

impl RankedAnswerFingerprint {
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

/// The output of a join that its snapshot shows whole, or none where it shows the left side alone.
fn shown_join<'a>(
    left: &RankedInner, join_state: &'a MaintainedRankedJoinState<Arc<RankedEntry<Row>>>,
) -> Option<&'a ComputedJoinOutput<Arc<RankedEntry<Row>>>> {
    let output = join_state.current_output();
    match ranked_state_step::joined_snapshot_mode(
        join_state.is_partner_complete(), left.is_complete(), left.truncated(), output.is_some(),
    ) {
        ranked_state_step::JoinedSnapshotMode::Full => output,
        _ => None,
    }
}

fn fused_snapshot_bytes(
    operator: &MaintainedExactFusedTopK<Arc<RankedEntry<Row>>>, projection: &RankedProjection,
) -> Result<u64, RefillReason> {
    let mut total = 0;
    for entry in operator.pre_require_all_window() {
        let row = projected_entry_bytes(projection.output_for_table(&entry.table), &entry.row);
        // Two lengths of values in memory never add up past `usize::MAX`.
        let meta = ranked_change_step::fused_entry_bytes(
            std::mem::size_of::<FusedTopEntry<RankedEntry<Row>>>(),
            entry.table.schema.len() + entry.table.name.len(),
            entry.id.len() + entry.place.len(),
            entry.ranks.len(),
            std::mem::size_of::<Option<u32>>(),
        ).ok_or(RefillReason::MemoryBound)?;
        total = ranked_change_step::entry_added(total, meta as u64, row).ok_or(RefillReason::MemoryBound)?;
    }
    Ok(total)
}

/// The bytes of a joined snapshot whose left side has `total` bytes.
fn joined_snapshot_bytes(
    out: &ComputedJoinOutput<Arc<RankedEntry<Row>>>, mut total: u64,
) -> Result<u64, RefillReason> {
    let slot = std::mem::size_of::<(usize, Option<RankedEntry<Row>>)>() as u64;
    for (_, right) in &out.pairs {
        let held = right.as_ref().map_or(0, |entry| entry.held_bytes());
        total = ranked_change_step::entry_added(total, slot, held).ok_or(RefillReason::MemoryBound)?;
    }
    Ok(total)
}

fn fused_shown<R>(
    operator: &MaintainedExactFusedTopK<Arc<RankedEntry<Row>>>, projection: &RankedProjection,
    show: &impl Fn(&Projection, bool, &RankedEntry<Row>) -> RankedEntry<R>,
) -> RankedSnapshot<R> {
    RankedSnapshot::Fused {
        entries: operator
            .pre_require_all_window()
            .iter()
            .map(|entry| FusedTopEntry {
                table: entry.table.clone(),
                place: entry.place.clone(),
                id: entry.id.clone(),
                score: entry.score,
                ranks: entry.ranks.clone(),
                row: show(projection.output_for_table(&entry.table), projection.include_origin, &entry.row),
            })
            .collect(),
        pre_require_all_truncated: operator.pre_require_all_truncated(),
        leg_truncated: operator.leg_truncated().to_vec(),
        leg_served: operator.leg_served().to_vec(),
    }
}

fn joined_left<R>(left: RankedSnapshot<R>, complete: bool, truncated: bool) -> RankedSnapshot<R> {
    RankedSnapshot::JoinedLeft { left: Box::new(left), left_complete: complete && !truncated }
}

fn joined_shown<R>(
    left: RankedSnapshot<R>, out: &ComputedJoinOutput<Arc<RankedEntry<Row>>>,
    show: &impl Fn(&Projection, bool, &RankedEntry<Row>) -> RankedEntry<R>,
) -> RankedSnapshot<R> {
    RankedSnapshot::Joined {
        left: Box::new(left),
        pairs: out
            .pairs
            .iter()
            .map(|(ord, right)| (*ord, right.as_ref().map(|entry| show(&Projection::All, true, entry))))
            .collect(),
        omitted: out.omitted,
        has_more: out.has_more,
        left_complete: true,
    }
}

pub(super) fn check_spatial_versions<R: Clone + PartialEq>(
    operator: &mut MaintainedTopK<Rank, RankedRowKey, R>, held: &RankedIndexVersion,
    versions: &[RankedIndexVersion],
) -> Result<(), RefillReason> {
    match ranked_state_step::check_spatial_version(
        operator.is_poisoned(),
        versions.len(),
        versions.first().is_some_and(|version| version == held),
    ) {
        ranked_state_step::VersionGate::Poisoned => Err(RefillReason::Poisoned),
        ranked_state_step::VersionGate::Changed => {
            operator.invalidate_with(RefillReason::IndexVersionChanged);
            Err(RefillReason::IndexVersionChanged)
        }
        ranked_state_step::VersionGate::Ok => Ok(()),
    }
}

/// Checks the versions of a join, the last of which is the partner's. Where one side fails, both are given up.
fn check_joined_versions(
    left: &mut RankedInner, join_state: &mut MaintainedRankedJoinState<Arc<RankedEntry<Row>>>,
    versions: &[RankedIndexVersion],
) -> Result<(), RefillReason> {
    let Some((right_version, left_versions)) = versions.split_last() else {
        left.invalidate_with(RefillReason::IndexVersionChanged);
        join_state.invalidate_with(RefillReason::IndexVersionChanged);
        return Err(RefillReason::IndexVersionChanged);
    };
    if let Err(reason) = left.check_index_versions(left_versions) {
        join_state.invalidate_with(reason);
        return Err(reason);
    }
    if let Err(reason) = join_state.check_right_version(right_version) {
        left.invalidate_with(reason);
        return Err(reason);
    }
    Ok(())
}

/// What a repair rebuilds for each row of a commit group and for each resident row.
struct RepairShape<'a> {
    left: &'a RankedInner,
    partner: Option<&'a JoinedPartnerSpec>,
    legs: u64,
    terms: u64,
    touches_left: bool,
}

impl RepairShape<'_> {
    // Rebuilding ordered keys, fused windows and visible join keys can
    // touch old residents. None of their Arc payloads is copied.
    fn resident_bytes(&self, table: &TableName, row: &Row) -> Result<u64, RefillReason> {
        let key = sum_bytes(&[table.schema.len() as u64, table.name.len() as u64,
            row.id.len() as u64, row.place.len() as u64])?;
        let mut size = times(sum_bytes(&[key, 128])?, 2)?;
        if self.touches_left {
            // apply_consolidated overlaps previous and next snapshots with
            // negative and positive deltas. Only fused entries use Arc.
            let payload = ranked_change_step::copied_bytes(self.legs, row.held_bytes() as u64);
            let snapshot = sum_bytes(&[key, payload, 128, times(self.terms, 16)?])?;
            size = sum_bytes(&[size, times(snapshot, 4)?])?;
        }
        if self.legs > 1 {
            size = sum_bytes(&[size, times(sum_bytes(&[key, 256, times(self.legs, 8)?])?, 4)?])?;
        }
        if let Some(p) = self.partner {
            size = sum_bytes(&[size, times(sum_bytes(&[p.left_column(table)?.borrowed_bytes(row)?, 64])?, 2)?])?;
        }
        Ok(size)
    }

    fn event_bytes(&self, event: &RankedChangeEvent) -> Result<u64, RefillReason> {
        let (table, before, after) = match event {
            RankedChangeEvent::Put { table, before, after } => (table, before, Some(&after.row)),
            RankedChangeEvent::Delete { table, before, .. } => (table, before, None),
            _ => return Ok(0),
        };
        let mut bytes = 0;
        for row in before.iter().chain(after) {
            if let Some(p) = self.partner.filter(|p| &p.predicate.table == table) {
                let demand = partner_seed_entry_bytes(p, row)?;
                bytes = sum_bytes(&[bytes, demand.index, demand.payload, 512])?;
            }
            if self.left.watches_table(table) {
                let slots = sum_bytes(&[self.resident_bytes(table, row)?, 1024])?;
                bytes = sum_bytes(&[bytes, times(slots, self.legs)?, times(self.terms, 32)?,
                    row.held_bytes() as u64])?;
            }
        }
        Ok(bytes)
    }
}

/// One admitted typed change event delivered to [`MaintainedRankedState::step_page`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RankedChangeEvent {
    /// An opaque dependency of the interpretation of this watch changed.
    /// The caller projects its own domain changes into the ordered group.
    DependencyChanged,
    Put {
        table: TableName,
        after: RankedEntry<Row>,
        /// Empty asserts no previous match in the leg's admitted coverage, including predicate entry.
        /// Resolve unknown history before constructing this event or deliver Touched to force refill.
        /// Text coverage includes nonwinning corpus members before output filtering.
        before: Vec<Row>,
    },
    Delete {
        table: TableName,
        place: Vec<u8>,
        id: Vec<u8>,
        /// Readable selected prior images (empty or mismatched signals
        /// a before-image gap and forces [`RefillReason::MissingPriorImage`]).
        before: Vec<Row>,
    },
    /// Key-only notification without full row images (forces [`RefillReason::MissingPriorImage`]).
    Touched {
        table: TableName,
        place: Vec<u8>,
    },
    /// Schema/index redefinition on `table` (forces [`RefillReason::IndexVersionChanged`]).
    Schema {
        table: TableName,
    },
    /// Erasure event or erased address (forces [`RefillReason::ErasureInvalidated`]).
    Erased {
        table: Option<TableName>,
    },
}

/// One committed transaction group in a [`RankedChangePage`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RankedCommitGroup {
    /// True iff this commit group carries clear erasure status (no erasures or unknown status).
    pub erasure_clear: bool,
    pub events: Vec<RankedChangeEvent>,
}

/// One ordered change page stepped into [`MaintainedRankedState::step_page`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RankedChangePage {
    pub restored: bool,
    pub groups: Vec<RankedCommitGroup>,
}

/// Outcome of stepping [`MaintainedRankedState::step_page`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RankedStateStep {
    /// The answer after the page has the digest of the answer before it. The digest covers all that
    /// [`MaintainedRankedState::snapshot_answer`] shows, except the origins where the projection does not include them.
    /// Over several groups it compares the two ends only, so an answer that changes and changes back is quiet. To learn
    /// which commit changed the answer, step one group at a time.
    Quiet,
    /// Observable top-`limit` answer, truncation, or counters changed; carries O(1) updated digest.
    Changed {
        fingerprint: RankedAnswerFingerprint,
    },
    /// Maintenance ended and all retained state has been zeroed; caller must refill natively.
    NeedsRefill(RefillReason),
}

struct FusedCeiling {
    table: TableName,
    column: String,
    query: Vec<f32>,
    within: F64,
}

enum FusedLegRuntime {
    Spatial {
        leg: SpatialLegSpec,
        scorer: SpatialRowScorer,
        retained_projection: Projection,
    },
    Vector {
        leg: VectorLegSpec,
        query_f32: Vec<f32>,
        retained_projection: Projection,
    },
    Text {
        leg: TextLegSpec,
        query: TextQuery,
        terms: Vec<TextTermSpec>,
        retained_projection: Projection,
    },
}

enum RankedInner {
    Spatial {
        leg: SpatialLegSpec,
        scorer: SpatialRowScorer,
        retained_projection: Projection,
        index_version: RankedIndexVersion,
        operator: MaintainedTopK<Rank, RankedRowKey, RankedEntry<Row>>,
    },
    Vector {
        leg: VectorLegSpec,
        query_f32: Vec<f32>,
        retained_projection: Projection,
        operator: MaintainedExactVectorTopK<RankedEntry<Row>>,
    },
    Text {
        leg: TextLegSpec,
        query: TextQuery,
        terms: Vec<TextTermSpec>,
        retained_projection: Projection,
        operator: MaintainedExactTextTopK<RankedEntry<Row>>,
    },
    Fused {
        legs: Vec<FusedLegRuntime>,
        ceilings: Vec<FusedCeiling>,
        operator: MaintainedExactFusedTopK<Arc<RankedEntry<Row>>>,
    },
    Joined {
        left: Box<RankedInner>,
        partner: JoinedPartnerSpec,
        guard_projection: RankedProjection,
        join_state: MaintainedRankedJoinState<Arc<RankedEntry<Row>>>,
    },
}

impl RankedInner {
    fn checked_retained_bytes(&self) -> Result<u64, RefillReason> {
        match self {
            Self::Spatial { operator, .. } => sum_bytes(&[
                operator.retained_bytes(),
                ranked_index_bytes(operator.resident_entries(), operator.cutoff())?,
            ]),
            Self::Vector { operator, .. } => sum_bytes(&[
                operator.retained_bytes(),
                ranked_index_bytes(operator.resident_entries(), operator.cutoff())?,
            ]),
            Self::Text { operator, .. } => sum_bytes(&[
                operator.retained_bytes(),
                ranked_index_bytes(operator.resident_entries(), operator.cutoff())?,
                std::mem::size_of_val(operator.statistics().frequencies.as_slice()) as u64,
            ]),
            Self::Fused { operator, .. } => {
                operator.retained_bytes_dedup_checked(|entry| entry.held_bytes())
            }
            Self::Joined { left, join_state, .. } => left
                .checked_retained_bytes()?
                .checked_add(join_state.retained_bytes_dedup_checked(|entry| entry.held_bytes())?)
                .ok_or(RefillReason::MemoryBound),
        }
    }

    fn is_complete(&self) -> bool {
        match self {
            Self::Spatial { operator, .. } => operator.is_complete(),
            Self::Vector { operator, .. } => operator.is_complete(),
            Self::Text { operator, .. } => operator.is_complete(),
            Self::Fused { operator, .. } => operator.all_legs_complete(),
            Self::Joined { left, .. } => left.is_complete(),
        }
    }

    fn truncated(&self) -> bool {
        match self {
            Self::Spatial { operator, .. } => operator.truncated(),
            Self::Vector { operator, .. } => operator.truncated(),
            Self::Text { operator, .. } => operator.truncated(),
            Self::Fused { operator, .. } => operator.pre_require_all_truncated(),
            Self::Joined { left, join_state, .. } => {
                left.truncated() || join_state.current_output().is_some_and(|out| out.has_more)
            }
        }
    }

    fn is_poisoned(&self) -> bool {
        match self {
            Self::Spatial { operator, .. } => operator.is_poisoned(),
            Self::Vector { operator, .. } => operator.is_poisoned(),
            Self::Text { operator, .. } => operator.is_poisoned(),
            Self::Fused { operator, .. } => operator.is_poisoned(),
            Self::Joined { left, join_state, .. } => {
                left.is_poisoned() || join_state.is_poisoned()
            }
        }
    }

    fn invalidate_with(&mut self, reason: RefillReason) {
        match self {
            Self::Spatial { operator, .. } => operator.invalidate_with(reason),
            Self::Vector { operator, .. } => operator.invalidate_with(reason),
            Self::Text { operator, .. } => operator.invalidate_with(reason),
            Self::Fused { operator, .. } => operator.invalidate_with(reason),
            Self::Joined { left, join_state, .. } => {
                left.invalidate_with(reason);
                join_state.invalidate_with(reason);
            }
        }
    }

    fn snapshot_bytes_checked(&self, projection: &RankedProjection) -> Result<u64, RefillReason> {
        match self {
            Self::Spatial { leg, operator, .. } => {
                let output = projection.output_for_table(&leg.predicate.table);
                operator.snapshot_bytes_checked(|key, _, entry| {
                    projected_entry_row_bytes(key, output, entry)
                })
            }
            Self::Vector { leg, operator, .. } => {
                let output = projection.output_for_table(&leg.predicate.table);
                operator.snapshot_bytes_checked(|key, _, entry| {
                    projected_entry_row_bytes(key, output, entry)
                })
            }
            Self::Text { leg, operator, .. } => {
                let output = projection.output_for_table(&leg.predicate.table);
                operator.snapshot_bytes_checked(|key, _, entry| {
                    projected_entry_row_bytes(key, output, entry)
                })
            }
            Self::Fused { operator, .. } => fused_snapshot_bytes(operator, projection),
            Self::Joined { left, guard_projection, join_state, .. } => match shown_join(left, join_state) {
                Some(out) => joined_snapshot_bytes(out, left.snapshot_bytes_checked(projection)?),
                // Guard-only `JoinedLeft` callers still need the left join key column to run
                // native right-side Store probes (`ranked_join.rs`), so preserve it alongside
                // output columns in both snapshot bytes and snapshot materialization.
                None => left.snapshot_bytes_checked(guard_projection),
            },
        }
    }

    fn snapshot_answer(&self, projection: &RankedProjection) -> RankedSnapshot<Row> {
        self.shown(projection, &|output, _, entry| RankedEntry { row: output.copy(&entry.row), origin: entry.origin })
    }

    /// The snapshot under `projection`, whose entries are what `show` makes of each held entry, its output projection and
    /// whether its origin is observable. The answer and its digest are both built here.
    fn shown<R>(
        &self, projection: &RankedProjection, show: &impl Fn(&Projection, bool, &RankedEntry<Row>) -> RankedEntry<R>,
    ) -> RankedSnapshot<R> {
        let project = |table: &TableName, entry: &RankedEntry<Row>|
            show(projection.output_for_table(table), projection.include_origin, entry);
        match self {
            Self::Spatial { leg, operator, .. } => RankedSnapshot::Spatial {
                entries: operator.top_entries().map(|(_, rank, entry)| (project(&leg.predicate.table, entry), rank.score)).collect(),
                truncated: operator.truncated(),
            },
            Self::Vector { leg, operator, .. } => RankedSnapshot::Vector {
                entries: operator.top_entries().map(|(_, score, entry)| (project(&leg.predicate.table, entry), score)).collect(),
                truncated: operator.truncated(),
                served: operator.counter(),
            },
            Self::Text { leg, operator, .. } => RankedSnapshot::Text {
                entries: operator.top_entries().map(|(_, score, entry)| (project(&leg.predicate.table, entry), score)).collect(),
                truncated: operator.truncated(),
                mode: operator.mode(),
                statistics: projection.include_statistics.then(|| operator.statistics().clone()),
            },
            Self::Fused { operator, .. } => fused_shown(operator, projection, show),
            Self::Joined { left, guard_projection, join_state, .. } => match shown_join(left, join_state) {
                Some(out) => joined_shown(left.shown(projection, show), out, show),
                None => joined_left(left.shown(guard_projection, show), join_state.is_left_complete(), left.truncated()),
            },
        }
    }

    /// Visits every row that the operators of a left side hold, until one visit fails.
    fn visit_resident(
        &self, visit: &mut impl FnMut(&TableName, &Row) -> Result<(), RefillReason>,
    ) -> Result<(), RefillReason> {
        match self {
            Self::Spatial { leg, operator, .. } =>
                operator.resident_entries().try_for_each(|(_, _, entry)| visit(&leg.predicate.table, &entry.row)),
            Self::Vector { leg, operator, .. } =>
                operator.resident_entries().try_for_each(|(_, _, entry)| visit(&leg.predicate.table, &entry.row)),
            Self::Text { leg, operator, .. } =>
                operator.resident_entries().try_for_each(|(_, _, entry)| visit(&leg.predicate.table, &entry.row)),
            Self::Fused { operator, .. } => {
                let mut result = Ok(());
                operator.visit_resident_rows(|table, entry| {
                    result = result.and_then(|()| visit(table, &entry.row));
                });
                result
            }
            Self::Joined { .. } => Err(RefillReason::InvalidSeed),
        }
    }

    /// How many legs rank the rows, and how many terms their texts are searched for.
    fn leg_counts(&self) -> Result<(u64, u64), RefillReason> {
        match self {
            Self::Fused { legs, .. } => {
                let mut terms = 0;
                for leg in legs {
                    if let FusedLegRuntime::Text { terms: words, .. } = leg {
                        terms = sum_bytes(&[terms, words.len() as u64])?;
                    }
                }
                Ok((legs.len() as u64, terms))
            }
            Self::Text { terms, .. } => Ok((1, terms.len() as u64)),
            Self::Spatial { .. } | Self::Vector { .. } | Self::Joined { .. } => Ok((1, 0)),
        }
    }

    fn collect_resident_join_keys(&self, partner: &JoinedPartnerSpec) -> Result<BTreeSet<WrittenValue>, RefillReason> {
        let mut keys = BTreeSet::new();
        self.visit_resident(&mut |table: &TableName, row: &Row| {
            keys.extend(partner.left_key(table, row)?);
            Ok(())
        })?;
        Ok(keys)
    }

    /// Keep a slot for each visible hit, including null and missing keys.
    fn left_visible_join_keys(&self, partner: &JoinedPartnerSpec) -> Result<Vec<Option<WrittenValue>>, RefillReason> {
        match self {
            Self::Spatial { leg, operator, .. } => operator.top_entries()
                .map(|(_, _, entry)| partner.left_key(&leg.predicate.table, &entry.row))
                .collect(),
            Self::Vector { leg, operator, .. } => operator.top_entries()
                .map(|(_, _, entry)| partner.left_key(&leg.predicate.table, &entry.row))
                .collect(),
            Self::Text { leg, operator, .. } => operator.top_entries()
                .map(|(_, _, entry)| partner.left_key(&leg.predicate.table, &entry.row))
                .collect(),
            Self::Fused { operator, .. } => operator.snapshot().iter()
                .map(|entry| partner.left_key(&entry.table, &entry.row.row))
                .collect(),
            Self::Joined { .. } => Err(RefillReason::InvalidSeed),
        }
    }

    fn check_index_versions(&mut self, versions: &[RankedIndexVersion]) -> Result<(), RefillReason> {
        let changed = RefillReason::IndexVersionChanged;
        let only = versions.first().filter(|_| ranked_change_step::is_one_index(versions.len()));
        match self {
            Self::Spatial { index_version, operator, .. } => check_spatial_versions(operator, index_version, versions),
            Self::Vector { operator, .. } => match only {
                Some(version) => operator.check_index_version(version),
                None => { operator.invalidate_with(changed); Err(changed) }
            },
            Self::Text { operator, .. } => match only {
                Some(version) => operator.check_index_version(version),
                None => { operator.invalidate_with(changed); Err(changed) }
            },
            Self::Fused { operator, .. } => operator.check_leg_versions(versions),
            Self::Joined { left, join_state, .. } => check_joined_versions(left, join_state, versions),
        }
    }

    fn watches_table(&self, table: &TableName) -> bool {
        match self {
            Self::Spatial { leg, .. } => &leg.predicate.table == table,
            Self::Vector { leg, .. } => &leg.predicate.table == table,
            Self::Text { leg, .. } => &leg.predicate.table == table,
            Self::Fused { legs, .. } => legs.iter().any(|leg| match leg {
                FusedLegRuntime::Vector { leg, .. } => &leg.predicate.table == table,
                FusedLegRuntime::Text { leg, .. } => &leg.predicate.table == table,
                FusedLegRuntime::Spatial { leg, .. } => &leg.predicate.table == table,
            }),
            Self::Joined { left, partner, .. } => {
                &partner.predicate.table == table || left.watches_table(table)
            }
        }
    }

    /// Apply one already-clear commit group's events. Returns `Ok(true)` iff the observable
    /// ranked output may have changed, `Ok(false)` if proven quiet, or `Err(reason)` if
    /// refilling or rebaselining is required. After an error parts of the state can be stepped and others not, so
    /// [`MaintainedRankedState::step_page`] invalidates the whole of it.
    fn step_group(&mut self, events: &[RankedChangeEvent], max_bytes: u64) -> Result<bool, RefillReason> {
        self.refuse_voided(events)?;
        match self {
            Self::Spatial { leg, scorer, retained_projection, operator, .. } =>
                step_spatial(leg, scorer, retained_projection, operator, events),
            Self::Vector { leg, query_f32, retained_projection, operator } =>
                step_vector(leg, query_f32, retained_projection, operator, events),
            Self::Text { leg, query, terms, retained_projection, operator } =>
                step_text(leg, query, terms, retained_projection, operator, events),
            Self::Fused { legs, ceilings, operator } => step_fused(legs, ceilings, operator, events, max_bytes),
            Self::Joined { left, partner, join_state, .. } => step_joined(left, partner, join_state, events, max_bytes),
        }
    }

    /// Refuses a group with an event across which this state keeps nothing.
    fn refuse_voided(&self, events: &[RankedChangeEvent]) -> Result<(), RefillReason> {
        for event in events {
            let notice = match event {
                RankedChangeEvent::Erased { .. } => Notice::Erased,
                RankedChangeEvent::Schema { table } =>
                    Notice::Schema { watched: self.watches_table(table) },
                RankedChangeEvent::DependencyChanged => Notice::DependencyChanged,
                RankedChangeEvent::Put { .. } | RankedChangeEvent::Delete { .. }
                | RankedChangeEvent::Touched { .. } => Notice::Row,
            };
            match voided(notice) {
                None => {}
                Some(Void::Erased) => return Err(RefillReason::ErasureInvalidated),
                Some(Void::Redefined) => return Err(RefillReason::IndexVersionChanged),
            }
        }
        Ok(())
    }

    /// Whether `event` changes a row of a table that this state watches.
    fn watches_row_of(&self, event: &RankedChangeEvent) -> bool {
        match event {
            RankedChangeEvent::Put { table, .. } | RankedChangeEvent::Delete { table, .. }
            | RankedChangeEvent::Touched { table, .. } => self.watches_table(table),
            RankedChangeEvent::DependencyChanged | RankedChangeEvent::Schema { .. } | RankedChangeEvent::Erased { .. } => false,
        }
    }

    fn shows_all_left(&self) -> bool {
        ranked_seed_step::left_covered(self.is_complete(), self.truncated())
    }
}

type SpatialChange<R> = TopKChange<Rank, RankedRowKey, R>;
type JoinState = MaintainedRankedJoinState<Arc<RankedEntry<Row>>>;

fn step_spatial(
    leg: &SpatialLegSpec, scorer: &SpatialRowScorer, projection: &Projection,
    operator: &mut MaintainedTopK<Rank, RankedRowKey, RankedEntry<Row>>, events: &[RankedChangeEvent],
) -> Result<bool, RefillReason> {
    let changes = spatial_changes(leg, scorer, operator, events, |_, after| projected(projection, after))?;
    if changes.is_empty() {
        return Ok(false);
    }
    match operator.apply_batch(changes, ranked_entry_row_bytes) {
        TopKStep::Quiet => Ok(false),
        TopKStep::Changed { .. } => Ok(true),
        TopKStep::NeedsRefill(reason) => Err(reason),
    }
}

fn spatial_changes<R: Clone + PartialEq>(
    leg: &SpatialLegSpec, scorer: &SpatialRowScorer, operator: &MaintainedTopK<Rank, RankedRowKey, R>,
    events: &[RankedChangeEvent], mut kept: impl FnMut(usize, &RankedEntry<Row>) -> R,
) -> Result<Vec<SpatialChange<R>>, RefillReason> {
    let tests = ranked_tests(&leg.predicate)?;
    let mut changes = Vec::new();
    for (ordinal, event) in events.iter().enumerate() {
        let Some((seen, images)) = seen(&leg.predicate, event)? else { continue };
        match told(seen) {
            Told::Nothing => {}
            Told::Left => changes.extend(spatial_departures(&images)),
            Told::Refill | Told::Put(_, Prior::Unknown) | Told::Deleted { known: false, .. } => {
                return Err(RefillReason::MissingPriorImage);
            }
            Told::Deleted { at: RankedRowAt { id, place }, known: true } => {
                changes.push(TopKChange::Delete { key: (id.clone(), place.clone()) });
            }
            Told::Put(after, prior) => {
                let held = operator.contains_key(&(after.row.id.clone(), after.row.place.clone()));
                changes.extend(spatial_put(&tests, scorer, after, prior, held, &images, || kept(ordinal, after))?);
            }
        }
    }
    Ok(changes)
}

/// The deletions of the rows that left, each of them by its own image.
fn spatial_departures<R>(images: &[&Row]) -> Vec<SpatialChange<R>> {
    images.iter().map(|prior| TopKChange::Delete { key: (prior.id.clone(), prior.place.clone()) }).collect()
}

/// What a covered put does, after the departure of a row that it moved. `held` says that the window has a row at its address.
fn spatial_put<R>(
    tests: &SpatialTests<'_>, scorer: &SpatialRowScorer, after: &RankedEntry<Row>,
    prior: Prior, held: bool, images: &[&Row], kept: impl FnOnce() -> R,
) -> Result<Vec<SpatialChange<R>>, RefillReason> {
    // A held row contradicts the event that says no row was there.
    if ranked_state_w29_step::contradicts_absence(prior == Prior::Absent, held) {
        return Err(RefillReason::MissingPriorImage);
    }
    let mut changes = if prior == Prior::Moved { spatial_departures(images) } else { Vec::new() };
    let rank = if tests.check(&after.row).map_err(|_| RefillReason::InvalidSeed)? {
        scorer.score_row(&after.row).map_err(|_| RefillReason::InvalidSeed)?
    } else {
        None
    };
    let key = (after.row.id.clone(), after.row.place.clone());
    changes.push(match rank {
        Some(rank) => TopKChange::Upsert { key, score: rank, row: kept() },
        None => TopKChange::Delete { key },
    });
    Ok(changes)
}

fn step_vector(
    leg: &VectorLegSpec, query_f32: &[f32], projection: &Projection,
    operator: &mut MaintainedExactVectorTopK<RankedEntry<Row>>, events: &[RankedChangeEvent],
) -> Result<bool, RefillReason> {
    let tests = ranked_tests(&leg.predicate)?;
    let batch = row_changes(
        &leg.predicate, events, |row| eval_vector_row(&tests, leg, query_f32, row), |_, after, _| projected(projection, after),
    )?;
    if batch.is_empty() {
        return Ok(false);
    }
    match operator.apply_batch(batch, ranked_entry_row_bytes) {
        ExactVectorStep::Quiet => Ok(false),
        ExactVectorStep::Changed { .. } => Ok(true),
        ExactVectorStep::NeedsRefill(reason) => Err(reason),
    }
}

fn step_text(
    leg: &TextLegSpec, query: &TextQuery, terms: &[TextTermSpec], projection: &Projection,
    operator: &mut MaintainedExactTextTopK<RankedEntry<Row>>, events: &[RankedChangeEvent],
) -> Result<bool, RefillReason> {
    let tests = ranked_tests(&leg.predicate)?;
    let batch = row_changes(
        &leg.predicate, events, |row| eval_text_row(&tests, leg, query, terms, row), |_, after, _| projected(projection, after),
    )?;
    if batch.is_empty() {
        return Ok(false);
    }
    match operator.apply_batch(batch, ranked_entry_row_bytes) {
        ExactTextStep::Quiet => Ok(false),
        ExactTextStep::Changed { .. } => Ok(true),
        ExactTextStep::NeedsRefill(reason) => Err(reason),
    }
}

/// The changes of one fused leg, and how many there are.
fn fused_leg_change(
    leg: &FusedLegRuntime, slot: usize, operator: &MaintainedExactFusedTopK<Arc<RankedEntry<Row>>>,
    events: &[RankedChangeEvent], shared: &mut SharedEntries,
) -> Result<(FusedLegChange<Arc<RankedEntry<Row>>>, usize), RefillReason> {
    match leg {
        FusedLegRuntime::Spatial { leg, scorer, retained_projection } => {
            let batch = spatial_changes(leg, scorer, operator.spatial_window(slot)?, events,
                |ordinal, after| shared.entry(&leg.predicate.table, ordinal, retained_projection, after))?;
            let changes = batch.len();
            Ok((FusedLegChange::Spatial(batch), changes))
        }
        FusedLegRuntime::Vector { leg, query_f32, retained_projection } => {
            let tests = ranked_tests(&leg.predicate)?;
            let batch = row_changes(
                &leg.predicate, events, |row| eval_vector_row(&tests, leg, query_f32, row),
                |ordinal, after, _| shared.entry(&leg.predicate.table, ordinal, retained_projection, after),
            )?;
            let changes = batch.len();
            Ok((FusedLegChange::Vector(batch), changes))
        }
        FusedLegRuntime::Text { leg, query, terms, retained_projection } => {
            let tests = ranked_tests(&leg.predicate)?;
            let batch = row_changes(
                &leg.predicate, events, |row| eval_text_row(&tests, leg, query, terms, row),
                |ordinal, after, _| shared.entry(&leg.predicate.table, ordinal, retained_projection, after),
            )?;
            let changes = batch.len();
            Ok((FusedLegChange::Text(batch), changes))
        }
    }
}

fn step_fused(
    legs: &[FusedLegRuntime], ceilings: &[FusedCeiling],
    operator: &mut MaintainedExactFusedTopK<Arc<RankedEntry<Row>>>, events: &[RankedChangeEvent], max_bytes: u64,
) -> Result<bool, RefillReason> {
    let mut shared = SharedEntries::default();
    let mut leg_batches = Vec::with_capacity(legs.len());
    let mut any_non_empty = false;
    for (slot, leg) in legs.iter().enumerate() {
        let (change, changes) = fused_leg_change(leg, slot, operator, events, &mut shared)?;
        any_non_empty = ranked_state_w29_step::any_change(any_non_empty, changes);
        leg_batches.push(change);
    }
    if !any_non_empty {
        return Ok(false);
    }
    let changed = match operator.apply_batch(
        leg_batches, arc_ranked_entry_row_bytes, |table, entry| check_fused_ceilings(ceilings, table, &entry.row),
    ) {
        FusedTopKStep::Quiet => false,
        FusedTopKStep::Changed { .. } => true,
        FusedTopKStep::NeedsRefill(reason) => return Err(reason),
    };
    within_bound(operator.retained_bytes_dedup_checked(|entry| entry.held_bytes()), max_bytes)?;
    Ok(changed)
}

fn step_joined(
    left: &mut RankedInner, partner: &JoinedPartnerSpec, join_state: &mut JoinState,
    events: &[RankedChangeEvent], max_bytes: u64,
) -> Result<bool, RefillReason> {
    // A sparse join can read beyond the maintained left prefix. Even a
    // quiet top-k edit there can alter the first page of eligible pairs.
    let touches_left = events.iter().any(|event| left.watches_row_of(event));
    if ranked_state_w31_step::reaches_past_left(left.shows_all_left(), touches_left) {
        return Err(RefillReason::PartnerMutation);
    }
    let partner_changes = partner_row_changes(partner, events)?;
    let left_changed = left.step_group(events, max_bytes)?;
    let visible = retire_unused_keys(left, partner, join_state, left_changed)?;
    let partner_repaired = repair_partner(join_state, partner_changes)?;
    let recomputed = match joined_step(join_state.is_partner_complete(), left_changed, partner_repaired) {
        JoinedStep::Refill => return Err(RefillReason::PartnerMutation),
        JoinedStep::Quiet => return Ok(false),
        JoinedStep::Guard => {
            join_state.update_guard_left_keys(left.shows_all_left(), left.collect_resident_join_keys(partner)?);
            false
        }
        JoinedStep::Recompute => recompute_pairs(left, partner, join_state, visible, left_changed)?,
    };
    within_bound(joined_retained(left, join_state), max_bytes)?;
    Ok(recomputed)
}

/// Retires unused buckets before the additions of a commit, so only keys that are still referenced at the new cut consume
/// partner slots. The answer holds the keys that the left side shows, where the commit can have changed them.
fn retire_unused_keys(
    left: &RankedInner, partner: &JoinedPartnerSpec, join_state: &mut JoinState, left_changed: bool,
) -> Result<Option<Vec<Option<WrittenValue>>>, RefillReason> {
    if !ranked_state_w29_step::reads_visible_keys(left_changed, join_state.is_partner_complete()) {
        return Ok(None);
    }
    if !left.shows_all_left() {
        return Err(RefillReason::PartnerMutation);
    }
    let keys = left.left_visible_join_keys(partner)?;
    let active = keys.iter().flatten().cloned().collect::<BTreeSet<_>>();
    if !active.is_subset(join_state.left_keys()) {
        return Err(RefillReason::PartnerKeyUncached);
    }
    join_state.prune_unused_left_keys(&active);
    Ok(Some(keys))
}

fn repair_partner(
    join_state: &mut JoinState, changes: Vec<JoinedPartnerRowChange<Arc<RankedEntry<Row>>>>,
) -> Result<bool, RefillReason> {
    if changes.is_empty() {
        return Ok(false);
    }
    match join_state.step_partner_changes(changes) {
        PartnerRepairStep::Quiet => Ok(false),
        PartnerRepairStep::Repaired => Ok(true),
        PartnerRepairStep::Rebaseline(reason) => Err(reason),
    }
}

fn recompute_pairs(
    left: &RankedInner, partner: &JoinedPartnerSpec, join_state: &mut JoinState,
    visible: Option<Vec<Option<WrittenValue>>>, left_changed: bool,
) -> Result<bool, RefillReason> {
    let keys = match visible {
        Some(keys) => keys,
        None => left.left_visible_join_keys(partner)?,
    };
    Ok(ranked_state_w29_step::output_changed(join_state.recompute_output(&keys)?, left_changed))
}

fn joined_retained(left: &RankedInner, join_state: &JoinState) -> Result<u64, RefillReason> {
    let left = left.checked_retained_bytes()?;
    let joined = join_state.retained_bytes_dedup_checked(|entry| entry.held_bytes())?;
    left.checked_add(joined).ok_or(RefillReason::MemoryBound)
}

fn within_bound(retained: Result<u64, RefillReason>, max_bytes: u64) -> Result<(), RefillReason> {
    match retained {
        Ok(bytes) if bytes <= max_bytes => Ok(()),
        _ => Err(RefillReason::MemoryBound),
    }
}

/// Unified passive RTDB maintained state covering `Spatial`, `Vector`, `Text`, `Fused`, and `Joined`.
pub struct MaintainedRankedState {
    spec: RankedStateSpec,
    max_bytes: u64,
    inner: RankedInner,
    retained: u64,
    cached_fingerprint: RankedAnswerFingerprint,
    poisoned: Option<RefillReason>,
}

impl MaintainedRankedState {
    pub fn spec(&self) -> &RankedStateSpec {
        &self.spec
    }

    pub fn max_bytes(&self) -> u64 {
        self.max_bytes
    }

    pub fn retained_bytes(&self) -> u64 {
        if self.poisoned.is_some() {
            0
        } else {
            self.retained
        }
    }

    /// Additional demand above the standing state and the already admitted
    /// native event images. Share the partner cost model with seed admission.
    pub fn repair_growth_bytes(&self, group: &RankedCommitGroup) -> Result<u64, RefillReason> {
        let (left, partner, mut bytes) = match &self.inner {
            RankedInner::Joined { left, partner, join_state, .. } => {
                let pointers = times(join_state.partner_row_count() as u64, 64)?;
                let pairs = times(partner.pair_limit as u64, 64)?;
                (left.as_ref(), Some(partner), sum_bytes(&[pointers, pairs])?)
            }
            inner => (inner, None, 0),
        };
        let (legs, terms) = left.leg_counts()?;
        let touches_left = group.events.iter().any(|event| match event {
            RankedChangeEvent::Put { table, .. } | RankedChangeEvent::Delete { table, .. } =>
                left.watches_table(table),
            _ => false,
        });
        let shape = RepairShape { left, partner, legs, terms, touches_left };
        left.visit_resident(&mut |table: &TableName, row: &Row| {
            bytes = sum_bytes(&[bytes, shape.resident_bytes(table, row)?])?;
            Ok(())
        })?;
        for event in &group.events {
            bytes = sum_bytes(&[bytes, shape.event_bytes(event)?])?;
        }
        Ok(bytes)
    }

    pub fn is_poisoned(&self) -> bool {
        self.poisoned.is_some() || self.inner.is_poisoned()
    }

    pub fn is_complete(&self) -> bool {
        !self.is_poisoned() && self.inner.is_complete()
    }

    pub fn truncated(&self) -> bool {
        !self.is_poisoned() && self.inner.truncated()
    }

    /// True iff this is a `Joined` state holding a complete bounded partner index locally.
    pub fn is_partner_complete(&self) -> bool {
        !self.is_poisoned()
            && matches!(
                &self.inner,
                RankedInner::Joined { left, join_state, .. }
                    if ranked_seed_step::partner_covered(join_state.is_partner_complete(), left.is_complete(), left.truncated())
            )
    }

    /// O(1) cached digest of the observable top-`limit` answer (zero row cloning).
    pub fn answer_fingerprint(&self) -> RankedAnswerFingerprint {
        self.cached_fingerprint
    }

    /// Checked byte estimate for [`Self::snapshot_answer`] without cloning any row.
    /// Callers MUST reserve this budget before invoking [`Self::snapshot_answer`].
    pub fn snapshot_bytes_checked(&self) -> Result<u64, RefillReason> {
        if self.is_poisoned() {
            return Ok(0);
        }
        self.inner.snapshot_bytes_checked(self.spec.ranked_projection())
    }

    /// Materialise the current certified top-`limit` answer projected to `spec.ranked_projection()`.
    pub fn snapshot_answer(&self) -> RankedSnapshot<Row> {
        self.inner.snapshot_answer(self.spec.ranked_projection())
    }

    /// Verify all bound index versions (and absence of approximate router activation on exact legs).
    pub fn check_index_versions(
        &mut self,
        current: &[RankedIndexVersion],
    ) -> Result<(), RefillReason> {
        if self.is_poisoned() {
            return Err(RefillReason::Poisoned);
        }
        if let Err(reason) = self.inner.check_index_versions(current) {
            self.poisoned = Some(reason);
            return Err(reason);
        }
        Ok(())
    }

    /// Immediately zero all retained rows and poison on restore discontinuity.
    pub fn handle_restore(&mut self) {
        self.inner.invalidate_with(RefillReason::RestoreInvalidated);
        self.poisoned = Some(RefillReason::RestoreInvalidated);
    }

    /// Immediately zero all retained rows and poison on erasure or unit-bearing write.
    pub fn handle_erasure(&mut self) {
        self.inner.invalidate_with(RefillReason::ErasureInvalidated);
        self.poisoned = Some(RefillReason::ErasureInvalidated);
    }

    /// Immediately zero all retained rows and poison with a specific [`RefillReason`].
    pub fn invalidate_with(&mut self, reason: RefillReason) {
        self.inner.invalidate_with(reason);
        self.poisoned = Some(reason);
    }

    fn apply_groups(&mut self, page: &RankedChangePage) -> Result<bool, RefillReason> {
        let mut any_step_changed = false;
        for group in &page.groups {
            if !group.erasure_clear {
                self.handle_erasure();
                return Err(RefillReason::ErasureInvalidated);
            }
            match self.inner.step_group(&group.events, self.max_bytes) {
                Ok(false) => {}
                Ok(true) => any_step_changed = true,
                Err(reason) => {
                    self.invalidate_with(reason);
                    return Err(reason);
                }
            }
        }
        Ok(any_step_changed)
    }

    /// Step one ordered [`RankedChangePage`] atomically across all commit groups.
    ///
    /// * Quiet steps never clone rows or recompute the fingerprint.
    /// * Changed steps recompute the 32-byte fingerprint once without cloning rows.
    /// * Any refill condition zeroes all retained state and poisons before returning.
    pub fn step_page(&mut self, page: &RankedChangePage) -> RankedStateStep {
        match ranked_state_step::decide_page_gate(self.is_poisoned(), page.restored) {
            ranked_state_step::PageGate::Poisoned => return RankedStateStep::NeedsRefill(RefillReason::Poisoned),
            ranked_state_step::PageGate::Restored => {
                self.handle_restore();
                return RankedStateStep::NeedsRefill(RefillReason::RestoreInvalidated);
            }
            ranked_state_step::PageGate::Proceed => {}
        }

        let prev_fingerprint = self.cached_fingerprint;
        let any_step_changed = match self.apply_groups(page) {
            Ok(changed) => changed,
            Err(reason) => return RankedStateStep::NeedsRefill(reason),
        };

        self.finish_page(any_step_changed, prev_fingerprint)
    }

    fn finish_page(&mut self, any_step_changed: bool, prev_fingerprint: RankedAnswerFingerprint) -> RankedStateStep {
        // Deduplication allocates a pointer set. Do this under the group
        // grant, including quiet repairs, never on a later budget lookup.
        match self.inner.checked_retained_bytes() {
            Ok(bytes) if bytes <= self.max_bytes => self.retained = bytes,
            _ => {
                self.invalidate_with(RefillReason::MemoryBound);
                return RankedStateStep::NeedsRefill(RefillReason::MemoryBound);
            }
        }
        if !any_step_changed {
            return RankedStateStep::Quiet;
        }
        let next_fingerprint =
            compute_answer_fingerprint(&self.inner, self.spec.ranked_projection());
        self.cached_fingerprint = next_fingerprint;
        match ranked_state_step::decide_fingerprint_verdict(any_step_changed, next_fingerprint == prev_fingerprint) {
            ranked_state_step::FingerprintVerdict::Quiet => RankedStateStep::Quiet,
            ranked_state_step::FingerprintVerdict::Changed => RankedStateStep::Changed { fingerprint: next_fingerprint },
        }
    }
}

// ── Helpers ─────────────────────────────────────────────────────────────────

fn projection_with_keys(projection: &RankedProjection, partner: &JoinedPartnerSpec) -> RankedProjection {
    let mut result = projection.clone();
    for (table, column) in &partner.left_key_columns {
        if let Projection::Columns(names) = result.per_table.entry(table.clone())
            .or_insert_with(|| projection.output.clone())
        {
            names.extend(column.fields().map(str::to_owned));
        }
    }
    result
}

fn build_partner_seed_predicate(
    partner: &JoinedPartnerSpec,
    keys: &BTreeSet<WrittenValue>,
) -> Option<Predicate> {
    if !ranked_seed_step::key_count_valid(keys.len(), MAX_FILTER_TERMS) {
        return None;
    }
    let key_column = match &partner.right_key_column {
        JoinKeyColumn::Id | JoinKeyColumn::Utf8Id => Column::Id,
        JoinKeyColumn::Field(name) | JoinKeyColumn::NullableField { name, .. } => Column::Field(name.clone()),
        JoinKeyColumn::Place => return None,
    };
    let key_filter = Filter::In {
        column: key_column,
        values: keys.iter().map(|key| key.as_value().clone()).collect(),
    };
    let mut predicate = partner.predicate.clone();
    predicate.filter = Some(match predicate.filter {
        Some(existing) => Filter::And(vec![existing, key_filter]),
        None => key_filter,
    });
    Some(predicate)
}

/// Whether a column of the type `held` has no value outside the type `ty`.
fn holds_all(ty: &ColumnType, held: &ColumnType) -> bool {
    match (ty, held) {
        (ColumnType::Decimal { precision, scale }, ColumnType::Decimal { precision: narrow, scale: same }) =>
            ranked_state_step::decimal_holds_all(*precision, *scale, *narrow, *same),
        _ => ty == held,
    }
}

/// The type of a join key column of the table that `def` defines.
fn key_column_type(column: &JoinKeyColumn, def: Option<&TableDef>) -> Result<ColumnType, RefillReason> {
    match column {
        JoinKeyColumn::Id => Ok(ColumnType::Id),
        JoinKeyColumn::Utf8Id => Ok(ColumnType::Utf8),
        JoinKeyColumn::Place => Ok(ColumnType::Binary),
        JoinKeyColumn::Field(name) | JoinKeyColumn::NullableField { name, .. } =>
            def.and_then(|def| def.column(name)).map(|column| column.ty.clone()).ok_or(RefillReason::InvalidJoinKey),
    }
}

/// Refuses a join whose columns could give a key that no partner is found by, or none that has an order.
fn check_key_types(partner: &JoinedPartnerSpec, right: &TableDef, left: &[&TableDef]) -> Result<(), RefillReason> {
    // A place joins any key that has an order.
    let probed = match &partner.right_key_column {
        JoinKeyColumn::Place => None,
        column => Some(key_column_type(column, Some(right))?),
    };
    for (table, column) in &partner.left_key_columns {
        let held = key_column_type(column, left.iter().find(|def| def.table == *table).copied())?;
        let unordered = [Some(&held), probed.as_ref()].into_iter().flatten()
            .any(|ty| KeyWithoutOrder::of_column("", ty).is_some());
        if ranked_change_step::refuses_columns(unordered, probed.as_ref().map(|ty| holds_all(ty, &held))) {
            return Err(RefillReason::InvalidJoinKey);
        }
    }
    Ok(())
}

/// Refuses a partner table that is not the one the join was made for. `rows` is the leg that reads it.
fn check_described(
    partner: &JoinedPartnerSpec, described: &Described, rows: Option<&SeedLegState>, left: &[&TableDef],
) -> Result<(), RefillReason> {
    if !ranked_state_step::partner_describe_eligible(
        described.def.table == partner.predicate.table,
        described.def.valid_time(),
        described.def.expires,
        partner.right_key_column.fields().all(|name| described.def.column(name).is_some()),
    ) {
        return Err(RefillReason::IndexVersionChanged);
    }
    check_key_types(partner, &described.def, left)?;
    if let Some(SeedLegState::PartnerRows { fetch_projection, .. }) = rows
        && (check_order(&partner.right_order, &described.def).is_err()
            || fetch_projection.check(&described.def).is_err())
    {
        return Err(RefillReason::IndexVersionChanged);
    }
    Ok(())
}

/// Refuses a key that the partner's column cannot hold. A partner row is matched by the key's own value, which stands for the
/// join only where both columns have one type.
fn check_seed_keys<'k>(
    partner: &JoinedPartnerSpec, def: &TableDef, mut keys: impl Iterator<Item = &'k WrittenValue>,
) -> Result<(), RefillReason> {
    let column = partner.right_key_column.declared_field().and_then(|name| def.column(name));
    if column.is_some_and(|field| keys.any(|key| !field.ty.admits(key.as_value()))) {
        return Err(RefillReason::InvalidJoinKey);
    }
    Ok(())
}

/// Begins the read of the partners of `keys`, or ends the leg `rows` where there is none to read.
fn seed_partner_rows(rows: Option<&mut SeedLegState>, keys: Option<BTreeSet<WrittenValue>>, def: &TableDef) {
    let Some(SeedLegState::PartnerRows { partner, cached_keys, partner_complete, done, .. }) = rows else { return };
    let probes = keys.as_ref().and_then(|keys| build_partner_seed_predicate(partner, keys))
        .is_some_and(|predicate| predicate.check(def).is_ok());
    let seed = ranked_change_step::partner_seed(keys.as_ref().map(BTreeSet::len), probes);
    cached_keys.clear();
    *partner_complete = matches!(seed, PartnerSeed::Complete);
    *done = true;
    if let (PartnerSeed::Probe, Some(keys)) = (seed, keys) {
        *cached_keys = keys;
        *done = false;
    }
}

fn ingest_describe_inner(
    spec: &RankedStateSpec,
    legs: &mut [SeedLegState],
    leg_index: usize,
    described: &Described,
    left: &[&TableDef],
) -> Result<(), RefillReason> {
    if !ranked_seed_step::describe_ready(leg_index, legs.len(), legs.iter().take(leg_index).all(SeedLegState::is_done)) {
        return Err(RefillReason::InvalidSeed);
    }
    let (preceding, tail) = legs.split_at_mut(leg_index);
    let (describe_leg, after_describe) = tail.split_first_mut().ok_or(RefillReason::InvalidSeed)?;
    let SeedLegState::PartnerDescribe { partner, version, done } = describe_leg else {
        return Err(RefillReason::InvalidSeed);
    };
    if *done {
        return Err(RefillReason::InvalidSeed);
    }
    check_described(partner, described, after_describe.first(), left)?;
    let identity = partner_schema_identity(described, partner.right_index.as_deref())
        .ok_or(RefillReason::IndexVersionChanged)?;
    *version = Some(RankedIndexVersion {
        table_generation: 0,
        projection_identity: identity,
        router_generation: None,
    });
    *done = true;

    let keys = seed_left_join_eligibility(spec, preceding, partner)?;
    check_seed_keys(partner, &described.def, keys.iter().flatten())?;
    seed_partner_rows(after_describe.first_mut(), keys, &described.def);
    Ok(())
}

/// The projection of the ranked leg before the partner side that reads the same table.
fn ranked_fetch_of<'a>(legs: &'a [SeedLegState], table: &TableName) -> Option<&'a Projection> {
    legs.iter().find_map(|leg| match leg {
        SeedLegState::Spatial { leg, fetch_projection, .. } if &leg.predicate.table == table => Some(fetch_projection),
        SeedLegState::Text { leg, fetch_projection, .. } if &leg.predicate.table == table => Some(fetch_projection),
        SeedLegState::Vector { leg, fetch_projection, .. } if &leg.predicate.table == table => Some(fetch_projection),
        _ => None,
    })
}

/// What the seed of a partner side has read so far, with the bytes that the whole session retains.
struct PartnerSlots<'a> {
    after: &'a mut Option<Keyset>,
    cached_keys: &'a mut BTreeSet<WrittenValue>,
    prev_keyset: &'a mut Option<Keyset>,
    partners_by_key: &'a mut BTreeMap<WrittenValue, BTreeMap<PartnerPlace, PartnerStored<Arc<RankedEntry<Row>>>>>,
    by_row: &'a mut BTreeMap<RankedRowKey, (WrittenValue, PartnerPlace)>,
    partner_retained_bytes: &'a mut u64,
    partner_complete: &'a mut bool,
    done: &'a mut bool,
    retained: u64,
}

impl PartnerSlots<'_> {
    /// Ends the partner side without its rows, so the join only guards it. The answer is what the session retains then.
    fn degrade(self) -> u64 {
        let restored = self.retained.saturating_sub(*self.partner_retained_bytes);
        *self.partner_retained_bytes = 0;
        *self.after = None;
        self.cached_keys.clear();
        *self.prev_keyset = None;
        self.partners_by_key.clear();
        self.by_row.clear();
        *self.partner_complete = false;
        *self.done = true;
        restored
    }

    /// Takes `added` bytes of the session for one more row, or refuses where they do not fit within `max_bytes`.
    fn charge(&mut self, added: u64, max_bytes: u64) -> bool {
        let next = admit_bytes(self.retained, added, max_bytes).ok().zip(self.partner_retained_bytes.checked_add(added));
        let Some((retained, partner)) = next else { return false };
        self.retained = retained;
        *self.partner_retained_bytes = partner;
        true
    }

    /// Ends a page that was read whole.
    fn close(self, resume: Option<Keyset>, max_total: usize) -> u64 {
        match ranked_state_step::partner_resume_action(resume.is_some(), self.by_row.len(), max_total) {
            ranked_state_step::PartnerResume::Degrade => return self.degrade(),
            ranked_state_step::PartnerResume::Continue => *self.after = resume,
            ranked_state_step::PartnerResume::Complete => {
                *self.partner_complete = true;
                *self.done = true;
            }
        }
        self.retained
    }
}

/// The scratch space of one page of partner rows, which its caller grants row by row.
#[derive(Default)]
struct PartnerScratch {
    index: u64,
    previous: u64,
}

/// Where a partner row belongs: its join key, its own key and its position.
type PartnerRowPlace = (WrittenValue, RankedRowKey, Keyset);

/// Judges the rows of one page of partner rows. `shared` holds the rows that a ranked leg read of the same table.
struct PartnerReader<'a> {
    tests: SpatialTests<'a>,
    partner: &'a JoinedPartnerSpec,
    fetch: &'a Projection,
    ranked_fetch: Option<&'a Projection>,
    shared: Option<&'a BTreeMap<RankedRowKey, SharedSeedRow>>,
    max_bytes: u64,
}

impl PartnerReader<'_> {
    /// Asks for the scratch space to judge `row`. The old comparison key survives until replacement. Prior-page keys
    /// are already held. The row payload moves from the caller's page.
    fn reserve(
        &self, scratch: &mut PartnerScratch, demand: &PartnerDemand, row: &Row, grant: &mut impl FnMut(u64) -> bool,
    ) -> Result<(), RefillReason> {
        scratch.index = sum_bytes(&[scratch.index, demand.index])?;
        let widest = self.partner.predicate.filter.as_ref()
            .and_then(|_| row.columns.values().map(|value| value.held_bytes() as u64).max());
        let compared = ranked_state_w31_step::comparison_scratch(demand.previous, widest);
        if !grant(sum_bytes(&[scratch.index, scratch.previous, compared])?) {
            return Err(RefillReason::MemoryBound);
        }
        scratch.previous = demand.previous;
        Ok(())
    }

    /// The place of a row that the partner side selects, once it agrees with every other read of it.
    fn place(&self, slots: &PartnerSlots<'_>, row: &Row, origin: AdapterOrigin) -> Result<PartnerRowPlace, RefillReason> {
        let partner = self.partner;
        if !ranked_state_w29_step::partner_row_is_selected(partner.predicate.admits_place(&row.place), self.tests.check(row).map_err(|_| RefillReason::InvalidSeed)?) {
            return Err(RefillReason::InvalidSeed);
        }
        let join_key = partner.right_key(row)?.ok_or(RefillReason::InvalidSeed)?;
        if !slots.cached_keys.contains(&join_key) {
            return Err(RefillReason::InvalidSeed);
        }
        let row_key = (row.id.clone(), row.place.clone());
        if let Some(prior) = self.shared.and_then(|rows| rows.get(&row_key))
            && !prior.agrees(self.ranked_fetch.ok_or(RefillReason::InvalidSeed)?, self.fetch, row, origin)
        {
            return Err(RefillReason::FusedRankShift);
        }
        let keyset = Keyset::of_page(&partner.right_order, row, true, false);
        let follows = slots.prev_keyset.as_ref().map(|prev| Keyset::compare(&partner.right_order, prev, &keyset).is_lt());
        if !ranked_state_w31_step::partner_row_fits(follows, slots.by_row.contains_key(&row_key)) {
            return Err(RefillReason::InvalidSeed);
        }
        Ok((join_key, row_key, keyset))
    }

    /// Stores one row, or answers false where the partner side does not fit.
    fn take(
        &self, slots: &mut PartnerSlots<'_>, scratch: &mut PartnerScratch, (row, origin): AdapterRow,
        grant: &mut impl FnMut(u64) -> bool,
    ) -> Result<bool, RefillReason> {
        let partner = self.partner;
        check_clear_row(&row)?;
        let demand = partner_seed_entry_bytes(partner, &row)?;
        self.reserve(scratch, &demand, &row, grant)?;
        let (join_key, row_key, keyset) = self.place(slots, &row, origin)?;
        let fanout = slots.partners_by_key.get(&join_key).map_or(0, BTreeMap::len);
        if matches!(
            ranked_state_step::partner_row_capacity(
                slots.by_row.len(), partner.max_total_partner_rows, fanout, partner.max_partner_fanout_per_key,
            ),
            ranked_state_step::PartnerCapacity::Degrade
        ) {
            return Ok(false);
        }
        // A reused bucket drops its temporary lookup key on insertion.
        let unshared = |total| ranked_state_w29_step::without_reused_bucket(total, demand.bucket, fanout).ok_or(RefillReason::MemoryBound);
        let added = unshared(sum_bytes(&[demand.index, demand.payload])?)?;
        scratch.index = unshared(scratch.index)?;
        if !slots.charge(added, self.max_bytes) {
            return Ok(false);
        }
        let place = partner_place(keyset.clone())?;
        slots.partners_by_key.entry(join_key.clone()).or_default().insert(place.clone(), self.stored(row, origin));
        slots.by_row.insert(row_key, (join_key, place));
        *slots.prev_keyset = Some(keyset);
        Ok(true)
    }

    /// Stores the rows of a page, or answers false at the first one that does not fit.
    fn take_all(
        &self, slots: &mut PartnerSlots<'_>, rows: Vec<AdapterRow>, mut grant: impl FnMut(u64) -> bool,
    ) -> Result<bool, RefillReason> {
        let mut scratch = PartnerScratch::default();
        for row in rows {
            if !self.take(slots, &mut scratch, row, &mut grant)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn stored(&self, row: Row, origin: AdapterOrigin) -> PartnerStored<Arc<RankedEntry<Row>>> {
        if shows_right(self.partner.mode) {
            PartnerStored::Row(Arc::new(RankedEntry { row: self.partner.kept(row), origin }))
        } else {
            PartnerStored::Marker
        }
    }
}

fn ingest_partner_rows_inner(
    session: &mut RankedSeedSession,
    leg_index: usize,
    rows: Vec<AdapterRow>,
    resume: Option<Keyset>,
    grant: impl FnMut(u64) -> bool,
) -> Result<u64, RefillReason> {
    let (preceding, tail) = session.legs.split_at_mut_checked(leg_index).ok_or(RefillReason::InvalidSeed)?;
    let Some(SeedLegState::PartnerRows {
        partner, fetch_projection, after, pages_fetched, cached_keys, prev_keyset, partners_by_key, by_row,
        partner_retained_bytes, partner_complete, done, ..
    }) = tail.first_mut() else {
        return Err(RefillReason::InvalidSeed);
    };
    if *done || preceding.iter().any(|leg| !leg.is_done()) {
        return Err(RefillReason::InvalidSeed);
    }
    let table = &partner.predicate.table;
    let (shared, ranked_fetch) = (session.shared_rows.get(table), ranked_fetch_of(preceding, table));
    let reader = PartnerReader {
        tests: ranked_tests(&partner.predicate)?, partner, fetch: fetch_projection, ranked_fetch, shared, max_bytes: session.max_bytes,
    };
    let mut slots = PartnerSlots {
        after, cached_keys, prev_keyset, partners_by_key, by_row, partner_retained_bytes, partner_complete, done,
        retained: session.retained_bytes,
    };
    if !ranked_state_step::admits_seed_page(*pages_fetched, MAX_SEED_PAGES) {
        return Ok(slots.degrade());
    }
    *pages_fetched += 1;
    if !reader.take_all(&mut slots, rows, grant)? {
        return Ok(slots.degrade());
    }
    Ok(slots.close(resume, reader.partner.max_total_partner_rows))
}

/// The places of one leg that its seed fills. The leg keeps an `S` of each row, and a `C` of the first row past its window.
struct SeedSlots<'a, S, C> {
    seen: &'a mut BTreeSet<RankedRowKey>,
    items: &'a mut Vec<(RankedRowKey, S, Arc<RankedEntry<Row>>)>,
    unseen_cutoff: &'a mut Option<(C, RankedRowKey)>,
    exhausted: &'a mut bool,
    done: &'a mut bool,
}

impl<S, C> SeedSlots<'_, S, C> {
    /// Whether the window of `target` rows has a place for the row at `key`. Where it is full, that row ends it.
    fn admits(&mut self, key: &RankedRowKey, score: C, target: usize) -> Result<bool, RefillReason> {
        if !self.seen.insert(key.clone()) {
            return Err(RefillReason::InvalidSeed);
        }
        match ranked_state_step::seed_item_action(self.items.len(), target) {
            ranked_state_step::SeedItemAction::Admit => Ok(true),
            ranked_state_step::SeedItemAction::SetCutoffAndDone => {
                *self.unseen_cutoff = Some((score, key.clone()));
                *self.exhausted = false;
                *self.done = true;
                Ok(false)
            }
        }
    }

    fn close(self, after: &mut Option<RankedCursor>, resume: Option<RankedCursor>) {
        match ranked_state_step::seed_continuation(*self.done, resume.is_some()) {
            ranked_state_step::SeedContinuation::AlreadyDone => {}
            ranked_state_step::SeedContinuation::FetchNext => *after = resume,
            ranked_state_step::SeedContinuation::Exhausted => {
                *self.exhausted = true;
                *self.done = true;
            }
        }
    }
}

/// Where one leg stores the payload of its rows: its own copy, or the one that all readers of its table share.
struct SeedStore<'a> {
    rows: &'a mut SharedSeedRows,
    table: &'a TableName,
    projection: &'a Projection,
    shared: bool,
    max_bytes: u64,
}

impl SeedStore<'_> {
    fn own(&self, entry: RankedEntry<Row>) -> RankedEntry<Row> {
        RankedEntry { row: self.projection.apply(entry.row), origin: entry.origin }
    }

    /// The stored entry, and what it adds to the `retained` bytes of the session.
    fn hold<S>(
        &mut self, key: &RankedRowKey, score: &S, entry: RankedEntry<Row>, retained: u64,
    ) -> Result<(Arc<RankedEntry<Row>>, u64), RefillReason> {
        if !self.shared {
            let entry = self.own(entry);
            let size = checked_entry_bytes(&ranked_entry_row_bytes, key, score, &entry)?;
            return Ok((Arc::new(entry), size));
        }
        let remaining = self.max_bytes.saturating_sub(retained);
        let (arc, payload) = intern_seed_row(self.rows, self.table, key, entry, self.projection, remaining)?;
        let slot = checked_entry_bytes(&arc_overhead_only_bytes, key, score, &arc)?;
        Ok((arc, sum_bytes(&[slot, payload])?))
    }

    /// As [`Self::hold`], with the terms of the candidate that a text leg keeps beside the entry.
    fn hold_text(
        &mut self, key: &RankedRowKey, score: &F64, candidate: &super::text_top_k::TextCandidate,
        entry: RankedEntry<Row>, retained: u64,
    ) -> Result<(Arc<RankedEntry<Row>>, u64), RefillReason> {
        if !self.shared {
            let entry = self.own(entry);
            let size = text_seed_entry_bytes(key, score, candidate, &entry).ok_or(RefillReason::MemoryBound)?;
            return Ok((Arc::new(entry), size));
        }
        let (arc, held) = self.hold(key, score, entry, retained)?;
        let extra = stored_text_entry_extra_size::<Arc<RankedEntry<Row>>>() as u64;
        let terms = text_candidate_overhead_bytes(candidate).ok_or(RefillReason::MemoryBound)?;
        Ok((arc, sum_bytes(&[held, extra, terms])?))
    }
}

/// Counts a page of a leg and binds it to the index version of the pages before it.
fn begin_page(
    pages_fetched: &mut usize, version: &mut Option<RankedIndexVersion>, meta: &rtdb_typed_model::query::RankedPageMeta,
) -> Result<(), RefillReason> {
    if !ranked_state_step::admits_seed_page(*pages_fetched, MAX_SEED_PAGES) {
        return Err(RefillReason::LookaheadExhausted);
    }
    *pages_fetched += 1;
    check_or_bind_version(version, &meta.index_version)
}

fn check_evidence(evidence: PageEvidence) -> Result<(), RefillReason> {
    match evidence {
        PageEvidence::Fits => Ok(()),
        PageEvidence::Foreign => Err(RefillReason::InvalidSeed),
        PageEvidence::Routed => Err(RefillReason::RouterCalibrated),
        PageEvidence::Unproved => Err(RefillReason::IndexVersionChanged),
    }
}

/// Binds the evidence of a vector page, or compares it with the bound one.
fn bind_vector_evidence(served: &mut Option<VectorServed>, page: VectorServed) -> Result<(), RefillReason> {
    match ranked_state_w29_step::served_binding(served.as_ref().map(|prev| *prev == page)) {
        Binding::Changed => return Err(RefillReason::IndexVersionChanged),
        Binding::Keep => {}
        Binding::Bind => *served = Some(page),
    }
    Ok(())
}

/// Binds the corpus of a text page, or compares it with the bound one.
fn bind_text_evidence(
    mode: &mut Option<TextCorpusMode>, statistics: &mut Option<TextStatistics>, page: &rtdb_typed_model::query::TextServed,
) -> Result<(), RefillReason> {
    let same = mode.as_ref().zip(statistics.as_ref())
        .map(|(prev_mode, prev_stats)| *prev_mode == page.mode && *prev_stats == page.statistics);
    match ranked_state_w29_step::served_binding(same) {
        Binding::Changed => return Err(RefillReason::IndexVersionChanged),
        Binding::Keep => {}
        Binding::Bind => {
            *mode = Some(page.mode);
            *statistics = Some(page.statistics.clone());
        }
    }
    Ok(())
}

fn ranked_tests(predicate: &Predicate) -> Result<SpatialTests<'_>, RefillReason> {
    SpatialTests::new(predicate).map_err(|_| RefillReason::InvalidSeed)
}

fn spatial_seed_rank(tests: &SpatialTests<'_>, scorer: &SpatialRowScorer, row: &Row) -> Result<Rank, RefillReason> {
    check_clear_row(row)?;
    if !tests.check(row).map_err(|_| RefillReason::InvalidSeed)? {
        return Err(RefillReason::InvalidSeed);
    }
    scorer.score_row(row).map_err(|_| RefillReason::InvalidSeed)?.ok_or(RefillReason::InvalidSeed)
}

fn text_seed_candidate(
    tests: &SpatialTests<'_>, leg: &TextLegSpec, query: &TextQuery, terms: &[TextTermSpec], row: &Row,
) -> Result<super::text_top_k::TextCandidate, RefillReason> {
    check_clear_row(row)?;
    let analysis = eval_text_row(tests, leg, query, terms, row)?;
    if !analysis.matched {
        return Err(RefillReason::InvalidSeed);
    }
    Ok(analysis.into_candidate(terms))
}

fn ingest_spatial_page(
    leg: &mut SeedLegState, meta: &rtdb_typed_model::query::RankedPageMeta, rows: Vec<(AdapterRow, F64)>, resume: Option<RankedCursor>,
    shared_rows: &mut SharedSeedRows, mut retained: u64, max_bytes: u64,
) -> Result<u64, RefillReason> {
    let SeedLegState::Spatial {
        leg, scorer, retained_projection: projection, shared, limit, lookahead, after, pages_fetched, version, seen, items,
        unseen_cutoff, exhausted, done, ..
    } = leg else { return Err(RefillReason::InvalidSeed) };
    if ranked_state_w29_step::page_is_foreign(meta.index_version.router_generation.is_some(), meta.text_served.is_some()) {
        return Err(RefillReason::InvalidSeed);
    }
    begin_page(pages_fetched, version, meta)?;
    let (target, _) = ranked_window(*limit, *lookahead).ok_or(RefillReason::MemoryBound)?;
    let mut store = SeedStore { rows: shared_rows, table: &leg.predicate.table, projection, shared: *shared, max_bytes };
    let mut slots = SeedSlots { seen, items, unseen_cutoff, exhausted, done };
    let mut prev = slots.items.last().map(|(key, rank, _)| RankedKey::new(TopKOrder::Ascending, *rank, key.clone()));
    let tests = ranked_tests(&leg.predicate)?;
    for ((row, origin), page_score) in rows {
        let rank = spatial_seed_rank(&tests, scorer, &row)?;
        let key = (row.id.clone(), row.place.clone());
        let next = RankedKey::new(TopKOrder::Ascending, rank, key.clone());
        if !ranked_state_w31_step::seed_row_fits(rank.score == page_score, prev.as_ref().map(|prev| next > *prev)) {
            return Err(RefillReason::InvalidSeed);
        }
        if !slots.admits(&key, rank, target)? { break; }
        let (entry, size) = store.hold(&key, &rank, RankedEntry { row, origin }, retained)?;
        retained = admit_bytes(retained, size, max_bytes)?;
        slots.items.push((key, rank, entry));
        prev = Some(next);
    }
    slots.close(after, resume);
    Ok(retained)
}

/// The evidence of a page for an exact vector leg.
fn exact_vector_page(meta: &rtdb_typed_model::query::RankedPageMeta, served: Option<VectorServed>) -> Result<VectorServed, RefillReason> {
    let exact = served.as_ref().map(|page| ranked_state_step::vector_served_exact(
        meta.index_version.router_generation.is_some(), page.exact, page.mode.requires_exact(),
    ));
    check_evidence(ranked_state_w31_step::vector_evidence(exact, meta.text_served.is_some()))?;
    served.ok_or(RefillReason::InvalidSeed)
}

fn ingest_vector_page(
    leg: &mut SeedLegState, meta: &rtdb_typed_model::query::RankedPageMeta, rows: Vec<(AdapterRow, F64)>, resume: Option<RankedCursor>,
    vector_served: Option<VectorServed>, shared_rows: &mut SharedSeedRows, mut retained: u64, max_bytes: u64,
) -> Result<u64, RefillReason> {
    let SeedLegState::Vector {
        leg, query_f32, retained_projection: projection, shared, limit, lookahead, after, pages_fetched, version, served, seen,
        items, unseen_cutoff, exhausted, done, ..
    } = leg else { return Err(RefillReason::InvalidSeed) };
    let page = exact_vector_page(meta, vector_served)?;
    begin_page(pages_fetched, version, meta)?;
    bind_vector_evidence(served, page)?;
    let (target, _) = ranked_window(*limit, *lookahead).ok_or(RefillReason::MemoryBound)?;
    let mut store = SeedStore { rows: shared_rows, table: &leg.predicate.table, projection, shared: *shared, max_bytes };
    let mut slots = SeedSlots { seen, items, unseen_cutoff, exhausted, done };
    let mut prev = slots.items.last().map(|(key, score, _)| RankedKey::new(TopKOrder::Ascending, *score, key.clone()));
    let tests = ranked_tests(&leg.predicate)?;
    for ((row, origin), page_score) in rows {
        check_clear_row(&row)?;
        let same_score = eval_vector_row(&tests, leg, query_f32, &row)? == VectorRowState::Candidate(page_score);
        let key = (row.id.clone(), row.place.clone());
        let next = RankedKey::new(TopKOrder::Ascending, page_score, key.clone());
        if !ranked_state_w31_step::seed_row_fits(same_score, prev.as_ref().map(|prev| next > *prev)) {
            return Err(RefillReason::InvalidSeed);
        }
        if !slots.admits(&key, page_score, target)? { break; }
        let (entry, size) = store.hold(&key, &page_score, RankedEntry { row, origin }, retained)?;
        retained = admit_bytes(retained, size, max_bytes)?;
        slots.items.push((key, page_score, entry));
        prev = Some(next);
    }
    slots.close(after, resume);
    Ok(retained)
}

/// The evidence of a page for an exact text leg.
fn exact_text_page(meta: &rtdb_typed_model::query::RankedPageMeta) -> Result<&rtdb_typed_model::query::TextServed, RefillReason> {
    check_evidence(ranked_state_w31_step::text_evidence(
        meta.text_served.is_some(), meta.index_version.router_generation.is_some(),
    ))?;
    meta.text_served.as_ref().ok_or(RefillReason::IndexVersionChanged)
}

fn ingest_text_page(
    leg: &mut SeedLegState, meta: &rtdb_typed_model::query::RankedPageMeta, rows: Vec<(AdapterRow, F64)>, resume: Option<RankedCursor>,
    shared_rows: &mut SharedSeedRows, mut retained: u64, max_bytes: u64,
) -> Result<u64, RefillReason> {
    let SeedLegState::Text {
        leg, query, terms, retained_projection: projection, shared, limit, lookahead, after, pages_fetched, version, mode,
        statistics, seen, items, unseen_cutoff, exhausted, done, ..
    } = leg else { return Err(RefillReason::InvalidSeed) };
    let page = exact_text_page(meta)?;
    begin_page(pages_fetched, version, meta)?;
    bind_text_evidence(mode, statistics, page)?;
    let corpus = statistics.as_ref().ok_or(RefillReason::InvalidSeed)?;
    let (target, _) = ranked_window(*limit, *lookahead).ok_or(RefillReason::MemoryBound)?;
    let mut store = SeedStore { rows: shared_rows, table: &leg.predicate.table, projection, shared: *shared, max_bytes };
    let mut slots = SeedSlots { seen, items, unseen_cutoff, exhausted, done };
    let ranked = |score, key: &RankedRowKey| RankedKey::new(TopKOrder::Descending, score, key.clone());
    let mut prev = slots.items.last().map(|(key, held, _)| ranked(score_text_candidate(corpus, terms, held), key));
    let tests = ranked_tests(&leg.predicate)?;
    for ((row, origin), page_score) in rows {
        let candidate = text_seed_candidate(&tests, leg, query, terms, &row)?;
        let same_score = score_text_candidate(corpus, terms, &candidate) == page_score;
        let key = (row.id.clone(), row.place.clone());
        let next = ranked(page_score, &key);
        if !ranked_state_w31_step::seed_row_fits(same_score, prev.as_ref().map(|prev| next > *prev)) {
            return Err(RefillReason::InvalidSeed);
        }
        if !slots.admits(&key, page_score, target)? { break; }
        let (entry, size) = store.hold_text(&key, &page_score, &candidate, RankedEntry { row, origin }, retained)?;
        retained = admit_bytes(retained, size, max_bytes)?;
        slots.items.push((key, candidate, entry));
        prev = Some(next);
    }
    slots.close(after, resume);
    Ok(retained)
}

fn ingest_ranked_page_inner(
    leg: &mut SeedLegState,
    meta: &rtdb_typed_model::query::RankedPageMeta,
    rows: Vec<(AdapterRow, F64)>,
    resume: Option<RankedCursor>,
    vector_served: Option<VectorServed>,
    shared_rows: &mut SharedSeedRows,
    retained: u64,
    max_bytes: u64,
) -> Result<u64, RefillReason> {
    match leg {
        SeedLegState::Spatial { .. } => ingest_spatial_page(leg, meta, rows, resume, shared_rows, retained, max_bytes),
        SeedLegState::Vector { .. } => ingest_vector_page(leg, meta, rows, resume, vector_served, shared_rows, retained, max_bytes),
        SeedLegState::Text { .. } => ingest_text_page(leg, meta, rows, resume, shared_rows, retained, max_bytes),
        SeedLegState::PartnerDescribe { .. } | SeedLegState::PartnerRows { .. } => Err(RefillReason::InvalidSeed),
    }
}

fn validate_projection(projection: &Projection) -> Result<(), RefillReason> {
    if matches!(projection, Projection::Expiry) {
        return Err(RefillReason::InvalidSeed);
    }
    Ok(())
}

fn validate_ranked_projection(projection: &RankedProjection) -> Result<(), RefillReason> {
    validate_projection(&projection.output)?;
    for per_table in projection.per_table.values() {
        validate_projection(per_table)?;
    }
    Ok(())
}

fn validate_predicate(predicate: &Predicate) -> Result<(), RefillReason> {
    if !ranked_seed_step::predicate_allowed(predicate.valid == ValidSelect::All, predicate.has_membership()) {
        return Err(RefillReason::InvalidSeed);
    }
    Ok(())
}

fn validate_vector_leg(leg: &VectorLegSpec) -> Result<(), RefillReason> {
    validate_predicate(&leg.predicate)?;
    leg.validate_probe()
}

fn validate_text_leg(leg: &TextLegSpec) -> Result<(), RefillReason> {
    validate_predicate(&leg.predicate)?;
    leg.analysis().map(|_| ())
}

impl TextLegSpec {
    fn analysis(&self) -> Result<(TextQuery, Vec<TextTermSpec>), RefillReason> {
        let query = TextQuery::analyzed(self.analyzer.0, &self.query_text)
            .map_err(|_| RefillReason::InvalidSeed)?;
        let terms = TextTermSpec::from_query(&query).ok_or(RefillReason::InvalidSeed)?;
        Ok((query, terms))
    }
}

fn page_limit_for(limit: usize, lookahead: usize, max_page: usize) -> Result<u32, RefillReason> {
    let (_, read) = ranked_window(limit, lookahead).ok_or(RefillReason::MemoryBound)?;
    u32::try_from(ranked_seed_step::page_rows(read, max_page)).map_err(|_| RefillReason::MemoryBound)
}

type SourceRequirements = BTreeMap<TableName, RankedSourceRequirements>;

/// Whether the partner side reads the table of `predicate` too.
fn shares_partner(requirements: &SourceRequirements, predicate: &Predicate) -> bool {
    requirements.get(&predicate.table).is_some_and(|source| source.partner.is_some())
}

fn ranked_columns<'a>(requirements: &'a SourceRequirements, predicate: &Predicate) -> Result<&'a RankedColumns, RefillReason> {
    requirements.get(&predicate.table).and_then(|source| source.ranked.as_ref()).ok_or(RefillReason::InvalidSeed)
}

/// How far a leg reads, in pages of how many rows, and whether other readers share its rows.
#[derive(Clone, Copy)]
struct SeedWindow {
    limit: usize,
    lookahead: usize,
    page_limit: u32,
    shared: bool,
}

fn spatial_seed(leg: &SpatialLegSpec, scorer: SpatialRowScorer, columns: &RankedColumns, window: SeedWindow) -> SeedLegState {
    SeedLegState::Spatial {
        leg: leg.clone(),
        scorer,
        shared: window.shared,
        fetch_projection: columns.fetch.clone(),
        retained_projection: columns.retained.clone(),
        limit: window.limit,
        lookahead: window.lookahead,
        page_limit: window.page_limit,
        after: None,
        pages_fetched: 0,
        version: None,
        seen: BTreeSet::new(),
        items: Vec::new(),
        unseen_cutoff: None,
        exhausted: false,
        done: false,
    }
}

fn vector_seed(leg: &VectorLegSpec, columns: &RankedColumns, window: SeedWindow) -> SeedLegState {
    SeedLegState::Vector {
        query_f32: leg.query_vector.iter().map(|c| c.0).collect(),
        leg: leg.clone(),
        fetch_projection: columns.fetch.clone(),
        retained_projection: columns.retained.clone(),
        shared: window.shared,
        limit: window.limit,
        lookahead: window.lookahead,
        page_limit: window.page_limit,
        after: None,
        pages_fetched: 0,
        version: None,
        served: None,
        seen: BTreeSet::new(),
        items: Vec::new(),
        unseen_cutoff: None,
        exhausted: false,
        done: false,
    }
}

fn text_seed(
    leg: &TextLegSpec, (query, terms): (TextQuery, Vec<TextTermSpec>), columns: &RankedColumns, window: SeedWindow,
) -> SeedLegState {
    SeedLegState::Text {
        leg: leg.clone(),
        query,
        terms,
        fetch_projection: columns.fetch.clone(),
        retained_projection: columns.retained.clone(),
        shared: window.shared,
        limit: window.limit,
        lookahead: window.lookahead,
        page_limit: window.page_limit,
        after: None,
        pages_fetched: 0,
        version: None,
        mode: None,
        statistics: None,
        seen: BTreeSet::new(),
        items: Vec::new(),
        unseen_cutoff: None,
        exhausted: false,
        done: false,
    }
}

fn fused_seeds(
    legs: &[FusedLegSpec], lookahead: usize, requirements: &SourceRequirements, out: &mut Vec<SeedLegState>,
) -> Result<(), RefillReason> {
    let page_limit = page_limit_for(RANKED_PAGE_LIMIT, lookahead, RANKED_PAGE_LIMIT)?;
    for leg in legs {
        let columns = ranked_columns(requirements, leg.predicate())?;
        let same_table = legs.iter().filter(|other| other.predicate().table == leg.predicate().table).count();
        let shared = ranked_state_w29_step::row_is_shared(shares_partner(requirements, leg.predicate()), same_table);
        let window = SeedWindow { limit: RANKED_PAGE_LIMIT, lookahead, page_limit, shared };
        out.push(match &leg.kind {
            FusedLegSpecKind::Vector(vector) => vector_seed(vector, columns, window),
            FusedLegSpecKind::Text(text) => text_seed(text, text.analysis()?, columns, window),
            FusedLegSpecKind::Spatial(spatial) => spatial_seed(spatial, spatial.scorer()?, columns, window),
        });
    }
    Ok(())
}

fn partner_seeds(
    partner: &JoinedPartnerSpec, requirements: &SourceRequirements, out: &mut Vec<SeedLegState>,
) -> Result<(), RefillReason> {
    out.push(SeedLegState::PartnerDescribe { partner: partner.clone(), version: None, done: false });
    if !partner.supports_partner_repair() {
        return Ok(());
    }
    let columns = requirements.get(&partner.predicate.table)
        .and_then(|source| source.partner.as_ref())
        .ok_or(RefillReason::InvalidSeed)?;
    out.push(SeedLegState::PartnerRows {
        partner: partner.clone(),
        fetch_projection: columns.fetch.clone(),
        after: None,
        pages_fetched: 0,
        cached_keys: BTreeSet::new(),
        prev_keyset: None,
        partners_by_key: BTreeMap::new(),
        by_row: BTreeMap::new(),
        partner_retained_bytes: 0,
        partner_complete: false,
        done: false,
    });
    Ok(())
}

fn build_seed_legs(
    spec: &RankedStateSpec, requirements: &SourceRequirements, out: &mut Vec<SeedLegState>,
) -> Result<(), RefillReason> {
    let window = |predicate: &Predicate, limit: usize, lookahead: usize, most: usize| {
        let page_limit = page_limit_for(limit, lookahead, most)?;
        Ok::<_, RefillReason>(SeedWindow { limit, lookahead, page_limit, shared: shares_partner(requirements, predicate) })
    };
    match spec {
        RankedStateSpec::Spatial { leg, limit, lookahead, .. } => {
            let scorer = leg.scorer()?;
            let columns = ranked_columns(requirements, &leg.predicate)?;
            out.push(spatial_seed(leg, scorer, columns, window(&leg.predicate, *limit, *lookahead, MAX_ANSWER_ROWS as usize)?));
        }
        RankedStateSpec::Vector { leg, limit, lookahead, .. } => {
            let columns = ranked_columns(requirements, &leg.predicate)?;
            out.push(vector_seed(leg, columns, window(&leg.predicate, *limit, *lookahead, RANKED_PAGE_LIMIT)?));
        }
        RankedStateSpec::Text { leg, limit, lookahead, .. } => {
            let analysis = leg.analysis()?;
            let columns = ranked_columns(requirements, &leg.predicate)?;
            out.push(text_seed(leg, analysis, columns, window(&leg.predicate, *limit, *lookahead, RANKED_PAGE_LIMIT)?));
        }
        RankedStateSpec::Fused { legs, lookahead, .. } => fused_seeds(legs, *lookahead, requirements, out)?,
        RankedStateSpec::Joined { left, partner } => {
            build_seed_legs(left, requirements, out)?;
            partner_seeds(partner, requirements, out)?;
        }
    }
    Ok(())
}

/// The join keys of the rows that one leg of the left side read, or none where they are not all of its rows.
fn single_leg_keys<S>(
    partner: &JoinedPartnerSpec, table: &TableName, eligible: bool, items: &[(RankedRowKey, S, Arc<RankedEntry<Row>>)],
) -> Result<Option<BTreeSet<WrittenValue>>, RefillReason> {
    if !eligible {
        return Ok(None);
    }
    items.iter().filter_map(|(_, _, entry)| partner.left_key(table, &entry.row).transpose())
        .collect::<Result<_, _>>().map(Some)
}

/// The vector ceilings that the rows of a fused left side are judged by again.
fn seed_ceilings(legs: &[FusedLegSpec]) -> Vec<FusedCeiling> {
    let mut ceilings = Vec::new();
    for leg in legs {
        if let FusedLegSpecKind::Vector(v) = &leg.kind
            && let Some(within) = v.within
        {
            ceilings.push(FusedCeiling {
                table: v.predicate.table.clone(),
                column: v.column.clone(),
                query: v.query_vector.iter().map(|c| c.0).collect(),
                within,
            });
        }
    }
    ceilings
}

/// Each row that some leg of a fused left side read, by its table, place and id, with the legs of a positive weight that have it.
type FusedCandidates<'a> = BTreeMap<(TableName, Vec<u8>, Vec<u8>), (&'a Row, Vec<bool>)>;

/// Adds the first `limit` rows of one leg, which is at `slot` of the `legs`.
fn add_candidates<'a, S>(
    candidates: &mut FusedCandidates<'a>, table: &TableName, items: &'a [(RankedRowKey, S, Arc<RankedEntry<Row>>)],
    limit: usize, legs: &[FusedLegSpec], slot: usize,
) -> Result<(), RefillReason> {
    let positive_weight = legs.get(slot).is_some_and(|leg| leg.weight.0 > 0.0);
    for ((id, place), _, entry) in items.iter().take(limit) {
        let (_, present) = candidates
            .entry((table.clone(), place.clone(), id.clone()))
            .or_insert_with(|| (&entry.row, vec![false; legs.len()]));
        if positive_weight {
            *present.get_mut(slot).ok_or(RefillReason::InvalidSeed)? = true;
        }
    }
    Ok(())
}

/// The join keys that the window of `candidates` shows, or none where the window does not hold them all.
fn fused_visible_keys(
    partner: &JoinedPartnerSpec, ceilings: &[FusedCeiling], candidates: FusedCandidates<'_>, limit: usize, require_all: bool,
) -> Result<Option<BTreeSet<WrittenValue>>, RefillReason> {
    let (mut rows, mut keys) = (0, BTreeSet::new());
    for ((table, _, _), (row, present)) in candidates {
        let (some, each) = ranked_change_step::presence(&present);
        let within = check_fused_ceilings(ceilings, &table, row)?;
        let place = ranked_change_step::fused_row(within && some, each, require_all);
        if matches!(place, FusedRow::Absent) {
            continue;
        }
        let Some(next) = ranked_change_step::counted(rows, limit) else { return Ok(None) };
        rows = next;
        if matches!(place, FusedRow::Shown) {
            keys.extend(partner.left_key(&table, row)?);
        }
    }
    Ok(Some(keys))
}

/// The join keys that a fused left side shows, or none where one of its legs was not read to its end.
fn fused_left_keys(
    partner: &JoinedPartnerSpec, legs: &[FusedLegSpec], seed_legs: &[SeedLegState], limit: usize, require_all: bool,
) -> Result<Option<BTreeSet<WrittenValue>>, RefillReason> {
    let mut candidates = FusedCandidates::new();
    for (slot, seed_leg) in seed_legs.iter().enumerate() {
        match seed_leg {
            SeedLegState::Spatial { exhausted: false, .. } | SeedLegState::Vector { exhausted: false, .. }
            | SeedLegState::Text { exhausted: false, .. } => return Ok(None),
            SeedLegState::Spatial { leg, limit, items, .. } =>
                add_candidates(&mut candidates, &leg.predicate.table, items, *limit, legs, slot)?,
            SeedLegState::Vector { leg, limit, items, .. } =>
                add_candidates(&mut candidates, &leg.predicate.table, items, *limit, legs, slot)?,
            SeedLegState::Text { leg, limit, items, .. } =>
                add_candidates(&mut candidates, &leg.predicate.table, items, *limit, legs, slot)?,
            _ => return Err(RefillReason::InvalidSeed),
        }
    }
    fused_visible_keys(partner, &seed_ceilings(legs), candidates, limit, require_all)
}

/// Inspect completed left seed legs to determine whether the left ranking is complete and
/// untruncated; when eligible, returns the exact non-null join key set of visible left hits
/// (post-`require_all` for `Fused`). A complete component can include lookahead
/// beyond its fixed depth. Only its first window participates in fusion.
fn seed_left_join_eligibility(
    spec: &RankedStateSpec,
    left_legs: &[SeedLegState],
    partner: &JoinedPartnerSpec,
) -> Result<Option<BTreeSet<WrittenValue>>, RefillReason> {
    let RankedStateSpec::Joined { left, .. } = spec else {
        return Ok(None);
    };
    let eligible = ranked_state_step::single_leg_join_eligible;
    match (left.as_ref(), left_legs) {
        (RankedStateSpec::Spatial { .. }, [SeedLegState::Spatial { leg, exhausted, limit, items, .. }]) =>
            single_leg_keys(partner, &leg.predicate.table, eligible(*exhausted, items.len(), *limit), items),
        (RankedStateSpec::Vector { .. }, [SeedLegState::Vector { leg, exhausted, limit, items, .. }]) =>
            single_leg_keys(partner, &leg.predicate.table, eligible(*exhausted, items.len(), *limit), items),
        (RankedStateSpec::Text { .. }, [SeedLegState::Text { leg, exhausted, limit, items, .. }]) =>
            single_leg_keys(partner, &leg.predicate.table, eligible(*exhausted, items.len(), *limit), items),
        (RankedStateSpec::Fused { legs, limit, require_all, .. }, seed_legs) if seed_legs.len() == legs.len() =>
            fused_left_keys(partner, legs, seed_legs, *limit, *require_all),
        _ => Err(RefillReason::InvalidSeed),
    }
}

fn spatial_inner(seed: Option<SeedLegState>, max_bytes: u64) -> Result<RankedInner, RefillReason> {
    let Some(SeedLegState::Spatial {
        leg, scorer, retained_projection, limit, lookahead, version: Some(index_version), items, unseen_cutoff, exhausted, ..
    }) = seed else {
        return Err(RefillReason::InvalidSeed);
    };
    let items = items.into_iter().map(|(key, rank, entry)| (key, rank, Arc::unwrap_or_clone(entry)));
    let operator = MaintainedTopK::seed(
        TopKOrder::Ascending, limit, lookahead, max_bytes, items, exhausted, unseen_cutoff, ranked_entry_row_bytes,
    )?;
    Ok(RankedInner::Spatial { leg, scorer, retained_projection, index_version, operator })
}

fn vector_inner(seed: Option<SeedLegState>, max_bytes: u64) -> Result<RankedInner, RefillReason> {
    let Some(SeedLegState::Vector {
        leg, query_f32, retained_projection, limit, lookahead, version: Some(index_version), served: Some(served), items,
        unseen_cutoff, exhausted, ..
    }) = seed else {
        return Err(RefillReason::InvalidSeed);
    };
    let items = items.into_iter().map(|(key, score, entry)| (key, score, Arc::unwrap_or_clone(entry)));
    let counter = ExactVectorCounter::new(served.examined, served.beyond, leg.within);
    let operator = MaintainedExactVectorTopK::seed(
        index_version, query_f32.clone(), leg.within, leg.tracks_counters, counter, limit, lookahead, max_bytes, items,
        exhausted, unseen_cutoff, ranked_entry_row_bytes,
    )?;
    Ok(RankedInner::Vector { leg, query_f32, retained_projection, operator })
}

fn text_inner(seed: Option<SeedLegState>, max_bytes: u64) -> Result<RankedInner, RefillReason> {
    let Some(SeedLegState::Text {
        leg, query, terms, retained_projection, limit, lookahead, version: Some(index_version), mode: Some(mode),
        statistics: Some(statistics), items, unseen_cutoff, exhausted, ..
    }) = seed else {
        return Err(RefillReason::InvalidSeed);
    };
    let items = items.into_iter().map(|(key, candidate, entry)| (key, candidate, Arc::unwrap_or_clone(entry)));
    let operator = MaintainedExactTextTopK::seed(
        index_version, mode, terms.clone(), statistics, limit, lookahead, max_bytes, items, exhausted, unseen_cutoff,
        ranked_entry_row_bytes,
    )?;
    Ok(RankedInner::Text { leg, query, terms, retained_projection, operator })
}

/// One leg of a fused ranking: how it reads a change, and what it holds.
type FusedPart = (FusedLegRuntime, FusedLeg<Arc<RankedEntry<Row>>>);

fn fused_spatial_part(seed: SeedLegState, weight: F64, max_bytes: u64) -> Result<FusedPart, RefillReason> {
    let SeedLegState::Spatial {
        leg, scorer, retained_projection, limit, lookahead, version: Some(index_version), items, unseen_cutoff, exhausted, ..
    } = seed else {
        return Err(RefillReason::InvalidSeed);
    };
    let operator = MaintainedTopK::seed(
        TopKOrder::Ascending, limit, lookahead, max_bytes, items, exhausted, unseen_cutoff, arc_ranked_entry_row_bytes,
    )?;
    let table = leg.predicate.table.clone();
    let kind = FusedLegKind::Spatial { index_version, operator };
    let held = FusedLeg { table, weight, has_vector_ceiling: false, kind };
    Ok((FusedLegRuntime::Spatial { leg, scorer, retained_projection }, held))
}

fn fused_vector_part(seed: SeedLegState, weight: F64, max_bytes: u64) -> Result<FusedPart, RefillReason> {
    let SeedLegState::Vector {
        leg, query_f32, retained_projection, limit, lookahead, version: Some(index_version), served: Some(served), items,
        unseen_cutoff, exhausted, ..
    } = seed else {
        return Err(RefillReason::InvalidSeed);
    };
    let counter = ExactVectorCounter::new(served.examined, served.beyond, leg.within);
    let operator = MaintainedExactVectorTopK::seed(
        index_version, query_f32.clone(), leg.within, leg.tracks_counters, counter, limit, lookahead, max_bytes, items,
        exhausted, unseen_cutoff, arc_ranked_entry_row_bytes,
    )?;
    let (table, has_vector_ceiling) = (leg.predicate.table.clone(), leg.within.is_some());
    let held = FusedLeg { table, weight, has_vector_ceiling, kind: FusedLegKind::Vector(operator) };
    Ok((FusedLegRuntime::Vector { leg, query_f32, retained_projection }, held))
}

fn fused_text_part(seed: SeedLegState, weight: F64, max_bytes: u64) -> Result<FusedPart, RefillReason> {
    let SeedLegState::Text {
        leg, query, terms, retained_projection, limit, lookahead, version: Some(index_version), mode: Some(mode),
        statistics: Some(statistics), items, unseen_cutoff, exhausted, ..
    } = seed else {
        return Err(RefillReason::InvalidSeed);
    };
    let operator = MaintainedExactTextTopK::seed(
        index_version, mode, terms.clone(), statistics, limit, lookahead, max_bytes, items, exhausted, unseen_cutoff,
        arc_ranked_entry_row_bytes,
    )?;
    let table = leg.predicate.table.clone();
    let held = FusedLeg { table, weight, has_vector_ceiling: false, kind: FusedLegKind::Text(operator) };
    Ok((FusedLegRuntime::Text { leg, query, terms, retained_projection }, held))
}

fn ceiling_of(leg: &FusedLegRuntime) -> Option<FusedCeiling> {
    let FusedLegRuntime::Vector { leg, query_f32, .. } = leg else { return None };
    leg.within.map(|within| FusedCeiling {
        table: leg.predicate.table.clone(), column: leg.column.clone(), query: query_f32.clone(), within,
    })
}

fn fused_inner(
    leg_specs: &[FusedLegSpec], limit: usize, require_all: bool, max_bytes: u64, seeds: &mut std::vec::IntoIter<SeedLegState>,
) -> Result<RankedInner, RefillReason> {
    let mut legs = Vec::with_capacity(leg_specs.len());
    let mut held = Vec::with_capacity(leg_specs.len());
    for spec in leg_specs {
        let seed = seeds.next().ok_or(RefillReason::InvalidSeed)?;
        let (leg, part) = match seed {
            SeedLegState::Spatial { .. } => fused_spatial_part(seed, spec.weight, max_bytes)?,
            SeedLegState::Vector { .. } => fused_vector_part(seed, spec.weight, max_bytes)?,
            SeedLegState::Text { .. } => fused_text_part(seed, spec.weight, max_bytes)?,
            _ => return Err(RefillReason::InvalidSeed),
        };
        legs.push(leg);
        held.push(part);
    }
    let ceilings: Vec<FusedCeiling> = legs.iter().filter_map(ceiling_of).collect();
    let operator = MaintainedExactFusedTopK::new(limit, require_all, held, |table, entry| {
        check_fused_ceilings(&ceilings, table, &entry.row)
    })?;
    Ok(RankedInner::Fused { legs, ceilings, operator })
}

/// A join that keeps no partner row, so every change of the partner side ends it.
fn guard_join(partner: &JoinedPartnerSpec, right_version: RankedIndexVersion, left: &RankedInner) -> Result<JoinState, RefillReason> {
    let left_keys = left.collect_resident_join_keys(partner)?;
    Ok(MaintainedRankedJoinState::new_guard_only(
        partner.predicate.table.clone(), right_version, partner.mode, partner.pair_limit,
        partner.max_partner_fanout_per_key, partner.max_total_partner_rows, left.shows_all_left(), left_keys,
    ))
}

/// A join that keeps the partner rows that its seed read, or guards them where the seed or the left side is not whole.
fn seeded_join(
    partner: &JoinedPartnerSpec, right_version: RankedIndexVersion, left: &RankedInner, seed: Option<SeedLegState>,
) -> Result<JoinState, RefillReason> {
    let Some(SeedLegState::PartnerRows { cached_keys, partners_by_key, by_row, partner_complete, .. }) = seed else {
        return Err(RefillReason::InvalidSeed);
    };
    if !ranked_seed_step::partner_covered(partner_complete, left.is_complete(), left.truncated()) {
        return guard_join(partner, right_version, left);
    }
    let left_visible = left.left_visible_join_keys(partner)?;
    // The seed probe and finalized operator must cover every visible key.
    if left_visible.iter().flatten().any(|key| !cached_keys.contains(key)) {
        return Err(RefillReason::InvalidSeed);
    }
    MaintainedRankedJoinState::new_repaired(
        partner.predicate.table.clone(), right_version, partner.mode, partner.pair_limit,
        partner.max_partner_fanout_per_key, partner.max_total_partner_rows, &left_visible, cached_keys, partners_by_key, by_row,
    )
}

fn joined_inner(
    left: &RankedStateSpec, max_bytes: u64, legs: &mut std::vec::IntoIter<SeedLegState>,
) -> Result<RankedInner, RefillReason> {
    let left_inner = build_inner_from_seed(left, max_bytes, legs)?;
    let Some(SeedLegState::PartnerDescribe { partner, version: Some(right_version), .. }) = legs.next() else {
        return Err(RefillReason::InvalidSeed);
    };
    let join_state = if partner.supports_partner_repair() {
        seeded_join(&partner, right_version, &left_inner, legs.next())?
    } else {
        guard_join(&partner, right_version, &left_inner)?
    };
    // Bind once under the setup reservation, before any snapshot sizing walk.
    let guard_projection = projection_with_keys(left.ranked_projection(), &partner);
    Ok(RankedInner::Joined { left: Box::new(left_inner), partner, guard_projection, join_state })
}

fn build_inner_from_seed(
    spec: &RankedStateSpec, max_bytes: u64, legs: &mut std::vec::IntoIter<SeedLegState>,
) -> Result<RankedInner, RefillReason> {
    match spec {
        RankedStateSpec::Spatial { .. } => spatial_inner(legs.next(), max_bytes),
        RankedStateSpec::Vector { .. } => vector_inner(legs.next(), max_bytes),
        RankedStateSpec::Text { .. } => text_inner(legs.next(), max_bytes),
        RankedStateSpec::Fused { legs: leg_specs, limit, require_all, .. } =>
            fused_inner(leg_specs, *limit, *require_all, max_bytes, legs),
        RankedStateSpec::Joined { left, .. } => joined_inner(left, max_bytes, legs),
    }
}

fn check_or_bind_version(
    slot: &mut Option<RankedIndexVersion>,
    observed: &RankedIndexVersion,
) -> Result<(), RefillReason> {
    match slot {
        Some(prev) if prev != observed => Err(RefillReason::IndexVersionChanged),
        Some(_) => Ok(()),
        None => {
            *slot = Some(observed.clone());
            Ok(())
        }
    }
}

fn check_clear_row(row: &Row) -> Result<(), RefillReason> {
    match ranked_state_step::check_clear_row_verdict(
        !row.units.is_empty(), row.valid == ValidTime::ALWAYS, row.expires.is_some(),
    ) {
        ranked_state_step::ClearRowVerdict::Clear => Ok(()),
        ranked_state_step::ClearRowVerdict::ErasureInvalidated => Err(RefillReason::ErasureInvalidated),
        ranked_state_step::ClearRowVerdict::IndexVersionChanged => Err(RefillReason::IndexVersionChanged),
    }
}

fn ranked_entry_row_bytes<S>(key: &RankedRowKey, _: &S, entry: &RankedEntry<Row>) -> u64 {
    let key_bytes = ranked_seed_step::ranked_key_bytes(key.0.len(), key.1.len());
    ranked_seed_step::entry_bytes(key_bytes, entry.held_bytes())
}

fn arc_ranked_entry_row_bytes<S>(
    key: &RankedRowKey,
    _: &S,
    entry: &Arc<RankedEntry<Row>>,
) -> u64 {
    let key_bytes = ranked_seed_step::ranked_key_bytes(key.0.len(), key.1.len());
    ranked_seed_step::entry_bytes(key_bytes, entry.held_bytes())
}

fn arc_overhead_only_bytes<S>(key: &RankedRowKey, _: &S, _: &Arc<RankedEntry<Row>>) -> u64 {
    ranked_seed_step::ranked_key_bytes(key.0.len(), key.1.len())
}

fn projected_entry_bytes(output: &Projection, entry: &RankedEntry<Row>) -> u64 {
    (output.held_bytes(&entry.row) as u64)
        .saturating_add(std::mem::size_of::<AdapterOrigin>() as u64)
}

fn projected_entry_row_bytes(key: &RankedRowKey, output: &Projection, entry: &RankedEntry<Row>) -> u64 {
    let key_bytes = ranked_seed_step::ranked_key_bytes(key.0.len(), key.1.len());
    ranked_seed_step::entry_bytes(key_bytes, projected_entry_bytes(output, entry))
}

fn text_seed_entry_bytes(
    key: &RankedRowKey,
    score: &F64,
    candidate: &super::text_top_k::TextCandidate,
    entry: &RankedEntry<Row>,
) -> Option<u64> {
    let base = checked_entry_bytes(&ranked_entry_row_bytes, key, score, entry).ok()?;
    let extra_struct = u64::try_from(stored_text_entry_extra_size::<RankedEntry<Row>>()).ok()?;
    let cand_bytes = text_candidate_overhead_bytes(candidate)?;
    base.checked_add(extra_struct)?.checked_add(cand_bytes)
}

fn key_bytes(key: &RankedRowKey) -> Result<u64, RefillReason> {
    sum_bytes(&[key.0.len() as u64, key.1.len() as u64])
}

fn value_bytes(heap: usize) -> Result<u64, RefillReason> {
    sum_bytes(&[std::mem::size_of::<Value>() as u64, heap as u64])
}

struct PartnerDemand {
    index: u64,
    bucket: u64,
    previous: u64,
    payload: u64,
}

fn partner_seed_entry_bytes(partner: &JoinedPartnerSpec, row: &Row) -> Result<PartnerDemand, RefillReason> {
    // Keyset::of_page(order, row, true, false), including repeated order fields.
    // check_clear_row excludes units before this point.
    let mut ks = sum_bytes(&[std::mem::size_of::<Keyset>() as u64,
        value_bytes(row.id.len())?, value_bytes(row.place.len())?])?;
    for order in &partner.right_order {
        let bytes = match &order.column {
            Column::Id => value_bytes(row.id.len())?,
            Column::Field(name) => row.columns.get(name).unwrap_or(&Value::Null).held_bytes() as u64,
            Column::Units | Column::ValidFrom | Column::ValidTo | Column::Expires => value_bytes(0)?,
        };
        ks = sum_bytes(&[ks, bytes])?;
    }
    let join = partner.right_key_column.borrowed_bytes(row)?;
    let index = sum_bytes(&[ks, ks, join, join, row.id.len() as u64, row.place.len() as u64, 256])?;
    let payload = if shows_right(partner.mode) {
        sum_bytes(&[partner.project.held_bytes(row) as u64, std::mem::size_of::<AdapterOrigin>() as u64, 16])?
    } else {
        0
    };
    Ok(PartnerDemand { index, bucket: sum_bytes(&[join, 64])?, previous: ks, payload })
}

fn partner_schema_identity(described: &Described, right_index: Option<&str>) -> Option<[u8; 32]> {
    if let Some(index_name) = right_index {
        let index_def = described.def.index(index_name)?;
        return Some(index_projection_of(&described.def, index_def, &[])?.identity());
    }
    let mut writer = rtdb_typed_model::Sha256Writer::with_prefix(b"rtdb.maintained.partner-schema.v1\0");
    bincode::serialize_into(&mut writer, &(&described.def, &described.added, &described.uncovered_fields)).ok()?;
    Some(writer.finalize())
}

/// Helper to compute a partner schema identity directly from a [`TableDef`] when testing
/// or verifying partner index versions externally.
pub fn partner_table_identity(def: &TableDef, right_index: Option<&str>) -> Option<[u8; 32]> {
    let described = Described {
        def: def.clone(),
        uncovered_fields: BTreeSet::new(),
        added: BTreeMap::new(),
        staged: Vec::new(),
    };
    partner_schema_identity(&described, right_index)
}

fn eval_vector_row(tests: &SpatialTests<'_>, leg: &VectorLegSpec, query_f32: &[f32], row: &Row) -> Result<VectorRowState, RefillReason> {
    let row_matches = tests.check(row).map_err(|_| RefillReason::InvalidSeed)?;
    let stored = match row.columns.get(&leg.column) {
        Some(Value::Vector(stored)) => Some(stored.as_slice()),
        _ => None,
    };
    exact_vector_state_from_stored(stored, query_f32, leg.within, row_matches)
}

fn eval_text_row(
    tests: &SpatialTests<'_>,
    leg: &TextLegSpec,
    query: &TextQuery,
    terms: &[TextTermSpec],
    row: &Row,
) -> Result<TextRowAnalysis, RefillReason> {
    let matched = tests.check(row).map_err(|_| RefillReason::InvalidSeed)?;
    Ok(analyze_text_row(query, terms, &leg.column, row, |_| matched))
}

fn check_fused_ceilings(
    ceilings: &[FusedCeiling],
    table: &TableName,
    row: &Row,
) -> Result<bool, RefillReason> {
    for ceiling in ceilings.iter().filter(|ceiling| &ceiling.table == table) {
        if !rtdb_typed_model::query::fuse::meets_ceiling(row, &ceiling.column, ceiling.query.iter().copied(), ceiling.within)
            .map_err(|_| RefillReason::UndirectedVector)?
        {
            return Ok(false);
        }
    }
    Ok(true)
}

fn eval_partner_key(tests: &SpatialTests<'_>, partner: &JoinedPartnerSpec, row: &Row) -> Result<Option<WrittenValue>, RefillReason> {
    if !tests.check(row).map_err(|_| RefillReason::InvalidSeed)? {
        return Ok(None);
    }
    partner.right_key(row)
}

fn covers(predicate: &Predicate, table: &TableName, place: &[u8]) -> bool {
    *table == predicate.table && predicate.admits_place(place)
}

/// Whether the first of `images` is of the row at `place` that is named `id`.
fn is_own_image(images: &[&Row], place: &[u8], id: &[u8]) -> bool {
    images.first().is_some_and(|prior| prior.place == place && prior.id == id)
}

/// What `event` says of the rows that `predicate` covers, with the covered prior images that it carries. None where it is about
/// no row.
#[allow(clippy::type_complexity)]
fn seen<'e>(
    predicate: &Predicate, event: &'e RankedChangeEvent,
) -> Result<Option<(Seen<&'e RankedEntry<Row>, RankedRowAt<'e>>, Vec<&'e Row>)>, RefillReason> {
    let (seen, images) = match event {
        RankedChangeEvent::Touched { table, place } => (Seen::Touched { covered: covers(predicate, table, place) }, Vec::new()),
        RankedChangeEvent::Put { table, after, before } => {
            let covered = covers(predicate, table, &after.row.place);
            if covered {
                check_clear_row(&after.row)?;
            }
            let images: Vec<&Row> = before.iter().filter(|prior| covers(predicate, table, &prior.place)).collect();
            let same = is_own_image(&images, &after.row.place, &after.row.id);
            (Seen::Put { after, covered, images: images.len(), same }, images)
        }
        RankedChangeEvent::Delete { table, place, id, before } => {
            let covered = covers(predicate, table, place);
            let images: Vec<&Row> = if covered { before.iter().collect() } else { Vec::new() };
            let same = is_own_image(&images, place, id);
            (Seen::Delete { at: RankedRowAt { id, place }, covered, images: images.len(), same }, images)
        }
        RankedChangeEvent::DependencyChanged | RankedChangeEvent::Schema { .. } | RankedChangeEvent::Erased { .. } => return Ok(None),
    };
    images.iter().try_for_each(|prior| check_clear_row(prior))?;
    Ok(Some((seen, images)))
}

/// The address that a delete names.
struct RankedRowAt<'e> {
    id: &'e Vec<u8>,
    place: &'e Vec<u8>,
}

/// The state of the row that an event changes, of which `images` are the covered images.
fn prior_state<S>(
    prior: Prior, images: &[&Row], state: &impl Fn(&Row) -> Result<S, RefillReason>,
) -> Result<PriorRowState<S>, RefillReason> {
    match prior {
        Prior::Absent | Prior::Moved => Ok(PriorRowState::Absent),
        Prior::Known => Ok(PriorRowState::Known(state(images.first().copied().ok_or(RefillReason::MissingPriorImage)?)?)),
        Prior::Unknown => Ok(PriorRowState::Unknown),
    }
}

/// The deletions of the rows that left, each of them by its own image.
fn departures<S, R>(
    images: &[&Row], state: &impl Fn(&Row) -> Result<S, RefillReason>,
) -> Result<Vec<RankedRowChange<S, R>>, RefillReason> {
    images.iter().map(|prior| {
        Ok(RankedRowChange::Delete { id: prior.id.clone(), place: prior.place.clone(), before: PriorRowState::Known(state(prior)?) })
    }).collect()
}

/// The deletions that a put row's move from another address makes.
fn moves<S, R>(
    prior: Prior, images: &[&Row], state: &impl Fn(&Row) -> Result<S, RefillReason>,
) -> Result<Vec<RankedRowChange<S, R>>, RefillReason> {
    if prior == Prior::Moved { departures(images, state) } else { Ok(Vec::new()) }
}

fn prior_of_deleted(known: bool) -> Prior {
    if known { Prior::Known } else { Prior::Unknown }
}

/// What `events` do to the rows that `predicate` covers, in order, as [`told`] rules. `state` is what a watch keeps of a row
/// version, and `kept` is what it stores of the row that the event at an ordinal leaves. The prior state is absent, or that of the
/// row's own image, or unknown. A covered touch refuses the whole batch, so its caller has to fill the watch again.
fn row_changes<S, R>(
    predicate: &Predicate,
    events: &[RankedChangeEvent],
    state: impl Fn(&Row) -> Result<S, RefillReason>,
    mut kept: impl FnMut(usize, &RankedEntry<Row>, &S) -> R,
) -> Result<Vec<RankedRowChange<S, R>>, RefillReason> {
    let mut changes = Vec::new();
    for (ordinal, event) in events.iter().enumerate() {
        let Some((seen, images)) = seen(predicate, event)? else { continue };
        match told(seen) {
            Told::Nothing => {}
            Told::Refill => return Err(RefillReason::MissingPriorImage),
            Told::Left => changes.extend(departures(&images, &state)?),
            Told::Put(after, prior) => {
                let next = state(&after.row)?;
                changes.extend(moves(prior, &images, &state)?);
                let before = prior_state(prior, &images, &state)?;
                let row = kept(ordinal, after, &next);
                let (id, place) = (after.row.id.clone(), after.row.place.clone());
                changes.push(RankedRowChange::Upsert { id, place, before, after: next, row });
            }
            Told::Deleted { at: RankedRowAt { id, place }, known } => {
                let before = prior_state(prior_of_deleted(known), &images, &state)?;
                changes.push(RankedRowChange::Delete { id: id.clone(), place: place.clone(), before });
            }
        }
    }
    Ok(changes)
}

/// The entry that a watch stores of a row it covers.
fn projected(projection: &Projection, after: &RankedEntry<Row>) -> RankedEntry<Row> {
    RankedEntry { row: projection.copy(&after.row), origin: after.origin }
}

/// One entry for each row that several legs of a fused watch over one table store.
#[derive(Default)]
struct SharedEntries(BTreeMap<(TableName, usize), Arc<RankedEntry<Row>>>);

impl SharedEntries {
    fn entry(&mut self, table: &TableName, ordinal: usize, projection: &Projection, after: &RankedEntry<Row>) -> Arc<RankedEntry<Row>> {
        self.0.entry((table.clone(), ordinal)).or_insert_with(|| Arc::new(projected(projection, after))).clone()
    }
}

fn partner_row_changes(
    partner: &JoinedPartnerSpec, events: &[RankedChangeEvent],
) -> Result<Vec<JoinedPartnerRowChange<Arc<RankedEntry<Row>>>>, RefillReason> {
    let tests = ranked_tests(&partner.predicate)?;
    let changes = row_changes(&partner.predicate, events, |row| eval_partner_key(&tests, partner, row), |_, after, key| {
        key.is_some().then(|| {
            let stored = if shows_right(partner.mode) {
                PartnerStored::Row(Arc::new(projected(&partner.project, after)))
            } else {
                PartnerStored::Marker
            };
            (Keyset::of_page(&partner.right_order, &after.row, true, false), stored)
        })
    })?;
    changes.into_iter().map(|change| Ok(match change {
        RankedRowChange::Upsert { id, place, before, after, row } => JoinedPartnerRowChange::Upsert {
            key: (id, place), before,
            after: match after.zip(row) {
                Some((key, (position, stored))) => Some((key, partner_place(position)?, stored)),
                None => None,
            },
        },
        RankedRowChange::Delete { id, place, before } => JoinedPartnerRowChange::Delete { key: (id, place), before },
    })).collect()
}

// ── Canonical answer fingerprinting, which clones no row ─────────────────────

/// The digest of what a reader sees of `row`. No field of a row is left out but the columns that `output` does not keep.
fn row_digest(output: &Projection, row: &Row) -> [u8; 32] {
    let Row { id, place, units, valid, expires, columns } = row;
    let kept = || columns.iter().filter(|(name, _)| output.keeps(name));
    let mut writer = rtdb_typed_model::Sha256Writer::with_prefix(b"rtdb.maintained.ranked-answer-row.v1\0");
    writer.value(&(id, place, units, valid, expires, kept().count() as u64));
    for column in kept() { writer.value(&column); }
    writer.finalize()
}

/// The digest of the snapshot that [`RankedInner::snapshot_answer`] gives under the same projection, with the digest of
/// each row in its place, and with one origin for all entries where the projection does not include origins.
fn compute_answer_fingerprint(
    inner: &RankedInner,
    projection: &RankedProjection,
) -> RankedAnswerFingerprint {
    let shown = inner.shown(projection, &|output, origins, entry| {
        let RankedEntry { row, origin } = entry;
        RankedEntry { row: row_digest(output, row), origin: if origins { *origin } else { AdapterOrigin::Staged } }
    });
    RankedAnswerFingerprint(digest(b"rtdb.maintained.ranked-answer-fingerprint.v3\0", &shown))
}

// ── Adversarial & positive unit tests ───────────────────────────────────────

#[cfg(test)]
mod tests {
    use rtdb_typed_model::{
        filter::Compare, model::{ColumnDef, ColumnType, IndexDef, IndexKind},
        query::{RankedPageMeta, RankedPosition, ReadFootprint, TextServed},
    };
    use rtdb_value::coord::{Cut, Version};

    use super::*;
    use crate::maintained::exact_cosine_distance;
    use crate::query::RankQuery;

    fn table(name: &str) -> TableName {
        TableName::new("app", name).unwrap()
    }

    fn ver(generation: u64, tag: u8) -> RankedIndexVersion {
        RankedIndexVersion {
            table_generation: generation,
            projection_identity: [tag; 32],
            router_generation: None,
        }
    }

    fn origin(pos: u64) -> AdapterOrigin {
        AdapterOrigin::Committed { database: None, position: pos }
    }

    fn cursor_at(score: F64, id: &[u8], place: &[u8]) -> RankedCursor {
        RankedCursor {
            cut: Cut::new([1; 16], 10),
            generation: [2; 32],
            ranking: [3; 32],
            position: RankedPosition {
                table: None,
                score,
                cell: 0,
                id: id.to_vec(),
                place: place.to_vec(),
                version: Version(10),
                ordinal: 0,
                valid_from: i64::MIN,
            },
        }
    }

    fn pred(tbl: &str, places: &[&str], filter: Option<Filter>) -> Predicate {
        Predicate {
            table: table(tbl),
            places: places.iter().map(|p| p.as_bytes().to_vec()).collect(),
            families: BTreeSet::new(),
            valid: ValidSelect::All,
            filter,
        }
    }

    fn mk_row(id: &str, place: &str, cols: impl IntoIterator<Item = (&'static str, Value)>) -> Row {
        Row {
            id: id.as_bytes().to_vec(),
            place: place.as_bytes().to_vec(),
            units: BTreeSet::new(),
            valid: ValidTime::ALWAYS,
            expires: None,
            columns: cols.into_iter().map(|(k, v)| (k.to_owned(), v)).collect(),
        }
    }

    fn clear_page(events: Vec<RankedChangeEvent>) -> RankedChangePage {
        RankedChangePage {
            restored: false,
            groups: vec![RankedCommitGroup { erasure_clear: true, events }],
        }
    }

    #[test]
    fn only_committed_first_pages_with_fixed_terms_can_be_maintained() {
        let analyzer = TextAnalyzer(rtdb_text::Analyzer::Simple);
        let read = Query {
            predicate: pred("docs", &["p"], None),
            shape: Shape::Text {
                index: "search".into(), query: "lamp".into(), project: Projection::All, limit: 3, after: None,
            },
            staged: Staged::default(),
            section_after: None,
        };
        let leg = |q| TextLegSpec::from_query(q, "body", analyzer);
        assert_eq!(leg(read.clone()).unwrap().predicate, read.predicate);
        let mut staged = read.clone();
        staged.staged = Staged::new(vec![], vec![(b"p".to_vec(), b"x".to_vec())]).unwrap();
        assert_eq!(leg(staged), Err(RefillReason::InvalidSeed));
        let mut timed = read.clone();
        timed.predicate.valid = ValidSelect::At(13);
        assert_eq!(leg(timed), Err(RefillReason::InvalidSeed));
        let mut pattern = read.clone();
        let Shape::Text { query, .. } = &mut pattern.shape else { unreachable!() };
        *query = "lam*".into();
        assert_eq!(leg(pattern), Err(RefillReason::InvalidSeed));
        let mut paged = read;
        let Shape::Text { after, .. } = &mut paged.shape else { unreachable!() };
        *after = Some(cursor_at(F64(1.0), b"x", b"p"));
        assert_eq!(leg(paged), Err(RefillReason::InvalidSeed));
    }

    #[test]
    fn a_corrupt_negated_spatial_residual_invalidates_the_seed() {
        let area = SpatialArea::Near { lon: F64(0.0), lat: F64(0.0), radius_m: F64(5.0) };
        let filter = Filter::Spatial { column: "boundary".into(), area: area.clone() };
        let predicate = pred("shops", &["p"], Some(Filter::Not(Box::new(filter))));
        let tests = ranked_tests(&predicate).unwrap();
        let scorer = SpatialRowScorer::new(&area, "loc").unwrap();
        let row = mk_row("a", "p", [
            ("loc", Value::Point { lon: F64(0.0), lat: F64(0.0) }),
            ("boundary", Value::Geometry(vec![1])),
        ]);
        assert_eq!(spatial_seed_rank(&tests, &scorer, &row), Err(RefillReason::InvalidSeed));
    }

    #[test]
    fn spatial_reseed_preserves_the_filter_and_closed_radius() {
        let predicate = pred("shops", &["p"], Some(Filter::Compare {
            column: Column::Field("country".into()), op: Compare::Eq, value: Value::Utf8("FR".into()),
        }));
        let read = |radius_m| Query {
            predicate: predicate.clone(),
            shape: Shape::Spatial {
                index: "near".into(), project: Projection::All, limit: 1, after: None,
                area: SpatialArea::Near { lon: F64(0.0), lat: F64(0.0), radius_m: F64(radius_m) },
            },
            staged: Staged::default(),
            section_after: None,
        };
        assert_eq!(SpatialLegSpec::from_query(read(-1.0), "loc"), Err(RefillReason::InvalidSeed));
        let leg = SpatialLegSpec::from_query(read(0.0), "loc").unwrap();
        let point = |lon| Value::Point { lon: F64(lon), lat: F64(0.0) };
        let scorer = leg.scorer().unwrap();
        assert_eq!(scorer.score_value(&point(0.0)).unwrap().unwrap().score, F64(0.0));
        assert_eq!(scorer.score_value(&point(0.01)).unwrap(), None);
        let spec = RankedStateSpec::Spatial {
            leg, limit: 1, lookahead: 1, projection: RankedProjection::columns(BTreeSet::new()),
        };
        let source = &spec.requirements().unwrap()[&predicate.table];
        assert_eq!(source.coverage, predicate);
        let seed = RankedSeedSession::new(spec.clone(), 1 << 20).unwrap().next_step();
        assert_eq!(seed, RankedSeedSession::new(spec, 1 << 20).unwrap().next_step());
        let RankedSeedStep::Read { query, .. } = seed else { panic!() };
        assert_eq!(query.predicate, predicate);
        let Shape::Spatial { area, project, after, .. } = query.shape else { panic!() };
        assert!(matches!(area, SpatialArea::Near { radius_m, .. } if radius_m == F64(0.0)));
        assert_eq!(after, None);
        assert_eq!(project, source.change_projection());
        assert_eq!(project, Projection::Columns(["country".into(), "loc".into()].into()));
    }

    #[test]
    fn one_change_interest_preserves_both_filtered_roles_of_a_self_join() {
        let left_filter = Filter::IsNull(Column::Field("archived".into()));
        let right_filter = Filter::IsNull(Column::Field("closed".into()));
        let mut spec = RankedStateSpec::Joined {
            left: Box::new(RankedStateSpec::Vector {
                leg: VectorLegSpec {
                    predicate: pred("docs", &["east"], Some(left_filter.clone())),
                    index: "by_vec".into(),
                    column: "vec".into(),
                    query_vector: vec![F32(1.0), F32(0.0)],
                    within: Some(F64(0.5)),
                    tracks_counters: true,
                },
                limit: 1,
                lookahead: 2,
                projection: RankedProjection::columns_with_origin(["title".into()].into(), false),
            }),
            partner: JoinedPartnerSpec {
                predicate: pred("docs", &["east"], Some(right_filter.clone())),
                left_key_columns: [(table("docs"), JoinKeyColumn::Field("owner".into()))].into(),
                right_key_column: JoinKeyColumn::Field("key".into()),
                right_index: Some("by_key".into()),
                mode: Mode::Semi,
                project: Projection::All,
                right_order: vec![OrderKey { column: Column::Field("seq".into()), descending: false }],
                pair_limit: 2,
                max_partner_fanout_per_key: 4,
                max_total_partner_rows: 8,
            },
        };
        let fields = |names: &[&str]| Projection::Columns(names.iter().map(|n| n.to_string()).collect());
        for mode in [Mode::Semi, Mode::Anti, Mode::Inner, Mode::Left] {
            let RankedStateSpec::Joined { partner, .. } = &mut spec else { unreachable!() };
            partner.mode = mode;
            let sources = spec.requirements().unwrap();
            assert_eq!(sources.len(), 1);
            let source = &sources[&table("docs")];
            assert_eq!(source.coverage, pred("docs", &["east"], Some(Filter::Or(vec![
                left_filter.clone(), right_filter.clone(),
            ]))));
            let left = source.ranked.as_ref().unwrap();
            assert_eq!(left.fetch, fields(&["title", "archived", "vec", "owner", "key"]));
            assert_eq!(left.retained, fields(&["title", "owner"]));
            assert_eq!(left.output, fields(&["title"]));
            let right = source.partner.as_ref().unwrap();
            match mode {
                Mode::Semi | Mode::Anti => {
                    assert_eq!(right.fetch, fields(&["closed", "key", "seq", "owner"]));
                    assert_eq!(right.retained, fields(&[]));
                    assert_eq!(right.output, fields(&[]));
                    assert_eq!(source.change_projection(), fields(&[
                        "title", "archived", "vec", "owner", "closed", "key", "seq",
                    ]));
                }
                Mode::Inner | Mode::Left => {
                    assert_eq!(right.fetch, Projection::All);
                    assert_eq!(right.retained, Projection::All);
                    assert_eq!(right.output, Projection::All);
                    assert_eq!(source.change_projection(), Projection::All);
                }
            }
        }
        // A narrowed pair partner keeps and returns its projection, yet still
        // fetches the filter, key and order columns admission and repair read.
        for mode in [Mode::Inner, Mode::Left] {
            let RankedStateSpec::Joined { partner, .. } = &mut spec else { unreachable!() };
            partner.mode = mode;
            partner.project = fields(&["name"]);
            let sources = spec.requirements().unwrap();
            let source = &sources[&table("docs")];
            let right = source.partner.as_ref().unwrap();
            assert_eq!(right.fetch, fields(&["name", "closed", "key", "seq", "owner"]));
            assert_eq!(right.retained, fields(&["name"]));
            assert_eq!(right.output, fields(&["name"]));
            assert_eq!(source.change_projection(), fields(&[
                "title", "archived", "vec", "owner", "name", "closed", "key", "seq",
            ]));
            let row = mk_row("r1", "east", [("name", Value::Utf8("kept".into())),
                ("key", Value::Utf8("k".into())), ("body", Value::Utf8("dropped".into()))]);
            let RankedStateSpec::Joined { partner, .. } = &spec else { unreachable!() };
            let kept = partner.kept(row);
            assert_eq!(kept.columns.keys().map(String::as_str).collect::<Vec<_>>(), ["name"]);
        }
    }

    #[test]
    fn minimal_projection_excludes_wide_blobs_and_unifies_shared_fused_table() {
        let p = pred(
            "docs",
            &["p1"],
            Some(Filter::Compare {
                column: Column::Field("tag".into()),
                op: Compare::Eq,
                value: Value::Utf8("ok".into()),
            }),
        );
        let spec = RankedStateSpec::Fused {
            legs: vec![
                FusedLegSpec {
                    weight: F64(1.0),
                    kind: FusedLegSpecKind::Vector(VectorLegSpec {
                        predicate: p.clone(),
                        index: "v_idx".into(),
                        column: "emb".into(),
                        query_vector: vec![F32(1.0), F32(0.0)],
                        within: Some(F64(0.5)),
                        tracks_counters: true,
                    }),
                },
                FusedLegSpec {
                    weight: F64(1.0),
                    kind: FusedLegSpecKind::Text(TextLegSpec {
                        predicate: p,
                        index: "t_idx".into(),
                        column: "body".into(),
                        analyzer: TextAnalyzer(rtdb_text::Analyzer::Simple),
                        query_text: "fox".into(),
                    }),
                },
            ],
            limit: 4,
            lookahead: 4,
            require_all: false,
            projection: RankedProjection::columns(BTreeSet::from(["title".to_owned()])),
        };
        let sources = spec.requirements().unwrap();
        assert_eq!(sources.len(), 1);
        let source = &sources[&table("docs")];
        assert_eq!(source.coverage, pred("docs", &["p1"], None));
        let columns = source.ranked.as_ref().unwrap();
        let p0 = source.change_projection();
        assert_eq!(p0, columns.fetch);
        assert_eq!(columns.retained, Projection::Columns(["title".into(), "emb".into()].into()));
        assert_eq!(columns.output, Projection::Columns(["title".into()].into()));
        {
            let session = RankedSeedSession::new(spec.clone(), 1 << 20).unwrap();
            let [SeedLegState::Vector { fetch_projection: a, retained_projection: ra, .. },
                SeedLegState::Text { fetch_projection: b, retained_projection: rb, .. }] =
                session.legs.as_slice() else { panic!("expected both components") };
            assert_eq!(a, &p0);
            assert_eq!(b, a);
            assert_eq!(ra, &columns.retained);
            assert_eq!(rb, ra);
        }
        let mut split = spec.clone();
        let RankedStateSpec::Fused { legs, .. } = &mut split else { unreachable!() };
        let FusedLegSpecKind::Text(t) = &mut legs[1].kind else { unreachable!() };
        t.predicate.places.insert(b"outside".to_vec());
        assert_eq!(split.requirements(), Err(RefillReason::InvalidSeed));
        assert_eq!(
            p0,
            Projection::Columns(BTreeSet::from([
                "title".to_owned(),
                "tag".to_owned(),
                "emb".to_owned(),
                "body".to_owned(),
            ]))
        );
    }

    #[test]
    fn fused_spatial_legs_require_distance_order_and_fetch_geometry_without_retaining_it() {
        let predicate = pred("places", &["p1"], None);
        let spatial = |area| FusedLegSpec {
            weight: F64(1.0),
            kind: FusedLegSpecKind::Spatial(SpatialLegSpec {
                predicate: predicate.clone(), index: "geo".into(), column: "loc".into(), area,
            }),
        };
        let spec = |area| RankedStateSpec::Fused {
            legs: vec![spatial(SpatialArea::Knn { lon: F64(0.0), lat: F64(0.0) }), spatial(area)],
            limit: 2, lookahead: 1, require_all: false, projection: RankedProjection::columns(["name".into()].into()),
        };
        let region = SpatialArea::Within { west: F64(0.0), south: F64(0.0), east: F64(1.0), north: F64(1.0) };
        assert_eq!(spec(region).validate(), Err(RefillReason::InvalidSeed));
        let distance = spec(SpatialArea::Near { lon: F64(1.0), lat: F64(1.0), radius_m: F64(100.0) });
        let requirements = distance.requirements().unwrap();
        let columns = requirements[&predicate.table].ranked.as_ref().unwrap();
        assert_eq!(columns.fetch, Projection::Columns(["loc".into(), "name".into()].into()));
        assert_eq!(columns.retained, Projection::Columns(["name".into()].into()));
        let mut session = RankedSeedSession::new(distance, 1 << 20).unwrap();
        for index in 0..2 {
            let RankedSeedStep::Read { leg_index, query, .. } = session.next_step() else { panic!() };
            assert_eq!(leg_index, index);
            assert!(matches!(query.shape, Shape::Spatial { limit: MAX_FUSE_WINDOW, .. }));
            session.ingest_ranked_page(index, RankedSeedPage {
                rows: Vec::new(), resume: None,
                meta: Some(rtdb_typed_model::query::RankedPageMeta { index_version: ver(1, 1), text_served: None }),
            }, None).unwrap();
        }
        let mut state = session.finish().unwrap();
        state.check_index_versions(&[ver(1, 1), ver(1, 1)]).unwrap();
        assert_eq!(state.check_index_versions(&[ver(1, 1), ver(2, 1)]), Err(RefillReason::IndexVersionChanged));
        assert!(state.is_poisoned());
    }

    #[test]
    fn spatial_cross_place_move_multi_place_duplicate_ids_and_before_image_gap() {
        let leg = SpatialLegSpec {
            predicate: pred("places", &["p1", "p2"], None),
            index: "geo".into(),
            column: "loc".into(),
            area: SpatialArea::Near { lon: F64(0.0), lat: F64(0.0), radius_m: F64(100_000.0) },
        };
        let spec = RankedStateSpec::Spatial {
            leg: leg.clone(),
            limit: 2,
            lookahead: 2,
            projection: RankedProjection::columns(BTreeSet::from(["name".to_owned()])),
        };
        let setup = spec.seed_setup_bytes().unwrap();
        let mut wide = spec.clone();
        let RankedStateSpec::Spatial { leg: wide_leg, .. } = &mut wide else { unreachable!() };
        wide_leg.predicate.places.insert(vec![7; 8192]);
        assert!(wide.seed_setup_bytes().unwrap() >= setup + 8192);
        let wide_session = RankedSeedSession::new(wide, 1 << 20).unwrap();
        assert!(wide_session.read_scratch_bytes().unwrap() >= 4 * 8192);
        let mut session = RankedSeedSession::new(spec, 1 << 20).unwrap();
        let RankedSeedStep::Read { leg_index, kind, query, .. } = session.next_step() else {
            panic!("expected spatial read");
        };
        assert_eq!((leg_index, kind), (0, RankedSeedReadKind::RankedPage));
        assert!(matches!(query.shape, Shape::Spatial { limit: 5, .. }));

        // Two rows with the SAME id "dup" at DIFFERENT places "p1" and "p2" plus wide unused blob.
        let r1 = mk_row(
            "dup",
            "p1",
            [
                ("name", Value::Utf8("at-p1".into())),
                ("loc", Value::Point { lon: F64(0.0), lat: F64(0.0) }),
                ("blob", Value::Utf8("X".repeat(8192))),
            ],
        );
        let r2 = mk_row(
            "dup",
            "p2",
            [
                ("name", Value::Utf8("at-p2".into())),
                ("loc", Value::Point { lon: F64(0.01), lat: F64(0.0) }),
            ],
        );
        let scorer = SpatialRowScorer::new(&leg.area, "loc").unwrap();
        let s1 = scorer.score_row(&r1).unwrap().unwrap().score;
        let s2 = scorer.score_row(&r2).unwrap().unwrap().score;

        let page = RankedPage {
            rows: vec![((r1.clone(), origin(1)), s1), ((r2.clone(), origin(2)), s2)],
            resume: None,
            footprint: ReadFootprint::from(&leg.predicate),
            meta: Some(RankedPageMeta { index_version: ver(7, 1), text_served: None }),
        };
        session.ingest_ranked_page(0, page, None).unwrap();
        let mut state = session.finish().unwrap();
        let RankedInner::Spatial { operator, .. } = &state.inner else { unreachable!() };
        assert_eq!(state.retained_bytes(), operator.retained_bytes()
            + ranked_index_bytes(operator.resident_entries(), operator.cutoff()).unwrap());
        assert!(state.retained_bytes() > operator.retained_bytes());
        let change = clear_page(vec![RankedChangeEvent::Delete {
            table: table("places"), id: r1.id.clone(), place: r1.place.clone(),
            before: vec![r1.clone()],
        }]);
        let payloads: u64 = operator.resident_entries().map(|(_, _, e)| e.row.held_bytes() as u64).sum();
        assert!(state.repair_growth_bytes(&change.groups[0]).unwrap() >= 4 * payloads);
        // Output projection strips `loc` and `blob` while preserving `origin` (`_pos`).
        let RankedSnapshot::Spatial { entries, truncated } = state.snapshot_answer() else {
            panic!("expected Spatial snapshot");
        };
        assert!(!truncated);
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].0.row.place, b"p1");
        assert_eq!(entries[0].0.origin, origin(1));
        assert!(!entries[0].0.row.columns.contains_key("blob"));
        assert!(!entries[0].0.row.columns.contains_key("loc"));
        assert_eq!(entries[1].0.row.place, b"p2");

        // Cross-place move of ("dup", "p1") OUT of selected places to "p3" must retract ("dup", "p1")!
        let moved = mk_row(
            "dup",
            "p3",
            [
                ("name", Value::Utf8("at-p3".into())),
                ("loc", Value::Point { lon: F64(0.0), lat: F64(0.0) }),
            ],
        );
        let step = state.step_page(&clear_page(vec![RankedChangeEvent::Put {
            table: table("places"),
            after: RankedEntry { row: moved, origin: origin(3) },
            before: vec![r1],
        }]));
        assert!(matches!(step, RankedStateStep::Changed { .. }));
        let RankedSnapshot::Spatial { entries, .. } = state.snapshot_answer() else {
            unreachable!()
        };
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].0.row.place, b"p2");

        // One page compares its two ends. Each group alone names its change.
        let mut back = clear_page(vec![RankedChangeEvent::Delete {
            table: table("places"), id: r2.id.clone(), place: r2.place.clone(), before: vec![r2.clone()],
        }]);
        back.groups.extend(clear_page(vec![RankedChangeEvent::Put {
            table: table("places"), after: RankedEntry { row: r2.clone(), origin: origin(2) }, before: vec![],
        }]).groups);
        assert_eq!(state.step_page(&back), RankedStateStep::Quiet);
        for group in back.groups {
            let page = RankedChangePage { restored: false, groups: vec![group] };
            assert!(matches!(state.step_page(&page), RankedStateStep::Changed { .. }));
        }

        let touched = |name: &str| clear_page(vec![RankedChangeEvent::Touched {
            table: TableName::new("sys", name).unwrap(), place: b"p2".to_vec(),
        }]);
        assert_eq!(state.step_page(&touched("other")), RankedStateStep::Quiet);

        // Before-image gap on Delete must poison with MissingPriorImage.
        let gap = state.step_page(&clear_page(vec![RankedChangeEvent::Delete {
            table: table("places"),
            place: b"p2".to_vec(),
            id: b"dup".to_vec(),
            before: Vec::new(),
        }]));
        assert_eq!(gap, RankedStateStep::NeedsRefill(RefillReason::MissingPriorImage));
        assert!(state.is_poisoned());
        assert_eq!(state.retained_bytes(), 0);
    }

    #[test]
    fn vector_multipage_seed_preserves_exact_page_limit_ties_and_refuses_tight_budget() {
        // Multi-page exact vector seed: limit=100, lookahead=40 -> target=140, need=141 > 128!
        // Page 1 and Page 2 MUST both request limit=128 so RTDB `ranked_digest` matches cursor!
        let leg = VectorLegSpec {
            predicate: pred("items", &["p1"], None),
            index: "emb_idx".into(),
            column: "emb".into(),
            query_vector: vec![F32(1.0), F32(0.0)],
            within: None,
            tracks_counters: true,
        };
        let spec = RankedStateSpec::Vector {
            leg: leg.clone(),
            limit: 100,
            lookahead: 40,
            projection: RankedProjection::columns(BTreeSet::new()),
        };
        let mut session = RankedSeedSession::new(spec.clone(), 1 << 20).unwrap();

        let served = VectorServed {
            route: rtdb_typed_model::query::VectorRoute::Unknown,
            mode: Nearness::Exact,
            exact: true,
            bound: F64(2.0),
            examined: 20_000, // > 16_384 old cliff!
            beyond: 0, after_approximate: false,
        };
        let mk_vec_row = |i: usize| {
            mk_row(
                &format!("row-{i:05}"),
                "p1",
                [("emb", Value::Vector(vec![F32(1.0), F32(0.0)]))],
            )
        };

        let RankedSeedStep::Read { query: q1, .. } = session.next_step() else { panic!() };
        assert!(matches!(q1.shape, Shape::Vector { limit: 128, after: None, .. }));
        let page1 = RankedPage {
            rows: (0..128).map(|i| ((mk_vec_row(i), origin(i as u64)), F64(0.0))).collect(),
            resume: Some(cursor_at(F64(0.0), b"row-00127", b"p1")),
            footprint: ReadFootprint::from(&leg.predicate),
            meta: Some(RankedPageMeta { index_version: ver(2, 9), text_served: None }),
        };
        session.ingest_ranked_page(0, page1, Some(served)).unwrap();

        let RankedSeedStep::Read { query: q2, .. } = session.next_step() else { panic!() };
        assert!(matches!(q2.shape, Shape::Vector { limit: 128, after: Some(_), .. }));
        // Page 2 supplies rows 128..150; rows 128..140 fill lookahead (total 140), row 140 sets exact cutoff.
        let page2 = RankedPage {
            rows: (128..150).map(|i| ((mk_vec_row(i), origin(i as u64)), F64(0.0))).collect(),
            resume: Some(cursor_at(F64(0.0), b"row-00149", b"p1")),
            footprint: ReadFootprint::from(&leg.predicate),
            meta: Some(RankedPageMeta { index_version: ver(2, 9), text_served: None }),
        };
        session.ingest_ranked_page(0, page2, Some(served)).unwrap();
        assert_eq!(session.next_step(), RankedSeedStep::Ready);

        let mut state = session.finish().unwrap();
        assert!(!state.is_complete());
        assert!(state.truncated());
        assert!(state.snapshot_bytes_checked().unwrap() > 0);

        // A unit-bearing write immediately invalidates the plan with ErasureInvalidated.
        let mut unit_row = mk_vec_row(0);
        unit_row.units.insert(b"custody-unit".to_vec());
        assert_eq!(
            state.step_page(&clear_page(vec![RankedChangeEvent::Put {
                table: table("items"),
                after: RankedEntry { row: unit_row, origin: origin(999) },
                before: vec![mk_vec_row(0)],
            }])),
            RankedStateStep::NeedsRefill(RefillReason::ErasureInvalidated),
        );

        // Pre-page tight memory budget refuses cleanly and zeroes buffers.
        let mut tight = RankedSeedSession::new(spec, 64).unwrap();
        let tiny_page = RankedPage {
            rows: vec![((mk_vec_row(0), origin(1)), F64(0.0))],
            resume: None,
            footprint: ReadFootprint::from(&leg.predicate),
            meta: Some(RankedPageMeta { index_version: ver(2, 9), text_served: None }),
        };
        assert_eq!(
            tight.ingest_ranked_page(0, tiny_page, Some(served)),
            Err(RefillReason::MemoryBound),
        );
        assert_eq!(tight.retained_bytes(), 0);
    }

    #[test]
    fn text_exact_corpus_drift_and_published_epoch_rebaseline_through_ranked_state() {
        let leg = TextLegSpec {
            predicate: pred("docs", &["p1"], None),
            index: "search".into(),
            column: "body".into(),
            analyzer: TextAnalyzer(rtdb_text::Analyzer::Simple),
            query_text: "audit".into(),
        };
        let spec = RankedStateSpec::Text {
            leg: leg.clone(),
            limit: 2,
            lookahead: 2,
            projection: RankedProjection::all(),
        };
        let q = TextQuery::analyzed(rtdb_text::Analyzer::Simple, "audit").unwrap();
        let terms = TextTermSpec::from_query(&q).unwrap();

        let d1 = mk_row("d1", "p1", [("body", Value::Utf8("audit audit".into()))]);
        let stats = TextStatistics { documents: 1, length: 2, frequencies: vec![1] };
        let cand = analyze_text_row(&q, &terms, "body", &d1, |_| true).into_candidate(&terms);
        let score = score_text_candidate(&stats, &terms, &cand);

        // 1. Exact mode with complete set: unrelated doc shifts avgdl -> rescored incrementally!
        let mut exact_sess = RankedSeedSession::new(spec.clone(), 1 << 20).unwrap();
        exact_sess
            .ingest_ranked_page(
                0,
                RankedPage {
                    rows: vec![((d1.clone(), origin(1)), score)],
                    resume: None,
                    footprint: ReadFootprint::from(&leg.predicate),
                    meta: Some(RankedPageMeta {
                        index_version: ver(3, 5),
                        text_served: Some(TextServed {
                            statistics: stats.clone(),
                            mode: TextCorpusMode::Exact,
                        }),
                    }),
                },
                None,
            )
            .unwrap();
        let mut exact_state = exact_sess.finish().unwrap();
        let fp_before = exact_state.answer_fingerprint();
        let unrelated = mk_row("u1", "p1", [("body", Value::Utf8("one two three four five".into()))]);
        let step = exact_state.step_page(&clear_page(vec![RankedChangeEvent::Put {
            table: table("docs"),
            after: RankedEntry { row: unrelated.clone(), origin: origin(2) },
            before: Vec::new(),
        }]));
        match step {
            RankedStateStep::Changed { fingerprint } => assert_ne!(fingerprint, fp_before),
            other => panic!("expected Changed BM25 rescore, got {other:?}"),
        }

        // The query has no hit in this corpus, and yet the statistics that the snapshot shows change.
        let mut empty_sess = RankedSeedSession::new(spec.clone(), 1 << 20).unwrap();
        empty_sess
            .ingest_ranked_page(
                0,
                RankedPage {
                    rows: Vec::new(),
                    resume: None,
                    footprint: ReadFootprint::from(&leg.predicate),
                    meta: Some(RankedPageMeta {
                        index_version: ver(3, 5),
                        text_served: Some(TextServed {
                            statistics: TextStatistics { documents: 0, length: 0, frequencies: vec![0] },
                            mode: TextCorpusMode::Exact,
                        }),
                    }),
                },
                None,
            )
            .unwrap();
        let mut empty_state = empty_sess.finish().unwrap();
        assert!(matches!(
            empty_state.step_page(&clear_page(vec![RankedChangeEvent::Put {
                table: table("docs"),
                after: RankedEntry { row: unrelated.clone(), origin: origin(2) },
                before: Vec::new(),
            }])),
            RankedStateStep::Changed { .. }
        ));
        assert!(matches!(
            empty_state.snapshot_answer(),
            RankedSnapshot::Text { entries, statistics: Some(statistics), .. } if entries.is_empty() && statistics.documents == 1
        ));

        // A reader that does not show the statistics is not woken by a corpus that moves no hit, and its snapshot has none.
        let RankedStateSpec::Text { projection, .. } = &spec else { panic!() };
        let hidden = RankedStateSpec::Text {
            leg: leg.clone(), limit: 2, lookahead: 2,
            projection: RankedProjection { include_statistics: false, ..projection.clone() },
        };
        let mut session = RankedSeedSession::new(hidden, 1 << 20).unwrap();
        session.ingest_ranked_page(0, RankedPage {
            rows: Vec::new(),
            resume: None,
            footprint: ReadFootprint::from(&leg.predicate),
            meta: Some(RankedPageMeta {
                index_version: ver(3, 5),
                text_served: Some(TextServed {
                    statistics: TextStatistics { documents: 0, length: 0, frequencies: vec![0] },
                    mode: TextCorpusMode::Exact,
                }),
            }),
        }, None).unwrap();
        let mut hidden_state = session.finish().unwrap();
        let put = |row: &Row, at| clear_page(vec![RankedChangeEvent::Put {
            table: table("docs"), after: RankedEntry { row: row.clone(), origin: origin(at) }, before: Vec::new(),
        }]);
        assert_eq!(hidden_state.step_page(&put(&unrelated, 2)), RankedStateStep::Quiet);
        assert!(matches!(hidden_state.snapshot_answer(), RankedSnapshot::Text { statistics: None, .. }));
        assert!(matches!(hidden_state.step_page(&put(&d1, 3)), RankedStateStep::Changed { .. }));

        // 2. PublishedEpoch mode: same unrelated doc insert forces CorpusStatsDrifted refill!
        let mut pub_sess = RankedSeedSession::new(spec, 1 << 20).unwrap();
        pub_sess
            .ingest_ranked_page(
                0,
                RankedPage {
                    rows: vec![((d1, origin(1)), score)],
                    resume: None,
                    footprint: ReadFootprint::from(&leg.predicate),
                    meta: Some(RankedPageMeta {
                        index_version: ver(3, 5),
                        text_served: Some(TextServed {
                            statistics: stats,
                            mode: TextCorpusMode::PublishedEpoch,
                        }),
                    }),
                },
                None,
            )
            .unwrap();
        let mut pub_state = pub_sess.finish().unwrap();
        assert_eq!(
            pub_state.step_page(&clear_page(vec![RankedChangeEvent::Put {
                table: table("docs"),
                after: RankedEntry { row: unrelated, origin: origin(2) },
                before: Vec::new(),
            }])),
            RankedStateStep::NeedsRefill(RefillReason::CorpusStatsDrifted),
        );
    }

    #[test]
    fn joined_partner_only_mutation_index_version_drift_and_dependency_change_invalidate() {
        let left_leg = VectorLegSpec {
            predicate: pred("chunks", &["p1"], None),
            index: "emb_idx".into(),
            column: "emb".into(),
            query_vector: vec![F32(1.0), F32(0.0)],
            within: None,
            tracks_counters: true,
        };
        let partner = JoinedPartnerSpec::guard_only(
            pred("heads", &["p1"], None),
            [(table("chunks"), JoinKeyColumn::Field("head_id".into()))].into(),
            JoinKeyColumn::Id,
            None,
        );
        let spec = RankedStateSpec::Joined {
            left: Box::new(RankedStateSpec::Vector {
                leg: left_leg.clone(),
                limit: 2,
                lookahead: 2,
                projection: RankedProjection::columns(BTreeSet::from(["title".to_owned()])),
            }),
            partner,
        };

        let mut session = RankedSeedSession::new(spec, 1 << 20).unwrap();
        // Step 0: left vector leg.
        assert!(matches!(
            session.next_step(),
            RankedSeedStep::Read { leg_index: 0, kind: RankedSeedReadKind::RankedPage, .. }
        ));
        let left_row = mk_row(
            "c1",
            "p1",
            [
                ("title", Value::Utf8("chunk-1".into())),
                ("head_id", Value::Id(b"h1".to_vec())),
                ("emb", Value::Vector(vec![F32(1.0), F32(0.0)])),
            ],
        );
        session
            .ingest_ranked_page(
                0,
                RankedPage {
                    rows: vec![((left_row, origin(1)), F64(0.0))],
                    resume: None,
                    footprint: ReadFootprint::from(&left_leg.predicate),
                    meta: Some(RankedPageMeta { index_version: ver(1, 1), text_served: None }),
                },
                Some(VectorServed {
                    route: rtdb_typed_model::query::VectorRoute::Unknown,
                    mode: Nearness::Exact,
                    exact: true,
                    bound: F64(2.0),
                    examined: 1,
                    beyond: 0, after_approximate: false,
                }),
            )
            .unwrap();

        // Step 1: partner Describe (zero partner table scan!).
        assert!(matches!(
            session.next_step(),
            RankedSeedStep::Read { leg_index: 1, kind: RankedSeedReadKind::PartnerDescribe, .. }
        ));
        let partner_def = TableDef {
            table: table("heads"),
            columns: vec![ColumnDef {
                name: "status".into(),
                ty: ColumnType::Utf8,
                nullable: false,
                backfill: None,
            }],
            indexes: vec![IndexDef {
                name: "by_status".into(),
                kind: IndexKind::Ordered { columns: vec!["status".into()] },
            }],
            valid_mode: false.into(),
            expires: false,
            primary_key: vec!["_id".into()], place_by: None,
        };
        describe(
                &mut session,
                1,
                &Described {
                    def: partner_def.clone(),
                    uncovered_fields: BTreeSet::new(),
                    added: BTreeMap::new(),
                    staged: Vec::new(),
                },
            )
            .unwrap();
        assert_eq!(session.next_step(), RankedSeedStep::Ready);

        let mut state = session.finish().unwrap();

        // Unrelated partner key while left_complete == true stays Quiet!
        let unrelated_partner = mk_row("h999", "p1", [("status", Value::Utf8("live".into()))]);
        assert_eq!(
            state.step_page(&clear_page(vec![RankedChangeEvent::Put {
                table: table("heads"),
                after: RankedEntry { row: unrelated_partner, origin: origin(2) },
                before: Vec::new(),
            }])),
            RankedStateStep::Quiet,
        );

        // Partner-only mutation matching resident left key "h1" triggers PartnerMutation!
        let matching_partner = mk_row("h1", "p1", [("status", Value::Utf8("retired".into()))]);
        assert_eq!(
            state.step_page(&clear_page(vec![RankedChangeEvent::Put {
                table: table("heads"),
                after: RankedEntry { row: matching_partner, origin: origin(3) },
                before: Vec::new(),
            }])),
            RankedStateStep::NeedsRefill(RefillReason::PartnerMutation),
        );

        // Index version drift and dependency change both force IndexVersionChanged.
        let partner_id = partner_table_identity(&partner_def, None).unwrap();
        let mut session2 = RankedSeedSession::new(state.spec().clone(), 1 << 20).unwrap();
        session2
            .ingest_ranked_page(
                0,
                RankedPage {
                    rows: Vec::new(),
                    resume: None,
                    footprint: ReadFootprint::from(&left_leg.predicate),
                    meta: Some(RankedPageMeta { index_version: ver(1, 1), text_served: None }),
                },
                Some(VectorServed {
                    route: rtdb_typed_model::query::VectorRoute::Unknown,
                    mode: Nearness::Exact,
                    exact: true,
                    bound: F64(2.0),
                    examined: 0,
                    beyond: 0, after_approximate: false,
                }),
            )
            .unwrap();
        describe(
                &mut session2,
                1,
                &Described {
                    def: partner_def,
                    uncovered_fields: BTreeSet::new(),
                    added: BTreeMap::new(),
                    staged: Vec::new(),
                },
            )
            .unwrap();
        let mut state2 = session2.finish().unwrap();
        assert!(state2
            .check_index_versions(&[
                ver(1, 1),
                RankedIndexVersion {
                    table_generation: 0,
                    projection_identity: partner_id,
                    router_generation: None,
                },
            ])
            .is_ok());
        assert_eq!(
            state2.step_page(&clear_page(vec![RankedChangeEvent::DependencyChanged])),
            RankedStateStep::NeedsRefill(RefillReason::IndexVersionChanged),
        );
        assert!(state2.is_poisoned());
        assert_eq!(state2.retained_bytes(), 0);
    }

    #[test]
    fn fused_shared_table_rank_displacement_and_cross_page_version_drift() {
        let p = pred("docs", &["p1"], None);
        let spec = RankedStateSpec::Fused {
            legs: vec![
                FusedLegSpec {
                    weight: F64(1.0),
                    kind: FusedLegSpecKind::Vector(VectorLegSpec {
                        predicate: p.clone(),
                        index: "v_idx".into(),
                        column: "emb".into(),
                        query_vector: vec![F32(1.0), F32(0.0)],
                        within: Some(F64(1.0)),
                        tracks_counters: true,
                    }),
                },
                FusedLegSpec {
                    weight: F64(1.0),
                    kind: FusedLegSpecKind::Text(TextLegSpec {
                        predicate: p.clone(),
                        index: "t_idx".into(),
                        column: "body".into(),
                        analyzer: TextAnalyzer(rtdb_text::Analyzer::Simple),
                        query_text: "fox".into(),
                    }),
                },
            ],
            limit: 2,
            lookahead: 4,
            require_all: false,
            projection: RankedProjection::columns(BTreeSet::from(["title".to_owned()])),
        };
        let tq = TextQuery::analyzed(rtdb_text::Analyzer::Simple, "fox").unwrap();
        let terms = TextTermSpec::from_query(&tq).unwrap();

        let a = mk_row(
            "a",
            "p1",
            [
                ("title", Value::Utf8("A".into())),
                ("emb", Value::Vector(vec![F32(1.0), F32(0.0)])),
                ("body", Value::Utf8("fox fox".into())),
                ("huge", Value::Utf8("Z".repeat(4096))),
            ],
        );
        let b = mk_row(
            "b",
            "p1",
            [
                ("title", Value::Utf8("B".into())),
                ("emb", Value::Vector(vec![F32(1.0), F32(0.5)])),
                ("body", Value::Utf8("fox".into())),
            ],
        );
        let d_b = exact_cosine_distance(&[F32(1.0), F32(0.5)], &[1.0, 0.0]).unwrap();
        let stats = TextStatistics { documents: 2, length: 3, frequencies: vec![2] };
        let s_a = score_text_candidate(
            &stats,
            &terms,
            &analyze_text_row(&tq, &terms, "body", &a, |_| true).into_candidate(&terms),
        );
        let s_b = score_text_candidate(
            &stats,
            &terms,
            &analyze_text_row(&tq, &terms, "body", &b, |_| true).into_candidate(&terms),
        );

        let mut session = RankedSeedSession::new(spec.clone(), 1 << 20).unwrap();
        // Leg 0: Vector page.
        session
            .ingest_ranked_page(
                0,
                RankedPage {
                    rows: vec![((a.clone(), origin(1)), F64(0.0)), ((b.clone(), origin(2)), d_b)],
                    resume: None,
                    footprint: ReadFootprint::from(&p),
                    meta: Some(RankedPageMeta { index_version: ver(1, 1), text_served: None }),
                },
                Some(VectorServed {
                    route: rtdb_typed_model::query::VectorRoute::Unknown,
                    mode: Nearness::Exact,
                    exact: true,
                    bound: F64(2.0),
                    examined: 2,
                    beyond: 0, after_approximate: false,
                }),
            )
            .unwrap();
        // Leg 1: Text page (shared table `app.docs`, identical projected image after `effective_projection`).
        session
            .ingest_ranked_page(
                1,
                RankedPage {
                    rows: vec![((a.clone(), origin(1)), s_a), ((b.clone(), origin(2)), s_b)],
                    resume: None,
                    footprint: ReadFootprint::from(&p),
                    meta: Some(RankedPageMeta {
                        index_version: ver(1, 2),
                        text_served: Some(TextServed {
                            statistics: stats,
                            mode: TextCorpusMode::Exact,
                        }),
                    }),
                },
                None,
            )
            .unwrap();
        assert_eq!(session.next_step(), RankedSeedStep::Ready);

        let mut state = session.finish().unwrap();
        // Insert "0" beating "a" on vector tiebreaker ("0" < "a") -> displaces "a" and "b" ranks!
        let c = mk_row(
            "0",
            "p1",
            [
                ("title", Value::Utf8("Zero".into())),
                ("emb", Value::Vector(vec![F32(1.0), F32(0.0)])),
                ("body", Value::Utf8("unrelated".into())),
            ],
        );
        let step = state.step_page(&clear_page(vec![RankedChangeEvent::Put {
            table: table("docs"),
            after: RankedEntry { row: c, origin: origin(3) },
            before: Vec::new(),
        }]));
        assert!(matches!(step, RankedStateStep::Changed { .. }));
        let RankedSnapshot::Fused { entries, pre_require_all_truncated, .. } = state.snapshot_answer()
        else {
            panic!("expected Fused snapshot");
        };
        assert!(pre_require_all_truncated);
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].id, b"a");
        assert_eq!(entries[0].ranks, vec![Some(2), Some(1)]);
        assert!(!entries[0].row.row.columns.contains_key("huge"));
        assert!(!entries[0].row.row.columns.contains_key("emb"));
        assert_eq!(entries[0].row.origin, origin(1));

        // Cross-page index_version drift during multi-page seed fails closed and zeroes session.
        let mut drift_sess = RankedSeedSession::new(spec, 1 << 20).unwrap();
        drift_sess
            .ingest_ranked_page(
                0,
                RankedPage {
                    rows: vec![((a, origin(1)), F64(0.0))],
                    resume: Some(cursor_at(F64(0.0), b"a", b"p1")),
                    footprint: ReadFootprint::from(&p),
                    meta: Some(RankedPageMeta { index_version: ver(1, 1), text_served: None }),
                },
                Some(VectorServed {
                    route: rtdb_typed_model::query::VectorRoute::Unknown,
                    mode: Nearness::Exact,
                    exact: true,
                    bound: F64(2.0),
                    examined: 2,
                    beyond: 0, after_approximate: false,
                }),
            )
            .unwrap();
        assert_eq!(
            drift_sess.ingest_ranked_page(
                0,
                RankedPage {
                    rows: vec![((b, origin(2)), d_b)],
                    resume: None,
                    footprint: ReadFootprint::from(&p),
                    meta: Some(RankedPageMeta { index_version: ver(2, 1), text_served: None }),
                },
                Some(VectorServed {
                    route: rtdb_typed_model::query::VectorRoute::Unknown,
                    mode: Nearness::Exact,
                    exact: true,
                    bound: F64(2.0),
                    examined: 2,
                    beyond: 0, after_approximate: false,
                }),
            ),
            Err(RefillReason::IndexVersionChanged),
        );
        assert_eq!(drift_sess.retained_bytes(), 0);
    }

    #[test]
    fn ranked_seed_session_bounds_initial_tranches_and_clears_on_live_tighten() {
        let p = pred("docs", &["p1"], None);
        let spec = RankedStateSpec::Vector {
            leg: VectorLegSpec {
                predicate: p.clone(),
                index: "vec".into(),
                column: "emb".into(),
                query_vector: vec![F32(1.0), F32(0.0)],
                within: None,
                tracks_counters: true,
            },
            limit: 4,
            lookahead: 2,
            projection: RankedProjection::all(),
        };
        // Large account (64 MiB) must still suggest a modest 64 KiB initial tranche rather than reserving 64 MiB.
        let mut sess = RankedSeedSession::new(spec, 64 * 1024 * 1024).unwrap();
        assert_eq!(sess.suggested_page_bytes(0, 64 * 1024 * 1024), INITIAL_SEED_PAGE_BYTES);

        let a = mk_row("a", "p1", [("emb", Value::Vector(vec![F32(1.0), F32(0.0)]))]);
        sess.ingest_ranked_page(
            0,
            RankedPage {
                rows: vec![((a, origin(1)), F64(0.0))],
                resume: Some(cursor_at(F64(0.0), b"a", b"p1")),
                footprint: ReadFootprint::from(&p),
                meta: Some(RankedPageMeta { index_version: ver(1, 1), text_served: None }),
            },
            Some(VectorServed {
                route: rtdb_typed_model::query::VectorRoute::Unknown,
                mode: Nearness::Exact,
                exact: true,
                bound: F64(2.0),
                examined: 1,
                beyond: 0, after_approximate: false,
            }),
        )
        .unwrap();
        let retained = sess.retained_bytes();
        assert!(retained > 0);
        // Tightening above current retained succeeds and caps subsequent suggestions.
        sess.tighten_max_bytes(retained + 4096).unwrap();
        assert_eq!(sess.max_bytes(), retained + 4096);
        assert!(sess.suggested_page_bytes(0, 64 * 1024 * 1024) <= 4096);

        // Tightening below already-retained bytes clears all buffered rows immediately.
        assert_eq!(sess.tighten_max_bytes(retained - 1), Err(RefillReason::MemoryBound));
        assert_eq!(sess.retained_bytes(), 0);
    }

    #[test]
    fn three_tier_projection_drops_scoring_and_filter_columns_and_respects_include_origin() {
        // Vector watch picking only `title` (include_origin = false) over a table with a
        // 16 KiB embedding + filter column `tag` + unprojected `summary`.
        let p = pred(
            "docs",
            &["p1"],
            Some(Filter::Compare {
                column: Column::Field("tag".into()),
                op: Compare::Eq,
                value: Value::Utf8("ok".into()),
            }),
        );
        let leg = VectorLegSpec {
            predicate: p.clone(),
            index: "v_idx".into(),
            column: "emb".into(),
            query_vector: vec![F32(1.0); 512],
            within: None,
            tracks_counters: true,
        };
        let spec_no_origin = RankedStateSpec::Vector {
            leg: leg.clone(),
            limit: 4,
            lookahead: 4,
            projection: RankedProjection::columns_with_origin(
                BTreeSet::from(["title".to_owned()]),
                false,
            ),
        };
        // Fetch projection includes output + filter + scoring; retained projection keeps ONLY output!
        let sources = spec_no_origin.requirements().unwrap();
        let source = &sources[&table("docs")];
        assert_eq!(source.coverage, p);
        assert_eq!(
            source.change_projection(),
            Projection::Columns(BTreeSet::from([
                "title".to_owned(),
                "tag".to_owned(),
                "emb".to_owned(),
            ])),
        );
        assert_eq!(
            source.ranked.as_ref().unwrap().retained,
            Projection::Columns(BTreeSet::from(["title".to_owned()])),
        );

        let big_vec: Vec<F32> = vec![F32(1.0); 512]; // 2048 bytes of vector payload
        let r1 = mk_row(
            "d1",
            "p1",
            [
                ("title", Value::Utf8("hello".into())),
                ("tag", Value::Utf8("ok".into())),
                ("summary", Value::Utf8("v1".into())),
                ("emb", Value::Vector(big_vec.clone())),
            ],
        );
        let served = VectorServed {
            route: rtdb_typed_model::query::VectorRoute::Unknown,
            mode: Nearness::Exact,
            exact: true,
            bound: F64(2.0),
            examined: 1,
            beyond: 0, after_approximate: false,
        };
        // The distance of a vector to itself is not exactly zero after rounding, and a seed takes only the served score.
        let score = exact_cosine_distance(&big_vec, &[1.0; 512]).unwrap();
        let seed_page = RankedPage {
            rows: vec![((r1.clone(), origin(1)), score)],
            resume: None,
            footprint: ReadFootprint::from(&p),
            meta: Some(RankedPageMeta { index_version: ver(1, 1), text_served: None }),
        };

        let mut sess = RankedSeedSession::new(spec_no_origin, 1 << 20).unwrap();
        sess.ingest_ranked_page(0, seed_page.clone(), Some(served)).unwrap();
        let mut state_no_origin = sess.finish().unwrap();
        // Retained bytes MUST NOT retain the 2048-byte `emb` vector!
        assert!(
            state_no_origin.retained_bytes() < 1024,
            "retained_bytes={} should have dropped 2048-byte embedding",
            state_no_origin.retained_bytes(),
        );

        // Update unprojected `summary` ("v1" -> "v2") keeping `title`, `tag`, and `emb` equal:
        // include_origin == false MUST stay Quiet!
        let r1_v2 = mk_row(
            "d1",
            "p1",
            [
                ("title", Value::Utf8("hello".into())),
                ("tag", Value::Utf8("ok".into())),
                ("summary", Value::Utf8("v2".into())),
                ("emb", Value::Vector(big_vec.clone())),
            ],
        );
        assert_eq!(
            state_no_origin.step_page(&clear_page(vec![RankedChangeEvent::Put {
                table: table("docs"),
                after: RankedEntry { row: r1_v2.clone(), origin: origin(2) },
                before: vec![r1.clone()],
            }])),
            RankedStateStep::Quiet,
        );

        // Same query with include_origin == true (e.g. `_pos` picked) MUST wake (Changed) on origin bump!
        let spec_with_origin = RankedStateSpec::Vector {
            leg,
            limit: 4,
            lookahead: 4,
            projection: RankedProjection::columns_with_origin(
                BTreeSet::from(["title".to_owned()]),
                true,
            ),
        };
        let mut sess2 = RankedSeedSession::new(spec_with_origin, 1 << 20).unwrap();
        sess2.ingest_ranked_page(0, seed_page, Some(served)).unwrap();
        let mut state_with_origin = sess2.finish().unwrap();
        assert!(matches!(
            state_with_origin.step_page(&clear_page(vec![RankedChangeEvent::Put {
                table: table("docs"),
                after: RankedEntry { row: r1_v2, origin: origin(2) },
                before: vec![r1],
            }])),
            RankedStateStep::Changed { .. },
        ));
    }

    #[test]
    fn disabled_fusion_leg_must_agree_on_hidden_fetched_columns_before_pruning() {
        let selection = |field: &str| pred("inventory", &["north", "south"], Some(Filter::Compare {
            column: Column::Field(field.into()), op: Compare::Eq, value: Value::Bool(true),
        }));
        let read = |predicate, shape| Query { predicate, shape, staged: Staged::default(), section_after: None };
        let project = Projection::Columns(["title".into()].into());
        let vector = VectorLegSpec::from_query(read(selection("available"), Shape::Vector {
            index: "similar".into(), vector: vec![F32(1.0)], near: Some(Nearness::Exact),
            project: project.clone(), limit: MAX_FUSE_WINDOW, after: None, within: Some(F64(0.0)),
        }), "embedding", 1, true).unwrap();
        let text = TextLegSpec::from_query(read(selection("listed"), Shape::Text {
            index: "search".into(), query: "lamp".into(), project, limit: MAX_FUSE_WINDOW, after: None,
        }), "body", TextAnalyzer(rtdb_text::Analyzer::Simple)).unwrap();
        let (query, terms) = text.analysis().unwrap();
        let spec = RankedStateSpec::Fused {
            legs: vec![
                FusedLegSpec { weight: F64(0.0), kind: FusedLegSpecKind::Vector(vector) },
                FusedLegSpec { weight: F64(1.0), kind: FusedLegSpecKind::Text(text) },
            ],
            limit: 1, lookahead: 1, require_all: false,
            projection: RankedProjection::columns(["title".into()].into()),
        };
        let partner = pred("sellers", &["north", "south"], None);
        let joined = RankedStateSpec::Joined {
            left: Box::new(spec.clone()),
            partner: JoinedPartnerSpec::guard_only(
                partner.clone(), [(table("inventory"), JoinKeyColumn::Field("seller".into()))].into(),
                JoinKeyColumn::Utf8Id, None,
            ),
        };
        let sources = joined.requirements().unwrap();
        let inventory = &sources[&table("inventory")];
        assert_eq!(inventory.coverage, pred("inventory", &["north", "south"], None));
        assert_eq!(sources[&table("sellers")].coverage, partner);
        assert_eq!(inventory.change_projection(), Projection::Columns(
            ["title", "seller", "embedding", "body", "listed", "available"].map(String::from).into(),
        ));
        let row = |body: &str| mk_row("item", "north", [
            ("title", Value::Utf8("Lamp".into())), ("embedding", Value::Vector(vec![F32(1.0)])),
            ("available", Value::Bool(true)), ("listed", Value::Bool(true)),
            ("body", Value::Utf8(body.into())),
        ]);
        let vector_page = |body: &str| RankedSeedPage {
            rows: vec![((row(body), origin(7)), F64(0.0))], resume: None,
            meta: Some(RankedPageMeta { index_version: ver(1, 1), text_served: None }),
        };
        let served = Some(VectorServed {
            route: rtdb_typed_model::query::VectorRoute::Flat, mode: Nearness::Exact, exact: true,
            bound: F64(2.0), examined: 1, beyond: 0, after_approximate: false,
        });
        let text_page = |body: &str| {
            let row = row(body);
            let stats = TextStatistics { documents: 1, length: 1, frequencies: vec![1] };
            let candidate = analyze_text_row(&query, &terms, "body", &row, |_| true).into_candidate(&terms);
            let score = score_text_candidate(&stats, &terms, &candidate);
            RankedSeedPage {
                rows: vec![((row, origin(7)), score)], resume: None,
                meta: Some(RankedPageMeta {
                    index_version: ver(1, 2),
                    text_served: Some(TextServed { statistics: stats, mode: TextCorpusMode::Exact }),
                }),
            }
        };
        let mut conflict = RankedSeedSession::new(joined, 1 << 20).unwrap();
        for field in ["seller", "origin"] {
            let mut disagreement = text_page("lamp");
            let (image, position) = &mut disagreement.rows[0].0;
            if field == "seller" {
                image.columns.insert("seller".into(), Value::Utf8("other".into()));
            } else {
                *position = origin(8);
            }
            conflict.ingest_ranked_page(0, vector_page("lamp"), served).unwrap();
            assert_eq!(conflict.ingest_ranked_page(1, disagreement, None), Err(RefillReason::FusedRankShift));
            assert_eq!(conflict.buffered_bytes(), Ok(0));
        }
        let mut session = RankedSeedSession::new(spec.clone(), 1 << 20).unwrap();
        session.ingest_ranked_page(0, vector_page("desk"), served).unwrap();
        assert_eq!(session.ingest_ranked_page(1, text_page("lamp"), None), Err(RefillReason::FusedRankShift));
        assert_eq!(session.buffered_bytes(), Ok(0));
        session.ingest_ranked_page(1, text_page("lamp"), None).unwrap();
        assert_eq!(session.ingest_ranked_page(0, vector_page("desk"), served), Err(RefillReason::FusedRankShift));
        assert_eq!(session.buffered_bytes(), Ok(0));

        let wide = format!("lamp{}", " ".repeat(32_768));
        let mut tight = RankedSeedSession::new(spec, 16_384).unwrap();
        assert_eq!(tight.ingest_ranked_page(0, vector_page(&wide), served), Err(RefillReason::MemoryBound));
        assert_eq!(tight.buffered_bytes(), Ok(0));
        session.ingest_ranked_page(0, vector_page(&wide), served).unwrap();
        session.ingest_ranked_page(1, text_page(&wide), None).unwrap();
        assert!((32_768..65_536).contains(&session.buffered_bytes().unwrap()));
        let state = session.finish().unwrap();
        assert!(state.retained_bytes() < 32_768);
        let RankedSnapshot::Fused { entries, .. } = state.snapshot_answer() else { panic!() };
        assert_eq!(entries[0].ranks, [None, Some(1)]);
        assert_eq!(entries[0].row.row.columns, BTreeMap::from([("title".into(), Value::Utf8("Lamp".into()))]));
    }

    #[test]
    fn multi_table_fused_per_table_projection_and_same_table_shared_arc_storage() {
        let p_a = pred("articles", &["p1"], None);
        let p_b = pred("notes", &["p1"], None);
        let per_table = BTreeMap::from([
            (table("articles"), Projection::Columns(BTreeSet::from(["headline".to_owned()]))),
            (table("notes"), Projection::Columns(BTreeSet::from(["label".to_owned()]))),
        ]);
        let multi_spec = RankedStateSpec::Fused {
            legs: vec![
                FusedLegSpec {
                    weight: F64(1.0),
                    kind: FusedLegSpecKind::Vector(VectorLegSpec {
                        predicate: p_a,
                        index: "v_a".into(),
                        column: "emb_a".into(),
                        query_vector: vec![F32(1.0), F32(0.0)],
                        within: None,
                        tracks_counters: true,
                    }),
                },
                FusedLegSpec {
                    weight: F64(1.0),
                    kind: FusedLegSpecKind::Text(TextLegSpec {
                        predicate: p_b,
                        index: "t_b".into(),
                        column: "body_b".into(),
                        analyzer: TextAnalyzer(rtdb_text::Analyzer::Simple),
                        query_text: "fox".into(),
                    }),
                },
            ],
            limit: 4,
            lookahead: 4,
            require_all: false,
            projection: RankedProjection::per_table(per_table, false),
        };
        let sources = multi_spec.requirements().unwrap();
        // Table A requests ONLY table A's columns; Table B requests ONLY table B's columns!
        assert_eq!(
            sources[&table("articles")].change_projection(),
            Projection::Columns(BTreeSet::from(["headline".to_owned(), "emb_a".to_owned()])),
        );
        assert_eq!(
            sources[&table("notes")].change_projection(),
            Projection::Columns(BTreeSet::from(["label".to_owned(), "body_b".to_owned()])),
        );
        assert_eq!(
            sources[&table("articles")].ranked.as_ref().unwrap().retained,
            Projection::Columns(BTreeSet::from(["headline".to_owned()])),
        );
        assert_eq!(
            sources[&table("notes")].ranked.as_ref().unwrap().retained,
            Projection::Columns(BTreeSet::from(["label".to_owned()])),
        );

        // Same-table fused watch shares one Arc<RankedEntry<Row>> and charges payload once.
        let p_shared = pred("docs", &["p1"], None);
        let shared_spec = RankedStateSpec::Fused {
            legs: vec![
                FusedLegSpec {
                    weight: F64(1.0),
                    kind: FusedLegSpecKind::Vector(VectorLegSpec {
                        predicate: p_shared.clone(),
                        index: "v_idx".into(),
                        column: "emb".into(),
                        query_vector: vec![F32(1.0), F32(0.0)],
                        within: None,
                        tracks_counters: true,
                    }),
                },
                FusedLegSpec {
                    weight: F64(1.0),
                    kind: FusedLegSpecKind::Text(TextLegSpec {
                        predicate: p_shared.clone(),
                        index: "t_idx".into(),
                        column: "body".into(),
                        analyzer: TextAnalyzer(rtdb_text::Analyzer::Simple),
                        query_text: "fox".into(),
                    }),
                },
            ],
            limit: 4,
            lookahead: 4,
            require_all: false,
            projection: RankedProjection::columns_with_origin(
                BTreeSet::from(["title".to_owned()]),
                false,
            ),
        };
        let wide_title = "T".repeat(4096);
        let doc = mk_row(
            "d1",
            "p1",
            [
                ("title", Value::Utf8(wide_title)),
                ("emb", Value::Vector(vec![F32(1.0), F32(0.0)])),
                ("body", Value::Utf8("fox".into())),
            ],
        );
        let tq = TextQuery::analyzed(rtdb_text::Analyzer::Simple, "fox").unwrap();
        let terms = TextTermSpec::from_query(&tq).unwrap();
        let stats = TextStatistics { documents: 1, length: 1, frequencies: vec![1] };
        let t_score = score_text_candidate(
            &stats,
            &terms,
            &analyze_text_row(&tq, &terms, "body", &doc, |_| true).into_candidate(&terms),
        );
        let mut sess = RankedSeedSession::new(shared_spec, 7_000).unwrap();
        sess.ingest_ranked_page(
            0,
            RankedPage {
                rows: vec![((doc.clone(), origin(1)), F64(0.0))],
                resume: None,
                footprint: ReadFootprint::from(&p_shared),
                meta: Some(RankedPageMeta { index_version: ver(1, 1), text_served: None }),
            },
            Some(VectorServed {
                route: rtdb_typed_model::query::VectorRoute::Unknown,
                mode: Nearness::Exact,
                exact: true,
                bound: F64(2.0),
                examined: 1,
                beyond: 0, after_approximate: false,
            }),
        )
        .unwrap();
        sess.ingest_ranked_page(
            1,
            RankedPage {
                rows: vec![((doc, origin(1)), t_score)],
                resume: None,
                footprint: ReadFootprint::from(&p_shared),
                meta: Some(RankedPageMeta {
                    index_version: ver(1, 2),
                    text_served: Some(TextServed {
                        statistics: stats,
                        mode: TextCorpusMode::Exact,
                    }),
                }),
            },
            None,
        )
        .unwrap();
        // Fits comfortably under 7_000 bytes (would exceed 16 KiB if the 4 KiB title were charged 4x!).
        let state = sess.finish().unwrap();
        assert!(state.retained_bytes() < 7_000, "retained_bytes={}", state.retained_bytes());
        assert!(state.snapshot_bytes_checked().unwrap() >= 4096);
    }

    /// Describes the partner beside left tables whose key columns have its type.
    fn describe(session: &mut RankedSeedSession, leg: usize, described: &Described) -> Result<(), RefillReason> {
        let RankedStateSpec::Joined { partner, .. } = &session.spec else { panic!("no join to describe") };
        let ty = match &partner.right_key_column {
            JoinKeyColumn::Id => ColumnType::Id,
            JoinKeyColumn::Utf8Id | JoinKeyColumn::Place => ColumnType::Utf8,
            JoinKeyColumn::Field(name) | JoinKeyColumn::NullableField { name, .. } =>
                described.def.column(name).map_or(ColumnType::Utf8, |field| field.ty.clone()),
        };
        let left: Vec<_> = partner.left_key_columns.iter().map(|(table, column)| left_def(table, column, ty.clone())).collect();
        session.ingest_describe(leg, described, &left.iter().collect::<Vec<_>>())
    }

    fn left_def(name: &TableName, key: &JoinKeyColumn, ty: ColumnType) -> TableDef {
        let columns = key.declared_field().map(|field| ColumnDef { name: field.into(), ty, nullable: true, backfill: None });
        TableDef { table: name.clone(), columns: columns.into_iter().collect(), ..seller_description("left").def }
    }

    #[test]
    fn a_left_column_that_could_end_the_join_is_refused_when_it_is_described() {
        let decimal = |precision, scale| ColumnType::decimal(precision, scale).unwrap();
        let list = ColumnType::List(Box::new(ColumnType::Utf8));
        let mut partner = seller_partner();
        partner.right_key_column = JoinKeyColumn::Field("reference".into());
        let (name, key) = (table("products"), JoinKeyColumn::Field("owner".into()));
        partner.left_key_columns = [(name.clone(), key.clone())].into();
        let mut right = seller_description("sellers").def;
        for (ty, held, stands) in [
            (ColumnType::Utf8, ColumnType::Utf8, true),
            (ColumnType::Utf8, list.clone(), false),
            (list.clone(), list, false),
            (ColumnType::Utf8, ColumnType::Int64, false),
            (decimal(12, 2), decimal(10, 2), true),
            (decimal(10, 2), decimal(12, 2), false),
            (decimal(12, 2), decimal(12, 3), false),
        ] {
            right.columns[0].ty = ty.clone();
            let left = left_def(&name, &key, held.clone());
            assert_eq!(check_key_types(&partner, &right, &[&left]).is_ok(), stands, "{ty:?} {held:?}");
        }
        assert_eq!(check_key_types(&partner, &right, &[]), Err(RefillReason::InvalidJoinKey), "no definition");
    }

    fn seller_description(name: &str) -> Described {
        Described {
            def: TableDef {
                table: table(name),
                columns: vec![ColumnDef {
                    name: "reference".into(), ty: ColumnType::Utf8, nullable: true, backfill: None,
                }],
                indexes: vec![], valid_mode: false.into(), expires: false, primary_key: vec!["_id".into()], place_by: None,
            },
            uncovered_fields: BTreeSet::new(), added: BTreeMap::new(), staged: Vec::new(),
        }
    }

    fn exact_report(examined: u64) -> VectorServed {
        VectorServed {
            route: rtdb_typed_model::query::VectorRoute::Flat, mode: Nearness::Exact, exact: true,
            bound: F64(2.0), examined, beyond: 0, after_approximate: false,
        }
    }

    fn product_vector(name: &str) -> VectorLegSpec {
        VectorLegSpec {
            predicate: pred(name, &["west"], None), index: "similar".into(), column: "embedding".into(),
            query_vector: vec![F32(1.0)], within: Some(F64(-0.0)), tracks_counters: true,
        }
    }

    fn seller_partner() -> JoinedPartnerSpec {
        JoinedPartnerSpec {
            predicate: pred("sellers", &["west"], None),
            left_key_columns: [(table("products"), JoinKeyColumn::NullableField {
                name: "merchant".into(), nulls: "null_fields".into(),
            })].into(),
            right_key_column: JoinKeyColumn::Utf8Id,
            right_index: None, mode: Mode::Inner, project: Projection::All,
            right_order: vec![OrderKey { column: Column::Id, descending: false }],
            pair_limit: 4, max_partner_fanout_per_key: 1, max_total_partner_rows: 2,
        }
    }

    #[test]
    fn fused_aliases_probe_native_ids_and_repair_in_ordinary_rank_order() {
        use rtdb_typed_model::query::{Answer, FuseComponent, FuseRank};
        use crate::query::equijoin;
        use rtdb_value::{coord::TimedCut, timestamp::Timestamp};

        let vector = product_vector("products");
        let text = TextLegSpec {
            predicate: pred("listings", &["west"], None),
            index: "search".into(), column: "body".into(), query_text: "lamp".into(),
            analyzer: TextAnalyzer(rtdb_text::Analyzer::Simple),
        };
        let mut partner = seller_partner();
        partner.left_key_columns.insert(table("listings"), JoinKeyColumn::Field("owner".into()));
        let mut spec = RankedStateSpec::Joined {
            left: Box::new(RankedStateSpec::Fused {
                legs: vec![
                    FusedLegSpec { weight: F64(1.0), kind: FusedLegSpecKind::Vector(vector.clone()) },
                    FusedLegSpec { weight: F64(1.0), kind: FusedLegSpecKind::Text(text.clone()) },
                ],
                limit: 4, lookahead: 1, require_all: false,
                projection: RankedProjection::columns_with_origin(["title".into()].into(), false),
            }),
            partner,
        };
        let sources = spec.requirements().unwrap();
        assert_eq!(sources[&table("products")].change_projection(), Projection::Columns(
            ["embedding", "merchant", "null_fields", "title"].map(String::from).into()));
        assert_eq!(sources[&table("listings")].change_projection(), Projection::Columns(
            ["body", "owner", "title"].map(String::from).into()));
        let product = |seller: &str| mk_row("same", "west", [
            ("title", Value::Utf8("Lamp".into())), ("embedding", Value::Vector(vec![F32(1.0)])),
            ("merchant", Value::Utf8(seller.into())),
        ]);
        let listing = mk_row("same", "west", [
            ("title", Value::Utf8("Lamp".into())), ("body", Value::Utf8("lamp".into())),
            ("owner", Value::Utf8("a".into())),
        ]);
        let (query, terms) = text.analysis().unwrap();
        let stats = TextStatistics { documents: 1, length: 1, frequencies: vec![1] };
        let candidate = analyze_text_row(&query, &terms, "body", &listing, |_| true).into_candidate(&terms);
        let text_page = RankedPage {
            rows: vec![((listing, origin(2)), score_text_candidate(&stats, &terms, &candidate))],
            footprint: ReadFootprint::from(&text.predicate), resume: None,
            meta: Some(RankedPageMeta { index_version: ver(1, 2),
                text_served: Some(TextServed { statistics: stats, mode: TextCorpusMode::Exact }) }),
        };
        let vector_page = |seller, pos| RankedPage {
            rows: vec![((product(seller), origin(pos)), F64(0.0))],
            footprint: ReadFootprint::from(&vector.predicate), resume: None,
            meta: Some(RankedPageMeta { index_version: ver(1, 1), text_served: None }),
        };
        let seller = |id: &str| mk_row(id, "west", []);
        let ordinary = Query {
            predicate: vector.predicate.clone(), staged: Staged::default(), section_after: None,
            shape: Shape::Fuse { limit: 4, after: None, components: vec![
                FuseComponent {
                    predicate: vector.predicate.clone(), weight: F64(1.0), staged: Staged::default(),
                    project: Projection::Columns(["title".into()].into()),
                    rank: FuseRank::Vector { index: vector.index.clone(), vector: vector.query_vector.clone(),
                        near: Some(Nearness::Exact), within: vector.within },
                },
                FuseComponent {
                    predicate: text.predicate.clone(), weight: F64(1.0), staged: Staged::default(),
                    project: Projection::Columns(["title".into()].into()),
                    rank: FuseRank::Text { index: text.index.clone(), query: text.query_text.clone() },
                },
            ] },
        };
        let answers = [
            Answer::Nearest { page: vector_page("é", 1), served: exact_report(1) },
            Answer::Ranked(text_page.clone()),
        ];
        let Answer::Fused { page, truncated, .. } = ordinary.fuse_rank_bounded(
            TimedCut { basis: Cut::new([1; 16], 4), system_time: Timestamp(10) }, None,
            |_, _| Some("embedding".into()), &answers, None, |_, _| false,
            &mut rtdb_typed_model::workspace::Workspace::unlimited(),
        ).unwrap() else { panic!() };
        assert_eq!(page.resume, None);
        assert_eq!(page.rows[0].0.table, table("listings"));
        let seed = |spec: &RankedStateSpec, key, pos| {
            let mut session = RankedSeedSession::new(spec.clone(), 1 << 20).unwrap();
            session.ingest_ranked_page(0, vector_page(key, pos), Some(exact_report(1))).unwrap();
            session.ingest_ranked_page(1, text_page.clone(), None).unwrap();
            describe(&mut session, 2, &seller_description("sellers")).unwrap();
            session
        };
        let mut cancelled = seed(&spec, "é", 1);
        assert!(cancelled.buffered_bytes().unwrap() > 0);
        cancelled.clear();
        assert_eq!(cancelled.buffered_bytes(), Ok(0));
        let mut session = seed(&spec, "é", 1);
        let RankedSeedStep::Read { query, leg_index: 3, .. } = session.next_step() else { panic!() };
        assert_eq!(query.predicate.filter, Some(Filter::In {
            column: Column::Id, values: vec![Value::Id(b"a".to_vec()), Value::Id("é".as_bytes().to_vec())],
        }));
        session.ingest_partner_rows(3, vec![(seller("é"), origin(3))], None, |_| true).unwrap();
        let mut state = session.finish().unwrap();
        let compare = |state: &MaintainedRankedState, right: &[(&str, u64)]| {
            let keys: Vec<_> = right.iter().map(|(key, _)| Some(*key)).collect();
            let expected = equijoin::page(rtdb_typed_model::query::equijoin::Mode::Inner, &[Some("a"), Some("é")],
                &keys, Default::default(), 4, 4096).unwrap();
            let RankedSnapshot::Joined { left, pairs, omitted, has_more, .. } = state.snapshot_answer()
                else { panic!() };
            assert_eq!(has_more, expected.resume.is_some());
            assert_eq!(omitted, 2 - expected.pairs.len() as u64);
            assert_eq!(pairs, expected.pairs.iter().map(|pair| {
                let (id, pos) = right[pair.right.unwrap()];
                (pair.left, Some(RankedEntry { row: seller(id), origin: origin(pos) }))
            }).collect::<Vec<_>>());
            let RankedSnapshot::Fused { entries, leg_truncated, .. } = *left else { panic!() };
            assert_eq!(leg_truncated, truncated);
            assert_eq!(entries.len(), page.rows.len());
            for (hit, (expected, score)) in entries.iter().zip(&page.rows) {
                assert_eq!(hit.table, expected.table);
                assert_eq!(hit.score, *score);
                assert_eq!(hit.ranks, expected.ranks);
                assert_eq!(hit.row.origin, expected.row.1);
                assert_eq!(hit.row.row, expected.row.0);
            }
        };
        compare(&state, &[("é", 3)]);
        let changes = clear_page(vec![
            RankedChangeEvent::Delete { table: table("sellers"), place: b"west".to_vec(),
                id: "é".as_bytes().to_vec(), before: vec![seller("é")] },
            RankedChangeEvent::Put { table: table("sellers"), before: vec![],
                after: RankedEntry { row: seller("a"), origin: origin(5) } },
        ]);
        assert!(state.repair_growth_bytes(&changes.groups[0]).unwrap() > 0);
        assert!(matches!(state.step_page(&changes), RankedStateStep::Changed { .. }));
        compare(&state, &[("a", 5)]);
        let change_key = |key| clear_page(vec![RankedChangeEvent::Put {
            table: table("products"), before: vec![product("é")],
            after: RankedEntry { row: product(key), origin: origin(6) },
        }]);
        assert_eq!(state.step_page(&change_key("new")),
            RankedStateStep::NeedsRefill(RefillReason::PartnerKeyUncached));
        assert_eq!(state.retained_bytes(), 0);
        let mut fresh = seed(&spec, "new", 6);
        let RankedSeedStep::Read { query, .. } = fresh.next_step() else { panic!() };
        assert_eq!(query.predicate.filter, Some(Filter::In {
            column: Column::Id, values: vec![Value::Id(b"a".to_vec()), Value::Id(b"new".to_vec())],
        }));
        fresh.ingest_partner_rows(3, vec![(seller("a"), origin(5)), (seller("new"), origin(6))],
            None, |_| true).unwrap();
        let mut fresh = fresh.finish().unwrap();
        let RankedSnapshot::Joined { pairs, .. } = fresh.snapshot_answer() else { panic!() };
        assert_eq!(pairs.len(), 2);
        fresh.handle_erasure();
        assert_eq!(fresh.retained_bytes(), 0);

        // An erase that the feed tells ends every leg and the partner index, whichever table it names.
        for named in [Some(table("products")), Some(table("sellers")), None] {
            let mut erased = seed(&spec, "é", 1);
            erased.ingest_partner_rows(3, vec![(seller("é"), origin(3))], None, |_| true).unwrap();
            let mut erased = erased.finish().unwrap();
            assert!(erased.snapshot_bytes_checked().unwrap() > 0);
            assert_eq!(erased.step_page(&clear_page(vec![RankedChangeEvent::Erased { table: named }])),
                RankedStateStep::NeedsRefill(RefillReason::ErasureInvalidated));
            assert!(erased.is_poisoned());
            assert_eq!(erased.retained_bytes(), 0);
            assert_eq!(erased.snapshot_bytes_checked(), Ok(0));
            let RankedSnapshot::JoinedLeft { left, .. } = erased.snapshot_answer() else { panic!() };
            let RankedSnapshot::Fused { entries, .. } = *left else { panic!() };
            assert!(entries.is_empty());
        }

        // A restore ends every leg and the partner index too, whether its holder tells it or a page does.
        for told in [true, false] {
            let mut restored = seed(&spec, "é", 1);
            restored.ingest_partner_rows(3, vec![(seller("é"), origin(3))], None, |_| true).unwrap();
            let mut restored = restored.finish().unwrap();
            assert!(restored.snapshot_bytes_checked().unwrap() > 0);
            if told {
                restored.handle_restore();
            } else {
                assert_eq!(restored.step_page(&RankedChangePage { restored: true, groups: vec![] }),
                    RankedStateStep::NeedsRefill(RefillReason::RestoreInvalidated));
            }
            assert!(restored.is_poisoned() && !restored.is_complete() && !restored.is_partner_complete());
            assert_eq!(restored.retained_bytes(), 0);
            assert_eq!(restored.snapshot_bytes_checked(), Ok(0));
            let RankedSnapshot::JoinedLeft { left, .. } = restored.snapshot_answer() else { panic!() };
            let RankedSnapshot::Fused { entries, .. } = *left else { panic!() };
            assert!(entries.is_empty());
            assert_eq!(restored.step_page(&clear_page(vec![])), RankedStateStep::NeedsRefill(RefillReason::Poisoned));
        }

        let mut invalid = seed(&spec, "é", 1);
        invalid.ingest_partner_rows(3, vec![], None, |_| true).unwrap();
        let mut invalid = invalid.finish().unwrap();
        assert_eq!(invalid.step_page(&change_key("")),
            RankedStateStep::NeedsRefill(RefillReason::InvalidJoinKey));
        assert_eq!(invalid.retained_bytes(), 0);
        let RankedStateSpec::Joined { partner, .. } = &mut spec else { panic!() };
        partner.pair_limit = 0;
        let guard = seed(&spec, "é", 1).finish().unwrap();
        let RankedSnapshot::JoinedLeft { left, left_complete: true } = guard.snapshot_answer() else { panic!() };
        let RankedSnapshot::Fused { entries, .. } = *left else { panic!() };
        assert_eq!(entries[0].row.row.columns["owner"], Value::Utf8("a".into()));
        assert_eq!(entries[1].row.row.columns["merchant"], Value::Utf8("é".into()));
        assert_eq!(entries[0].row.row.columns.len(), 2);
        assert_eq!(entries[1].row.row.columns.len(), 2);
        let RankedStateSpec::Joined { partner, .. } = &mut spec else { panic!() };
        partner.left_key_columns.remove(&table("listings"));
        assert_eq!(spec.validate(), Err(RefillReason::InvalidJoinKey));
    }

    #[test]
    fn text_identity_probes_a_declared_field_and_self_join_checks_before_marker_pruning() {
        let mut partner = seller_partner();
        partner.predicate = pred("products", &["west"], None);
        partner.left_key_columns = [(table("products"), JoinKeyColumn::Utf8Id)].into();
        partner.right_key_column = JoinKeyColumn::Field("reference".into());
        partner.right_order = vec![OrderKey { column: Column::Field("reference".into()), descending: false }];
        partner.mode = Mode::Semi;
        let spec = RankedStateSpec::Joined {
            left: Box::new(RankedStateSpec::Vector {
                leg: product_vector("products"), limit: 1, lookahead: 1,
                projection: RankedProjection::columns_with_origin(BTreeSet::new(), false),
            }),
            partner,
        };
        let row = || mk_row("é", "west", [("reference", Value::Utf8("é".into()))]);
        let seed = |id: Vec<u8>, reference: Option<Value>| {
            let mut session = RankedSeedSession::new(spec.clone(), 1 << 20).unwrap();
            let mut left = mk_row("é", "west", [("embedding", Value::Vector(vec![F32(1.0)]))]);
            left.id = id;
            if let Some(value) = reference { left.columns.insert("reference".into(), value); }
            session.ingest_ranked_page(0, RankedSeedPage {
                rows: vec![((left, origin(8)), F64(0.0))], resume: None,
                meta: Some(RankedPageMeta { index_version: ver(1, 1), text_served: None }),
            }, Some(exact_report(1))).unwrap();
            session
        };
        let mut wrong_schema = seed(row().id, None);
        let mut binary = seller_description("products");
        binary.def.columns[0].ty = ColumnType::Binary;
        assert_eq!(describe(&mut wrong_schema, 1, &binary), Err(RefillReason::InvalidJoinKey));
        let mut listed = seller_description("products");
        listed.def.columns[0].ty = ColumnType::List(Box::new(ColumnType::Utf8));
        assert_eq!(describe(&mut seed(row().id, None), 1, &listed), Err(RefillReason::InvalidJoinKey));
        let mut bad = seed(vec![0xff], None);
        let description = seller_description("products");
        assert_eq!(describe(&mut bad, 1, &description), Err(RefillReason::InvalidJoinKey));
        assert_eq!(bad.buffered_bytes(), Ok(0));
        let key = Value::Utf8("é".into());
        for (reference, pos) in [(Some(key.clone()), 9), (None, 8), (Some(Value::Null), 8)] {
            let mut session = seed(row().id, reference);
            describe(&mut session, 1, &description).unwrap();
            assert_eq!(session.ingest_partner_rows(2, vec![(row(), origin(pos))], None, |_| true),
                Err(RefillReason::FusedRankShift));
            assert_eq!(session.buffered_bytes(), Ok(0));
        }
        let mut session = seed(row().id, Some(key.clone()));
        describe(&mut session, 1, &description).unwrap();
        let RankedSeedStep::Read { query, .. } = session.next_step() else { panic!() };
        assert_eq!(query.predicate.filter, Some(Filter::In {
            column: Column::Field("reference".into()), values: vec![key],
        }));
        session.ingest_partner_rows(2, vec![(row(), origin(8))], None, |_| true).unwrap();
        let state = session.finish().unwrap();
        let RankedSnapshot::Joined { pairs, left, .. } = state.snapshot_answer() else { panic!() };
        assert_eq!(pairs, [(0, None)]);
        let RankedSnapshot::Vector { entries, .. } = *left else { panic!() };
        assert!(entries[0].0.row.columns.is_empty());
    }

    #[test]
    fn sparse_id_keys_have_no_partner_range_and_invalid_new_hit_cannot_remain_quiet() {
        let spec = RankedStateSpec::Joined {
            left: Box::new(RankedStateSpec::Vector {
                leg: product_vector("products"), limit: 4, lookahead: 1,
                projection: RankedProjection::columns(["merchant".into(), "null_fields".into()].into()),
            }),
            partner: seller_partner(),
        };
        let product = |id| mk_row(id, "west", [("embedding", Value::Vector(vec![F32(1.0)]))]);
        let mut explicit = product("b");
        explicit.columns.insert("merchant".into(), Value::Null);
        explicit.columns.insert("null_fields".into(), Value::List(vec![Value::Utf8("seller".into())]));
        let mut seed = RankedSeedSession::new(spec, 1 << 20).unwrap();
        seed.ingest_ranked_page(0, RankedSeedPage {
            rows: vec![((product("a"), origin(1)), F64(0.0)), ((explicit, origin(1)), F64(0.0))],
            resume: None, meta: Some(RankedPageMeta { index_version: ver(1, 1), text_served: None }),
        }, Some(exact_report(2))).unwrap();
        describe(&mut seed, 1, &seller_description("sellers")).unwrap();
        assert_eq!(seed.next_step(), RankedSeedStep::Ready);
        let mut state = seed.finish().unwrap();
        let RankedSnapshot::Joined { pairs, omitted, left, .. } = state.snapshot_answer() else { panic!() };
        assert!(pairs.is_empty());
        assert_eq!(omitted, 2);
        let RankedSnapshot::Vector { entries, .. } = *left else { panic!() };
        assert!(entries[0].0.row.columns.is_empty());
        assert_eq!(entries[1].0.row.columns["merchant"], Value::Null);
        assert!(entries[1].0.row.columns.contains_key("null_fields"));
        let mut bad = product("c");
        bad.columns.insert("merchant".into(), Value::Binary(b"seller".to_vec()));
        assert_eq!(state.step_page(&clear_page(vec![RankedChangeEvent::Put {
            table: table("products"), before: vec![], after: RankedEntry { row: bad, origin: origin(3) },
        }])), RankedStateStep::NeedsRefill(RefillReason::InvalidJoinKey));
        assert!(!RefillReason::InvalidJoinKey.is_refillable());
        assert_eq!(state.retained_bytes(), 0);
        let partner = seller_partner();
        let mut row = product("d");
        for text in [String::new(), "é".repeat(MAX_KEY_BYTES / 2 + 1)] {
            row.columns.insert("merchant".into(), Value::Utf8(text));
            assert_eq!(partner.left_key(&table("products"), &row), Ok(None));
        }
        for value in [Value::Binary(b"a".to_vec()), Value::Id(b"a".to_vec()), Value::Int64(1)] {
            row.columns.insert("merchant".into(), value);
            assert_eq!(partner.left_key(&table("products"), &row), Err(RefillReason::InvalidJoinKey));
        }
    }

    #[test]
    fn complete_fused_leg_only_probes_the_fixed_window_until_lookahead_enters() {
        let leg = FusedLegSpec { weight: F64(1.0), kind: FusedLegSpecKind::Vector(product_vector("products")) };
        let spec = RankedStateSpec::Joined {
            left: Box::new(RankedStateSpec::Fused {
                legs: vec![leg.clone(), leg], limit: RANKED_PAGE_LIMIT, lookahead: 1, require_all: true,
                projection: RankedProjection::columns(BTreeSet::new()),
            }),
            partner: seller_partner(),
        };
        let product = |i| mk_row(&format!("{i:04}"), "west", [
            ("embedding", Value::Vector(vec![F32(1.0)])),
            ("merchant", Value::Utf8((if i < RANKED_PAGE_LIMIT { "a" } else { "new" }).into())),
        ]);
        let mut seed = RankedSeedSession::new(spec, 1 << 22).unwrap();
        for index in 0..2 {
            let page = |range: std::ops::Range<usize>, resume| RankedSeedPage {
                rows: range.map(|i| ((product(i), origin(1)), F64(0.0))).collect(),
                resume, meta: Some(RankedPageMeta { index_version: ver(1, 1), text_served: None }),
            };
            let served = Some(exact_report(RANKED_PAGE_LIMIT as u64 + 1));
            let cursor = cursor_at(F64(0.0), &product(RANKED_PAGE_LIMIT - 1).id, b"west");
            seed.ingest_ranked_page(index, page(0..RANKED_PAGE_LIMIT, Some(cursor)), served).unwrap();
            seed.ingest_ranked_page(index, page(RANKED_PAGE_LIMIT..RANKED_PAGE_LIMIT + 1, None), served).unwrap();
        }
        describe(&mut seed, 2, &seller_description("sellers")).unwrap();
        let RankedSeedStep::Read { query, .. } = seed.next_step() else { panic!() };
        assert_eq!(query.predicate.filter, Some(Filter::In {
            column: Column::Id, values: vec![Value::Id(b"a".to_vec())],
        }));
        seed.ingest_partner_rows(3, vec![(mk_row("a", "west", []), origin(2))], None, |_| true).unwrap();
        let mut state = seed.finish().unwrap();
        let RankedSnapshot::Joined { left, pairs, has_more: true, .. } = state.snapshot_answer() else { panic!() };
        assert_eq!(pairs.len(), 4);
        let RankedSnapshot::Fused { leg_truncated, entries, .. } = *left else { panic!() };
        assert_eq!(entries.len(), RANKED_PAGE_LIMIT);
        assert_eq!(leg_truncated, [true, true]);
        assert_eq!(state.step_page(&clear_page(vec![RankedChangeEvent::Delete {
            table: table("products"), place: b"west".to_vec(), id: product(0).id, before: vec![product(0)],
        }])), RankedStateStep::NeedsRefill(RefillReason::PartnerKeyUncached));
    }

    #[test]
    fn joined_bounded_partner_repair_end_to_end_quiet_repair_uncached_refill_and_seed_degrade() {
        let left_leg = VectorLegSpec {
            predicate: pred("chunks", &["p1"], None),
            index: "emb_idx".into(),
            column: "emb".into(),
            query_vector: vec![F32(1.0), F32(0.0)],
            within: None,
            tracks_counters: true,
        };
        let right_order = vec![
            OrderKey { column: Column::Field("head_key".into()), descending: false },
            OrderKey { column: Column::Field("seq".into()), descending: false },
        ];
        let partner = JoinedPartnerSpec {
            predicate: pred("heads", &["p1"], None),
            left_key_columns: [(table("chunks"), JoinKeyColumn::Field("head_id".into()))].into(),
            right_key_column: JoinKeyColumn::Field("head_key".into()),
            right_index: Some("by_head_seq".into()),
            mode: Mode::Inner,
            project: Projection::All,
            right_order: right_order.clone(),
            pair_limit: 4,
            max_partner_fanout_per_key: 2,
            max_total_partner_rows: 8,
        };
        let spec = RankedStateSpec::Joined {
            left: Box::new(RankedStateSpec::Vector {
                leg: left_leg.clone(),
                limit: 4,
                lookahead: 4,
                projection: RankedProjection::columns_with_origin(
                    BTreeSet::from(["title".to_owned()]),
                    false,
                ),
            }),
            partner,
        };
        // Retained left projection keeps ONLY output `title` + join key `head_id` (drops `emb`!).
        let sources = spec.requirements().unwrap();
        let left = sources[&table("chunks")].ranked.as_ref().unwrap();
        assert_eq!(left.output, Projection::Columns(["title".into()].into()));
        assert_eq!(sources[&table("heads")].change_projection(), Projection::All);
        assert_eq!(
            left.retained,
            Projection::Columns(BTreeSet::from(["title".to_owned(), "head_id".to_owned()])),
        );

        let partner_def = TableDef {
            table: table("heads"),
            columns: vec![
                ColumnDef { name: "head_key".into(), ty: ColumnType::Utf8, nullable: false, backfill: None },
                ColumnDef { name: "seq".into(), ty: ColumnType::Int64, nullable: false, backfill: None },
                ColumnDef { name: "label".into(), ty: ColumnType::Utf8, nullable: false, backfill: None },
            ],
            indexes: vec![IndexDef {
                name: "by_head_seq".into(),
                kind: IndexKind::Ordered { columns: vec!["head_key".into(), "seq".into()] },
            }],
            valid_mode: false.into(),
            expires: false,
            primary_key: vec!["_id".into()], place_by: None,
        };
        let described = Described {
            def: partner_def,
            uncovered_fields: BTreeSet::new(),
            added: BTreeMap::new(),
            staged: Vec::new(),
        };

        let left_row = mk_row(
            "c1",
            "p1",
            [
                ("title", Value::Utf8("chunk-1".into())),
                ("head_id", Value::Utf8("h1".into())),
                ("emb", Value::Vector(vec![F32(1.0), F32(0.0)])),
            ],
        );
        let p_row1 = mk_row(
            "p1",
            "p1",
            [
                ("head_key", Value::Utf8("h1".into())),
                ("seq", Value::Int64(20)),
                ("label", Value::Utf8("second".into())),
            ],
        );
        let p_row2 = mk_row(
            "p2",
            "p1",
            [
                ("head_key", Value::Utf8("h1".into())),
                ("seq", Value::Int64(10)),
                ("label", Value::Utf8("first".into())),
            ],
        );
        let vec_served = VectorServed {
            route: rtdb_typed_model::query::VectorRoute::Unknown,
            mode: Nearness::Exact,
            exact: true,
            bound: F64(2.0),
            examined: 1,
            beyond: 0, after_approximate: false,
        };

        // A certified first pair is not a complete joined answer.
        let mut prefix_spec = spec.clone();
        let RankedStateSpec::Joined { partner, .. } = &mut prefix_spec else { unreachable!() };
        partner.pair_limit = 1;
        let mut prefix = RankedSeedSession::new(prefix_spec, 1 << 20).unwrap();
        prefix.ingest_ranked_page(0, RankedPage {
            rows: vec![((left_row.clone(), origin(1)), F64(0.0))],
            resume: None,
            footprint: ReadFootprint::from(&left_leg.predicate),
            meta: Some(RankedPageMeta { index_version: ver(1, 1), text_served: None }),
        }, Some(vec_served)).unwrap();
        describe(&mut prefix, 1, &described).unwrap();
        let RankedSeedStep::Read { query, .. } = prefix.next_step() else { panic!("partner probe") };
        let seller = &sources[&table("heads")];
        assert_eq!(seller.coverage, pred("heads", &["p1"], None));
        assert!(query.predicate.filter.is_some());
        assert!(matches!(query.shape, Shape::Rows { project: Projection::All, .. }));
        prefix.ingest_partner_rows(2, vec![
            (p_row2.clone(), origin(2)), (p_row1.clone(), origin(3)),
        ], None, |_| true).unwrap();
        let mut prefix = prefix.finish().unwrap();
        assert!(prefix.is_partner_complete() && prefix.truncated());
        assert!(matches!(prefix.snapshot_answer(), RankedSnapshot::Joined { has_more: true, .. }));
        // Removing the final left reference frees its bucket before a third
        // right row in this same commit can exceed the old fanout.
        let mut third = p_row1.clone();
        third.id = b"p3".to_vec();
        assert!(matches!(prefix.step_page(&clear_page(vec![
            RankedChangeEvent::Put {
                table: table("heads"),
                after: RankedEntry { row: third, origin: origin(4) },
                before: vec![],
            },
            RankedChangeEvent::Delete {
                table: table("chunks"), id: left_row.id.clone(), place: left_row.place.clone(),
                before: vec![left_row.clone()],
            },
        ])), RankedStateStep::Changed { .. }));
        assert!(!prefix.truncated());
        assert!(matches!(prefix.snapshot_answer(), RankedSnapshot::Joined { pairs, .. } if pairs.is_empty()));

        let mut sess = RankedSeedSession::new(spec.clone(), 1 << 20).unwrap();
        // Step 0: Left ranked page.
        assert!(matches!(
            sess.next_step(),
            RankedSeedStep::Read { leg_index: 0, kind: RankedSeedReadKind::RankedPage, .. }
        ));
        sess.ingest_ranked_page(
            0,
            RankedPage {
                rows: vec![((left_row.clone(), origin(1)), F64(0.0))],
                resume: None,
                footprint: ReadFootprint::from(&left_leg.predicate),
                meta: Some(RankedPageMeta { index_version: ver(1, 1), text_served: None }),
            },
            Some(vec_served),
        )
        .unwrap();
        // Step 1: PartnerDescribe.
        assert!(matches!(
            sess.next_step(),
            RankedSeedStep::Read { leg_index: 1, kind: RankedSeedReadKind::PartnerDescribe, .. }
        ));
        describe(&mut sess, 1, &described).unwrap();
        // Step 2: PartnerRows (ordered ascending: p_row2 seq=10 before p_row1 seq=20!).
        assert!(matches!(
            sess.next_step(),
            RankedSeedStep::Read { leg_index: 2, kind: RankedSeedReadKind::PartnerRows, .. }
        ));
        sess.ingest_partner_rows(2, vec![(p_row2.clone(), origin(2)), (p_row1.clone(), origin(3))], None, |_| true)
            .unwrap();
        assert_eq!(sess.next_step(), RankedSeedStep::Ready);

        let peak = sess.buffered_bytes().unwrap() + sess.estimated_finish_bytes().unwrap();
        let mut state = sess.finish().unwrap();
        assert!(state.retained_bytes() <= peak);
        assert!(state.is_partner_complete());
        let RankedSnapshot::Joined { left, pairs, omitted, has_more, left_complete } =
            state.snapshot_answer()
        else {
            panic!("expected RankedSnapshot::Joined");
        };
        assert!(left_complete && !has_more && omitted == 0);
        assert_eq!(pairs.len(), 2);
        assert_eq!(pairs[0].1.as_ref().unwrap().row.id, b"p2");
        assert_eq!(pairs[1].1.as_ref().unwrap().row.id, b"p1");
        // Left output projection stripped both `emb` and `head_id`!
        let RankedSnapshot::Vector { entries: left_entries, .. } = *left else { unreachable!() };
        assert!(!left_entries[0].0.row.columns.contains_key("emb"));
        assert!(!left_entries[0].0.row.columns.contains_key("head_id"));
        assert_eq!(left_entries[0].0.row.columns.get("title"), Some(&Value::Utf8("chunk-1".into())));

        // 1. Partner-only unrelated key stays Quiet!
        let unrel = mk_row(
            "u1",
            "p1",
            [
                ("head_key", Value::Utf8("h999".into())),
                ("seq", Value::Int64(1)),
                ("label", Value::Utf8("other".into())),
            ],
        );
        assert_eq!(
            state.step_page(&clear_page(vec![RankedChangeEvent::Put {
                table: table("heads"),
                after: RankedEntry { row: unrel, origin: origin(4) },
                before: Vec::new(),
            }])),
            RankedStateStep::Quiet,
        );

        // 2. Partner-only matching key update (`p_row1` seq 20 -> 5) repairs locally -> Changed!
        let p_row1_fast = mk_row(
            "p1",
            "p1",
            [
                ("head_key", Value::Utf8("h1".into())),
                ("seq", Value::Int64(5)),
                ("label", Value::Utf8("promoted".into())),
            ],
        );
        assert!(matches!(
            state.step_page(&clear_page(vec![RankedChangeEvent::Put {
                table: table("heads"),
                after: RankedEntry { row: p_row1_fast.clone(), origin: origin(5) },
                before: vec![p_row1.clone()],
            }])),
            RankedStateStep::Changed { .. },
        ));
        let RankedSnapshot::Joined { pairs, .. } = state.snapshot_answer() else { unreachable!() };
        assert_eq!(pairs[0].1.as_ref().unwrap().row.id, b"p1");
        assert_eq!(pairs[1].1.as_ref().unwrap().row.id, b"p2");

        // 3. Left mutation reusing cached key "h1" repairs locally (ZERO refill)!
        let left_row2 = mk_row(
            "c2",
            "p1",
            [
                ("title", Value::Utf8("chunk-2".into())),
                ("head_id", Value::Utf8("h1".into())),
                ("emb", Value::Vector(vec![F32(1.0), F32(0.1)])),
            ],
        );
        assert!(matches!(
            state.step_page(&clear_page(vec![RankedChangeEvent::Put {
                table: table("chunks"),
                after: RankedEntry { row: left_row2.clone(), origin: origin(6) },
                before: Vec::new(),
            }])),
            RankedStateStep::Changed { .. },
        ));
        let RankedSnapshot::Joined { pairs, .. } = state.snapshot_answer() else { unreachable!() };
        assert_eq!(pairs.len(), 4);

        // A left hit without a pair is still in the snapshot, so a change of it is told.
        let gone = [p_row1_fast, p_row2.clone()].map(|partner| RankedChangeEvent::Delete {
            table: table("heads"),
            place: partner.place.clone(),
            id: partner.id.clone(),
            before: vec![partner],
        });
        assert!(matches!(state.step_page(&clear_page(gone.into())), RankedStateStep::Changed { .. }));
        let mut retitled = left_row2.clone();
        retitled.columns.insert("title".into(), Value::Utf8("chunk-2b".into()));
        assert!(matches!(
            state.step_page(&clear_page(vec![RankedChangeEvent::Put {
                table: table("chunks"),
                after: RankedEntry { row: retitled, origin: origin(7) },
                before: vec![left_row2],
            }])),
            RankedStateStep::Changed { .. },
        ));
        let RankedSnapshot::Joined { pairs, omitted, .. } = state.snapshot_answer() else { unreachable!() };
        assert!(pairs.is_empty() && omitted == 2);

        // 4. Left mutation introducing UNCACHED key "h2" triggers refillable PartnerKeyUncached!
        let left_row3 = mk_row(
            "c3",
            "p1",
            [
                ("title", Value::Utf8("chunk-3".into())),
                ("head_id", Value::Utf8("h2".into())),
                ("emb", Value::Vector(vec![F32(1.0), F32(0.2)])),
            ],
        );
        assert_eq!(
            state.step_page(&clear_page(vec![RankedChangeEvent::Put {
                table: table("chunks"),
                after: RankedEntry { row: left_row3, origin: origin(7) },
                before: Vec::new(),
            }])),
            RankedStateStep::NeedsRefill(RefillReason::PartnerKeyUncached),
        );
        assert!(RefillReason::PartnerKeyUncached.is_refillable());
        assert!(!RefillReason::PartnerMutation.is_refillable());
        assert!(!RefillReason::MissingPriorImage.is_refillable());
        assert_eq!(state.retained_bytes(), 0);

        // A long indexed value expands into the two maps and comparison
        // key. A refused second grant must discard the first row as well.
        let long = "s".repeat(8192);
        let mut seller = p_row1.clone();
        seller.columns.insert("head_key".into(), Value::Utf8(long.clone()));
        let RankedStateSpec::Joined { partner, .. } = &spec else { unreachable!() };
        let full = partner_seed_entry_bytes(partner, &seller).unwrap();
        let mut semi = partner.clone();
        semi.mode = Mode::Semi;
        let marker = partner_seed_entry_bytes(&semi, &seller).unwrap();
        assert_eq!(marker.payload, 0);
        assert!(full.payload > long.len() as u64);
        assert_eq!(marker.index, full.index);
        assert!(full.index > seller.held_bytes() as u64 + 192);
        assert_eq!(full.previous, keyset_held_bytes(
            &Keyset::of_page(&partner.right_order, &seller, true, false)).unwrap());
        assert_eq!(sum_bytes(&[u64::MAX, 1]), Err(RefillReason::MemoryBound));

        let mut buyer = left_row.clone();
        buyer.columns.insert("head_id".into(), Value::Utf8(long));
        let mut refused = RankedSeedSession::new(spec.clone(), 1 << 20).unwrap();
        refused.ingest_ranked_page(0, RankedPage {
            rows: vec![((buyer, origin(1)), F64(0.0))],
            resume: None,
            footprint: ReadFootprint::from(&left_leg.predicate),
            meta: Some(RankedPageMeta { index_version: ver(1, 1), text_served: None }),
        }, Some(vec_served)).unwrap();
        describe(&mut refused, 1, &described).unwrap();
        assert!(refused.estimated_finish_bytes().unwrap() >= 8192);
        let mut grants = Vec::new();
        // Duplicate would be InvalidSeed if the second row passed admission.
        let result = refused.ingest_partner_rows(2, vec![
            (seller.clone(), origin(2)), (seller, origin(3)),
        ], None, |peak| {
            grants.push(peak);
            grants.len() == 1
        });
        assert_eq!(result, Err(RefillReason::MemoryBound));
        assert_eq!(grants, [full.index + full.previous, 2 * (full.index + full.previous)]);
        assert_eq!(refused.buffered_bytes(), Ok(0));
        assert!(refused.finish().is_err());

        // 5. Partner fanout overflow during PartnerRows seed degrades cleanly to guard-only JoinedLeft
        //    and restores retained_bytes back to left-only!
        let mut sess_ovf = RankedSeedSession::new(spec, 1 << 20).unwrap();
        sess_ovf
            .ingest_ranked_page(
                0,
                RankedPage {
                    rows: vec![((left_row, origin(1)), F64(0.0))],
                    resume: None,
                    footprint: ReadFootprint::from(&left_leg.predicate),
                    meta: Some(RankedPageMeta { index_version: ver(1, 1), text_served: None }),
                },
                Some(vec_served),
            )
            .unwrap();
        describe(&mut sess_ovf, 1, &described).unwrap();
        let before_partner_rows_bytes = sess_ovf.retained_bytes();
        assert!(sess_ovf.suggested_page_bytes(2, 1 << 20) > 0);
        assert!(sess_ovf.estimated_finish_bytes().unwrap() > 0);
        let p_row3 = mk_row(
            "p3",
            "p1",
            [
                ("head_key", Value::Utf8("h1".into())),
                ("seq", Value::Int64(30)),
                ("label", Value::Utf8("third-overflows-fanout-2".into())),
            ],
        );
        sess_ovf
            .ingest_partner_rows(
                2,
                vec![(p_row2, origin(2)), (p_row1, origin(3)), (p_row3, origin(4))],
                None,
                |_| true,
            )
            .unwrap();
        assert_eq!(sess_ovf.retained_bytes(), before_partner_rows_bytes);
        assert_eq!(sess_ovf.next_step(), RankedSeedStep::Ready);
        let degraded = sess_ovf.finish().unwrap();
        assert!(!degraded.is_partner_complete());
        match degraded.snapshot_answer() {
            RankedSnapshot::JoinedLeft { left, left_complete: true } => {
                let RankedSnapshot::Vector { entries, .. } = *left else { unreachable!() };
                // Guard-only JoinedLeft preserves `head_id` so the host can probe right-side Store
                // rows while still dropping the scoring vector `emb`!
                assert!(entries[0].0.row.columns.contains_key("title"));
                assert!(entries[0].0.row.columns.contains_key("head_id"));
                assert!(!entries[0].0.row.columns.contains_key("emb"));
            }
            other => panic!("expected JoinedLeft, got {other:?}"),
        }
    }

    /// 1.50 joins 1.500, but their stored values differ, so a guard on the value would stay quiet when the partner changes.
    #[test]
    fn a_partner_guard_refuses_a_join_key_of_another_decimal_scale() {
        let leg = VectorLegSpec {
            predicate: pred("chunks", &["p1"], None),
            index: "by_emb".to_owned(),
            column: "emb".to_owned(),
            query_vector: vec![F32(1.0), F32(0.0)],
            within: None,
            tracks_counters: true,
        };
        let guard = JoinedPartnerSpec::guard_only(
            pred("docs", &["p1"], None),
            [(table("chunks"), JoinKeyColumn::Field("price".into()))].into(),
            JoinKeyColumn::Field("price".into()),
            None,
        );
        let repaired = JoinedPartnerSpec {
            right_order: vec![OrderKey { column: Column::Id, descending: false }],
            pair_limit: 4,
            max_partner_fanout_per_key: 4,
            max_total_partner_rows: 16,
            ..guard.clone()
        };
        assert!(!guard.supports_partner_repair() && repaired.supports_partner_repair());
        for partner in [guard, repaired] {
            for (scale, answer) in [(2, Ok(())), (3, Err(RefillReason::InvalidJoinKey))] {
                let spec = RankedStateSpec::Joined {
                    left: Box::new(RankedStateSpec::Vector {
                        leg: leg.clone(), limit: 2, lookahead: 1, projection: RankedProjection::all(),
                    }),
                    partner: partner.clone(),
                };
                let mut session = RankedSeedSession::new(spec, 1 << 20).unwrap();
                let row = mk_row("c1", "p1", [
                    ("price", Value::decimal(150, 2).unwrap()),
                    ("emb", Value::Vector(vec![F32(1.0), F32(0.0)])),
                ]);
                session.ingest_ranked_page(0, RankedPage {
                    rows: vec![((row, origin(1)), F64(0.0))],
                    resume: None,
                    footprint: ReadFootprint::from(&leg.predicate),
                    meta: Some(RankedPageMeta { index_version: ver(1, 1), text_served: None }),
                }, Some(VectorServed {
                    route: rtdb_typed_model::query::VectorRoute::Unknown, mode: Nearness::Exact, exact: true,
                    bound: F64(2.0), examined: 1, beyond: 0, after_approximate: false,
                })).unwrap();
                let described = Described {
                    def: TableDef {
                        table: table("docs"),
                        columns: vec![ColumnDef {
                            name: "price".into(), ty: ColumnType::decimal(10, scale).unwrap(), nullable: false, backfill: None,
                        }],
                        indexes: vec![],
                        valid_mode: false.into(),
                        expires: false,
                        primary_key: vec!["_id".into()], place_by: None,
                    },
                    uncovered_fields: BTreeSet::new(),
                    added: BTreeMap::new(),
                    staged: Vec::new(),
                };
                assert_eq!(describe(&mut session, 1, &described), answer, "scale {scale}");
            }
        }
    }

    #[test]
    fn partner_seed_f07_10_place_key_and_filter_term_limit_degrade_to_guard_only() {
        let left_leg = VectorLegSpec {
            predicate: pred("chunks", &["p1"], None),
            index: "by_emb".to_owned(),
            column: "emb".to_owned(),
            query_vector: vec![F32(1.0), F32(0.0)],
            within: None,
            tracks_counters: true,
        };
        let partner_def = TableDef {
            table: table("docs"),
            columns: vec![
                ColumnDef { name: "head_key".into(), ty: ColumnType::Utf8, nullable: false, backfill: None },
                ColumnDef { name: "seq".into(), ty: ColumnType::Int64, nullable: false, backfill: None },
            ],
            indexes: vec![],
            valid_mode: false.into(),
            expires: false,
            primary_key: vec!["_id".into()], place_by: None,
        };
        let described = Described {
            def: partner_def,
            uncovered_fields: BTreeSet::new(),
            added: BTreeMap::new(),
            staged: Vec::new(),
        };
        let vec_served = VectorServed {
            route: rtdb_typed_model::query::VectorRoute::Unknown,
            mode: Nearness::Exact,
            exact: true,
            bound: F64(2.0),
            examined: 1,
            beyond: 0, after_approximate: false,
        };
        let left_row = mk_row(
            "c1",
            "p1",
            [
                ("head_id", Value::Utf8("h1".into())),
                ("emb", Value::Vector(vec![F32(1.0), F32(0.0)])),
            ],
        );

        // 1. JoinKeyColumn::Place cannot be lowered to Filter::In -> guard-only without InvalidSeed.
        let place_partner = JoinedPartnerSpec {
            predicate: pred("docs", &["p1"], None),
            left_key_columns: [(table("chunks"), JoinKeyColumn::Field("head_id".into()))].into(),
            right_key_column: JoinKeyColumn::Place,
            right_index: None,
            mode: Mode::Inner,
            project: Projection::All,
            right_order: vec![OrderKey { column: Column::Id, descending: false }],
            pair_limit: 4,
            max_partner_fanout_per_key: 4,
            max_total_partner_rows: 16,
        };
        assert!(!place_partner.supports_partner_repair());
        let place_spec = RankedStateSpec::Joined {
            left: Box::new(RankedStateSpec::Vector {
                leg: left_leg.clone(),
                limit: 2,
                lookahead: 1,
                projection: RankedProjection::all(),
            }),
            partner: place_partner,
        };
        let mut sess_place = RankedSeedSession::new(place_spec, 1 << 20).unwrap();
        sess_place
            .ingest_ranked_page(
                0,
                RankedPage {
                    rows: vec![((left_row.clone(), origin(1)), F64(0.0))],
                    resume: None,
                    footprint: ReadFootprint::from(&left_leg.predicate),
                    meta: Some(RankedPageMeta { index_version: ver(1, 1), text_served: None }),
                },
                Some(vec_served),
            )
            .unwrap();
        describe(&mut sess_place, 1, &described).unwrap();
        assert_eq!(sess_place.next_step(), RankedSeedStep::Ready);
        let state_place = sess_place.finish().unwrap();
        assert!(!state_place.is_partner_complete());

        // 2. Partner predicate already near MAX_FILTER_TERMS so adding And + In would exceed
        //    MAX_FILTER_TERMS -> ingest_describe degrades cleanly to guard-only without emitting
        //    an invalid PartnerRows query.
        let full_pred = pred(
            "docs",
            &["p1"],
            Some(Filter::And(
                (0..(MAX_FILTER_TERMS - 1))
                    .map(|_| Filter::Compare {
                        column: Column::Field("seq".into()),
                        op: Compare::Ge,
                        value: Value::Int64(0),
                    })
                    .collect(),
            )),
        );
        let full_partner = JoinedPartnerSpec {
            predicate: full_pred,
            left_key_columns: [(table("chunks"), JoinKeyColumn::Field("head_id".into()))].into(),
            right_key_column: JoinKeyColumn::Field("head_key".to_owned()),
            right_index: None,
            mode: Mode::Inner,
            project: Projection::All,
            right_order: vec![OrderKey { column: Column::Field("seq".into()), descending: false }],
            pair_limit: 4,
            max_partner_fanout_per_key: 4,
            max_total_partner_rows: 16,
        };
        assert!(full_partner.supports_partner_repair());
        let full_spec = RankedStateSpec::Joined {
            left: Box::new(RankedStateSpec::Vector {
                leg: left_leg.clone(),
                limit: 2,
                lookahead: 1,
                projection: RankedProjection::all(),
            }),
            partner: full_partner,
        };
        let mut sess_full = RankedSeedSession::new(full_spec, 1 << 20).unwrap();
        sess_full
            .ingest_ranked_page(
                0,
                RankedPage {
                    rows: vec![((left_row, origin(1)), F64(0.0))],
                    resume: None,
                    footprint: ReadFootprint::from(&left_leg.predicate),
                    meta: Some(RankedPageMeta { index_version: ver(1, 1), text_served: None }),
                },
                Some(vec_served),
            )
            .unwrap();
        describe(&mut sess_full, 1, &described).unwrap();
        assert_eq!(sess_full.next_step(), RankedSeedStep::Ready);
        let state_full = sess_full.finish().unwrap();
        assert!(!state_full.is_partner_complete());
        assert!(matches!(
            state_full.snapshot_answer(),
            RankedSnapshot::JoinedLeft { left_complete: true, .. },
        ));
    }
}
