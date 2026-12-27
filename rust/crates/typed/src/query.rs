//! Typed reads: each [`Query`] names one table, its places and an optional filter, and a [`Shape`].
//! Each query sees the table's rows visible at one cut, with its staged edits applied.
//! Text reads score matching postings using the corpus at the selected places, then test the row filter.
//! Vector and spatial reads use cosine distance and geodesic distance on the WGS84 ellipsoid.

use rtdb_value::exact_sum::{ExactSum, LinearSum, Total};
use crate::{ordered_merge::position::Ties, read::Admission, shown_sum::{self, Exact, Shown}, summary_witness::SummaryWitness, workspace};

use rtdb_index::total::TotalFrame;

use std::collections::{BTreeMap, BTreeSet};

use rtdb_value::{coord::{Cut, TimedCut}, error};
use serde::{Deserialize, Serialize};

mod aggregate;
mod carry;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod answer_admission;
pub mod page_admission;
pub mod row_admission;
pub mod series_admission;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod row_admission_step;
pub mod equijoin;
#[allow(clippy::indexing_slicing, reason = "The order walk proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod group_limits;
pub mod group_page;
pub mod join_chain;
pub mod join_read;
pub mod join_traversal;
pub mod resumable;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod join_mode;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod join_frontier;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod whole_answer;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pair_page;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod region_end;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod leaf_walk;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod binding;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod premise;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod query_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod query_w35_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod names;
mod ranked;
mod section;
mod fuse;
mod spatial;
mod spatial_join;
mod staged;
pub mod tuple_expr;
pub mod tuple_predicate;
mod vector;
pub mod window;

pub use aggregate::{AggregateMerger, MergedAggregate};
pub use ranked::{
    Nearness, RANKED_HIT_OVERHEAD_BYTES, Rank, RankedCursor, RankedHitKey, RankedPage, RankedPageMeta, RankedPageOrder,
    RankedPosition, RankedWindow, ReadFootprint, TextServed, VectorRoute, VectorServed,
    checked_described_bytes, checked_footprint_bytes, checked_keyset_bytes,
    checked_projected_hit_bytes, checked_ranked_cursor_bytes, checked_ranked_page_meta_bytes,
    checked_row_page_bytes,
};
pub use ranked::page_ended;
pub(crate) use ranked::{check_ranked_cut, checked_row_image_bytes, fused_order};
pub(crate) use fuse::{meets_ceiling, valid_weights};
pub use section::{ScanCertificateOpening, ScanPredecessor, SectionCursor, SectionPosition};
pub use fuse::{ComponentRanks, FuseComponent, FuseRank, FusedHit, MAX_FUSE_COMPONENTS, MAX_FUSE_WINDOW, checked_fused_report_bytes, fusion_score};
pub(crate) use spatial::{Met, leaf_place};
pub use spatial::{LeafOrder, MAX_SPATIAL_CANDIDATES, MAX_WKB_BYTES, SpatialArea, SpatialProbe, SpatialRowScorer};
pub use spatial_join::{JOIN_LEFT_ROWS, JoinCursor, JoinRight, NEAREST_PER};
pub use staged::{MAX_STAGED_BYTES, MAX_STAGED_EDITS, Staged};
pub use vector::{VectorCandidate, VectorCandidates, VectorRanking, VectorStatistics};

use names::{Given, Held, Misgrouped, Use};
use premise::{Asked, Author, Carried, Filtered, Inside, Kind, Refusal, Times};
use ranked::RankOrder;

/// What a function that serves one shape says of a query of another. Its caller matched the shape before.
const OTHER_SHAPE: &str = "The query does not have the shape that this read serves";

pub(crate) fn other_shape() -> error::Anomaly { error::Anomaly::from_code(crate::errors::INVALID_PREDICATE, OTHER_SHAPE) }

use super::{
    filter::{Keyset, OrderKey, Predicate, ValidSelect, check_order, kind::Kind as ColumnKind},
    model::{ColumnType, F32, F64, IndexKind, MAX_ANSWER_ROWS, Row, TableDef, TableName, Value},
};

/// Which declared columns a row answer carries. System columns always come back.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Projection {
    All,
    Columns(BTreeSet<String>),
    /// Only the system columns, of expired-but-unswept rows too: the lifetime a row's owner judges.
    /// No declared column comes back, and only a row page read in primary order may ask for it.
    Expiry,
}

impl Projection {
    fn kind_tag(&self) -> query_step::ProjectionKind {
        match self {
            Self::All => query_step::ProjectionKind::All,
            Self::Columns(_) => query_step::ProjectionKind::Columns,
            Self::Expiry => query_step::ProjectionKind::Expiry,
        }
    }

    /// One merged hit serves all components of its physical table.
    /// Full images dominate only within that table. Expiry is never valid in fusion.
    pub fn fused_by_table<'a>(
        legs: impl IntoIterator<Item = (&'a TableName, &'a Self)>,
    ) -> BTreeMap<TableName, Self> {
        let mut sources = BTreeMap::new();
        for (table, project) in legs {
            let combined = sources.entry(table.clone()).or_insert_with(|| Self::Columns(BTreeSet::new()));
            match query_step::combine_projections(combined.kind_tag(), project.kind_tag()) {
                query_step::ProjectionKind::Expiry => *combined = Self::Expiry,
                query_step::ProjectionKind::All => *combined = Self::All,
                query_step::ProjectionKind::Columns => {
                    if let (Self::Columns(fields), Self::Columns(more)) = (combined, project) {
                        fields.extend(more.iter().cloned());
                    }
                }
            }
        }
        sources
    }

    pub(crate) fn check(&self, def: &TableDef) -> Result<(), String> {
        match self {
            Self::All => Ok(()),
            Self::Expiry => Err("Only a row page read in primary order reads expired rows".into()),
            Self::Columns(columns) => check_names(def, columns.iter().map(|column| (Use::Shown, column.as_str()))),
        }
    }

    pub fn keeps(&self, column: &str) -> bool {
        let in_columns = match self {
            Self::Columns(columns) => columns.contains(column),
            Self::All | Self::Expiry => false,
        };
        query_step::projection_keeps_column(self.kind_tag(), in_columns)
    }

    /// Columns required before evaluating the residual. Only the projection
    /// survives into the answer, even when a residual reads a private field.
    pub fn input_columns(&self, def: &TableDef, residual: Option<&crate::filter::Filter>) -> Vec<bool> {
        let mut fields = BTreeSet::new();
        if let Some(filter) = residual {
            crate::filter::collect_filter_fields(filter, &mut fields);
        }
        def.columns.iter().map(|column| self.keeps(&column.name) || fields.contains(&column.name)).collect()
    }

    /// Whether the answer admits rows whose expiry has passed.
    pub fn admits_expired(&self) -> bool { matches!(self, Self::Expiry) }

    pub fn apply(&self, mut row: Row) -> Row {
        row.columns.retain(|name, _| self.keeps(name));
        row
    }

    /// The answer's own copy of `row`. A column it does not carry is never copied.
    pub fn copy(&self, row: &Row) -> Row {
        Row {
            id: row.id.clone(), place: row.place.clone(), units: row.units.clone(), valid: row.valid, expires: row.expires,
            columns: row.columns.iter().filter(|(name, _)| self.keeps(name)).map(|(name, value)| (name.clone(), value.clone())).collect(),
        }
    }

    /// The bytes [`Self::copy`] allocates.
    pub fn held_bytes(&self, row: &Row) -> usize {
        row.columns.iter().filter(|(name, _)| !self.keeps(name))
            .fold(row.held_bytes(), |bytes, (name, value)| bytes.saturating_sub(workspace::field_bytes(name, value)))
    }
}

/// One measure of an aggregate. Nulls are skipped; an empty group's sum, minimum and maximum are `Null`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Measure {
    Count,
    Sum(String),
    Min(String),
    Max(String),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SeriesDirection { Ascending, Descending }

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Shape {
    InstantSeries {
        direction: SeriesDirection, ids: BTreeSet<Vec<u8>>, prefix: Option<Vec<u8>>, limit: u32, after: Option<Keyset>,
        reduction: Option<crate::series_query::Reduction>,
    },
    Rows { project: Projection, order: Vec<OrderKey>, limit: u32, after: Option<Keyset> },
    Count,
    Aggregate { group_by: Vec<String>, measures: Vec<Measure> },
    Text { index: String, query: String, project: Projection, limit: u32, #[serde(default)] after: Option<RankedCursor> },
    /// `within` admits only hits at most that cosine distance (`1 − cos`) from `vector`, after the row filter and before
    /// the top-k window. It is closed and lies in `[0, 2]`.
    Vector {
        index: String, vector: Vec<F32>, near: Option<Nearness>, project: Projection, limit: u32, after: Option<RankedCursor>,
        #[serde(default)]
        within: Option<F64>,
    },
    Spatial { index: String, area: SpatialArea, project: Projection, limit: u32, after: Option<RankedCursor> },
    Total { index: String, group: Vec<Value>, frame: Option<TotalFrame> },
    Fuse { components: Vec<FuseComponent>, limit: u32, after: Option<RankedCursor> },
    Describe,
    /// A page of row identities in the member unit index's key order.
    UnitRows { project: Projection, limit: u32, after: Option<Keyset> },
    /// A page in primary storage-key order.
    PrimaryRows {
        project: Projection,
        limit: u32,
        after: Option<Keyset>,
        #[serde(default)]
        include_system_from: bool,
    },
    /// A complete committed count, even when the ordinary section read would return fragments.
    CompleteCount,
    /// Reopen a Count observation to expose the metadata of its selected occurrences.
    CountContributors(crate::count_contributors::Request),
    /// A complete signed group fold over every admitted prefix at one committed cut.
    CompleteGroups { group_by: Vec<String>, measures: Vec<Measure> },
    /// The minimum next column of a covered ordered prefix and its contributing occurrences.
    LiveMin { index: String, column: String },
    /// Historical absence in a leading binary index column, up to the answering cut.
    EmptyRange { index: String, after: rtdb_value::coord::Version, lower: Vec<u8>, upper: Vec<u8> },
    /// A committed physical-IID page that completes whole cells.
    StrictScan { cells: rtdb_domain::cell::CellRange, project: Projection, limit: u32 },
    /// Pairs of a left spatial page, selected by `area` over `index`, with the facts of the right spatial index whose
    /// geometry meets each left geometry, or lies within `distance_m` geodesic metres of it. At most `limit` pairs.
    SpatialJoin {
        index: String, area: SpatialArea, right: JoinRight, distance_m: Option<F64>, project: Projection, limit: u32,
        after: Option<JoinCursor>,
    },
    /// For each fact of a left ranked page (`Text`, exact `Vector` or `Spatial`, its own `after` unset), in its rank
    /// order, at most `per` facts of the right spatial index nearest the point in its `origin` point column, within
    /// `radius_m` closed geodesic metres, nearest first. Each right read is complete: its cursor says only that more
    /// facts lie within the radius. `after` resumes the left page; it never holds a skip or a right cursor.
    NearestJoin {
        left: Box<Shape>, origin: String, right: JoinRight, radius_m: F64, per: u32, after: Option<JoinCursor>,
    },
    /// The first expiry in `(after, through]` among the rows stored at the cut, expired unswept ones included.
    /// Without `through` the interval is unbounded above.
    FirstExpiry { after: i64, through: Option<i64> },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Query {
    pub predicate: Predicate,
    pub shape: Shape,
    #[serde(default)]
    pub staged: Staged,
    #[serde(default)]
    pub section_after: Option<SectionCursor>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Group {
    pub key: Vec<Value>,
    pub measures: Vec<Value>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub enum MeasureFragment {
    Value(Value),
    IntegerSum(i128),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct GroupFragment {
    pub key: Vec<Value>,
    pub measures: Vec<MeasureFragment>,
}

impl GroupFragment {
    /// Finalize a complete group, returning null for an integer sum outside the Int64 range.
    /// Use [`AggregateMerger`] when the group can have contributions on multiple pages.
    pub fn into_group(self) -> Group {
        Group {
            key: self.key,
            measures: self.measures.into_iter().map(|measure| match measure {
                MeasureFragment::Value(value) => value,
                MeasureFragment::IntegerSum(sum) => fresh_sum(Total::Integer(sum)),
            }).collect(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub enum AggregateFragment {
    Count(u64),
    Groups(Vec<GroupFragment>),
}

/// One query's answer, parameterised by row, section continuation and derived dependency.
/// The transport can carry sealed values in the same shapes the engine uses for its open values.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Answer<R, C = SectionCursor, D = rtdb_index_witness::witness::DerivedFootprint<SummaryWitness>> {
    /// `resume` is the last row's position when more rows follow.
    Rows { rows: Vec<R>, resume: Option<Keyset> },
    SectionRows { rows: Vec<R>, resume: C },
    Count(u64),
    Groups(Vec<Group>),
    SectionAggregate { fragment: AggregateFragment, resume: Option<C> },
    Total { count: u64, sums: Vec<i128> },
    /// Rows with their scores, best first.
    Ranked(RankedPage<R, D>),
    Nearest { page: RankedPage<R, D>, served: VectorServed },
    /// `truncated` holds one flag per component: its ranking continued past the fusion depth.
    Fused { page: RankedPage<FusedHit<R>, D>, served: Vec<Option<VectorServed>>, truncated: Vec<bool>, footprints: Vec<ReadFootprint<D>> },
    /// A spatial join page: the left facts it pairs, in the left page's order and projected, and for each the right
    /// page of its matches. Each page keeps its own footprint; `left.resume` is unset and `resume` continues the join.
    /// A correlated nearest page has one right page per left fact; a right page's `resume` only says that more facts
    /// lie within the radius and continues nothing.
    Joined { left: RankedPage<R, D>, right: Vec<RankedPage<R, D>>, right_def: Box<TableDef>, resume: Option<JoinCursor> },
    Described(crate::read::Described),
    EmptyRange { first_occupied: Option<rtdb_value::coord::Version> },
    FirstExpiry(FirstExpiry),
}

/// When time alone first removes a stored row from a selection. A commit after the cut is outside the answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FirstExpiry {
    /// The first instant at which a selected row expires.
    At(i64),
    /// No selected row expires in the interval.
    Absent,
    /// The read proved neither. No selected row expires in the interval before `not_before`.
    Unknown { reason: ExpiryUnknown, not_before: Option<i64> },
}

/// Why a read answers no first expiry. The reason never depends on a row the reader cannot see.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExpiryUnknown {
    /// The reader's labels restrict the table, whether or not they hide a row.
    ReaderScope,
    /// The selection holds more places than one read seeks.
    Places,
    /// The index holds more entries before the answer than one read resolves.
    Examined,
}

/// Narrow caller coordinates once, before choosing a snapshot or maintenance.
/// Native probe validation separately excludes zero norm after rounding.
pub fn narrow_vector(vector: &[f64], dimensions: u16) -> Result<Vec<f32>, &'static str> {
    if !query_step::narrow_vector_len_valid(vector.len(), dimensions) {
        return Err("The probe must fit the declared vector dimensions");
    }
    vector.iter().map(|&component| {
        let narrowed = component as f32;
        narrowed.is_finite().then_some(narrowed).ok_or("A vector component must fit a finite f32")
    }).collect()
}

/// Cosine distance is closed at both endpoints. Preserve the supplied bits for cursors.
pub fn checked_within(distance: Option<f64>) -> Result<Option<F64>, &'static str> {
    if distance.is_some_and(|d| !(0.0..=2.0).contains(&d)) {
        return Err("A vector distance ceiling lies in [0, 2]");
    }
    Ok(distance.map(F64))
}

pub(crate) fn check_probe(vector: impl Iterator<Item = f32>) -> Result<(), &'static str> {
    let mut nonzero = false;
    for component in vector {
        if !component.is_finite() {
            return Err("A probe vector must be finite and nonzero");
        }
        nonzero |= component != 0.0;
    }
    nonzero.then_some(()).ok_or("A probe vector must be finite and nonzero")
}

fn format_unserved_column(table: &TableName, missing: bool, used: Use, name: &str) -> String {
    match used {
        Use::Grouped => format!("Table {table} cannot group by {name}"),
        _ if missing => format!("Table {table} has no column {name}"),
        Use::Shown | Use::Extreme | Use::Summed => format!("Column {name} of {table} cannot be measured that way"),
        Use::Bounded => format!("Column {name} of {table} holds no bytes"),
        Use::Nearest(len) => format!("Column {name} of {table} holds no vectors of length {len}"),
        Use::Origin => format!("Column {name} of {table} holds no points"),
    }
}

/// Holds each named column against the definition, for what the request does with it.
fn check_names<'n>(def: &TableDef, named: impl IntoIterator<Item = (Use, &'n str)>) -> Result<(), String> {
    let named: Vec<_> = named.into_iter().collect();
    let asked = named.iter().map(|&(used, name)| (used, def.column(name).map(|column| Held {
        kind: ColumnKind::of_type(&column.ty),
        dims: if let ColumnType::Vector { dims } = &column.ty { *dims } else { 0 },
    }))).collect();
    let Some(&(used, name)) = names::first_unserved(&asked).and_then(|at| named.get(at)) else { return Ok(()) };
    Err(format_unserved_column(&def.table, def.column(name).is_none(), used, name))
}

/// Numeric distance includes zero at either signed zero boundary.
/// The total ordering of floating keys distinguishes these representations.
pub(crate) fn beyond_ceiling(distance: F64, within: Option<F64>) -> bool {
    within.is_some_and(|ceiling| distance.0 > ceiling.0)
}

/// The row limit a zero or oversized request selects.
pub fn effective_limit(limit: u32) -> usize { crate::request_limit::request_limit(limit, ANSWER_ROWS) }

const ANSWER_ROWS: usize = MAX_ANSWER_ROWS as usize;

pub(super) fn unit_page_key(cursor: &Keyset) -> Option<&[u8]> {
    match cursor.0.as_slice() {
        [Value::Binary(key)] => Some(key),
        _ => None,
    }
}

impl Query {
    /// An exact analytical page scans one place and projects named columns.
    /// Row keyset continuation is allowed, but physical sections and overlays are not.
    pub fn primary_page_columns(&self) -> Option<&BTreeSet<String>> {
        let Shape::PrimaryRows { project: Projection::Columns(columns), .. } = &self.shape else { return None };
        (self.predicate.places.len() == 1 && self.predicate.families.is_empty()
            && self.staged.is_empty() && self.section_after.is_none()).then_some(columns)
    }

    pub fn reads_expiry(&self) -> bool {
        matches!(&self.shape, Shape::Rows { project, .. } | Shape::PrimaryRows { project, .. } if project.admits_expired())
    }

    pub fn is_describe(&self) -> bool { matches!(self.shape, Shape::Describe) }

    /// Only this all-place selection has a complete native series replay.
    pub fn is_all_place_series(&self) -> bool {
        query_step::is_all_place_series_query(matches!(self.shape, Shape::InstantSeries { .. }), self.predicate.every_place())
    }

    pub fn is_strict_scan(&self) -> bool { matches!(self.shape, Shape::StrictScan { .. }) }

    /// A physical fragment continues its own operator. A row keyset can
    /// remain as the original lower bound while a section is drained.
    pub(crate) fn admits_section(&self) -> bool {
        query_step::admits_section_resume(
            self.section_after.is_some(), self.staged.is_empty(), premise::may_go_on(self.kind(), self.inside()),
        )
    }

    fn inside(&self) -> Inside {
        match self.section_after.as_ref().map(|cursor| &cursor.position) {
            None => Inside::Nothing,
            Some(SectionPosition::Rows { .. }) => Inside::Rows,
            Some(SectionPosition::Aggregate { .. }) => Inside::Aggregate,
            Some(SectionPosition::StrictScan { .. }) => Inside::StrictScan,
        }
    }

    fn kind(&self) -> Kind {
        match &self.shape {
            Shape::Describe => Kind::Describe,
            Shape::InstantSeries { .. } => Kind::Series,
            Shape::Rows { .. } => Kind::Rows,
            Shape::PrimaryRows { .. } => Kind::PrimaryRows,
            Shape::UnitRows { .. } => Kind::UnitRows,
            Shape::StrictScan { .. } => Kind::StrictScan,
            Shape::Count => Kind::Count,
            Shape::CompleteCount => Kind::CompleteCount,
            Shape::CountContributors(_) => Kind::CountContributors,
            Shape::Aggregate { .. } => Kind::Aggregate,
            Shape::CompleteGroups { .. } => Kind::CompleteGroups,
            Shape::LiveMin { .. } => Kind::LiveMin,
            Shape::EmptyRange { .. } => Kind::EmptyRange,
            Shape::FirstExpiry { .. } => Kind::FirstExpiry,
            Shape::Total { .. } => Kind::Total,
            Shape::Text { .. } | Shape::Vector { .. } | Shape::Spatial { .. } => Kind::Ranked,
            Shape::Fuse { .. } | Shape::SpatialJoin { .. } | Shape::NearestJoin { .. } => Kind::Composed,
        }
    }

    /// The facts of the request that its reader takes for granted.
    fn asked(&self, def: &TableDef) -> Asked {
        use crate::filter::{Column, Compare, Filter};
        let predicate = &self.predicate;
        Asked {
            kind: self.kind(),
            inside: self.inside(),
            staged: !self.staged.is_empty(),
            members: predicate.has_membership(),
            every_place: predicate.every_place(),
            one_place: predicate.places.len() == 1 && predicate.families.is_empty(),
            filtered: match &predicate.filter {
                None => Filtered::No,
                Some(Filter::Compare { column: Column::Id, op: Compare::Eq, value: Value::Id(_) }) => Filtered::ById,
                Some(_) => Filtered::Otherwise,
            },
            names_unit: matches!(self.shape, Shape::UnitRows { .. }) && crate::read::query_posting(self).is_some(),
            times: match predicate.valid {
                ValidSelect::All => Times::All,
                ValidSelect::At(_) => Times::At,
                ValidSelect::Present(_) => Times::Present,
                ValidSelect::Overlaps(_) => Times::Window,
            },
            expired: self.reads_expiry(),
            in_key_order: matches!(&self.shape, Shape::Rows { order, .. } if crate::read::primary_order(predicate, order)),
            moving: matches!(self.shape, Shape::Total { frame: Some(frame), .. } if frame.moving_valid_time),
            retention_hold: predicate.table.is_retention_hold(),
            temporal: def.valid_time(),
            expires: def.expires,
            series: def.instant_series(),
        }
    }

    /// Holds a page of rows against the definition that answered it: the request, and the position where the page says that
    /// the next one goes on. That position is held to what `check` asks of it in the next request, and to each of its ties.
    pub fn check_row_page(&self, def: &TableDef, resume: Option<&Keyset>) -> Result<(), String> {
        if self.predicate.table != def.table {
            return Err("Row page definition names another table".into());
        }
        self.check(def)?;
        match &self.shape {
            Shape::Rows { order, .. } => self.check_position(order, resume, Author::Page, def),
            Shape::PrimaryRows { .. } => crate::read::check_primary_cursor(&self.predicate, resume, def.valid_time()),
            _ => Err("Expected a primary or ordered row page".into()),
        }
    }

    fn cursor_fits_position(&self, order: &[OrderKey], cursor: &Keyset, author: Author, def: &TableDef) -> bool {
        cursor.ties(order).is_some_and(|ties| premise::position_fits(author, Carried {
            place: !ties.same(Ties::Row),
            start: ties.same(Ties::PlaceAndStart),
            admitted: cursor.place(order).is_some_and(|place| {
                (1..=super::model::MAX_KEY_BYTES).contains(&place.len()) && self.predicate.admits_place(place)
            }),
            whole: cursor.is_page_position(order, self.predicate.spans_places(), def.valid_time()),
        }, def.valid_time()))
    }

    /// Holds the cursor of a page in `order` against the selected places and the definition.
    fn check_position(&self, order: &[OrderKey], cursor: Option<&Keyset>, author: Author, def: &TableDef) -> Result<(), String> {
        if crate::read::primary_order(&self.predicate, order) {
            return crate::read::check_primary_cursor(&self.predicate, cursor, def.valid_time());
        }
        let Some(cursor) = cursor else { return Ok(()) };
        if !self.cursor_fits_position(order, cursor, author, def) {
            return Err(match author {
                Author::Request => "A row cursor holds the order values and id, optionally followed by the place and valid start",
                Author::Page => "A returned row cursor holds the order values, the id and each tie of the table, at a selected place",
            }.to_owned());
        }
        match cursor.mistyped(order, def) {
            Some(operand) => Err(operand.to_string()),
            None => Ok(()),
        }
    }

    fn check_row_projection(projection: &Projection, def: &TableDef) -> Result<(), String> {
        if projection.admits_expired() { Ok(()) } else { projection.check(def) }
    }

    fn check_index_kind(def: &TableDef, name: &str, fits: impl FnOnce(&IndexKind) -> bool) -> Result<(), String> {
        match def.index(name) {
            Some(index) if fits(&index.kind) => Ok(()),
            Some(_) => Err(format!("Index {name} of {} is of another kind", def.table)),
            None => Err(format!("Table {} has no index {name}", def.table)),
        }
    }

    fn check_instant_series(&self, ids: &BTreeSet<Vec<u8>>, prefix: &Option<Vec<u8>>, limit: u32) -> Result<(), String> {
        if let Shape::InstantSeries { reduction: Some(plan), .. } = &self.shape {
            plan.check(self).map_err(|error| error.to_string())?;
        }
        if !series_admission::valid_request(&self.predicate, ids, prefix.as_deref(), limit, self.staged.changes().next().is_some()) {
            return Err("Select exactly one series id set or prefix within the page limit, with no filter but the instant its samples are live at".into());
        }
        Ok(())
    }

    fn check_unit_rows(&self, projection: &Projection, after: Option<&Keyset>, def: &TableDef) -> Result<(), String> {
        projection.check(def)?;
        let Some(after) = after else { return Ok(()); };
        let Some(key) = unit_page_key(after) else { return Err("A unit cursor holds one binary row key".into()); };
        if binding::row_named(key, crate::model::MAX_KEY_BYTES).is_none_or(|(place, _)| !self.predicate.admits_place(place)) {
            return Err("The unit cursor must name a row key in the selected places".into());
        }
        Ok(())
    }

    fn check_empty_range(index: &str, lower: &[u8], upper: &[u8], def: &TableDef) -> Result<(), String> {
        if !query_step::empty_range_bounds_valid(lower.len(), upper.len(), lower < upper) {
            return Err("An empty-range read requires increasing binary hash bounds of at most 64 bytes".into());
        }
        match def.index(index).map(|index| &index.kind) {
            Some(IndexKind::Ordered { columns }) if columns.first()
                .is_some_and(|column| check_names(def, [(Use::Bounded, column.as_str())]).is_ok()) => Ok(()),
            _ => Err("An empty-range read requires an ordered index led by a binary column".into()),
        }
    }

    fn check_aggregate_shape(group_by: &[String], measures: &[Measure], def: &TableDef) -> Result<(), String> {
        let measured = measures.iter().filter_map(|measure| match measure {
            Measure::Count => None,
            Measure::Sum(column) => Some((Use::Summed, column.as_str())),
            Measure::Min(column) | Measure::Max(column) => Some((Use::Extreme, column.as_str())),
        });
        check_names(def, group_by.iter().map(|column| (Use::Grouped, column.as_str())).chain(measured))
    }

    fn total_group_given(def: &TableDef, value: &Value, name: &str) -> (Given, bool) {
        let Some(column) = def.column(name) else { return (Given::Foreign, false); };
        let kind = match value {
            value if value.is_null() => Given::Null,
            value if !column.ty.admits(value) => Given::Foreign,
            Value::Float64(value) if value.0.is_nan() => Given::NotANumber,
            _ => Given::Value,
        };
        (kind, column.nullable)
    }

    fn check_total_shape(&self, name: &str, group: &[Value], def: &TableDef) -> Result<(), String> {
        let Some(IndexKind::Total { group_by, .. }) = def.index(name).map(|index| &index.kind) else {
            return Err(format!("Table {} has no total projection {name}", def.table));
        };
        if self.predicate.row_filter().is_some() {
            return Err("A total selects its group by its group values".to_owned());
        }
        let given = group.iter().zip(group_by).map(|(value, col)| Self::total_group_given(def, value, col)).collect();
        match names::misgrouped(&given, group.len(), group_by.len()) {
            None => Ok(()),
            Some(Misgrouped::Unfit) => Err(format!("The group values do not fit the total projection {name}")),
            Some(Misgrouped::NotANumber) => Err("A total selects no group by a NaN".to_owned()),
        }
    }

    fn check_vector_shape(
        name: &str, vector: &[F32], near: &Option<Nearness>, projection: &Projection, within: &Option<F64>, def: &TableDef,
    ) -> Result<(), String> {
        projection.check(def)?;
        checked_within(within.map(|d| d.0))?;
        Self::check_index_kind(def, name, |kind| matches!(kind, IndexKind::Vector { .. }))?;
        let Some(IndexKind::Vector { column, .. }) = def.index(name).map(|index| &index.kind) else {
            return Err(OTHER_SHAPE.into());
        };
        check_probe(vector.iter().map(|component| component.0))?;
        if let Some(Nearness::Approximate { recall }) = near && !(recall.0 > 0.0 && recall.0 <= 1.0) {
            return Err("A vector recall target must lie in (0, 1]".into());
        }
        check_names(def, [(Use::Nearest(vector.len()), column.as_str())])
            .map_err(|_| format!("The query vector does not fit index {name} of {}", def.table))
    }

    fn check_ranked_shape(&self, def: &TableDef) -> Result<(), String> {
        match &self.shape {
            Shape::Text { index: name, project: projection, .. } => {
                projection.check(def)?;
                Self::check_index_kind(def, name, |kind| matches!(kind, IndexKind::Text { .. }))
            }
            Shape::Vector { index: name, vector, near, project: projection, within, .. } => {
                Self::check_vector_shape(name, vector, near, projection, within, def)
            }
            Shape::Spatial { index: name, project: projection, .. } => {
                projection.check(def)?;
                Self::check_index_kind(def, name, |kind| matches!(kind, IndexKind::Spatial { .. }))?;
                SpatialProbe::new(def, self)?;
                Ok(())
            }
            _ => Ok(()),
        }
    }

    fn check_ranked_or_composed(&self, def: &TableDef) -> Result<(), String> {
        match &self.shape {
            Shape::Fuse { .. } => self.check_fuse(),
            Shape::SpatialJoin { project: projection, .. } => projection.check(def),
            Shape::NearestJoin { .. } => Ok(()),
            _ => self.check_ranked_shape(def),
        }
    }

    fn check_bounds_or_expiry(&self, def: &TableDef) -> Result<(), String> {
        match &self.shape {
            Shape::StrictScan { cells, project: projection, .. } => {
                if !query_step::strict_scan_cells_valid(cells.start, cells.end_wide()) {
                    return Err(Refusal::StrictScan.text().into());
                }
                projection.check(def)
            }
            Shape::EmptyRange { index, lower, upper, .. } => Self::check_empty_range(index, lower, upper, def),
            Shape::FirstExpiry { after, through } => {
                if !query_step::first_expiry_interval_valid(*after, *through) {
                    return Err("A first expiry requires an interval that ends after it starts".into());
                }
                Ok(())
            }
            _ => self.check_ranked_or_composed(def),
        }
    }

    fn check_summary_or_scan(&self, def: &TableDef) -> Result<(), String> {
        match &self.shape {
            Shape::LiveMin { index, column } => match def.index(index).map(|index| &index.kind) {
                Some(IndexKind::Ordered { columns }) if columns.contains(column) => Ok(()),
                _ => Err("A live minimum names a column of an ordered index".into()),
            },
            Shape::Aggregate { group_by, measures } | Shape::CompleteGroups { group_by, measures } => {
                Self::check_aggregate_shape(group_by, measures, def)
            }
            Shape::Total { index: name, group, frame: _ } => self.check_total_shape(name, group, def),
            _ => self.check_bounds_or_expiry(def),
        }
    }

    /// Checks the query against its table's definition.
    pub fn check(&self, def: &TableDef) -> Result<(), String> {
        if let Some(refusal) = premise::refused(self.asked(def)) { return Err(refusal.text().into()); }
        self.predicate.check_read(def)?;
        // Every other operator opens the places of its rows, and it would go over those that the reader may not see.
        if self.predicates().any(Predicate::is_cleared) && crate::read::query_posting(self).is_none() {
            return Err("A cleared selection is read by the entries of its unit or span: as unit rows, a count or an aggregate".into());
        }
        self.staged.check(&self.predicate, def)?;
        match &self.shape {
            Shape::InstantSeries { ids, prefix, limit, .. } => self.check_instant_series(ids, prefix, *limit),
            Shape::Describe | Shape::Count | Shape::CompleteCount | Shape::CountContributors(_) => Ok(()),
            Shape::Rows { project: projection, order, after, .. } => {
                Self::check_row_projection(projection, def)?;
                check_order(order, def)?;
                self.check_position(order, after.as_ref(), Author::Request, def)
            }
            Shape::UnitRows { project: projection, after, .. } => self.check_unit_rows(projection, after.as_ref(), def),
            Shape::PrimaryRows { project: projection, after, .. } => {
                Self::check_row_projection(projection, def)?;
                crate::read::check_primary_cursor(&self.predicate, after.as_ref(), def.valid_time())
            }
            _ => self.check_summary_or_scan(def),
        }
    }

    pub(crate) fn spatial_ranking(&self, cut: TimedCut, limit: u32) -> rtdb_value::error::Result<[u8; 32]> {
        let Shape::Spatial { index, area, project, .. } = &self.shape else { return Err(other_shape()) };
        Ok(self.ranked_digest(cut, project, limit, (2u8, index, area)))
    }

    pub fn spatial_window<R: Clone>(&self, cut: TimedCut, generation: [u8; 32]) -> rtdb_value::error::Result<RankedWindow<'_, R>> {
        let Shape::Spatial { project, limit, after, .. } = &self.shape else { return Err(other_shape()) };
        let ranking = self.spatial_ranking(cut, *limit)?;
        RankedWindow::new(RankOrder::Spatial, cut.basis, generation, ranking, after.as_ref(), project, *limit, (&self.predicate).into())
    }

    pub(crate) fn spatial_replay_window(&self, cut: Cut) -> rtdb_value::error::Result<RankedWindow<'_, ()>> {
        let Shape::Spatial { project, limit, after, .. } = &self.shape else { return Err(other_shape()) };
        Ok(RankedWindow::replay(RankOrder::Spatial, cut, after.as_ref(), project, *limit, (&self.predicate).into(), self.predicate.valid))
    }

    pub fn text_window<R: Clone>(
        &self, cut: TimedCut, generation: [u8; 32], candidates: [u8; 32],
    ) -> rtdb_value::error::Result<RankedWindow<'_, R>> {
        let Shape::Text { index, query, project, limit, after } = &self.shape else { return Err(other_shape()) };
        let ranking = self.ranked_digest(cut, project, *limit, (0u8, index, query, candidates));
        RankedWindow::new(RankOrder::Descending, cut.basis, generation, ranking, after.as_ref(), project, *limit, (&self.predicate).into())
    }

    pub(crate) fn text_replay_window<R: Clone>(&self, cut: Cut) -> rtdb_value::error::Result<RankedWindow<'_, R>> {
        let Shape::Text { project, limit, after, .. } = &self.shape else { return Err(other_shape()) };
        Ok(RankedWindow::replay(RankOrder::Descending, cut, after.as_ref(), project, *limit, (&self.predicate).into(), self.predicate.valid))
    }

    fn ranked_digest(&self, cut: TimedCut, project: &Projection, limit: u32, probe: impl Serialize) -> [u8; 32] {
        // The probe can include every staged overlay of a fusion.
        let mut writer = crate::Sha256Writer::with_prefix(b"rtdb/ranked-cursor/v1\0");
        // The caller takes `project`, `limit` and `probe` from the shape, whose cursor holds this digest.
        let Self { predicate, shape: _, staged, section_after: _ } = self;
        writer.value(&(cut.basis, cut.system_time.0, predicate, staged, project, limit, probe));
        writer.finalize()
    }

    pub fn vector_rank<'q, R: Clone>(
        &'q self, def: &'q TableDef, cut: TimedCut, generation: [u8; 32],
    ) -> rtdb_value::error::Result<(VectorCandidates<'q>, VectorRanking<'q, R>)> {
        self.vector_rank_in(def, cut, Some(generation))
    }

    pub(crate) fn vector_replay_rank<'q, R: Clone>(
        &'q self, def: &'q TableDef, cut: TimedCut,
    ) -> rtdb_value::error::Result<(VectorCandidates<'q>, VectorRanking<'q, R>)> {
        self.vector_rank_in(def, cut, None)
    }

    fn vector_rank_in<'q, R: Clone>(
        &'q self, def: &'q TableDef, cut: TimedCut, generation: Option<[u8; 32]>,
    ) -> rtdb_value::error::Result<(VectorCandidates<'q>, VectorRanking<'q, R>)> {
        let Shape::Vector { index, vector, near, project, limit, after, within } = &self.shape else { return Err(other_shape()) };
        let Some(IndexKind::Vector { column, filter_fields, recall, .. }) = def.index(index).map(|index| &index.kind) else {
            return Err(rtdb_value::error::Anomaly::from_code(crate::errors::INVALID_PREDICATE, "The vector query has no declared index"));
        };
        let mode = Nearness::resolve(*near, *recall);
        let window = match generation {
            Some(generation) => {
                let cursor_layout = query_step::vector_cursor_layout(
                    def.valid_time(), matches!(self.predicate.valid, crate::filter::ValidSelect::At(_)),
                );
                let ranking = self.ranked_digest(cut, project, *limit, (cursor_layout, index, vector, mode, within));
                RankedWindow::new(RankOrder::Ascending, cut.basis, generation, ranking, after.as_ref(), project, *limit, (&self.predicate).into())?
            }
            None => RankedWindow::replay(RankOrder::Ascending, cut.basis, after.as_ref(), project, *limit, (&self.predicate).into(), self.predicate.valid),
        };
        let candidates = VectorCandidates::new(&self.predicate, filter_fields, cut.system_time.0, vector.len(), &self.staged);
        Ok((candidates, VectorRanking {
            column, probe: rtdb_index::router::CosineProbe::new(vector), predicate: &self.predicate, mode, window, examined: 0, within: *within, beyond: 0,
            budget: if mode.requires_exact() { vector::VectorBudget::Exact } else { vector::VectorBudget::Flat },
        }))
    }
}

/// The live multiplicity of one admitted prefix: positive and, with every
/// other live count of the read, totalling below 2^63. A fresh fold reads
/// a snapshot, so it never sees a retraction or a net-zero group; signed
/// changes belong to [`crate::maintained::Groups`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LiveRows(i64);

impl LiveRows {
    pub const ONE: Self = Self(1);

    pub fn new(rows: i64) -> Option<Self> {
        query_step::live_rows_positive(rows).then_some(Self(rows))
    }

    pub fn get(self) -> i64 {
        self.0
    }
}

/// Group measurements can fold either covered index values or resolved row values. Every group, extremum and floating
/// sum is charged before it is held, through to the finished [`Group`]. A refused fold answers nothing.
pub struct AggregateFold<'a> {
    keys: &'a [String],
    measures: &'a [Measure],
    empty: Vec<MeasureFold>,
    groups: OpenGroups,
}

impl<'a> AggregateFold<'a> {
    pub fn new(keys: &'a [String], measures: &'a [Measure]) -> Self {
        let empty: Vec<_> = measures.iter().map(MeasureFold::start).collect();
        // The empty key's one group is bounded by the query's measures alone.
        let groups = if keys.is_empty() {
            BTreeMap::from([(tuple_expr::whole_key(), OpenGroup::new(&empty))])
        } else {
            BTreeMap::new()
        };
        Self { keys, measures, empty, groups }
    }

    pub fn push(&mut self, row: &Row, budget: &mut impl Admission) -> error::Result<()> {
        self.push_repeated(&row.columns, LiveRows::ONE, budget)
    }

    /// Folds the live count of one admitted prefix whose aggregate inputs are constant.
    pub fn push_repeated(&mut self, fields: &BTreeMap<String, Value>, count: LiveRows, budget: &mut impl Admission) -> error::Result<()> {
        let key = self.keys.iter().map(|column| fields.get(column).unwrap_or(&NULL));
        let group = admit_group(&mut self.groups, key, &self.empty, usize::MAX, budget)?.ok_or_else(crate::workspace::exhausted)?;
        Self::push_measures(self.measures, group, fields, count, budget)
    }

    fn push_measures(
        measures: &[Measure], group: &mut [MeasureFold], fields: &BTreeMap<String, Value>, count: LiveRows,
        budget: &mut impl Admission,
    ) -> error::Result<()> {
        for (measure, fold) in measures.iter().zip(group) {
            let value = match measure {
                Measure::Count => None,
                Measure::Sum(field) | Measure::Min(field) | Measure::Max(field) => fields.get(field).filter(|value| !value.is_null()),
            };
            fold.push(value, count, budget)?;
        }
        Ok(())
    }

    fn same_section_keys(keys: &[String], left: &BTreeMap<String, Value>, right: &BTreeMap<String, Value>) -> bool {
        keys.iter().all(|key| {
            let l = left.get(key).unwrap_or(&NULL);
            let r = right.get(key).unwrap_or(&NULL);
            tuple_expr::compare_written(l, r).is_eq()
        })
    }

    /// One group lookup per consecutive key run, folding each live count with
    /// the same measure state as [`Self::push_repeated`], so batch boundaries
    /// and fragments cannot change an answer or its refusal.
    pub(crate) fn push_section(&mut self, rows: &[(&BTreeMap<String, Value>, LiveRows)], budget: &mut impl Admission) -> error::Result<()> {
        let keys = self.keys;
        for run in rows.chunk_by(|(fields, _), (next, _)| Self::same_section_keys(keys, fields, next)) {
            let [(first, _), ..] = run else { continue };
            let key = self.keys.iter().map(|name| first.get(name).unwrap_or(&NULL));
            let group = admit_group(&mut self.groups, key, &self.empty, usize::MAX, budget)?.ok_or_else(crate::workspace::exhausted)?;
            for (fields, count) in run {
                Self::push_measures(self.measures, group, fields, *count, budget)?;
            }
        }
        Ok(())
    }

    pub fn finish(self) -> Vec<Group> {
        tuple_expr::in_key_order(self.groups.into_iter().map(OpenGroup::shown).map(|(key, measures)| Group {
            key, measures: measures.into_iter().map(MeasureFold::finish).collect(),
        }).collect(), |group| &group.key)
    }

    /// An integer sum stays exact in its fragment and narrows only after merging.
    /// A floating sum's rounded value is never mergeable and the merger refuses it.
    pub fn finish_fragment(self) -> Vec<GroupFragment> {
        tuple_expr::in_key_order(self.groups.into_iter().map(OpenGroup::shown).map(|(key, measures)| GroupFragment {
            key,
            measures: measures.into_iter().map(MeasureFold::fragment).collect(),
        }).collect(), |group| &group.key)
    }
}

pub(crate) fn exact_sum(total: Total) -> Exact {
    match total {
        Total::Empty => Exact::Empty,
        Total::Integer(sum) => Exact::Integer(sum),
        Total::Float(sum) => Exact::Double(sum.to_bits()),
    }
}

/// A sum as every fresh read shows it.
pub(crate) fn fresh_sum(total: Total) -> Value {
    match shown_sum::fresh(exact_sum(total)) {
        Shown::Null => Value::Null,
        Shown::Integer(sum) => Value::Int64(sum),
        Shown::Double(bits) => Value::Float64(F64(f64::from_bits(bits))),
    }
}

static NULL: Value = Value::Null;

/// The bytes of one group beyond its key's values: its map entry, its accumulators, and the finished [`Group`] they
/// become, so finishing a fold charges nothing.
fn group_bytes(measures: usize) -> usize {
    query_w35_step::group_size(
        workspace::entry_bytes::<tuple_expr::GroupKey, OpenGroup>(), size_of::<Group>(), measures, size_of::<MeasureFold>() + size_of::<Value>(),
    )
}

/// A group while its rows are folded.
struct OpenGroup {
    /// The key as it is shown, once a row wrote it before the form that the map holds. Empty until then.
    written: Vec<Value>,
    measures: Vec<MeasureFold>,
}

type OpenGroups = BTreeMap<tuple_expr::GroupKey, OpenGroup>;

impl OpenGroup {
    fn new(empty: &[MeasureFold]) -> Self { Self { written: Vec::new(), measures: empty.to_vec() } }

    /// The key and the measures of an entry. In each column the key is the first by [`tuple_expr::compare_written`] that a row
    /// of the group holds.
    fn shown((key, group): (tuple_expr::GroupKey, Self)) -> (Vec<Value>, Vec<MeasureFold>) {
        (if group.written.is_empty() { key.into_parts().0 } else { group.written }, group.measures)
    }
}

fn update_occupied_group<'g, 'v>(
    mut entry: std::collections::btree_map::OccupiedEntry<'g, tuple_expr::GroupKey, OpenGroup>,
    key: impl Iterator<Item = &'v Value> + Clone,
    key_bytes: u64,
    shown_bytes: u64,
    budget: &mut impl Admission,
) -> &'g mut Vec<MeasureFold> {
    let first = |held: &Value, value: &Value| tuple_expr::is_written_before(value, held);
    let mut needs_written_copy = false;
    if !entry.get().written.is_empty() {
        for (held, value) in entry.get_mut().written.iter_mut().zip(key) {
            if first(held, value) { *held = value.clone(); }
        }
    } else if entry.key().held().iter().zip(key.clone()).any(|(held, value)| first(held, value)) {
        let written = entry.key().held().iter().zip(key)
            .map(|(held, value)| if first(held, value) { value.clone() } else { held.clone() }).collect();
        entry.get_mut().written = written;
        needs_written_copy = true;
    }
    budget.release(query_step::admit_group_release_bytes(key_bytes, shown_bytes, needs_written_copy));
    &mut entry.into_mut().measures
}

/// The group of `key`, admitted if it is new. `None` when a new group would be the `limit + 1`th: the count bound is
/// tested before the group's state is charged. The key is charged before it is copied, and returned when its group
/// already holds one, unless the group has to hold a second form of it to show. A refusal leaves the groups and the budget
/// as they were.
fn admit_group<'g, 'v>(
    groups: &'g mut OpenGroups, key: impl Iterator<Item = &'v Value> + Clone,
    empty: &[MeasureFold], limit: usize, budget: &mut impl Admission,
) -> error::Result<Option<&'g mut Vec<MeasureFold>>> {
    use std::collections::btree_map::Entry;

    let shown_bytes = key.clone().fold(0usize, |bytes, value| bytes.saturating_add(value.held_bytes())) as u64;
    let key_bytes = query_w35_step::key_charge(shown_bytes);
    budget.charge(key_bytes)?;
    let held = groups.len();
    let Some(name) = tuple_expr::group_key(key.clone().cloned().collect()) else {
        budget.release(key_bytes);
        return Err(crate::workspace::exhausted());
    };
    match groups.entry(name) {
        Entry::Occupied(entry) => Ok(Some(update_occupied_group(entry, key, key_bytes, shown_bytes, budget))),
        Entry::Vacant(_) if query_step::group_count_at_limit(held, limit) => {
            budget.release(key_bytes);
            Ok(None)
        }
        Entry::Vacant(entry) => {
            if let Err(refusal) = budget.charge(group_bytes(empty.len()) as u64) {
                budget.release(key_bytes);
                return Err(refusal);
            }
            Ok(Some(&mut entry.insert(OpenGroup::new(empty)).measures))
        }
    }
}

#[derive(Clone)]
enum MeasureFold {
    /// None once a checked addition overflowed.
    Count(Option<i64>),
    /// Non-null value count; increments only when the measured value is present.
    CountNonNull(Option<i64>),
    /// Distinct non-null value count by [`tuple_expr::distinct_bytes`], tracking the transient bytes charged to the
    /// request [`Admission`] budget.
    CountDistinct { seen: BTreeSet<Vec<u8>>, bytes: u64 },
    /// Integer and floating contributors share one exact state. See [`LinearSum`].
    Sum(LinearSum),
    /// Exact decimal sum at a uniform declared scale backed by 256-bit
    /// [`crate::maintained::DecimalAccumulator`] so order-dependent partial
    /// cancellations stay exact; finishes `Null` on overflow or empty.
    DecimalSum { acc: crate::maintained::DecimalAccumulator, overflow: bool },
    Min(Option<Value>),
    Max(Option<Value>),
}

/// One ordered prefix. Reading a peer group's result leaves the same
/// exact state live for the next group, including sums outside Int64.
pub struct RunningMeasure(MeasureFold);

impl RunningMeasure {
    pub fn new(measure: &Measure) -> Self { Self(MeasureFold::start(measure)) }

    pub fn count_non_null() -> Self { Self(MeasureFold::CountNonNull(Some(0))) }

    pub fn push(&mut self, value: &Value, budget: &mut impl Admission) -> error::Result<()> {
        self.0.push((!value.is_null()).then_some(value), LiveRows::ONE, budget)
    }

    pub fn current(&self) -> MeasureFragment { self.0.clone().fragment() }
}

impl MeasureFold {
    fn start(measure: &Measure) -> Self {
        match measure {
            Measure::Count => MeasureFold::Count(Some(0)),
            Measure::Sum(_) => MeasureFold::Sum(LinearSum::default()),
            Measure::Min(_) => MeasureFold::Min(None),
            Measure::Max(_) => MeasureFold::Max(None),
        }
    }

    fn fragment(self) -> MeasureFragment {
        match self {
            MeasureFold::Sum(sum) => match sum.total() {
                Total::Integer(sum) => MeasureFragment::IntegerSum(sum),
                _ => MeasureFragment::Value(MeasureFold::Sum(sum).finish()),
            },
            other => MeasureFragment::Value(other.finish()),
        }
    }

    fn decimal_sum(scale: u8) -> Self {
        Self::DecimalSum {
            acc: crate::maintained::DecimalAccumulator::new(scale),
            overflow: false,
        }
    }

    fn push_distinct(
        seen: &mut BTreeSet<Vec<u8>>, bytes: &mut u64, value: &Value, budget: &mut impl Admission,
    ) -> error::Result<()> {
        let entry_bytes = (workspace::entry_bytes::<Vec<u8>, ()>() + value.held_bytes()) as u64;
        budget.charge(entry_bytes)?;
        let Some(name) = tuple_expr::distinct_bytes(value) else {
            budget.release(entry_bytes);
            return Err(crate::workspace::exhausted());
        };
        if seen.insert(name) {
            *bytes = query_w35_step::distinct_charge(*bytes, entry_bytes);
        } else {
            budget.release(entry_bytes);
        }
        Ok(())
    }

    fn push_sum(sum: &mut LinearSum, value: &Value, count: i64, budget: &mut impl Admission) -> error::Result<()> {
        match value {
            Value::Int64(value) => sum.add_integer(*value, count),
            Value::Float64(value) => {
                if sum.retained_bytes() == 0 { budget.charge(size_of::<ExactSum>() as u64)?; }
                sum.add_float(value.0, count);
            }
            _ => {}
        }
        Ok(())
    }

    fn push_decimal(
        acc: &mut crate::maintained::DecimalAccumulator, overflow: &mut bool, value: &Value, count: i64,
    ) {
        if let Value::Decimal { scale, unscaled } = value && !*overflow && acc.change(*scale, *unscaled, count).is_err() {
            *overflow = true;
        }
    }

    fn push_present(&mut self, value: &Value, count: i64, budget: &mut impl Admission) -> error::Result<()> {
        match self {
            Self::CountNonNull(total) => *total = query_step::checked_count_add(*total, count),
            Self::CountDistinct { seen, bytes } => Self::push_distinct(seen, bytes, value, budget)?,
            Self::Sum(sum) => Self::push_sum(sum, value, count, budget)?,
            Self::DecimalSum { acc, overflow } => Self::push_decimal(acc, overflow, value, count),
            Self::Min(best) => take_extremum(best, value, true, budget)?,
            Self::Max(best) => take_extremum(best, value, false, budget)?,
            Self::Count(_) => {}
        }
        Ok(())
    }

    fn push(&mut self, value: Option<&Value>, count: LiveRows, budget: &mut impl Admission) -> error::Result<()> {
        let count = count.get();
        if let Self::Count(total) = self {
            *total = query_step::checked_count_add(*total, count);
            return Ok(());
        }
        if let Some(value) = value {
            self.push_present(value, count, budget)?;
        }
        Ok(())
    }

    fn finish(self) -> Value {
        match self {
            Self::Count(count) | Self::CountNonNull(count) => count.map_or(Value::Null, Value::Int64),
            Self::CountDistinct { seen, .. } => i64::try_from(seen.len()).map_or(Value::Null, Value::Int64),
            Self::Sum(sum) => fresh_sum(sum.total()),
            Self::DecimalSum { acc, overflow } => if overflow { Value::Null } else { acc.answer_value() },
            Self::Min(best) | Self::Max(best) => best.map_or(Value::Null, |v| v),
        }
    }

    /// Finish this accumulator and return any transient state bytes (such as a
    /// [`Self::CountDistinct`] set) to `budget`.
    fn finish_releasing(self, budget: &mut impl Admission) -> Value {
        match self {
            Self::CountDistinct { seen, bytes } => {
                let count = i64::try_from(seen.len()).map_or(Value::Null, Value::Int64);
                drop(seen);
                if query_step::transient_bytes_release_needed(bytes) {
                    budget.release(bytes);
                }
                count
            }
            other => other.finish(),
        }
    }

    /// Release transient accumulator bytes on early abort without finishing.
    fn release_transient(&mut self, budget: &mut impl Admission) {
        if let Self::CountDistinct { seen, bytes } = self {
            seen.clear();
            if query_step::transient_bytes_release_needed(*bytes) {
                budget.release(*bytes);
                *bytes = 0;
            }
        }
    }
}

/// Keep the canonical form of `value` if it beats the extremum so far. Both are held while the new one is copied.
fn take_extremum(best: &mut Option<Value>, value: &Value, minimum: bool, budget: &mut impl Admission) -> error::Result<()> {
    if !tuple_expr::takes_over(value, best.as_ref(), minimum).map_err(tuple_expr::NoOrder::into_anomaly)? { return Ok(()); }
    budget.charge(value.heap_bytes() as u64)?;
    if let Some(prior) = best.replace(value.clone().canonical()) { budget.release(prior.heap_bytes() as u64); }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::workspace::Workspace;
    use crate::{filter::{Column, Filter, ValidSelect}, model::{ColumnDef, IndexDef, TableName, ValidTime}};
    use rtdb_value::{coord::Cut, timestamp::Timestamp};

    fn def() -> TableDef {
        TableDef {
            table: TableName::new("app", "docs").unwrap(),
            columns: vec![
                ColumnDef { name: "n".into(), ty: ColumnType::Int64, nullable: true, backfill: None },
                ColumnDef { name: "body".into(), ty: ColumnType::Utf8, nullable: true, backfill: None },
            ],
            indexes: Vec::new(),
            valid_mode: false.into(),
            expires: false,
            place_by: None,
            domain: None,
            rewind_exempt: false,
        }
    }

    #[test]
    fn fusion_checks_columns_against_their_own_table() {
        let mut products = def();
        let mut sellers = def();
        sellers.table = TableName::new("app", "sellers").unwrap();
        products.columns.remove(0);
        sellers.columns.pop();
        let body = Projection::Columns(["body".into()].into());
        assert!(body.check(&products).is_ok());
        assert!(body.check(&sellers).is_err());
        let projects = Projection::fused_by_table([
            (&products.table, &body), (&sellers.table, &Projection::All),
            (&sellers.table, &Projection::Columns(["n".into()].into())),
        ]);
        assert_eq!(projects[&products.table], body);
        assert_eq!(projects[&sellers.table], Projection::All);
    }

    #[test]
    fn section_runs_match_scalar_weights_across_fragments_and_null_keys() {
        let shape = Shape::Aggregate {
            group_by: vec!["body".into()],
            measures: vec![Measure::Count, Measure::Sum("n".into()), Measure::Min("n".into()), Measure::Max("n".into())],
        };
        let Shape::Aggregate { group_by, measures } = &shape else { unreachable!() };
        let fields = |key, n| BTreeMap::from([("body".into(), key), ("n".into(), n)]);
        let a = fields(Value::Null, Value::Int64(i64::MAX));
        let b = fields(Value::Null, Value::Int64(1));
        let c = fields(Value::Utf8("empty".into()), Value::Null);
        let d = fields(Value::Null, Value::Int64(-1));
        let state = &mut Workspace::default();
        let mut scalar = AggregateFold::new(group_by, measures);
        let mut merger = AggregateMerger::new(&shape).unwrap();
        let w = |rows| LiveRows::new(rows).unwrap();
        for page in [vec![(&a, w(1)), (&b, w(2)), (&c, w(3)), (&c, w(4))], vec![(&d, w(2))]] {
            let mut section = AggregateFold::new(group_by, measures);
            section.push_section(&page, state).unwrap();
            for (fields, weight) in page { scalar.push_repeated(fields, weight, state).unwrap(); }
            assert!(merger.push_bounded(AggregateFragment::Groups(section.finish_fragment()), 2, state).unwrap());
        }
        assert_eq!(merger.finish(), MergedAggregate::Groups(scalar.finish()));
    }

    #[test]
    fn float_sums_are_exact_for_any_row_order_and_match_the_maintained_sum() {
        use crate::maintained::{Cell, Groups, Reduction};

        let (keys, measures) = (vec![], vec![Measure::Sum("x".into())]);
        let fields = |x: f64| BTreeMap::from([("x".to_string(), Value::Float64(F64(x)))]);
        // The fresh fold reads the live rows; the maintained state also sees
        // an inserted and retracted pair that nets to nothing.
        let inputs = [(1e16, 1), (1.0, 1), (-1e16, 1), (0.1, 3), (2.5, 2), (2.5, -2)];
        let mut seen = Vec::new();
        for rotation in 0..inputs.len() {
            let mut fold = AggregateFold::new(&keys, &measures);
            let mut maintained = Groups::<(), ()>::new(vec![Reduction::Sum]);
            let rotated = inputs.iter().cycle().skip(rotation).take(inputs.len());
            for &(x, weight) in rotated.clone().filter(|i| i.0 != 2.5) {
                fold.push_repeated(&fields(x), LiveRows::new(weight).unwrap(), &mut Workspace::default()).unwrap();
            }
            // Maintained multiplicities stay legal: insertions before retractions.
            for &(x, weight) in rotated.clone().filter(|i| i.1 > 0).chain(rotated.filter(|i| i.1 < 0)) {
                maintained.change((), &[Cell::Float(F64(x))], weight).unwrap();
            }
            let Value::Float64(F64(fresh)) = fold.finish()[0].measures[0] else { panic!("a float sum") };
            let mut published = None;
            maintained.finish(None, |_, cells, w| if w > 0 { published = Some(cells.to_vec()); }).unwrap();
            assert_eq!(published, Some(vec![Cell::Float(F64(fresh))]));
            seen.push(fresh.to_bits());
        }
        seen.dedup();
        assert_eq!(seen.len(), 1);
        // A sum over no contributor is null, not zero.
        assert_eq!(AggregateFold::new(&keys, &measures).finish()[0].measures, vec![Value::Null]);
    }

    #[test]
    fn integer_sums_answer_zero_for_cancelling_contributors_and_null_without_any() {
        let (keys, measures) = (vec![], vec![Measure::Sum("n".into())]);
        let n = |n| BTreeMap::from([("n".to_string(), Value::Int64(n))]);
        let mut fold = AggregateFold::new(&keys, &measures);
        let state = &mut Workspace::default();
        fold.push_repeated(&n(5), LiveRows::ONE, state).unwrap();
        fold.push_repeated(&n(-5), LiveRows::ONE, state).unwrap();
        assert_eq!(fold.finish()[0].measures, vec![Value::Int64(0)]);
        assert_eq!(AggregateFold::new(&keys, &measures).finish()[0].measures, vec![Value::Null]);
        // A section batch keeps signed intermediates exact and narrows once.
        let mut section = AggregateFold::new(&keys, &measures);
        let two = LiveRows::new(2).unwrap();
        section.push_section(&[(&n(i64::MAX), two), (&n(i64::MIN), two)], state).unwrap();
        assert_eq!(section.finish()[0].measures, vec![Value::Int64(-2)]);
    }

    /// 1,024 and 1,025 small groups take one path, and state follows bytes, not counts.
    #[test]
    fn group_state_is_charged_by_bytes_before_it_is_held() {
        let (keys, measures) = (vec!["body".to_string()], vec![Measure::Count]);
        let fields = |key: String| BTreeMap::from([("body".to_string(), Value::Utf8(key))]);
        let held = |groups: usize| {
            let (mut fold, mut state) = (AggregateFold::new(&keys, &measures), Workspace::default());
            for at in 0..groups { fold.push_repeated(&fields(format!("{at:04}")), LiveRows::ONE, &mut state).unwrap(); }
            let held = state.charged();
            // Another row of a held group keeps nothing.
            fold.push_repeated(&fields("0000".into()), LiveRows::ONE, &mut state).unwrap();
            assert_eq!(state.charged(), held);
            assert_eq!(fold.finish().len(), groups);
            held
        };
        assert_eq!(held(1025) - held(1024), held(1));

        // A key past the budget refuses with nothing added.
        let mut state = Workspace::new(64 << 10);
        let mut fold = AggregateFold::new(&keys, &measures);
        fold.push_repeated(&fields("a".into()), LiveRows::ONE, &mut state).unwrap();
        let before = state.charged();
        assert!(fold.push_repeated(&fields("b".repeat(64 << 10)), LiveRows::ONE, &mut state).is_err());
        assert_eq!((state.charged(), state.peak(), fold.finish().len()), (before, before, 1));
    }

    #[test]
    fn extrema_and_floating_sums_are_charged_as_they_grow_and_shrink() {
        let (keys, measures) = (vec![], vec![Measure::Min("body".into()), Measure::Sum("x".into())]);
        let body = |text: String| BTreeMap::from([("body".to_string(), Value::Utf8(text))]);
        let x = BTreeMap::from([("x".to_string(), Value::Float64(F64(0.5)))]);
        let mut state = Workspace::default();
        let mut fold = AggregateFold::new(&keys, &measures);
        let mut push = |fields: &BTreeMap<String, Value>| {
            let before = state.charged();
            fold.push_repeated(fields, LiveRows::ONE, &mut state).unwrap();
            state.charged() as i64 - before as i64
        };
        assert_eq!(push(&body("b".repeat(4096))), 4096);
        assert_eq!(push(&body("c".repeat(8192))), 0);
        assert_eq!(push(&body("a".into())), 1 - 4096);
        assert_eq!(push(&x), size_of::<ExactSum>() as i64);
        assert_eq!(push(&x), 0);
    }

    fn row(id: &[u8], place: &[u8], n: i64, body: &str) -> (Row, ()) {
        (Row {
            id: id.to_vec(), place: place.to_vec(), units: BTreeSet::new(), valid: ValidTime::ALWAYS, expires: None,
            columns: BTreeMap::from([("n".into(), Value::Int64(n)), ("body".into(), Value::Utf8(body.into()))]),
        }, ())
    }

    fn query(shape: Shape) -> Query {
        Query {
            predicate: Predicate { table: def().table, places: BTreeSet::from([b"p".to_vec()]), families: BTreeSet::new(), valid: ValidSelect::All, filter: None },
            shape,
            staged: Staged::default(),
            section_after: None,
        }
    }

    #[test]
    fn a_truncated_page_resumes_at_its_last_row_and_skips_other_places() {
        let rows = vec![row(b"a", b"p", 3, ""), row(b"b", b"p", 1, ""), row(b"c", b"q", 2, ""), row(b"d", b"p", 2, "")];
        let order = vec![OrderKey { column: Column::Field("n".into()), descending: false }];
        let read = query(Shape::Rows { project: Projection::All, order: order.clone(), limit: 2, after: None });
        let Answer::Rows { rows: page, resume } = crate::read::row_answer(&read, &def(), read.predicate.spans_places(), rows.iter().map(|(row, extra)| (row, extra)), &mut Workspace::default()).unwrap() else { panic!("rows") };
        assert_eq!(page.iter().map(|(row, _)| row.id.clone()).collect::<Vec<_>>(), vec![b"b".to_vec(), b"d".to_vec()]);
        assert_eq!(resume, Some(Keyset(vec![Value::Int64(2), Value::Id(b"d".to_vec())])));
    }

    #[test]
    fn a_page_resumes_after_a_row_key_in_storage_order_alone() {
        let key = || Value::Binary(rtdb_value::place::row_key(b"p", b"a"));
        let id = || Value::Id(b"a".to_vec());
        let by = |column| vec![OrderKey { column, descending: false }];
        let n = || by(Column::Field("n".into()));
        let check = |places: &[&[u8]], order: Vec<OrderKey>, after| {
            let mut read = query(Shape::Rows { project: Projection::All, order, limit: 2, after: Some(Keyset(after)) });
            read.predicate.places = places.iter().map(|place| place.to_vec()).collect();
            read.check(&def())
        };
        let (one, two): ([&[u8]; 1], [&[u8]; 2]) = ([b"p"], [b"p", b"q"]);
        assert_eq!(check(&one, vec![], vec![key()]), Ok(()));
        assert_eq!(check(&one, by(Column::Id), vec![key()]), Ok(()));
        assert!(check(&one, vec![], vec![Value::Binary(vec![1])]).is_err(), "bytes that are no row key");
        assert!(check(&one, vec![], vec![id()]).is_err());
        assert!(check(&one, n(), vec![key()]).is_err(), "a row key under another order");
        assert_eq!(check(&two, vec![], vec![id(), Value::Binary(b"q".to_vec())]), Ok(()));
        assert_eq!(check(&two, vec![], vec![key()]).unwrap_err(), "The operand for column _id must be Id, and it is Binary");
        for value in [Value::Int64(1), Value::Null] {
            assert_eq!(check(&one, n(), vec![value, id()]), Ok(()));
        }
        assert_eq!(check(&one, n(), vec![key(), id()]).unwrap_err(), "The operand for column n must be Int64, and it is Binary");
    }

    #[test]
    fn a_returned_position_names_every_tie_and_would_be_taken_again() {
        let n = || Value::Int64(1);
        let id = || Value::Id(b"a".to_vec());
        let at = |place: &[u8]| Value::Binary(place.to_vec());
        let read = |after| {
            let order = vec![OrderKey { column: Column::Field("n".into()), descending: false }];
            let mut read = query(Shape::Rows { project: Projection::All, order, limit: 2, after });
            read.predicate.places = [b"p".to_vec(), b"q".to_vec()].into();
            read
        };
        for (returned, goes_on, asked) in [
            (vec![n(), id(), at(b"q")], true, true),
            // A request may pass over all places of one id, but no page ends that way.
            (vec![n(), id()], false, true),
            (vec![n(), id(), at(b"r")], false, false),
            (vec![at(b"q"), id(), at(b"q")], false, false),
            (vec![n(), at(b"q"), at(b"q")], false, false),
        ] {
            let returned = Keyset(returned);
            assert_eq!(read(None).check_row_page(&def(), Some(&returned)).is_ok(), goes_on, "{returned:?}");
            assert_eq!(read(Some(returned.clone())).check(&def()).is_ok(), asked, "{returned:?}");
        }
    }

    #[test]
    fn an_integer_sum_that_overflows_answers_null() {
        let rows = vec![row(b"a", b"p", i64::MAX, ""), row(b"b", b"p", 1, "")];
        let read = query(Shape::Aggregate { group_by: Vec::new(), measures: vec![Measure::Count, Measure::Sum("n".into())] });
        assert_eq!(crate::read::row_answer(&read, &def(), read.predicate.spans_places(), rows.iter().map(|(row, extra)| (row, extra)), &mut Workspace::default()).unwrap(), Answer::Groups(vec![Group { key: Vec::new(), measures: vec![Value::Int64(2), Value::Null] }]));
    }

    #[test]
    fn an_integer_sum_converts_only_after_all_values_contribute() {
        let rows = vec![row(b"a", b"p", i64::MAX, ""), row(b"b", b"p", 1, ""), row(b"c", b"p", -1, "")];
        let read = query(Shape::Aggregate { group_by: Vec::new(), measures: vec![Measure::Sum("n".into())] });
        assert_eq!(crate::read::row_answer(&read, &def(), read.predicate.spans_places(), rows.iter().map(|(row, extra)| (row, extra)), &mut Workspace::default()).unwrap(), Answer::Groups(vec![
            Group { key: Vec::new(), measures: vec![Value::Int64(i64::MAX)] },
        ]));
    }

    #[test]
    fn a_floating_sum_folds_each_live_slice_in_row_key_order() {
        let mut def = def();
        def.columns[0].ty = ColumnType::Float64;
        let make = |id: &[u8], from, value| {
            let (mut row, extra) = row(id, b"p", 0, "");
            row.valid = ValidTime::new(from, Some(from + 1)).unwrap();
            row.columns.insert("n".into(), value);
            (row, extra)
        };
        let float = |value| Value::Float64(F64(value));
        let rows = [make(b"b", 0, float(1.0)), make(b"a", 1, float(-1e16)), make(b"a", 0, float(1e16)), make(b"c", 0, Value::Null)];
        let read = query(Shape::Aggregate { group_by: Vec::new(), measures: vec![Measure::Sum("n".into())] });
        let expected = Answer::Groups(vec![Group { key: Vec::new(), measures: vec![float(1.0)] }]);
        assert_eq!(crate::read::row_answer(&read, &def, read.predicate.spans_places(), rows.iter().map(|(row, extra)| (row, extra)), &mut Workspace::default()).unwrap(), expected);
        assert_eq!(crate::read::row_answer(&read, &def, read.predicate.spans_places(), rows.iter().rev().map(|(row, extra)| (row, extra)), &mut Workspace::default()).unwrap(), expected);
        assert_eq!(crate::read::row_answer(&read, &def, read.predicate.spans_places(), std::iter::once((&rows[3].0, &rows[3].1)), &mut Workspace::default()).unwrap(),
            Answer::Groups(vec![Group { key: Vec::new(), measures: vec![Value::Null] }]));
    }

    fn cut(position: u64) -> TimedCut {
        TimedCut { basis: Cut::new([1; 16], position), system_time: Timestamp(10) }
    }

    fn vector_def() -> TableDef {
        let mut def = def();
        def.columns.push(ColumnDef { name: "v".into(), ty: ColumnType::Vector { dims: 2 }, nullable: true, backfill: None });
        def.indexes.push(IndexDef { name: "by_v".into(), kind: IndexKind::Vector { column: "v".into(), filter_fields: Vec::new(), recall: None, model: None, router: rtdb_index::projection::RouterScheme::LearnedPerPlace } });
        def
    }

    fn vector_row(id: &[u8], place: &[u8], vector: [f32; 2]) -> (Row, ()) {
        let (mut row, extra) = row(id, place, 0, "");
        row.columns.insert("v".into(), Value::Vector(vector.map(F32).to_vec()));
        (row, extra)
    }

    fn vector_query(near: Option<Nearness>) -> Query {
        let mut read = query(Shape::Vector {
            index: "by_v".into(), vector: vec![F32(1.0), F32(0.0)], near, project: Projection::All, limit: 1, after: None,
            within: None,
        });
        read.predicate.places.insert(b"q".to_vec());
        read
    }

    #[test]
    fn vector_second_pass_skips_empty_places_only_after_ordered_admission() {
        use rtdb_index::{
            projection::{VersionId, vector_cell_prefix},
            ranked_sections::RankedSectionsAtPlace,
            section::{EraseMask, IndexRead, Section, Sign, SignedEntry, Summary, ValidSlice},
        };
        use rtdb_value::index_key::ordered_bytes;

        let posting = |place: u8| {
            let version = VersionId { iid: [place; 16], system_from: 1, version: 1, ordinal: 0 };
            let mut key = vector_cell_prefix(&[place], 0, &[]);
            ordered_bytes(b"id", &mut key);
            version.encode(&mut key);
            ValidSlice { from: 1, to: 20 }.append(&mut key);
            let mut payload = vec![0];
            payload.extend(20_i64.to_be_bytes());
            SignedEntry { key, version, at: 1, time: 1, sign: Sign::Plus, payload, summary: Summary::default() }
        };
        let mut corrupt = posting(b'z');
        corrupt.payload.remove(0);
        let held = [Section::new(vec![posting(b'p'), posting(b'q'), posting(b'r'), corrupt])];
        let mask = EraseMask::new([posting(b'q').version]);
        let sections = IndexRead::new(&held, 7, &mask);
        let read = vector_query(Some(Nearness::Exact));
        let definition = vector_def();
        let (plan, _) = read.vector_rank::<()>(&definition, cut(7), [3; 32]).unwrap();
        let mut sources: Vec<_> = [b"a", b"p", b"q", b"r"].into_iter().map(|place| RankedSectionsAtPlace {
            place, sections,
        }).collect();
        let keys = |sources: &[RankedSectionsAtPlace<'_>]| sources.iter()
            .flat_map(|source| plan.score(source)).map(|hit| hit.unwrap().key).collect::<Vec<_>>();
        let expected = keys(&sources);
        plan.retain_scoring_sources(&mut sources).unwrap();
        assert_eq!(sources.iter().map(|source| source.place[0]).collect::<Vec<_>>(), b"pr");
        assert_eq!(keys(&sources), expected);
        let rebuilt = [Section::new(vec![posting(b'q'), posting(b'p'), posting(b'r')])];
        let changed = EraseMask::new([posting(b'p').version, posting(b'q').version]);
        let mut replacement: Vec<_> = [b"a", b"p", b"q", b"r"].into_iter().map(|place| RankedSectionsAtPlace {
            place, sections: IndexRead::new(&rebuilt, 7, &changed),
        }).collect();
        plan.retain_scoring_sources(&mut replacement).unwrap();
        assert_eq!(replacement.iter().map(|source| source.place[0]).collect::<Vec<_>>(), b"r");
        assert_eq!(keys(&replacement), expected[1..]);
        assert_eq!(keys(&sources), expected);
        sources.push(RankedSectionsAtPlace { place: b"z", sections });
        assert!(plan.retain_scoring_sources(&mut sources).is_err());
    }

    #[test]
    fn a_total_refuses_the_group_of_a_nan_and_keeps_the_zeros_apart() {
        let mut def = def();
        def.columns.push(ColumnDef { name: "f".into(), ty: ColumnType::Float64, nullable: true, backfill: None });
        def.indexes = vec![IndexDef { name: "by_f".into(), kind: IndexKind::Total {
            group_by: vec!["f".into()], sums: vec!["n".into()], keeps_erased: false,
            overflow: Default::default(), on_expire: Default::default(), bound: None,
        } }];
        let float = |value| Value::Float64(crate::model::F64(value));
        let group = |value: &Value| crate::index_projection::total_group_range(b"p", std::slice::from_ref(value)).unwrap();
        let check = |value| query(Shape::Total { index: "by_f".into(), group: vec![value], frame: None }).check(&def);
        let nans = [f64::NAN, -f64::NAN, f64::from_bits(f64::NAN.to_bits() | 1)].map(float);
        for value in &nans {
            assert_eq!(*value, nans[0]);
            assert!(check(value.clone()).is_err());
        }
        assert_ne!(group(&nans[0]), group(&nans[1]), "equal values at two addresses");
        for value in [float(0.0), float(-0.0), float(f64::INFINITY), Value::Null] { assert_eq!(check(value), Ok(())); }
        assert_ne!(float(0.0), float(-0.0));
        assert_ne!(group(&float(0.0)), group(&float(-0.0)));
    }

    #[test]
    fn section_positions_cannot_cross_operators() {
        let cursor = SectionCursor {
            cut: cut(7).basis, context: [1; 32],
            position: SectionPosition::Aggregate { next: b"n".to_vec() },
        };
        let mut grouped = query(Shape::Aggregate { group_by: vec!["n".into()], measures: vec![Measure::Count] });
        grouped.section_after = Some(cursor.clone());
        assert!(grouped.check(&def()).is_ok());
        let mut vector = vector_query(Some(Nearness::Exact));
        vector.section_after = Some(cursor);
        assert!(vector.check(&vector_def()).is_err());
        grouped.section_after.as_mut().unwrap().position = SectionPosition::Rows {
            suffix: vec![1], place: b"p".to_vec(),
        };
        assert!(grouped.check(&def()).is_err());
    }

    fn vector_page(
        read: &Query, visible: &[(Row, ())], staged: &[(Row, ())],
    ) -> rtdb_value::error::Result<(RankedPage<(Row, ())>, VectorServed)> {
        let def = vector_def();
        read.check(&def).unwrap();
        let (_, mut ranking) = read.vector_rank(&def, cut(7), [3; 32]).unwrap();
        for (row, extra) in visible.iter().chain(staged) {
            ranking.add(row, extra, None, &mut Workspace::unlimited())?;
        }
        let Answer::Nearest { page, served } = ranking.finish().unwrap() else { panic!("expected nearest answer") };
        Ok((page, served))
    }

    #[test]
    fn exact_probe_checks_rounding_mode_dimensions_and_the_closed_zero_boundary() {
        use crate::maintained::{VectorLegSpec, VectorRowState, exact_vector_state};

        let rounded = narrow_vector(&[1.0 + f64::EPSILON, f64::MIN_POSITIVE], 2).unwrap();
        assert_eq!(rounded, [1.0, 0.0]);
        assert!(narrow_vector(&[f64::MAX], 1).is_err());
        assert!(narrow_vector(&[1.0], 2).is_err());
        assert!(checked_within(Some(f64::NAN)).is_err());
        assert!(checked_within(Some(2.1)).is_err());
        assert_eq!(checked_within(Some(2.0)), Ok(Some(F64(2.0))));
        let mode = Nearness::Approximate { recall: F64(1.0) };
        let mut read = with_ceiling(vector_query(Some(mode)), -0.0, 1);
        let Shape::Vector { vector, .. } = &mut read.shape else { unreachable!() };
        *vector = rounded.iter().copied().map(F32).collect();
        let leg = VectorLegSpec::from_query(read.clone(), "v", 2, true).unwrap();
        assert!(VectorLegSpec::from_query(read.clone(), "v", 3, true).is_err());
        let visible = [vector_row(b"same", b"p", [1.0, 0.0])];
        let (page, report) = vector_page(&read, &visible, &[]).unwrap();
        assert_eq!(page.rows.len(), 1);
        assert_eq!(report.beyond, 0);
        assert_eq!(exact_vector_state(&visible[0].0, "v", &rounded, leg.within, |_| true),
            Ok(VectorRowState::Candidate(page.rows[0].1)));
        for near in [None, Some(Nearness::Approximate { recall: F64(0.9) })] {
            let read = vector_query(near);
            assert!(read.check(&vector_def()).is_ok());
            assert!(VectorLegSpec::from_query(read, "v", 2, true).is_err());
        }
        let Shape::Vector { vector, .. } = &mut read.shape else { unreachable!() };
        vector.fill(F32(0.0));
        assert!(read.check(&vector_def()).is_err());
        assert!(VectorLegSpec::from_query(read, "v", 2, true).is_err());
    }

    #[test]
    fn vector_snapshot_seed_promotion_and_refill_agree_across_a_full_page_of_ties() {
        use crate::maintained::{
            ExactVectorCounter, RankedChangeEvent, RankedChangePage, RankedCommitGroup, RankedEntry,
            RankedIndexVersion, RankedProjection, RankedSeedPage, RankedSeedSession, RankedSeedStep,
            RankedSnapshot, RankedStateSpec, RankedStateStep, VectorLegSpec,
        };
        use crate::read::AdapterOrigin;

        let mut read = with_ceiling(vector_query(Some(Nearness::Exact)), 1.0, 127);
        let Shape::Vector { project, .. } = &mut read.shape else { unreachable!() };
        let projection = RankedProjection::columns(["body".into()].into());
        *project = projection.output.clone();
        let spec = RankedStateSpec::Vector {
            leg: VectorLegSpec::from_query(read.clone(), "v", 2, true).unwrap(),
            limit: 127, lookahead: 2, projection,
        };
        let rows: Vec<_> = (0u16..132).map(|i| {
            let place = if i % 2 == 0 { b"p" } else { b"q" };
            let row = vector_row(&(i / 2).to_be_bytes(), place, [0.0, 1.0]).0;
            (row, AdapterOrigin::Committed { database: None, position: u64::from(i) + 1 })
        }).collect();
        let def = vector_def();
        let page = |query: &Query, deleted: usize| {
            query.check(&def).unwrap();
            let (_, mut ranking) = query.vector_rank(&def, cut(200 + deleted as u64), [3; 32]).unwrap();
            for (row, origin) in rows[deleted..].iter().rev() {
                ranking.add(row, origin, None, &mut Workspace::unlimited()).unwrap();
            }
            let meta = RankedPageMeta {
                index_version: RankedIndexVersion {
                    table_generation: 1, projection_identity: [3; 32], router_generation: None,
                },
                text_served: None,
            };
            let Answer::Nearest { page, served } = ranking.finish_bounded(None, Some(meta), 0).unwrap()
                else { panic!() };
            (page, served)
        };
        let fresh = |deleted| {
            let (page, served) = page(&read, deleted);
            RankedSnapshot::Vector {
                truncated: page.resume.is_some(),
                entries: page.rows.into_iter().map(|((row, origin), score)| (RankedEntry { row, origin }, score)).collect(),
                served: ExactVectorCounter::new(served.examined, served.beyond, Some(F64(1.0))),
            }
        };
        let seed = |deleted| {
            let mut session = RankedSeedSession::new(spec.clone(), 1 << 22).unwrap();
            let mut pages = 0;
            while let RankedSeedStep::Read { leg_index, query, .. } = session.next_step() {
                let (page, served) = page(&query, deleted);
                let input = RankedSeedPage::from(page);
                session.ranked_growth_bytes(leg_index, &input).unwrap();
                session.ingest_ranked_page(leg_index, input, Some(served)).unwrap();
                pages += 1;
            }
            assert_eq!(pages, 2);
            session.finish().unwrap()
        };
        let mut state = seed(0);
        assert_eq!(state.snapshot_answer(), fresh(0));
        let delete = |row: &Row| RankedChangePage {
            restored: false,
            groups: vec![RankedCommitGroup {
                erasure_clear: true,
                events: vec![RankedChangeEvent::Delete {
                    table: def.table.clone(), id: row.id.clone(), place: row.place.clone(), before: vec![row.clone()],
                }],
            }],
        };
        assert!(matches!(state.step_page(&delete(&rows[0].0)), RankedStateStep::Changed { .. }));
        assert_eq!(state.snapshot_answer(), fresh(1));
        assert!(matches!(state.step_page(&delete(&rows[1].0)), RankedStateStep::NeedsRefill(_)));
        assert_eq!(seed(2).snapshot_answer(), fresh(2));
    }

    #[test]
    fn typed_vector_ranking_preserves_cosine_distances() {
        let mut query = vector_query(Some(Nearness::Exact));
        let Shape::Vector { limit, .. } = &mut query.shape else { unreachable!() };
        *limit = 3;
        let candidates = [
            vector_row(b"opposite", b"q", [-2.0, 0.0]),
            vector_row(b"orthogonal", b"q", [0.0, 3.0]),
            vector_row(b"aligned", b"q", [2.0, 0.0]),
        ];
        let (page, served) = vector_page(&query, &candidates, &[]).unwrap();
        let scores: Vec<_> = page.rows.iter().map(|((row, ()), score)| (row.id.as_slice(), score.0)).collect();
        assert_eq!(scores, [(b"aligned".as_slice(), 0.0), (b"orthogonal".as_slice(), 1.0), (b"opposite".as_slice(), 2.0)]);
        assert!(served.exact);
    }

    #[test]
    fn exact_vector_eligibility_precedes_distance_ties_and_recall_cannot_hide_a_nearer_row() {
        let mut read = vector_query(Some(Nearness::Exact));
        read.predicate.filter = Some(Filter::Compare {
            column: Column::Id, op: crate::filter::Compare::Ne, value: Value::Id(b"hidden".to_vec()),
        });
        let rows = [
            vector_row(b"hidden", b"p", [1.0, 0.0]),
            vector_row(b"z", b"p", [0.0, 1.0]),
            vector_row(b"a", b"q", [0.0, 2.0]),
        ];
        let (page, served) = vector_page(&read, &rows, &[]).unwrap();
        assert_eq!(page.rows[0].0.0.id, b"a");
        assert_eq!(served.examined, 2);
        let nearest = vector_row(b"new", b"q", [1.0, 0.0]);
        let (page, _) = vector_page(&read, &rows, &[nearest]).unwrap();
        assert_eq!(page.rows[0].0.0.id, b"new");

        let approximate = vector_query(Some(Nearness::Approximate { recall: F64(0.5) }));
        let def = vector_def();
        let (_, ranking) = approximate.vector_rank(&def, cut(7), [3; 32]).unwrap();
        let mut ranking = ranking.calibrated();
        ranking.add(&rows[1].0, &(), None, &mut Workspace::unlimited()).unwrap();
        for bound in [0.0, 1.0] { assert!(!ranking.certifies_page(bound)); }
        assert!(ranking.finish_calibrated(Some(0.0)).is_err());
    }

    #[test]
    fn exact_vector_ranks_past_4096_candidates_and_resumes_ties_by_place() {
        let mut visible: Vec<_> = (0u16..5000).map(|id| vector_row(&id.to_be_bytes(), b"p", [-1.0, 0.0])).collect();
        visible.push(vector_row(b"a", b"q", [1.0, 0.0]));
        visible.push(vector_row(b"a", b"p", [1.0, 0.0]));
        let mut read = vector_query(Some(Nearness::Exact));
        let (first, served) = vector_page(&read, &visible, &[]).unwrap();
        assert_eq!(served, VectorServed { route: crate::query::VectorRoute::Unknown, mode: Nearness::Exact, exact: true, bound: F64(2.0), examined: 5002, beyond: 0, after_approximate: false });
        assert_eq!(first.rows[0].0.0.place.as_slice(), b"p");
        assert_eq!(first.rows[0].1, F64(0.0));
        let cursor = first.resume.unwrap();
        let Shape::Vector { after, .. } = &mut read.shape else { unreachable!() };
        *after = Some(cursor);
        use rtdb_value::error::{ConflictKind, Kind};
        let stale = Kind::Conflict(ConflictKind::RankedContinuationStale);
        assert_eq!(read.vector_rank::<()>(&vector_def(), cut(8), [3; 32]).err().unwrap().kind, stale);
        assert_eq!(read.vector_rank::<()>(&vector_def(), cut(7), [4; 32]).err().unwrap().kind, stale);
        let (second, _) = vector_page(&read, &visible, &[]).unwrap();
        assert_eq!(second.rows[0].0.0.place.as_slice(), b"q");
        assert_eq!(second.rows[0].1, F64(0.0));
        let Shape::Vector { after, .. } = &mut read.shape else { unreachable!() };
        *after = second.resume;
        let (third, _) = vector_page(&read, &visible, &[]).unwrap();
        assert_eq!(third.rows[0].1, F64(2.0));
    }

    #[test]
    fn full_recall_scores_past_the_flat_threshold_and_preserves_the_requested_mode() {
        let mode = Nearness::Approximate { recall: F64(1.0) };
        assert_eq!(Nearness::resolve(None, Some(F64(1.0))), mode);
        let mut visible: Vec<_> = (0..256).map(|id: u32| vector_row(&id.to_be_bytes(), b"p", [0.0, 1.0])).collect();
        visible.push(vector_row(b"winner", b"p", [1.0, 0.0]));
        let (page, served) = vector_page(&vector_query(Some(mode)), &visible, &[]).unwrap();
        assert_eq!(page.rows[0].0.0.id, b"winner");
        assert_eq!(served, VectorServed { route: crate::query::VectorRoute::Unknown, mode, exact: true, bound: F64(2.0), examined: 257, beyond: 0, after_approximate: false });
    }

    #[test]
    fn a_calibrated_page_certifies_omitted_distances_and_refuses_an_uncertified_continuation() {
        let mut read = vector_query(Some(Nearness::Approximate { recall: F64(0.95) }));
        let definition = vector_def();
        let visible = [vector_row(b"a", b"p", [1.0, 0.0]), vector_row(b"b", b"p", [0.0, 1.0])];
        let (_, ranking) = read.vector_rank(&definition, cut(7), [3; 32]).unwrap();
        let mut ranking = ranking.calibrated();
        for (row, extra) in &visible { ranking.add(row, extra, None, &mut Workspace::unlimited()).unwrap(); }
        assert!(!ranking.certifies_page(0.0));
        assert!(ranking.certifies_page(0.5));
        let Answer::Nearest { page, served } = ranking.finish_calibrated(Some(0.5)).unwrap() else { unreachable!() };
        assert_eq!(page.rows[0].1, F64(0.0));
        assert!(!served.exact);
        assert_eq!(served.bound, F64(0.5));
        assert_eq!(served.examined, 2);

        let Shape::Vector { after, .. } = &mut read.shape else { unreachable!() };
        *after = page.resume;
        for bound in [0.5, 1.0] {
            let (_, ranking) = read.vector_rank(&definition, cut(7), [3; 32]).unwrap();
            let mut ranking = ranking.calibrated();
            for (row, extra) in &visible { ranking.add(row, extra, None, &mut Workspace::unlimited()).unwrap(); }
            assert!(!ranking.certifies_page(bound));
            let error = ranking.finish_calibrated(Some(bound)).unwrap_err();
            assert_eq!(error.expected_calibration_bound(), Some(1.0));
        }

        let (_, ranking) = read.vector_rank(&definition, cut(7), [3; 32]).unwrap();
        let mut ranking = ranking.calibrated();
        for (row, extra) in &visible { ranking.add(row, extra, None, &mut Workspace::unlimited()).unwrap(); }
        let Answer::Nearest { page, served } = ranking.finish_calibrated(Some(1.5)).unwrap() else { unreachable!() };
        assert_eq!(page.rows[0].0.0.id, b"b");
        assert!(!served.exact);
        assert_eq!((served.examined, served.beyond), (2, 0));

        let (_, ranking) = read.vector_rank(&definition, cut(7), [3; 32]).unwrap();
        let mut ranking = ranking.calibrated();
        ranking.add(&visible[0].0, &visible[0].1, None, &mut Workspace::unlimited()).unwrap();
        let error = ranking.finish_calibrated(Some(0.5)).unwrap_err();
        assert_eq!(error.expected_calibration_bound(), None);
    }

    #[test]
    fn every_page_after_an_approximate_one_says_so() {
        let definition = vector_def();
        let visible = [vector_row(b"a", b"p", [1.0, 0.0]), vector_row(b"b", b"p", [0.0, 1.0]), vector_row(b"c", b"p", [-1.0, 0.0])];
        for (first_bound, approximate) in [(Some(0.5), true), (None, false)] {
            let mut read = vector_query(Some(Nearness::Approximate { recall: F64(0.95) }));
            let mut seen = Vec::new();
            for bound in [first_bound, None, None] {
                let (_, ranking) = read.vector_rank(&definition, cut(7), [3; 32]).unwrap();
                let mut ranking = ranking.calibrated();
                for (row, extra) in &visible { ranking.add(row, extra, None, &mut Workspace::unlimited()).unwrap(); }
                let Answer::Nearest { page, served } = ranking.finish_calibrated(bound).unwrap() else { unreachable!() };
                seen.push((page.rows[0].0.0.id.clone(), served.exact, served.after_approximate));
                let Shape::Vector { after, .. } = &mut read.shape else { unreachable!() };
                *after = page.resume;
            }
            assert_eq!(seen, [
                (b"a".to_vec(), !approximate, false),
                (b"b".to_vec(), true, approximate),
                (b"c".to_vec(), true, approximate),
            ]);
        }
    }

    #[test]
    fn fractional_recall_keeps_a_late_tie_open_until_the_required_prefix_is_strict() {
        let read = with_ceiling(vector_query(Some(Nearness::Approximate { recall: F64(0.5) })), 2.0, 4);
        let definition = vector_def();
        let (_, ranking) = read.vector_rank(&definition, cut(7), [3; 32]).unwrap();
        let mut ranking = ranking.calibrated();
        for row in [
            vector_row(b"near", b"p", [1.0, 0.0]),
            vector_row(b"z", b"p", [0.0, 1.0]),
            vector_row(b"far", b"p", [-1.0, 0.0]),
        ] {
            ranking.add(&row.0, &(), None, &mut Workspace::unlimited()).unwrap();
        }
        assert!(!ranking.certifies_page(1.0));
        ranking.add(&vector_row(b"a", b"p", [0.0, 1.0]).0, &(), None, &mut Workspace::unlimited()).unwrap();
        assert!(ranking.certifies_page(1.5));
        let Answer::Nearest { page, served } = ranking.finish_calibrated(Some(1.5)).unwrap() else { unreachable!() };
        assert_eq!(page.rows[1].0.0.id, b"a");
        assert!(!served.exact);
    }

    #[test]
    fn rounded_recall_product_cannot_certify_one_hit_too_few() {
        for (recall, certified) in [(0.1_f64.next_down(), true), (0.1, false)] {
            let read = with_ceiling(vector_query(Some(Nearness::Approximate { recall: F64(recall) })), 2.0, 10);
            let definition = vector_def();
            let (_, ranking) = read.vector_rank(&definition, cut(7), [3; 32]).unwrap();
            let mut ranking = ranking.calibrated();
            ranking.add(&vector_row(b"a", b"p", [1.0, 0.0]).0, &(), None, &mut Workspace::unlimited()).unwrap();
            assert_eq!(ranking.certifies_page(0.5), certified);
            assert_eq!(ranking.finish_calibrated(Some(0.5)).is_ok(), certified);
        }
    }

    #[test]
    fn discarded_vector_hits_cannot_stop_a_sparse_probe() {
        let mut read = vector_query(Some(Nearness::Approximate { recall: F64(0.5) }));
        read.predicate.filter = Some(Filter::Compare {
            column: Column::Id, op: crate::filter::Compare::Ne, value: Value::Id(b"omit".to_vec()),
        });
        let definition = vector_def();
        let (_, ranking) = read.vector_rank(&definition, cut(7), [3; 32]).unwrap();
        let mut ranking = ranking.calibrated().with_max_page_bytes(Some(0));
        ranking.add(&vector_row(b"omit", b"p", [1.0, 0.0]).0, &(), None, &mut Workspace::unlimited()).unwrap();
        assert_eq!(ranking.examined, 0);
        ranking.add(&vector_row(b"kept", b"p", [1.0, 0.0]).0, &(), None, &mut Workspace::unlimited()).unwrap();
        assert_eq!(ranking.examined, 1);
        assert!(!ranking.certifies_page(0.5));
        assert!(ranking.finish_calibrated(None).is_err());
    }

    fn with_ceiling(mut read: Query, ceiling: f64, limit: u32) -> Query {
        let Shape::Vector { within, limit: page, .. } = &mut read.shape else { unreachable!() };
        *within = Some(F64(ceiling));
        *page = limit;
        read
    }

    #[test]
    fn a_distance_ceiling_filters_before_the_window_and_binds_the_cursor() {
        // 200 candidates beyond the ceiling rank ahead of nothing: the page fills from the three within it.
        let mut visible: Vec<_> = (0u16..200).map(|id| vector_row(&id.to_be_bytes(), b"p", [-1.0, 0.0])).collect();
        visible.push(vector_row(b"near", b"p", [1.0, 0.0]));
        visible.push(vector_row(b"edge", b"p", [0.0, 1.0]));
        visible.push(vector_row(b"tied", b"q", [0.0, 2.0]));
        let read = with_ceiling(vector_query(Some(Nearness::Exact)), 1.0, 2);
        assert!(read.check(&vector_def()).is_ok());
        let (first, served) = vector_page(&read, &visible, &[]).unwrap();
        let ids: Vec<_> = first.rows.iter().map(|((row, ()), _)| row.id.clone()).collect();
        assert_eq!(ids, [b"near".to_vec(), b"edge".to_vec()], "distance exactly at the ceiling is included");
        assert_eq!(served, VectorServed { route: crate::query::VectorRoute::Unknown, mode: Nearness::Exact, exact: true, bound: F64(2.0), examined: 203, beyond: 200, after_approximate: false });
        let mut next = read.clone();
        let Shape::Vector { after, .. } = &mut next.shape else { unreachable!() };
        *after = first.resume.clone();
        let (second, _) = vector_page(&next, &visible, &[]).unwrap();
        assert_eq!(second.rows.iter().map(|((row, ()), _)| row.id.clone()).collect::<Vec<_>>(), [b"tied".to_vec()]);
        assert!(second.resume.is_none());
        // The same cursor under another ceiling names another ranking.
        let mut moved = with_ceiling(vector_query(Some(Nearness::Exact)), 1.5, 2);
        let Shape::Vector { after, .. } = &mut moved.shape else { unreachable!() };
        *after = first.resume;
        let invalid = rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::InvalidPredicate);
        assert_eq!(moved.vector_rank::<()>(&vector_def(), cut(7), [3; 32]).err().unwrap().kind, invalid);
        for ceiling in [-0.1, 2.1, f64::NAN] {
            assert!(with_ceiling(vector_query(None), ceiling, 1).check(&vector_def()).is_err());
        }
    }

    #[test]
    fn omitted_cells_beyond_the_ceiling_make_a_calibrated_page_exact() {
        let read = with_ceiling(vector_query(Some(Nearness::Approximate { recall: F64(0.95) })), 0.25, 4);
        let definition = vector_def();
        let (_, ranking) = read.vector_rank(&definition, cut(7), [3; 32]).unwrap();
        let mut ranking = ranking.calibrated();
        ranking.add(&vector_row(b"a", b"p", [1.0, 0.0]).0, &(), None, &mut Workspace::unlimited()).unwrap();
        ranking.add(&vector_row(b"b", b"p", [0.0, 1.0]).0, &(), None, &mut Workspace::unlimited()).unwrap();
        // One hit cannot certify recall for four, but every omitted candidate lies beyond the ceiling.
        assert!(!ranking.certifies_page(0.5));
        assert!(ranking.excludes_omitted(0.5) && !ranking.excludes_omitted(0.25));
        for invalid in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -0.01, 2.0_f64.next_up()] {
            assert!(!ranking.excludes_omitted(invalid));
            assert!(!ranking.certifies_page(invalid));
            let (_, fresh) = read.vector_rank::<()>(&definition, cut(7), [3; 32]).unwrap();
            assert!(fresh.calibrated().finish_calibrated(Some(invalid)).is_err());
        }
        assert!(ranking.excludes_omitted(0.25_f64.next_up()));
        assert!(!ranking.excludes_omitted(0.25_f64.next_down()));
        let cells = |bounds: &[f64]| bounds.iter().enumerate().map(|(index, &lower_bound)| {
            rtdb_index::router::RouterCell { path: vec![index as u32], lower_bound }
        }).collect::<Vec<_>>();
        let mut left = cells(&[0.0, 0.25, 0.25, 0.75]);
        let mut right = cells(&[0.5, 1.0]);
        let bound = ranking.trim_cells(&mut left).unwrap().min(ranking.trim_cells(&mut right).unwrap());
        assert_eq!(left, cells(&[0.0, 0.25, 0.25]));
        assert!(right.is_empty());
        assert_eq!(ranking.trim_cells(&mut left), None);
        let Answer::Nearest { page, served } = ranking.finish_calibrated(Some(bound)).unwrap() else { unreachable!() };
        assert_eq!(page.rows.len(), 1);
        assert!(served.exact);
        assert_eq!((served.bound, served.examined, served.beyond), (F64(0.5), 2, 1));
        // An omitted cell that can still hold a hit within the ceiling refuses as uncertified.
        let (_, ranking) = read.vector_rank(&definition, cut(7), [3; 32]).unwrap();
        let mut ranking = ranking.calibrated();
        ranking.add(&vector_row(b"a", b"p", [1.0, 0.0]).0, &(), None, &mut Workspace::unlimited()).unwrap();
        assert!(ranking.finish_calibrated(Some(0.25)).is_err());
    }

    #[test]
    fn calibrated_vector_ranking_caps_only_the_passing_rows_from_each_flat_place() {
        let mut read = vector_query(None);
        read.predicate.filter = Some(Filter::Compare {
            column: Column::Id, op: crate::filter::Compare::Ne, value: Value::Id(b"omit".to_vec()),
        });
        let def = vector_def();
        let (_, ranking) = read.vector_rank(&def, cut(7), [3; 32]).unwrap();
        let mut ranking = ranking.calibrated();
        ranking.add(&vector_row(b"learned", b"p", [0.0, 1.0]).0, &(), None, &mut Workspace::unlimited()).unwrap();
        let flat_limit = ranking.flat_place_limit();
        for id in 0u16..256 {
            ranking.add(&vector_row(&id.to_be_bytes(), b"q", [1.0, 0.0]).0, &(), None, &mut Workspace::unlimited()).unwrap();
        }
        ranking.add(&vector_row(b"omit", b"q", [1.0, 0.0]).0, &(), None, &mut Workspace::unlimited()).unwrap();
        ranking.require_flat_place_limit(flat_limit).unwrap();
        ranking.add(&vector_row(b"extra", b"q", [1.0, 0.0]).0, &(), None, &mut Workspace::unlimited()).unwrap();
        assert!(ranking.require_flat_place_limit(flat_limit).is_err());
    }

    #[test]
    fn default_vector_mode_scores_small_populations_exactly_and_enforces_the_flat_bound() {
        let read = vector_query(None);
        let mode = Nearness::Approximate { recall: F64(0.95) };
        let visible = [vector_row(b"a", b"p", [-1.0, 0.0]), vector_row(b"b", b"p", [0.0, 1.0])];
        let staged = [vector_row(b"c", b"p", [1.0, 0.0])];
        let (page, served) = vector_page(&read, &visible, &staged).unwrap();
        assert_eq!(page.rows[0].0.0.id.as_slice(), b"c");
        assert_eq!(page.rows[0].1, F64(0.0));
        assert_eq!(served, VectorServed { route: crate::query::VectorRoute::Unknown, mode, exact: true, bound: F64(2.0), examined: 3, beyond: 0, after_approximate: false });

        let large: Vec<_> = (0u16..257).map(|id| vector_row(&id.to_be_bytes(), b"p", [1.0, 0.0])).collect();
        assert_eq!(vector_page(&read, &large, &[]).unwrap_err().code.name, rtdb_index::errors::VECTOR_WORK.name);
        let mut filtered = read;
        filtered.predicate.filter = Some(Filter::Compare {
            column: Column::Id, op: crate::filter::Compare::Eq, value: Value::Id(vec![0, 0]),
        });
        let (_, served) = vector_page(&filtered, &large, &[]).unwrap();
        assert_eq!(served.examined, 1);
    }
}
