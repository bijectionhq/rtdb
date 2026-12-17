//! Typed reads: each [`Query`] names one table, its places and an optional filter, and a [`Shape`].
//! Each query sees the table's rows visible at one cut, with its staged edits applied.
//! Text reads score matching postings using the corpus at the selected places, then test the row filter.
//! Vector and spatial reads use cosine distance and geodesic distance on the WGS84 ellipsoid.

use rtdb_value::exact_sum::ExactSum;
use crate::summary_witness::SummaryWitness;

use rtdb_index::total::TotalFrame;

use std::collections::{BTreeMap, BTreeSet};

use rtdb_value::coord::{Cut, TimedCut};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

mod aggregate;
pub mod equijoin;
pub mod group_page;
mod ranked;
mod section;
mod fuse;
mod spatial;
mod spatial_join;
mod staged;
mod vector;

pub use aggregate::{AggregateMerger, MergedAggregate};
pub use ranked::{Nearness, Rank, RankedCursor, RankedPage, RankedPosition, RankedWindow, ReadFootprint, VectorServed};
pub(crate) use ranked::check_ranked_cut;
pub use section::{ScanCertificateOpening, ScanPredecessor, SectionCursor, SectionPosition};
pub use fuse::{ComponentRanks, FuseComponent, FuseRank, FusedHit, MAX_FUSE_COMPONENTS, MAX_FUSE_WINDOW, fusion_score};
pub use spatial::{LeafOrder, MAX_SPATIAL_CANDIDATES, MAX_WKB_BYTES, SpatialArea, SpatialProbe};
pub use spatial_join::{JOIN_LEFT_ROWS, JoinCursor, JoinRight};
pub use staged::{MAX_STAGED_BYTES, MAX_STAGED_EDITS, Staged};
pub use vector::{VectorCandidate, VectorCandidates, VectorRanking, VectorStatistics};

use ranked::RankOrder;

use super::{
    filter::{Keyset, OrderKey, Predicate, ValidSelect, check_order},
    model::{ColumnType, F32, F64, IndexKind, MAX_ANSWER_ROWS, Row, TableDef, Value},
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
    pub(crate) fn check(&self, def: &TableDef) -> Result<(), String> {
        match self {
            Self::All => Ok(()),
            Self::Expiry => Err("Only a row page read in primary order reads expired rows".into()),
            Self::Columns(columns) => match columns.iter().find(|column| def.column(column).is_none()) {
                Some(column) => Err(format!("Table {} has no column {column}", def.table)),
                None => Ok(()),
            },
        }
    }

    pub fn keeps(&self, column: &str) -> bool {
        match self {
            Self::All => true,
            Self::Columns(columns) => columns.contains(column),
            Self::Expiry => false,
        }
    }

    /// Whether the answer admits rows whose expiry has passed.
    pub fn admits_expired(&self) -> bool { matches!(self, Self::Expiry) }

    pub fn apply(&self, mut row: Row) -> Row {
        row.columns.retain(|name, _| self.keeps(name));
        row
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
pub enum Shape {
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
    Fuse { components: Vec<FuseComponent>, project: Projection, limit: u32, after: Option<RankedCursor> },
    Describe,
    /// A page of row identities in the member unit index's key order.
    UnitRows { project: Projection, limit: u32, after: Option<Keyset> },
    /// A page in primary storage-key order.
    PrimaryRows { project: Projection, limit: u32, after: Option<Keyset> },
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
                MeasureFragment::IntegerSum(sum) => MeasureFold::IntegerSum(Some(sum)).finish(),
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
    Joined { left: RankedPage<R, D>, right: Vec<RankedPage<R, D>>, right_def: Box<TableDef>, resume: Option<JoinCursor> },
    Described(crate::read::Described),
    EmptyRange { first_occupied: Option<rtdb_value::coord::Version> },
}

/// A cosine-distance ceiling is finite and lies in `[0, 2]`.
pub(crate) fn check_within(within: Option<F64>) -> std::result::Result<(), String> {
    match within {
        Some(within) if !(0.0..=2.0).contains(&within.0) => Err("A vector distance ceiling lies in [0, 2]".into()),
        _ => Ok(()),
    }
}

/// The row limit a zero or oversized request selects.
pub fn effective_limit(limit: u32) -> usize {
    match limit {
        0 => MAX_ANSWER_ROWS as usize,
        limit => limit.min(MAX_ANSWER_ROWS) as usize,
    }
}

pub(super) fn unit_page_key(cursor: &Keyset) -> Option<&[u8]> {
    match cursor.0.as_slice() {
        [Value::Binary(key)] => Some(key),
        _ => None,
    }
}

impl Query {
    pub fn reads_expiry(&self) -> bool {
        matches!(&self.shape, Shape::Rows { project, .. } | Shape::PrimaryRows { project, .. } if project.admits_expired())
    }

    pub fn is_describe(&self) -> bool { matches!(self.shape, Shape::Describe) }

    pub fn is_strict_scan(&self) -> bool { matches!(self.shape, Shape::StrictScan { .. }) }

    /// A physical fragment continues its own operator. A row keyset can
    /// remain as the original lower bound while a section is drained.
    pub(crate) fn admits_section(&self) -> bool {
        let Some(cursor) = &self.section_after else { return true };
        self.staged.is_empty() && match cursor.position {
            SectionPosition::Rows { .. } => matches!(self.shape, Shape::Rows { .. }),
            SectionPosition::Aggregate { .. } =>
                matches!(self.shape, Shape::Count | Shape::Aggregate { .. } | Shape::CountContributors(_)),
            SectionPosition::StrictScan { .. } => self.is_strict_scan(),
        }
    }

    /// Checks the query against its table's definition.
    pub fn check(&self, def: &TableDef) -> Result<(), String> {
        if !self.admits_section() {
            return Err("A section position must continue the same committed read operator".into());
        }
        self.predicate.check_read(def)?;
        if self.predicate.has_membership() && !self.staged.is_empty() {
            return Err("An indexed place set requires a committed read".into());
        }
        self.staged.check(&self.predicate, def)?;
        let project = |project: &Projection| project.check(def);
        let row_project = |projection: &Projection| {
            if !projection.admits_expired() { return project(projection); }
            // Even a residual on a declared column would disclose its value through membership.
            use crate::filter::{Column, Compare, Filter};
            if !def.expires || !self.staged.is_empty() || self.section_after.is_some()
                || !matches!(&self.predicate.filter, None | Some(Filter::Compare {
                    column: Column::Id, op: Compare::Eq, value: Value::Id(_),
                }))
            {
                return Err("Expiry requires a committed lifetime page with no filter except an exact id".into());
            }
            Ok(())
        };
        let index = |name: &str, fits: &dyn Fn(&IndexKind) -> bool| match def.index(name) {
            Some(index) if fits(&index.kind) => Ok(()),
            Some(_) => Err(format!("Index {name} of {} is of another kind", def.table)),
            None => Err(format!("Table {} has no index {name}", def.table)),
        };
        match &self.shape {
            Shape::Describe if self.predicate.every_place() && self.predicate.filter.is_none()
                && self.predicate.valid == ValidSelect::All && self.staged.is_empty() && self.section_after.is_none() => Ok(()),
            Shape::Describe => Err("Describe selects only a table".into()),
            Shape::Rows { project: projection, order, after, .. } => {
                row_project(projection)?;
                check_order(order, def)?;
                if crate::read::primary_order(self, order) {
                    return crate::read::check_primary_cursor(&self.predicate, after.as_ref(), def.valid_time);
                }
                if projection.admits_expired() {
                    return Err("Expiry requires primary row order".into());
                }
                match after {
                    Some(after) if after.0.len() == order.len() + 1 => Ok(()),
                    Some(after) if (after.0.len() == order.len() + 2
                        || (def.valid_time && after.0.len() == order.len() + 3 && after.valid_start(order).is_some()))
                        && after.place(order).is_some_and(|place| {
                        (1..=super::model::MAX_KEY_BYTES).contains(&place.len()) && self.predicate.admits_place(place)
                    }) => Ok(()),
                    Some(_) => Err("A row cursor holds the order values and id, optionally followed by the place and valid start".to_owned()),
                    _ => Ok(()),
                }
            }
            Shape::UnitRows { project: projection, after, .. } => {
                project(projection)?;
                if crate::read::query_unit(self).is_none() {
                    return Err("A unit page requires a binary unit in the predicate".into());
                }
                if !self.staged.is_empty() || self.section_after.is_some() {
                    return Err("A unit page requires a committed view and a row-key continuation".into());
                }
                if let Some(after) = after {
                    let Some(key) = unit_page_key(after) else { return Err("A unit cursor holds one binary row key".into()); };
                    let Some((place, id)) = rtdb_value::place::split_key(key) else { return Err("Invalid unit cursor row key".into()); };
                    if !(1..=crate::model::MAX_KEY_BYTES).contains(&place.len())
                        || !(1..=crate::model::MAX_KEY_BYTES).contains(&id.len()) || !self.predicate.admits_place(place)
                    {
                        return Err("The unit cursor must name a row key in the selected places".into());
                    }
                }
                Ok(())
            }
            Shape::PrimaryRows { project: projection, after, .. } => {
                row_project(projection)?;
                if !self.staged.is_empty() || self.section_after.is_some() {
                    return Err("A primary row page requires a committed view and a storage-key continuation".into());
                }
                crate::read::check_primary_cursor(&self.predicate, after.as_ref(), def.valid_time)
            }
            Shape::StrictScan { cells, project: projection, .. } => {
                if u128::from(cells.start) >= cells.end_wide() || !self.predicate.every_place()
                    || self.predicate.filter.is_some() || !self.staged.is_empty() || self.predicate.table.is_legal_hold()
                {
                    return Err("A strict scan selects one base table and a nonempty cell window at a committed cut".into());
                }
                project(projection)
            }
            Shape::Count => Ok(()),
            Shape::CompleteCount if self.staged.is_empty() && self.section_after.is_none() => Ok(()),
            Shape::CompleteCount => Err("A complete count requires a committed view and starts at the beginning".into()),
            Shape::CountContributors(_) => Err("A count contributor read requires an authenticated observation".into()),
            Shape::CompleteGroups { .. } if !self.staged.is_empty() || self.section_after.is_some() || self.predicate.every_place() => {
                Err("Complete groups require a committed view of selected places starting at the beginning".into())
            }
            Shape::LiveMin { index, column } => {
                if !self.staged.is_empty() || self.section_after.is_some() || self.predicate.every_place() {
                    return Err("A live minimum requires a committed view of selected places".into());
                }
                match def.index(index).map(|index| &index.kind) {
                    Some(IndexKind::Ordered { columns }) if columns.contains(column) => Ok(()),
                    _ => Err("A live minimum names a column of an ordered index".into()),
                }
            }
            Shape::EmptyRange { index, lower, upper, .. } => {
                if self.predicate.places.len() != 1 || !self.predicate.families.is_empty()
                    || self.predicate.filter.is_some() || self.predicate.valid != ValidSelect::All
                    || !self.staged.is_empty() || self.section_after.is_some() || def.valid_time || def.expires
                {
                    return Err("An empty-range read requires one explicit place of a committed table without valid time or expiry".into());
                }
                if lower.len() > 64 || upper.len() > 64 || lower >= upper {
                    return Err("An empty-range read requires increasing binary hash bounds of at most 64 bytes".into());
                }
                match def.index(index).map(|index| &index.kind) {
                    Some(IndexKind::Ordered { columns }) if columns.first().and_then(|column| def.column(column))
                        .is_some_and(|column| column.ty == ColumnType::Binary) => Ok(()),
                    _ => Err("An empty-range read requires an ordered index led by a binary column".into()),
                }
            }
            Shape::Aggregate { group_by, measures } | Shape::CompleteGroups { group_by, measures } => {
                for column in group_by {
                    if def.column(column).is_none_or(|column| !column.ty.ordered()) {
                        return Err(format!("Table {} cannot group by {column}", def.table));
                    }
                }
                for measure in measures {
                    let (Measure::Sum(column) | Measure::Min(column) | Measure::Max(column)) = measure else { continue };
                    let Some(def_column) = def.column(column) else { return Err(format!("Table {} has no column {column}", def.table)) };
                    let fits = match measure {
                        Measure::Sum(_) => matches!(def_column.ty, ColumnType::Int64 | ColumnType::Float64),
                        _ => def_column.ty.ordered(),
                    };
                    if !fits {
                        return Err(format!("Column {column} of {} cannot be measured that way", def.table));
                    }
                }
                Ok(())
            }
            Shape::Total { index: name, group, frame } => {
                if !self.staged.is_empty() {
                    return Err("A signed total requires a committed view".into());
                }
                if frame.is_some_and(|frame| frame.moving_valid_time) && !matches!(self.predicate.valid, ValidSelect::At(_)) {
                    return Err("A moving total requires a valid-time instant".into());
                }
                let Some(IndexKind::Total { group_by, .. }) = def.index(name).map(|index| &index.kind) else {
                    return Err(format!("Table {} has no total projection {name}", def.table));
                };
                if self.predicate.row_filter().is_some() {
                    return Err("A total selects its group by its group values".to_owned());
                }
                if group.len() != group_by.len() || !group.iter().zip(group_by).all(|(value, name)| {
                    def.column(name).is_some_and(|column| {
                        if value.is_null() { column.nullable } else { column.ty.admits(value) }
                    })
                }) {
                    return Err(format!("The group values do not fit the total projection {name}"));
                }
                Ok(())
            }
            Shape::Text { index: name, project: projection, .. } => {
                project(projection)?;
                index(name, &|kind| matches!(kind, IndexKind::Text { .. }))
            }
            Shape::Vector { index: name, vector, near, project: projection, within, .. } => {
                project(projection)?;
                check_within(*within)?;
                index(name, &|kind| matches!(kind, IndexKind::Vector { .. }))?;
                let IndexKind::Vector { column, .. } = &def.index(name).expect("the index was found").kind else { unreachable!() };
                if vector.iter().any(|value| !value.0.is_finite()) || vector.iter().all(|value| value.0 == 0.0) {
                    return Err("A probe vector must be finite and nonzero".into());
                }
                if let Some(Nearness::Approximate { recall }) = near && !(recall.0 > 0.0 && recall.0 <= 1.0) {
                    return Err("A vector recall target must lie in (0, 1]".into());
                }
                match def.column(column).map(|column| &column.ty) {
                    Some(ColumnType::Vector { dims }) if usize::from(*dims) == vector.len() => Ok(()),
                    _ => Err(format!("The query vector does not fit index {name} of {}", def.table)),
                }
            }
            Shape::Spatial { index: name, project: projection, .. } => {
                project(projection)?;
                index(name, &|kind| matches!(kind, IndexKind::Spatial { .. }))?;
                SpatialProbe::new(def, self)?;
                Ok(())
            }
            Shape::Fuse { .. } => self.check_fuse(),
            // Both sides are checked against their tables when the join is evaluated.
            Shape::SpatialJoin { project: projection, .. } => project(projection),
        }
    }

    pub(crate) fn spatial_ranking(&self, cut: TimedCut, limit: u32, admission: ([u8; 32], [u8; 32])) -> [u8; 32] {
        let Shape::Spatial { index, area, project, .. } = &self.shape else { unreachable!() };
        self.ranked_digest(cut, project, limit, (2u8, index, area, admission))
    }

    pub fn spatial_window<R: Clone>(
        &self, cut: TimedCut, generation: [u8; 32], admission: ([u8; 32], [u8; 32]),
    ) -> rtdb_value::error::Result<RankedWindow<'_, R>> {
        let Shape::Spatial { project, limit, after, .. } = &self.shape else { unreachable!() };
        let ranking = self.spatial_ranking(cut, *limit, admission);
        RankedWindow::new(RankOrder::Spatial, cut.basis, generation, ranking, after.as_ref(), project, *limit, (&self.predicate).into())
    }

    pub(crate) fn spatial_replay_window(&self, cut: Cut) -> RankedWindow<'_, ()> {
        let Shape::Spatial { project, limit, after, .. } = &self.shape else { unreachable!() };
        RankedWindow::replay(RankOrder::Spatial, cut, after.as_ref(), project, *limit, (&self.predicate).into(), self.predicate.valid)
    }

    pub fn text_window<R: Clone>(
        &self, cut: TimedCut, generation: [u8; 32], candidates: [u8; 32],
    ) -> rtdb_value::error::Result<RankedWindow<'_, R>> {
        let Shape::Text { index, query, project, limit, after } = &self.shape else { unreachable!() };
        let ranking = self.ranked_digest(cut, project, *limit, (0u8, index, query, candidates));
        RankedWindow::new(RankOrder::Descending, cut.basis, generation, ranking, after.as_ref(), project, *limit, (&self.predicate).into())
    }

    pub(crate) fn text_replay_window<R: Clone>(&self, cut: Cut) -> RankedWindow<'_, R> {
        let Shape::Text { project, limit, after, .. } = &self.shape else { unreachable!() };
        RankedWindow::replay(RankOrder::Descending, cut, after.as_ref(), project, *limit, (&self.predicate).into(), self.predicate.valid)
    }

    fn ranked_digest(&self, cut: TimedCut, project: &Projection, limit: u32, probe: impl Serialize) -> [u8; 32] {
        let scope = bincode::serialize(&(cut.basis, cut.system_time.0, &self.predicate, &self.staged, project, limit, probe))
            .expect("a typed query has a fixed serialization");
        Sha256::new_with_prefix(b"rtdb/ranked-cursor/v1\0").chain_update(scope).finalize().into()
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
        let Shape::Vector { index, vector, near, project, limit, after, within } = &self.shape else { unreachable!() };
        let Some(IndexKind::Vector { column, filter_fields, recall, .. }) = def.index(index).map(|index| &index.kind) else {
            return Err(rtdb_value::error::Anomaly::from_code(crate::errors::INVALID_PREDICATE, "The vector query has no declared index"));
        };
        let mode = Nearness::resolve(*near, *recall);
        let window = match generation {
            Some(generation) => {
                let cursor_layout = if def.valid_time && !matches!(self.predicate.valid, crate::filter::ValidSelect::At(_)) { 4u8 } else { 1u8 };
                let ranking = self.ranked_digest(cut, project, *limit, (cursor_layout, index, vector, mode, within));
                RankedWindow::new(RankOrder::Ascending, cut.basis, generation, ranking, after.as_ref(), project, *limit, (&self.predicate).into())?
            }
            None => RankedWindow::replay(RankOrder::Ascending, cut.basis, after.as_ref(), project, *limit, (&self.predicate).into(), self.predicate.valid),
        };
        let candidates = VectorCandidates::new(&self.predicate, filter_fields, cut.system_time.0, vector.len(), &self.staged);
        Ok((candidates, VectorRanking {
            column, components: vector, predicate: &self.predicate, mode, window, examined: 0, within: *within, beyond: 0,
            budget: if mode.requires_exact() { vector::VectorBudget::Exact } else { vector::VectorBudget::Flat },
        }))
    }

    pub(crate) fn exact_vector_replay<'q>(&'q self, def: &'q TableDef, cut: Cut) -> Option<VectorRanking<'q, ()>> {
        let Shape::Vector { index, vector, near, project, limit, after, within } = &self.shape else { return None; };
        let Some(IndexKind::Vector { column, recall, .. }) = def.index(index).map(|index| &index.kind) else { return None; };
        let mode = Nearness::resolve(*near, *recall);
        let window = RankedWindow::replay(RankOrder::Ascending, cut, after.as_ref(), project, *limit, (&self.predicate).into(), self.predicate.valid);
        Some(VectorRanking {
            column, components: vector, predicate: &self.predicate, mode,
            window, examined: 0, within: *within, beyond: 0, budget: vector::VectorBudget::Exact,
        })
    }
}

/// Group measurements can fold either covered index values or resolved row values.
pub struct AggregateFold<'a> {
    keys: &'a [String],
    measures: &'a [Measure],
    empty: Vec<MeasureFold>,
    groups: BTreeMap<Vec<Value>, Vec<MeasureFold>>,
}

impl<'a> AggregateFold<'a> {
    pub fn new(def: &TableDef, keys: &'a [String], measures: &'a [Measure]) -> Self {
        Self::with_sums(keys, measures, |column| def.column(column).is_some_and(|field| field.ty == ColumnType::Float64))
    }

    pub(crate) fn covered(keys: &'a [String], measures: &'a [Measure]) -> Self {
        Self::with_sums(keys, measures, |_| false)
    }

    fn with_sums(keys: &'a [String], measures: &'a [Measure], floating: impl Fn(&str) -> bool) -> Self {
        let empty: Vec<_> = measures.iter().map(|measure| match measure {
            Measure::Count => MeasureFold::Count(Some(0)),
            Measure::Sum(column) if floating(column) => MeasureFold::FloatSum(None),
            Measure::Sum(_) => MeasureFold::IntegerSum(None),
            Measure::Min(_) => MeasureFold::Min(None),
            Measure::Max(_) => MeasureFold::Max(None),
        }).collect();
        let groups = if keys.is_empty() { BTreeMap::from([(Vec::new(), empty.clone())]) } else { BTreeMap::new() };
        Self { keys, measures, empty, groups }
    }

    pub fn push(&mut self, row: &Row) {
        self.push_repeated(&row.columns, 1);
    }

    /// Folds the signed count of one admitted prefix whose aggregate inputs are constant.
    pub fn push_repeated(&mut self, fields: &BTreeMap<String, Value>, count: i64) {
        let key = self.keys.iter().map(|column| fields.get(column).cloned().unwrap_or(Value::Null)).collect();
        let empty = &self.empty;
        let group = self.groups.entry(key).or_insert_with(|| empty.clone());
        for (measure, fold) in self.measures.iter().zip(group) {
            let value = match measure {
                Measure::Count => None,
                Measure::Sum(field) | Measure::Min(field) | Measure::Max(field) => fields.get(field).filter(|value| !value.is_null()),
            };
            fold.push(value, count);
        }
    }

    /// One group lookup per consecutive key run. Project one measure at a
    /// time and keep the original prefix order, including across batches.
    /// Only integer sums are eligible for the ordered section path.
    pub(crate) fn push_section(&mut self, rows: &[(&BTreeMap<String, Value>, i64)]) -> Option<()> {
        use arrow_array::{Array, Int64Array};

        let mut start = 0;
        while start < rows.len() {
            let first = rows[start].0;
            let mut end = start + 1;
            while end < rows.len() && self.keys.iter().all(|key| first.get(key) == rows[end].0.get(key)) {
                end += 1;
            }
            let run = &rows[start..end];
            let key = self.keys.iter().map(|name| first.get(name).cloned().unwrap_or(Value::Null)).collect();
            let slots = self.groups.entry(key).or_insert_with(|| self.empty.clone());
            for (measure, slot) in self.measures.iter().zip(slots) {
                match (measure, slot) {
                    (Measure::Count, MeasureFold::Count(total)) => {
                        *total = Some(run.iter().try_fold((*total)?, |sum, (_, weight)| sum.checked_add(*weight))?);
                    }
                    (Measure::Sum(name), MeasureFold::IntegerSum(total)) => {
                        if let [(fields, weight)] = run {
                            if let Some(Value::Int64(n)) = fields.get(name) {
                                *total = Some(total.unwrap_or_default().checked_add(i128::from(*n) * i128::from(*weight))?);
                            }
                            continue;
                        }
                        let values: Int64Array = run.iter().map(|(fields, _)| match fields.get(name) {
                            Some(Value::Int64(n)) => Some(*n),
                            _ => None,
                        }).collect();
                        let add = |sum: i128, i: usize| {
                            sum.checked_add(i128::from(values.value(i)) * i128::from(run[i].1))
                        };
                        if values.null_count() < run.len() {
                            let prior = total.unwrap_or_default();
                            *total = Some(match values.nulls() {
                                None => (0..run.len()).try_fold(prior, add)?,
                                Some(valid) => valid.inner().set_indices().try_fold(prior, add)?,
                            });
                        }
                    }
                    (Measure::Min(name) | Measure::Max(name), fold) => {
                        let values = run.iter().filter_map(|(fields, _)| fields.get(name).filter(|v| !v.is_null()));
                        let best = if matches!(measure, Measure::Min(_)) { values.min() } else { values.max() };
                        fold.push(best, 1);
                    }
                    _ => unreachable!("ordered section measures exclude floating sums"),
                }
            }
            start = end;
        }
        Some(())
    }

    pub fn finish(self) -> Vec<Group> {
        self.groups.into_iter().map(|(key, measures)| Group {
            key, measures: measures.into_iter().map(MeasureFold::finish).collect(),
        }).collect()
    }

    pub fn finish_fragment(self) -> Vec<GroupFragment> {
        self.groups.into_iter().map(|(key, measures)| GroupFragment {
            key,
            measures: measures.into_iter().map(|measure| match measure {
                MeasureFold::IntegerSum(Some(sum)) => MeasureFragment::IntegerSum(sum),
                other => MeasureFragment::Value(other.finish()),
            }).collect(),
        }).collect()
    }
}

#[derive(Clone)]
enum MeasureFold {
    /// None once a checked addition overflowed.
    Count(Option<i64>),
    IntegerSum(Option<i128>),
    /// Signed non-null contributors and their exact sum. See [`ExactSum`].
    FloatSum(Option<Box<(i64, ExactSum)>>),
    Min(Option<Value>),
    Max(Option<Value>),
}

impl MeasureFold {
    /// Weights are signed live row counts, so their total absolute value
    /// stays below 2^63 and an i128 integer subtotal cannot overflow
    /// (Phase 1J `RelationalMaintenance.int64_sum_exact`). If that bound were
    /// ever broken the fold stays total instead of aborting: an overflowed
    /// count finishes null, never a plausible integer, and a saturated sum
    /// finishes out of range. Neither is a silent wrong answer.
    fn push(&mut self, value: Option<&Value>, count: i64) {
        match (self, value) {
            (Self::Count(total), _) => *total = total.and_then(|total| total.checked_add(count)),
            (Self::IntegerSum(sum), Some(Value::Int64(value))) => {
                // A saturated subtotal is outside Int64 and finishes as null.
                *sum = Some(sum.unwrap_or_default().saturating_add(i128::from(*value) * i128::from(count)));
            }
            (Self::FloatSum(sum), Some(Value::Float64(value))) => {
                // Signed weights retract exactly; the order of pushes is irrelevant.
                let state = sum.get_or_insert_with(Default::default);
                state.0 = state.0.saturating_add(count);
                state.1.add_float(value.0, count);
            }
            (Self::Min(best), Some(value)) if best.as_ref().is_none_or(|best| value < best) => *best = Some(value.clone()),
            (Self::Max(best), Some(value)) if best.as_ref().is_none_or(|best| value > best) => *best = Some(value.clone()),
            _ => {}
        }
    }

    fn finish(self) -> Value {
        match self {
            Self::Count(count) => count.map_or(Value::Null, Value::Int64),
            Self::IntegerSum(sum) => sum.and_then(|sum| i64::try_from(sum).ok()).map_or(Value::Null, Value::Int64),
            Self::FloatSum(sum) => sum.filter(|state| state.0 != 0).map_or(Value::Null, |state| Value::Float64(F64(state.1.value()))),
            Self::Min(best) | Self::Max(best) => best.unwrap_or(Value::Null),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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
            valid_time: false,
            expires: false,
            place_by: None,
        }
    }

    #[test]
    fn section_runs_match_scalar_weights_across_fragments_and_null_keys() {
        let def = def();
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
        let mut scalar = AggregateFold::new(&def, group_by, measures);
        let mut merger = AggregateMerger::new(&shape).unwrap();
        for page in [vec![(&a, 1), (&b, 2), (&c, 3), (&c, 4)], vec![(&d, 2)]] {
            let mut section = AggregateFold::new(&def, group_by, measures);
            section.push_section(&page).unwrap();
            for (fields, weight) in page { scalar.push_repeated(fields, weight); }
            assert!(merger.push_bounded(AggregateFragment::Groups(section.finish_fragment()), 2).unwrap());
        }
        assert_eq!(merger.finish(), MergedAggregate::Groups(scalar.finish()));
    }

    #[test]
    fn float_sums_are_exact_for_any_row_order_and_signed_weight() {
        use crate::maintained::{Cell, Groups, Reduction};

        let def = TableDef {
            table: TableName::new("app", "docs").unwrap(),
            columns: vec![ColumnDef { name: "x".into(), ty: ColumnType::Float64, nullable: true, backfill: None }],
            indexes: Vec::new(), valid_time: false, expires: false, place_by: None,
        };
        let (keys, measures) = (vec![], vec![Measure::Sum("x".into())]);
        let fields = |x: f64| BTreeMap::from([("x".to_string(), Value::Float64(F64(x)))]);
        let inputs = [(1e16, 1), (1.0, 1), (-1e16, 1), (0.1, 3), (2.5, 2), (2.5, -2)];
        let mut seen = Vec::new();
        for rotation in 0..inputs.len() {
            let mut fold = AggregateFold::new(&def, &keys, &measures);
            let mut maintained = Groups::<(), ()>::new(vec![Reduction::Sum]);
            let rotated = inputs.iter().cycle().skip(rotation).take(inputs.len());
            for &(x, weight) in rotated.clone() { fold.push_repeated(&fields(x), weight); }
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
        // A retracted contributor set is null, not zero.
        let mut fold = AggregateFold::new(&def, &keys, &measures);
        fold.push_repeated(&fields(0.0), 1);
        fold.push_repeated(&fields(0.0), -1);
        assert_eq!(fold.finish()[0].measures, vec![Value::Null]);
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
        let Answer::Rows { rows: page, resume } = crate::read::row_answer(&read, &def(), read.predicate.spans_places(), rows.iter().map(|(row, extra)| (row, extra))) else { panic!("rows") };
        assert_eq!(page.iter().map(|(row, _)| row.id.clone()).collect::<Vec<_>>(), vec![b"b".to_vec(), b"d".to_vec()]);
        assert_eq!(resume, Some(Keyset(vec![Value::Int64(2), Value::Id(b"d".to_vec())])));
    }

    #[test]
    fn an_integer_sum_that_overflows_answers_null() {
        let rows = vec![row(b"a", b"p", i64::MAX, ""), row(b"b", b"p", 1, "")];
        let read = query(Shape::Aggregate { group_by: Vec::new(), measures: vec![Measure::Count, Measure::Sum("n".into())] });
        assert_eq!(crate::read::row_answer(&read, &def(), read.predicate.spans_places(), rows.iter().map(|(row, extra)| (row, extra))), Answer::Groups(vec![Group { key: Vec::new(), measures: vec![Value::Int64(2), Value::Null] }]));
    }

    #[test]
    fn an_integer_sum_converts_only_after_all_values_contribute() {
        let rows = vec![row(b"a", b"p", i64::MAX, ""), row(b"b", b"p", 1, ""), row(b"c", b"p", -1, "")];
        let read = query(Shape::Aggregate { group_by: Vec::new(), measures: vec![Measure::Sum("n".into())] });
        assert_eq!(crate::read::row_answer(&read, &def(), read.predicate.spans_places(), rows.iter().map(|(row, extra)| (row, extra))), Answer::Groups(vec![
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
        assert_eq!(crate::read::row_answer(&read, &def, read.predicate.spans_places(), rows.iter().map(|(row, extra)| (row, extra))), expected);
        assert_eq!(crate::read::row_answer(&read, &def, read.predicate.spans_places(), rows.iter().rev().map(|(row, extra)| (row, extra))), expected);
        assert_eq!(crate::read::row_answer(&read, &def, read.predicate.spans_places(), std::iter::once((&rows[3].0, &rows[3].1))),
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
            ranking.add(row, extra, None)?;
        }
        let Answer::Nearest { page, served } = ranking.finish() else { panic!("expected nearest answer") };
        Ok((page, served))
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
    fn exact_vector_ranks_past_4096_candidates_and_resumes_ties_by_place() {
        let mut visible: Vec<_> = (0u16..5000).map(|id| vector_row(&id.to_be_bytes(), b"p", [-1.0, 0.0])).collect();
        visible.push(vector_row(b"a", b"q", [1.0, 0.0]));
        visible.push(vector_row(b"a", b"p", [1.0, 0.0]));
        let mut read = vector_query(Some(Nearness::Exact));
        let (first, served) = vector_page(&read, &visible, &[]).unwrap();
        assert_eq!(served, VectorServed { mode: Nearness::Exact, exact: true, bound: F64(2.0), examined: 5002, beyond: 0 });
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
        assert_eq!(served, VectorServed { mode, exact: true, bound: F64(2.0), examined: 257, beyond: 0 });
    }

    #[test]
    fn a_calibrated_page_certifies_omitted_distances_and_refuses_an_uncertified_continuation() {
        let mut read = vector_query(Some(Nearness::Approximate { recall: F64(0.95) }));
        let definition = vector_def();
        let visible = [vector_row(b"a", b"p", [1.0, 0.0]), vector_row(b"b", b"p", [0.0, 1.0])];
        let (_, ranking) = read.vector_rank(&definition, cut(7), [3; 32]).unwrap();
        let mut ranking = ranking.calibrated();
        for (row, extra) in &visible { ranking.add(row, extra, None).unwrap(); }
        assert!(ranking.certifies_first_page(0.5));
        let Answer::Nearest { page, served } = ranking.finish_calibrated(Some(0.5)).unwrap() else { unreachable!() };
        assert_eq!(page.rows[0].1, F64(0.0));
        assert!(!served.exact);
        assert_eq!(served.bound, F64(0.5));
        assert_eq!(served.examined, 2);

        let Shape::Vector { after, .. } = &mut read.shape else { unreachable!() };
        *after = page.resume;
        let (_, ranking) = read.vector_rank(&definition, cut(7), [3; 32]).unwrap();
        let mut ranking = ranking.calibrated();
        for (row, extra) in &visible { ranking.add(row, extra, None).unwrap(); }
        assert!(ranking.certifies_first_page(0.5));
        let error = ranking.finish_calibrated(Some(0.5)).unwrap_err();
        assert_eq!(error.expected_calibration_bound(), Some(1.0));

        let (_, ranking) = read.vector_rank(&definition, cut(7), [3; 32]).unwrap();
        let mut ranking = ranking.calibrated();
        ranking.add(&visible[0].0, &visible[0].1, None).unwrap();
        let error = ranking.finish_calibrated(Some(0.5)).unwrap_err();
        assert_eq!(error.expected_calibration_bound(), None);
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
        assert_eq!(served, VectorServed { mode: Nearness::Exact, exact: true, bound: F64(2.0), examined: 203, beyond: 200 });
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
        ranking.add(&vector_row(b"a", b"p", [1.0, 0.0]).0, &(), None).unwrap();
        ranking.add(&vector_row(b"b", b"p", [0.0, 1.0]).0, &(), None).unwrap();
        // One hit cannot certify recall for four, but every omitted candidate lies beyond the ceiling.
        assert!(!ranking.certifies_first_page(0.5));
        assert!(ranking.excludes_omitted(0.5) && !ranking.excludes_omitted(0.25));
        let Answer::Nearest { page, served } = ranking.finish_calibrated(Some(0.5)).unwrap() else { unreachable!() };
        assert_eq!(page.rows.len(), 1);
        assert!(served.exact);
        assert_eq!((served.bound, served.examined, served.beyond), (F64(0.5), 2, 1));
        // An omitted cell that can still hold a hit within the ceiling refuses as uncertified.
        let (_, ranking) = read.vector_rank(&definition, cut(7), [3; 32]).unwrap();
        let mut ranking = ranking.calibrated();
        ranking.add(&vector_row(b"a", b"p", [1.0, 0.0]).0, &(), None).unwrap();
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
        ranking.add(&vector_row(b"learned", b"p", [0.0, 1.0]).0, &(), None).unwrap();
        let flat_limit = ranking.flat_place_limit();
        for id in 0u16..256 {
            ranking.add(&vector_row(&id.to_be_bytes(), b"q", [1.0, 0.0]).0, &(), None).unwrap();
        }
        ranking.add(&vector_row(b"omit", b"q", [1.0, 0.0]).0, &(), None).unwrap();
        ranking.require_flat_place_limit(flat_limit).unwrap();
        ranking.add(&vector_row(b"extra", b"q", [1.0, 0.0]).0, &(), None).unwrap();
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
        assert_eq!(served, VectorServed { mode, exact: true, bound: F64(2.0), examined: 3, beyond: 0 });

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
