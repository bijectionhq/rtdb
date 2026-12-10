//! Typed reads: each [`Query`] names one table, its places and an optional filter, and a [`Shape`].
//! Each query sees the table's rows visible at one cut, with its staged edits applied.
//! Text reads score matching postings using the corpus at the selected places, then test the row filter.
//! Vector and spatial reads use cosine distance and great-circle distance.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_value::coord::TimedCut;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

mod ranked;
mod section;
mod fuse;
mod spatial;
mod staged;
mod vector;

pub use ranked::{Nearness, RankedCursor, RankedPage, RankedPosition, RankedWindow, ReadFootprint, VectorServed};
pub use section::{SectionCursor, SectionPosition};
pub use fuse::{TextProbe, VectorProbe};
pub use spatial::{EARTH_RADIUS_M, MAX_WKB_BYTES, SpatialArea, haversine_m};
pub use staged::{MAX_STAGED_BYTES, MAX_STAGED_EDITS, Staged};
pub use vector::{VectorCandidate, VectorCandidates, VectorRanking, VectorStatistics};

use ranked::Direction;

use super::{
    filter::{Keyset, OrderKey, Predicate, check_order},
    model::{ColumnType, F32, F64, IndexKind, MAX_ANSWER_ROWS, Row, TableDef, Value},
};

/// Which declared columns a row answer carries. System columns always come back.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Projection {
    All,
    Columns(BTreeSet<String>),
}

impl Projection {
    pub fn keeps(&self, column: &str) -> bool {
        match self {
            Self::All => true,
            Self::Columns(columns) => columns.contains(column),
        }
    }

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
    Vector { index: String, vector: Vec<F32>, near: Option<Nearness>, project: Projection, limit: u32, after: Option<RankedCursor> },
    Spatial { index: String, area: SpatialArea, project: Projection, limit: u32, after: Option<RankedCursor> },
    Total { index: String, group: Vec<Value> },
    Fuse { text: TextProbe, vector: VectorProbe, project: Projection, limit: u32, after: Option<RankedCursor> },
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

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Group {
    pub key: Vec<Value>,
    pub measures: Vec<Value>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MeasureFragment {
    Value(Value),
    IntegerSum(i128),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GroupFragment {
    pub key: Vec<Value>,
    pub measures: Vec<MeasureFragment>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AggregateFragment {
    Count(u64),
    Groups(Vec<GroupFragment>),
}

/// One query's answer over rows `R` (a row with whatever the reader attaches to it, such as its origin).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Answer<R> {
    /// `resume` is the last row's position when more rows follow.
    Rows { rows: Vec<R>, resume: Option<Keyset> },
    SectionRows { rows: Vec<R>, resume: SectionCursor },
    Count(u64),
    Groups(Vec<Group>),
    SectionAggregate { fragment: AggregateFragment, resume: Option<SectionCursor> },
    Total { count: u64, sums: Vec<i128> },
    /// Rows with their scores, best first.
    Ranked(RankedPage<R>),
    Nearest { page: RankedPage<R>, served: VectorServed },
    Fused { page: RankedPage<R>, served: VectorServed },
}

/// The row limit a zero or oversized request selects.
pub fn effective_limit(limit: u32) -> usize {
    match limit {
        0 => MAX_ANSWER_ROWS as usize,
        limit => limit.min(MAX_ANSWER_ROWS) as usize,
    }
}

impl Query {
    /// Checks the query against its table's definition.
    pub fn check(&self, def: &TableDef) -> Result<(), String> {
        self.predicate.check(def)?;
        self.staged.check(&self.predicate, def)?;
        let project = |project: &Projection| match project {
            Projection::All => Ok(()),
            Projection::Columns(columns) => match columns.iter().find(|column| def.column(column).is_none()) {
                Some(column) => Err(format!("Table {} has no column {column}", def.table)),
                None => Ok(()),
            },
        };
        let index = |name: &str, fits: &dyn Fn(&IndexKind) -> bool| match def.index(name) {
            Some(index) if fits(&index.kind) => Ok(()),
            Some(_) => Err(format!("Index {name} of {} is of another kind", def.table)),
            None => Err(format!("Table {} has no index {name}", def.table)),
        };
        match &self.shape {
            Shape::Rows { project: projection, order, after, .. } => {
                project(projection)?;
                check_order(order, def)?;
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
            Shape::Count => Ok(()),
            Shape::Aggregate { group_by, measures } => {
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
            Shape::Total { index: name, group } => {
                if !self.staged.is_empty() {
                    return Err("A signed total requires a committed view".into());
                }
                let Some(IndexKind::Total { group_by, .. }) = def.index(name).map(|index| &index.kind) else {
                    return Err(format!("Table {} has no total projection {name}", def.table));
                };
                if self.predicate.filter.is_some() {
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
            Shape::Vector { index: name, vector, near, project: projection, .. } => {
                project(projection)?;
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
            Shape::Spatial { index: name, area, project: projection, .. } => {
                project(projection)?;
                index(name, &|kind| matches!(kind, IndexKind::Spatial { .. }))?;
                area.prepare()?;
                Ok(())
            }
            Shape::Fuse { .. } => {
                let (text, vector) = self.fuse_components();
                text.check(def)?;
                vector.check(def)
            }
        }
    }

    pub fn ranked_window<R: Clone>(&self, cut: TimedCut) -> Result<Option<RankedWindow<'_, R>>, String> {
        let (project, limit, after, ranking) = match &self.shape {
            Shape::Spatial { index, area, project, limit, after } => {
                (project, limit, after, self.ranked_digest(cut, project, *limit, (2u8, index, area)))
            }
            Shape::Rows { .. } | Shape::Count | Shape::Aggregate { .. } | Shape::Text { .. } | Shape::Vector { .. } | Shape::Total { .. } | Shape::Fuse { .. } => return Ok(None),
        };
        RankedWindow::new(Direction::Ascending, cut.basis, [0; 32], ranking, after.as_ref(), project, *limit, (&self.predicate).into()).map(Some)
    }

    pub fn text_window<R: Clone>(
        &self, cut: TimedCut, generation: [u8; 32], candidates: [u8; 32],
    ) -> Result<RankedWindow<'_, R>, String> {
        let Shape::Text { index, query, project, limit, after } = &self.shape else { unreachable!() };
        let ranking = self.ranked_digest(cut, project, *limit, (0u8, index, query, candidates));
        RankedWindow::new(Direction::Descending, cut.basis, generation, ranking, after.as_ref(), project, *limit, (&self.predicate).into())
    }

    fn ranked_digest(&self, cut: TimedCut, project: &Projection, limit: u32, probe: impl Serialize) -> [u8; 32] {
        let scope = bincode::serialize(&(cut.basis, cut.system_time.0, &self.predicate, &self.staged, project, limit, probe))
            .expect("a typed query has a fixed serialization");
        Sha256::new_with_prefix(b"rtdb/ranked-cursor/v1\0").chain_update(scope).finalize().into()
    }

    pub fn vector_rank<'q, R: Clone>(
        &'q self, def: &'q TableDef, cut: TimedCut, generation: [u8; 32],
    ) -> Result<(VectorCandidates<'q>, VectorRanking<'q, R>), String> {
        let Shape::Vector { index, vector, near, project, limit, after } = &self.shape else { unreachable!() };
        let Some(IndexKind::Vector { column, filter_fields, recall, .. }) = def.index(index).map(|index| &index.kind) else {
            return Err("The vector query has no declared index".into());
        };
        let mode = near.unwrap_or(Nearness::Approximate { recall: recall.unwrap_or(F64(0.95)) });
        let ranking = self.ranked_digest(cut, project, *limit, (1u8, index, vector, mode));
        let window = RankedWindow::new(Direction::Ascending, cut.basis, generation, ranking, after.as_ref(), project, *limit, (&self.predicate).into())?;
        let candidates = VectorCandidates::new(&self.predicate, filter_fields, cut.system_time.0, vector.len(), &self.staged);
        Ok((candidates, VectorRanking {
            column, components: vector, predicate: &self.predicate, mode, window, examined: 0, budget: vector::VectorBudget::Flat,
        }))
    }

    /// Answers a spatial shape over its visible and staged placed rows.
    pub fn answer_ranked_rows<'r, R: Clone + 'r>(
        &self, def: &TableDef, visible: impl Iterator<Item = (&'r Row, &'r R)>,
        staged: impl Iterator<Item = (&'r Row, &'r R)>, mut window: RankedWindow<'_, R>,
    ) -> Result<Answer<(Row, R)>, String> {
        match &self.shape {
            Shape::Spatial { index, area, .. } => {
                let IndexKind::Spatial { column } = &def.index(index).expect("a checked query names its index").kind else { unreachable!() };
                let area = area.prepare()?;
                for (row, extra) in visible.chain(staged).filter(|(row, _)| self.predicate.matches(row)) {
                    if let Some(Value::Point { lon, lat }) = row.columns.get(column)
                        && let Some(score) = area.score(lon.0, lat.0, window.lookahead_score())
                    {
                        window.add(row, extra, score);
                    }
                }
                Ok(Answer::Ranked(window.finish()))
            }
            Shape::Rows { .. } | Shape::Count | Shape::Aggregate { .. } | Shape::Text { .. } | Shape::Vector { .. } | Shape::Total { .. } | Shape::Fuse { .. } => unreachable!(),
        }
    }

    /// Answers rows, counts and aggregates over visible row versions at one cut.
    pub fn answer<'r, R: Clone + 'r>(
        &self, def: &TableDef, visible: impl Iterator<Item = (&'r Row, &'r R)>,
    ) -> Answer<(Row, R)> {
        let float_sum = self.has_float_sum(def);
        let mut selected = Vec::with_capacity(if float_sum { visible.size_hint().1.unwrap_or(0) } else { 0 });
        selected.extend(visible.filter(|(row, _)| self.predicate.matches(row)));
        match &self.shape {
            Shape::Rows { project, order, limit, after } => {
                let include_place = self.predicate.spans_places();
                let key = |row| Keyset::of_page(order, row, include_place, def.valid_time);
                if let Some(after) = after {
                    selected.retain(|(row, _)| after.precedes_row(order, row));
                }
                selected.sort_by(|(left, _), (right, _)| Keyset::compare(order, &key(left), &key(right)));
                let limit = effective_limit(*limit);
                let resume = (selected.len() > limit).then(|| key(selected[limit - 1].0));
                let rows = selected.into_iter().take(limit).map(|(row, extra)| (project.apply(row.clone()), extra.clone())).collect();
                Answer::Rows { rows, resume }
            }
            Shape::Count => Answer::Count(selected.len() as u64),
            Shape::Aggregate { group_by, measures } => {
                if float_sum {
                    selected.sort_unstable_by(|(left, _), (right, _)| {
                        (left.place.len(), &left.place, &left.id, left.valid.from)
                            .cmp(&(right.place.len(), &right.place, &right.id, right.valid.from))
                    });
                }
                let mut groups = AggregateFold::new(def, group_by, measures);
                for (row, _) in &selected {
                    groups.push(row);
                }
                Answer::Groups(groups.finish())
            }
            Shape::Text { .. } | Shape::Vector { .. } | Shape::Spatial { .. } | Shape::Total { .. } | Shape::Fuse { .. } => unreachable!(),
        }
    }

    pub fn has_float_sum(&self, def: &TableDef) -> bool {
        matches!(&self.shape, Shape::Aggregate { measures, .. } if measures.iter().any(|measure| {
            matches!(measure, Measure::Sum(name) if def.column(name).is_some_and(|field| field.ty == ColumnType::Float64))
        }))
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
        let empty: Vec<_> = measures.iter().map(|measure| match measure {
            Measure::Count => MeasureFold::Count(0),
            Measure::Sum(column) if def.column(column).is_some_and(|field| field.ty == ColumnType::Float64) => MeasureFold::FloatSum(None),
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
    Count(i64),
    IntegerSum(Option<i128>),
    FloatSum(Option<f64>),
    Min(Option<Value>),
    Max(Option<Value>),
}

impl MeasureFold {
    fn push(&mut self, value: Option<&Value>, count: i64) {
        match (self, value) {
            (Self::Count(total), _) => *total += count,
            (Self::IntegerSum(sum), Some(Value::Int64(value))) => {
                *sum = Some(sum.unwrap_or_default() + i128::from(*value) * i128::from(count));
            }
            (Self::FloatSum(sum), Some(Value::Float64(value))) => {
                for _ in 0..count {
                    *sum = Some(sum.unwrap_or(-0.0) + value.0);
                }
            }
            (Self::Min(best), Some(value)) if best.as_ref().is_none_or(|best| value < best) => *best = Some(value.clone()),
            (Self::Max(best), Some(value)) if best.as_ref().is_none_or(|best| value > best) => *best = Some(value.clone()),
            _ => {}
        }
    }

    fn finish(self) -> Value {
        match self {
            Self::Count(count) => Value::Int64(count),
            Self::IntegerSum(sum) => sum.and_then(|sum| i64::try_from(sum).ok()).map_or(Value::Null, Value::Int64),
            Self::FloatSum(sum) => sum.map_or(Value::Null, |sum| Value::Float64(F64(sum))),
            Self::Min(best) | Self::Max(best) => best.unwrap_or(Value::Null),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::typed::{filter::{Column, Filter, ValidSelect}, model::{ColumnDef, IndexDef, TableName, ValidTime}};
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
        }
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
        let Answer::Rows { rows: page, resume } = read.answer(&def(), rows.iter().map(|(row, extra)| (row, extra))) else { panic!("rows") };
        assert_eq!(page.iter().map(|(row, _)| row.id.clone()).collect::<Vec<_>>(), vec![b"b".to_vec(), b"d".to_vec()]);
        assert_eq!(resume, Some(Keyset(vec![Value::Int64(2), Value::Id(b"d".to_vec())])));
    }

    #[test]
    fn an_integer_sum_that_overflows_answers_null() {
        let rows = vec![row(b"a", b"p", i64::MAX, ""), row(b"b", b"p", 1, "")];
        let read = query(Shape::Aggregate { group_by: Vec::new(), measures: vec![Measure::Count, Measure::Sum("n".into())] });
        assert_eq!(read.answer(&def(), rows.iter().map(|(row, extra)| (row, extra))), Answer::Groups(vec![Group { key: Vec::new(), measures: vec![Value::Int64(2), Value::Null] }]));
    }

    #[test]
    fn an_integer_sum_converts_only_after_all_values_contribute() {
        let rows = vec![row(b"a", b"p", i64::MAX, ""), row(b"b", b"p", 1, ""), row(b"c", b"p", -1, "")];
        let read = query(Shape::Aggregate { group_by: Vec::new(), measures: vec![Measure::Sum("n".into())] });
        assert_eq!(read.answer(&def(), rows.iter().map(|(row, extra)| (row, extra))), Answer::Groups(vec![
            Group { key: Vec::new(), measures: vec![Value::Int64(i64::MAX)] },
        ]));
    }

    #[test]
    fn a_floating_sum_folds_each_live_slice_in_row_key_order() {
        let mut def = def();
        def.columns[0].ty = ColumnType::Float64;
        let make = |id: &[u8], from, value| {
            let (mut row, extra) = row(id, b"p", 0, "");
            row.valid = ValidTime::new(from, from + 1).unwrap();
            row.columns.insert("n".into(), value);
            (row, extra)
        };
        let float = |value| Value::Float64(F64(value));
        let rows = [make(b"b", 0, float(1.0)), make(b"a", 1, float(-1e16)), make(b"a", 0, float(1e16)), make(b"c", 0, Value::Null)];
        let read = query(Shape::Aggregate { group_by: Vec::new(), measures: vec![Measure::Sum("n".into())] });
        let expected = Answer::Groups(vec![Group { key: Vec::new(), measures: vec![float(1.0)] }]);
        assert_eq!(read.answer(&def, rows.iter().map(|(row, extra)| (row, extra))), expected);
        assert_eq!(read.answer(&def, rows.iter().rev().map(|(row, extra)| (row, extra))), expected);
        assert_eq!(read.answer(&def, std::iter::once((&rows[3].0, &rows[3].1))),
            Answer::Groups(vec![Group { key: Vec::new(), measures: vec![Value::Null] }]));
    }

    #[test]
    fn the_distance_between_two_poles_is_half_a_circumference() {
        let distance = haversine_m(0.0, 90.0, 0.0, -90.0);
        assert!((distance - std::f64::consts::PI * EARTH_RADIUS_M).abs() < 1e-6);
    }

    fn cut(position: u64) -> TimedCut {
        TimedCut { basis: Cut::new([1; 16], position), system_time: Timestamp(10) }
    }

    fn vector_def() -> TableDef {
        let mut def = def();
        def.columns.push(ColumnDef { name: "v".into(), ty: ColumnType::Vector { dims: 2 }, nullable: true, backfill: None });
        def.indexes.push(IndexDef { name: "by_v".into(), kind: IndexKind::Vector { column: "v".into(), filter_fields: Vec::new(), recall: None, model: None } });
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
        });
        read.predicate.places.insert(b"q".to_vec());
        read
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
    fn exact_vector_ranks_past_4096_candidates_and_resumes_ties_by_place() {
        let mut visible: Vec<_> = (0u16..5000).map(|id| vector_row(&id.to_be_bytes(), b"p", [-1.0, 0.0])).collect();
        visible.push(vector_row(b"a", b"q", [1.0, 0.0]));
        visible.push(vector_row(b"a", b"p", [1.0, 0.0]));
        let mut read = vector_query(Some(Nearness::Exact));
        let (first, served) = vector_page(&read, &visible, &[]).unwrap();
        assert_eq!(served, VectorServed { mode: Nearness::Exact, exact: true, bound: F64(2.0), examined: 5002 });
        assert_eq!(first.rows[0].0.0.place.as_slice(), b"p");
        assert_eq!(first.rows[0].1, F64(0.0));
        let cursor = first.resume.unwrap();
        let Shape::Vector { after, .. } = &mut read.shape else { unreachable!() };
        *after = Some(cursor);
        assert!(read.vector_rank::<()>(&vector_def(), cut(8), [3; 32]).is_err());
        assert!(read.vector_rank::<()>(&vector_def(), cut(7), [4; 32]).is_err());
        let (second, _) = vector_page(&read, &visible, &[]).unwrap();
        assert_eq!(second.rows[0].0.0.place.as_slice(), b"q");
        assert_eq!(second.rows[0].1, F64(0.0));
        let Shape::Vector { after, .. } = &mut read.shape else { unreachable!() };
        *after = second.resume;
        let (third, _) = vector_page(&read, &visible, &[]).unwrap();
        assert_eq!(third.rows[0].1, F64(2.0));
    }

    #[test]
    fn a_calibrated_page_certifies_omitted_distances_and_refuses_an_uncertified_continuation() {
        let mut read = vector_query(Some(Nearness::Approximate { recall: F64(1.0) }));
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

    #[test]
    fn calibrated_vector_ranking_caps_only_the_passing_rows_from_each_flat_place() {
        let mut read = vector_query(None);
        read.predicate.filter = Some(Filter::Compare {
            column: Column::Id, op: crate::typed::filter::Compare::Ne, value: Value::Id(b"omit".to_vec()),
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
    fn default_vector_mode_scores_small_populations_exactly_and_refuses_uncalibrated_recall() {
        let read = vector_query(None);
        let mode = Nearness::Approximate { recall: F64(0.95) };
        let visible = [vector_row(b"a", b"p", [-1.0, 0.0]), vector_row(b"b", b"p", [0.0, 1.0])];
        let staged = [vector_row(b"c", b"p", [1.0, 0.0])];
        let (page, served) = vector_page(&read, &visible, &staged).unwrap();
        assert_eq!(page.rows[0].0.0.id.as_slice(), b"c");
        assert_eq!(page.rows[0].1, F64(0.0));
        assert_eq!(served, VectorServed { mode, exact: true, bound: F64(2.0), examined: 3 });

        let large: Vec<_> = (0u16..257).map(|id| vector_row(&id.to_be_bytes(), b"p", [1.0, 0.0])).collect();
        assert!(vector_page(&read, &large, &[]).is_err());
        let mut filtered = read;
        filtered.predicate.filter = Some(Filter::Compare {
            column: Column::Id, op: crate::typed::filter::Compare::Eq, value: Value::Id(vec![0, 0]),
        });
        let (_, served) = vector_page(&filtered, &large, &[]).unwrap();
        assert_eq!(served.examined, 1);
    }
}
