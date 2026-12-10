//! Typed reads: each [`Query`] names one table, its places and an optional filter, and a [`Shape`].
//! A query is answered exactly over the table's rows visible at one cut: rows in a keyset order, a count, grouped
//! aggregates, or a ranked text, vector or spatial read.
//! Text reads score matching postings using the corpus at the selected places, then test the row filter.
//! Vector and spatial reads use cosine similarity and great-circle distance.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use rtdb_value::coord::Cut;

use super::{
    filter::{Keyset, KeysetSide, OrderKey, Predicate, Filter, check_order},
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
pub enum SpatialArea {
    Within { west: F64, south: F64, east: F64, north: F64 },
    Near { lon: F64, lat: F64, radius_m: F64 },
}

/// One position in a ranked result at a retained cut and generation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RankedCursor {
    pub cut: Cut,
    pub generation: [u8; 32],
    pub ranking: [u8; 32],
    pub score: F64,
    pub id: Vec<u8>,
    pub place: Vec<u8>,
    pub system_from: i64,
    pub ordinal: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Shape {
    Rows { project: Projection, order: Vec<OrderKey>, limit: u32, after: Option<Keyset> },
    Count,
    Aggregate { group_by: Vec<String>, measures: Vec<Measure> },
    Text { index: String, query: String, project: Projection, limit: u32, #[serde(default)] after: Option<RankedCursor> },
    Vector { index: String, vector: Vec<F32>, project: Projection, limit: u32 },
    Spatial { index: String, area: SpatialArea, project: Projection, limit: u32 },
    Total { index: String, group: Vec<Value> },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Query {
    pub predicate: Predicate,
    pub shape: Shape,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Group {
    pub key: Vec<Value>,
    pub measures: Vec<Value>,
}

/// One query's answer over rows `R` (a row with whatever the reader attaches to it, such as its origin).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Answer<R> {
    /// `resume` is the last row's position when more rows follow.
    Rows { rows: Vec<R>, resume: Option<Keyset> },
    Count(u64),
    Groups(Vec<Group>),
    Total { count: u64, sums: Vec<i128> },
    /// Rows with their scores, best first.
    Ranked { hits: Vec<(R, F64)>, resume: Option<RankedCursor> },
}

/// The row limit a zero or oversized request selects.
pub fn effective_limit(limit: u32) -> usize {
    match limit {
        0 => MAX_ANSWER_ROWS as usize,
        limit => limit.min(MAX_ANSWER_ROWS) as usize,
    }
}

/// A ranked page holds at most 128 hits.
pub fn ranked_limit(limit: u32) -> usize { effective_limit(limit).min(128) }

/// The mean Earth radius the spatial distance uses, in metres.
pub const EARTH_RADIUS_M: f64 = 6_371_008.8;

/// The great-circle distance between two points in degrees, in metres.
pub fn haversine_m(lon1: f64, lat1: f64, lon2: f64, lat2: f64) -> f64 {
    let (phi1, phi2) = (lat1.to_radians(), lat2.to_radians());
    let (dphi, dlambda) = ((lat2 - lat1).to_radians(), (lon2 - lon1).to_radians());
    let a = (dphi / 2.0).sin().powi(2) + phi1.cos() * phi2.cos() * (dlambda / 2.0).sin().powi(2);
    2.0 * EARTH_RADIUS_M * a.sqrt().min(1.0).asin()
}

impl Query {
    /// Checks the query against its table's definition.
    pub fn check(&self, def: &TableDef) -> Result<(), String> {
        self.predicate.check(def)?;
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
                    Some(after) if after.0.len() != order.len() + 1 => Err("A keyset cursor holds one value per order key, then the id".to_owned()),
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
            Shape::Vector { index: name, vector, project: projection, .. } => {
                project(projection)?;
                index(name, &|kind| matches!(kind, IndexKind::Vector { .. }))?;
                let IndexKind::Vector { column } = &def.index(name).expect("the index was found").kind else { unreachable!() };
                match def.column(column).map(|column| &column.ty) {
                    Some(ColumnType::Vector { dims }) if usize::from(*dims) == vector.len() => Ok(()),
                    _ => Err(format!("The query vector does not fit index {name} of {}", def.table)),
                }
            }
            Shape::Spatial { index: name, project: projection, .. } => {
                project(projection)?;
                index(name, &|kind| matches!(kind, IndexKind::Spatial { .. }))
            }
        }
    }

    /// Answers the query over every row version visible at one cut, `visible`, each with what the reader attaches to
    /// it. `def` is the table's definition, against which the query was checked.
    /// The section-native shapes have a separate input and produce no answer here.
    pub fn answer<R: Clone>(&self, def: &TableDef, visible: &[(Row, R)]) -> Option<Answer<(Row, R)>> {
        let mut selected: Vec<&(Row, R)> = visible.iter().filter(|(row, _)| self.predicate.matches(row)).collect();
        Some(match &self.shape {
            Shape::Rows { project, order, limit, after } => {
                if let Some(after) = after {
                    let bound = Filter::Keyset { order: order.clone(), key: after.clone(), side: KeysetSide::After };
                    selected.retain(|(row, _)| bound.matches(row));
                }
                selected.sort_by(|(left, _), (right, _)| Keyset::compare(order, &Keyset::of(order, left), &Keyset::of(order, right)));
                let limit = effective_limit(*limit);
                let resume = (selected.len() > limit).then(|| Keyset::of(order, &selected[limit - 1].0));
                let rows = selected.into_iter().take(limit).map(|(row, extra)| (project.apply(row.clone()), extra.clone())).collect();
                Answer::Rows { rows, resume }
            }
            Shape::Count => Answer::Count(selected.len() as u64),
            Shape::Aggregate { group_by, measures } => {
                let mut groups = AggregateFold::new(def, group_by, measures);
                for (row, _) in &selected {
                    groups.push(row);
                }
                Answer::Groups(groups.finish())
            }
            Shape::Text { .. } | Shape::Total { .. } => return None,
            Shape::Vector { index, vector, project, limit } => {
                let IndexKind::Vector { column } = &def.index(index).expect("a checked query names its index").kind else { unreachable!() };
                let mut ranked: Vec<_> = selected.iter().filter_map(|(row, extra)| match row.columns.get(column) {
                    Some(Value::Vector(stored)) => cosine(stored, vector).map(|score| ((project.apply(row.clone()), extra.clone()), F64(score))),
                    _ => None,
                }).collect();
                ranked.sort_by(|(left, left_score), (right, right_score)| right_score.cmp(left_score).then_with(|| left.0.id.cmp(&right.0.id)));
                ranked.truncate(ranked_limit(*limit));
                Answer::Ranked { hits: ranked, resume: None }
            }
            Shape::Spatial { index, area, project, limit } => {
                let IndexKind::Spatial { column } = &def.index(index).expect("a checked query names its index").kind else { unreachable!() };
                let mut ranked: Vec<_> = selected.iter().filter_map(|(row, extra)| {
                    let Some(Value::Point { lon, lat }) = row.columns.get(column) else { return None };
                    let score = match area {
                        SpatialArea::Within { west, south, east, north } => {
                            (west.0 <= lon.0 && lon.0 <= east.0 && south.0 <= lat.0 && lat.0 <= north.0).then_some(0.0)
                        }
                        SpatialArea::Near { lon: centre_lon, lat: centre_lat, radius_m } => {
                            let distance = haversine_m(centre_lon.0, centre_lat.0, lon.0, lat.0);
                            (distance <= radius_m.0).then_some(distance)
                        }
                    }?;
                    Some(((project.apply(row.clone()), extra.clone()), F64(score)))
                }).collect();
                ranked.sort_by(|(left, left_score), (right, right_score)| left_score.cmp(right_score).then_with(|| left.0.id.cmp(&right.0.id)));
                ranked.truncate(ranked_limit(*limit));
                Answer::Ranked { hits: ranked, resume: None }
            }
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
        let key = self.keys.iter().map(|column| row.columns.get(column).cloned().unwrap_or(Value::Null)).collect();
        let empty = &self.empty;
        let group = self.groups.entry(key).or_insert_with(|| empty.clone());
        for (measure, fold) in self.measures.iter().zip(group) {
            let value = match measure {
                Measure::Count => None,
                Measure::Sum(field) | Measure::Min(field) | Measure::Max(field) => row.columns.get(field).filter(|value| !value.is_null()),
            };
            fold.push(value);
        }
    }

    pub fn finish(self) -> Vec<Group> {
        self.groups.into_iter().map(|(key, measures)| Group {
            key, measures: measures.into_iter().map(MeasureFold::finish).collect(),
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
    fn push(&mut self, value: Option<&Value>) {
        match (self, value) {
            (Self::Count(count), _) => *count += 1,
            (Self::IntegerSum(sum), Some(Value::Int64(value))) => *sum = Some(sum.unwrap_or_default() + i128::from(*value)),
            (Self::FloatSum(sum), Some(Value::Float64(value))) => *sum = Some(sum.unwrap_or(-0.0) + value.0),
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

/// Cosine similarity, `None` where either side is the zero vector or the lengths differ.
pub fn cosine(stored: &[F32], query: &[F32]) -> Option<f64> {
    if stored.len() != query.len() {
        return None;
    }
    let (mut dot, mut left, mut right) = (0f64, 0f64, 0f64);
    for (a, b) in stored.iter().zip(query) {
        let (a, b) = (f64::from(a.0), f64::from(b.0));
        dot += a * b;
        left += a * a;
        right += b * b;
    }
    (left > 0.0 && right > 0.0 && dot.is_finite()).then(|| dot / (left.sqrt() * right.sqrt()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::typed::{filter::{Column, ValidSelect}, model::{ColumnDef, TableName, ValidTime}};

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
        }
    }

    #[test]
    fn a_truncated_page_resumes_at_its_last_row_and_skips_other_places() {
        let rows = vec![row(b"a", b"p", 3, ""), row(b"b", b"p", 1, ""), row(b"c", b"q", 2, ""), row(b"d", b"p", 2, "")];
        let order = vec![OrderKey { column: Column::Field("n".into()), descending: false }];
        let read = query(Shape::Rows { project: Projection::All, order: order.clone(), limit: 2, after: None });
        let Some(Answer::Rows { rows: page, resume }) = read.answer(&def(), &rows) else { panic!("rows") };
        assert_eq!(page.iter().map(|(row, _)| row.id.clone()).collect::<Vec<_>>(), vec![b"b".to_vec(), b"d".to_vec()]);
        assert_eq!(resume, Some(Keyset(vec![Value::Int64(2), Value::Id(b"d".to_vec())])));
    }

    #[test]
    fn an_integer_sum_that_overflows_answers_null() {
        let rows = vec![row(b"a", b"p", i64::MAX, ""), row(b"b", b"p", 1, "")];
        let read = query(Shape::Aggregate { group_by: Vec::new(), measures: vec![Measure::Count, Measure::Sum("n".into())] });
        assert_eq!(read.answer(&def(), &rows), Some(Answer::Groups(vec![Group { key: Vec::new(), measures: vec![Value::Int64(2), Value::Null] }])));
    }

    #[test]
    fn an_integer_sum_converts_only_after_all_values_contribute() {
        let rows = vec![row(b"a", b"p", i64::MAX, ""), row(b"b", b"p", 1, ""), row(b"c", b"p", -1, "")];
        let read = query(Shape::Aggregate { group_by: Vec::new(), measures: vec![Measure::Sum("n".into())] });
        assert_eq!(read.answer(&def(), &rows), Some(Answer::Groups(vec![
            Group { key: Vec::new(), measures: vec![Value::Int64(i64::MAX)] },
        ])));
    }

    #[test]
    fn the_distance_between_two_poles_is_half_a_circumference() {
        let distance = haversine_m(0.0, 90.0, 0.0, -90.0);
        assert!((distance - std::f64::consts::PI * EARTH_RADIUS_M).abs() < 1e-6);
    }
}
