//! Typed reads: each [`Query`] names one table, its places and an optional filter, and a [`Shape`].
//! A query is answered exactly over the table's rows visible at one cut: rows in a keyset order, a count, grouped
//! aggregates, or a ranked text, vector or spatial read.
//! Ranked reads rank the filtered corpus: text by BM25, vectors by exact cosine similarity, points by distance.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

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

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Shape {
    Rows { project: Projection, order: Vec<OrderKey>, limit: u32, after: Option<Keyset> },
    Count,
    Aggregate { group_by: Vec<String>, measures: Vec<Measure> },
    Text { index: String, query: String, project: Projection, limit: u32 },
    Vector { index: String, vector: Vec<F32>, project: Projection, limit: u32 },
    Spatial { index: String, area: SpatialArea, project: Projection, limit: u32 },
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
    /// Rows with their scores, best first.
    Ranked(Vec<(R, F64)>),
}

/// The row limit a zero or oversized request selects.
pub fn effective_limit(limit: u32) -> usize {
    match limit {
        0 => MAX_ANSWER_ROWS as usize,
        limit => limit.min(MAX_ANSWER_ROWS) as usize,
    }
}

/// The mean Earth radius the spatial distance uses, in metres.
pub const EARTH_RADIUS_M: f64 = 6_371_008.8;

/// The great-circle distance between two points in degrees, in metres.
pub fn haversine_m(lon1: f64, lat1: f64, lon2: f64, lat2: f64) -> f64 {
    let (phi1, phi2) = (lat1.to_radians(), lat2.to_radians());
    let (dphi, dlambda) = ((lat2 - lat1).to_radians(), (lon2 - lon1).to_radians());
    let a = (dphi / 2.0).sin().powi(2) + phi1.cos() * phi2.cos() * (dlambda / 2.0).sin().powi(2);
    2.0 * EARTH_RADIUS_M * a.sqrt().min(1.0).asin()
}

/// The BM25 parameters text ranking uses.
pub const BM25_K1: f64 = 1.2;
pub const BM25_B: f64 = 0.75;

/// The terms of `text`: maximal runs of alphanumeric characters, lowercased.
pub fn terms(text: &str) -> Vec<String> {
    text.split(|character: char| !character.is_alphanumeric()).filter(|term| !term.is_empty()).map(str::to_lowercase).collect()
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
    pub fn answer<R: Clone>(&self, def: &TableDef, visible: &[(Row, R)]) -> Answer<(Row, R)> {
        let mut selected: Vec<&(Row, R)> = visible.iter().filter(|(row, _)| self.predicate.matches(row)).collect();
        match &self.shape {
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
                let mut groups: BTreeMap<Vec<Value>, Vec<&Row>> = BTreeMap::new();
                if group_by.is_empty() {
                    groups.insert(Vec::new(), Vec::new());
                }
                for (row, _) in &selected {
                    let key = group_by.iter().map(|column| row.columns.get(column).cloned().unwrap_or(Value::Null)).collect();
                    groups.entry(key).or_default().push(row);
                }
                Answer::Groups(groups.into_iter().map(|(key, rows)| Group {
                    key,
                    measures: measures.iter().map(|measure| measured(measure, &rows)).collect(),
                }).collect())
            }
            Shape::Text { index, query, project, limit } => {
                let IndexKind::Text { column } = &def.index(index).expect("a checked query names its index").kind else { unreachable!() };
                Answer::Ranked(rank_text(column, query, &selected, effective_limit(*limit), project))
            }
            Shape::Vector { index, vector, project, limit } => {
                let IndexKind::Vector { column } = &def.index(index).expect("a checked query names its index").kind else { unreachable!() };
                let mut ranked: Vec<_> = selected.iter().filter_map(|(row, extra)| match row.columns.get(column) {
                    Some(Value::Vector(stored)) => cosine(stored, vector).map(|score| ((project.apply(row.clone()), extra.clone()), F64(score))),
                    _ => None,
                }).collect();
                ranked.sort_by(|(left, left_score), (right, right_score)| right_score.cmp(left_score).then_with(|| left.0.id.cmp(&right.0.id)));
                ranked.truncate(effective_limit(*limit));
                Answer::Ranked(ranked)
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
                ranked.truncate(effective_limit(*limit));
                Answer::Ranked(ranked)
            }
        }
    }
}

fn column_values<'a>(rows: &'a [&'a Row], column: &'a String) -> impl Iterator<Item = &'a Value> + 'a {
    rows.iter().filter_map(move |row| row.columns.get(column).filter(|value| !value.is_null()))
}

fn measured(measure: &Measure, rows: &[&Row]) -> Value {
    match measure {
        Measure::Count => Value::Int64(rows.len() as i64),
        Measure::Min(column) => column_values(rows, column).min().cloned().unwrap_or(Value::Null),
        Measure::Max(column) => column_values(rows, column).max().cloned().unwrap_or(Value::Null),
        Measure::Sum(column) => {
            let mut values = column_values(rows, column).peekable();
            match values.peek() {
                None => Value::Null,
                Some(Value::Float64(_)) => Value::Float64(F64(values.map(|value| match value { Value::Float64(float) => float.0, _ => 0.0 }).sum())),
                Some(_) => values
                    .try_fold(0i64, |sum, value| match value { Value::Int64(int) => sum.checked_add(*int), _ => Some(sum) })
                    .map_or(Value::Null, Value::Int64),
            }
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

/// BM25 over the filtered corpus: document frequencies and the mean length are those of the rows the predicate
/// selected, so a place never sees another place's statistics.
fn rank_text<R: Clone>(column: &str, query: &str, corpus: &[&(Row, R)], limit: usize, project: &Projection) -> Vec<((Row, R), F64)> {
    let query: BTreeSet<String> = terms(query).into_iter().collect();
    if query.is_empty() {
        return Vec::new();
    }
    let documents: Vec<(&(Row, R), Vec<String>)> = corpus.iter().map(|entry| {
        let text = match entry.0.columns.get(column) { Some(Value::Utf8(text)) => terms(text), _ => Vec::new() };
        (*entry, text)
    }).collect();
    let count = documents.len() as f64;
    let mean = documents.iter().map(|(_, text)| text.len() as f64).sum::<f64>() / count.max(1.0);
    let frequency: BTreeMap<&String, f64> = query.iter().map(|term| {
        (term, documents.iter().filter(|(_, text)| text.contains(term)).count() as f64)
    }).collect();
    let mut ranked: Vec<_> = documents.iter().filter_map(|(entry, text)| {
        let length = text.len() as f64;
        let score: f64 = query.iter().map(|term| {
            let occurrences = text.iter().filter(|word| *word == term).count() as f64;
            if occurrences == 0.0 { return 0.0; }
            let documents_with = frequency[term];
            let idf = (1.0 + (count - documents_with + 0.5) / (documents_with + 0.5)).ln();
            idf * occurrences * (BM25_K1 + 1.0) / (occurrences + BM25_K1 * (1.0 - BM25_B + BM25_B * length / mean.max(f64::MIN_POSITIVE)))
        }).sum();
        (score > 0.0).then(|| ((project.apply(entry.0.clone()), entry.1.clone()), F64(score)))
    }).collect();
    ranked.sort_by(|(left, left_score), (right, right_score)| right_score.cmp(left_score).then_with(|| left.0.id.cmp(&right.0.id)));
    ranked.truncate(limit);
    ranked
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::typed::{filter::{Column, ValidSelect}, model::{ColumnDef, IndexDef, TableName, ValidTime}};

    fn def() -> TableDef {
        TableDef {
            table: TableName::new("app", "docs").unwrap(),
            columns: vec![
                ColumnDef { name: "n".into(), ty: ColumnType::Int64, nullable: true, backfill: None },
                ColumnDef { name: "body".into(), ty: ColumnType::Utf8, nullable: true, backfill: None },
            ],
            indexes: vec![IndexDef { name: "by_body".into(), kind: IndexKind::Text { column: "body".into() } }],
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
        let Answer::Rows { rows: page, resume } = read.answer(&def(), &rows) else { panic!("rows") };
        assert_eq!(page.iter().map(|(row, _)| row.id.clone()).collect::<Vec<_>>(), vec![b"b".to_vec(), b"d".to_vec()]);
        assert_eq!(resume, Some(Keyset(vec![Value::Int64(2), Value::Id(b"d".to_vec())])));
    }

    #[test]
    fn an_integer_sum_that_overflows_answers_null() {
        let rows = vec![row(b"a", b"p", i64::MAX, ""), row(b"b", b"p", 1, "")];
        let read = query(Shape::Aggregate { group_by: Vec::new(), measures: vec![Measure::Count, Measure::Sum("n".into())] });
        assert_eq!(read.answer(&def(), &rows), Answer::Groups(vec![Group { key: Vec::new(), measures: vec![Value::Int64(2), Value::Null] }]));
    }

    #[test]
    fn text_ranks_only_matching_rows_of_the_filtered_corpus() {
        let rows = vec![row(b"a", b"p", 0, "red fox"), row(b"b", b"p", 0, "blue fox fox"), row(b"c", b"q", 0, "fox"), row(b"d", b"p", 0, "owl")];
        let read = query(Shape::Text { index: "by_body".into(), query: "Fox".into(), project: Projection::All, limit: 0 });
        let Answer::Ranked(ranked) = read.answer(&def(), &rows) else { panic!("ranked") };
        assert_eq!(ranked.iter().map(|((row, _), _)| row.id.clone()).collect::<Vec<_>>(), vec![b"b".to_vec(), b"a".to_vec()]);
    }

    #[test]
    fn the_distance_between_two_poles_is_half_a_circumference() {
        let distance = haversine_m(0.0, 90.0, 0.0, -90.0);
        assert!((distance - std::f64::consts::PI * EARTH_RADIUS_M).abs() < 1e-6);
    }
}
