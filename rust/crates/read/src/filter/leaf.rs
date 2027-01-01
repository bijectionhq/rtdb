//! A reader's value, canonical order, text prefix and spatial tests.
//! The Verus area `filter_meaning` supplies these contracts and mounts the byte predicates directly.

use std::{borrow::{Borrow, Cow}, cmp::Ordering, collections::BTreeMap, sync::OnceLock};

use rtdb_schema::model::{Row, Value};
use super::tuple_expr::compare_values;
use crate::spatial::{SpatialArea, SpatialRowScorer};
use super::{Filter, Predicate, meaning};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod leaf_w45_step;
use leaf_w45_step::RowRoute;

pub(super) fn field(column: &str) -> super::Column { super::Column::Field(column.to_owned()) }

/// What a reader returns for a column.
pub trait Cell {
    fn value(&self) -> &Value;

    fn spatial(&self, area: &SpatialArea) -> Option<bool> {
        area.matches_value(self.value())
    }
}

impl<V: Borrow<Value>> Cell for V {
    fn value(&self) -> &Value { self.borrow() }
}

/// The canonical order of values, which a predicate between two tables and the keys of an ordered index follow too.
pub fn compare(left: &Value, right: &Value) -> Ordering { compare_values(left, right) }

pub fn text_begins(text: &str, prefix: &str) -> bool { text.starts_with(prefix) }

/// The prepared areas of a read or a replay. Geometry refusals travel out with the answer.
pub struct SpatialTests<'a> {
    predicate: &'a Predicate,
    terms: Vec<&'a Filter>,
    scorers: BTreeMap<(&'a str, &'a SpatialArea), SpatialRowScorer>,
    refusal: OnceLock<rtdb_value::error::Anomaly>,
}

impl<'a> SpatialTests<'a> {
    pub fn new(predicate: &'a Predicate) -> Result<Self, String> {
        let mut tests = Self { predicate, terms: Vec::new(), scorers: BTreeMap::new(), refusal: OnceLock::new() };
        if let Some(filter) = predicate.row_filter().filter(|filter| filter.has_spatial()) {
            tests.prepare(filter)?;
            // Covered postings can reject any non-spatial conjunct. Apply the same
            // gate on scans and replay, leaving Or and Not intact for SQL nulls.
            tests.terms = super::needs::conjuncts(filter);
            tests.terms.sort_by_key(|term| term.has_spatial());
        }
        Ok(tests)
    }

    fn prepare(&mut self, filter: &'a Filter) -> Result<(), String> {
        use super::{Branch, Test, branch};
        match branch(filter) {
            Branch::Leaf(Test::Spatial(column, area)) => self.prepare_area(column, area),
            Branch::Negated(term) => self.prepare(term),
            Branch::Terms(terms) => terms.iter().try_for_each(|term| self.prepare(term)),
            Branch::Leaf(_) | Branch::Membership(_) => Ok(()),
        }
    }

    fn prepare_area(&mut self, column: &'a str, area: &'a SpatialArea) -> Result<(), String> {
        if let std::collections::btree_map::Entry::Vacant(slot) = self.scorers.entry((column, area)) {
            slot.insert(SpatialRowScorer::new(area, column)?);
        }
        Ok(())
    }

    pub fn matches(&self, row: &Row) -> bool {
        let predicate = self.predicate;
        match leaf_w45_step::route(!self.scorers.is_empty(), self.refusal.get().is_some()) {
            RowRoute::Direct => predicate.matches(row),
            RowRoute::Refused => false,
            RowRoute::Score => self.score_row(row),
        }
    }

    fn score_row(&self, row: &Row) -> bool {
        if !super::decision::score_row(self.predicate.admits_place(&row.key.prefix), self.predicate.valid.admits(&row.valid)) {
            return false;
        }
        let matched = self.terms.iter().all(|term| meaning::decided(term, &|column| self.scored(row, column), true));
        leaf_w45_step::selected(matched, self.refusal.get().is_some())
    }

    fn scored<'r>(&'r self, row: &'r Row, column: &super::Column) -> Scored<'r, 'a> {
        let (field, value) = match column {
            super::Column::Field(name) => match row.columns.get_key_value(name) {
                Some((name, value)) => (Some(name.as_str()), Cow::Borrowed(value)),
                None => (None, Cow::Owned(Value::Null)),
            },
            _ => (None, column.read(row)),
        };
        Scored { field, value, row, tests: self }
    }

    /// Check a single row before the caller can stop or publish a partial page.
    pub fn check(&self, row: &Row) -> rtdb_value::error::Result<bool> {
        let selected = self.matches(row);
        self.finish()?;
        Ok(selected)
    }

    pub fn finish(&self) -> rtdb_value::error::Result<()> {
        self.refusal.get().cloned().map_or(Ok(()), Err)
    }
}

struct Scored<'r, 'a> {
    field: Option<&'r str>,
    row: &'r Row,
    value: Cow<'r, Value>,
    tests: &'r SpatialTests<'a>,
}

impl Cell for Scored<'_, '_> {
    fn value(&self) -> &Value { self.value.as_ref() }

    fn spatial(&self, area: &SpatialArea) -> Option<bool> {
        #[allow(clippy::expect_used, reason = "The reader only evaluates its own fully prepared predicate.")]
        let scorer = self.tests.scorers.get(&(self.field?, area)).expect("every spatial leaf was prepared");
        match scorer.matches_value(self.value()) {
            Ok(hit) => Some(hit),
            Err(error) => {
                let _ = self.tests.refusal.set(crate::spatial::of_row(error, self.row));
                None
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::filter::{Column, ValidSelect};
    use rtdb_schema::model::{F64, TableName, ValidTime};

    #[test]
    fn a_true_disjunct_cannot_publish_a_row_after_a_spatial_refusal() {
        let predicate = Predicate {
            table: TableName::new("app", "places").unwrap(), partition_in: [vec![2]].into(),
            partition_prefixes: Default::default(), valid: ValidSelect::All,
            filter: Some(Filter::Or(vec![
                Filter::Spatial { column: "bad".into(), area: SpatialArea::Knn { lon: F64(0.0), lat: F64(0.0) } },
                Filter::Compare { column: Column::Field("ok".into()), op: crate::filter::Compare::Eq, value: Value::Int64(1) },
            ])),
        };
        let row = Row {
            key: rtdb_schema::model::PrimaryKey { prefix: vec![2], suffix: vec![1] }, valid: ValidTime::ALWAYS, expires: None, units: Default::default(),
            columns: [("bad".into(), Value::Geometry(vec![0])), ("ok".into(), Value::Int64(1))].into(),
        };
        let tests = SpatialTests::new(&predicate).unwrap();
        assert!(!tests.matches(&row));
        assert!(tests.finish().unwrap_err().code.is(&rtdb_schema::errors::STORED_GEOMETRY));
    }

    #[test]
    fn one_area_on_two_columns_keeps_distinct_scorers_and_sql_unknowns() {
        let area = SpatialArea::Near { lon: F64(0.0), lat: F64(0.0), radius_m: F64(1.0) };
        let spatial = |name: &str| Filter::Spatial { column: name.into(), area: area.clone() };
        let predicate = Predicate {
            table: TableName::new("app", "places").unwrap(), partition_in: [vec![2]].into(),
            partition_prefixes: Default::default(), valid: ValidSelect::All,
            filter: Some(Filter::And(vec![spatial("a"), Filter::Not(Box::new(spatial("b")))])),
        };
        let tests = SpatialTests::new(&predicate).unwrap();
        assert_eq!(tests.scorers.len(), 2);
        for name in ["a", "b"] { assert_eq!(tests.scorers[&(name, &area)].column(), name); }
        let mut row = Row {
            key: rtdb_schema::model::PrimaryKey { prefix: vec![2], suffix: vec![1] }, valid: ValidTime::ALWAYS, expires: None, units: Default::default(),
            columns: [("a".into(), Value::Point { lon: F64(0.0), lat: F64(0.0) })].into(),
        };
        assert!(!tests.check(&row).unwrap());
        row.columns.insert("b".into(), Value::Point { lon: F64(30.0), lat: F64(0.0) });
        assert!(tests.check(&row).unwrap());
        row.columns.insert("b".into(), Value::Geometry(vec![0]));
        let refused = tests.check(&row).unwrap_err();
        assert!(refused.code.is(&rtdb_schema::errors::STORED_GEOMETRY));
        assert_eq!(refused.context["row-id"], "01");
        assert_eq!(refused.context["row-place"], "02");
        let either = Predicate {
            filter: Some(Filter::Or(vec![Filter::IsNull(Column::Expires), spatial("b")])),
            ..predicate
        };
        assert!(SpatialTests::new(&either).unwrap().check(&row).unwrap());
    }
}
