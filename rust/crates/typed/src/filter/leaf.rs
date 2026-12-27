//! A reader's value, canonical order, text prefix and spatial tests.
//! The Verus area `filter_meaning` supplies these contracts and mounts the byte predicates directly.

use std::{borrow::{Borrow, Cow}, cell::OnceCell, cmp::Ordering, collections::BTreeMap};

use crate::{model::{Row, Value}, query::{SpatialArea, SpatialRowScorer, tuple_expr::compare_values}};
use super::{Filter, Predicate, meaning};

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
pub(super) fn compare(left: &Value, right: &Value) -> Ordering { compare_values(left, right) }

pub(super) fn text_begins(text: &str, prefix: &str) -> bool { text.starts_with(prefix) }

/// The prepared areas of a read or a replay. Geometry refusals travel out with the answer.
pub(crate) struct SpatialTests<'a> {
    predicate: &'a Predicate,
    scorers: BTreeMap<&'a SpatialArea, SpatialRowScorer>,
    refusal: OnceCell<rtdb_value::error::Anomaly>,
}

impl<'a> SpatialTests<'a> {
    pub(crate) fn new(predicate: &'a Predicate) -> Result<Self, String> {
        let mut tests = Self { predicate, scorers: BTreeMap::new(), refusal: OnceCell::new() };
        if let Some(filter) = predicate.row_filter() { tests.prepare(filter)?; }
        Ok(tests)
    }

    fn prepare(&mut self, filter: &'a Filter) -> Result<(), String> {
        match filter {
            Filter::Spatial { column, area } => {
                if let std::collections::btree_map::Entry::Vacant(slot) = self.scorers.entry(area) {
                    slot.insert(SpatialRowScorer::new(area, column)?);
                }
            }
            Filter::Not(term) => self.prepare(term)?,
            Filter::And(terms) | Filter::Or(terms) => {
                for term in terms { self.prepare(term)?; }
            }
            _ => {}
        }
        Ok(())
    }

    pub(crate) fn matches(&self, row: &Row) -> bool {
        let predicate = self.predicate;
        if self.scorers.is_empty() { return predicate.matches(row); }
        if self.refusal.get().is_some() || !predicate.admits_place(&row.place) || !predicate.valid.admits(&row.valid) {
            return false;
        }
        let read = |column: &super::Column| Scored { value: column.read(row), tests: self };
        predicate.row_filter().is_none_or(|filter| meaning::decided(filter, &read, true))
    }

    pub(crate) fn finish(self) -> rtdb_value::error::Result<()> {
        self.refusal.into_inner().map_or(Ok(()), Err)
    }
}

struct Scored<'r, 'a> {
    value: Cow<'r, Value>,
    tests: &'r SpatialTests<'a>,
}

impl Cell for Scored<'_, '_> {
    fn value(&self) -> &Value { self.value.as_ref() }

    fn spatial(&self, area: &SpatialArea) -> Option<bool> {
        #[allow(clippy::expect_used, reason = "The reader only evaluates its own fully prepared predicate.")]
        let scorer = self.tests.scorers.get(area).expect("every spatial leaf was prepared");
        match scorer.score_value(self.value()) {
            Ok(rank) => Some(rank.is_some()),
            Err(error) => {
                let _ = self.tests.refusal.set(error);
                None
            }
        }
    }
}
