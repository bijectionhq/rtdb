use std::collections::BTreeSet;

use rtdb_value::error::{Anomaly, Result};

use super::{equijoin::{shows_right, MAX_JOIN_KEYS, Mode}, join_chain::{self, DagRelationship, TupleColumn}, Measure};
use crate::{errors::INVALID_PREDICATE, filter::Predicate, model::{MAX_COLUMNS, Value}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod join_read_step;

/// The feature that a server has to have to answer a join.
pub const JOIN_FEATURE: &str = "typed.join";

/// The most rows of one answer.
pub const MAX_JOIN_ROWS: u32 = 4096;

/// What a join reads and how it answers.
///
/// Relation 0 is `base`, and relation `n` is that of `joins[n - 1]`. A column of any of them is a [`TupleColumn`]: a declared
/// column or one of `_id`, `_place`, `_valid_from`, `_valid_to` and `_expires`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JoinQuery {
    pub base: Predicate,
    /// 1 to [`join_chain::MAX_RELATIONSHIPS`].
    pub joins: Vec<Join>,
    pub output: JoinOutput,
    /// The rows go by these values first, and then by the whole row, so equal requests at one cut give one order.
    pub order: Vec<JoinOrder>,
    /// How many rows of that order to leave out. At one exact cut the pages of a caller add up.
    pub skip: u32,
    /// 1 to [`MAX_JOIN_ROWS`].
    pub limit: u32,
}

/// One more relation, matched to the ones before it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Join {
    pub relation: Predicate,
    pub mode: Mode,
    /// 1 to [`MAX_JOIN_KEYS`]. All of them have to be equal, and a null equals nothing.
    pub on: Vec<JoinOn>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JoinOn {
    /// A column of an earlier relation that shows its rows.
    pub left: TupleColumn,
    /// A column of the relation that this joins.
    pub right: String,
}

/// The columns of an answer. A relation joined by [`Mode::Semi`] or [`Mode::Anti`] shows none.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum JoinOutput {
    /// One row for each joined tuple.
    Rows(Vec<TupleColumn>),
    /// One row for each group: its key, then its measures. Without a measure it is `DISTINCT`, and without a key there is one
    /// group, also over nothing.
    Groups { by: Vec<TupleColumn>, measures: Vec<JoinMeasure> },
}

/// A null is not summed or compared, as in [`Measure`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum JoinMeasure {
    Count,
    Sum(TupleColumn),
    Min(TupleColumn),
    Max(TupleColumn),
}

/// Orders by the value at `output` of the answer's rows. A null comes first where the order ascends.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct JoinOrder {
    pub output: usize,
    pub descending: bool,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct JoinAnswer {
    pub rows: Vec<Vec<Value>>,
    /// Whether rows follow the last one. The next page skips the rows that the caller has.
    pub more: bool,
}

pub fn invalid(detail: impl Into<String>) -> Anomaly { Anomaly::from_code(INVALID_PREDICATE, detail.into()) }

impl JoinMeasure {
    pub fn column(&self) -> Option<&TupleColumn> {
        match self {
            Self::Count => None,
            Self::Sum(column) | Self::Min(column) | Self::Max(column) => Some(column),
        }
    }

    pub fn named(&self) -> Measure {
        let name = |at: &TupleColumn| join_chain::column(at.relation, &at.field);
        match self {
            Self::Count => Measure::Count,
            Self::Sum(at) => Measure::Sum(name(at)),
            Self::Min(at) => Measure::Min(name(at)),
            Self::Max(at) => Measure::Max(name(at)),
        }
    }
}

impl JoinOutput {
    pub fn columns(&self) -> impl Iterator<Item = &TupleColumn> {
        let unmeasured: &[JoinMeasure] = &[];
        let (shown, measures) = match self {
            Self::Rows(columns) => (columns.as_slice(), unmeasured),
            Self::Groups { by, measures } => (by.as_slice(), measures.as_slice()),
        };
        shown.iter().chain(measures.iter().filter_map(JoinMeasure::column))
    }

    /// How many values a row has.
    pub fn width(&self) -> usize {
        match self {
            Self::Rows(columns) => columns.len(),
            Self::Groups { by, measures } => by.len().saturating_add(measures.len()),
        }
    }
}

impl JoinQuery {
    /// What each relation selects, the base first.
    pub fn predicates(&self) -> impl Iterator<Item = &Predicate> {
        std::iter::once(&self.base).chain(self.joins.iter().map(|join| &join.relation))
    }

    /// Refuses a join that no table could answer. What a table does not have is refused once its definition is read.
    pub fn check(&self) -> Result<()> {
        self.run_order()?;
        if !join_read_step::is_bounded(self.limit as usize, MAX_JOIN_ROWS as usize) {
            return Err(invalid(format!("A join answers 1 to {MAX_JOIN_ROWS} rows")));
        }
        let width = self.output.width();
        if !join_read_step::is_bounded(width, MAX_COLUMNS) {
            return Err(invalid(format!("A join answers 1 to {MAX_COLUMNS} columns")));
        }
        if self.output.columns().any(|column| !self.shows(column.relation)) {
            return Err(invalid("A join answers with columns of the relations that show their rows"));
        }
        let ordered: BTreeSet<_> = self.order.iter().map(|key| key.output).collect();
        if !join_read_step::orders_each_once(ordered.len(), self.order.len(), ordered.last().copied(), width) {
            return Err(invalid("A join orders by columns of its answer, each once"));
        }
        Ok(())
    }

    fn shows(&self, relation: usize) -> bool {
        match join_read_step::joined_at(relation) {
            None => true,
            Some(at) => self.joins.get(at).is_some_and(|join| shows_right(join.mode)),
        }
    }

    /// The order in which the joins run. Each comes after those that its key reads.
    pub fn run_order(&self) -> Result<Vec<usize>> {
        if self.joins.iter().any(|join| !join_read_step::is_bounded(join.on.len(), MAX_JOIN_KEYS)) {
            return Err(invalid(format!("A join key names 1 to {MAX_JOIN_KEYS} fields")));
        }
        let edges: Vec<_> = self.joins.iter().map(|join| DagRelationship {
            parents: join.on.iter().map(|on| on.left.relation).collect(), mode: join.mode, unique: false,
        }).collect();
        join_chain::order_dag(&edges)
    }

    /// The columns that the join reads of `relation`.
    pub fn needs(&self, relation: usize) -> BTreeSet<String> {
        let lefts = self.joins.iter().flat_map(|join| &join.on).map(|on| &on.left);
        let own = join_read_step::joined_at(relation).and_then(|at| self.joins.get(at)).into_iter()
            .flat_map(|join| &join.on).map(|on| on.right.clone());
        lefts.chain(self.output.columns()).filter(|column| column.relation == relation)
            .map(|column| column.field.clone()).chain(own).collect()
    }
}

#[cfg(test)]
mod tests;
