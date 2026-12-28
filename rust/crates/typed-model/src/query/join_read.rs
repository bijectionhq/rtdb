use std::collections::BTreeSet;

use rtdb_value::error::{Anomaly, Result};

use super::{equijoin::{shows_right, MAX_JOIN_KEYS, Mode}, join_chain::{self, TupleColumn, window_step::{count_fits, emits_rows}}, Measure};
use crate::{errors::INVALID_PREDICATE, filter::Predicate, model::{MAX_COLUMNS, Value}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod join_read_step;

/// The feature that a server has to have to answer a join.
pub const JOIN_FEATURE: &str = "typed.join";

/// The most rows of one answer.
pub const MAX_JOIN_ROWS: u32 = 4096;

/// Maximum partition expressions one partitioned window may declare.
pub const MAX_WINDOW_PARTITIONS: usize = 8;

/// Maximum intra-partition ordering terms one partitioned window may declare.
pub const MAX_WINDOW_ORDERS: usize = 16;

/// Window operation (`ties: complete_row`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WindowOp {
    /// Emit exactly one canonical representative (`copies = 1`) per non-empty partition.
    Deduplicate,
    /// Compute 1-based competition `RANK()` within each partition (`ties: complete_row`).
    /// When `per_partition_limit` is `Some(k)` (`k >= 1`), retain every copy of every
    /// distinct complete row with `rank <= k`.
    Rank { per_partition_limit: Option<u32> },
}

/// A window over the projected columns of a joined tuple.
/// Partition and order positions are zero-based, before the rank is appended.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JoinWindow {
    pub columns: Vec<TupleColumn>,
    /// An empty key selects one global partition.
    pub partition_by: Vec<usize>,
    /// Nulls last in both directions. The complete projected row breaks ties.
    pub order: Vec<JoinOrder>,
    pub op: WindowOp,
}

impl JoinWindow {
    fn check(&self) -> Result<()> {
        if self.columns.is_empty() || self.partition_by.len() > MAX_WINDOW_PARTITIONS || self.order.len() > MAX_WINDOW_ORDERS {
            return Err(invalid("A join window needs columns and admits at most 8 partition keys and 16 order terms"));
        }
        let names: BTreeSet<_> = self.columns.iter().map(|column| (column.relation, &column.field)).collect();
        if names.len() != self.columns.len() {
            return Err(invalid("A window projects each input column at most once"));
        }
        if matches!(self.op, WindowOp::Rank { per_partition_limit: Some(0) }) {
            return Err(invalid("A rank limit must be positive"));
        }
        check_positions(self.partition_by.iter().copied(), self.columns.len())?;
        check_positions(self.order.iter().map(|key| key.output), self.columns.len())
    }
}

fn check_positions(positions: impl ExactSizeIterator<Item = usize>, width: usize) -> Result<()> {
    let count = positions.len();
    let distinct: BTreeSet<_> = positions.collect();
    if !join_read_step::orders_each_once(distinct.len(), count, distinct.last().copied(), width) {
        return Err(invalid("Each key must name a column of the row at most once"));
    }
    Ok(())
}

/// What a join reads and how it answers.
///
/// Relation 0 is `base`, and relation `n` is that of `joins[n - 1]`. A column of any of them is a [`TupleColumn`]: a declared
/// column or one of `_id`, `_valid_from`, `_valid_to` and `_expires`.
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
    /// Deduplication returns the projected columns. Ranking appends a one-based Int64 rank.
    Window(JoinWindow),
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

/// A zero-based position in the row being ordered.
/// Ascending answer order puts nulls first. Window order always puts them last.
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
            Self::Rows(columns) | Self::Window(JoinWindow { columns, .. }) => (columns.as_slice(), unmeasured),
            Self::Groups { by, measures } => (by.as_slice(), measures.as_slice()),
        };
        shown.iter().chain(measures.iter().filter_map(JoinMeasure::column))
    }

    /// How many values a row has.
    pub fn width(&self) -> usize {
        match self {
            Self::Rows(columns) => columns.len(),
            Self::Window(window) => join_read_step::window_width_step(window.columns.len(), matches!(window.op, WindowOp::Rank { .. })),
            Self::Groups { by, measures } => by.len().saturating_add(measures.len()),
        }
    }
}

impl JoinQuery {
    /// What each relation selects, the base first.
    pub fn predicates(&self) -> impl Iterator<Item = &Predicate> {
        std::iter::once(&self.base).chain(self.joins.iter().map(|join| &join.relation))
    }

    /// Validate each edge against the visible prefix before using the full set for output.
    fn shown_relations(&self) -> Result<Vec<bool>> {
        if !count_fits(self.joins.len(), join_chain::MAX_RELATIONSHIPS) {
            return Err(invalid("A join names 1 to 7 relationships"));
        }
        let shown: Vec<_> = self.joins.iter().map(|join| shows_right(join.mode)).collect();
        for (at, join) in self.joins.iter().enumerate() {
            if !join_read_step::is_bounded(join.on.len(), MAX_JOIN_KEYS) {
                return Err(invalid(format!("A join key names 1 to {MAX_JOIN_KEYS} fields")));
            }
            if !join.on.iter().all(|on| emits_rows(&shown, at, on.left.relation)) {
                return Err(invalid("A relationship joins from an earlier relation that emits its rows"));
            }
        }
        Ok(shown)
    }

    /// Refuses a join that no table could answer. What a table does not have is refused once its definition is read.
    pub fn check(&self) -> Result<()> {
        use join_read_step::AnswerBound;
        let shown = self.shown_relations()?;
        let width = self.output.width();
        join_read_step::answer_bounds_step(self.limit as usize, MAX_JOIN_ROWS as usize, width, MAX_COLUMNS)
            .map_err(|bound| match bound {
                AnswerBound::Rows => invalid(format!("A join answers 1 to {MAX_JOIN_ROWS} rows")),
                AnswerBound::Columns => invalid(format!("A join answers 1 to {MAX_COLUMNS} columns")),
            })?;
        if let JoinOutput::Window(window) = &self.output { window.check()?; }
        if self.output.columns().any(|column| !emits_rows(&shown, shown.len(), column.relation)) {
            return Err(invalid("A join answers with columns of the relations that show their rows"));
        }
        check_positions(self.order.iter().map(|key| key.output), width)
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
