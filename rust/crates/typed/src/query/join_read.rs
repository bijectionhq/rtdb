//! One read that joins two to eight tables by equality at one cut.
//!
//! [`JoinQuery`] says what is joined and [`read_join`] answers it, so the hosted and the embedded database run the same
//! operator and no caller puts pairs together. The host gives the pages of one table at one cut through [`JoinPages`].
//! It alone knows the reader's authority, so a join shows nothing that the same reader could not read table by table.
//!
//! Every relation but the base is held whole and keyed ([`MaterializedRight`]), and the base goes by in pages. What is held
//! is charged to one [`Account`], and a join that needs more is refused. It never answers a part and calls it whole.

use std::{cmp::Ordering, collections::{BTreeMap, BTreeSet}, future::Future, sync::Arc};

use rtdb_value::error::{Anomaly, Result};

use super::{
    AggregateFold, LiveRows, Measure, NULL, Projection, Query, Shape,
    equijoin::{Fold, JoinedRow, KeyEquality, MAX_JOIN_KEYS, MaterializedRight, Mode, SIDE_LIMIT, shows_right},
    join_chain::{self, DagRelationship, TupleColumn},
    join_traversal::{JoinConsumer, JoinTraversal, StepPartner, TraversalAction, TraversalPlan, TraversalStepSpec},
    tuple_expr::{ScalarExpr, compare_values, compare_written, in_order},
    tuple_predicate::TuplePredicate,
};
use crate::{
    errors::{INVALID_PREDICATE, JOIN_STATE}, filter::{Keyset, Predicate},
    model::{ColumnType, EXPIRES, ID, MAX_COLUMNS, PLACE, Row, TableDef, VALID_FROM, VALID_TO, Value},
    workspace::{Account, Hold, checked_add_bytes, checked_fields_bytes, exhausted},
};
use rtdb_budget::admission::Admission;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod join_read_step;

/// The feature that a server has to have to answer a join.
pub const JOIN_FEATURE: &str = "typed.join";

/// The most rows of one answer.
pub const MAX_JOIN_ROWS: u32 = 4096;

/// Where an answer ends before its limit. One row can be larger, and then stands alone.
pub const JOIN_ANSWER_BYTES: u64 = 8 << 20;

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

/// One page of one table.
pub struct JoinPage {
    pub def: Arc<TableDef>,
    pub rows: Vec<Row>,
    pub resume: Option<Keyset>,
}

/// The database under a join. Every page is of one cut and under one authority.
pub trait JoinPages: Send {
    fn page(&mut self, query: Query) -> impl Future<Output = Result<JoinPage>> + Send;

    /// `peak` is the most that the join has held at once so far. A host that has less to give refuses here.
    fn fund(&mut self, peak: u64) -> Result<()>;

    /// Lets others run between two bounded steps.
    fn pause(&mut self) -> impl Future<Output = ()> + Send;
}

fn invalid(detail: impl Into<String>) -> Anomaly { Anomaly::from_code(INVALID_PREDICATE, detail.into()) }

impl JoinMeasure {
    fn column(&self) -> Option<&TupleColumn> {
        match self {
            Self::Count => None,
            Self::Sum(column) | Self::Min(column) | Self::Max(column) => Some(column),
        }
    }

    fn named(&self) -> Measure {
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
    fn columns(&self) -> impl Iterator<Item = &TupleColumn> {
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
    fn run_order(&self) -> Result<Vec<usize>> {
        if self.joins.iter().any(|join| !join_read_step::is_bounded(join.on.len(), MAX_JOIN_KEYS)) {
            return Err(invalid(format!("A join key names 1 to {MAX_JOIN_KEYS} fields")));
        }
        let edges: Vec<_> = self.joins.iter().map(|join| DagRelationship {
            parents: join.on.iter().map(|on| on.left.relation).collect(), mode: join.mode, unique: false,
        }).collect();
        join_chain::order_dag(&edges)
    }

    /// The columns that the join reads of `relation`.
    fn needs(&self, relation: usize) -> BTreeSet<String> {
        let lefts = self.joins.iter().flat_map(|join| &join.on).map(|on| &on.left);
        let own = join_read_step::joined_at(relation).and_then(|at| self.joins.get(at)).into_iter()
            .flat_map(|join| &join.on).map(|on| on.right.clone());
        lefts.chain(self.output.columns()).filter(|column| column.relation == relation)
            .map(|column| column.field.clone()).chain(own).collect()
    }
}

/// The type of a column that a join can name, or `None` where the table has no such column.
fn column_type(def: &TableDef, field: &str) -> Option<ColumnType> {
    match field {
        ID => Some(ColumnType::Id),
        PLACE => Some(ColumnType::Binary),
        VALID_FROM | VALID_TO => def.valid_time().then_some(ColumnType::Timestamp),
        EXPIRES => def.expires.then_some(ColumnType::Timestamp),
        declared => def.readable_type(declared).cloned(),
    }
}

/// The value of a system column. A declared one is among the columns of the row.
fn system_value(row: &Row, field: &str) -> Option<Value> {
    let instant = |at: Option<i64>| at.map_or(Value::Null, Value::Timestamp);
    match field {
        ID => Some(Value::Id(row.id.clone())),
        PLACE => Some(Value::Binary(row.place.clone())),
        VALID_FROM => Some(Value::Timestamp(row.valid.from)),
        VALID_TO => Some(instant(row.valid.to)),
        EXPIRES => Some(instant(row.expires)),
        _ => None,
    }
}

fn is_system(field: &str) -> bool { matches!(field, ID | PLACE | VALID_FROM | VALID_TO | EXPIRES) }

/// The scan of one relation, with the columns that the join reads of it.
struct Scan<'a> {
    predicate: &'a Predicate,
    needs: BTreeSet<String>,
}

/// The rows of one page as the join holds them.
struct Window {
    def: Arc<TableDef>,
    rows: Vec<JoinedRow>,
    held: Hold,
    next: Option<Keyset>,
}

impl Scan<'_> {
    fn query(&self, after: Option<Keyset>) -> Query {
        let declared = self.needs.iter().filter(|field| !is_system(field)).cloned().collect();
        let limit = u32::try_from(SIDE_LIMIT).unwrap_or(u32::MAX);
        Query {
            predicate: self.predicate.clone(),
            shape: Shape::Rows { project: Projection::Columns(declared), order: Vec::new(), limit, after },
            staged: Default::default(), section_after: None,
        }
    }

    async fn window(&self, pages: &mut impl JoinPages, after: Option<Keyset>, account: &Account) -> Result<Window> {
        let JoinPage { def, rows, resume } = pages.page(self.query(after.clone())).await?;
        if join_read_step::is_stalled(resume.is_some(), resume == after) {
            return Err(invalid("The page of a join did not advance"));
        }
        if let Some(missing) = self.needs.iter().find(|field| column_type(&def, field).is_none()) {
            return Err(invalid(format!("Table {} has no column {missing}", def.table)));
        }
        let mut held = account.empty_hold();
        let mut lowered = Vec::with_capacity(rows.len());
        for row in rows {
            let row = self.lowered(row);
            held.grow(checked_add_bytes(size_of::<JoinedRow>() as u64, checked_fields_bytes(&row)?)?)?;
            lowered.push(row);
        }
        Ok(Window { def, rows: lowered, held, next: resume })
    }

    fn lowered(&self, mut row: Row) -> JoinedRow {
        let system: Vec<_> = self.needs.iter().filter_map(|field| Some((field.clone(), system_value(&row, field)?))).collect();
        let mut fields = std::mem::take(&mut row.columns);
        fields.extend(system);
        fields
    }
}

/// Where a column of the answer stands once the last join has matched a pair: in the tuple so far, or in the last partner.
enum Cell {
    Tuple(String),
    Partner(String),
}

impl Cell {
    fn of(column: &TupleColumn, last: Option<usize>) -> Self {
        if join_read_step::is_of_partner(column.relation, last) {
            Self::Partner(column.field.clone())
        } else {
            Self::Tuple(join_chain::column(column.relation, &column.field))
        }
    }

    fn read<'r>(&self, left: &'r JoinedRow, right: Option<&'r JoinedRow>) -> &'r Value {
        let held = match self {
            Self::Tuple(name) => left.get(name),
            Self::Partner(name) => right.and_then(|row| row.get(name)),
        };
        held.unwrap_or(&NULL)
    }
}

fn row_bytes<'v>(mut values: impl Iterator<Item = &'v Value>) -> Result<u64> {
    values.try_fold(size_of::<Vec<Value>>() as u64, |bytes, value| {
        checked_add_bytes(bytes, u64::try_from(value.held_bytes()).map_err(|_| exhausted())?)
    })
}

/// The rows of a join, of which only those that the answer can still hold are kept.
struct Kept<'a> {
    cells: Vec<Cell>,
    order: &'a [JoinOrder],
    /// The rows up to the end of the answer, and one more, which says whether any follow.
    wanted: usize,
    rows: Vec<Vec<Value>>,
}

impl Kept<'_> {
    /// Lets go of the rows behind the wanted ones.
    fn settle(&mut self, budget: &mut impl Admission) -> Result<()> {
        sort(&mut self.rows, self.order);
        let kept = join_read_step::kept_rows(self.wanted, self.rows.len());
        for dropped in self.rows.drain(kept..) {
            budget.release(row_bytes(dropped.iter())?);
        }
        Ok(())
    }
}

impl JoinConsumer for Kept<'_> {
    fn accept(&mut self, left: &JoinedRow, right: Option<&JoinedRow>, budget: &mut impl Admission) -> Result<Fold<()>> {
        let row: Vec<&Value> = self.cells.iter().map(|cell| cell.read(left, right)).collect();
        require_ordered(self.order, |at| row.get(at).copied())?;
        budget.charge(row_bytes(row.iter().copied())?)?;
        self.rows.push(row.into_iter().cloned().collect());
        if join_read_step::has_to_settle(self.rows.len(), self.wanted, SIDE_LIMIT) { self.settle(budget)?; }
        Ok(Fold::Folded(()))
    }
}

/// The groups of a join. No pair is held.
struct Grouped<'a> {
    /// The columns that the fold reads, by the names that it reads them under.
    cells: BTreeMap<String, Cell>,
    fold: AggregateFold<'a>,
}

impl JoinConsumer for Grouped<'_> {
    fn accept(&mut self, left: &JoinedRow, right: Option<&JoinedRow>, budget: &mut impl Admission) -> Result<Fold<()>> {
        let fields = self.cells.iter().map(|(name, cell)| (name.clone(), cell.read(left, right).clone())).collect();
        self.fold.push_repeated(&fields, LiveRows::ONE, budget)?;
        Ok(Fold::Folded(()))
    }
}

fn require_ordered<'v>(order: &[JoinOrder], value: impl Fn(usize) -> Option<&'v Value>) -> Result<()> {
    order.iter().filter_map(|key| value(key.output)).try_for_each(|value| in_order(value).map_err(|refused| refused.into_anomaly()))
}

fn compare(order: &[JoinOrder], left: &[Value], right: &[Value]) -> Ordering {
    let asked = order.iter().map(|key| {
        let decided = compare_values(left.get(key.output).unwrap_or(&NULL), right.get(key.output).unwrap_or(&NULL));
        join_read_step::directed(key.descending, decided)
    });
    let whole = left.iter().zip(right).map(|(left, right)| compare_written(left, right));
    asked.chain(whole).find(|decided| decided.is_ne()).unwrap_or(Ordering::Equal)
}

fn sort(rows: &mut [Vec<Value>], order: &[JoinOrder]) { rows.sort_unstable_by(|left, right| compare(order, left, right)); }

/// The page of `rows` that the query asks for.
fn page(query: &JoinQuery, mut rows: Vec<Vec<Value>>) -> Result<JoinAnswer> {
    sort(&mut rows, &query.order);
    let mut answer = JoinAnswer::default();
    let mut bytes = 0;
    for row in rows.into_iter().skip(query.skip as usize) {
        bytes = checked_add_bytes(bytes, row_bytes(row.iter())?)?;
        if join_read_step::ends_answer(bytes, JOIN_ANSWER_BYTES, answer.rows.len(), query.limit as usize) {
            answer.more = true;
            break;
        }
        answer.rows.push(row);
    }
    Ok(answer)
}

/// The host's pages, and whether the host was the one that refused.
struct Answering<'a, P> {
    pages: &'a mut P,
    refused: bool,
}

impl<P: JoinPages> JoinPages for Answering<'_, P> {
    async fn page(&mut self, query: Query) -> Result<JoinPage> {
        let page = self.pages.page(query).await;
        self.refused |= page.is_err();
        page
    }

    fn fund(&mut self, peak: u64) -> Result<()> {
        let funded = self.pages.fund(peak);
        self.refused |= funded.is_err();
        funded
    }

    async fn pause(&mut self) { self.pages.pause().await }
}

/// Answers `query` over the pages of one cut. `account` bounds what the join holds.
///
/// A join that needs more than `account` is refused for good, because it would need as much again. A host that has no memory
/// left at the time refuses in its own words, and such a join can be asked again.
pub async fn read_join(pages: &mut impl JoinPages, query: &JoinQuery, account: Account) -> Result<JoinAnswer> {
    query.check()?;
    let mut host = Answering { pages, refused: false };
    let answered = answer(&mut host, query, account).await;
    answered.map_err(|refusal| {
        if join_read_step::is_over_account(refusal.is_memory_exhausted(), host.refused) { over_account() } else { refusal }
    })
}

fn over_account() -> Anomaly { Anomaly::from_code(JOIN_STATE, "The join holds more than one join may hold") }

async fn answer(pages: &mut impl JoinPages, query: &JoinQuery, account: Account) -> Result<JoinAnswer> {
    let order = query.run_order()?;
    let last = order.last().map(|&step| join_read_step::relation_of(step));
    let mut budget = account.scoped_admission();
    let rows = match &query.output {
        JoinOutput::Rows(columns) => {
            let wanted = join_read_step::wanted(query.skip as usize, query.limit as usize);
            let cells = columns.iter().map(|column| Cell::of(column, last)).collect();
            let mut kept = Kept { cells, order: &query.order, wanted, rows: Vec::new() };
            drive(pages, query, &order, &account, &mut kept, &mut budget).await?;
            kept.rows
        }
        JoinOutput::Groups { by, measures } => {
            let name = |at: &TupleColumn| join_chain::column(at.relation, &at.field);
            let keys: Vec<_> = by.iter().map(name).collect();
            let measures: Vec<_> = measures.iter().map(JoinMeasure::named).collect();
            let cells = query.output.columns().map(|column| (name(column), Cell::of(column, last))).collect();
            let mut grouped = Grouped { cells, fold: AggregateFold::new(&keys, &measures) };
            drive(pages, query, &order, &account, &mut grouped, &mut budget).await?;
            let rows: Vec<Vec<Value>> = grouped.fold.finish().into_iter()
                .map(|group| group.key.into_iter().chain(group.measures).collect()).collect();
            for row in &rows { require_ordered(&query.order, |at| row.get(at))?; }
            rows
        }
    };
    page(query, rows)
}

/// Holds each joined relation, then takes the base through them page by page.
async fn drive(
    pages: &mut impl JoinPages, query: &JoinQuery, order: &[usize], account: &Account,
    consumer: &mut (impl JoinConsumer + Send), budget: &mut impl Admission,
) -> Result<()> {
    let mut relations = account.scoped_admission();
    let mut defs = Vec::with_capacity(query.joins.len());
    let mut partners = Vec::with_capacity(query.joins.len());
    for (at, join) in query.joins.iter().enumerate() {
        let scan = Scan { predicate: &join.relation, needs: query.needs(join_read_step::relation_of(at)) };
        let (def, partner) = partner(pages, &scan, join, account, &mut relations).await?;
        defs.push(def);
        partners.push(partner);
    }
    let lefts: Vec<Vec<_>> = query.joins.iter()
        .map(|join| join.on.iter().map(|on| ScalarExpr::Column(on.left.clone())).collect()).collect();
    let stages = vec![TuplePredicate::All(Vec::new()); query.joins.len().saturating_add(1)];
    let plan = TraversalPlan { steps: steps(query, order, &lefts, &partners)?, stages: &stages };
    let base = Scan { predicate: &query.base, needs: query.needs(0) };
    let mut after = None;
    loop {
        let Window { def, rows, held, next } = base.window(pages, after, account).await?;
        let active = {
            let types = |column: &TupleColumn| {
                let def = match join_read_step::joined_at(column.relation) { None => Some(&def), Some(at) => defs.get(at) };
                def.and_then(|def| column_type(def, &column.field))
            };
            JoinTraversal::<()>::open(rows, held, plan.clone(), &types, account.clone())?
        };
        traverse(pages, active, account, consumer, budget).await?;
        after = next;
        if after.is_none() { return Ok(()); }
    }
}

/// Every row of a joined relation, by its key.
async fn partner(
    pages: &mut impl JoinPages, scan: &Scan<'_>, join: &Join, account: &Account, budget: &mut impl Admission,
) -> Result<(Arc<TableDef>, MaterializedRight)> {
    let mut rows = Vec::new();
    let mut held = account.empty_hold();
    let mut after = None;
    let def = loop {
        let window = scan.window(pages, after, account).await?;
        held.try_absorb(window.held)?;
        rows.extend(window.rows);
        pages.fund(account.peak())?;
        after = window.next;
        if after.is_none() { break window.def; }
    };
    let keys: Vec<_> = join.on.iter().map(|on| ScalarExpr::Column(on.right.clone())).collect();
    // The rows move into the keyed relation, which charges them again before anything else can.
    drop(held);
    let types = |name: &str| column_type(&def, name);
    let partner = MaterializedRight::new(rows, &keys, &types, KeyEquality::Standard, usize::MAX, budget)?;
    pages.fund(account.peak())?;
    Ok((def, partner))
}

fn steps<'a>(
    query: &JoinQuery, order: &[usize], lefts: &'a [Vec<ScalarExpr<TupleColumn>>], partners: &'a [MaterializedRight],
) -> Result<Vec<TraversalStepSpec<'a>>> {
    order.iter().map(|&step| {
        let (join, (left_exprs, partner)) = query.joins.get(step).zip(lefts.get(step).zip(partners.get(step)))
            .ok_or_else(|| invalid("A join runs a relation that it does not name"))?;
        Ok(TraversalStepSpec {
            step, mode: join.mode, left_exprs, equality: KeyEquality::Standard, require_present: None, on_predicate: None,
            partner: StepPartner::Materialized(partner),
        })
    }).collect()
}

/// Takes one window of the base through every join. The partners are held, so the traversal never asks for a read.
async fn traverse(
    pages: &mut impl JoinPages, mut active: JoinTraversal<'_, ()>, account: &Account,
    consumer: &mut (impl JoinConsumer + Send), budget: &mut impl Admission,
) -> Result<()> {
    loop {
        let done = match active.advance(consumer, budget)? {
            TraversalAction::Done => true,
            TraversalAction::Progress(_) => false,
            TraversalAction::ReadBatch { .. } | TraversalAction::ReadRun { .. } | TraversalAction::OverBound => {
                return Err(invalid("A join over held relations asked for a read"));
            }
        };
        pages.fund(account.peak())?;
        if done { return Ok(()); }
        pages.pause().await;
    }
}

#[cfg(test)]
mod tests;
