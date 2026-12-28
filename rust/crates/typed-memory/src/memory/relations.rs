//! Passive relational reads over one frozen head.
//! A plan contains only key relationships. Every execution binds fresh places,
//! literals and projections, never estimates taken from protected rows.
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex, Weak},
};

use rtdb_typed_model::{
    errors::INVALID_PREDICATE, filter::{Column, Filter, Keyset, Predicate, ValidSelect},
    model::{KEY_PREFIX, Row, TableDef, TableName},
    query::{equijoin::{JoinedRow, KeyEquality, Mode}, join_chain::{self, TupleColumn}, tuple_expr::ScalarExpr, tuple_predicate::TuplePredicate, AggregateFold, Answer, GroupFragment, LiveRows, Measure, Projection, Query, Shape},
    read::AdapterRow,
    operators::query::{equijoin::{Fold, MaterializedRight, SIDE_LIMIT}, join_chain::Relationship, join_traversal::{JoinConsumer, JoinTraversal, StepPartner, TraversalAction, TraversalPlan, TraversalStepSpec}},
    workspace::{checked_add_bytes, checked_fields_bytes, checked_mul_bytes, Account, Hold, HoldAdmission},
};
use rtdb_budget::admission::Admission;
use {rtdb_storage_encoding::coord::TimedCut, rtdb_value::error::{Anomaly, Result}, rtdb_domain::scope::{ScopeGrant, ScopeFilter}};

use super::{MemoryDatabase, purge};

mod finish;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod relations_step;
use relations_step::{self as step, Continuation, Pairing};
pub use finish::{Expression, ResultColumn, Window, WindowFunction};

fn invalid(detail: &'static str) -> Anomaly {
    Anomaly::from_code(INVALID_PREDICATE, detail)
}

/// A key on an earlier relation matched to a field of the next relation.
/// Ordinal zero is the first source. Right sides receive ordinals one through seven.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Equality {
    pub left: TupleColumn,
    pub right: String,
}

#[derive(Clone)]
pub struct Plan {
    keys: Vec<Equality>,
    order: Vec<usize>,
}

impl Plan {
    pub fn new(keys: Vec<Equality>) -> Result<Self> {
        let edges: Vec<_> =
            keys.iter().map(|key| Relationship { from: key.left.relation, mode: Mode::Inner, unique: false }).collect();
        let order = if edges.is_empty() { Vec::new() } else { rtdb_typed_model::operators::query::join_chain::order(&edges)? };
        Ok(Self { keys, order })
    }

    pub fn keys(&self) -> &[Equality] {
        &self.keys
    }

    /// The scans are one more than the keys, and carry the columns that the keys compare.
    fn require_inputs(&self, scans: &[Scan<'_>], prefix: bool) -> Result<()> {
        if !step::drives(scans.len(), self.keys.len(), prefix) {
            return Err(invalid("Invalid relational scan count or prefix"));
        }
        for (join, key) in self.keys.iter().enumerate() {
            let left = carries(scans.get(key.left.relation), &key.left.field);
            if !step::keys_carried(left, carries(scans.get(join + 1), &key.right)) {
                return Err(invalid("The join columns must be projected"));
            }
        }
        Ok(())
    }

    /// The joins in the order that the plan found, each with its materialized right side.
    fn steps<'a>(
        &self, expressions: &'a [ScalarExpr<TupleColumn>], partners: &'a [MaterializedRight],
    ) -> Result<Vec<TraversalStepSpec<'a>>> {
        let mut steps = Vec::new();
        for &step in &self.order {
            let key = expressions.get(step).ok_or_else(|| invalid("Missing join column"))?;
            let partner = partners.get(step).ok_or_else(|| invalid("Missing join partner"))?;
            steps.push(TraversalStepSpec {
                step,
                mode: Mode::Inner,
                left_exprs: std::slice::from_ref(key),
                equality: KeyEquality::Standard,
                require_present: None,
                on_predicate: None,
                partner: StepPartner::Materialized(partner),
            });
        }
        Ok(steps)
    }
}

fn carries(scan: Option<&Scan<'_>>, column: &str) -> bool {
    scan.is_some_and(|scan| scan.columns.contains(column))
}

/// Complete authorized detail materialization, without an externally writable
/// coverage bit. Only a frozen head in the same erasure family may reuse it.
pub struct Detail {
    table: TableName,
    columns: BTreeSet<String>,
    family: Weak<Mutex<purge::Family>>,
    epoch: usize,
    cut: TimedCut,
    places: BTreeSet<Vec<u8>>,
    rows: Vec<Row>,
    _hold: Hold,
}

impl Detail {
    /// Every row keeps its system columns. A field has to be one of those that the view was made of.
    fn carries(&self, column: &Column) -> bool {
        match column {
            Column::Field(name) => self.columns.contains(name),
            _ => true,
        }
    }
}

pub enum Source<'a> {
    Table(TableName),
    /// A scan over the contents of this view, never an assertion of table coverage.
    View(&'a Detail),
}

pub struct Scan<'a> {
    pub source: Source<'a>,
    pub filter: Option<Filter>,
    pub columns: BTreeSet<String>,
}

/// The empty place set explicitly selects no rows. It must never become
/// the every-place predicate of a raw typed read.
pub struct Statement<'a> {
    database: &'a MemoryDatabase,
    scope: ScopeFilter,
    places: BTreeSet<Vec<u8>>,
    epoch: usize,
    account: Account,
    residual: Option<Expression>,
}

impl MemoryDatabase {
    /// Resolve an installed table at this frozen cut. Place grants cannot
    /// authorize an ungoverned table or one governed by a data field.
    /// The caller still selects the columns, indexes and allowed places.
    pub fn place_relation(&self, name: &TableName) -> Result<&TableDef> {
        self.place_relation_at(name, self.cut().basis.position())
    }

    pub(crate) fn place_relation_at(&self, name: &TableName, position: u64) -> Result<&TableDef> {
        let state = self.history.get(&position).ok_or_else(|| invalid("Missing retained relation cut"))?;
        let table = state.state.tables.get(name).ok_or_else(|| invalid("Missing mounted relation"))?;
        if table.visibility.as_ref().map(|v| v.column.as_str()) != Some(KEY_PREFIX) {
            return Err(invalid("Mounted relation must be governed by place"));
        }
        Ok(&table.def.def)
    }

    /// The caller supplies the authorized places. No authority is inferred from a plan or view.
    pub fn statement(&self, places: BTreeSet<Vec<u8>>, account: Account) -> Statement<'_> {
        Statement {
            scope: ScopeFilter::scoped(ScopeGrant { read: places.clone(), write: BTreeSet::new() }),
            database: self,
            places,
            epoch: self.erasures.lock().expect("memory erase ledger").erase_epoch(),
            account,
            residual: None,
        }
    }
}

impl Statement<'_> {
    /// Keep funding final ordering from the same statement after the
    /// traversal has consumed its input.
    pub fn account(&self) -> Account { self.account.clone() }

    /// Apply a three-valued predicate to every terminal tuple, including
    /// those consumed directly by a grouped reduction.
    pub fn with_residual(mut self, predicate: Expression) -> Result<Self> {
        if !step::takes_residual(self.residual.is_some(), predicate.is_truth()) {
            return Err(invalid("Expected one boolean WHERE expression"));
        }
        self.residual = Some(predicate);
        Ok(self)
    }

    fn current(&self) -> Result<()> {
        let observed = self.database.erasures.lock().expect("memory erase ledger").erase_epoch();
        if !step::is_current(observed, self.epoch) {
            return Err(invalid("Erasure changed during a relational read"));
        }
        Ok(())
    }

    pub async fn detail(self, table: TableName, filter: Option<Filter>, columns: BTreeSet<String>) -> Result<Detail> {
        if self.residual.is_some() { return Err(invalid("Detail accepts only scan predicates")); }
        let mut rows = Vec::new();
        let mut hold = self.account.empty_hold();
        self.read(table.clone(), filter, Projection::Columns(columns.clone()), usize::MAX, |page, lease| {
            hold.try_absorb(lease)?;
            rows.extend(page);
            Ok(())
        })
        .await?;
        self.current()?;
        Ok(Detail {
            table,
            columns,
            family: Arc::downgrade(&self.database.erasures),
            epoch: self.epoch,
            cut: self.database.cut(),
            places: self.places,
            rows,
            _hold: hold,
        })
    }

    async fn read(
        &self,
        table: TableName,
        filter: Option<Filter>,
        project: Projection,
        mut left: usize,
        mut visit: impl FnMut(Vec<Row>, Hold) -> Result<()>,
    ) -> Result<()> {
        if self.places.is_empty() {
            return Ok(());
        }
        let predicate = self.predicate(table, filter);
        let cut = self.database.cut();
        let mut after = None;
        while left > 0 {
            let (batch, resume) = self.page(page_query(&predicate, &project, left, &after), cut).await?;
            left = step::rows_left(left, batch.len())
                .ok_or_else(|| invalid("Row page exceeded the requested prefix"))?;
            let (rows, hold) = self.fund(batch)?;
            visit(rows, hold)?;
            match step::continuation(resume.is_some(), resume == after) {
                Continuation::Done => break,
                Continuation::Stalled => return Err(invalid("Row continuation failed to advance")),
                Continuation::Next => after = resume,
            }
        }
        Ok(())
    }

    /// The rows of `table` in the authorized places.
    fn predicate(&self, table: TableName, filter: Option<Filter>) -> Predicate {
        Predicate { table, partition_in: self.places.clone(), partition_prefixes: BTreeSet::new(), valid: ValidSelect::All, filter }
    }

    /// One page at the frozen cut, with the place where the next one goes on.
    async fn page(&self, query: Query, cut: TimedCut) -> Result<(Vec<AdapterRow>, Option<Keyset>)> {
        let available = self.account.remaining();
        let position = Some(cut.basis.position());
        let page = self
            .database
            .read_bounded(&[query], position, &self.scope, step::scan_budget(available), Some(available), cut.system_time, None)
            .await
            .map_err(|refusal| refusal.reason)?;
        if self.database.admit_read(&page)?.cut() != cut {
            return Err(invalid("Relational read crossed cuts"));
        }
        let answer = page.result.answers.into_iter().next().ok_or_else(|| invalid("Missing row answer"))?;
        let Answer::Rows { rows, resume } = answer.answer else {
            return Err(invalid("Expected row page"));
        };
        Ok((rows, resume))
    }

    /// The rows of a page, held against the account.
    fn fund(&self, batch: Vec<AdapterRow>) -> Result<(Vec<Row>, Hold)> {
        let mut rows = Vec::new();
        let mut hold = self.account.empty_hold();
        for (row, _) in batch {
            hold.grow(row.held_bytes() as u64)?;
            rows.push(row);
        }
        Ok((rows, hold))
    }

    async fn input(
        &self,
        scan: Scan<'_>,
        limit: usize,
        mut visit: impl FnMut(Vec<JoinedRow>, Hold) -> Result<()>,
    ) -> Result<()> {
        let Scan { source, filter, columns } = scan;
        match source {
            Source::Table(table) => {
                self.read(table, filter, Projection::Columns(columns), limit, |rows, hold| {
                    visit(rows.into_iter().map(|row| row.columns).collect(), hold)
                })
                .await
            }
            Source::View(view) => self.view(view, filter.as_ref(), &columns, limit, visit),
        }
    }

    /// The rows of a detail view that the statement could read itself.
    fn view(
        &self,
        view: &Detail,
        filter: Option<&Filter>,
        columns: &BTreeSet<String>,
        limit: usize,
        visit: impl FnMut(Vec<JoinedRow>, Hold) -> Result<()>,
    ) -> Result<()> {
        self.require_own_view(view)?;
        if self.places.is_empty() {
            return Ok(());
        }
        self.require_viewed(view, filter)?;
        if !columns.is_subset(&view.columns) {
            return Err(invalid("Invalid detail view projection"));
        }
        self.windows(view, filter, columns, limit, visit)
    }

    fn require_own_view(&self, view: &Detail) -> Result<()> {
        if step::view_stands(
            view.cut == self.database.cut(),
            view.epoch == self.epoch,
            view.places == self.places,
            view.family.ptr_eq(&Arc::downgrade(&self.database.erasures)),
        ) {
            Ok(())
        } else {
            Err(invalid("A detail view requires its own live cut and authorized places"))
        }
    }

    /// The residual of a view reads only what the view kept.
    fn require_viewed(&self, view: &Detail, filter: Option<&Filter>) -> Result<()> {
        let definition = self
            .database
            .state
            .definitions
            .get(&view.table)
            .ok_or_else(|| invalid("Missing detail view definition"))?;
        let Some(residual) = filter else { return Ok(()) };
        residual.check(&definition.def).map_err(|_| invalid("Invalid detail view residual"))?;
        if !residual.references_only(&|column| view.carries(column)) {
            return Err(invalid("Residual requires an omitted detail field"));
        }
        Ok(())
    }

    /// Hand the selected rows of a view on, one held window at a time.
    fn windows(
        &self,
        view: &Detail,
        filter: Option<&Filter>,
        columns: &BTreeSet<String>,
        limit: usize,
        mut visit: impl FnMut(Vec<JoinedRow>, Hold) -> Result<()>,
    ) -> Result<()> {
        let mut selected = Vec::new();
        let mut hold = self.account.empty_hold();
        for row in view.rows.iter().filter(|row| filter.is_none_or(|f| f.matches(row))).take(limit) {
            hold.grow(row.held_bytes() as u64)?;
            selected.push(projected(row, columns));
            if step::window_full(selected.len(), SIDE_LIMIT) {
                visit(std::mem::take(&mut selected), hold)?;
                hold = self.account.empty_hold();
            }
        }
        if !selected.is_empty() {
            visit(selected, hold)?;
        }
        Ok(())
    }

    /// The prefix applies to a single input in typed id order only.
    /// Joined fields use the stable ordinals of `join_chain::column`.
    pub async fn execute(mut self, plan: &Plan, scans: Vec<Scan<'_>>, prefix: Option<usize>) -> Result<Rows> {
        if !step::prefix_stands(self.residual.is_some(), prefix.is_some()) {
            return Err(invalid("Input prefix cannot precede a residual"));
        }
        let mut result = Rows { account: self.account.clone(), rows: Vec::new(), budget: self.account.scoped_admission() };
        let mut output = Output {
            account: self.account.clone(),
            residual: self.residual.take(),
            right: plan.order.last().map(|i| i + 1),
            sink: Sink::Rows(&mut result.rows),
        };
        self.drive(plan, scans, prefix, &mut output, &mut result.budget).await?;
        Ok(result)
    }

    /// Fold across pages and terminal pairs without retaining the joined product.
    /// Key and measure names follow the same qualification as row results.
    pub async fn aggregate(
        mut self,
        plan: &Plan,
        scans: Vec<Scan<'_>>,
        keys: &[String],
        measures: &[Measure],
    ) -> Result<Groups> {
        let mut budget = self.account.scoped_admission();
        let mut fold = AggregateFold::new(keys, measures);
        let mut output = Output {
            account: self.account.clone(),
            residual: self.residual.take(),
            right: plan.order.last().map(|i| i + 1),
            sink: Sink::Groups(&mut fold),
        };
        self.drive(plan, scans, None, &mut output, &mut budget).await?;
        let account = output.account;
        Ok(Groups { account, groups: fold.finish_fragment(), _budget: budget })
    }

    async fn drive(
        self,
        plan: &Plan,
        scans: Vec<Scan<'_>>,
        prefix: Option<usize>,
        output: &mut impl JoinConsumer,
        budget: &mut impl Admission,
    ) -> Result<()> {
        plan.require_inputs(&scans, prefix.is_some())?;
        let mut scans = scans.into_iter();
        let base = scans.next().ok_or_else(|| invalid("Missing base relation"))?;
        let mut right_budget = self.account.scoped_admission();
        let mut partners = Vec::new();
        for (scan, key) in scans.zip(&plan.keys) {
            partners.push(self.partner(scan, key, &mut right_budget).await?);
        }
        let expressions: Vec<_> = plan.keys.iter().map(|key| ScalarExpr::Column(key.left.clone())).collect();
        let stages = vec![TuplePredicate::All(Vec::new()); expressions.len() + 1];
        let traversal = TraversalPlan { steps: plan.steps(&expressions, &partners)?, stages: &stages };
        self.input(base, step::row_bound(prefix), |window, held| {
            traverse(JoinTraversal::<()>::open(window, held, traversal.clone(), &|_| None, self.account.clone())?, output, budget)
        })
        .await?;
        self.current()
    }

    /// Materialize the right side of one join by its key.
    async fn partner(&self, scan: Scan<'_>, key: &Equality, budget: &mut impl Admission) -> Result<MaterializedRight> {
        let mut rows = Vec::new();
        let mut held = self.account.empty_hold();
        self.input(scan, usize::MAX, |window, lease| {
            held.try_absorb(lease)?;
            rows.extend(window);
            Ok(())
        })
        .await?;
        MaterializedRight::new(
            rows,
            &[ScalarExpr::Column(key.right.clone())],
            &|_| None,
            KeyEquality::Standard,
            usize::MAX,
            budget,
        )
    }
}

/// Run a traversal whose partners are all materialized, so that it never asks for a read.
fn traverse(
    mut active: JoinTraversal<'_, ()>, output: &mut impl JoinConsumer, budget: &mut impl Admission,
) -> Result<()> {
    loop {
        match active.advance(output, budget)? {
            TraversalAction::Done => return Ok(()),
            TraversalAction::Progress(_) => continue,
            TraversalAction::ReadBatch { .. } | TraversalAction::ReadRun { .. } | TraversalAction::OverBound => {
                return Err(invalid("Unexpected materialized join action"));
            }
        }
    }
}

/// The next page of a read that has `left` rows to go.
fn page_query(predicate: &Predicate, project: &Projection, left: usize, after: &Option<Keyset>) -> Query {
    let shape = Shape::Rows {
        project: project.clone(),
        order: Vec::new(),
        limit: step::page_limit(left, SIDE_LIMIT),
        after: after.clone(),
    };
    Query { predicate: predicate.clone(), shape, staged: Default::default(), section_after: None }
}

/// The fields of `row` that `columns` names.
fn projected(row: &Row, columns: &BTreeSet<String>) -> JoinedRow {
    row.columns.iter().filter(|(name, _)| columns.contains(*name)).map(|(name, v)| (name.clone(), v.clone())).collect()
}

fn row_bytes(row: &JoinedRow) -> Result<u64> {
    checked_add_bytes(size_of::<JoinedRow>() as u64, checked_fields_bytes(row)?)
}

pub struct Rows {
    account: Account,
    rows: Vec<JoinedRow>,
    budget: HoldAdmission,
}

impl Rows {
    pub fn rows(&self) -> &[JoinedRow] {
        &self.rows
    }
}

pub struct Groups {
    account: Account,
    groups: Vec<GroupFragment>,
    _budget: HoldAdmission,
}

impl Groups {
    pub fn groups(&self) -> &[GroupFragment] {
        &self.groups
    }
}

enum Sink<'a, 'b> {
    Rows(&'a mut Vec<JoinedRow>),
    Groups(&'a mut AggregateFold<'b>),
}

struct Output<'a, 'b> {
    account: Account,
    residual: Option<Expression>,
    sink: Sink<'a, 'b>,
    right: Option<usize>,
}

impl Output<'_, '_> {
    fn admits(&self, tuple: &JoinedRow) -> Result<bool> {
        self.residual.as_ref().map_or(Ok(true), |predicate| predicate.accepts(tuple, &self.account))
    }

    /// The partner of a tuple under its relation, if the plan joins one.
    fn partner<'r>(&self, right: Option<&'r JoinedRow>) -> Result<Option<(usize, &'r JoinedRow)>> {
        match step::pairing(self.right.is_some(), right.is_some()) {
            Pairing::Missing => Err(invalid("Missing inner join partner")),
            Pairing::Alone | Pairing::Joined => Ok(self.right.zip(right)),
        }
    }

    /// A group counts a tuple and gives its bytes back. A row keeps both.
    fn take(&mut self, tuple: JoinedRow, bytes: u64, budget: &mut impl Admission) -> Result<()> {
        match &mut self.sink {
            Sink::Rows(rows) => rows.push(tuple),
            Sink::Groups(fold) => {
                fold.push_repeated(&tuple, LiveRows::ONE, budget)?;
                drop(tuple);
                budget.release(bytes);
            }
        }
        Ok(())
    }
}

/// What a joined tuple holds, with the qualified names of its partner.
fn tuple_bytes(left: &JoinedRow, partner: Option<(usize, &JoinedRow)>) -> Result<u64> {
    let bytes = row_bytes(left)?;
    let Some((index, row)) = partner else { return Ok(bytes) };
    let prefix = checked_mul_bytes(row.len() as u64, join_chain::column(index, "").len() as u64)?;
    checked_add_bytes(bytes, checked_add_bytes(checked_fields_bytes(row)?, prefix)?)
}

fn joined(left: &JoinedRow, partner: Option<(usize, &JoinedRow)>) -> JoinedRow {
    let mut tuple = left.clone();
    if let Some((index, row)) = partner {
        tuple.extend(row.iter().map(|(name, value)| (join_chain::column(index, name), value.clone())));
    }
    tuple
}

impl JoinConsumer for Output<'_, '_> {
    fn accept(&mut self, left: &JoinedRow, right: Option<&JoinedRow>, budget: &mut impl Admission) -> Result<Fold<()>> {
        let groups = matches!(self.sink, Sink::Groups(_));
        if step::folds_in_place(self.right.is_some(), right.is_some(), groups) {
            if self.admits(left)? && let Sink::Groups(fold) = &mut self.sink {
                fold.push_repeated(left, LiveRows::ONE, budget)?;
            }
            return Ok(Fold::Folded(()));
        }
        let partner = self.partner(right)?;
        let bytes = tuple_bytes(left, partner)?;
        budget.charge(bytes)?;
        let tuple = joined(left, partner);
        if self.admits(&tuple)? {
            self.take(tuple, bytes, budget)?;
        } else {
            drop(tuple);
            budget.release(bytes);
        }
        Ok(Fold::Folded(()))
    }
}

/// Borrow projected scalars. The statement only needs the sort key, never
/// a copy of the value or access to the host expression that produced it.
#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
pub enum OrderValue<'a> {
    Null,
    Int(i64),
    Text(&'a str),
    Bool(bool),
}

/// Stable order of a disclosed relation. Supply the least significant
/// column first. Equal values preserve the order of the preceding pass.
/// Scratch is released between columns, the permutation stays funded
/// until the caller has collected the requested page.
pub struct ResultOrder {
    rows: Vec<usize>,
    account: Account,
    _held: Hold,
}

impl ResultOrder {
    pub fn new(account: Account, rows: usize) -> Result<Self> {
        let held = account.hold(checked_mul_bytes(size_of::<usize>() as u64, rows as u64)?)?;
        Ok(Self { rows: (0..rows).collect(), account, _held: held })
    }

    pub fn refine<'a, E: From<Anomaly>>(
        &mut self, values: impl Iterator<Item = std::result::Result<OrderValue<'a>, E>>, descending: bool,
    ) -> std::result::Result<(), E> {
        let count = self.rows.len();
        let stride = size_of::<OrderValue<'a>>() + size_of::<usize>();
        let _scratch = self.account.hold(checked_mul_bytes(stride as u64, count as u64)?)?;
        let keys = column(values, count)?;
        if descending {
            self.rows.sort_by_key(|i| std::cmp::Reverse(keys.get(*i)));
        } else {
            self.rows.sort_by_key(|i| keys.get(*i));
        }
        Ok(())
    }

    pub fn page(&self, offset: usize, limit: usize) -> impl Iterator<Item = usize> + '_ {
        self.rows.iter().copied().skip(offset).take(limit)
    }
}

/// The values of an ordering column, one for each of the `count` rows.
fn column<'a, E: From<Anomaly>>(
    values: impl Iterator<Item = std::result::Result<OrderValue<'a>, E>>, count: usize,
) -> std::result::Result<Vec<OrderValue<'a>>, E> {
    let mut keys = Vec::with_capacity(count);
    for value in values {
        if !step::has_room(keys.len(), count) { return Err(invalid("Long ordering column").into()); }
        keys.push(value?);
    }
    if !step::is_whole(keys.len(), count) { return Err(invalid("Short ordering column").into()); }
    Ok(keys)
}

#[cfg(test)]
mod order_tests {
    use super::*;

    #[test]
    fn stable_pages_and_shared_operator_funding() -> Result<()> {
        let account = Account::new(1024);
        let mut order = ResultOrder::new(account.clone(), 4)?;
        let keys = [OrderValue::Int(1), OrderValue::Int(2), OrderValue::Null, OrderValue::Int(3)];
        order.refine(keys.into_iter().map(Ok::<_, Anomaly>), true)?;
        assert_eq!(order.page(0, 4).collect::<Vec<_>>(), [3, 1, 0, 2]);
        let groups = [OrderValue::Text("a"), OrderValue::Text("b"), OrderValue::Text("a"), OrderValue::Text("b")];
        order.refine(groups.into_iter().map(Ok::<_, Anomaly>), false)?;
        assert_eq!(order.page(1, 2).collect::<Vec<_>>(), [2, 3]);
        assert!(order.refine(keys.into_iter().take(3).map(Ok::<_, Anomaly>), false).is_err());
        let remaining = account.hold(account.remaining())?;
        assert!(order.refine(keys.into_iter().map(Ok::<_, Anomaly>), true).is_err());
        assert_eq!(order.page(0, 4).collect::<Vec<_>>(), [0, 2, 3, 1]);
        drop((order, remaining));
        assert_eq!(account.charged(), 0);
        Ok(())
    }
}
