//! The rewrites that the optimizer may make, and the only way to make one.
//!
//! A `Rewrite` says that its plan answers its query, and only this module can construct one: `same` changes nothing,
//! `then` and `beneath` put rewrites together, and each other constructor is one rule that checks its own conditions.
//! `optimize` chooses which rules to try, where and in which order. It decides nothing about the answer: the relation it
//! hands to a rule is a query, and a relation that no rule made is not a `Rewrite`.
//!
//! A query with an answer does not fail after a rewrite. A predicate that can fail never runs on a row that a selection or
//! a join beneath it leaves out (`selection_step`). The conjuncts of one WHERE may be tested in any order.
//!
//! Lean `RTDB.Query.Plan` lists the same rules (`Rule`) and proves that each allows no answer that its query did not
//! (`rule_refines`), wherever and however often they are made (`Rewrites`, `rewrites_refine`). `RTDB.Query.Failures` has
//! them over predicates that can fail (`Step`), with the conditions that a rule here checks, and proves that the plan fails
//! only if its query could (`step_faithful`, `steps_faithful`). Each rule here names its Lean law. `without_unused_columns`
//! is a whole pass, and `RTDB.Query.Columns` has a law for each operator that it meets.
//! The rules that move tests, reorder joins and fuse bounds build their plans through `test_places`, `join_order` and
//! `one_page`, whose contracts say that no test, column or input is lost or added. That a rule here builds the plan of its
//! Lean namesake is otherwise by reading and by test.

mod columns;
mod decorrelate;
mod equalities;
mod membership;
mod presence;

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};
use rtdb_value::{error::{Anomaly, Result}, value::Value};
use crate::{BinaryOp, ColumnId, Expr, JoinKind, NamedExpr, Relation, RelationNode, join_push, with_children};
use crate::backfill::{beneath_backfill, passes_rows};
use crate::join_order::{Alike, Joins, Part, further_tests, run_of};
use crate::one_page::{Page, one_page};
use crate::test_places::{Place, Placed, Selects, placed, stacked};
use crate::can_fail::{Tests, decides, staged_conjuncts, tested_in_order};
use crate::selection_step::moves_below;
use equalities::{constant_equality, equality_constants, input_equalities};
pub(crate) use equalities::EqualityClasses;
pub(crate) use decorrelate::{apply_as_join, mark_as_join, numbers_rows, select_applied_mark, select_beneath_apply, select_mark, selects_applied_mark};
pub use decorrelate::filtered_left_unnest_source;

/// A plan that answers a query: each answer of `plan` is an allowed answer of `query`.
pub(crate) struct Rewrite { query: Arc<Relation>, plan: Arc<Relation> }

fn broken(message: &'static str) -> Anomaly { Anomaly::from_code(crate::errors::INVALID_RELATION, message) }

impl Rewrite {
    fn to(query: &Arc<Relation>, plan: Arc<Relation>) -> Self {
        debug_assert_eq!(query.schema(), plan.schema());
        Self { query: Arc::clone(query), plan }
    }

    fn of(self, query: &Arc<Relation>) -> Result<Arc<Relation>> {
        if Arc::ptr_eq(&self.query, query) { Ok(self.plan) } else { Err(broken("A rewrite answers another query")) }
    }

    pub fn same(query: &Arc<Relation>) -> Self { Self::to(query, Arc::clone(query)) }

    pub fn plan(&self) -> &Arc<Relation> { &self.plan }

    pub fn into_plan(self) -> Arc<Relation> { self.plan }

    /// Rewrites the plan again.
    pub fn then(self, next: impl FnOnce(&Arc<Relation>) -> Result<Self>) -> Result<Self> {
        let plan = next(&self.plan)?.of(&self.plan)?;
        Ok(Self { query: self.query, plan })
    }

    /// Rewrites each input of the query.
    pub fn beneath(query: &Arc<Relation>, mut rewrite: impl FnMut(&Arc<Relation>) -> Result<Self>) -> Result<Self> {
        Ok(Self::to(query, with_children(query, |input| rewrite(input)?.of(input))?))
    }

    /// Rewrites each node before its inputs, so that what `step` moves into an input is rewritten there again.
    pub fn from_the_root(query: &Arc<Relation>, step: &impl Fn(&Arc<Relation>) -> Result<Self>) -> Result<Self> {
        stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || {
            step(query)?.then(|query| Self::beneath(query, |input| Self::from_the_root(input, step)))
        })
    }

    /// The other walk, which rewrites a plan from its leaves. `step` rewrites each node once its inputs are rewritten, so it
    /// is one local rewrite and never a recursion of its own. `below` gives what an input is told of the nodes above it, or
    /// none for an input that stays as it is.
    ///
    /// The step owes a `Rewrite` of the node it was given, and the walk puts them together with `beneath` and `then`. So the
    /// plan answers the query whichever steps the walk makes (Lean `Plan.rewrites_refine`).
    pub fn from_the_leaves<C: Copy>(
        query: &Arc<Relation>, told: C, below: &impl Fn(&Arc<Relation>, &Arc<Relation>, C) -> Option<C>,
        step: &mut impl FnMut(&Arc<Relation>, C) -> Result<Self>,
    ) -> Result<Self> {
        stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || {
            Self::beneath(query, |input| match below(query, input, told) {
                Some(told) => Self::from_the_leaves(input, told, below, step),
                None => Ok(Self::same(input)),
            })?.then(|query| step(query, told))
        })
    }
}

/// The input and predicate of a selection that may move. A volatile predicate runs once for each row where it stands.
fn selection(query: &Relation) -> Option<(&Arc<Relation>, &Expr)> {
    match query.node() {
        RelationNode::Filter { input, predicate } if !predicate.volatility().is_volatile() => Some((input, predicate)),
        _ => None,
    }
}

fn reads_only(predicate: &Expr, side: &Relation) -> bool {
    let columns = predicate.referenced_columns();
    !columns.is_empty() && columns.iter().all(|id| side.schema().get(*id).is_some())
}

impl Selects<Expr> for Arc<Relation> {
    type Failure = Anomaly;

    fn select(self, predicate: Expr) -> Result<Self> { Ok(Arc::new(self.filter(predicate)?)) }
}

impl Joins<Expr> for Arc<Relation> {
    /// A selection that can fail or that is volatile stays where it is, so it is an input. `decides` holds for a
    /// conjunction exactly where it holds for each conjunct, so a selection that the search made of tests is taken apart.
    fn part(self) -> Part<Expr, Self> {
        match self.node() {
            RelationNode::Join { left, right, condition, .. } if reorderable_join(&self) =>
                Part::Join(Arc::clone(left), Arc::clone(right), condition.clone().map_or_else(Vec::new, conjuncts)),
            RelationNode::Filter { input, predicate } if !predicate.volatility().is_volatile() && decides(predicate) =>
                Part::Select(Arc::clone(input), conjuncts(predicate.clone())),
            _ => Part::Input(self),
        }
    }
}

/// A shared input is the same one wherever it stands.
impl Alike for Arc<Relation> {
    fn alike(&self, other: &Self) -> bool { Arc::ptr_eq(self, other) }
}

impl Alike for Expr {
    fn alike(&self, other: &Self) -> bool { written_alike(self, other) }
}

pub(crate) fn all_of(conjuncts: impl IntoIterator<Item = Expr>) -> Option<Expr> {
    conjuncts.into_iter().reduce(|first, second| Expr::binary(BinaryOp::And, first, second))
}

/// `Rule.selectAll`, `Rule.selectNone`: a constant predicate over any input, or over rows that cannot fail.
pub(crate) fn select_constant(query: &Arc<Relation>) -> Option<Rewrite> {
    let (input, Expr::Literal(value)) = selection(query)? else { return None };
    match value {
        Value::Bool(true) => Some(Rewrite::to(query, Arc::clone(input))),
        Value::Bool(false) | Value::Null
            if matches!(input.node(), RelationNode::Values { rows }
                if rows.iter().flatten().all(|cell| matches!(cell, Expr::Literal(_)))) =>
            Some(Rewrite::to(query, Arc::new(Relation::empty(input.schema().clone())))),
        _ => None,
    }
}

/// `Rule.restateSelection`, `Rule.splitSelection`: a conjunction, with the equalities to constants that it implies, as a
/// stack of selections. The conjunct with the least `order` is tested first, within the stages of `staged_conjuncts`.
pub(crate) fn split_selection<K: Ord>(query: &Arc<Relation>, mut order: impl FnMut(&Expr) -> K) -> Result<Option<Rewrite>> {
    let Some((input, predicate @ Expr::Binary { op: BinaryOp::And, .. })) = selection(query) else { return Ok(None) };
    let mut staged = staged_conjuncts(predicate.clone());
    let known: Vec<_> = staged.iter().map(|(_, conjunct)| conjunct.clone()).collect();
    staged.extend(equality_constants(&known, input.schema()).into_iter().map(|implied| (0, implied)));
    staged.sort_by_cached_key(|(stage, conjunct)| (*stage, order(conjunct)));
    Ok(Some(Rewrite::to(query, stacked(Arc::clone(input), staged.into_iter().map(|(_, conjunct)| conjunct).collect())?)))
}

/// `Rule.mergeSelections`.
pub(crate) fn merge_selections(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let Some((lower, predicate)) = selection(query) else { return Ok(None) };
    let Some((input, existing)) = selection(lower) else { return Ok(None) };
    let Some(predicate) = tested_in_order([existing.clone(), predicate.clone()]) else { return Ok(None) };
    Ok(Some(Rewrite::to(query, Arc::new(Arc::clone(input).filter(predicate)?))))
}

/// `Rule.swapSelections`: the upper predicate then runs on rows that the lower one leaves out.
pub(crate) fn swap_selections(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let Some((lower, predicate)) = selection(query) else { return Ok(None) };
    let Some((input, existing)) = selection(lower) else { return Ok(None) };
    if !moves_below(!decides(predicate), true) { return Ok(None); }
    Ok(Some(Rewrite::to(query, stacked(Arc::clone(input), vec![predicate.clone(), existing.clone()])?)))
}

/// `Rule.selectBelowProject`: every output that the predicate reads is a copy of an input column. `lower` rewrites the
/// moved selection.
pub(crate) fn select_below_projection(query: &Arc<Relation>, lower: impl FnOnce(&Arc<Relation>) -> Result<Rewrite>) -> Result<Option<Rewrite>> {
    let Some((projection, predicate)) = selection(query) else { return Ok(None) };
    let (child, expressions, keeps_inputs) = match projection.node() {
        RelationNode::Project { input, expressions } | RelationNode::Rename { input, expressions, .. } => (input, expressions, false),
        RelationNode::Extend { input, expressions } => (input, expressions, true),
        _ => return Ok(None),
    };
    // A sibling output can fail even when the predicate reads only copies.
    if !passes_rows(expressions) { return Ok(None); }
    let mut sources = BTreeMap::new();
    for id in predicate.referenced_columns() {
        match expressions.iter().find(|named| named.field.id == id) {
            Some(NamedExpr { expr: Expr::Column { id: source, data_type }, .. }) => { sources.insert(id, (*source, data_type.clone())); }
            None if keeps_inputs && child.schema().get(id).is_some() => {}
            _ => return Ok(None),
        }
    }
    let selected = Arc::new(Arc::clone(child).filter(replace(predicate.clone(), &sources))?);
    let selected = lower(&selected)?.of(&selected)?;
    Ok(Some(Rewrite::to(query, with_children(projection, |_| Ok(Arc::clone(&selected)))?)))
}

/// `Rule.restrictBelowProject`: the selection stays, and a weaker one on the stored cells runs below the projection that
/// shows a backfill.
pub(crate) fn restrict_below_projection(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let Some((projection, predicate)) = selection(query) else { return Ok(None) };
    let (RelationNode::Project { input, expressions } | RelationNode::Rename { input, expressions, .. }
        | RelationNode::Extend { input, expressions }) = projection.node() else { return Ok(None) };
    if !passes_rows(expressions) { return Ok(None); }
    let Some(weaker) = beneath_backfill(predicate, expressions) else { return Ok(None) };
    let restricted = Arc::new(Arc::clone(input).filter(weaker)?);
    let projection = with_children(projection, |_| Ok(Arc::clone(&restricted)))?;
    Ok(Some(Rewrite::to(query, Arc::new(projection.filter(predicate.clone())?))))
}

/// `Rule.selectBelowInner`: a column compared with a constant, and the same constant for each column of either side that
/// the join's condition makes equal to it.
pub(crate) fn select_constants_below_join(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let Some((input, predicate)) = selection(query) else { return Ok(None) };
    let RelationNode::Join { left, right, kind: JoinKind::Inner, condition: Some(condition) } = input.node() else { return Ok(None) };
    if condition.volatility().is_volatile() || constant_equality(predicate).is_none()
        || !moves_below(!decides(predicate), true)
        || !(reads_only(predicate, left) || reads_only(predicate, right)) || has_volatile_input(input) {
        return Ok(None);
    }
    let mut known = conjuncts(condition.clone());
    known.push(predicate.clone());
    let implied = equality_constants(&known, input.schema());
    let tests = std::iter::once(predicate.clone()).chain(implied.into_iter().filter(decides))
        .map(|atom| (if reads_only(&atom, left) { Place::Left } else { Place::Right }, atom)).collect();
    let Placed { left, right, .. } = placed(Arc::clone(left), Arc::clone(right), tests)?;
    let node = RelationNode::Join { left, right, kind: JoinKind::Inner, condition: Some(condition.clone()) };
    Ok(Some(Rewrite::to(query, Arc::new(Relation::new(query.schema().clone(), node)?))))
}

/// `Rule.selectBelowJoinLeft`, `Rule.selectBelowJoinRight`: the predicate reads one side, which the join never extends
/// with NULL. A join leaves out the rows that no row of the other side matches.
pub(crate) fn select_below_join(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let Some((input, predicate)) = selection(query) else { return Ok(None) };
    let RelationNode::Join { left, right, kind, condition } = input.node() else { return Ok(None) };
    if condition.as_ref().is_some_and(|condition| condition.volatility().is_volatile()) { return Ok(None); }
    let leaves_out = !matches!(kind, JoinKind::Left | JoinKind::Right | JoinKind::Full | JoinKind::Single);
    if !moves_below(!decides(predicate), leaves_out) { return Ok(None); }
    let place = if reads_only(predicate, left) && join_push::selection_moves(*kind, true) {
        Place::Left
    } else if reads_only(predicate, right) && join_push::selection_moves(*kind, false) {
        Place::Right
    } else {
        return Ok(None);
    };
    let Placed { left, right, .. } = placed(Arc::clone(left), Arc::clone(right), vec![(place, predicate.clone())])?;
    let node = RelationNode::Join { left, right, kind: *kind, condition: condition.clone() };
    Ok(Some(Rewrite::to(query, Arc::new(Relation::new(query.schema().clone(), node)?))))
}

/// `Rule.selectIntoCondition`: a predicate over the pairs of an inner join. The condition would be asked for the pairs that
/// it leaves out.
pub(crate) fn select_into_condition(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let Some((input, predicate)) = selection(query) else { return Ok(None) };
    let RelationNode::Join { left, right, kind: JoinKind::Inner | JoinKind::Cross, condition } = input.node() else { return Ok(None) };
    if condition.as_ref().is_some_and(|condition| condition.volatility().is_volatile()) || !reads_only(predicate, input)
        || !moves_below(!decides(predicate), condition.is_some()) { return Ok(None); }
    let condition = all_of(condition.iter().cloned().chain([predicate.clone()]));
    Ok(Some(Rewrite::to(query, Arc::new(Relation::join(Arc::clone(left), Arc::clone(right), JoinKind::Inner, condition)?))))
}

/// `Rule.selectBelowExpand`: the predicate reads only the row that is expanded. `lower` rewrites the moved selection.
pub(crate) fn select_below_unnest(query: &Arc<Relation>, lower: impl FnOnce(&Arc<Relation>) -> Result<Rewrite>) -> Result<Option<Rewrite>> {
    let Some((unnest, predicate)) = selection(query) else { return Ok(None) };
    let RelationNode::Unnest { input, outer, .. } = unnest.node() else { return Ok(None) };
    // Without `outer`, a row whose list has no element is left out.
    if !reads_only(predicate, input) || !moves_below(!decides(predicate), !*outer) { return Ok(None); }
    let selected = Arc::new(Arc::clone(input).filter(predicate.clone())?);
    let selected = lower(&selected)?.of(&selected)?;
    Ok(Some(Rewrite::to(query, with_children(unnest, |_| Ok(Arc::clone(&selected)))?)))
}

/// `Rule.mergeSelections`, in a scan: a scan holds one predicate for each column, and behind them those that can fail, in
/// the order that they came in. `tested_in_order` keeps each from the rows that an earlier one leaves out.
pub(crate) fn select_in_scan(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let Some((input, predicate)) = selection(query) else { return Ok(None) };
    let RelationNode::Scan(scan) = input.node() else { return Ok(None) };
    let columns = predicate.referenced_columns();
    if columns.len() != 1 { return Ok(None); }
    let mut scan = scan.clone();
    if scan.predicates.iter().any(|existing| existing.referenced_columns() == columns && conjuncts(existing.clone()).contains(predicate)) {
        return Ok(Some(Rewrite::to(query, Arc::clone(input))));
    }
    let total = decides(predicate);
    match scan.predicates.iter_mut().find(|existing| total && existing.referenced_columns() == columns && decides(existing)) {
        Some(existing) => *existing = Expr::binary(BinaryOp::And, predicate.clone(), existing.clone()),
        None => scan.predicates.push(predicate.clone()),
    }
    scan.predicates.sort_by_cached_key(|predicate| if decides(predicate) {
        (false, scan.columns.iter().position(|field| predicate.referenced_columns().contains(&field.id)))
    } else {
        (true, None)
    });
    Ok(Some(Rewrite::to(query, Arc::new(Relation::new(input.schema().clone(), RelationNode::Scan(scan))?))))
}

/// `Rule.selectMembership`: a row whose id is in a short list of constants, as a disjunction of equalities.
pub(crate) fn select_membership(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let Some((marked, Expr::Column { id, .. })) = selection(query) else { return Ok(None) };
    let RelationNode::Mark { input, dependent, arguments, condition: None, comparison, output } = marked.node() else { return Ok(None) };
    if !arguments.is_empty() || *id != output.id { return Ok(None); }
    let Some(disjunction) = membership::id_in_mark_disjunction(input, dependent, comparison) else { return Ok(None) };
    let selected = Arc::new(Arc::clone(input).filter(disjunction)?);
    let mark = NamedExpr { field: output.clone(), expr: Expr::Literal(Value::Bool(true)) };
    Ok(Some(Rewrite::to(query, Arc::new(selected.extend(vec![mark])?))))
}

/// `Rule.restateCondition`, `Rule.conditionIntoLeft`, `Rule.conditionIntoRight`: each conjunct that reads one side runs in
/// it, where the join does not keep that side whole. One that can fail stays, because the other side can have no row at
/// all, and then no pair asks it. An inner join first gains the equalities to constants that its
/// condition and its inputs imply.
pub(crate) fn condition_below_join(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let RelationNode::Join { left, right, kind, condition } = query.node() else { return Ok(None) };
    if condition.as_ref().is_some_and(|condition| condition.volatility().is_volatile()) { return Ok(None); }
    let mut atoms = condition.clone().map_or_else(Vec::new, conjuncts);
    if *kind == JoinKind::Inner && !has_volatile_input(left) && !has_volatile_input(right) {
        let mut known = atoms.clone();
        input_equalities(left, &mut known);
        input_equalities(right, &mut known);
        atoms.extend(equality_constants(&known, &left.schema().concat(right.schema())?));
    }
    let tests = atoms.into_iter().map(|atom| {
        let place = if !moves_below(!decides(&atom), true) { Place::Above }
            else if join_push::condition_moves(*kind, true) && reads_only(&atom, left) { Place::Left }
            else if join_push::condition_moves(*kind, false) && reads_only(&atom, right) { Place::Right }
            else { Place::Above };
        (place, atom)
    }).collect();
    let Placed { left, right, above } = placed(Arc::clone(left), Arc::clone(right), tests)?;
    let condition = all_of(above);
    let kind = if *kind == JoinKind::Inner && condition.is_none() { JoinKind::Cross } else { *kind };
    Ok(Some(Rewrite::to(query, Arc::new(Relation::join(left, right, kind, condition)?))))
}

/// Whether two conditions are written alike. A NaN equals none, so an expression that holds one does not equal its copy, and
/// is compared as text.
fn written_alike(first: &Expr, second: &Expr) -> bool {
    first == second || !first.eq(&first.clone()) && format!("{first:?}") == format!("{second:?}")
}

/// `Rule.joinComm`, `Rule.joinAssoc`: a run of inner joins in another order.
///
/// The order comes from a search that this function does not trust. `further_tests` holds `plan` to the same inputs and the
/// same tests, each as often. Each further test must be an equality that those imply, and `plan` must return the query's
/// columns.
pub(crate) fn joins_reordered(query: &Arc<Relation>, plan: &Arc<Relation>) -> Result<Rewrite> {
    if Arc::ptr_eq(query, plan) { return Ok(Rewrite::same(query)); }
    let wrong = || broken("A join order lost an input or a condition");
    // A projection that only puts the columns back in their order.
    let joined = match plan.node() {
        RelationNode::Project { input, expressions } if expressions.iter().all(|named| named.expr == named.field.expression()) => input,
        _ => plan,
    };
    let run = run_of(Arc::clone(query));
    let classes = EqualityClasses::new(&run.tests, query.schema());
    let further = further_tests(run, Arc::clone(joined)).ok_or_else(wrong)?;
    if !further.iter().all(|test| classes.imply(test)) || plan.schema() != query.schema() { return Err(wrong()); }
    Ok(Rewrite::to(query, Arc::clone(plan)))
}

/// `Rule.fuseProjects`: a projection that only picks distinct columns of a projection is part of it.
pub(crate) fn fuse_projections(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let RelationNode::Project { input, expressions } = query.node() else { return Ok(None) };
    let Some((input, expressions)) = superseded(expressions, input) else { return Ok(None) };
    let node = RelationNode::Project { input, expressions };
    Ok(Some(Rewrite::to(query, Arc::new(Relation::new(query.schema().clone(), node)?))))
}

/// The same sort in the form that holds a bound.
pub(crate) fn sort_with_no_bound(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let RelationNode::Sort { input, order_by } = query.node() else { return Ok(None) };
    let node = RelationNode::SortLimit { input: Arc::clone(input), order_by: order_by.clone(), offset: None, fetch: None };
    Ok(Some(Rewrite::to(query, Arc::new(Relation::new(query.schema().clone(), node)?))))
}

/// The same bound in the form that holds a sort.
pub(crate) fn bound_with_no_sort(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let RelationNode::Limit { input, offset, fetch } = query.node() else { return Ok(None) };
    let node = RelationNode::SortLimit { input: Arc::clone(input), order_by: Vec::new(), offset: offset.clone(), fetch: fetch.clone() };
    Ok(Some(Rewrite::to(query, Arc::new(Relation::new(query.schema().clone(), node)?))))
}

/// `Rule.fuseSlices`.
pub(crate) fn fuse_bounds(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let RelationNode::Limit { input, offset, fetch } = query.node() else { return Ok(None) };
    let RelationNode::SortLimit { input, order_by, offset: inner, fetch: counted } = input.node() else { return Ok(None) };
    let page = Page { input: Arc::clone(input), order_by: order_by.clone(), offset: inner.clone(), fetch: counted.clone() };
    let Some(Page { input, order_by, offset, fetch }) = one_page(offset.clone(), fetch.clone(), page) else { return Ok(None) };
    let node = RelationNode::SortLimit { input, order_by, offset, fetch };
    Ok(Some(Rewrite::to(query, Arc::new(Relation::new(query.schema().clone(), node)?))))
}

/// `Rule.sliceBelowProject`: a positional BatchProject copies one output per input without running a scalar, and a shown
/// backfill fails for no row. Even an immutable computation can fail on a row discarded by OFFSET.
pub(crate) fn bound_below_projection(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let RelationNode::Limit { input: projection, offset, fetch } = query.node() else { return Ok(None) };
    let (RelationNode::Project { input, expressions } | RelationNode::Rename { input, expressions, .. }
        | RelationNode::Extend { input, expressions }) = projection.node() else { return Ok(None) };
    if !passes_rows(expressions) { return Ok(None); }
    let bounded = Arc::new(Arc::clone(input).limit(offset.clone(), fetch.clone())?);
    Ok(Some(Rewrite::to(query, with_children(projection, |_| Ok(Arc::clone(&bounded)))?)))
}

/// `Aggregates.count_reads_presence`: a scan gives only the presence of a column that `COUNT` alone reads.
pub(crate) fn count_presence(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let RelationNode::Aggregate { input, groups, aggregates } = query.node() else { return Ok(None) };
    match presence::of_counted_columns(input, groups, aggregates)? {
        Some((input, aggregates)) => {
            let node = RelationNode::Aggregate { input, groups: groups.clone(), aggregates };
            Ok(Some(Rewrite::to(query, Arc::new(Relation::new(query.schema().clone(), node)?))))
        }
        None => Ok(None),
    }
}

/// `Columns.a_pruned_plan_refines`: drops each column that nothing above it reads.
pub(crate) fn without_unused_columns(query: &Arc<Relation>) -> Result<Rewrite> {
    let plan = columns::prune(Arc::clone(query), &query.schema().ids())?;
    if plan.schema() != query.schema() { return Err(broken("A plan without its unused columns lost a column that is read")); }
    Ok(Rewrite::to(query, plan))
}

/// `Rule.restateCondition`: a condition whose tests stand in stages (`Tests::condition`) as conjuncts, so that a join finds
/// its keys and each conjunct moves on its own.
pub(crate) fn condition_by_conjuncts(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let mut node = match query.node() {
        node @ (RelationNode::Join { .. } | RelationNode::Mark { .. }) => node.clone(),
        _ => return Ok(None),
    };
    let (RelationNode::Join { condition, .. } | RelationNode::Mark { condition, .. }) = &mut node else { return Ok(None) };
    let Some(tests) = condition.clone().map(Tests::of).filter(Tests::in_stages) else { return Ok(None) };
    *condition = all_of(tests.into_conjuncts());
    Ok(Some(Rewrite::to(query, Arc::new(Relation::new(query.schema().clone(), node)?))))
}

/// Folds a projection that only selects distinct columns of an inner projection into that inner projection.
fn superseded(outer: &[NamedExpr], input: &Arc<Relation>) -> Option<(Arc<Relation>, Vec<NamedExpr>)> {
    let RelationNode::Project { input: inner_input, expressions: inner } = input.node() else { return None; };
    let mut used = BTreeSet::new();
    let expressions = outer.iter().map(|named| {
        let Expr::Column { id, data_type } = &named.expr else { return None; };
        let source = inner.iter().find(|source| source.field.id == *id && source.field.data_type == *data_type && named.field.data_type == *data_type)?;
        used.insert(*id).then(|| NamedExpr { field: named.field.clone(), expr: source.expr.clone() })
    }).collect::<Option<Vec<_>>>()?;
    Some((Arc::clone(inner_input), expressions))
}

fn replace(mut expression: Expr, columns: &BTreeMap<ColumnId, (ColumnId, rtdb_value::logical::LogicalType)>) -> Expr {
    expression.rewrite(&mut |expression| match expression {
        Expr::Column { id, data_type } => {
            if let Some((replacement, ty)) = columns.get(id) {
                *id = *replacement;
                *data_type = ty.clone();
            }
        }
        Expr::RowCopy(fields) => {
            for field in fields {
                if let Some((id, ty)) = columns.get(&field.id) {
                    field.id = *id;
                    field.data_type = ty.clone();
                }
            }
        }
        _ => {}
    });
    expression
}

pub(crate) fn conjuncts(predicate: Expr) -> Vec<Expr> {
    let mut atoms = Vec::new();
    let mut pending = vec![predicate];
    while let Some(expr) = pending.pop() {
        match expr {
            Expr::Binary { op: BinaryOp::And, left, right } => { pending.push(*right); pending.push(*left); }
            _ => atoms.push(expr),
        }
    }
    atoms
}

pub(crate) fn has_volatile_input(relation: &Relation) -> bool {
    let mut pending = vec![relation];
    let mut seen = std::collections::BTreeSet::new();
    while let Some(relation) = pending.pop() {
        if !seen.insert(std::ptr::from_ref(relation)) { continue; }
        if relation.expressions().into_iter().any(|expr| expr.volatility().is_volatile()) { return true; }
        if let RelationNode::Reference { binding } = relation.node() {
            pending.push(&binding.relation);
        }
        pending.extend(relation.children().into_iter().map(Arc::as_ref));
    }
    false
}

/// A join whose condition can fail keeps its place: in another order it would be asked for pairs that a join leaves out.
pub(crate) fn reorderable_join(relation: &Relation) -> bool {
    matches!(relation.node(), RelationNode::Join { kind: JoinKind::Inner | JoinKind::Cross, condition, .. }
        if !condition.as_ref().is_some_and(|expr| expr.volatility().is_volatile() || !decides(expr)))
}
