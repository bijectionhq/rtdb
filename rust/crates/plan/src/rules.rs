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
//! `rule_shapes` holds the rules whose plan is under contract: each takes the query apart, checks the conditions and builds
//! the shape that its Lean namesake names. `join_order` does so for a run of joins. `verification/rtdb/plan_rules.tsv`
//! pairs each rule with its contract and its law. A rule whose plan were by reading alone would stand there as `open`.

mod columns;
mod decorrelate;
mod equalities;
mod membership;
mod presence;

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};
use rtdb_value::{error::{Anomaly, Result}, value::Value};
use crate::{BinaryOp, ColumnId, Expr, JoinKind, NamedExpr, Relation, RelationNode, Schema, SortExpr, with_children};
use crate::backfill::{beneath_backfill, passes_rows};
use crate::join_order::{Alike, Joins, Part, further_tests, run_of};
use crate::key_sides::{Operand, Side, key_side, side_of};
use crate::output_sources::{self, Drawn, Output};
use crate::plan_shape::{Parts, Plans, Selects, Shown};
use crate::rule_shapes;
use crate::can_fail::{Tests, decides};
use equalities::{constant_equality, equality_constants, input_equalities};
pub(crate) use equalities::EqualityClasses;
pub(crate) use decorrelate::{apply_as_join, mark_as_join, numbers_rows, select_applied_mark, select_beneath_apply, select_mark, selects_applied_mark};
pub(crate) use columns::without_unused_columns;
pub(crate) use membership::failing_candidates_apart;
pub(crate) use presence::count_presence;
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
        RelationNode::Filter { input, predicate } if !predicate.is_volatile() => Some((input, predicate)),
        _ => None,
    }
}

/// The input and the expressions of a projection, and whether it also gives the input's columns.
fn projection(relation: &Relation) -> Option<(&Arc<Relation>, &[NamedExpr], bool)> {
    match relation.node() {
        RelationNode::Project { input, expressions } | RelationNode::Rename { input, expressions, .. } => Some((input, expressions, false)),
        RelationNode::Extend { input, expressions } => Some((input, expressions, true)),
        _ => None,
    }
}

/// How dear a test is: the columns that it reads, and its size.
pub(crate) fn selection_order(predicate: &Expr) -> (usize, usize) {
    let mut nodes = 0;
    predicate.visit(&mut |_| nodes += 1);
    (predicate.referenced_columns().len(), nodes)
}

fn reads_only(predicate: &Expr, side: &Relation) -> bool {
    let columns = predicate.referenced_columns();
    !columns.is_empty() && columns.iter().all(|id| side.schema().get(*id).is_some())
}

impl Parts for Arc<Relation> {
    type Test = Expr;
    type Order = Vec<SortExpr>;
    type Bound = Expr;
    type Failure = Anomaly;
}

/// Verus does not read a relation. So this stands for what the rules say of it, and no proof opens it.
#[cfg(verus_keep_ghost)]
impl crate::plan_shape::Shaped for Arc<Relation> {
    fn shape(&self) -> crate::plan_shape::Shape<Self> { unimplemented!() }
    fn rest(&self) -> vstd::prelude::int { unimplemented!() }
    fn columns(&self) -> vstd::prelude::Seq<vstd::prelude::int> { unimplemented!() }
    fn fixed(&self) -> bool { unimplemented!() }
    fn reads(_: Expr) -> vstd::prelude::Set<vstd::prelude::int> { unimplemented!() }
    fn total(_: Expr) -> bool { unimplemented!() }
    fn steady(_: Expr) -> bool { unimplemented!() }
    fn conjuncts(_: Expr) -> vstd::prelude::Seq<Expr> { unimplemented!() }
    fn implied(_: Expr, _: Option<Expr>, _: Self, _: Self) -> bool { unimplemented!() }
    fn both_reads(_: Expr, _: Expr) { unimplemented!() }
    fn then_reads(_: Expr, _: Expr) { unimplemented!() }
    fn a_selection_keeps_the_columns(&self) { unimplemented!() }
    fn a_selection_binds(&self) { unimplemented!() }
    fn no_order() -> Vec<SortExpr> { unimplemented!() }
    fn always(_: Expr, _: bool) -> bool { unimplemented!() }
    fn splits(_: Expr, _: vstd::prelude::Seq<Expr>, _: Option<Expr>) -> bool { unimplemented!() }
    fn follows(_: Expr, _: vstd::prelude::Seq<Expr>) -> bool { unimplemented!() }
    fn copies(&self) -> bool { unimplemented!() }
    fn read_through(&self, _: Expr, _: Expr) -> bool { unimplemented!() }
    fn read_weaker(&self, _: Expr, _: Expr) -> bool { unimplemented!() }
    fn composes(_: Self, _: Self, _: Self) -> bool { unimplemented!() }
    fn keeps_draws(&self, _: Self) -> bool { unimplemented!() }
    fn says_member(&self, _: Expr, _: Expr) -> bool { unimplemented!() }
    fn shows_true_mark(&self, _: Self) -> bool { unimplemented!() }
    fn restated(_: Option<Expr>, _: Option<Expr>) -> bool { unimplemented!() }
}

impl Selects for Arc<Relation> {
    fn select(self, test: Expr) -> Result<Self> { Ok(Arc::new(self.filter(test)?)) }
}

/// The relation as the contracts of `rule_shapes` see it. Each function says no more than its contract in `plan_shape`.
impl Plans for Arc<Relation> {
    fn shown(&self) -> Shown<'_, Self> {
        match self.node() {
            RelationNode::Filter { input, predicate } => Shown::Select { test: predicate, input },
            RelationNode::Join { left, right, kind, condition } => Shown::Join { kind: *kind, on: condition, left, right },
            RelationNode::Apply { input, dependent, kind, .. } => Shown::Apply { kind: *kind, input, dependent },
            RelationNode::Mark { input, dependent, condition, .. } => Shown::Mark { input, dependent, on: condition },
            RelationNode::Project { input, .. } | RelationNode::Rename { input, .. } | RelationNode::Extend { input, .. } =>
                Shown::Project { input },
            RelationNode::Unnest { input, outer, .. } => Shown::Expand { outer: *outer, input },
            RelationNode::Sort { input, order_by } => Shown::Sort { order: order_by, input },
            RelationNode::Limit { input, offset, fetch } => Shown::Slice { offset, fetch, input },
            RelationNode::SortLimit { input, order_by, offset, fetch } => Shown::Page { order: order_by, offset, fetch, input },
            RelationNode::Values { rows } => Shown::Rows {
                none: rows.is_empty(), known: rows.iter().flatten().all(|cell| matches!(cell, Expr::Literal(_))),
            },
            RelationNode::Scan(scan) => Shown::Scan { tests: &scan.predicates },
            _ => Shown::Other,
        }
    }

    fn same(&self) -> Self { Arc::clone(self) }

    fn same_test(test: &Expr) -> Expr { test.clone() }

    fn is_fixed(&self) -> bool { !has_volatile_input(self) }

    fn never_fails(test: &Expr) -> bool { decides(test) }

    fn is_steady(test: &Expr) -> bool { !test.is_volatile() }

    fn alone_reads(&self, test: &Expr) -> bool { reads_only(test, self) }

    fn compares_constant(test: &Expr) -> bool { constant_equality(test).is_some() }

    fn taken_apart(test: &Expr) -> Vec<Expr> { conjuncts(test.clone()) }

    /// The equalities of columns with constants. With `inputs`, those of the inputs count too.
    fn further(on: &Option<Expr>, left: &Self, right: &Self, inputs: bool) -> Result<Vec<Expr>> {
        let mut known = on.clone().map_or_else(Vec::new, conjuncts);
        if inputs {
            input_equalities(left, &mut known);
            input_equalities(right, &mut known);
        }
        Ok(equality_constants(&known, &left.schema().concat(right.schema())?))
    }

    fn join(kind: JoinKind, on: Option<Expr>, left: Self, right: Self) -> Result<Self> {
        Ok(Arc::new(Relation::join(left, right, kind, on)?))
    }

    fn over_both(&self, input: Self, dependent: Self) -> Result<Self> {
        let mut node = self.node().clone();
        if let RelationNode::Apply { input: old, dependent: other, .. } | RelationNode::Mark { input: old, dependent: other, .. } = &mut node {
            (*old, *other) = (input, dependent);
        }
        Ok(Arc::new(Relation::new(self.schema().clone(), node)?))
    }

    fn over(&self, input: Self) -> Result<Self> { with_children(self, |_| Ok(Arc::clone(&input))) }

    fn under(&self, on: Option<Expr>) -> Result<Self> {
        let mut node = self.node().clone();
        if let RelationNode::Join { condition, .. } | RelationNode::Mark { condition, .. } = &mut node { *condition = on; }
        Ok(Arc::new(Relation::new(self.schema().clone(), node)?))
    }

    fn with_tests(&self, tests: Vec<Expr>) -> Result<Self> {
        let mut node = self.node().clone();
        if let RelationNode::Scan(scan) = &mut node { scan.predicates = tests; }
        Ok(Arc::new(Relation::new(self.schema().clone(), node)?))
    }

    fn page(order: Vec<SortExpr>, offset: Option<Expr>, fetch: Option<Expr>, input: Self) -> Result<Self> {
        let schema = input.schema().clone();
        Ok(Arc::new(Relation::new(schema, RelationNode::SortLimit { input, order_by: order, offset, fetch })?))
    }

    fn slice(offset: Option<Expr>, fetch: Option<Expr>, input: Self) -> Result<Self> { Ok(Arc::new(input.limit(offset, fetch)?)) }

    fn no_rows(&self) -> Self { Arc::new(Relation::empty(self.schema().clone())) }

    fn same_order(order: &Vec<SortExpr>) -> Vec<SortExpr> { order.clone() }

    fn same_bound(bound: &Option<Expr>) -> Option<Expr> { bound.clone() }

    fn unordered() -> Vec<SortExpr> { Vec::new() }

    fn constant(test: &Expr) -> Option<bool> {
        match test {
            Expr::Literal(Value::Bool(passes)) => Some(*passes),
            Expr::Literal(Value::Null) => Some(false),
            _ => None,
        }
    }

    fn split(&self, test: &Expr) -> (Vec<Expr>, Option<Expr>) {
        let (partial, total) = Tests::of(test.clone()).split(|conjunct| !decides(conjunct));
        (total.each().cloned().collect(), partial.condition())
    }

    fn consequences(&self, from: &Vec<Expr>) -> Vec<Expr> { equality_constants(from, self.schema()) }

    fn cheapest_first(mut tests: Vec<Expr>) -> Vec<Expr> {
        tests.sort_by_cached_key(selection_order);
        tests
    }

    fn by_column(&self, mut tests: Vec<Expr>) -> Vec<Expr> {
        tests.sort_by_cached_key(|test| if decides(test) {
            (false, self.schema().fields().iter().position(|field| test.referenced_columns().contains(&field.id)))
        } else {
            (true, None)
        });
        tests
    }

    fn reads_one(test: &Expr) -> bool { test.referenced_columns().len() == 1 }

    fn read_alike(test: &Expr, other: &Expr) -> bool { test.referenced_columns() == other.referenced_columns() }

    fn holds(within: &Expr, test: &Expr) -> bool { conjuncts(within.clone()).contains(test) }

    fn is_copying(&self) -> bool { projection(self).is_some_and(|(_, expressions, _)| passes_rows(expressions)) }

    /// Each output that the test reads is a copy of an input column.
    fn beneath(&self, test: &Expr) -> Option<Expr> {
        let (input, expressions, keeps_inputs) = projection(self)?;
        let reads: Vec<_> = test.referenced_columns().into_iter().map(|id| id.0).collect();
        let outputs: Vec<_> = expressions.iter()
            .map(|named| Output { id: named.field.id.0, copy_of: named.expr.direct_column_id().map(|id| id.0) }).collect();
        let inputs: Vec<_> = input.schema().fields().iter().map(|field| field.id.0).collect();
        let found = output_sources::sources(&reads, &outputs, &inputs, keeps_inputs)?;
        // The type of a column that is passed on stays what it is.
        let types = |id: u32| expressions.iter().find(|named| named.field.id.0 == id).map(|named| named.expr.data_type());
        let sources = found.into_iter().filter_map(|(read, source)| Some((ColumnId(read), (ColumnId(source), types(read)?)))).collect();
        Some(replace(test.clone(), &sources))
    }

    fn weaker_beneath(&self, test: &Expr) -> Option<Expr> { beneath_backfill(test, projection(self)?.1) }

    fn by_conjuncts(on: &Option<Expr>) -> Option<Option<Expr>> {
        on.clone().map(Tests::of).filter(Tests::in_stages).map(|tests| all_of(tests.into_conjuncts()))
    }

    fn keeps_each_draw(&self, lower: &Self) -> bool {
        let (Some((_, expressions, _)), Some((_, inner, _))) = (projection(self), projection(lower)) else { return false };
        let read: BTreeSet<_> = expressions.iter().flat_map(|named| named.expr.referenced_columns()).map(|id| id.0).collect();
        let read: Vec<_> = read.into_iter().collect();
        let drawn: Vec<_> = inner.iter().map(|named| Drawn { id: named.field.id.0, volatile: named.expr.is_volatile() }).collect();
        output_sources::reads_each_draw(&drawn, &read)
    }

    fn picked_from(&self, inner: &Self) -> Result<Option<Self>> {
        let RelationNode::Project { expressions, .. } = self.node() else { return Ok(None) };
        let Some((input, expressions)) = superseded(expressions, inner) else { return Ok(None) };
        Ok(Some(Arc::new(Relation::new(self.schema().clone(), RelationNode::Project { input, expressions })?)))
    }

    /// The id of the row is in a short list of constants: a disjunction of equalities.
    fn member_test(&self, test: &Expr) -> Option<Expr> {
        let Expr::Column { id, .. } = test else { return None };
        let RelationNode::Mark { input, dependent, arguments, condition: None, comparison, output } = self.node() else { return None };
        if !arguments.is_empty() || *id != output.id { return None; }
        membership::id_in_mark_disjunction(input, dependent, comparison)
    }

    fn with_true_mark(&self, selected: Self) -> Result<Self> {
        let RelationNode::Mark { output, .. } = self.node() else { return Err(broken("A mark lost its column")) };
        let mark = NamedExpr { field: output.clone(), expr: Expr::Literal(Value::Bool(true)) };
        Ok(Arc::new(selected.extend(vec![mark])?))
    }
}

/// Verus does not read a relation. So this stands for the run of joins that it is, and no proof opens it.
#[cfg(verus_keep_ghost)]
impl crate::join_order::Jointed<Expr> for Arc<Relation> {
    fn shown(&self) -> crate::join_order::Shown<Expr, Self> { unimplemented!() }
    fn height(&self) -> vstd::prelude::nat { unimplemented!() }
    fn falls(&self) { unimplemented!() }
}

impl Joins<Expr> for Arc<Relation> {
    /// A selection that can fail or that is volatile stays where it is, so it is an input. `decides` holds for a
    /// conjunction exactly where it holds for each conjunct, so a selection that the search made of tests is taken apart.
    fn part(self) -> Part<Expr, Self> {
        match self.node() {
            RelationNode::Join { left, right, condition, .. } if reorderable_join(&self) =>
                Part::Join(Arc::clone(left), Arc::clone(right), condition.clone().map_or_else(Vec::new, conjuncts)),
            RelationNode::Filter { input, predicate } if !predicate.is_volatile() && decides(predicate) =>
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
    fn alike(&self, other: &Self) -> bool { self == other }
}

pub(crate) fn all_of(conjuncts: impl IntoIterator<Item = Expr>) -> Option<Expr> {
    conjuncts.into_iter().reduce(|first, second| Expr::binary(BinaryOp::And, first, second))
}

/// `Rule.selectAll`, `Rule.selectNone`: a constant predicate over any input, or over rows that cannot fail.
pub(crate) fn select_constant(query: &Arc<Relation>) -> Option<Rewrite> {
    rule_shapes::select_constant(query).map(|plan| Rewrite::to(query, plan))
}

/// `Rule.restateSelection`, `Rule.splitSelection`: a conjunction, with the equalities to constants that it implies, as a
/// stack of selections, the least `selection_order` lowest. Those that can fail stay one selection, above the others and in
/// the stages of `staged_conjuncts`: a row for which one of them is false must not fail for another one.
pub(crate) fn split_selection(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    Ok(rule_shapes::split_selection(query)?.map(|plan| Rewrite::to(query, plan)))
}

/// `Rule.mergeSelections`.
pub(crate) fn merge_selections(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    Ok(rule_shapes::merge_selections(query)?.map(|plan| Rewrite::to(query, plan)))
}

/// `Rule.swapSelections`: the upper predicate then runs on rows that the lower one leaves out.
pub(crate) fn swap_selections(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    Ok(rule_shapes::swap_selections(query)?.map(|plan| Rewrite::to(query, plan)))
}

/// `Rule.selectBelowProject`: every output that the predicate reads is a copy of an input column.
pub(crate) fn select_below_projection(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    Ok(rule_shapes::select_below_projection(query)?.map(|plan| Rewrite::to(query, plan)))
}

/// `Rule.restrictBelowProject`: the selection stays, and a weaker one on the stored cells runs below the projection that
/// shows a backfill.
pub(crate) fn restrict_below_projection(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    Ok(rule_shapes::restrict_below_projection(query)?.map(|plan| Rewrite::to(query, plan)))
}

/// `Rule.selectBelowInner`: a column compared with a constant, and the same constant for each column of either side that
/// the join's condition makes equal to it.
pub(crate) fn select_constants_below_join(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    Ok(rule_shapes::select_constants_below_join(query)?.map(|plan| Rewrite::to(query, plan)))
}

/// `Rule.selectBelowJoinLeft`, `Rule.selectBelowJoinRight`: the predicate reads one side, which the join never extends
/// with NULL. A join leaves out the rows that no row of the other side matches.
pub(crate) fn select_below_join(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    Ok(rule_shapes::select_below_join(query)?.map(|plan| Rewrite::to(query, plan)))
}

/// `Rule.selectIntoCondition`: a predicate over the pairs of an inner join. The condition would be asked for the pairs that
/// it leaves out.
pub(crate) fn select_into_condition(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    Ok(rule_shapes::select_into_condition(query)?.map(|plan| Rewrite::to(query, plan)))
}

/// `Rule.selectBelowExpand`: the predicate reads only the row that is expanded.
pub(crate) fn select_below_unnest(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    Ok(rule_shapes::select_below_unnest(query)?.map(|plan| Rewrite::to(query, plan)))
}

/// `Rule.mergeSelections`, in a scan: a scan holds one predicate for each column, and behind them those that can fail, in
/// the order that they came in. `tested_in_order` keeps each from the rows that an earlier one leaves out.
pub(crate) fn select_in_scan(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    Ok(rule_shapes::select_in_scan(query)?.map(|plan| Rewrite::to(query, plan)))
}

/// `Rule.selectMembership`: a row whose id is in a short list of constants, as a disjunction of equalities.
pub(crate) fn select_membership(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    Ok(rule_shapes::select_membership(query)?.map(|plan| Rewrite::to(query, plan)))
}

/// `Rule.restateCondition`, `Rule.conditionIntoLeft`, `Rule.conditionIntoRight`: each conjunct that reads one side runs in
/// it, where the join does not keep that side whole. One that can fail stays, because the other side can have no row at
/// all, and then no pair asks it. An inner join first gains the equalities to constants that its
/// condition and its inputs imply.
pub(crate) fn condition_below_join(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    Ok(rule_shapes::condition_below_join(query)?.map(|plan| Rewrite::to(query, plan)))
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
    if run.tests.iter().any(Expr::is_volatile) { return Err(wrong()); }
    let classes = EqualityClasses::new(&run.tests, query.schema());
    let further = further_tests(run, Arc::clone(joined)).ok_or_else(wrong)?;
    if !further.iter().all(|test| classes.imply(test)) || plan.schema() != query.schema() { return Err(wrong()); }
    Ok(Rewrite::to(query, Arc::clone(plan)))
}

/// `Rule.fuseProjects`: a projection that only picks distinct columns of a projection is part of it.
pub(crate) fn fuse_projections(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    Ok(rule_shapes::fuse_projections(query)?.map(|plan| Rewrite::to(query, plan)))
}

/// `Rule.sliceNothing`: the same sort in the form that holds a bound.
pub(crate) fn sort_with_no_bound(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    Ok(rule_shapes::sort_with_no_bound(query)?.map(|plan| Rewrite::to(query, plan)))
}

/// The same bound in the form that holds a sort.
pub(crate) fn bound_with_no_sort(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    Ok(rule_shapes::bound_with_no_sort(query)?.map(|plan| Rewrite::to(query, plan)))
}

/// `Rule.fuseSlices`.
pub(crate) fn fuse_bounds(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    Ok(rule_shapes::fuse_bounds(query)?.map(|plan| Rewrite::to(query, plan)))
}

/// `Rule.sliceBelowProject`: a positional BatchProject copies one output per input without running a scalar, and a shown
/// backfill fails for no row. Even an immutable computation can fail on a row discarded by OFFSET.
pub(crate) fn bound_below_projection(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    Ok(rule_shapes::bound_below_projection(query)?.map(|plan| Rewrite::to(query, plan)))
}

/// `Rule.restateCondition`: a condition whose tests stand in stages (`Tests::condition`) as conjuncts, so that a join finds
/// its keys and each conjunct moves on its own.
pub(crate) fn condition_by_conjuncts(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    Ok(rule_shapes::condition_by_conjuncts(query)?.map(|plan| Rewrite::to(query, plan)))
}

/// Folds a projection that only selects distinct columns of an inner projection into that inner projection.
fn superseded(outer: &[NamedExpr], input: &Arc<Relation>) -> Option<(Arc<Relation>, Vec<NamedExpr>)> {
    let RelationNode::Project { input: inner_input, expressions: inner } = input.node() else { return None; };
    let wanted: Vec<_> = outer.iter().map(|named| match &named.expr {
        Expr::Column { id, data_type } if named.field.data_type == *data_type => Some(id.0),
        _ => None,
    }).collect();
    let ids: Vec<_> = inner.iter().map(|source| source.field.id.0).collect();
    let expressions = output_sources::picked(&wanted, &ids)?.into_iter().zip(outer).map(|(place, named)| {
        let source = inner.get(place).filter(|source| source.field.data_type == named.field.data_type)?;
        Some(NamedExpr { field: named.field.clone(), expr: source.expr.clone() })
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

/// The conjuncts of a condition in the order that they are written.
pub fn conjuncts(predicate: Expr) -> Vec<Expr> {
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

/// The side of the first operand of `condition` where it is an equality that is a key of a join of `left` with `right`.
pub fn key_side_of(condition: &Expr, left: &Schema, right: &Schema) -> Option<Side> {
    let Expr::Binary { op: BinaryOp::Eq, left: first, right: second } = condition else { return None };
    let side = |expression: &Expr| {
        let columns = expression.referenced_columns();
        let of = |schema: &Schema| columns.iter().all(|id| schema.get(*id).is_some());
        side_of(Operand { volatile: expression.is_volatile(), reads: !columns.is_empty(), of_left: of(left), of_right: of(right) })
    };
    key_side(side(first), side(second))
}

pub(crate) fn has_volatile_input(relation: &Relation) -> bool {
    let mut pending = vec![relation];
    let mut seen = std::collections::BTreeSet::new();
    while let Some(relation) = pending.pop() {
        if !seen.insert(std::ptr::from_ref(relation)) { continue; }
        if relation.expressions().into_iter().any(|expr| expr.is_volatile()) { return true; }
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
        if !condition.as_ref().is_some_and(|expr| expr.is_volatile() || !decides(expr)))
}
