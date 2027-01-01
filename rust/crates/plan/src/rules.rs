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
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::value::Value};
use crate::{BinaryOp, ColumnId, Expr, JoinKind, NamedExpr, Relation, RelationNode, Schema, SortExpr, conjuncts, with_children};
use crate::backfill::{beneath_backfill, passes_rows};
use crate::join_order::{JoinNode, further_tests, run_of};
use crate::output_sources::{self, Drawn, Output};
use crate::plan_shape::{Built, BuiltTest, OutputOrder, ScanTest, TestInfo};
use crate::rule_shapes;
use crate::rules_step;
use crate::can_fail::{Tests, decides, stage_expr, then};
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
        if rules_step::rewrite_identity_matches(Arc::ptr_eq(&self.query, query)) { Ok(self.plan) } else { Err(broken("A rewrite answers another query")) }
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
        RelationNode::Filter { input, predicate } if rules_step::selection_movable(true, predicate.is_volatile()) => Some((input, predicate)),
        _ => None,
    }
}

/// The input and the expressions of a projection, and whether it also gives the input's columns.
fn projection(relation: &Relation) -> Option<(&Arc<Relation>, &[NamedExpr], bool)> {
    match relation.node() {
        RelationNode::Project { input, expressions } | RelationNode::Rename { input, expressions, .. } =>
            rules_step::projection_parts(input, expressions.as_slice(), true, false),
        RelationNode::Extend { input, expressions } =>
            rules_step::projection_parts(input, expressions.as_slice(), false, true),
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
    rules_step::reads_only_side(columns.len(), columns.iter().all(|id| side.schema().get(*id).is_some()))
}

pub(super) fn test_info(
    expr: Expr,
    left: Option<&Relation>,
    right: Option<&Relation>,
    input: Option<&Relation>,
) -> TestInfo<Expr> {
    let total = decides(&expr);
    let is_steady = !expr.is_volatile();
    let binds_left = left.is_some_and(|side| reads_only(&expr, side));
    let binds_right = right.is_some_and(|side| reads_only(&expr, side));
    let binds_input = input.is_some_and(|side| reads_only(&expr, side));
    let cost = selection_order(&expr);
    TestInfo { expr, total, is_steady, binds_left, binds_right, binds_input, cost }
}

fn build_test(test: BuiltTest<Expr>) -> Expr {
    match test {
        BuiltTest::Given(expr) => expr,
        BuiltTest::Both(first, next) => Expr::binary(BinaryOp::And, first, next),
        BuiltTest::Then(first, next) => then(first, next),
        BuiltTest::Stage(stage) => stage_expr(stage),
    }
}

fn apply_stack(mut plan: Arc<Relation>, tests: Vec<Expr>) -> Result<Arc<Relation>> {
    for test in tests {
        plan = Arc::new(plan.filter(test)?);
    }
    Ok(plan)
}

fn over_both_node(node: &Arc<Relation>, input: Arc<Relation>, dependent: Arc<Relation>) -> Result<Arc<Relation>> {
    let mut inner = node.node().clone();
    if let RelationNode::Apply { input: old, dependent: other, .. } | RelationNode::Mark { input: old, dependent: other, .. } = &mut inner {
        (*old, *other) = (input, dependent);
    }
    Ok(Arc::new(Relation::new(node.schema().clone(), inner)?))
}

fn under_node(node: &Arc<Relation>, on: Option<Expr>) -> Result<Arc<Relation>> {
    let mut inner = node.node().clone();
    if let RelationNode::Join { condition, .. } | RelationNode::Mark { condition, .. } = &mut inner {
        *condition = on;
    }
    Ok(Arc::new(Relation::new(node.schema().clone(), inner)?))
}

fn materialize_over_both(
    node: &Arc<Relation>,
    input_plan: Arc<Relation>,
    input_test: Option<crate::test_stages::Stage<Expr>>,
    dep_plan: Arc<Relation>,
    dep_test: Option<crate::test_stages::Stage<Expr>>,
    above: Option<crate::test_stages::Stage<Expr>>,
) -> Result<Arc<Relation>> {
    let filter = |plan: Arc<Relation>, stage| plan.filter(stage_expr(stage)).map(Arc::new);
    let input = rules_step::apply_stage(input_plan, input_test, filter)?;
    let dependent = rules_step::apply_stage(dep_plan, dep_test, filter)?;
    rules_step::apply_stage(over_both_node(node, input, dependent)?, above, filter)
}

fn materialize_over_select(node: &Arc<Relation>, input: Arc<Relation>, below: Expr, above: Option<Expr>) -> Result<Arc<Relation>> {
    let selected = Arc::new(input.filter(below)?);
    let rebuilt = with_children(node, |_| Ok(Arc::clone(&selected)))?;
    rules_step::apply_stage(rebuilt, above, |plan, test| plan.filter(test).map(Arc::new))
}

fn materialize_scan(node: &Arc<Relation>, tests: Vec<crate::plan_shape::ScanEntry<Expr>>) -> Result<Arc<Relation>> {
    let mut inner = node.node().clone();
    if let RelationNode::Scan(scan) = &mut inner {
        scan.predicates = tests.into_iter().map(|entry| build_test(entry.test)).collect();
    }
    Ok(Arc::new(Relation::new(node.schema().clone(), inner)?))
}

fn materialize_with_true_mark(mark: &Arc<Relation>, input: Arc<Relation>, member: Expr) -> Result<Arc<Relation>> {
    let selected = Arc::new(input.filter(member)?);
    let RelationNode::Mark { output, .. } = mark.node() else { return Err(broken("A mark lost its column")) };
    let flag = NamedExpr { field: output.clone(), expr: Expr::Literal(Value::Bool(true)) };
    Ok(Arc::new(selected.extend(vec![flag])?))
}

fn materialize_join(
    kind: JoinKind,
    on: Option<BuiltTest<Expr>>,
    left: crate::plan_shape::Selected<Arc<Relation>, Expr>,
    right: crate::plan_shape::Selected<Arc<Relation>, Expr>,
) -> Result<Arc<Relation>> {
    let left = apply_stack(left.input, left.tests)?;
    let right = apply_stack(right.input, right.tests)?;
    Ok(Arc::new(Relation::join(left, right, kind, on.map(build_test))?))
}

fn materialize_other(built: Built<Arc<Relation>, Expr, (), ()>) -> Result<Arc<Relation>> {
    match built {
        Built::Join { kind, on, left, right } => materialize_join(kind, on, left, right),
        Built::OverBoth { node, input, dependent, above } => {
            materialize_over_both(&node, input.input, input.test, dependent.input, dependent.test, above)
        }
        Built::OverSelect { node, input, below, above } => materialize_over_select(&node, input, below, above),
        other => materialize_predicate(other),
    }
}

fn materialize_predicate(built: Built<Arc<Relation>, Expr, (), ()>) -> Result<Arc<Relation>> {
    match built {
        Built::Stack(sel) => apply_stack(sel.input, sel.tests),
        Built::Scan { node, tests } => materialize_scan(&node, tests),
        Built::Under { node, on } => under_node(&node, on),
        Built::WithTrueMark { mark, input, member } => materialize_with_true_mark(&mark, input, member),
        _ => Err(broken("Unexpected plan shape")),
    }
}

pub(super) fn materialize(built: Built<Arc<Relation>, Expr, (), ()>) -> Result<Arc<Relation>> {
    match built {
        Built::Keep(plan) => Ok(plan),
        Built::Empty { of } => Ok(Arc::new(Relation::empty(of.schema().clone()))),
        Built::Select { test, input } => Ok(Arc::new(input.filter(build_test(test))?)),
        other => materialize_other(other),
    }
}

fn further_equalities(on: &Option<Expr>, left: &Arc<Relation>, right: &Arc<Relation>, inputs: bool) -> Result<Vec<Expr>> {
    let mut known = on.clone().map_or_else(Vec::new, conjuncts);
    if inputs {
        input_equalities(left, &mut known);
        input_equalities(right, &mut known);
    }
    Ok(equality_constants(&known, &left.schema().concat(right.schema())?))
}

fn beneath_projection(proj: &Relation, test: &Expr) -> Option<Expr> {
    let (input, expressions, keeps_inputs) = projection(proj)?;
    let reads: Vec<_> = test.referenced_columns().into_iter().map(|id| id.0).collect();
    let outputs: Vec<_> = expressions.iter()
        .map(|named| Output { id: named.field.id.0, copy_of: named.expr.direct_column_id().map(|id| id.0) }).collect();
    let inputs: Vec<_> = input.schema().fields().iter().map(|field| field.id.0).collect();
    let found = output_sources::sources(&reads, &outputs, &inputs, keeps_inputs)?;
    let types = |id: u32| expressions.iter().find(|named| named.field.id.0 == id).map(|named| named.expr.data_type());
    let sources = found.into_iter().filter_map(|(read, source)| Some((ColumnId(read), (ColumnId(source), types(read)?)))).collect();
    Some(replace(test.clone(), &sources))
}

fn keeps_each_draw(outer: &Relation, lower: &Relation) -> bool {
    let (Some((_, expressions, _)), Some((_, inner, _))) = (projection(outer), projection(lower)) else { return false };
    let read: BTreeSet<_> = expressions.iter().flat_map(|named| named.expr.referenced_columns()).map(|id| id.0).collect();
    let read: Vec<_> = read.into_iter().collect();
    let drawn: Vec<_> = inner.iter().map(|named| Drawn { id: named.field.id.0, volatile: named.expr.is_volatile() }).collect();
    output_sources::reads_each_draw(&drawn, &read)
}

fn intern_expr(expr: Expr, exprs: &mut Vec<Expr>) -> usize {
    if let Some(pos) = exprs.iter().position(|existing| existing == &expr) {
        return pos;
    }
    let pos = exprs.len();
    exprs.push(expr);
    pos
}

fn encode_join_run(root: &Arc<Relation>, exprs: &mut Vec<Expr>) -> (Vec<JoinNode>, usize) {
    fn visit(plan: &Arc<Relation>, exprs: &mut Vec<Expr>, nodes: &mut Vec<JoinNode>) -> usize {
        let node = match plan.node() {
            RelationNode::Join { left, right, condition, .. } if reorderable_join(plan) => {
                let left = visit(left, exprs, nodes);
                let right = visit(right, exprs, nodes);
                let tests = condition.iter().cloned().flat_map(conjuncts)
                    .map(|expr| intern_expr(expr, exprs)).collect();
                JoinNode::Join { left, right, tests }
            }
            _ => encode_selection(plan, exprs, nodes),
        };
        let id = nodes.len();
        nodes.push(node);
        id
    }
    fn encode_selection(plan: &Arc<Relation>, exprs: &mut Vec<Expr>, nodes: &mut Vec<JoinNode>) -> JoinNode {
        match plan.node() {
            RelationNode::Filter { input, predicate } if rules_step::encode_filter_in_join_run(predicate.is_volatile(), decides(predicate)) => {
                let input = visit(input, exprs, nodes);
                let tests = conjuncts(predicate.clone())
                    .into_iter().map(|expr| intern_expr(expr, exprs)).collect();
                JoinNode::Select { input, tests }
            }
            _ => JoinNode::Input(Arc::as_ptr(plan) as usize),
        }
    }

    let mut nodes = Vec::new();
    let root = visit(root, exprs, &mut nodes);
    (nodes, root)
}

pub(crate) fn all_of(conjuncts: impl IntoIterator<Item = Expr>) -> Option<Expr> {
    conjuncts.into_iter().reduce(|first, second| Expr::binary(BinaryOp::And, first, second))
}

fn values_rows_info(input: &Relation) -> (bool, bool, bool) {
    match input.node() {
        RelationNode::Values { rows } => (
            true,
            rows.is_empty(),
            rows.iter().flatten().all(|cell| matches!(cell, Expr::Literal(_))),
        ),
        _ => (false, false, false),
    }
}

/// `Rule.selectAll`, `Rule.selectNone`: a constant predicate over any input, or over rows that cannot fail.
pub(crate) fn select_constant(query: &Arc<Relation>) -> Option<Rewrite> {
    let RelationNode::Filter { input, predicate } = query.node() else { return None };
    let passes = constant_outcome(predicate);
    let (is_rows, rows_none, rows_known) = values_rows_info(input);
    let built = rule_shapes::select_constant(rule_shapes::SelectConstant {
        passes,
        input: Arc::clone(input),
        is_rows,
        rows_none,
        rows_known,
    })?;
    let plan = match built {
        Built::Keep(plan) => plan,
        Built::Empty { of } => Arc::new(Relation::empty(of.schema().clone())),
        _ => return None,
    };
    Some(Rewrite::to(query, plan))
}

/// `Rule.restateSelection`, `Rule.splitSelection`: a conjunction, with the equalities to constants that it implies, as a
/// stack of selections, the least `selection_order` lowest. Those that can fail stay one selection, above the others and in
/// the stages of `staged_conjuncts`: a row for which one of them is false must not fail for another one.
pub(crate) fn split_selection(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let RelationNode::Filter { input, predicate } = query.node() else { return Ok(None) };
    let volatile = predicate.is_volatile();
    let Some(conjunct_count) = split_count(predicate, volatile) else { return Ok(None); };
    let (partial_tests, total_tests) = Tests::of(predicate.clone()).split(|conjunct| !decides(conjunct));
    let total_exprs: Vec<Expr> = total_tests.each().cloned().collect();
    if !rules_step::split_selection_eligible(volatile, conjunct_count, total_exprs.len()) { return Ok(None); }
    let consequences: Vec<TestInfo<Expr>> = equality_constants(&total_exprs, input.schema())
        .into_iter().map(|expr| test_info(expr, Some(input), None, Some(input))).collect();
    let total: Vec<TestInfo<Expr>> = total_exprs
        .into_iter().map(|expr| test_info(expr, Some(input), None, Some(input))).collect();
    let decision = rule_shapes::split_selection(rule_shapes::SplitSelection {
        input: Arc::clone(input),
        is_steady: !volatile,
        conjunct_count,
        total,
        partial: partial_tests.condition(),
        consequences,
    });
    Rewrite::realize(query, decision)
}

/// `Rule.mergeSelections`.
pub(crate) fn merge_selections(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let RelationNode::Filter { input: lower, predicate: test } = query.node() else { return Ok(None) };
    let RelationNode::Filter { input, predicate: first } = lower.node() else { return Ok(None) };
    let Some(built) = rule_shapes::merge_selections(rule_shapes::TwoSelections {
        test: test_info(test.clone(), Some(input), None, Some(lower)),
        first: test_info(first.clone(), Some(input), None, Some(input)),
        input: Arc::clone(input),
    }) else { return Ok(None) };
    Ok(Some(Rewrite::to(query, materialize(built)?)))
}

/// `Rule.swapSelections`: the upper predicate then runs on rows that the lower one leaves out.
pub(crate) fn swap_selections(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let RelationNode::Filter { input: lower, predicate: test } = query.node() else { return Ok(None) };
    let RelationNode::Filter { input, predicate: first } = lower.node() else { return Ok(None) };
    let Some(built) = rule_shapes::swap_selections(rule_shapes::TwoSelections {
        test: test_info(test.clone(), Some(input), None, Some(lower)),
        first: test_info(first.clone(), Some(input), None, Some(input)),
        input: Arc::clone(input),
    }) else { return Ok(None) };
    Ok(Some(Rewrite::to(query, materialize(built)?)))
}

/// `Rule.selectBelowProject`: every output that the predicate reads is a copy of an input column.
pub(crate) fn select_below_projection(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let RelationNode::Filter { input: proj, predicate } = query.node() else { return Ok(None) };
    let Some((input, expressions, _)) = projection(proj) else { return Ok(None) };
    let is_copying = passes_rows(expressions);
    let below = if rules_step::select_below_projection_eligible(predicate.is_volatile(), is_copying) { beneath_projection(proj, predicate) } else { None };
    let decision = rule_shapes::select_below_projection(rule_shapes::SelectProject {
        is_steady: !predicate.is_volatile(),
        projection: Arc::clone(proj),
        input: Arc::clone(input),
        is_copying,
        below,
    });
    Rewrite::realize(query, decision)
}

/// `Rule.restrictBelowProject`: the selection stays, and a weaker one on the stored cells runs below the projection that
/// shows a backfill.
pub(crate) fn restrict_below_projection(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let RelationNode::Filter { input: proj, predicate } = query.node() else { return Ok(None) };
    let Some((input, expressions, _)) = projection(proj) else { return Ok(None) };
    let is_copying = passes_rows(expressions);
    let weaker = if rules_step::select_below_projection_eligible(predicate.is_volatile(), is_copying) {
        beneath_backfill(predicate, expressions).map(|expr| test_info(expr, Some(input), None, Some(input)))
    } else {
        None
    };
    let decision = rule_shapes::restrict_below_projection(rule_shapes::RestrictProject {
        test: test_info(predicate.clone(), Some(proj), None, Some(proj)),
        projection: Arc::clone(proj),
        input: Arc::clone(input),
        is_copying,
        weaker,
    });
    Rewrite::realize(query, decision)
}

/// `Rule.selectBelowInner`: a column compared with a constant, and the same constant for each column of either side that
/// the join's condition makes equal to it.
pub(crate) fn select_constants_below_join(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let RelationNode::Filter { input, predicate } = query.node() else { return Ok(None) };
    let RelationNode::Join { left, right, kind, condition: Some(cond) } = input.node() else { return Ok(None) };
    let compares_constant = constant_equality(predicate).is_some();
    let input_fixed = !has_volatile_input(input);
    let eligible = rules_step::constants_below_join_eligible(
        *kind == JoinKind::Inner, predicate.is_volatile(), cond.is_volatile(),
        compares_constant, decides(predicate), input_fixed,
    );
    let further = rules_step::derive_tests(eligible, || {
        let known = Some(Expr::binary(BinaryOp::And, cond.clone(), predicate.clone()));
        join_consequences(&known, left, right, input, false)
    })?;
    let decision = rule_shapes::select_constants_below_join(rule_shapes::SelectConstantsJoin {
        test: test_info(predicate.clone(), Some(left), Some(right), Some(input)),
        compares_constant,
        kind: *kind,
        on: Some(test_info(cond.clone(), Some(left), Some(right), Some(input))),
        input_fixed,
        further,
        left: Arc::clone(left),
        right: Arc::clone(right),
    });
    Rewrite::realize(query, decision)
}

/// `Rule.selectBelowJoinLeft`, `Rule.selectBelowJoinRight`: the predicate reads one side, which the join never extends
/// with NULL. A join leaves out the rows that no row of the other side matches.
pub(crate) fn select_below_join(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let RelationNode::Filter { input, predicate } = query.node() else { return Ok(None) };
    let RelationNode::Join { left, right, kind, condition } = input.node() else { return Ok(None) };
    let Some(built) = rule_shapes::select_below_join(rule_shapes::SelectJoin {
        test: test_info(predicate.clone(), Some(left), Some(right), Some(input)),
        kind: *kind,
        on: condition.clone().map(|c| test_info(c, Some(left), Some(right), Some(input))),
        left: Arc::clone(left),
        right: Arc::clone(right),
    }) else { return Ok(None) };
    Ok(Some(Rewrite::to(query, materialize(built)?)))
}

/// `Rule.selectIntoCondition`: a predicate over the pairs of an inner join. The condition would be asked for the pairs that
/// it leaves out.
pub(crate) fn select_into_condition(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let RelationNode::Filter { input, predicate } = query.node() else { return Ok(None) };
    let RelationNode::Join { left, right, kind, condition } = input.node() else { return Ok(None) };
    let Some(built) = rule_shapes::select_into_condition(rule_shapes::SelectJoin {
        test: test_info(predicate.clone(), Some(left), Some(right), Some(input)),
        kind: *kind,
        on: condition.clone().map(|c| test_info(c, Some(left), Some(right), Some(input))),
        left: Arc::clone(left),
        right: Arc::clone(right),
    }) else { return Ok(None) };
    Ok(Some(Rewrite::to(query, materialize(built)?)))
}

/// `Failures.Step.selectBelowExpand` requires a total predicate on the parent.
/// `selectBelowOuterExpand` also permits a partial one because every parent contributes a row.
pub(crate) fn select_below_unnest(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let RelationNode::Filter { input: expansion, predicate } = query.node() else { return Ok(None) };
    let RelationNode::Unnest { input, outer, .. } = expansion.node() else { return Ok(None) };
    let Some(built) = rule_shapes::select_below_unnest(rule_shapes::SelectExpand {
        test: test_info(predicate.clone(), Some(input), None, Some(expansion)),
        expansion: Arc::clone(expansion),
        outer: *outer,
        input: Arc::clone(input),
    }) else { return Ok(None) };
    Ok(Some(Rewrite::to(query, materialize(built)?)))
}

/// `Rule.mergeSelections`, in a scan: a scan holds one predicate for each column, and behind them those that can fail, in
/// the order that they came in. `tested_in_order` keeps each from the rows that an earlier one leaves out.
pub(crate) fn select_in_scan(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let RelationNode::Filter { input: scan_rel, predicate } = query.node() else { return Ok(None) };
    let RelationNode::Scan(scan) = scan_rel.node() else { return Ok(None) };
    let test_cols = predicate.referenced_columns();
    let tests = scan.predicates.iter().map(|one| scan_test(one, predicate, &test_cols, scan_rel.schema())).collect();
    let decision = rule_shapes::select_in_scan(rule_shapes::SelectScan {
        test: predicate.clone(),
        is_steady: !predicate.is_volatile(),
        test_reads_one: rules_step::scan_test_reads_one(test_cols.len()),
        test_total: decides(predicate),
        test_column: test_column(predicate, scan_rel.schema()),
        scan: Arc::clone(scan_rel),
        tests,
    });
    Rewrite::realize(query, decision)
}

/// `Rule.selectMembership`: a row whose id is in a short list of constants, as a disjunction of equalities.
pub(crate) fn select_membership(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let RelationNode::Filter { input: marked, predicate } = query.node() else { return Ok(None) };
    let RelationNode::Mark { input, dependent, arguments, condition: None, comparison, output } = marked.node() else { return Ok(None) };
    let member = membership_test(predicate, arguments.is_empty(), output.id, input, dependent, comparison);
    let decision = rule_shapes::select_membership(rule_shapes::SelectMembership {
        is_steady: !predicate.is_volatile(),
        marked: Arc::clone(marked),
        input: Arc::clone(input),
        member,
    });
    Rewrite::realize(query, decision)
}

/// `Rule.restateCondition`, `Rule.conditionIntoLeft`, `Rule.conditionIntoRight`: each conjunct that reads one side runs in
/// it, where the join does not keep that side whole. One that can fail stays, because the other side can have no row at
/// all, and then no pair asks it. An inner join first gains the equalities to constants that its
/// condition and its inputs imply.
pub(crate) fn condition_below_join(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let RelationNode::Join { left, right, kind, condition } = query.node() else { return Ok(None) };
    let is_steady = condition.as_ref().is_none_or(|c| !c.is_volatile());
    let left_fixed = !has_volatile_input(left);
    let right_fixed = !has_volatile_input(right);
    let own = condition.iter().cloned().flat_map(conjuncts)
        .map(|expr| test_info(expr, Some(left), Some(right), Some(query))).collect();
    let eligible = rules_step::condition_below_join_further_eligible(is_steady, *kind == JoinKind::Inner, left_fixed, right_fixed);
    let further = rules_step::derive_tests(eligible, || join_consequences(condition, left, right, query, true))?;
    let decision = rule_shapes::condition_below_join(rule_shapes::ConditionJoin {
        kind: *kind,
        is_steady,
        own,
        further,
        left_fixed,
        right_fixed,
        left: Arc::clone(left),
        right: Arc::clone(right),
    });
    Rewrite::realize(query, decision)
}

fn unwrap_column_order_projection(plan: &Arc<Relation>) -> &Arc<Relation> {
    match plan.node() {
        RelationNode::Project { input, expressions } if expressions.iter().all(|named| named.expr == named.field.expression()) => input,
        _ => plan,
    }
}

/// `Rule.joinComm`, `Rule.joinAssoc`: a run of inner joins in another order.
///
/// The order comes from a search that this function does not trust. `further_tests` holds `plan` to the same inputs and the
/// same tests, each as often. Each further test must be an equality that those imply, and `plan` must return the query's
/// columns.
pub(crate) fn joins_reordered(query: &Arc<Relation>, plan: &Arc<Relation>) -> Result<Rewrite> {
    if Arc::ptr_eq(query, plan) { return Ok(Rewrite::same(query)); }
    let wrong = || broken("A join order lost an input or a condition");
    let joined = unwrap_column_order_projection(plan);
    let mut exprs = Vec::new();
    let (query_nodes, query_root) = encode_join_run(query, &mut exprs);
    let run = run_of(&query_nodes, query_root);
    let run_tests: Vec<Expr> = run.tests.iter().map(|&id| exprs.get(id).cloned().ok_or_else(wrong)).collect::<Result<_>>()?;
    let any_volatile = run_tests.iter().any(Expr::is_volatile);
    let classes = steady_classes(&run_tests, query.schema(), any_volatile).ok_or_else(wrong)?;
    let (plan_nodes, plan_root) = encode_join_run(joined, &mut exprs);
    let further = further_tests(run, &plan_nodes, plan_root).ok_or_else(wrong)?;
    let all_implied = implied_tests(&further, &exprs, &classes);
    if !rules_step::joins_reordered_admissible(any_volatile, all_implied, plan.schema() == query.schema()) { return Err(wrong()); }
    Ok(Rewrite::to(query, Arc::clone(plan)))
}

/// `Rule.fuseProjects`: a projection that only picks distinct columns of a projection is part of it.
pub(crate) fn fuse_projections(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let Some((lower, _, _)) = projection(query) else { return Ok(None) };
    if projection(lower).is_none() { return Ok(None); }
    let draws_kept = keeps_each_draw(query, lower);
    let composed = if draws_kept { compose_projection(query, lower)? } else { None };
    let Some(Built::Keep(plan)) = rule_shapes::fuse_projections(rule_shapes::FuseProjections {
        keeps_draws: draws_kept,
        composed,
    }) else { return Ok(None) };
    Ok(Some(Rewrite::to(query, plan)))
}

/// `Rule.sliceNothing`: the same sort in the form that holds a bound.
pub(crate) fn sort_with_no_bound(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let RelationNode::Sort { input, order_by } = query.node() else { return Ok(None) };
    let Built::Page { order: OutputOrder::Given(order_by), input, .. } = rule_shapes::sort_with_no_bound(rule_shapes::SortOnly {
        order: order_by.clone(),
        input: Arc::clone(input),
    }) else { return Ok(None) };
    let schema = input.schema().clone();
    Ok(Some(Rewrite::to(query, Arc::new(Relation::new(schema, RelationNode::SortLimit { input, order_by, offset: None, fetch: None })?))))
}

/// The same bound in the form that holds a sort.
pub(crate) fn bound_with_no_sort(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let RelationNode::Limit { input, offset, fetch } = query.node() else { return Ok(None) };
    let Built::Page { offset, fetch, input, .. } = rule_shapes::bound_with_no_sort(rule_shapes::SliceOnly {
        offset: offset.clone(),
        fetch: fetch.clone(),
        input: Arc::clone(input),
    }) else { return Ok(None) };
    let schema = input.schema().clone();
    Ok(Some(Rewrite::to(query, Arc::new(Relation::new(schema, RelationNode::SortLimit { input, order_by: Vec::new(), offset, fetch })?))))
}

/// `Rule.fuseSlices`.
pub(crate) fn fuse_bounds(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let RelationNode::Limit { input: page, offset, fetch } = query.node() else { return Ok(None) };
    let RelationNode::SortLimit { input, order_by, offset: inner_offset, fetch: inner_fetch } = page.node() else { return Ok(None) };
    let Some(Built::Page { order: OutputOrder::Given(order_by), offset, fetch, input }) = rule_shapes::fuse_bounds(rule_shapes::FuseBounds {
        offset: offset.clone(),
        fetch: fetch.clone(),
        order: order_by.clone(),
        inner_offset: inner_offset.clone(),
        inner_fetch: inner_fetch.clone(),
        input: Arc::clone(input),
    }) else { return Ok(None) };
    let schema = input.schema().clone();
    Ok(Some(Rewrite::to(query, Arc::new(Relation::new(schema, RelationNode::SortLimit { input, order_by, offset, fetch })?))))
}

/// `Rule.sliceBelowProject`: a positional BatchProject copies one output per input without running a scalar, and a shown
/// backfill fails for no row. Even an immutable computation can fail on a row discarded by OFFSET.
pub(crate) fn bound_below_projection(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let RelationNode::Limit { input: proj, offset, fetch } = query.node() else { return Ok(None) };
    let Some((input, expressions, _)) = projection(proj) else { return Ok(None) };
    let Some(Built::OverSlice { node, input, offset, fetch }) = rule_shapes::bound_below_projection(rule_shapes::SliceProject {
        offset: offset.clone(),
        fetch: fetch.clone(),
        projection: Arc::clone(proj),
        is_copying: passes_rows(expressions),
        input: Arc::clone(input),
    }) else { return Ok(None) };
    let sliced = Arc::new(input.limit(offset, fetch)?);
    let plan = with_children(&node, |_| Ok(Arc::clone(&sliced)))?;
    Ok(Some(Rewrite::to(query, plan)))
}

/// `Rule.restateCondition`: a condition whose tests stand in stages (`Tests::condition`) as conjuncts, so that a join finds
/// its keys and each conjunct moves on its own.
pub(crate) fn condition_by_conjuncts(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let on = match query.node() {
        RelationNode::Join { condition, .. } | RelationNode::Mark { condition, .. } => condition,
        _ => return Ok(None),
    };
    let is_steady = on.as_ref().is_none_or(|c| !c.is_volatile());
    let restated = on.clone().map(Tests::of).filter(Tests::in_stages).map(|tests| all_of(tests.into_conjuncts()));
    let decision = rule_shapes::condition_by_conjuncts(rule_shapes::RestateCondition {
        node: Arc::clone(query),
        is_steady,
        restated,
    });
    Rewrite::realize(query, decision)
}

/// Folds a projection that only selects distinct columns of an inner projection into that inner projection.
fn superseded(outer: &[NamedExpr], input: &Arc<Relation>) -> Option<(Arc<Relation>, Vec<NamedExpr>)> {
    let RelationNode::Project { input: inner_input, expressions: inner } = input.node() else { return None; };
    let wanted: Vec<_> = outer.iter().map(wanted_column).collect();
    let ids: Vec<_> = inner.iter().map(|source| source.field.id.0).collect();
    let expressions = output_sources::picked(&wanted, &ids)?.into_iter().zip(outer).map(|(place, named)| {
        let source = inner.get(place).filter(|source| source.field.data_type == named.field.data_type)?;
        Some(NamedExpr { field: named.field.clone(), expr: source.expr.clone() })
    }).collect::<Option<Vec<_>>>()?;
    Some((Arc::clone(inner_input), expressions))
}

fn replace(mut expression: Expr, columns: &BTreeMap<ColumnId, (ColumnId, rtdb_storage_encoding::logical::LogicalType)>) -> Expr {
    expression.rewrite(&mut |expression| match expression {
        Expr::Column { id, data_type } => replace_column(id, data_type, columns),
        Expr::RowCopy(fields) => {
            for field in fields { replace_column(&mut field.id, &mut field.data_type, columns); }
        }
        _ => {}
    });
    expression
}

pub(crate) fn has_volatile_input(relation: &Relation) -> bool {
    let mut pending = vec![relation];
    let mut seen = std::collections::BTreeSet::new();
    while let Some(relation) = pending.pop() {
        if !seen.insert(std::ptr::from_ref(relation)) { continue; }
        if relation.expressions().into_iter().any(|expr| expr.is_volatile()) { return true; }
        push_sources(relation, &mut pending);
    }
    false
}

/// A join whose condition can fail keeps its place: in another order it would be asked for pairs that a join leaves out.
pub(crate) fn reorderable_join(relation: &Relation) -> bool {
    let RelationNode::Join { kind, condition, .. } = relation.node() else { return false; };
    let (volatile, total) = match condition {
        Some(test) => (test.is_volatile(), decides(test)),
        None => (false, true),
    };
    rules_step::reorderable_join_eligible(matches!(kind, JoinKind::Inner | JoinKind::Cross), volatile, total)
}

impl Rewrite {
    fn realize(query: &Arc<Relation>, decision: Option<Built<Arc<Relation>, Expr, (), ()>>) -> Result<Option<Self>> {
        rules_step::realize_rule(decision, |shape| materialize(shape).map(|plan| Self::to(query, plan)))
    }
}

fn constant_outcome(predicate: &Expr) -> Option<bool> {
    match predicate {
        Expr::Literal(Value::Bool(passes)) => rules_step::constant_predicate_outcome(true, *passes, false),
        Expr::Literal(Value::Null) => rules_step::constant_predicate_outcome(false, false, true),
        _ => rules_step::constant_predicate_outcome(false, false, false),
    }
}

fn test_column(expr: &Expr, schema: &Schema) -> Option<usize> {
    if !decides(expr) { return None; }
    let columns = expr.referenced_columns();
    schema.fields().iter().position(|field| columns.contains(&field.id))
}

fn scan_test(one: &Expr, predicate: &Expr, columns: &BTreeSet<ColumnId>, schema: &Schema) -> ScanTest<Expr> {
    let same_columns = one.referenced_columns() == *columns;
    let holds_test = rules_step::holds_scan_predicate(same_columns, || conjuncts(one.clone()).contains(predicate));
    ScanTest { expr: one.clone(), total: decides(one), same_columns, holds_test, column: test_column(one, schema) }
}

fn compose_projection(query: &Relation, lower: &Arc<Relation>) -> Result<Option<Arc<Relation>>> {
    let RelationNode::Project { expressions, .. } = query.node() else { return Ok(None); };
    let Some((input, expressions)) = superseded(expressions, lower) else { return Ok(None); };
    Relation::new(query.schema().clone(), RelationNode::Project { input, expressions }).map(Arc::new).map(Some)
}

fn wanted_column(named: &NamedExpr) -> Option<u32> {
    match &named.expr {
        Expr::Column { id, data_type } if named.field.data_type == *data_type => Some(id.0),
        _ => None,
    }
}

fn replace_column(
    id: &mut ColumnId, data_type: &mut rtdb_storage_encoding::logical::LogicalType,
    columns: &BTreeMap<ColumnId, (ColumnId, rtdb_storage_encoding::logical::LogicalType)>,
) {
    if let Some((replacement, ty)) = columns.get(id) {
        *id = *replacement;
        *data_type = ty.clone();
    }
}

fn push_sources<'a>(relation: &'a Relation, pending: &mut Vec<&'a Relation>) {
    if let RelationNode::Reference { binding } = relation.node() { pending.push(&binding.relation); }
    relation.for_each_child(|child| pending.push(child.as_ref()));
}

fn split_count(predicate: &Expr, volatile: bool) -> Option<usize> {
    let count = conjuncts(predicate.clone()).len();
    rules_step::split_selection_eligible(volatile, count, 1).then_some(count)
}

fn join_consequences(
    condition: &Option<Expr>, left: &Arc<Relation>, right: &Arc<Relation>, input: &Relation, include_inputs: bool,
) -> Result<Vec<TestInfo<Expr>>> {
    Ok(further_equalities(condition, left, right, include_inputs)?
        .into_iter().map(|expr| test_info(expr, Some(left), Some(right), Some(input))).collect())
}

fn membership_test(
    predicate: &Expr, unbound: bool, output: ColumnId, input: &Relation, dependent: &Relation, comparison: &Expr,
) -> Option<TestInfo<Expr>> {
    let Expr::Column { id, .. } = predicate else { return None; };
    if !rules_step::mark_predicate_matches_output(unbound, id.0, output.0) { return None; }
    membership::id_in_mark_disjunction(input, dependent, comparison)
        .map(|expr| test_info(expr, Some(input), None, Some(input)))
}

fn steady_classes(tests: &[Expr], schema: &Schema, any_volatile: bool) -> Option<EqualityClasses> {
    if any_volatile { return None; }
    Some(EqualityClasses::new(tests, schema))
}

fn implied_tests(further: &[usize], exprs: &[Expr], classes: &EqualityClasses) -> bool {
    further.iter().all(|&id| exprs.get(id).is_some_and(|test| classes.imply(test)))
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn declined_rules_skip_work_and_admitted_rules_preserve_errors() {
    assert_eq!(rules_step::realize_rule(None::<u8>, |_| Err::<u8, _>(3)), Ok(None));
    assert_eq!(rules_step::realize_rule(Some(1), |_| Err::<u8, _>(3)), Err(3));
    assert_eq!(rules_step::apply_stage(2, Some(4), |p, t| Ok::<_, u8>(p + t)), Ok(6));
    assert_eq!(rules_step::projection_parts(1, 2, false, true), Some((1, 2, true)));
    assert_eq!(rules_step::derive_tests(false, || Err::<Vec<u8>, _>(7)), Ok(Vec::new()));
}
