//! Dependent plans as joins, porting the decorrelation rules of the reference's logical plan (`xtdb.logical-plan`).
//!
//! Each rule rewrites one node and never walks the plan: `optimize` walks it from the root with `select_beneath_apply`, and
//! then from the leaves with the others. Lean `RTDB.Query.Apply` proves each, where it says what an apply gives.
//! A rule answers `Ok(None)` where it does not apply, which keeps the apply; an error building a rewrite fails the plan.

use std::{collections::BTreeSet, sync::Arc};
use crate::{AggregateExpr, AggregateFunction, ApplyKind, BinaryOp, CastTarget, ColumnId, Expr, Field, Ids, JoinKind, NamedExpr, OrdinalityScope, PercentileFraction, Relation, RelationNode, Schema, SortExpr, UnaryOp};
use {rtdb_storage_encoding::{logical::{ListKind, LogicalType, ScalarType}, value::Value}, rtdb_value::error::{Anomaly, Result}};
use crate::decorrelate_step::{self, ComputedGuardPolarity, EmptyCollection, LeftUnnestMode, WidenAction};
use crate::{apply_shapes::{self, CountFilter, JoinPlan, MarkComparison, MarkCondition, MarkPlan, Operator, Way}, can_fail::{Tests, aggregates_infallibly, decides, infallible, tested_in_order, then}, group_filter::{Kinds, Reading, answers_alike}, join_push, row_need::{self, Needed},
    rule_shapes};
use super::{Rewrite, all_of, conjuncts, selection};

fn unless_false(expr: Expr) -> Expr {
    Expr::unary(UnaryOp::Not, Expr::unary(UnaryOp::IsFalse, expr))
}

fn build_join(plan: JoinPlan<Arc<Relation>, Expr>) -> Result<Arc<Relation>> {
    Ok(Arc::new(Relation::join(plan.left, plan.right, plan.kind, plan.on)?))
}

fn build_mark_join(plan: JoinPlan<Arc<Relation>, MarkCondition<Expr>>) -> Result<Arc<Relation>> {
    let on = plan.on.map(|cond| match cond {
        MarkCondition::On(on) => on,
        MarkCondition::Comparison(c) => c,
        MarkCondition::NotFalse(c) => unless_false(c),
        MarkCondition::BehindComparison(on, c) => then(on, c),
        MarkCondition::BehindNotFalse(on, c) => then(on, unless_false(c)),
    });
    Ok(Arc::new(Relation::join(plan.left, plan.right, plan.kind, on)?))
}

fn build_mark(plan: MarkPlan<Arc<Relation>, Expr, Field>) -> Result<Arc<Relation>> {
    let comparison = match plan.comparison {
        MarkComparison::Given(c) => c,
        MarkComparison::Always => Expr::Literal(Value::Bool(true)),
    };
    let schema = plan.input.schema().concat(&Schema::new(vec![plan.column.clone()])?)?;
    Ok(Arc::new(Relation::new(schema, RelationNode::Mark {
        input: plan.input, dependent: plan.dependent, arguments: Vec::new(), condition: plan.on, comparison, output: plan.column,
    })?))
}

fn count_filter_expr(filter: CountFilter<Expr>) -> Expr {
    match filter {
        CountFilter::Matched(matched) => matched,
        CountFilter::Both(matched, filter) => Expr::binary(BinaryOp::And, matched, filter),
    }
}

/// An apply whose dependent plan may be evaluated once rather than for each input row.
#[derive(Clone, Copy)]
struct Applied<'a> {
    query: &'a Arc<Relation>,
    input: &'a Arc<Relation>,
    dependent: &'a Arc<Relation>,
    correlation: Correlation<'a>,
    kind: ApplyKind,
    output: Option<&'a Field>,
}

impl<'a> Applied<'a> {
    fn of(query: &'a Arc<Relation>) -> Option<Self> {
        let RelationNode::Apply { input, dependent, arguments, kind, output } = query.node() else { return None };
        movable(dependent, arguments).then_some(Self { query, input, dependent, correlation: Correlation { arguments }, kind: *kind, output: output.as_ref() })
    }

    /// The rewrite of the apply to `plan`, where that holds each of its columns.
    fn answered_by(&self, plan: Arc<Relation>) -> Result<Option<Rewrite>> {
        Ok(restore(plan, self.query.schema())?.map(|plan| Rewrite::to(self.query, plan)))
    }

    /// The cross apply of `input` to `dependent`, with the arguments of this one, as a join.
    fn crossed(&self, input: &Arc<Relation>, dependent: &Arc<Relation>, ids: &mut Ids) -> Result<Option<Arc<Relation>>> {
        let schema = ApplyKind::Inner.result_schema(input.schema(), dependent.schema(), None)?;
        let query = Arc::new(Relation::new(schema, RelationNode::Apply {
            input: Arc::clone(input), dependent: Arc::clone(dependent),
            arguments: self.correlation.arguments.to_vec(), kind: ApplyKind::Inner, output: None,
        })?);
        apply_as_join(&query, ids)?.map(|rewrite| rewrite.of(&query)).transpose()
    }
}

/// `Semantics.selection_on_apply_input`, `selection_on_apply_dependent`: each conjunct over an apply or a mark that reads
/// only the input or only the dependent rows moves into them, as the reference's `push-selection-down-past-apply` does.
/// A selection stays above an apply that checks its dependent's cardinality, whose error it must not suppress.
pub(crate) fn select_beneath_apply(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let RelationNode::Filter { input: applied, predicate } = query.node() else { return Ok(None) };
    let (target, input, dependent) = match applied.node() {
        RelationNode::Apply { kind, input, dependent, .. } => (crate::plan_shape::ApplyTarget::Apply(*kind), input, dependent),
        RelationNode::Mark { input, dependent, .. } => (crate::plan_shape::ApplyTarget::Mark, input, dependent),
        _ => return Ok(None),
    };
    let atoms = conjuncts(predicate.clone())
        .into_iter()
        .map(|expr| super::test_info(expr, Some(input), Some(dependent), Some(applied)))
        .collect();
    let built = rule_shapes::select_beneath_apply(rule_shapes::SelectApply {
        applied: Arc::clone(applied),
        target,
        input: Arc::clone(input),
        dependent: Arc::clone(dependent),
        atoms,
    });
    built.map(super::materialize).transpose().map(|plan| plan.map(|plan| Rewrite::to(query, plan)))
}

/// Whether `query` selects on the mark of the apply `input`, which `select_applied_mark` then reads as it is written.
pub(crate) fn selects_applied_mark(query: &Relation, input: &Relation) -> bool {
    let RelationNode::Apply { output: Some(output), kind: ApplyKind::Exists | ApplyKind::Mark, .. } = input.node() else { return false };
    selection(query).is_some_and(|(_, predicate)| mark_test(&conjuncts(predicate.clone()), output.id).is_some())
}

/// `Semantics.a_selected_mark_is_its_join`: a selection on the mark of an apply as a semi or anti join.
pub(crate) fn select_applied_mark(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let Some((apply, output, mut kept, position, negated)) = selected_apply_mark(query) else { return Ok(None) };
    let Some(joined) = join_selected_apply(&apply, output, negated)? else { return Ok(None) };
    kept.remove(position);
    Ok(restore(finish(joined, kept)?, query.schema())?.map(|plan| Rewrite::to(query, plan)))
}

/// The parameters an apply binds from its input, and what each is bound to.
#[derive(Clone, Copy)]
pub(super) struct Correlation<'a> { pub(super) arguments: &'a [(usize, Expr)] }

impl Correlation<'_> {
    fn binds(&self, index: usize) -> bool { self.arguments.iter().any(|(bound, _)| *bound == index) }

    fn in_expression(&self, expression: &Expr) -> bool {
        let mut found = false;
        expression.visit(&mut |expression| if let Expr::Parameter { index, .. } = expression { found |= self.binds(*index); });
        found
    }

    fn references(&self, relation: &Relation) -> bool {
        relation.nodes().into_iter().any(|relation| {
            let mut found = false;
            each_expression(relation, &mut |expression| found |= self.in_expression(expression));
            if let RelationNode::Aggregate { aggregates, .. } = relation.node() { found |= self.in_fractions(aggregates); }
            found
        })
    }

    /// Whether a percentile reads its fraction from a bound parameter, which no expression can replace.
    fn in_fractions(&self, aggregates: &[AggregateExpr]) -> bool {
        aggregates.iter().any(|aggregate| matches!(&aggregate.function,
            AggregateFunction::Percentile { fraction: PercentileFraction::Parameter { index }, .. } if self.binds(*index)))
    }

    /// Replaces each bound parameter with the input expression it is bound to.
    pub(super) fn substitute(&self, mut expression: Expr) -> Expr {
        expression.rewrite(&mut |expression| {
            let Expr::Parameter { index, .. } = expression else { return };
            let index = *index;
            if let Some((_, argument)) = self.arguments.iter().find(|(bound, _)| *bound == index) { *expression = argument.clone(); }
        });
        expression
    }
}

/// Every expression a relation evaluates, including those the optimizer has already moved into a scan.
fn each_expression(relation: &Relation, f: &mut impl FnMut(&Expr)) {
    for expression in relation.expressions() { f(expression); }
    let RelationNode::Scan(scan) = relation.node() else { return };
    if let Some(claim) = scan.access.claim()
        && let crate::ClaimShape::Ordered { order_key, .. } = &claim.shape
    {
        f(order_key);
    }
}

/// Whether the dependent plan may be evaluated once rather than per input row, with each argument in the places that read
/// its parameter: a volatile call in the plan would give each row its own value, one in an argument would give each place
/// and each pair of rows its own value, and an outer reference counts the applies around it.
fn movable(relation: &Relation, arguments: &[(usize, Expr)]) -> bool {
    if arguments.iter().any(|(_, argument)| argument.is_volatile()) { return false; }
    relation.nodes().into_iter().all(|relation| {
        let mut fixed = false;
        each_expression(relation, &mut |expression| {
            fixed |= expression.is_volatile();
            expression.visit(&mut |expression| fixed |= matches!(expression, Expr::Correlated { .. }));
        });
        !fixed
    })
}

/// Row numbering counts the rows of the relation it is evaluated over, which a lifted projection would change.
pub(crate) fn numbers_rows(expression: &Expr) -> bool {
    let mut found = false;
    expression.visit(&mut |expression| if let Expr::Call { dispatch, .. } = expression {
        found |= matches!(dispatch.scalar_id(), crate::ScalarId::RowNumber | crate::ScalarId::LocalRowNumber);
    });
    found
}

type Rule = fn(&Applied<'_>, &mut Ids) -> Result<Option<Rewrite>>;

/// The rules in the order in which they are tried.
const WAYS: [(Way, Rule); 10] = [
    (Way::Collection, keyed_collection), (Way::OneKeptRow, singleton_outer_join), (Way::Condition, lateral), (Way::Elements, column_table),
    (Way::Groups, grouped_lateral), (Way::Total, ungrouped_aggregate), (Way::OneValue, scalar_single), (Way::Above, peel_inner),
    (Way::Present, exists_mark), (Way::Member, apply_mark),
];

/// The apply as a join, where one of the reference's rules applies.
pub(crate) fn apply_as_join(query: &Arc<Relation>, ids: &mut Ids) -> Result<Option<Rewrite>> {
    let Some(apply) = Applied::of(query) else { return Ok(None) };
    if !apply.correlation.references(apply.dependent) { return uncorrelated(&apply, ids); }
    for rule in fitting_rules(apply.kind) {
        if let Some(rewrite) = rule(&apply, ids)? { return Ok(Some(rewrite)); }
    }
    Ok(None)
}

fn uncorrelated_scalar(input: &Arc<Relation>, dependent: &Arc<Relation>, output: &Field) -> Result<Option<Arc<Relation>>> {
    let [source] = dependent.schema().fields() else { return Ok(None) };
    let field = Field { data_type: source.data_type.clone(), ..output.clone() };
    let right = Arc::new(Arc::clone(dependent).project(vec![NamedExpr { field, expr: source.expression() }])?);
    let Some(plan) = apply_shapes::joined(ApplyKind::Scalar, Arc::clone(input), right, None) else { return Ok(None) };
    build_join(plan).map(Some)
}

fn uncorrelated_mark(input: &Arc<Relation>, dependent: &Arc<Relation>, output: &Field) -> Result<Option<Arc<Relation>>> {
    let [source] = dependent.schema().fields() else { return Ok(None) };
    let comparison = source.expression();
    if !is_boolean_or_null(&comparison.data_type()) { return Ok(None); }
    build_mark(apply_shapes::marked(Arc::clone(input), Arc::clone(dependent), None, Some(comparison), output.clone())).map(Some)
}

fn uncorrelated_exists(input: &Arc<Relation>, dependent: &Arc<Relation>, output: &Field, ids: &mut Ids) -> Result<Arc<Relation>> {
    let mark = hidden(ids.next()?, "_mark", LogicalType::Scalar(ScalarType::Bool).maybe());
    let marked = build_mark(apply_shapes::marked(Arc::clone(input), Arc::clone(dependent), None, None, mark.clone()))?;
    let expressions = carried_fields(input)
        .chain([NamedExpr { field: output.clone(), expr: Expr::unary(UnaryOp::IsTrue, mark.expression()) }]).collect();
    Ok(Arc::new(marked.project(expressions)?))
}

fn carried_fields(relation: &Relation) -> impl Iterator<Item = NamedExpr> + '_ {
    relation.schema().fields().iter().map(|field| NamedExpr { field: field.clone(), expr: field.expression() })
}

/// Rule 1: `R A⊗ E = R ⊗ E` where E reads no parameter bound from R.
/// A scalar apply becomes the single join the binder plans for an uncorrelated scalar subquery, which keeps its cardinality check.
fn uncorrelated(apply: &Applied<'_>, ids: &mut Ids) -> Result<Option<Rewrite>> {
    let Applied { input, dependent, kind, output, .. } = *apply;
    if !decorrelate_step::uncorrelated_columns(kind == ApplyKind::Scalar, input.schema().ids().is_disjoint(&dependent.schema().ids())) {
        return Ok(None);
    }
    let Some(joined) = join_uncorrelated(input, dependent, kind, output, ids)? else { return Ok(None) };
    apply.answered_by(joined)
}

fn join_uncorrelated(
    input: &Arc<Relation>, dependent: &Arc<Relation>, kind: ApplyKind, output: Option<&Field>, ids: &mut Ids,
) -> Result<Option<Arc<Relation>>> {
    Ok(match (kind, output) {
        (ApplyKind::Scalar, Some(output)) => uncorrelated_scalar(input, dependent, output)?,
        (ApplyKind::Mark, Some(output)) => uncorrelated_mark(input, dependent, output)?,
        (ApplyKind::Exists, Some(output)) => Some(uncorrelated_exists(input, dependent, output, ids)?),
        _ => apply_shapes::joined(kind, Arc::clone(input), Arc::clone(dependent), None).map(build_join).transpose()?,
    })
}

fn guard_outer_computed(field: Field, expr: Expr, outer_join: bool, matched_expr: Option<&Expr>) -> NamedExpr {
    if !outer_join { return NamedExpr { field, expr }; }
    let field = Field { data_type: field.data_type.maybe(), ..field };
    let expr = match matched_expr {
        Some(matched_expr) => Expr::Case {
            branches: vec![(Expr::unary(UnaryOp::IsNull, matched_expr.clone()), Expr::Literal(Value::Null))],
            otherwise: Box::new(expr),
        },
        None => expr,
    };
    NamedExpr { field, expr }
}

fn lateral_extend_computed(
    joined: Arc<Relation>, kind: ApplyKind, outer_join: bool,
    substituted: Vec<(Field, Expr)>, matched: Option<&Field>,
) -> Result<Arc<Relation>> {
    if !matches!(kind, ApplyKind::Inner | ApplyKind::Left | ApplyKind::Single) || substituted.is_empty() {
        return Ok(joined);
    }
    let matched_expr = matched.and_then(|field| joined.schema().get(field.id)).map(Field::expression);
    let extended = substituted.into_iter()
        .map(|(field, expr)| guard_outer_computed(field, refresh_types(expr, joined.schema()), outer_join, matched_expr.as_ref()))
        .collect();
    Ok(Arc::new(joined.extend(extended)?))
}

fn attach_countable_marker(base: Arc<Relation>, needs_marker: bool, ids: &mut Ids) -> Result<(Arc<Relation>, Option<Field>)> {
    if !needs_marker { return Ok((base, None)); }
    let matched = hidden(ids.next()?, "_dep_countable", LogicalType::Scalar(ScalarType::Bool));
    let extended = Arc::new(base.extend(vec![NamedExpr { field: matched.clone(), expr: Expr::Literal(Value::Bool(true)) }])?);
    Ok((extended, Some(matched)))
}

fn lateral_base_and_computed(
    input: &Schema, dependent: &Relation, lifted: Lifted, correlation: &Correlation<'_>, outer_join: bool,
) -> Result<(Arc<Relation>, Tests, Vec<(Field, Expr)>)> {
    let mut conditions = lifted.filters.map(|filter| correlation.substitute(filter));
    let base = if outer_join { exclude_null_keys(input, lifted.base, &mut conditions)? } else { lifted.base };
    let substituted = lifted.computed.into_iter()
        .filter(|named| dependent.schema().get(named.field.id).is_some())
        .map(|named| (named.field, correlation.substitute(named.expr))).collect();
    Ok((base, conditions, substituted))
}

fn lateral_prepare(
    input: &Arc<Relation>, dependent: &Arc<Relation>, correlation: &Correlation<'_>, kind: ApplyKind,
) -> Result<Option<(Arc<Relation>, Tests, Vec<(Field, Expr)>)>> {
    let needed = decorrelate_step::lateral_need(kind == ApplyKind::Semi, kind == ApplyKind::Anti, Needed::Existence, Needed::Rows);
    let Some(lifted) = lift_disjoint(input, dependent, correlation, needed)? else { return Ok(None) };
    let outer_join = matches!(kind, ApplyKind::Left | ApplyKind::Single);
    let (base, conditions, substituted) = lateral_base_and_computed(input.schema(), dependent, lifted, correlation, outer_join)?;
    if !decorrelate_step::lateral_condition(kind == ApplyKind::Inner, conditions.is_empty()) { return Ok(None); }
    Ok(Some((base, conditions, substituted)))
}

/// Rule 2: `R A⊗ (σp E) = R ⊗p E` where E reads no parameter bound from R, for the relational applies.
/// Projections the correlated selection was beneath are evaluated over the join, as rule 4 does for a cross apply; for a
/// left or single join, computed columns stay null on rows the join supplies nulls for.
fn lateral(apply: &Applied<'_>, ids: &mut Ids) -> Result<Option<Rewrite>> {
    let Applied { input, dependent, ref correlation, kind, .. } = *apply;
    let Some((base, conditions, substituted)) = lateral_prepare(input, dependent, correlation, kind)? else { return Ok(None) };
    let outer_join = matches!(kind, ApplyKind::Left | ApplyKind::Single);
    let needs_marker = substituted.iter().any(|(_, expr)| apply_shapes::is_guarded(outer_join, copies_column(expr, &base)));
    let (right, matched) = attach_countable_marker(base, needs_marker, ids)?;
    let Some(plan) = apply_shapes::joined(kind, Arc::clone(input), right, conditions.condition()) else { return Ok(None) };
    let rows = lateral_extend_computed(build_join(plan)?, kind, outer_join, substituted, matched.as_ref())?;
    apply.answered_by(rows)
}

fn inline_projected_list(expressions: &[NamedExpr], inner: &[NamedExpr]) -> Option<Vec<NamedExpr>> {
    if expressions.iter().any(|named| numbers_rows(&named.expr)) { return None; }
    expressions.iter().map(|named| Some(NamedExpr { field: named.field.clone(), expr: inline(named.expr.clone(), inner)? })).collect()
}

fn inline_extended_list(expressions: &[NamedExpr], inner: &mut Vec<NamedExpr>) -> Option<()> {
    let expressions = unnumbered(expressions)?;
    let mut added = Vec::with_capacity(expressions.len());
    for named in expressions {
        if inner.iter().any(|existing| existing.field.id == named.field.id) { return None; }
        added.push(NamedExpr { field: named.field.clone(), expr: inline(named.expr.clone(), inner)? });
    }
    inner.extend(added);
    Some(())
}

/// Peels any stack of projections, renames and extensions over an `Aggregate`, inlining them onto the aggregate's columns.
fn peel_projections(relation: &Arc<Relation>) -> Option<(Vec<NamedExpr>, &Arc<Relation>)> {
    match relation.node() {
        RelationNode::Aggregate { .. } => Some((carried_fields(relation).collect(), relation)),
        RelationNode::Project { input, expressions } | RelationNode::Rename { input, expressions, .. } => {
            let (inner, aggregate) = peel_projections(input)?;
            Some((inline_projected_list(expressions, &inner)?, aggregate))
        }
        RelationNode::Extend { input, expressions } => {
            let (mut inner, aggregate) = peel_projections(input)?;
            inline_extended_list(expressions, &mut inner)?;
            Some((inner, aggregate))
        }
        _ => None,
    }
}

fn plain_type(ty: &LogicalType) -> &LogicalType {
    match ty { LogicalType::Maybe(inner) => inner, ty => ty }
}

fn i64_column(schema: &Schema, expr: &Expr) -> bool {
    matches!(expr, Expr::Column { id, data_type }
        if *plain_type(data_type) == LogicalType::Scalar(ScalarType::I64)
            && schema.get(*id).is_some_and(|field| &field.data_type == data_type))
}

fn plain_projection(input: &Relation, expressions: &[NamedExpr]) -> bool {
    expressions.iter().all(|named| {
        let Expr::Column { id, data_type } = &named.expr else { return false };
        let same_input = input.schema().get(*id).is_some_and(|field| field.data_type == *data_type);
        decorrelate_step::plain_copy(*data_type == named.field.data_type, same_input)
    })
}

fn small_literal_cell_valid(expr: &Expr, field: &Field) -> bool {
    match expr {
        Expr::Literal(Value::Null) => field.data_type.nullable(),
        Expr::Literal(Value::I64(_)) => *plain_type(&field.data_type) == LogicalType::Scalar(ScalarType::I64),
        Expr::Literal(Value::Bool(_)) => *plain_type(&field.data_type) == LogicalType::Scalar(ScalarType::Bool),
        _ => false,
    }
}

fn small_literal_schema_valid(schema: &Schema) -> bool {
    let all_allowed = schema.fields().iter().all(|field|
        matches!(plain_type(&field.data_type), LogicalType::Scalar(ScalarType::I64 | ScalarType::Bool) | LogicalType::Null));
    decorrelate_step::small_literal_schema_ok(schema.len(), all_allowed)
}

fn small_literal_values_count(rows: &[Vec<Expr>], schema: &Schema) -> Option<usize> {
    if !decorrelate_step::small_literal_row_count_ok(rows.len()) { return None; }
    let valid = rows.iter().all(|row| row.iter().zip(schema.fields()).all(|(e, f)| small_literal_cell_valid(e, f)));
    valid.then_some(rows.len())
}

fn small_literal_rows(mut relation: &Relation) -> Option<usize> {
    loop {
        if !small_literal_schema_valid(relation.schema()) { return None; }
        if let RelationNode::Values { rows } = relation.node() {
            return small_literal_values_count(rows, relation.schema());
        }
        relation = literal_parent(relation)?;
    }
}

fn unwrap_plain_projections(mut selection: &Relation) -> &Relation {
    while let RelationNode::Project { input, expressions } | RelationNode::Rename { input, expressions, .. }
        | RelationNode::Extend { input, expressions } = selection.node()
        && plain_projection(input, expressions)
    {
        selection = input;
    }
    selection
}

fn match_i64_eq_parameter(base: &Schema, parameter: usize, left: &Expr, right: &Expr) -> Option<Field> {
    [(left, right), (right, left)].into_iter().find_map(|(column, bound)| {
        let Expr::Parameter { index, data_type } = bound else { return None };
        let Expr::Column { id, .. } = column else { return None };
        let signed = *plain_type(data_type) == LogicalType::Scalar(ScalarType::I64);
        if !decorrelate_step::captured_key(*index, parameter, signed, i64_column(base, column)) { return None; }
        base.get(*id).cloned()
    })
}

fn extract_literal_key_filter(source: &Relation, parameter: usize) -> Option<(Field, usize)> {
    let RelationNode::Filter { input: base, predicate: Expr::Binary { op: BinaryOp::Eq, left, right } } = unwrap_plain_projections(source).node() else {
        return None;
    };
    let key = match_i64_eq_parameter(base.schema(), parameter, left.as_ref(), right.as_ref())?;
    Some((key, small_literal_rows(base)?))
}

// The equality ran as a WHERE predicate, so its right key must be present for a match even under an outer join.
fn literal_key_source(
    source: &Arc<Relation>, input: &Schema, correlation: &Correlation<'_>,
) -> Result<Option<(Arc<Relation>, Field, Expr, usize)>> {
    let Some((key, count, argument)) = literal_key_capture(source, input, correlation) else { return Ok(None) };
    let Some(lifted) = lift(source, correlation, Needed::Rows)? else { return Ok(None) };
    let base = materialize_computed(lifted)?;
    if !input.ids().is_disjoint(&base.schema().ids()) { return Ok(None); }
    let base = Arc::new(base.filter(Expr::unary(UnaryOp::IsNotNull, key.expression()))?);
    Ok(Some((base, key, argument.clone(), count)))
}

fn ascending(field: &Field) -> SortExpr {
    SortExpr { expr: field.expression(), descending: false, nulls_first: false }
}

fn singleton_condition_valid(condition: &Option<Expr>, preserved: &Schema, supplied: &Schema) -> bool {
    match condition {
        None | Some(Expr::Literal(Value::Bool(true))) => true,
        Some(Expr::Binary { op: BinaryOp::Eq, left, right }) => decorrelate_step::singleton_equality(
            left.data_type().nullable(), right.data_type().nullable(),
            i64_column(preserved, left), i64_column(supplied, right),
            i64_column(preserved, right), i64_column(supplied, left),
        ),
        _ => false,
    }
}

fn build_singleton_outer_plan(
    input: &Arc<Relation>, preserved: &Arc<Relation>, base: Arc<Relation>,
    condition: &Option<Expr>, capture: Expr, key: &Field, ids: &mut Ids,
) -> Result<Option<Arc<Relation>>> {
    let outer = hidden(ids.next()?, "_outer_order", LogicalType::Scalar(ScalarType::I64));
    let inner = hidden(ids.next()?, "_inner_order", LogicalType::Scalar(ScalarType::I64));
    let numbered = Arc::new(Arc::clone(input).with_ordinality(outer.clone(), OrdinalityScope::Relation)?);
    let Some(probe_plan) = apply_shapes::joined(ApplyKind::Inner, numbered, Arc::clone(preserved), None) else { return Ok(None) };
    let probe = build_join(probe_plan)?;
    let base = Arc::new(base.with_ordinality(inner.clone(), OrdinalityScope::Relation)?);
    let matching = Expr::binary(BinaryOp::Eq, capture, key.expression());
    let condition = singleton_match(condition, matching);
    let Some(joined_plan) = apply_shapes::joined(ApplyKind::Left, probe, base, Some(condition)) else { return Ok(None) };
    let joined = build_join(joined_plan)?;
    let order = vec![ascending(&outer), ascending(joined_field(&joined, inner.id)?)];
    Ok(Some(Arc::new(joined.sort(order)?)))
}

fn singleton_outer_sides<'a>(
    dependent: &'a Relation,
) -> Option<(&'a Arc<Relation>, &'a Arc<Relation>, &'a Option<Expr>)> {
    let RelationNode::Join { left, right, kind, condition } = dependent.node() else { return None };
    decorrelate_step::singleton_outer_inputs(*kind, left, right, condition)
}

// With one preserved row, the original outer join visits its matches in dependent-source order.
fn singleton_outer_join(apply: &Applied<'_>, ids: &mut Ids) -> Result<Option<Rewrite>> {
    let Applied { input, dependent, ref correlation, .. } = *apply;
    let Some((preserved, supplied, condition, outer_count)) = singleton_probe(input, dependent) else { return Ok(None) };
    let Some((base, key, capture, inner_count)) = literal_key_source(supplied, input.schema(), correlation)? else { return Ok(None) };
    if !decorrelate_step::total_pair(decorrelate_step::singleton_outer_product_ok(outer_count, inner_count), || preserved.schema().ids().is_disjoint(&base.schema().ids())) { return Ok(None); }
    let Some(plan) = build_singleton_outer_plan(input, preserved, base, condition, capture, &key, ids)? else { return Ok(None) };
    apply.answered_by(plan)
}

fn collection_target_field<'a>(apply: &'a Applied<'_>, projected: &NamedExpr, declared: &LogicalType) -> Option<&'a Field> {
    apply.output.or_else(|| apply.query.schema().get(projected.field.id))
        .filter(|target| target.data_type == *declared || target.data_type == declared.clone().maybe())
}

#[allow(clippy::too_many_arguments)]
fn build_keyed_collection_plan(
    input: &Arc<Relation>, base: Arc<Relation>, key: &Field, capture: Expr,
    aggregate: &AggregateExpr, target: &Field, list_type: LogicalType, empty: EmptyCollection, ids: &mut Ids,
) -> Result<Option<Arc<Relation>>> {
    let outer = hidden(ids.next()?, "_outer_order", LogicalType::Scalar(ScalarType::I64));
    let group = hidden(ids.next()?, "_collection_key", key.data_type.clone());
    let grouped_schema = Schema::new(vec![group.clone(), aggregate.field.clone()])?;
    let grouped = Arc::new(Relation::new(grouped_schema, RelationNode::Aggregate {
        input: base, groups: vec![NamedExpr { field: group.clone(), expr: key.expression() }], aggregates: vec![aggregate.clone()],
    })?);
    let numbered = Arc::new(Arc::clone(input).with_ordinality(outer.clone(), OrdinalityScope::Relation)?);
    let Some(joined_plan) = apply_shapes::joined(ApplyKind::Left, numbered, grouped, Some(Expr::binary(BinaryOp::Eq, capture, group.expression()))) else { return Ok(None) };
    let joined = build_join(joined_plan)?;
    let collected = joined_field(&joined, aggregate.field.id)?.expression();
    let collected = match empty {
        EmptyCollection::Null => collected,
        EmptyCollection::EmptyList => Expr::Case {
            branches: vec![(Expr::unary(UnaryOp::IsNull, collected.clone()), Expr::cast_target(Expr::List(Vec::new()), CastTarget::fixed(list_type)))],
            otherwise: Box::new(collected),
        },
    };
    let expressions = carried_fields(input).chain([NamedExpr { field: target.clone(), expr: collected }]).collect();
    Ok(Some(Arc::new(Arc::new(joined.sort(vec![ascending(&outer)])?).project(expressions)?)))
}

fn match_keyed_collection_agg<'a>(
    dependent: &'a Arc<Relation>, input: &Relation,
) -> Option<(&'a Arc<Relation>, &'a AggregateExpr, NamedExpr, ColumnId, EmptyCollection)> {
    let (outputs, aggregate) = peel_projections(dependent)?;
    let RelationNode::Aggregate { input: source, groups, aggregates } = aggregate.node() else { return None };
    let ([aggregate], [projected]) = (aggregates.as_slice(), outputs.as_slice()) else { return None };
    let argument = aggregate.argument.as_ref()?.direct_column_id()?;
    let id = projected.expr.direct_column_id()?;
    let empty = decorrelate_step::keyed_collection_empty(
        &aggregate.function, groups.is_empty(), aggregate.order_by.is_empty(),
        aggregate.filter.is_some(), aggregate.distinct, id.0, aggregate.field.id.0,
    )?;
    small_literal_rows(input)?;
    Some((source, aggregate, projected.clone(), argument, empty))
}

fn collection_list_type(base: &Relation, aggregate: &AggregateExpr, argument: ColumnId, empty: EmptyCollection) -> Option<(LogicalType, LogicalType)> {
    let argument_field = base.schema().get(argument)?;
    let list_type = LogicalType::list(argument_field.data_type.clone());
    let declared = match empty {
        EmptyCollection::Null => list_type.clone().maybe(),
        EmptyCollection::EmptyList => list_type.clone(),
    };
    let ordered_by_keys = aggregate.order_by.iter().all(|order| i64_column(base.schema(), &order.expr));
    if !decorrelate_step::collection_shape(aggregate.field.data_type == declared, ordered_by_keys) {
        return None;
    }
    Some((list_type, declared))
}

// Group the dependent rows before joining, so the collector never sees a synthetic null-extended row.
fn keyed_collection(apply: &Applied<'_>, ids: &mut Ids) -> Result<Option<Rewrite>> {
    let Some((source, aggregate, projected, argument, empty)) = match_keyed_collection_agg(apply.dependent, apply.input) else { return Ok(None) };
    let Some((base, key, capture, _)) = literal_key_source(source, apply.input.schema(), &apply.correlation)? else { return Ok(None) };
    let Some((list_type, target)) = collection_output(apply, &base, aggregate, argument, empty, &projected) else { return Ok(None) };
    let Some(plan) = build_keyed_collection_plan(apply.input, base, &key, capture, aggregate, target, list_type, empty, ids)? else { return Ok(None) };
    apply.answered_by(plan)
}

fn widen_expr_to_target(expr: Expr, target: &LogicalType) -> Option<Expr> {
    match decorrelate_step::widen_nullable_action(expr.data_type() == *target, expr.data_type().maybe() == *target) {
        WidenAction::Keep => Some(expr),
        WidenAction::WrapNullable => Some(Expr::Case {
            branches: vec![(Expr::Literal(Value::Bool(false)), Expr::Literal(Value::Null))],
            otherwise: Box::new(expr),
        }),
        WidenAction::Reject => None,
    }
}

fn project_ungrouped_once(
    apply: &Applied<'_>, joined: &Arc<Relation>, outputs: Vec<NamedExpr>,
) -> Option<Vec<NamedExpr>> {
    project_ungrouped(apply, outputs, |expr, target| {
        widen_expr_to_target(refresh_types(expr, joined.schema()), target)
    })
}

fn ungrouped_uncorrelated_plan(
    apply: &Applied<'_>, aggregate: &Arc<Relation>, outputs: Vec<NamedExpr>,
) -> Result<Option<Arc<Relation>>> {
    if !apply.input.schema().ids().is_disjoint(&aggregate.schema().ids()) { return Ok(None); }
    let once = if apply.kind == ApplyKind::Inner { apply.kind } else { ApplyKind::Single };
    let Some(joined_plan) = apply_shapes::joined(once, Arc::clone(apply.input), Arc::clone(aggregate), None) else { return Ok(None) };
    let joined = build_join(joined_plan)?;
    let Some(expressions) = project_ungrouped_once(apply, &joined, outputs) else { return Ok(None) };
    Ok(Some(Arc::new(joined.project(expressions)?)))
}

fn ungrouped_lifted_rows(
    numbered: Arc<Relation>, source: &Arc<Relation>, correlation: &Correlation<'_>, ids: &mut Ids,
) -> Result<Option<(Arc<Relation>, Expr)>> {
    let Some(lifted) = lift(source, correlation, Needed::Rows)? else {
        return outer_column_table(&numbered, source, correlation, ids);
    };
    if !numbered.schema().ids().is_disjoint(&lifted.base.schema().ids()) { return Ok(None); }
    let mut conditions = lifted.filters.map(|filter| correlation.substitute(filter));
    let base = exclude_null_keys(numbered.schema(), lifted.base, &mut conditions)?;
    let matched = hidden(ids.next()?, "_dep_countable", LogicalType::Scalar(ScalarType::Bool));
    let marked = Arc::new(base.extend(vec![NamedExpr { field: matched.clone(), expr: Expr::Literal(Value::Bool(true)) }])?);
    let Some(joined_plan) = apply_shapes::joined(ApplyKind::Left, numbered, marked, conditions.condition()) else { return Ok(None) };
    let joined = build_join(joined_plan)?;
    let matched_expr = joined_field(&joined, matched.id)?.expression();
    let rows = extend_ungrouped_computed(joined, lifted.computed, correlation, &matched_expr)?;
    Ok(Some((rows, Expr::unary(UnaryOp::IsNotNull, matched_expr))))
}

fn extend_ungrouped_computed(
    joined: Arc<Relation>, computed: Vec<NamedExpr>, correlation: &Correlation<'_>, matched_expr: &Expr,
) -> Result<Arc<Relation>> {
    if computed.is_empty() { return Ok(joined); }
    let unmatched = Expr::unary(UnaryOp::IsNull, matched_expr.clone());
    let extended = computed.into_iter().map(|named| NamedExpr {
        field: Field { data_type: named.field.data_type.maybe(), ..named.field },
        expr: Expr::Case {
            branches: vec![(unmatched.clone(), Expr::Literal(Value::Null))],
            otherwise: Box::new(refresh_types(correlation.substitute(named.expr), joined.schema())),
        },
    }).collect();
    Ok(Arc::new(joined.extend(extended)?))
}

fn project_ungrouped_correlated(
    apply: &Applied<'_>, number: &Field, outputs: Vec<NamedExpr>,
) -> Option<Vec<NamedExpr>> {
    project_ungrouped(apply, outputs, |expr, target| {
        if expr.data_type() == *target { return Some(expr); }
        let missing = Expr::unary(UnaryOp::IsNull, number.expression());
        Some(Expr::Case { branches: vec![(missing, Expr::Literal(Value::Null))], otherwise: Box::new(expr) })
    })
}

fn build_ungrouped_correlated_plan(
    apply: &Applied<'_>, source: &Arc<Relation>, aggregates: &[AggregateExpr], outputs: Vec<NamedExpr>, ids: &mut Ids,
) -> Result<Option<Arc<Relation>>> {
    let Applied { input, ref correlation, .. } = *apply;
    if !comparable_fields(input.schema()) { return Ok(None); }
    let number = hidden(ids.next()?, "_row_number", LogicalType::Scalar(ScalarType::I64));
    let numbered = Arc::new(Arc::clone(input).with_ordinality(number.clone(), OrdinalityScope::Relation)?);
    let Some((rows, present)) = ungrouped_lifted_rows(numbered, source, correlation, ids)? else { return Ok(None) };
    let aggregates: Vec<AggregateExpr> = aggregates.iter().map(|aggregate| AggregateExpr {
        argument: aggregate.argument.clone().map(|argument| refresh_types(argument, rows.schema())),
        filter: Some(count_filter_expr(apply_shapes::counted(present.clone(),
            aggregate.filter.clone().map(|filter| refresh_types(correlation.substitute(filter), rows.schema()))))),
        ..aggregate.clone()
    }).collect();
    let groups = apply_shapes::group_keys(carried_fields(input).collect(), NamedExpr { field: number.clone(), expr: number.expression() }, Vec::new());
    let grouped_schema = Schema::new(groups.iter().map(|g| g.field.clone()).chain(aggregates.iter().map(|a| a.field.clone())).collect())?;
    let grouped = Arc::new(Relation::new(grouped_schema, RelationNode::Aggregate { input: rows, groups, aggregates })?);
    let Some(expressions) = project_ungrouped_correlated(apply, &number, outputs) else { return Ok(None) };
    Ok(Some(Arc::new(grouped.project(expressions)?)))
}

fn ungrouped_agg_eligible(groups: &[NamedExpr], aggregates: &[AggregateExpr], correlation: &Correlation<'_>) -> bool {
    groups.is_empty() && aggregates.iter().all(empty_group_safe) && !correlation.in_fractions(aggregates)
}

/// Rule 9: `R A⊗ (G F1 E) = G columns(R),F' (R A⟕ E)`, for a scalar, single, inner or left apply over an aggregate
/// without groups. The ordinality the input is numbered with is the key the rule requires of R, so duplicate input rows
/// stay apart; every aggregate counts only the rows matched for that input row, so unmatched rows aggregate as the empty
/// input the apply would have given them.
fn ungrouped_aggregate(apply: &Applied<'_>, ids: &mut Ids) -> Result<Option<Rewrite>> {
    let Some((outputs, aggregate)) = peel_projections(apply.dependent) else { return Ok(None) };
    let RelationNode::Aggregate { input: source, groups, aggregates } = aggregate.node() else { return Ok(None) };
    if !ungrouped_agg_eligible(groups, aggregates, &apply.correlation) { return Ok(None); }
    let plan = if !apply.correlation.references(aggregate) {
        ungrouped_uncorrelated_plan(apply, aggregate, outputs)?
    } else {
        build_ungrouped_correlated_plan(apply, source, aggregates, outputs, ids)?
    };
    plan.map(|plan| apply.answered_by(plan)).transpose().map(Option::flatten)
}

enum ColumnTableLayer<'a> {
    Filter(&'a Expr),
    Projection(&'a [NamedExpr]),
}

fn match_column_table_leaf<'a>(current: &'a Relation) -> Option<(&'a Expr, &'a Field, Option<&'a Field>)> {
    match current.node() {
        RelationNode::ColumnTable { expr, element } => Some((expr, element, None)),
        RelationNode::Ordinality { input: table, field, scope: OrdinalityScope::Page } => match table.node() {
            RelationNode::ColumnTable { expr, element } => Some((expr, element, Some(field))),
            _ => None,
        },
        _ => None,
    }
}

fn peel_column_table_layers<'a>(
    mut current: &'a Arc<Relation>,
) -> Option<(Vec<ColumnTableLayer<'a>>, &'a Arc<Relation>, &'a Expr, &'a Field, Option<&'a Field>)> {
    let mut layers = Vec::new();
    loop {
        match current.node() {
            RelationNode::Filter { input: child, predicate } => { layers.push(ColumnTableLayer::Filter(predicate)); current = child; }
            RelationNode::Project { input: child, expressions } | RelationNode::Rename { input: child, expressions, .. } | RelationNode::Extend { input: child, expressions } => {
                layers.push(ColumnTableLayer::Projection(unnumbered(expressions)?));
                current = child;
            }
            _ => break,
        }
    }
    let (expr, element, ordinality) = match_column_table_leaf(current)?;
    Some((layers, current, expr, element, ordinality))
}

fn apply_outer_table_layers(
    layers: Vec<ColumnTableLayer<'_>>, base_ids: &BTreeSet<ColumnId>,
) -> Option<(Tests, Vec<NamedExpr>)> {
    let mut filters = Tests::default();
    let mut computed: Vec<NamedExpr> = Vec::new();
    for layer in layers.into_iter().rev() {
        match layer {
            ColumnTableLayer::Filter(predicate) => filters = filters.then(Tests::of(inline(predicate.clone(), &computed)?)),
            ColumnTableLayer::Projection(expressions) => append_lifted_computed(expressions, base_ids, &mut computed)?,
        }
    }
    Some((filters, computed))
}

fn computed_entry_allowed(named: &NamedExpr, base_ids: &BTreeSet<ColumnId>, computed: &[NamedExpr]) -> bool {
    !numbers_rows(&named.expr) && !base_ids.contains(&named.field.id) && !computed.iter().any(|existing| existing.field.id == named.field.id)
}

fn append_lifted_computed(expressions: &[NamedExpr], base_ids: &BTreeSet<ColumnId>, computed: &mut Vec<NamedExpr>) -> Option<()> {
    let mut added = Vec::new();
    for named in expressions {
        if named.expr.direct_column_id() == Some(named.field.id) { continue; }
        if !computed_entry_allowed(named, base_ids, computed) { return None; }
        added.push(NamedExpr { field: named.field.clone(), expr: inline(named.expr.clone(), computed)? });
    }
    computed.extend(added);
    Some(())
}

fn extend_outer_table_computed(
    rows: Arc<Relation>, computed: Vec<NamedExpr>, correlation: &Correlation<'_>, missing: &Expr, present: &Expr,
) -> Result<Arc<Relation>> {
    if computed.is_empty() { return Ok(rows); }
    let extended = computed.into_iter().map(|named| {
        let value = refresh_types(correlation.substitute(named.expr.clone()), rows.schema());
        let (condition, met, unmet) = match decorrelate_step::outer_computed_guard_polarity(infallible(&named.expr)) {
            ComputedGuardPolarity::GuardWhenPresent => (present.clone(), value, Expr::Literal(Value::Null)),
            ComputedGuardPolarity::GuardWhenMissing => (missing.clone(), Expr::Literal(Value::Null), value),
        };
        NamedExpr {
            field: Field { data_type: named.field.data_type.maybe(), ..named.field },
            expr: Expr::Case { branches: vec![(condition, met)], otherwise: Box::new(unmet) },
        }
    }).collect();
    Ok(Arc::new(rows.extend(extended)?))
}

/// Unnests a correlated `ColumnTable` with `outer: true` for rule 9, returning the rows and the predicate selecting
/// actual elements (excluding empty/null lists and rows rejected by any filters above the table).
fn outer_column_table(input: &Arc<Relation>, source: &Arc<Relation>, correlation: &Correlation<'_>, ids: &mut Ids) -> Result<Option<(Arc<Relation>, Expr)>> {
    let Some((layers, current, expr, element, ordinality)) = peel_column_table_layers(source) else { return Ok(None) };
    if !input.schema().ids().is_disjoint(&current.schema().ids()) { return Ok(None); }
    let list = correlation.substitute(expr.clone());
    let (rows, position) = outer_table_rows(input, list, element, ordinality, ids)?;
    let Some((filters, computed)) = apply_outer_table_layers(layers, &rows.schema().ids()) else { return Ok(None) };
    let missing = Expr::unary(UnaryOp::IsNull, position.expression());
    let filter = filters.map(|filter| refresh_types(correlation.substitute(filter), rows.schema())).condition();
    let present = outer_presence(&position, &missing, filter);
    let rows = extend_outer_table_computed(rows, computed, correlation, &missing, &present)?;
    Ok(Some((rows, present)))
}

fn scalar_single_value(joined: &Relation, source_id: ColumnId, computed: Option<Expr>, matched: Option<&Field>) -> Option<Expr> {
    let matched_expr = matched.and_then(|field| joined.schema().get(field.id)).map(Field::expression);
    match (computed, matched_expr) {
        (Some(value), Some(matched_expr)) => Some(Expr::Case {
            branches: vec![(Expr::unary(UnaryOp::IsNull, matched_expr), Expr::Literal(Value::Null))],
            otherwise: Box::new(refresh_types(value, joined.schema())),
        }),
        (Some(value), None) => Some(refresh_types(value, joined.schema())),
        (None, _) => joined.schema().get(source_id).map(Field::expression),
    }
}

fn scalar_single_prepare(
    input: &Arc<Relation>, dependent: &Arc<Relation>, correlation: &Correlation<'_>, source_id: ColumnId, ids: &mut Ids,
) -> Result<Option<(Arc<Relation>, Option<Field>, Tests, Option<Expr>)>> {
    let Some(lifted) = lift_disjoint(input, dependent, correlation, Needed::Rows)? else { return Ok(None) };
    let mut conditions = lifted.filters.map(|filter| correlation.substitute(filter));
    if conditions.is_empty() { return Ok(None); }
    let base = exclude_null_keys(input.schema(), lifted.base, &mut conditions)?;
    let computed = lifted.computed.into_iter().find(|named| named.field.id == source_id).map(|named| correlation.substitute(named.expr));
    let needs_marker = computed.as_ref().is_some_and(|value| apply_shapes::is_guarded(true, copies_column(value, &base)));
    let (right, matched) = attach_countable_marker(base, needs_marker, ids)?;
    Ok(Some((right, matched, conditions, computed)))
}

/// Rule 2 for a scalar subquery: `R A_scalar (π v (σp E)) = π columns(R),v (R ⟕¹p E)` where E reads no parameter bound
/// from R, as the reference's single-join apply becomes a single join.
/// The single join rejects an input row that more than one row of E matches, as the apply's cardinality check does.
fn scalar_single(apply: &Applied<'_>, ids: &mut Ids) -> Result<Option<Rewrite>> {
    let Applied { input, dependent, ref correlation, output, .. } = *apply;
    let (Some(output), [source]) = (output, dependent.schema().fields()) else { return Ok(None) };
    let Some((right, matched, conditions, computed)) = scalar_single_prepare(input, dependent, correlation, source.id, ids)? else { return Ok(None) };
    let Some(joined_plan) = apply_shapes::joined(ApplyKind::Scalar, Arc::clone(input), right, conditions.condition()) else { return Ok(None) };
    let joined = build_join(joined_plan)?;
    let Some(value) = scalar_single_value(&joined, source.id, computed, matched.as_ref()) else { return Ok(None) };
    let expressions = carried_fields(input).chain([NamedExpr { field: output.clone(), expr: value }]).collect();
    apply.answered_by(Arc::new(joined.project(expressions)?))
}

/// Rule 2 for a standalone `EXISTS` apply (e.g. projected in SELECT or inside a disjunction): turns `R A_exists (σp E)`
/// into a shared `Mark` join whose nullable mark is tested with `IS TRUE` to keep the non-nullable Boolean output.
fn exists_mark(apply: &Applied<'_>, ids: &mut Ids) -> Result<Option<Rewrite>> {
    let Applied { input, dependent, ref correlation, output, .. } = *apply;
    let Some(output) = output else { return Ok(None) };
    let Some(lifted) = lift_disjoint(input, dependent, correlation, Needed::Existence)? else { return Ok(None) };
    let mut conditions = lifted.filters.map(|filter| correlation.substitute(filter));
    let base = push_right_filters(lifted.base, &mut conditions)?;
    let condition = conditions.condition();
    if !boolean_condition(&condition) { return Ok(None); }
    let mark = hidden(ids.next()?, "_mark", LogicalType::Scalar(ScalarType::Bool).maybe());
    let marked = build_mark(apply_shapes::marked(Arc::clone(input), base, condition, None, mark.clone()))?;
    let expressions = carried_fields(input).chain([NamedExpr { field: output.clone(), expr: Expr::unary(UnaryOp::IsTrue, mark.expression()) }]).collect();
    apply.answered_by(Arc::new(marked.project(expressions)?))
}

fn lifted_output_expr(lifted: &Lifted, source_id: ColumnId, correlation: &Correlation<'_>) -> Option<Expr> {
    match lifted.computed.iter().find(|named| named.field.id == source_id) {
        Some(named) => Some(correlation.substitute(named.expr.clone())),
        None => lifted.base.schema().get(source_id).map(Field::expression),
    }
}

fn apply_mark_inputs(
    input: &Arc<Relation>, dependent: &Arc<Relation>, correlation: &Correlation<'_>, source_id: ColumnId,
) -> Result<Option<(Arc<Relation>, Option<Expr>, Expr)>> {
    let Some(lifted) = lift_disjoint(input, dependent, correlation, Needed::Rows)? else { return Ok(None) };
    let Some(comparison) = lifted_output_expr(&lifted, source_id, correlation) else { return Ok(None) };
    let conditions = lifted.filters.map(|filter| correlation.substitute(filter));
    checked_mark_inputs(lifted.base, conditions, comparison)
}

/// Rule 2 for a standalone `Mark` apply: turns `R A_mark (π c (σp E))` into an uncorrelated `Mark` join.
fn apply_mark(apply: &Applied<'_>, _: &mut Ids) -> Result<Option<Rewrite>> {
    let Applied { input, dependent, ref correlation, output, .. } = *apply;
    let Some(output) = output else { return Ok(None) };
    let [source] = dependent.schema().fields() else { return Ok(None) };
    let Some((base, condition, comparison)) = apply_mark_inputs(input, dependent, correlation, source.id)? else { return Ok(None) };
    apply.answered_by(build_mark(apply_shapes::marked(Arc::clone(input), base, condition, Some(comparison), output.clone()))?)
}

fn inline_mark_conditions(
    lifted: Lifted, correlation: &Correlation<'_>, condition: &Option<Expr>, comparison: &Expr,
) -> Result<Option<(Arc<Relation>, Option<Expr>, Expr)>> {
    let computed: Vec<NamedExpr> = lifted.computed.into_iter()
        .map(|named| NamedExpr { field: named.field, expr: correlation.substitute(named.expr) }).collect();
    let Some(comparison) = inline(comparison.clone(), &computed) else { return Ok(None) };
    let Some(own) = inline_tests(condition, &computed) else { return Ok(None) };
    let conditions = lifted.filters.map(|filter| correlation.substitute(filter)).then(own);
    checked_mark_inputs(lifted.base, conditions, comparison)
}

/// Lifts bound parameters out of a correlated `Mark` relation so it runs as a shared mark join instead of per input row.
pub(crate) fn mark_as_join(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let RelationNode::Mark { input, dependent, arguments, condition, comparison, output } = query.node() else { return Ok(None) };
    if !mark_liftable(dependent, arguments, condition, comparison) { return Ok(None); }
    let correlation = Correlation { arguments };
    let Some(lifted) = lift_disjoint(input, dependent, &correlation, Needed::Rows)? else { return Ok(None) };
    let Some((base, condition, comparison)) = inline_mark_conditions(lifted, &correlation, condition, comparison)? else { return Ok(None) };
    Ok(Some(Rewrite::to(query, build_mark(apply_shapes::marked(Arc::clone(input), base, condition, Some(comparison), output.clone()))?)))
}

fn peel_inner_project(apply: &Applied<'_>, inner: &Arc<Relation>, expressions: &[NamedExpr], ids: &mut Ids) -> Result<Option<Arc<Relation>>> {
    if expressions.iter().any(|named| numbers_rows(&named.expr)) || !apply.input.schema().ids().is_disjoint(&inner.schema().ids()) { return Ok(None); }
    let Some(rows) = apply.crossed(apply.input, inner, ids)? else { return Ok(None) };
    let projected = carried_fields(apply.input)
        .chain(expressions.iter().map(|named| NamedExpr { field: named.field.clone(), expr: apply.correlation.substitute(named.expr.clone()) }))
        .collect();
    Ok(Some(Arc::new(rows.project(projected)?)))
}

fn peel_inner_extend(apply: &Applied<'_>, inner: &Arc<Relation>, expressions: &[NamedExpr], ids: &mut Ids) -> Result<Option<Arc<Relation>>> {
    if expressions.iter().any(|named| numbers_rows(&named.expr)) || !apply.input.schema().ids().is_disjoint(&inner.schema().ids()) { return Ok(None); }
    let Some(rows) = apply.crossed(apply.input, inner, ids)? else { return Ok(None) };
    let extended = expressions.iter().map(|named| NamedExpr { field: named.field.clone(), expr: apply.correlation.substitute(named.expr.clone()) }).collect();
    Ok(Some(Arc::new(rows.extend(extended)?)))
}

fn peel_inner_filter(apply: &Applied<'_>, inner: &Arc<Relation>, predicate: &Expr, ids: &mut Ids) -> Result<Option<Arc<Relation>>> {
    if !apply.input.schema().ids().is_disjoint(&inner.schema().ids()) { return Ok(None); }
    let Some(rows) = apply.crossed(apply.input, inner, ids)? else { return Ok(None) };
    Ok(Some(Arc::new(rows.filter(apply.correlation.substitute(predicate.clone()))?)))
}

/// Rules 3 and 4 for a cross apply: `R A× (σp E) = σp (R A× E)` and `R A× (πv E) = πv ∪ columns(R) (R A× E)`.
/// Only commits when the inner apply decorrelates (e.g. a HAVING filter or projection stack above a grouped aggregate
/// or column table, or an uncorrelated inner plan).
fn peel_inner(apply: &Applied<'_>, ids: &mut Ids) -> Result<Option<Rewrite>> {
    let plan = match apply.dependent.node() {
        RelationNode::Filter { input: inner, predicate } => peel_inner_filter(apply, inner, predicate, ids)?,
        RelationNode::Project { input: inner, expressions } | RelationNode::Rename { input: inner, expressions, .. } =>
            peel_inner_project(apply, inner, expressions, ids)?,
        RelationNode::Extend { input: inner, expressions } => peel_inner_extend(apply, inner, expressions, ids)?,
        _ => None,
    };
    let Some(plan) = plan else { return Ok(None) };
    apply.answered_by(plan)
}

fn build_grouped_lateral_plan(
    apply: &Applied<'_>, source: &Arc<Relation>, groups: &[NamedExpr], aggregates: &[AggregateExpr], outputs: Vec<NamedExpr>, ids: &mut Ids,
) -> Result<Option<Arc<Relation>>> {
    let Applied { input, ref correlation, .. } = *apply;
    let number = hidden(ids.next()?, "_row_number", LogicalType::Scalar(ScalarType::I64));
    let numbered = Arc::new(Arc::clone(input).with_ordinality(number.clone(), OrdinalityScope::Relation)?);
    if !numbered.schema().ids().is_disjoint(&source.schema().ids()) { return Ok(None); }
    let Some(rows) = apply.crossed(&numbered, source, ids)? else { return Ok(None) };
    let aggregates: Vec<AggregateExpr> = aggregates.iter().map(|a| AggregateExpr { filter: a.filter.clone().map(|f| correlation.substitute(f)), ..a.clone() }).collect();
    let own = groups.iter().map(|g| NamedExpr { field: g.field.clone(), expr: correlation.substitute(g.expr.clone()) }).collect();
    let groups = apply_shapes::group_keys(carried_fields(input).collect(), NamedExpr { field: number.clone(), expr: number.expression() }, own);
    let grouped_schema = Schema::new(groups.iter().map(|g| g.field.clone()).chain(aggregates.iter().map(|a| a.field.clone())).collect())?;
    let grouped = Arc::new(Relation::new(grouped_schema, RelationNode::Aggregate { input: rows, groups, aggregates })?);
    let expressions: Vec<NamedExpr> = carried_fields(input).chain(outputs.into_iter().map(|n| NamedExpr { field: n.field, expr: correlation.substitute(n.expr) })).collect();
    Ok(Some(Arc::new(grouped.project(expressions)?)))
}

/// Rule 8: `R A× (G A,F E) = G A ∪ columns(R),F (R A× E)`, for a lateral subquery over an aggregate with groups.
/// The ordinality the input is numbered with keeps duplicate input rows in groups of their own.
fn grouped_lateral(apply: &Applied<'_>, ids: &mut Ids) -> Result<Option<Rewrite>> {
    let Some((outputs, aggregate)) = peel_projections(apply.dependent) else { return Ok(None) };
    let RelationNode::Aggregate { input: source, groups, aggregates } = aggregate.node() else { return Ok(None) };
    if !decorrelate_step::lateral_group(!groups.is_empty(), apply.correlation.in_fractions(aggregates), comparable_fields(apply.input.schema())) {
        return Ok(None);
    }
    let Some(plan) = build_grouped_lateral_plan(apply, source, groups, aggregates, outputs, ids)? else { return Ok(None) };
    apply.answered_by(plan)
}

/// `apply-table-col->unnest`: `R A× T(l)`, the table of the elements of a list `l` read from R, as `μ l (R)`, with the
/// table's row numbers as the unnest's ordinality. An outer unnest supplies the left apply's unmatched row.
fn column_table(apply: &Applied<'_>, ids: &mut Ids) -> Result<Option<Rewrite>> {
    match unnested(apply.input, apply.dependent, &apply.correlation, apply.kind == ApplyKind::Left, ids)? {
        Some(rows) => apply.answered_by(rows),
        None => Ok(None),
    }
}

fn unnested_project(
    input: &Arc<Relation>, table: &Arc<Relation>, expressions: &[NamedExpr], correlation: &Correlation<'_>, outer: bool, ids: &mut Ids,
) -> Result<Option<Arc<Relation>>> {
    if !expressions.iter().all(|named| unnest_projection_allowed(named, outer)) { return Ok(None); }
    let Some(unnested) = unnested(input, table, correlation, outer, ids)? else { return Ok(None) };
    let expressions = carried_fields(input)
        .chain(expressions.iter().map(|named| {
            let field = unnest_field(&named.field, outer);
            NamedExpr { field, expr: refresh_types(correlation.substitute(named.expr.clone()), unnested.schema()) }
        })).collect();
    Ok(Some(Arc::new(unnested.project(expressions)?)))
}

fn unnested(input: &Arc<Relation>, dependent: &Arc<Relation>, correlation: &Correlation<'_>, outer: bool, ids: &mut Ids) -> Result<Option<Arc<Relation>>> {
    if let Some((expr, element, ordinality)) = match_column_table_leaf(dependent) {
        return unnest(input, expr, element, ordinality, outer, correlation, ids);
    }
    match dependent.node() {
        RelationNode::Filter { input: table, predicate } =>
            filtered_unnest(input, dependent, table, predicate, correlation, outer, ids),
        RelationNode::Project { input: table, expressions } | RelationNode::Rename { input: table, expressions, .. } =>
            unnested_project(input, table, expressions, correlation, outer, ids),
        _ => Ok(None),
    }
}

/// The first conjunct that tests `mark`, by its place, and whether it negates the mark.
fn mark_test(conjuncts: &[Expr], mark: ColumnId) -> Option<(usize, bool)> {
    conjuncts.iter().enumerate().find_map(|(position, conjunct)| Some((position, tests_mark(conjunct, mark)?)))
}

fn joined_field(joined: &Relation, id: ColumnId) -> Result<&Field> {
    joined.schema().get(id).ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_RELATION,
        format!("A join lost column {} of its input", id.0)))
}

fn filtered_left_unnest(
    input: &Arc<Relation>, dependent: &Arc<Relation>, filtered: &Relation, predicate: &Expr,
    correlation: &Correlation<'_>, ids: &mut Ids,
) -> Result<Option<Arc<Relation>>> {
    let Some((list, element, ordinality, _)) = filtered_left_unnest_source(input, dependent, correlation.arguments)
        else { return Ok(None); };
    let Some(mode) = left_unnest_mode(input, filtered, predicate, list, correlation) else { return Ok(None) };
    match mode {
        LeftUnnestMode::InlineCase => {
            let list = Expr::Case {
                branches: vec![(correlation.substitute(predicate.clone()), list.expression())],
                otherwise: Box::new(Expr::Literal(Value::Null)),
            };
            unnest_rows(Arc::clone(input), list, element, ordinality, true, ids).map(Some)
        }
        LeftUnnestMode::LeftUnnestApply => left_unnest_apply(input, dependent, correlation).map(Some),
    }
}

fn left_unnest_mode(
    input: &Relation, filtered: &Relation, predicate: &Expr, list: &Field, correlation: &Correlation<'_>,
) -> Option<LeftUnnestMode> {
    Some(decorrelate_step::filtered_left_unnest_mode(
        matches!(unnest_input(input)?, UnnestInput::PlainLiterals),
        matches!(filtered.node(), RelationNode::Filter { .. }),
        plain_unnest_list(&list.data_type),
        total_outer_predicate(predicate, correlation),
    ))
}

fn left_unnest_apply(input: &Arc<Relation>, dependent: &Arc<Relation>, correlation: &Correlation<'_>) -> Result<Arc<Relation>> {
    let kind = ApplyKind::LeftUnnest;
    let schema = kind.result_schema(input.schema(), dependent.schema(), None)?;
    Ok(Arc::new(Relation::new(schema, RelationNode::Apply {
        input: Arc::clone(input), dependent: Arc::clone(dependent),
        arguments: correlation.arguments.to_vec(), kind, output: None,
    })?))
}

fn unnest_arguments_valid(input: &Schema, arguments: &[(usize, Expr)], list_slot: usize, list_type: &LogicalType) -> bool {
    arguments.iter().all(|(slot, argument)| {
        let Expr::Column { id, data_type: ty } = argument else { return false; };
        let fits = slot.checked_add(1).is_some_and(|width| std::alloc::Layout::array::<LogicalType>(width).is_ok());
        let same_input = input.get(*id).is_some_and(|field| field.data_type == *ty);
        decorrelate_step::unnest_argument(*slot, list_slot, fits, same_input, ty == list_type, plain_unnest_scalar(ty))
    })
}

fn substitute_total_unnest_predicates(
    predicates: Vec<&Expr>, arguments: &[(usize, Expr)], schema: &Schema,
) -> Option<Expr> {
    let correlation = Correlation { arguments };
    let translated = predicates.into_iter().rev().map(|predicate| {
        let mut captures_valid = true;
        predicate.visit(&mut |expr| if let Expr::Parameter { index, data_type } = expr {
            captures_valid &= captures(arguments, *index, data_type);
        });
        if !captures_valid { return None; }
        let predicate = correlation.substitute(predicate.clone());
        total_unnest_predicate(&predicate, schema).then_some(predicate)
    }).collect::<Option<Vec<_>>>()?;
    all_of(translated)
}

fn peel_filter_chain<'a>(mut table: &'a Relation) -> (Vec<&'a Expr>, &'a Relation) {
    let mut predicates = Vec::new();
    while let RelationNode::Filter { input, predicate } = table.node() {
        predicates.push(predicate);
        table = input;
    }
    (predicates, table)
}

fn unnest_list_and_element_valid(data_type: &LogicalType, element: &Field, input: &Schema, table: &Schema) -> bool {
    (plain_unnest_list(data_type) || mixed_unnest_list(data_type))
        && (element.data_type == LogicalType::Nothing || unnest_scalar_legs(&element.data_type))
        && input.ids().is_disjoint(&table.ids())
}

fn unnest_source_param<'a>(table: &'a Relation) -> Option<(usize, &'a LogicalType, &'a Field, Option<&'a Field>)> {
    let (expr, element, ordinality) = match_column_table_leaf(table)?;
    let Expr::Parameter { index, data_type } = expr else { return None; };
    Some((*index, data_type, element, ordinality))
}

pub fn filtered_left_unnest_source<'a>(
    input: &'a Relation, dependent: &'a Relation, arguments: &[(usize, Expr)],
) -> Option<(&'a Field, &'a Field, Option<&'a Field>, Expr)> {
    let (predicates, table) = peel_filter_chain(dependent);
    if predicates.is_empty() { return None; }
    let (index, data_type, element, ordinality) = unnest_source_param(table)?;
    let id = arguments.iter().find(|(slot, _)| *slot == index)?.1.direct_column_id()?;
    validate_unnest_source(input.schema(), table.schema(), data_type, element, arguments, index)?;
    let list = input.schema().get(id)?;
    let Ok(schema) = input.schema().concat(table.schema()) else { return None };
    Some((list, element, ordinality, substitute_total_unnest_predicates(predicates, arguments, &schema)?))
}

fn plain_unnest_scalar(ty: &LogicalType) -> bool {
    let ty = match ty { LogicalType::Maybe(inner) => inner.as_ref(), ty => ty };
    matches!(ty, LogicalType::Null | LogicalType::Scalar(ScalarType::Bool | ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64))
}

fn unnest_scalar_legs(ty: &LogicalType) -> bool {
    match ty {
        LogicalType::Union(legs) => legs.iter().all(plain_unnest_scalar),
        ty => plain_unnest_scalar(ty),
    }
}

fn mixed_unnest_list(ty: &LogicalType) -> bool {
    match ty {
        LogicalType::Maybe(inner) => variable_list(inner),
        LogicalType::Union(legs) => decorrelate_step::mixed_list_legs(
            legs.iter().any(variable_list), legs.iter().all(supported_unnest_leg),
        ),
        ty => variable_list(ty),
    }
}

fn plain_unnest_list(ty: &LogicalType) -> bool {
    let ty = match ty { LogicalType::Maybe(inner) => inner.as_ref(), ty => ty };
    matches!(ty, LogicalType::List { kind: ListKind::List | ListKind::FixedSizeList(0..), element }
        if **element == LogicalType::Nothing || plain_unnest_scalar(element))
}

fn unnest_scalar_operand(expr: &Expr, schema: &Schema) -> bool {
    match expr {
        Expr::Literal(value) => plain_unnest_scalar(&value.logical_type()),
        Expr::Column { id, data_type } => unnest_scalar_legs(data_type)
            && schema.get(*id).is_some_and(|field| field.data_type == *data_type),
        _ => false,
    }
}

fn is_unnest_int_or_null(ty: &LogicalType) -> bool {
    ty.legs().iter().all(|leg| matches!(leg, LogicalType::Null
        | LogicalType::Scalar(ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64)))
}

fn total_unnest_comparison(op: &BinaryOp, left: &Expr, right: &Expr, schema: &Schema) -> bool {
    if !unnest_scalar_operand(left, schema) || !unnest_scalar_operand(right, schema) { return false; }
    let (lt, rt) = (left.data_type(), right.data_type());
    decorrelate_step::unnest_comparison_allowed(
        *op,
        is_boolean_or_null(&lt) && is_boolean_or_null(&rt),
        is_unnest_int_or_null(&lt) && is_unnest_int_or_null(&rt),
    )
}

fn total_unnest_unary(op: &UnaryOp, expr: &Expr, schema: &Schema) -> bool {
    match op {
        UnaryOp::IsNull | UnaryOp::IsNotNull => unnest_scalar_operand(expr, schema) || total_unnest_predicate(expr, schema),
        UnaryOp::IsTrue | UnaryOp::IsFalse | UnaryOp::IsUnknown | UnaryOp::Not => total_unnest_predicate(expr, schema),
        _ => false,
    }
}

fn total_unnest_predicate(predicate: &Expr, schema: &Schema) -> bool {
    stacker::maybe_grow(128 * 1024, 2 * 1024 * 1024, || match predicate {
        Expr::Unary { op, expr } => total_unnest_unary(op, expr, schema),
        Expr::Binary { op: BinaryOp::And | BinaryOp::Or, left, right } =>
            decorrelate_step::total_pair(total_unnest_predicate(left, schema), || total_unnest_predicate(right, schema)),
        Expr::Binary { op, left, right } => total_unnest_comparison(op, left, right, schema),
        _ => decorrelate_step::total_pair(unnest_scalar_operand(predicate, schema), || is_boolean_or_null(&predicate.data_type())),
    })
}

fn outer_param_test_valid(op: &UnaryOp, expr: &Expr, correlation: &Correlation<'_>) -> bool {
    let Expr::Parameter { index, data_type } = expr else { return false; };
    let truth = matches!(op, UnaryOp::IsTrue | UnaryOp::IsFalse | UnaryOp::IsUnknown);
    decorrelate_step::outer_parameter(truth, is_boolean_or_null(data_type), captures(correlation.arguments, *index, data_type))
}

fn total_outer_predicate(predicate: &Expr, correlation: &Correlation<'_>) -> bool {
    stacker::maybe_grow(128 * 1024, 2 * 1024 * 1024, || match predicate {
        Expr::Literal(Value::Bool(_) | Value::Null) => true,
        Expr::Unary { op: op @ (UnaryOp::IsTrue | UnaryOp::IsFalse | UnaryOp::IsNull | UnaryOp::IsNotNull | UnaryOp::IsUnknown), expr } =>
            outer_param_test_valid(op, expr.as_ref(), correlation),
        Expr::Unary { op: UnaryOp::Not, expr } => total_outer_predicate(expr, correlation),
        Expr::Binary { op: BinaryOp::And | BinaryOp::Or, left, right } =>
            decorrelate_step::total_pair(total_outer_predicate(left, correlation), || total_outer_predicate(right, correlation)),
        _ => false,
    })
}

enum UnnestInput { PlainLiterals, Arrow }

fn unwrap_unnest_projection(mut input: &Relation) -> &Relation {
    while let RelationNode::Project { input: source, expressions } | RelationNode::Rename { input: source, expressions, .. } = input.node()
        && plain_projection(source, expressions)
    {
        input = source;
    }
    input
}

fn unnest_input(input: &Relation) -> Option<UnnestInput> {
    match unwrap_unnest_projection(input).node() {
        RelationNode::Values { rows } => literal_unnest_input(rows.iter().flatten()),
        RelationNode::LiteralPages { pages } => literal_unnest_input(pages.iter().flatten().flatten()),
        RelationNode::ArrowLiteralPages { .. } | RelationNode::Scan(_) => Some(UnnestInput::Arrow),
        _ => None,
    }
}

fn plain_unnest_list_type_ok(ty: &LogicalType, len: usize) -> bool {
    decorrelate_step::unnest_list_len_fits_i32(len) && (plain_unnest_list(ty) || mixed_unnest_list(ty))
}

fn plain_unnest_cell(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(Value::List(items)) => plain_unnest_list_type_ok(&expr.data_type(), items.len()),
        Expr::Literal(value) => plain_unnest_scalar(&value.logical_type()),
        Expr::List(items) => plain_list_items(expr, items),
        Expr::Cast { plan, .. } => plain_unnest_scalar(plan.result_type()),
        _ => false,
    }
}

/// The elements of the list `expr` reads from each input row, the input row's columns beside each, and the element's
/// position where `ordinality` names a column for it.
fn unnest(input: &Arc<Relation>, expr: &Expr, element: &Field, ordinality: Option<&Field>, outer: bool, correlation: &Correlation<'_>, ids: &mut Ids) -> Result<Option<Arc<Relation>>> {
    let list = correlation.substitute(expr.clone());
    let staged = hidden(ids.next()?, "_unnest", list.data_type());
    let extended = Arc::new(Arc::clone(input).extend(vec![NamedExpr { field: staged.clone(), expr: list }])?);
    unnest_rows(extended, staged.expression(), element, ordinality, outer, ids).map(Some)
}

fn unnest_rows(input: Arc<Relation>, expr: Expr, element: &Field, ordinality: Option<&Field>, outer: bool, ids: &mut Ids) -> Result<Arc<Relation>> {
    let element = unnest_field(element, outer);
    // An unnest numbers its elements as 32-bit integers, and a row-numbered table as 64-bit ones.
    let position = match ordinality {
        Some(_) => {
            let ty = LogicalType::Scalar(ScalarType::I32);
            Some(hidden(ids.next()?, "_ordinal", unnest_type(ty, outer)))
        }
        None => None,
    };
    let fields = input.schema().fields().iter().cloned().chain([element.clone()]).chain(position.clone()).collect();
    let unnested = Arc::new(Relation::new(Schema::new(fields)?, RelationNode::Unnest {
        input, expr, element, ordinality: position.clone(), outer,
    })?);
    let (Some(ordinality), Some(position)) = (ordinality, position) else { return Ok(unnested) };
    let field = unnest_field(ordinality, outer);
    let cast = Expr::cast_target(position.expression(), CastTarget::fixed(field.data_type.clone()));
    Ok(Arc::new(unnested.extend(vec![NamedExpr { field, expr: cast }])?))
}

/// Whether the aggregate over a group whose rows its filter rejects gives what it gives over an empty input.
/// The reference's rule 9 excludes the collecting aggregates for the same reason. For such an aggregate, Lean
/// `RTDB.Query.Decorrelate` proves the rewrite: filtered by the match marker, the aggregate over an input row's left join
/// group is the apply's aggregate over the rows its correlated predicate selects (`rule9`), and an unmatched row
/// aggregates as the empty input (`filtered_rejected`, `unmatched_aggregates_empty`). Without the marker `COUNT(*)`
/// would count the null extension (`Controls.unfiltered_count_star_counts_the_extension`).
fn empty_group_safe(aggregate: &AggregateExpr) -> bool {
    use AggregateFunction as A;
    aggregate.order_by.is_empty() && matches!(aggregate.function, A::Count | A::CountStar | A::Sum | A::SqlSum | A::Average | A::Min | A::Max | A::Every | A::Any
        | A::VariancePopulation | A::VarianceSample | A::StddevPopulation | A::StddevSample)
}

pub(super) fn hidden(id: ColumnId, prefix: &str, data_type: LogicalType) -> Field {
    Field { id, name: format!("{prefix}_{}", id.0), qualifier: None, qualified_only: true, unnamed: true, data_type }
}

/// Whether `expression` references at least one column, and all of them belong to `schema`.
fn belongs_to(expression: &Expr, schema: &Schema) -> bool {
    let columns = expression.referenced_columns();
    !columns.is_empty() && columns.iter().all(|id| schema.get(*id).is_some())
}

/// Whether `expression` is a column of `relation` as it stands.
fn copies_column(expression: &Expr, relation: &Relation) -> bool {
    matches!(expression, Expr::Column { id, .. } if relation.schema().get(*id).is_some())
}

/// Whether `data_type` is acceptable as a `Mark` condition or comparison predicate.
fn is_boolean_or_null(data_type: &LogicalType) -> bool {
    data_type.legs().iter().all(|ty| matches!(ty, LogicalType::Null | LogicalType::Nothing | LogicalType::Scalar(ScalarType::Bool)))
}

/// Updates every `Expr::Column` type in `expression` to match `schema` (for columns widened to nullable by an outer join).
fn refresh_types(mut expression: Expr, schema: &Schema) -> Expr {
    expression.rewrite(&mut |expression| {
        if let Expr::Column { id, data_type } = expression
            && let Some(field) = schema.get(*id)
        {
            *data_type = field.data_type.clone();
        }
    });
    expression
}

/// Moves the tests that read only `right` from `conditions` into a filter over `right`. One that can fail stays behind a
/// test that stays.
fn push_right_filters(right: Arc<Relation>, conditions: &mut Tests) -> Result<Arc<Relation>> {
    let (remaining, right_only) = std::mem::take(conditions).split(|test| !belongs_to(test, right.schema()));
    *conditions = remaining;
    selected(right, right_only)
}

fn right_side_equi_key<'a>(test: &'a Expr, left: &Schema, right: &Schema) -> Option<&'a Expr> {
    let Expr::Binary { op: BinaryOp::Eq, left: first, right: second } = test else { return None };
    let forward = belongs_to(first, left) && belongs_to(second, right);
    let reverse = belongs_to(first, right) && belongs_to(second, left);
    decorrelate_step::right_key(first.as_ref(), second.as_ref(), forward, reverse)
}

/// Drops right-side rows whose equi-join key is null before a left or single join, and pushes right-only conjuncts below
/// it. The join would not match such a row either, so this only spares it the row.
fn exclude_null_keys(left: &Schema, right: Arc<Relation>, conditions: &mut Tests) -> Result<Arc<Relation>> {
    let right_schema = right.schema().clone();
    let right = push_right_filters(right, conditions)?;
    let mut non_null = Vec::new();
    for test in conditions.each() {
        if let Some(key) = right_side_equi_key(test, left, &right_schema) {
            remember_key(&mut non_null, key);
        }
    }
    if non_null.is_empty() { return Ok(right); }
    finish(right, non_null.into_iter().map(|key| Expr::unary(UnaryOp::IsNotNull, key)).collect())
}

/// Projects the relation onto `schema` where it holds every field of it with the same type.
fn restore(relation: Arc<Relation>, schema: &Schema) -> Result<Option<Arc<Relation>>> {
    if relation.schema() == schema { return Ok(Some(relation)); }
    let mut expressions = Vec::with_capacity(schema.len());
    for field in schema.fields() {
        let Some(actual) = relation.schema().get(field.id) else { return Ok(None) };
        if actual.data_type != field.data_type { return Ok(None); }
        expressions.push(NamedExpr { field: field.clone(), expr: actual.expression() });
    }
    Ok(Some(Arc::new(relation.project(expressions)?)))
}

fn mark_uncorrelated_and_steady(arguments: &[(usize, Expr)], condition: &Option<Expr>, comparison: &Expr) -> bool {
    arguments.is_empty() && !condition.iter().chain([comparison]).any(Expr::is_volatile)
}

/// `select-mark-join->semi-join` for an uncorrelated `Mark` relation: turns `σ mark (R mark_p,c E)` into `R ⋉_{p ∧ c} E`,
/// and `σ ¬mark (R mark_p,true E)` into `R ▷_p E`. A mark with a condition of its own, as `mark_as_join` leaves one, becomes
/// `R ▷_{p ∧ ¬(c IS FALSE)} E`. Without one the mark stays, which looks its comparison up by the value.
pub(crate) fn select_mark(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let Some((marked, predicate)) = selection(query) else { return Ok(None) };
    let RelationNode::Mark { input: outer, dependent, arguments, condition, comparison, output } = marked.node() else { return Ok(None) };
    let steady = mark_uncorrelated_and_steady(arguments, condition, comparison);
    let Some((kept, position, negated)) = decorrelate_step::eligible_test(steady, || selected_test(predicate, output.id)) else { return Ok(None) };
    let Some(joined) = selected_mark_join(outer, dependent, condition, comparison, negated)? else { return Ok(None) };
    let plan = extend_selected_mark(joined, output, negated, kept, position)?;
    Ok(restore(plan, query.schema())?.map(|plan| Rewrite::to(query, plan)))
}

fn extend_selected_mark(joined: Arc<Relation>, output: &Field, negated: bool, mut kept: Vec<Expr>, position: usize) -> Result<Arc<Relation>> {
    let mark = Expr::Coalesce(vec![Expr::Literal(Value::Bool(!negated)), Expr::Literal(Value::Null)]);
    kept.remove(position);
    finish(Arc::new(joined.extend(vec![NamedExpr { field: output.clone(), expr: mark }])?), kept)
}

fn selected(relation: Arc<Relation>, tests: Tests) -> Result<Arc<Relation>> {
    Ok(match tests.condition() { Some(predicate) => Arc::new(relation.filter(predicate)?), None => relation })
}

fn finish(relation: Arc<Relation>, conjuncts: Vec<Expr>) -> Result<Arc<Relation>> {
    Ok(match tested_in_order(conjuncts) { Some(predicate) => Arc::new(relation.filter(predicate)?), None => relation })
}

/// Whether the conjunct keeps the rows whose mark is true (`Some(false)`) or false (`Some(true)`), and nothing else.
fn tests_mark(conjunct: &Expr, mark: ColumnId) -> Option<bool> {
    let same = |expr: &Expr| expr.direct_column_id() == Some(mark);
    let (positive, negative) = match conjunct {
        Expr::Unary { op: UnaryOp::IsTrue, expr } => (same(expr), false),
        Expr::Unary { op: UnaryOp::Not | UnaryOp::IsFalse, expr } => (false, same(expr)),
        other => (same(other), false),
    };
    decorrelate_step::mark_test_polarity(positive, negative)
}

/// `σ mark (R A_exists (σp E)) = R ⋉p E`, and `σ ¬mark` the anti-join, where E reads no parameter bound from R.
/// An EXISTS is never null, so the rows each join keeps are exactly those the selection keeps.
fn exists_join(apply: &Applied<'_>, output: &Field, negated: bool) -> Result<Option<Arc<Relation>>> {
    let Applied { input: outer, dependent, ref correlation, .. } = *apply;
    let Some(lifted) = lift_disjoint(outer, dependent, correlation, Needed::Existence)? else { return Ok(None) };
    let conditions = lifted.filters.map(|filter| correlation.substitute(filter));
    let joined = build_mark_join(apply_shapes::mark_joined(negated, Arc::clone(outer), lifted.base, conditions.condition(), None))?;
    Ok(Some(Arc::new(joined.extend(vec![NamedExpr { field: output.clone(), expr: Expr::Literal(Value::Bool(!negated)) }])?)))
}

/// `σ mark (R A_mark (π c (σp E))) = R ⋉_{p ∧ c} E`, and `σ ¬mark` the anti-join on `p ∧ ¬(c IS FALSE)`.
fn mark_apply_join(apply: &Applied<'_>, output: &Field, negated: bool) -> Result<Option<Arc<Relation>>> {
    let Applied { input: outer, dependent, ref correlation, .. } = *apply;
    let [source] = dependent.schema().fields() else { return Ok(None) };
    let Some(lifted) = lift_disjoint(outer, dependent, correlation, Needed::Rows)? else { return Ok(None) };
    let Some(comparison) = lifted_output_expr(&lifted, source.id, correlation) else { return Ok(None) };
    let conditions = lifted.filters.map(|filter| correlation.substitute(filter));
    let joined = build_mark_join(apply_shapes::mark_joined(negated, Arc::clone(outer), lifted.base, conditions.condition(),
        decorrelate_step::mark_comparison(comparison == Expr::Literal(Value::Bool(true)), comparison)))?;
    let mark = Expr::Coalesce(vec![Expr::Literal(Value::Bool(!negated)), Expr::Literal(Value::Null)]);
    Ok(Some(Arc::new(joined.extend(vec![NamedExpr { field: output.clone(), expr: mark }])?)))
}

/// A dependent plan as `π(σ filters (ε computed (base)))`, where `base` reads no bound parameter, and `filters` and the
/// `computed` columns read only `base` and the bound parameters.
/// `filters` know which of them stood below which, so that none that can fail meets a row that one below it leaves out.
struct Lifted { base: Arc<Relation>, filters: Tests, computed: Vec<NamedExpr> }

impl Lifted {
    /// The columns of the base and the computed ones.
    fn ids(&self) -> BTreeSet<ColumnId> {
        self.base.schema().ids().into_iter().chain(self.computed.iter().map(|named| named.field.id)).collect()
    }

    /// Whether an operator over `base` meets rows that it never met in the dependent plan. It must not fail for one.
    fn meets_more_rows(&self, correlation: &Correlation<'_>) -> bool {
        self.filters.any(|filter| correlation.in_expression(filter))
    }
}

/// Moves the correlated selections of a dependent plan above its projections, inner joins, unnests and groupings, as the
/// reference's `pull-correlated-selection-up-towards-apply` does, leaving its uncorrelated selections beneath an unnest or
/// grouping, as its `push-decorrelated-selection-down-past-unnest` and `-past-group-by` do.
/// Conjuncts are lifted one by one, so a selection need not be ordered before another reading more columns, as the
/// reference's `push-decorrelated-selections-with-fewer-variables-down` orders them.
/// Operators that change nothing the reader needs of the dependent, such as a DISTINCT beneath an EXISTS, are dropped.
fn lift(relation: &Arc<Relation>, correlation: &Correlation<'_>, needed: Needed) -> Result<Option<Lifted>> {
    stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || lift_at(relation, correlation, needed))
}

fn lift_filter(input: &Arc<Relation>, predicate: &Expr, correlation: &Correlation<'_>, needed: Needed) -> Result<Option<Lifted>> {
    if decorrelate_step::total_pair(correlation.in_expression(predicate), || guards_fallible_unnest(input, predicate)) { return Ok(None); }
    let Some(mut lifted) = lift(input, correlation, row_need::beneath_selection(needed))? else { return Ok(None) };
    let Some(predicate) = inline(predicate.clone(), &lifted.computed) else { return Ok(None) };
    lifted.filters = lifted.filters.then(Tests::of(predicate));
    Ok(Some(lifted))
}

fn lift_projection(input: &Arc<Relation>, expressions: &[NamedExpr], correlation: &Correlation<'_>, needed: Needed) -> Result<Option<Lifted>> {
    let Some(mut lifted) = lift(input, correlation, needed)? else { return Ok(None) };
    let base = lifted.base.schema().ids();
    let Some(()) = append_lifted_computed(expressions, &base, &mut lifted.computed) else { return Ok(None) };
    Ok(Some(lifted))
}

fn split_inner_join_condition(
    condition: &Option<Expr>, computed: &[NamedExpr], filters: Tests, correlation: &Correlation<'_>,
) -> Option<(Tests, Tests)> {
    let Some(condition) = condition else { return Some((filters, Tests::default())); };
    let condition = inline(condition.clone(), computed)?;
    let (correlated, uncorrelated) = Tests::of(condition).split(|conjunct| correlation.in_expression(conjunct));
    if !decorrelate_step::lift_join_uncorrelated_safe(!filters.is_empty(), uncorrelated.any(|c| !decides(c))) { return None; }
    Some((filters.then(correlated), uncorrelated))
}

fn lift_inner_join(left: &Arc<Relation>, right: &Arc<Relation>, condition: &Option<Expr>, correlation: &Correlation<'_>) -> Result<Option<Lifted>> {
    let (Some(left), Some(right)) = (lift(left, correlation, Needed::Rows)?, lift(right, correlation, Needed::Rows)?) else { return Ok(None) };
    if !left.ids().is_disjoint(&right.ids()) { return Ok(None); }
    let mut computed = left.computed;
    computed.extend(right.computed);
    let Some((filters, kept)) = split_inner_join_condition(condition, &computed, left.filters.beside(right.filters), correlation) else { return Ok(None) };
    let (kind, condition) = decorrelate_step::lifted_join(kept.condition());
    Ok(Some(Lifted { base: Arc::new(Relation::join(left.base, right.base, kind, condition)?), filters, computed }))
}

fn lift_preserved_side<'a>(
    left: &'a Arc<Relation>, right: &'a Arc<Relation>, condition: &Option<Expr>, correlation: &Correlation<'_>,
) -> Option<(bool, &'a Arc<Relation>, &'a Arc<Relation>)> {
    let on_left = !correlation.references(right);
    let (kept, other) = if on_left { (left, right) } else { (right, left) };
    if correlation.references(other) || condition.iter().any(|p| correlation.in_expression(p)) { return None; }
    Some((on_left, kept, other))
}

fn lift_preserved_join(left: &Arc<Relation>, right: &Arc<Relation>, kind: JoinKind, condition: &Option<Expr>, correlation: &Correlation<'_>) -> Result<Option<Lifted>> {
    let Some((on_left, kept, other)) = lift_preserved_side(left, right, condition, correlation) else { return Ok(None) };
    let operator = Operator::Join { kind, left: on_left };
    let Some((base, filters)) = settle_over(kept, correlation, operator, || condition.iter().all(decides))? else { return Ok(None) };
    if !base.schema().ids().is_disjoint(&other.schema().ids()) { return Ok(None); }
    let (left, right) = decorrelate_step::preserved_order(on_left, base, Arc::clone(other));
    Ok(Some(Lifted { base: Arc::new(Relation::join(left, right, kind, condition.clone())?), filters, computed: Vec::new() }))
}

fn mark_refs_correlation(
    dependent: &Relation, arguments: &[(usize, Expr)], condition: &Option<Expr>, comparison: &Expr, correlation: &Correlation<'_>,
) -> bool {
    correlation.references(dependent)
        || arguments.iter().any(|(_, expr)| correlation.in_expression(expr))
        || condition.iter().chain([comparison]).any(|expr| correlation.in_expression(expr))
}

fn mark_schema_compatible(base: &Schema, dependent: &Schema, output_id: ColumnId) -> bool {
    base.ids().is_disjoint(&dependent.ids()) && base.get(output_id).is_none()
}

#[allow(clippy::too_many_arguments)]
fn lift_mark(
    input: &Arc<Relation>, dependent: &Arc<Relation>, arguments: &[(usize, Expr)],
    condition: &Option<Expr>, comparison: &Expr, output: &Field, correlation: &Correlation<'_>,
) -> Result<Option<Lifted>> {
    if mark_refs_correlation(dependent, arguments, condition, comparison, correlation) { return Ok(None); }
    let steady = || mark_infallible(arguments, condition, comparison);
    let Some((base, filters)) = settle_over(input, correlation, Operator::Mark, steady)? else { return Ok(None) };
    if !mark_schema_compatible(base.schema(), dependent.schema(), output.id) { return Ok(None); }
    let schema = base.schema().concat(&Schema::new(vec![output.clone()])?)?;
    let node = RelationNode::Mark { input: base, dependent: Arc::clone(dependent), arguments: arguments.to_vec(),
        condition: condition.clone(), comparison: comparison.clone(), output: output.clone() };
    Ok(Some(Lifted { base: Arc::new(Relation::new(schema, node)?), filters, computed: Vec::new() }))
}

fn lift_unnest(
    input: &Arc<Relation>, expr: &Expr, element: &Field, ordinality: &Option<Field>, outer: bool, correlation: &Correlation<'_>,
) -> Result<Option<Lifted>> {
    if correlation.in_expression(expr) { return Ok(None); }
    let Some(lifted) = lift(input, correlation, Needed::Rows)? else { return Ok(None) };
    if !apply_shapes::lifts_over(Operator::Expand, lifted.meets_more_rows(correlation), infallible(expr)) { return Ok(None); }
    let Some((base, filters)) = settle(lifted, correlation)? else { return Ok(None) };
    let fields = base.schema().fields().iter().cloned().chain([element.clone()]).chain(ordinality.clone()).collect();
    let unnested = Relation::new(Schema::new(fields)?, RelationNode::Unnest {
        input: base, expr: expr.clone(), element: element.clone(), ordinality: ordinality.clone(), outer,
    })?;
    Ok(Some(Lifted { base: Arc::new(unnested), filters, computed: Vec::new() }))
}

fn filter_has_row_copy(filter: &Expr) -> bool {
    let mut copied = false;
    filter.visit(&mut |expression| copied |= matches!(expression, Expr::RowCopy(_)));
    copied
}

fn filter_uses_only_keys(filter: &Expr, keys: &[(ColumnId, Expr)]) -> bool {
    respects_groups(filter) && !filter_has_row_copy(filter)
        && filter.referenced_columns().iter().all(|id| keys.iter().any(|(key, _)| key == id))
}

fn regroup_filter(mut filter: Expr, keys: &[(ColumnId, Expr)]) -> Option<Expr> {
    if !filter_uses_only_keys(&filter, keys) { return None; }
    filter.rewrite(&mut |expression| {
        if let Expr::Column { id, .. } = expression
            && let Some((_, group)) = keys.iter().find(|(key, _)| key == id)
        {
            *expression = group.clone();
        }
    });
    Some(filter)
}

fn group_key_bindings(groups: &[NamedExpr], computed: &[NamedExpr]) -> Vec<(ColumnId, Expr)> {
    groups.iter().filter_map(|group| match inline(group.expr.clone(), computed)? {
        Expr::Column { id, .. } => Some((id, group.field.expression())),
        _ => None,
    }).collect()
}

fn aggregate_never_fails(groups: &[NamedExpr], aggregates: &[AggregateExpr]) -> bool {
    groups.iter().all(|g| infallible(&g.expr)) && aggregates.iter().all(aggregates_infallibly)
}

fn lift_aggregate(
    relation: &Relation, input: &Arc<Relation>, groups: &[NamedExpr], aggregates: &[AggregateExpr], correlation: &Correlation<'_>,
) -> Result<Option<Lifted>> {
    if aggregate_captures(relation, aggregates, correlation) { return Ok(None); }
    let safe = || aggregate_never_fails(groups, aggregates);
    let Some(lifted) = lift_over(input, correlation, Operator::Group, safe)? else { return Ok(None) };
    let keys = group_key_bindings(groups, &lifted.computed);
    let Some((base, filters)) = settle(lifted, correlation)? else { return Ok(None) };
    let Some(regrouped) = filters.try_map(|filter| regroup_filter(filter, &keys)) else { return Ok(None) };
    let node = RelationNode::Aggregate { input: base, groups: groups.to_vec(), aggregates: aggregates.to_vec() };
    let grouped = Relation::new(relation.schema().clone(), node)?;
    Ok(Some(Lifted { base: Arc::new(grouped), filters: regrouped, computed: Vec::new() }))
}

fn lift_passthrough_node(relation: &Relation, needed: Needed) -> Option<&Arc<Relation>> {
    match relation.node() {
        RelationNode::Distinct { input } | RelationNode::Sort { input, .. } if row_need::drops_order(needed) => Some(input),
        RelationNode::Limit { input, offset, fetch } | RelationNode::SortLimit { input, offset, fetch, .. }
            if drops_bound(needed, offset.is_some(), fetch.as_ref()) => Some(input),
        _ => None,
    }
}

fn lift_compound(relation: &Relation, correlation: &Correlation<'_>) -> Result<Option<Lifted>> {
    match relation.node() {
        RelationNode::Join { left, right, kind, condition } =>
            lift_join_by_kind(left, right, *kind, condition, correlation),
        RelationNode::Mark { input, dependent, arguments, condition, comparison, output } =>
            lift_mark(input, dependent, arguments, condition, comparison, output, correlation),
        _ => lift_expansion(relation, correlation),
    }
}

fn lift_at(relation: &Arc<Relation>, correlation: &Correlation<'_>, needed: Needed) -> Result<Option<Lifted>> {
    if !correlation.references(relation) {
        return Ok(Some(Lifted { base: Arc::clone(relation), filters: Tests::default(), computed: Vec::new() }));
    }
    if let Some(input) = lift_passthrough_node(relation, needed) {
        return lift(input, correlation, needed);
    }
    lift_correlated(relation, correlation, needed)
}

fn lift_correlated(relation: &Relation, correlation: &Correlation<'_>, needed: Needed) -> Result<Option<Lifted>> {
    match relation.node() {
        RelationNode::Filter { input, predicate } => lift_filter(input, predicate, correlation, needed),
        RelationNode::Project { input, expressions } | RelationNode::Rename { input, expressions, .. }
        | RelationNode::Extend { input, expressions } => lift_projection(input, expressions, correlation, needed),
        _ => lift_compound(relation, correlation),
    }
}

fn settled_group_column(expression: &Expr, reading: Reading) -> usize {
    let Expr::Column { data_type, .. } = expression else { return 0; };
    let k = kinds(data_type);
    usize::from(!answers_alike(Reading::Value, k) && answers_alike(reading, k))
}

fn closed_group_refs(expression: &Expr) -> usize {
    match expression {
        Expr::Binary { op: BinaryOp::Eq | BinaryOp::NotEq | BinaryOp::IsDistinctFrom | BinaryOp::IsNotDistinctFrom, left, right } =>
            settled_group_column(left.as_ref(), Reading::Equality) + settled_group_column(right.as_ref(), Reading::Equality),
        Expr::Binary { op: BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq, left, right } =>
            settled_group_column(left.as_ref(), Reading::Order) + settled_group_column(right.as_ref(), Reading::Order),
        Expr::Unary { op: UnaryOp::IsNull | UnaryOp::IsNotNull, expr } => settled_group_column(expr.as_ref(), Reading::Equality),
        _ => 0,
    }
}

/// Whether `filter` answers alike for any two values that a group puts together ([`answers_alike`]).
fn respects_groups(filter: &Expr) -> bool {
    let (mut open, mut closed) = (0, 0);
    filter.visit(&mut |expression| {
        open += usize::from(matches!(expression, Expr::Column { data_type, .. } if !answers_alike(Reading::Value, kinds(data_type))));
        closed += closed_group_refs(expression);
    });
    decorrelate_step::respects_groups_balanced(open, closed)
}

/// How equal values of the type can differ. Numbers of every type share one order.
fn kinds(data_type: &LogicalType) -> Kinds {
    match plain_type(data_type) {
        LogicalType::Null | LogicalType::Scalar(ScalarType::Bool | ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64
            | ScalarType::Utf8 | ScalarType::Binary | ScalarType::Uuid | ScalarType::DateDay) => Kinds::Identical,
        LogicalType::Scalar(_) => Kinds::OneOrder,
        ty => decorrelate_step::union_order(ty.all_legs_match(numeric_or_null), Kinds::OneOrder, Kinds::Mixed),
    }
}

fn staged_unnest_expr<'a>(input: &'a Relation, expr: &'a Expr, columns: &[ColumnId]) -> &'a Expr {
    let (Expr::Column { id, .. }, RelationNode::Extend { input: base, expressions } | RelationNode::Project { input: base, expressions }) = (expr, input.node())
        else { return expr; };
    let available = columns.iter().all(|column| base.schema().get(*column).is_some());
    let replacement = expressions.iter().find(|named| named.field.id == *id).map(|named| &named.expr);
    decorrelate_step::staged_expression(available, replacement, expr)
}

/// Whether `predicate` would push below an uncorrelated `Unnest` in `relation` whose staged list expression can fail
/// (such as `UNNEST(ARRAY[1 / x]) WHERE x = outer.k`). Lifting `predicate` out into a join condition would evaluate that
/// list expression over rows the correlated filter would have excluded first.
fn guards_fallible_unnest(relation: &Relation, predicate: &Expr) -> bool {
    let columns = predicate.referenced_columns();
    if columns.is_empty() { return false; }
    let RelationNode::Unnest { input, expr, .. } = relation.node() else { return false; };
    if !columns.iter().all(|id| input.schema().get(*id).is_some()) { return false; }
    let column_list: Vec<ColumnId> = columns.into_iter().collect();
    !infallible(staged_unnest_expr(input, expr, &column_list))
}

/// The lifted plan with its computed columns and uncorrelated selections evaluated over its base, to go beneath an
/// operator only its correlated selections, returned beside it, move above; `None` where a computed column reads a
/// bound parameter, or can fail on a row that a correlated selection excludes.
/// The selections read only the base, so they run first and the columns are computed over the rows they keep.
fn settle(lifted: Lifted, correlation: &Correlation<'_>) -> Result<Option<(Arc<Relation>, Tests)>> {
    let any_correlated = lifted.computed.iter().any(|named| correlation.in_expression(&named.expr));
    let (correlated, uncorrelated) = lifted.filters.split(|filter| correlation.in_expression(filter));
    let any_fallible = lifted.computed.iter().any(|named| !infallible(&named.expr));
    if !decorrelate_step::settle_lifted_allowed(any_correlated, !correlated.is_empty(), any_fallible) { return Ok(None); }
    let rows = selected(lifted.base, uncorrelated)?;
    let base = if lifted.computed.is_empty() { rows } else { Arc::new(rows.extend(lifted.computed)?) };
    Ok(Some((base, correlated)))
}

fn positive(fetch: &Expr) -> bool {
    let rows = match fetch {
        Expr::Literal(Value::I8(rows)) => i64::from(*rows),
        Expr::Literal(Value::I16(rows)) => i64::from(*rows),
        Expr::Literal(Value::I32(rows)) => i64::from(*rows),
        Expr::Literal(Value::I64(rows)) => *rows,
        _ => return false,
    };
    decorrelate_step::positive_fetch_rows(rows)
}

fn reads_computed_row_copy(expression: &Expr, computed: &[NamedExpr]) -> bool {
    let mut copied = false;
    expression.visit(&mut |expression| if let Expr::RowCopy(fields) = expression {
        copied |= fields.iter().any(|field| computed.iter().any(|named| named.field.id == field.id));
    });
    copied
}

/// Replaces each reference to a computed column with its definition, or `None` where a row copy reads one.
fn inline(mut expression: Expr, computed: &[NamedExpr]) -> Option<Expr> {
    if computed.is_empty() { return Some(expression); }
    if reads_computed_row_copy(&expression, computed) { return None; }
    expression.rewrite(&mut |expr| substitute_column(expr, computed));
    Some(expression)
}

fn unnumbered(expressions: &[NamedExpr]) -> Option<&[NamedExpr]> {
    decorrelate_step::liftable_projection(expressions, expressions.iter().any(|named| numbers_rows(&named.expr)))
}

fn captures(arguments: &[(usize, Expr)], index: usize, ty: &LogicalType) -> bool {
    arguments.iter().any(|(slot, argument)| *slot == index && argument.data_type() == *ty)
}

fn variable_list(ty: &LogicalType) -> bool {
    matches!(ty, LogicalType::List { kind: ListKind::List, element } if unnest_scalar_legs(element))
}

fn supported_unnest_leg(ty: &LogicalType) -> bool {
    variable_list(ty) || plain_unnest_scalar(ty)
}

fn literal_unnest_input<'a>(mut cells: impl Iterator<Item = &'a Expr>) -> Option<UnnestInput> {
    decorrelate_step::literal_unnest(cells.all(plain_unnest_cell), UnnestInput::PlainLiterals)
}

fn literal_scalar(item: &Expr) -> bool {
    matches!(item, Expr::Literal(value) if plain_unnest_scalar(&value.logical_type()))
}

fn plain_list_items(expr: &Expr, items: &[Expr]) -> bool {
    decorrelate_step::total_pair(plain_unnest_list_type_ok(&expr.data_type(), items.len()), || items.iter().all(literal_scalar))
}

fn unnest_projection_allowed(named: &NamedExpr, outer: bool) -> bool {
    let guarded = apply_shapes::is_guarded(outer, named.expr.direct_column_id().is_some());
    decorrelate_step::unnest_projection(numbers_rows(&named.expr), guarded)
}

fn unnest_type(ty: LogicalType, outer: bool) -> LogicalType {
    decorrelate_step::unnest_result_type(outer, ty, LogicalType::maybe)
}

fn unnest_field(field: &Field, outer: bool) -> Field {
    let mut field = field.clone();
    field.data_type = unnest_type(field.data_type, outer);
    field
}

fn validate_unnest_source(
    input: &Schema, table: &Schema, data_type: &LogicalType, element: &Field, arguments: &[(usize, Expr)], index: usize,
) -> Option<()> {
    decorrelate_step::total_pair(unnest_list_and_element_valid(data_type, element, input, table),
        || unnest_arguments_valid(input, arguments, index, data_type)).then_some(())
}

fn filtered_unnest(
    input: &Arc<Relation>, dependent: &Arc<Relation>, table: &Arc<Relation>, predicate: &Expr,
    correlation: &Correlation<'_>, outer: bool, ids: &mut Ids,
) -> Result<Option<Arc<Relation>>> {
    if outer { return filtered_left_unnest(input, dependent, table, predicate, correlation, ids); }
    let Some(unnested) = unnested(input, table, correlation, false, ids)? else { return Ok(None) };
    Ok(Some(Arc::new(unnested.filter(correlation.substitute(predicate.clone()))?)))
}

fn lift_disjoint(
    input: &Relation, dependent: &Arc<Relation>, correlation: &Correlation<'_>, needed: Needed,
) -> Result<Option<Lifted>> {
    let Some(lifted) = lift(dependent, correlation, needed)? else { return Ok(None) };
    let disjoint = input.schema().ids().is_disjoint(&lifted.base.schema().ids());
    Ok(decorrelate_step::independent_columns(lifted, disjoint))
}

fn inline_tests(condition: &Option<Expr>, computed: &[NamedExpr]) -> Option<Tests> {
    match condition {
        Some(condition) => inline(condition.clone(), computed).map(Tests::of),
        None => Some(Tests::default()),
    }
}

fn checked_mark_inputs(
    base: Arc<Relation>, mut conditions: Tests, comparison: Expr,
) -> Result<Option<(Arc<Relation>, Option<Expr>, Expr)>> {
    let base = push_right_filters(base, &mut conditions)?;
    let condition = conditions.condition();
    let valid = condition.iter().chain([&comparison]).all(|predicate| is_boolean_or_null(&predicate.data_type()));
    Ok(decorrelate_step::mark_inputs(valid, base, condition, comparison))
}

fn boolean_condition(condition: &Option<Expr>) -> bool {
    condition.as_ref().is_none_or(|predicate| is_boolean_or_null(&predicate.data_type()))
}

fn mark_liftable(dependent: &Relation, arguments: &[(usize, Expr)], condition: &Option<Expr>, comparison: &Expr) -> bool {
    decorrelate_step::correlated_mark(
        !arguments.is_empty(), || movable(dependent, arguments),
        || !condition.iter().chain([comparison]).any(Expr::is_volatile),
    )
}

fn selected_apply_mark(query: &Relation) -> Option<(Applied<'_>, &Field, Vec<Expr>, usize, bool)> {
    let (applied, predicate) = selection(query)?;
    let apply = Applied::of(applied)?;
    let output = apply.output?;
    let (kept, position, negated) = selected_test(predicate, output.id)?;
    Some((apply, output, kept, position, negated))
}

fn join_selected_apply(apply: &Applied<'_>, output: &Field, negated: bool) -> Result<Option<Arc<Relation>>> {
    match apply.kind {
        ApplyKind::Exists => exists_join(apply, output, negated),
        ApplyKind::Mark => mark_apply_join(apply, output, negated),
        ApplyKind::Inner | ApplyKind::Left | ApplyKind::Single | ApplyKind::Semi | ApplyKind::Anti
        | ApplyKind::Scalar | ApplyKind::Pull | ApplyKind::PullMany | ApplyKind::LeftUnnest => Ok(None),
    }
}

fn selected_mark_join(
    outer: &Arc<Relation>, dependent: &Arc<Relation>, condition: &Option<Expr>, comparison: &Expr, negated: bool,
) -> Result<Option<Arc<Relation>>> {
    let always = *comparison == Expr::Literal(Value::Bool(true));
    if !join_push::mark_joins(negated, always || condition.is_some()) { return Ok(None); }
    let comparison = decorrelate_step::mark_comparison(always, comparison).cloned();
    build_mark_join(apply_shapes::mark_joined(negated, Arc::clone(outer), Arc::clone(dependent), condition.clone(), comparison)).map(Some)
}

fn selected_test(predicate: &Expr, output: ColumnId) -> Option<(Vec<Expr>, usize, bool)> {
    let kept = conjuncts(predicate.clone());
    let (position, negated) = mark_test(&kept, output)?;
    Some((kept, position, negated))
}

fn comparable_fields(schema: &Schema) -> bool {
    schema.fields().iter().all(|field| crate::validate_equality_types(&field.data_type, &field.data_type).is_ok())
}

fn fitting_rules(kind: ApplyKind) -> impl Iterator<Item = Rule> {
    WAYS.into_iter().filter(move |(way, _)| apply_shapes::fits(*way, kind)).map(|(_, rule)| rule)
}

fn aggregate_captures(relation: &Relation, aggregates: &[AggregateExpr], correlation: &Correlation<'_>) -> bool {
    relation.expressions().into_iter().any(|e| correlation.in_expression(e)) || correlation.in_fractions(aggregates)
}

fn lift_over(
    input: &Arc<Relation>, correlation: &Correlation<'_>, operator: Operator, safe: impl FnOnce() -> bool,
) -> Result<Option<Lifted>> {
    let Some(lifted) = lift(input, correlation, Needed::Rows)? else { return Ok(None) };
    let allowed = apply_shapes::lifts_over(operator, lifted.meets_more_rows(correlation), safe());
    Ok(allowed.then_some(lifted))
}

fn settle_over(
    input: &Arc<Relation>, correlation: &Correlation<'_>, operator: Operator, safe: impl FnOnce() -> bool,
) -> Result<Option<(Arc<Relation>, Tests)>> {
    let Some(lifted) = lift_over(input, correlation, operator, safe)? else { return Ok(None) };
    settle(lifted, correlation)
}

fn mark_infallible(arguments: &[(usize, Expr)], condition: &Option<Expr>, comparison: &Expr) -> bool {
    arguments.is_empty() && condition.iter().chain([comparison]).all(decides)
}

fn singleton_match(condition: &Option<Expr>, matching: Expr) -> Expr {
    match condition {
        None | Some(Expr::Literal(Value::Bool(true))) => matching,
        Some(test) => Expr::binary(BinaryOp::And, test.clone(), matching),
    }
}

fn literal_key_capture<'a>(
    source: &Relation, input: &Schema, correlation: &Correlation<'a>,
) -> Option<(Field, usize, &'a Expr)> {
    let [(parameter, argument)] = correlation.arguments else { return None };
    if !i64_column(input, argument) { return None; }
    let (key, count) = extract_literal_key_filter(source, *parameter)?;
    Some((key, count, argument))
}

fn materialize_computed(lifted: Lifted) -> Result<Arc<Relation>> {
    if lifted.computed.is_empty() { return Ok(lifted.base); }
    Ok(Arc::new(lifted.base.extend(lifted.computed)?))
}

fn singleton_probe<'a>(
    input: &Relation, dependent: &'a Relation,
) -> Option<(&'a Arc<Relation>, &'a Arc<Relation>, &'a Option<Expr>, usize)> {
    let (preserved, supplied, condition) = singleton_outer_sides(dependent)?;
    let count = small_literal_rows(input)?;
    if small_literal_rows(preserved) != Some(1) { return None; }
    if !singleton_condition_valid(condition, preserved.schema(), supplied.schema()) { return None; }
    Some((preserved, supplied, condition, count))
}

fn remember_key(non_null: &mut Vec<Expr>, key: &Expr) {
    if decorrelate_step::fresh_key(infallible(key), non_null.contains(key)) {
        non_null.push(key.clone());
    }
}

fn project_ungrouped(
    apply: &Applied<'_>, outputs: Vec<NamedExpr>, adapt: impl Fn(Expr, &LogicalType) -> Option<Expr>,
) -> Option<Vec<NamedExpr>> {
    let scalar = ungrouped_target(apply, outputs.len())?;
    let mut projected = Vec::with_capacity(apply.input.schema().len() + outputs.len());
    projected.extend(carried_fields(apply.input));
    for named in outputs {
        let target = scalar.or_else(|| apply.query.schema().get(named.field.id))?;
        let expr = adapt(apply.correlation.substitute(named.expr), &target.data_type)?;
        projected.push(NamedExpr { field: target.clone(), expr });
    }
    Some(projected)
}

fn ungrouped_target<'a>(apply: &Applied<'a>, count: usize) -> Option<Option<&'a Field>> {
    let relational = matches!(apply.kind, ApplyKind::Inner | ApplyKind::Left | ApplyKind::Single);
    decorrelate_step::ungrouped_output(apply.kind == ApplyKind::Scalar, relational, apply.output, count)
}

fn outer_table_rows(
    input: &Arc<Relation>, list: Expr, element: &Field, ordinality: Option<&Field>, ids: &mut Ids,
) -> Result<(Arc<Relation>, Field)> {
    let staged = hidden(ids.next()?, "_unnest", list.data_type());
    let extended = Arc::new(Arc::clone(input).extend(vec![NamedExpr { field: staged.clone(), expr: list }])?);
    let position = hidden(ids.next()?, "_ordinal", LogicalType::Scalar(ScalarType::I32).maybe());
    let nullable_element = unnest_field(element, true);
    let fields = extended.schema().fields().iter().cloned().chain([nullable_element.clone(), position.clone()]).collect();
    let mut rows = Arc::new(Relation::new(Schema::new(fields)?, RelationNode::Unnest {
        input: extended, expr: staged.expression(), element: nullable_element, ordinality: Some(position.clone()), outer: true,
    })?);
    if let Some(ordinality) = ordinality {
        let field = unnest_field(ordinality, true);
        rows = Arc::new(rows.extend(vec![NamedExpr { field: field.clone(), expr: Expr::cast_target(position.expression(), CastTarget::fixed(field.data_type)) }])?);
    }
    Ok((rows, position))
}

fn collection_output<'a>(
    apply: &'a Applied<'_>, base: &Relation, aggregate: &AggregateExpr, argument: ColumnId, empty: EmptyCollection, projected: &NamedExpr,
) -> Option<(LogicalType, &'a Field)> {
    let (list_type, declared) = collection_list_type(base, aggregate, argument, empty)?;
    Some((list_type, collection_target_field(apply, projected, &declared)?))
}

fn substitute_column(expr: &mut Expr, computed: &[NamedExpr]) {
    let Some(id) = expr.direct_column_id() else { return };
    if let Some(named) = computed.iter().find(|named| named.field.id == id) {
        *expr = named.expr.clone();
    }
}

fn numeric_or_null(ty: &LogicalType) -> bool {
    match ty {
        LogicalType::Null => true,
        LogicalType::Scalar(scalar) => rtdb_lang::is_numeric_scalar(scalar),
        _ => false,
    }
}

fn literal_parent(relation: &Relation) -> Option<&Relation> {
    match relation.node() {
        RelationNode::Project { input, expressions } | RelationNode::Rename { input, expressions, .. }
        | RelationNode::Extend { input, expressions } => plain_projection(input, expressions).then_some(input.as_ref()),
        RelationNode::Reference { binding } => Some(&binding.relation),
        _ => None,
    }
}

fn outer_presence(position: &Field, missing: &Expr, filter: Option<Expr>) -> Expr {
    let present = Expr::unary(UnaryOp::IsNotNull, position.expression());
    let Some(filter) = filter else { return present };
    let guarded = Expr::Case { branches: vec![(missing.clone(), Expr::Literal(Value::Bool(false)))], otherwise: Box::new(filter) };
    Expr::binary(BinaryOp::And, present, guarded)
}

fn lift_join_by_kind(
    left: &Arc<Relation>, right: &Arc<Relation>, kind: JoinKind, condition: &Option<Expr>, correlation: &Correlation<'_>,
) -> Result<Option<Lifted>> {
    if decorrelate_step::inner_lift(kind) {
        lift_inner_join(left, right, condition, correlation)
    } else {
        lift_preserved_join(left, right, kind, condition, correlation)
    }
}

fn lift_expansion(relation: &Relation, correlation: &Correlation<'_>) -> Result<Option<Lifted>> {
    match relation.node() {
        RelationNode::Unnest { input, expr, element, ordinality, outer } =>
            lift_unnest(input, expr, element, ordinality, *outer, correlation),
        RelationNode::Aggregate { input, groups, aggregates } if !groups.is_empty() =>
            lift_aggregate(relation, input, groups, aggregates, correlation),
        _ => Ok(None),
    }
}

fn drops_bound(needed: Needed, skips: bool, fetch: Option<&Expr>) -> bool {
    row_need::drops_limit(needed, skips, fetch.is_none_or(positive))
}
