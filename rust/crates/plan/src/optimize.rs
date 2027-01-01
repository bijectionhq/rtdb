//! Chooses the rewrites of a plan and the order of its joins. `rules` holds what may be rewritten.

#[cfg(verus_keep_ghost)]
use vstd::prelude::verus_spec;

use std::{collections::BTreeSet, sync::Arc};
use crate::{BinaryOp, ColumnId, Expr, JoinKind, NamedExpr, QualifiedTable, Relation, RelationNode, Schema};
use {rtdb_storage_encoding::{logical::LogicalType, value::Value}, rtdb_value::error::Result};

use crate::{Ids, PhysicalNode, Scan, ScanPath, with_children};
use crate::can_fail::decides;
use crate::expr::boolean_terms;
use crate::row_estimate::{group_product, join_cardinality, joined_rows, share, smaller_estimate};
use crate::rules::{self, EqualityClasses, Rewrite, has_volatile_input, reorderable_join};
#[path = "optimize_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod optimize_step;
use optimize_step as step;
use crate::join_evidence::{JoinBuildReason, JoinPlanEvidence};

pub fn prepare(relation: Arc<Relation>, decorrelates: bool) -> Result<Arc<Relation>> {
    use step::Preparation;
    let rewrite = match step::preparation_step(relation_rewrite_flags(&relation), decorrelates) {
        Preparation::Marks { decorrelate } => prepare_marks(&relation, decorrelate)?,
        Preparation::Applies => dependent_plans_as_joins(&relation, &mut Ids::after(&relation)?)?,
        Preparation::Conditions => take_conditions_apart(&relation)?,
        Preparation::Unchanged => Rewrite::same(&relation),
    };
    converge(rewrite)
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == (seen.0 || child.0),
        out.1 == (seen.1 || child.1),
        out.2 == (seen.2 || child.2),
))]
fn merge_rewrite_flags(seen: (bool, bool, bool), child: (bool, bool, bool)) -> (bool, bool, bool) {
    (seen.0 | child.0, seen.1 | child.1, seen.2 | child.2)
}

fn relation_rewrite_flags(relation: &Relation) -> (bool, bool, bool) {
    stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || {
        let flags = match relation.node() {
            RelationNode::Mark { .. } => (true, false, false),
            RelationNode::Apply { .. } => (false, true, false),
            RelationNode::Join { condition: Some(_), .. } => (false, false, true),
            _ => (false, false, false),
        };
        relation.children().into_iter().fold(flags, |seen, child| merge_rewrite_flags(seen, relation_rewrite_flags(child)))
    })
}

fn converge(mut rewrite: Rewrite) -> Result<Arc<Relation>> {
    const MAX_PASSES: usize = 6;
    for _ in 0..MAX_PASSES {
        let before = Arc::clone(rewrite.plan());
        rewrite = rewrite.then(rules::without_unused_columns)?.then(push)?;
        let after = rewrite.plan();
        if step::converged(Arc::ptr_eq(&before, after), ||
            stacker::maybe_grow(512 * 1024, 16 * 1024 * 1024, || before == *after)) { break; }
    }
    Ok(rewrite.into_plan())
}

/// The rewrite that `rule` makes, or none where it does not apply.
fn or_same(query: &Arc<Relation>, rewrite: Option<Rewrite>) -> Rewrite { rewrite.unwrap_or_else(|| Rewrite::same(query)) }

/// A finite identity selection can become a single scan predicate before generic decorrelation turns its Mark into a semi
/// join.
fn select_memberships(query: &Arc<Relation>) -> Result<Rewrite> {
    Rewrite::from_the_leaves(query, (), &|_, _, ()| Some(()), &mut |query, ()| match rules::select_membership(query)? {
        Some(selected) => selected.then(|extended| Rewrite::beneath(extended, push_selection)),
        None => Ok(Rewrite::same(query)),
    })
}

/// Rewrites the dependent plans of applies and marks into joins.
pub fn decorrelate(relation: Arc<Relation>, ids: &mut Ids) -> Result<Arc<Relation>> {
    Ok(dependent_plans_as_joins(&relation, ids)?.into_plan())
}

/// The selections move beneath the applies first. A selection on the mark of an apply then takes both as one semi or anti
/// join, so such an apply waits for the selection above it.
fn dependent_plans_as_joins(query: &Arc<Relation>, ids: &mut Ids) -> Result<Rewrite> {
    let mut as_join = |query: &Arc<Relation>, waits: bool| rewrite_dependent(query, waits, ids);
    Rewrite::from_the_root(query, &|query| Ok(or_same(query, rules::select_beneath_apply(query)?)))?
        .then(|query| Rewrite::from_the_leaves(query, false, &|query, input, _| Some(rules::selects_applied_mark(query, input)), &mut as_join))?
        .then(take_conditions_apart)
}

fn rewrite_dependent(query: &Arc<Relation>, waits: bool, ids: &mut Ids) -> Result<Rewrite> {
    match query.node() {
        RelationNode::Apply { .. } if !waits => Ok(or_same(query, rules::apply_as_join(query, ids)?)),
        RelationNode::Mark { .. } => Ok(or_same(query, rules::mark_as_join(query)?)),
        RelationNode::Filter { input, .. } => rewrite_selected_mark(query, input, ids),
        _ => Ok(Rewrite::same(query)),
    }
}

fn selected_apply(query: &Arc<Relation>, ids: &mut Ids) -> Result<Rewrite> {
    match rules::select_applied_mark(query)? {
        Some(joined) => Ok(joined),
        None => Rewrite::beneath(query, |apply| Ok(or_same(apply, rules::apply_as_join(apply, ids)?))),
    }
}

/// Decorrelation lifts a condition once for each dependent plan around it, and keeps it as one until none is left.
fn take_conditions_apart(query: &Arc<Relation>) -> Result<Rewrite> {
    Rewrite::from_the_leaves(query, (), &|_, _, ()| Some(()), &mut |query, ()| Ok(or_same(query, rules::condition_by_conjuncts(query)?)))
}

/// Push selections and bounds even under a slice, but only reorder a whole, unobserved join run.
fn push(query: &Arc<Relation>) -> Result<Rewrite> {
    #[derive(Clone, Copy)]
    enum Position { Root, Member, Observed }

    let below = |query: &Arc<Relation>, input: &Arc<Relation>, position: Position| {
        if query.node().pushdown_barrier() { return None; }
        if matches!(position, Position::Observed) || query.node().observes_join_order() { return Some(Position::Observed); }
        let parent = reorderable_join(query);
        Some(if step::outer_join_run(parent, parent && reorderable_join(input)) { Position::Root } else { Position::Member })
    };
    Rewrite::from_the_leaves(query, Position::Root, &below, &mut |query, position| {
        push_node(query, matches!(position, Position::Root))
    })
}

fn push_node(query: &Arc<Relation>, outermost: bool) -> Result<Rewrite> {
    match query.node() {
        RelationNode::Filter { .. } => push_selection(query),
        RelationNode::Limit { .. } => bound(query),
        RelationNode::Sort { .. } => Ok(or_same(query, rules::sort_with_no_bound(query)?)),
        _ => push_relational(query, outermost),
    }
}

fn push_relational(query: &Arc<Relation>, outermost: bool) -> Result<Rewrite> {
    match query.node() {
        RelationNode::Project { .. } => Ok(or_same(query, rules::fuse_projections(query)?)),
        RelationNode::Aggregate { .. } => Ok(or_same(query, rules::count_presence(query)?)),
        RelationNode::Join { .. } => join(query)?.then(|joined| order_join_run(joined, outermost)),
        _ => Ok(Rewrite::same(query)),
    }
}

fn order_join_run(joined: &Arc<Relation>, outermost: bool) -> Result<Rewrite> {
    if step::order_run(outermost, outermost && reorderable_join(joined)) { rules::joins_reordered(joined, &reorder_by(Arc::clone(joined), None)?) }
    else { Ok(Rewrite::same(joined)) }
}

/// Moves a selection down. Selections over a scan are one conjunction, as the reference merges them. Elsewhere they stay
/// stacked, so the lower one drops its rows before the upper one evaluates them.
fn push_selection(query: &Arc<Relation>) -> Result<Rewrite> {
    stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || select_at(query))
}

fn select_at(query: &Arc<Relation>) -> Result<Rewrite> {
    let RelationNode::Filter { input, predicate } = query.node() else { return Ok(Rewrite::same(query)) };
    if let Some(constant) = rules::select_constant(query) { return Ok(constant); }
    if let Some(split) = rules::split_selection(query)? { return split.then(|stack| select_down_to(stack, input)); }
    move_selection(query, input, predicate)
}

fn move_selection(query: &Arc<Relation>, input: &Arc<Relation>, predicate: &Expr) -> Result<Rewrite> {
    if predicate.referenced_columns().is_empty() { return over_scan(query); }
    if let RelationNode::Filter { predicate: existing, .. } = input.node() {
        return stacked_selection(query, predicate, existing);
    }
    Ok(or_same(query, push_to_input(query, input)?))
}

fn select_beneath(moved: Option<Rewrite>) -> Result<Option<Rewrite>> {
    moved.map(|rewrite| rewrite.then(|query| Rewrite::beneath(query, push_selection))).transpose()
}

fn below_projection(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    if let Some(moved) = rules::select_below_projection(query)? {
        return select_beneath(Some(moved));
    }
    rules::restrict_below_projection(query)?.map(|restricted| restricted.then(|query|
        Rewrite::beneath(query, |projection| Rewrite::beneath(projection, push_selection)))).transpose()
}

fn stacked_selection(query: &Arc<Relation>, predicate: &Expr, existing: &Expr) -> Result<Rewrite> {
    let blocked = matches!(existing, Expr::Literal(Value::Bool(false)));
    match step::stacked(blocked, || swap_needed(predicate, existing)) {
        step::Stacked::Keep => Ok(Rewrite::same(query)),
        step::Stacked::Merge => over_scan(query),
        step::Stacked::Swap => swap_and_push(query),
    }
}

fn below_join(query: &Arc<Relation>, left: &Arc<Relation>, right: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let below = step::prefer_rewrite(rules::select_constants_below_join(query)?, || rules::select_below_join(query))?;
    match below {
        Some(rewrite) => rewrite.then(|query| select_in_sides(query, left, right)).map(Some),
        None => rules::select_into_condition(query)?.map(|joined| joined.then(join)).transpose(),
    }
}

/// Merges a selection into the one below it where that one stands over a scan.
fn over_scan(query: &Arc<Relation>) -> Result<Rewrite> {
    let RelationNode::Filter { input, .. } = query.node() else { return Ok(Rewrite::same(query)) };
    let RelationNode::Filter { input: source, .. } = input.node() else { return Ok(Rewrite::same(query)) };
    match source.node() {
        RelationNode::Scan(_) => Ok(or_same(query, rules::merge_selections(query)?)),
        _ => Ok(Rewrite::same(query)),
    }
}

/// Moves each selection of the stack `query` that a rule put over `base`, the lowest first.
fn select_down_to(query: &Arc<Relation>, base: &Arc<Relation>) -> Result<Rewrite> {
    if Arc::ptr_eq(query, base) { return Ok(Rewrite::same(query)); }
    Rewrite::from_the_leaves(query, (), &|_, lower, ()| (!Arc::ptr_eq(lower, base)).then_some(()), &mut |query, ()| push_selection(query))
}

/// Moves the selections that a rule put over the inputs `left` and `right` of a join.
fn select_in_sides(query: &Arc<Relation>, left: &Arc<Relation>, right: &Arc<Relation>) -> Result<Rewrite> {
    let mut bases = [left, right].into_iter();
    Rewrite::beneath(query, |side| match bases.next() {
        Some(base) => select_down_to(side, base),
        None => Ok(Rewrite::same(side)),
    })
}

/// Moves each conjunct of a join's condition into the input that it alone reads.
fn join(query: &Arc<Relation>) -> Result<Rewrite> {
    let RelationNode::Join { left, right, .. } = query.node() else { return Ok(Rewrite::same(query)) };
    match rules::condition_below_join(query)? {
        Some(moved) => moved.then(|query| select_in_sides(query, left, right)),
        None => Ok(Rewrite::same(query)),
    }
}

/// Fuses a bound with the one below it, through projections that can fail for no row.
fn bound(query: &Arc<Relation>) -> Result<Rewrite> {
    Ok(or_same(query, match fused(query)? { Some(fused) => Some(fused), None => rules::bound_with_no_sort(query)? }))
}

fn fused(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    if let Some(fused) = rules::fuse_bounds(query)? { return Ok(Some(fused)); }
    let Some(moved) = rules::bound_below_projection(query)? else { return Ok(None) };
    let lower = fuse_child(moved.plan())?;
    let Some(lower) = lower else { return Ok(None) };
    let mut lower = Some(lower);
    Ok(Some(moved.then(|projection| Rewrite::beneath(projection, |bounded| Ok(or_same(bounded, lower.take()))))?))
}

/// The row counts of the tables a plan scans, and the distinct values of their columns, which order its joins.
/// `prepared` is a plan of [`prepare`].
pub fn order_with_statistics(
    prepared: Arc<Relation>, statistics: &mut dyn TableStatistics, scan_path: impl Fn(&Scan) -> ScanPath,
) -> Result<Arc<PhysicalNode>> {
    order_joins(prepared, statistics, &scan_path, true)
}

pub trait TableStatistics {
    /// The rows `table` holds, or `None` where nothing is known of it.
    fn row_count(&mut self, table: &QualifiedTable) -> Result<Option<u64>>;
    /// The distinct values `column` of `table` holds, from its column sketches, or `None` where no sketch covers it.
    fn distinct_values(&mut self, table: &QualifiedTable, column: &str) -> Result<Option<u64>>;
}

/// The scanned table and column `id` of `relation` reads unchanged, through the operators that pass a column through.
fn column_origin(relation: &Relation, id: ColumnId) -> Option<(&QualifiedTable, &str)> {
    stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || match relation.node() {
        RelationNode::Scan(scan) => scan_origin(scan, id),
        RelationNode::Project { input, expressions } | RelationNode::Rename { input, expressions, .. } =>
            column_origin(input, projected_column(expressions, id)?),
        RelationNode::Extend { input, .. } | RelationNode::Filter { input, .. } | RelationNode::Sort { input, .. }
        | RelationNode::SortLimit { input, .. } | RelationNode::Limit { input, .. } | RelationNode::Distinct { input }
        | RelationNode::Ordinality { input, .. } | RelationNode::Window { input, .. } =>
            input.schema().get(id).and_then(|_| column_origin(input, id)),
        _ => linked_origin(relation, id),
    })
}

fn scan_origin(scan: &Scan, id: ColumnId) -> Option<(&QualifiedTable, &str)> {
    let field = scan.columns.iter().find(|field| field.id == id)?;
    Some((&scan.table.name, field.name.as_str()))
}

fn projected_column(expressions: &[NamedExpr], id: ColumnId) -> Option<ColumnId> {
    let named = expressions.iter().find(|named| named.field.id == id)?;
    let Expr::Column { id: inner, .. } = &named.expr else { return None };
    Some(*inner)
}

/// The distinct values of column `id` of `relation`, where it is a scanned column with a sketch.
fn column_distinct(relation: &Relation, id: ColumnId, statistics: &mut dyn TableStatistics) -> Result<Option<u64>> {
    match column_origin(relation, id) {
        Some((table, column)) => {
            let distinct = statistics.distinct_values(table, column)?;
            Ok(distinct.filter(|_| !rtdb_buggify::buggify!("plan::missing_distinct_estimate")))
        }
        None => Ok(None),
    }
}

fn estimated_rows(relation: &Relation, statistics: &mut dyn TableStatistics) -> Result<Option<u64>> {
    stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || match relation.node() {
        RelationNode::Scan(scan) => estimate_scan(scan, relation, statistics),
        RelationNode::Values { rows } => Ok(Some(rows.len() as u64)),
        RelationNode::LiteralPages { pages } =>
            Ok(Some(pages.iter().fold(0u64, |total, page| step::literal_total(total, page.len() as u64)))),
        RelationNode::ArrowLiteralPages { pages } =>
            Ok(Some(pages.row_counts().fold(0u64, |total, rows| step::literal_total(total, rows as u64)))),
        _ => estimate_operator(relation, statistics),
    })
}

fn estimate_scan(scan: &Scan, relation: &Relation, statistics: &mut dyn TableStatistics) -> Result<Option<u64>> {
    use crate::TemporalFilter::{At, Default};
    let table = statistics.row_count(&scan.table.name)?
        .filter(|_| !rtdb_buggify::buggify!("plan::missing_row_estimate"));
    let mut rows = table;
    for predicate in &scan.predicates {
        rows = smaller_estimate(rows, filtered_rows(table, predicate, &mut |id| column_distinct(relation, id, statistics))?);
    }
    let points = scan.access.points();
    // Default valid time may select a statement-wide interval. Default system time is the cut.
    if matches!(scan.valid_time, At(_)) && matches!(scan.system_time, At(_) | Default) {
        rows = smaller_estimate(rows, points.map(|keys| keys.len() as u64));
    }
    Ok(step::scan_estimate(points.is_some_and(BTreeSet::is_empty), rows))
}

fn estimate_operator(relation: &Relation, statistics: &mut dyn TableStatistics) -> Result<Option<u64>> {
    match relation.node() {
        RelationNode::Project { input, .. } | RelationNode::Extend { input, .. } | RelationNode::Rename { input, .. }
        | RelationNode::Sort { input, .. } | RelationNode::Ordinality { input, .. } | RelationNode::Window { input, .. }
        | RelationNode::Distinct { input } => estimated_rows(input, statistics),
        RelationNode::Let { body, .. } => estimated_rows(body, statistics),
        RelationNode::Reference { binding } => estimated_rows(&binding.relation, statistics),
        RelationNode::Aggregate { input, groups, .. } => estimate_groups(input, groups, statistics),
        _ => estimate_cardinality(relation, statistics),
    }
}

fn estimate_cardinality(relation: &Relation, statistics: &mut dyn TableStatistics) -> Result<Option<u64>> {
    match relation.node() {
        RelationNode::Filter { input, predicate } => {
            let rows = estimated_rows(input, statistics)?;
            filtered_rows(rows, predicate, &mut |id| column_distinct(input, id, statistics))
        }
        RelationNode::Limit { input, offset, fetch } | RelationNode::SortLimit { input, offset, fetch, .. } => {
            let skip = literal_bound(offset.as_ref()).unwrap_or(0);
            let remaining = estimated_rows(input, statistics)?.map(|rows| rows.saturating_sub(skip));
            Ok(smaller_estimate(remaining, literal_bound(fetch.as_ref())))
        }
        RelationNode::Join { left, right, kind: JoinKind::Inner | JoinKind::Cross, condition } => {
            let rows = (estimated_rows(left, statistics)?, estimated_rows(right, statistics)?);
            let direct = condition.as_ref().filter(|expr| direct_equijoin(expr, left.schema(), right.schema()));
            estimate_join(left, right, direct, rows, statistics)
        }
        _ => Ok(None),
    }
}

fn estimate_groups(input: &Relation, groups: &[NamedExpr], statistics: &mut dyn TableStatistics) -> Result<Option<u64>> {
    if groups.is_empty() { return Ok(Some(1)); }
    let rows = estimated_rows(input, statistics)?;
    let mut groups_at_most = Some(1u64);
    for group in groups {
        let values = match &group.expr {
            Expr::Column { id, .. } => column_distinct(input, *id, statistics)?,
            _ => None,
        };
        groups_at_most = group_product(groups_at_most, values);
    }
    Ok(smaller_estimate(rows, groups_at_most))
}

/// Use the same estimate for a nested input and for the intermediate formed while ordering a run.
fn estimate_join(
    left: &Relation, right: &Relation, direct: Option<&Expr>, rows: (Option<u64>, Option<u64>),
    statistics: &mut dyn TableStatistics,
) -> Result<Option<u64>> {
    if let Some(exact) = literal_equijoin_rows(left, right, direct) { return Ok(Some(exact)); }
    let distinct = direct.map(|keys| join_distinct(left, right, keys, statistics)).transpose()?.flatten();
    Ok(joined_rows(rows.0, rows.1, direct.is_some(), distinct))
}

fn literal_bound(bound: Option<&Expr>) -> Option<u64> {
    let Expr::Literal(value) = bound? else { return None };
    step::fetch_count(rtdb_storage_encoding::numeric_list::NumericCell::from_value(value)?.integer()?)
}

/// A conjunction is discounted by its strongest term, each measured against the same input.
fn filtered_rows(rows: Option<u64>, predicate: &Expr, distinct: &mut dyn FnMut(ColumnId) -> Result<Option<u64>>) -> Result<Option<u64>> {
    let mut best = rows;
    for term in boolean_terms(predicate, BinaryOp::And) {
        let kept = match term {
            Expr::Literal(Value::Bool(false) | Value::Null) => Some(0),
            Expr::In { negated: false, .. } | Expr::Binary { op: BinaryOp::Or, .. } =>
                estimate_membership(rows, term, distinct)?,
            Expr::Between { operand, low, high, .. } if operand.direct_column_id().is_some()
                && matches!(filter_operand(low), step::FilterOperand::Constant)
                && matches!(filter_operand(high), step::FilterOperand::Constant) =>
                estimate_comparison(rows, step::Selectivity::Half, distinct)?,
            Expr::Binary { op, left, right } =>
                estimate_comparison(rows, step::selectivity(*op, filter_operand(left), filter_operand(right)), distinct)?,
            _ => rows,
        };
        best = smaller_estimate(best, kept);
    }
    Ok(best)
}

/// A positive list and the equivalent OR of equalities request one sketch for the whole column.
/// Count parameter slots without sampling a binding. A literal NULL cannot supply a match.
fn estimate_membership(
    rows: Option<u64>, predicate: &Expr, distinct: &mut dyn FnMut(ColumnId) -> Result<Option<u64>>,
) -> Result<Option<u64>> {
    let mut tests = boolean_terms(predicate, BinaryOp::Or);
    let Some((id, mut choices)) = tests.next().and_then(equality_choices) else { return Ok(rows) };
    for test in tests {
        let Some((next, count)) = equality_choices(test) else { return Ok(rows) };
        let Some(total) = step::membership_total(id.0, next.0, choices, count) else { return Ok(rows) };
        choices = total;
    }
    if choices == 0 { return Ok(Some(0)); }
    let divisor = step::equality_divisor(distinct(id)?);
    if choices >= divisor { return Ok(rows); }
    Ok(joined_rows(rows, Some(choices), true, Some(divisor)))
}

fn equality_choices(test: &Expr) -> Option<(ColumnId, u64)> {
    let count = |value: &Expr| step::membership_choice(match value {
        Expr::Literal(Value::Null | Value::Undefined) => Some(true),
        Expr::Parameter { .. } | Expr::Literal(_) => Some(false),
        _ => None,
    });
    match test {
        Expr::In { expr, values, negated: false } => {
            let id = expr.direct_column_id()?;
            let choices = values.iter().try_fold(0u64, |sum, value| Some(step::literal_total(sum, count(value)?)))?;
            Some((id, choices))
        }
        Expr::Binary { op: BinaryOp::Eq, left, right } => {
            if let Some(id) = left.direct_column_id() { Some((id, count(right)?)) }
            else { Some((right.direct_column_id()?, count(left)?)) }
        }
        _ => None,
    }
}

fn filter_operand(expr: &Expr) -> step::FilterOperand<ColumnId> {
    match expr {
        Expr::Column { id, .. } => step::FilterOperand::Column(*id),
        Expr::Literal(_) | Expr::Parameter { .. } => step::FilterOperand::Constant,
        _ => step::FilterOperand::Other,
    }
}

fn direct_equijoin(condition: &Expr, left: &Schema, right: &Schema) -> bool {
    stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || match condition {
        Expr::Binary { op: BinaryOp::And, left: first, right: second } =>
            direct_equijoin(first, left, right) && direct_equijoin(second, left, right),
        _ => direct_join_columns(condition).is_some_and(|(a, b)| {
            step::opposing_keys(left.get(a).is_some(), right.get(b).is_some(), left.get(b).is_some(), right.get(a).is_some())
        }),
    })
}

fn direct_join_columns(condition: &Expr) -> Option<(ColumnId, ColumnId)> {
    let Expr::Binary { op, left, right } = condition else { return None };
    let (Expr::Column { id: a, data_type: a_type }, Expr::Column { id: b, data_type: b_type }) =
        (left.as_ref(), right.as_ref()) else { return None };
    step::direct_pair(*op, (*a, key_type(a_type)), (*b, key_type(b_type)))
}

fn key_type(data_type: &LogicalType) -> step::KeyType<'_> {
    let ty = match data_type {
        LogicalType::Maybe(inner) => inner.as_ref(),
        ty => ty,
    };
    match ty {
        LogicalType::Null => step::KeyType::Null,
        LogicalType::Scalar(scalar) => step::KeyType::Scalar(scalar),
        _ => step::KeyType::Other,
    }
}

fn literal_equijoin_rows(left: &Relation, right: &Relation, condition: Option<&Expr>) -> Option<u64> {
    let (a, b) = direct_join_columns(condition?)?;
    let (left_key, right_key) = step::order_pair(left.schema().get(a).is_some(), a, b);
    let left = literal_i64_keys(left, left_key)?;
    let right = literal_i64_keys(right, right_key)?;
    Some(step::literal_pairs(&left, &right))
}

fn literal_i64_keys(mut relation: &Relation, mut key: ColumnId) -> Option<step::LiteralKeys> {
    loop {
        let field = relation.schema().get(key)?;
        if !step::is_i64_key(key_type(&field.data_type)) { return None; }
        match relation.node() {
            RelationNode::Project { input, expressions } | RelationNode::Rename { input, expressions, .. } => {
                key = literal_source(input, expressions, key, &field.data_type)?;
                relation = input;
            }
            RelationNode::Values { rows } => return literal_column(relation, rows, key),
            _ => return None,
        }
    }
}

fn literal_source(input: &Relation, expressions: &[NamedExpr], key: ColumnId, expected: &LogicalType) -> Option<ColumnId> {
    let named = expressions.iter().find(|named| named.field.id == key)?;
    let Expr::Column { id, data_type } = &named.expr else { return None; };
    step::copied_key(*id, data_type == expected, input.schema().get(*id)?.data_type == *data_type)
}

fn literal_column(relation: &Relation, rows: &[Vec<Expr>], key: ColumnId) -> Option<step::LiteralKeys> {
    let column = relation.schema().position(key)?;
    step::literal_keys(rows, |row| match row.get(column) {
        Some(Expr::Literal(Value::I64(n))) => step::LiteralCell::Integer(*n),
        Some(Expr::Literal(Value::Null)) => step::LiteralCell::Null,
        _ => step::LiteralCell::Other,
    })
}

/// Reorders each run of inner joins in the plan, dependent plans included, by its inputs' estimated rows.
fn order_joins(
    relation: Arc<Relation>, statistics: &mut dyn TableStatistics, scan_path: &impl Fn(&Scan) -> ScanPath,
    outermost: bool,
) -> Result<Arc<PhysicalNode>> {
    stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || {
        if relation.node().observes_join_order() {
            return Ok(PhysicalNode::lower_with_scan_paths(relation, scan_path));
        }
        let run = reorderable_join(&relation);
        let mut children = Vec::new();
        // Keep the materialized binding's original identity when rewriting the body.
        if let RelationNode::Let { binding, .. } = relation.node() {
            children.push(PhysicalNode::lower_with_scan_paths(Arc::clone(&binding.relation), scan_path));
        }
        let relation = with_children(&relation, |child| {
            let child = order_joins(Arc::clone(child), statistics, scan_path, !run)?;
            let logical = Arc::clone(child.logical());
            children.push(child);
            Ok(logical)
        })?;
        let physical = PhysicalNode::with_inputs(relation, children, scan_path, None);
        if !step::order_run(outermost, run) { return Ok(physical); }
        let ordered = reorder_by(Arc::clone(&physical), Some(statistics))?;
        rules::joins_reordered(physical.logical(), ordered.logical())?;
        Ok(ordered)
    })
}

trait JoinTree: Clone {
    fn logical(&self) -> &Arc<Relation>;
    fn join_inputs(&self) -> Option<(&Self, &Self)>;
    fn build(relation: Relation, children: Vec<Self>, evidence: Option<JoinPlanEvidence>) -> Self;
}

impl JoinTree for Arc<Relation> {
    fn logical(&self) -> &Arc<Relation> { self }

    fn join_inputs(&self) -> Option<(&Self, &Self)> {
        let RelationNode::Join { left, right, .. } = self.node() else { return None; };
        Some((left, right))
    }

    fn build(relation: Relation, _: Vec<Self>, _: Option<JoinPlanEvidence>) -> Self { Arc::new(relation) }
}

impl JoinTree for Arc<PhysicalNode> {
    fn logical(&self) -> &Arc<Relation> { PhysicalNode::logical(self) }

    fn join_inputs(&self) -> Option<(&Self, &Self)> {
        let [left, right] = self.children() else { return None; };
        Some((left, right))
    }

    fn build(relation: Relation, children: Vec<Self>, evidence: Option<JoinPlanEvidence>) -> Self {
        PhysicalNode::with_inputs(Arc::new(relation), children, &|scan| ScanPath::planned(&scan.access), evidence)
    }
}

struct JoinInput<T> { plan: T, rows: Option<u64> }

impl<T: JoinTree> JoinInput<T> {
    fn rank(&self) -> (bool, u64) {
        step::input_rank(self.rows)
    }

    /// `statistics` is present where the run is ordered by estimates, and gives the join key's distinct values.
    fn join(
        self, other: Self, kind: JoinKind, condition: Option<Expr>, scored_rows: Option<u64>,
        statistics: &mut Option<&mut dyn TableStatistics>,
    ) -> Result<Self> {
        let estimate = statistics.is_some();
        let (left, right) = (self.plan.logical(), other.plan.logical());
        let direct = condition.as_ref().filter(|expr| estimate && direct_equijoin(expr, left.schema(), right.schema()));
        let rows = match statistics {
            Some(_) if direct.is_some() && scored_rows.is_some() => scored_rows,
            Some(source) => estimate_join(left, right, direct, (self.rows, other.rows), &mut **source)?,
            None => None,
        };
        let evidence = step::join_evidence(estimate, kind == JoinKind::Inner, direct.is_some(), self.rows, other.rows);
        let relation = Relation::join(Arc::clone(left), Arc::clone(right), kind, condition)?;
        Ok(Self { plan: T::build(relation, vec![self.plan, other.plan], evidence), rows })
    }
}

/// Every compound key distinguishes at least as many tuples as its most distinct component.
/// Multiplying sketches would count repeated equalities twice and assume independent columns.
fn join_distinct(left: &Relation, right: &Relation, keys: &Expr, statistics: &mut dyn TableStatistics) -> Result<Option<u64>> {
    stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || {
        if let Expr::Binary { op: BinaryOp::And, left: first, right: second } = keys {
            let a = join_distinct(left, right, first, statistics)?;
            let b = join_distinct(left, right, second, statistics)?;
            return Ok(join_cardinality(a, b));
        }
        let Some((a, b)) = direct_join_columns(keys) else { return Ok(None) };
        let (own, others) = step::order_pair(left.schema().get(a).is_some(), a, b);
        Ok(join_cardinality(column_distinct(left, own, statistics)?, column_distinct(right, others, statistics)?))
    })
}

fn flatten<T: JoinTree>(relation: &T, leaves: &mut Vec<T>, conditions: &mut Vec<Expr>) {
    stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || match relation.logical().node() {
        RelationNode::Join { condition, .. } if reorderable_join(relation.logical()) => {
            let Some((left, right)) = relation.join_inputs() else {
                leaves.push(relation.clone());
                return;
            };
            flatten(left, leaves, conditions);
            flatten(right, leaves, conditions);
            flatten_conditions(condition, conditions);
        }
        _ => leaves.push(relation.clone()),
    })
}

/// Start with the smallest known input, extend each connected group, then cross the disconnected groups.
fn reorder_by<T: JoinTree>(relation: T, mut statistics: Option<&mut dyn TableStatistics>) -> Result<T> {
    let (mut leaves, mut conditions) = (Vec::new(), Vec::new());
    flatten(&relation, &mut leaves, &mut conditions);
    let estimate = statistics.is_some();
    let Some(inputs) = join_inputs(leaves, &conditions, &mut statistics)? else { return Ok(relation); };
    let classes = estimate.then(|| EqualityClasses::new(&conditions, relation.logical().schema()));
    let mut conditions: Vec<_> = conditions.into_iter().map(|condition| (condition.referenced_columns(), condition)).collect();
    let mut groups = connected_groups(inputs, &mut conditions, classes.as_ref(), &mut statistics)?;
    let Some(last) = groups.pop() else { return Ok(relation); };
    let reordered = cross_groups(groups, last, conditions, &mut statistics)?;
    restore_order(relation, reordered)
}

fn join_inputs<T: JoinTree>(
    leaves: Vec<T>, conditions: &[Expr], statistics: &mut Option<&mut dyn TableStatistics>,
) -> Result<Option<Vec<JoinInput<T>>>> {
    match step::input_plan(leaves.len(), statistics.as_deref_mut()) {
        step::InputPlan::Skip => Ok(None),
        step::InputPlan::Unranked => Ok(Some(leaves.into_iter().map(|plan| JoinInput { plan, rows: None }).collect())),
        step::InputPlan::Estimate(source) => ranked_inputs(leaves, conditions, source),
    }
}

fn choose_inputs<T: JoinTree>(inputs: Vec<JoinInput<T>>, conditions: &[Expr]) -> Option<Vec<JoinInput<T>>> {
let consider_builds = !conditions.is_empty() && conditions.iter().all(|condition| direct_join_columns(condition).is_some());
    let unknown = inputs.iter().all(|input| input.rows.is_none());
    let sorted = inputs.is_sorted_by_key(JoinInput::rank);
    (!step::keep_order(unknown, consider_builds, sorted)).then_some(inputs)
}

type Condition = (BTreeSet<ColumnId>, Expr);

fn connected_groups<T: JoinTree>(
    inputs: Vec<JoinInput<T>>, conditions: &mut Vec<Condition>, classes: Option<&EqualityClasses>,
    statistics: &mut Option<&mut dyn TableStatistics>,
) -> Result<Vec<JoinInput<T>>> {
    let mut remaining: std::collections::VecDeque<JoinInput<T>> = inputs.into();
    let mut groups = Vec::new();
    while let Some(first) = remaining.pop_front() {
        groups.push(connect_group(first, &mut remaining, conditions, classes, statistics)?);
    }
    Ok(groups)
}

struct JoinConnection {
    index: usize,
    implied: Option<Expr>,
    rows: Option<u64>,
}

/// Count the next input and the intermediate it produces.
/// The current input costs the same for every choice and rank order resolves ties.
fn connection<T: JoinTree>(
    plan: &JoinInput<T>, planned: &BTreeSet<ColumnId>, remaining: &std::collections::VecDeque<JoinInput<T>>,
    conditions: &[Condition], classes: Option<&EqualityClasses>, statistics: &mut Option<&mut dyn TableStatistics>,
) -> Result<Option<JoinConnection>> {
    let left = plan.plan.logical();
    let mut infer = classes.map(|classes| classes.connections(left.schema()));
    let mut best = None;
    let mut least = u128::MAX;
    for (index, candidate) in remaining.iter().enumerate() {
        // The ranked suffix can no longer win even if it produces no rows.
        if best.is_some() && candidate.rows.is_none_or(|rows| u128::from(rows) >= least) { break; }
        let right = candidate.plan.logical();
        let mut keys = conditions.iter().filter(|(columns, _)| connects(planned, right.schema(), columns))
            .map(|(_, expr)| expr).peekable();
        let implied = if keys.peek().is_none() {
            let Some(key) = infer.as_mut().and_then(|connect| connect(right.schema())) else { continue; };
            Some(key)
        } else { None };
        let mut choice = JoinConnection { index, implied, rows: None };
        let (Some(source), Some(input), Some(rows)) = (statistics.as_deref_mut(), plan.rows, candidate.rows) else {
            return Ok(Some(choice));
        };
        if remaining.len() == 1 { return Ok(Some(choice)); }
        let pairs = match &choice.implied {
            Some(key) => estimate_join(left, right, Some(key), (Some(input), Some(rows)), source)?,
            None => connection_rows(left, right, (input, rows), keys, source)?,
        };
        let Some(pairs) = pairs else {
            if best.is_none() { return Ok(Some(choice)); }
            continue;
        };
        let work = u128::from(rows) + u128::from(pairs);
        if work < least {
            least = work;
            choice.rows = Some(pairs);
            best = Some(choice);
        }
    }
    Ok(best)
}

/// Evaluate the borrowed equalities before constructing the winning conjunction.
fn connection_rows<'a>(
    left: &Relation, right: &Relation, rows: (u64, u64), mut keys: impl Iterator<Item = &'a Expr>,
    statistics: &mut dyn TableStatistics,
) -> Result<Option<u64>> {
    let Some(first) = keys.next().filter(|expr| direct_join_columns(expr).is_some()) else { return Ok(None); };
    let Some(second) = keys.next() else {
        return estimate_join(left, right, Some(first), (Some(rows.0), Some(rows.1)), statistics);
    };
    let mut distinct = join_distinct(left, right, first, statistics)?;
    for key in std::iter::once(second).chain(keys) {
        if direct_join_columns(key).is_none() { return Ok(None); }
        distinct = join_cardinality(distinct, join_distinct(left, right, key, statistics)?);
    }
    Ok(joined_rows(Some(rows.0), Some(rows.1), true, distinct))
}

fn connects(planned: &BTreeSet<ColumnId>, candidate: &Schema, columns: &BTreeSet<ColumnId>) -> bool {
    step::joins_sides(
        columns.iter().any(|id| planned.contains(id)),
        columns.iter().any(|id| candidate.get(*id).is_some()),
        columns.iter().all(|id| planned.contains(id) || candidate.get(*id).is_some()),
    )
}

fn cross_groups<T: JoinTree>(
    groups: Vec<JoinInput<T>>, last: JoinInput<T>, conditions: Vec<Condition>, statistics: &mut Option<&mut dyn TableStatistics>,
) -> Result<T> {
    let mut groups = groups.into_iter();
    let crossed = match groups.next() {
        Some(first) => Some(groups.try_fold(first, |left, right| left.join(right, JoinKind::Cross, None, None, statistics))?),
        None => None,
    };
    let condition = conditions.into_iter().map(|(_, condition)| condition).reduce(|first, second| Expr::binary(BinaryOp::And, first, second));
    finish_groups(crossed, last, condition, statistics)
}

fn swap_needed(upper: &Expr, lower: &Expr) -> bool {
    // A lower predicate that can fail must not block a deciding upper predicate.
    let safe = decides(upper);
    if step::selection_passes(safe, safe && decides(lower)) { return true; }
    let lower_rank = rules::selection_order(lower);
    step::cheaper_selection(rules::selection_order(upper), lower_rank)
}

fn prepare_marks(relation: &Arc<Relation>, decorrelate: bool) -> Result<Rewrite> {
    let mut ids = Ids::after(relation)?;
    let split = Rewrite::from_the_leaves(relation, (), &|_, _, ()| Some(()),
        &mut |query, ()| Ok(or_same(query, rules::failing_candidates_apart(query, &mut ids)?)))?;
    if !decorrelate { return Ok(split); }
    split.then(select_memberships)?.then(|query| dependent_plans_as_joins(query, &mut ids))
}

fn estimate_comparison(
    rows: Option<u64>, selectivity: step::Selectivity<ColumnId>, distinct: &mut dyn FnMut(ColumnId) -> Result<Option<u64>>,
) -> Result<Option<u64>> {
    let divisor = match selectivity {
        step::Selectivity::Equality(id) => step::equality_divisor(distinct(id)?),
        step::Selectivity::Half => 2,
        step::Selectivity::All => return Ok(rows),
    };
    Ok(rows.map(|rows| share(rows, divisor)))
}

fn swap_and_push(query: &Arc<Relation>) -> Result<Rewrite> {
    match rules::swap_selections(query)? {
        Some(swapped) => swapped.then(|query| Rewrite::beneath(query, push_selection))?.then(over_scan),
        None => over_scan(query),
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn fetch_estimates_require_nonnegative_signed_counts() {
        assert_eq!(super::step::fetch_count(-1), None);
        assert_eq!(super::step::fetch_count(0), Some(0));
        assert_eq!(super::step::fetch_count(i64::MAX as i128), Some(i64::MAX as u64));
        assert_eq!(super::step::fetch_count(i64::MAX as i128 + 1), None);
    }

    #[test]
    fn equal_selection_ranks_preserve_written_order() {
        assert!(!super::step::cheaper_selection((1, 3), (1, 3)));
        assert!(super::step::cheaper_selection((1, 6), (2, 1)));
        assert!(super::step::cheaper_selection((1, 2), (1, 3)));
    }

    fn join_evidence(node: &PhysicalNode) -> Option<JoinPlanEvidence> {
        match node.operator() {
            crate::PhysicalOperator::Join { evidence, .. } => evidence,
            _ => None,
        }
    }

    use std::collections::BTreeMap;
    use super::*;
    use crate::{ApplyKind, Field, WindowFunction};
    use rtdb_storage_encoding::{logical::{LogicalType, ScalarType}, value::Value};

    #[test]
    fn pushdown_leaves_patch_and_effect_inputs_untouched() {
        let input = Arc::new(Relation::unit());
        let filter = Arc::new(input.clone().filter(Expr::Literal(Value::Bool(true))).unwrap());
        assert!(Arc::ptr_eq(push(&filter).unwrap().plan(), &input));

        let effect = Arc::new(filter.clone().effect(crate::EffectDispatch::PerLeg(vec![]), vec![], field(5)).unwrap());
        assert!(Arc::ptr_eq(push(&effect).unwrap().plan(), &effect));

        let patch = RelationNode::PatchGaps {
            input: filter, iid: ColumnId(1), valid_from: ColumnId(2), valid_to: ColumnId(3), document: ColumnId(4),
            from: crate::PatchEndpoint::Default, to: crate::PatchEndpoint::Default,
        };
        assert!(patch.pushdown_barrier());
    }

    #[test]
    fn only_constant_equalities_request_a_sketch_even_with_unknown_rows() {
        let mut requested = Vec::new();
        let mut sketch = |id| {
            requested.push(id);
            Ok(Some(3))
        };
        let column = field(7).expression();
        let parameter = Expr::Parameter { index: 0, data_type: LogicalType::Scalar(ScalarType::I64) };
        let reversed = Expr::binary(BinaryOp::Eq, parameter, column.clone());
        assert_eq!(filtered_rows(None, &reversed, &mut sketch).unwrap(), None);
        assert_eq!(filtered_rows(Some(10), &reversed, &mut sketch).unwrap(), Some(4));
        let range = Expr::binary(BinaryOp::LtEq, column.clone(), Expr::Literal(Value::I64(1)));
        assert_eq!(filtered_rows(Some(u64::MAX), &range, &mut sketch).unwrap(), Some(1u64 << 63));
        let columns = Expr::binary(BinaryOp::Eq, column, field(8).expression());
        assert_eq!(filtered_rows(Some(9), &columns, &mut sketch).unwrap(), Some(9));
        assert_eq!(requested, [ColumnId(7), ColumnId(7)]);
    }

    #[test]
    fn membership_costs_one_sketch_and_only_for_a_complete_single_column_list() {
        let [a, b] = [7, 8].map(field);
        let parameter = Expr::Parameter { index: 0, data_type: a.data_type.clone() };
        let list = |values, negated| Expr::In { expr: Box::new(a.expression()), values, negated };
        let either = |x, y| Expr::binary(BinaryOp::Or, x, y);
        let null = Expr::Literal(Value::Null);
        let one = Expr::Literal(Value::I64(1));
        let mut requested = Vec::new();
        let mut sketch = |id| {
            requested.push(id);
            Ok(Some(3))
        };
        let written = list(vec![one.clone(), null.clone(), parameter.clone()], false);
        let expanded = either(equals(&a, 1), Expr::binary(BinaryOp::Eq, parameter, a.expression()));
        for predicate in [written, expanded] {
            assert_eq!(filtered_rows(Some(10), &predicate, &mut sketch).unwrap(), Some(7));
        }
        let saturated = list(vec![one.clone(); 4], false);
        assert_eq!(filtered_rows(Some(10), &saturated, &mut sketch).unwrap(), Some(10));
        assert_eq!(filtered_rows(None, &list(vec![null], false), &mut sketch).unwrap(), Some(0));
        for predicate in [
            list(vec![one], true), list(vec![b.expression()], false),
            either(equals(&a, 1), equals(&b, 1)),
            either(equals(&a, 1), Expr::binary(BinaryOp::Eq, a.expression(), b.expression())),
        ] {
            assert_eq!(filtered_rows(Some(10), &predicate, &mut sketch).unwrap(), Some(10));
        }
        assert_eq!(requested, [a.id; 3]);
    }

    #[test]
    fn two_list_choices_can_make_the_larger_table_the_smaller_build() {
        let [a, b] = [0, 1].map(field);
        let filter = Expr::In {
            expr: Box::new(a.expression()), values: vec![Expr::Literal(Value::I64(3)), Expr::Literal(Value::I64(7))],
            negated: false,
        };
        let filtered = Arc::new(named_scan("a", &a).filter(filter).unwrap());
        let join = equijoin(named_scan("b", &b), filtered, &b, &a);
        let mut stats = Sketched { rows: BTreeMap::from([("a", 100), ("b", 20)]), distinct: BTreeMap::from([("a", 50)]) };
        let planned = prepare_with_statistics(join, &mut stats).unwrap();
        let hash = physical_join(&planned);
        assert_eq!(hash.children()[0].schema().ids(), BTreeSet::from([a.id]));
        assert_eq!(join_evidence(hash).unwrap().build_rows, Some(4));
    }

    #[test]
    fn only_a_single_bitemporal_instant_limits_a_nonempty_point_estimate() {
        use crate::TemporalFilter::{All, At, Default};
        use rtdb_storage_encoding::{id::Iid, logical::TimeUnit};
        let full = base_scan(vec![field(1)]);
        let RelationNode::Scan(scan) = full.node() else { unreachable!() };
        let at = || At(Box::new(Expr::Literal(Value::instant(100, TimeUnit::Microsecond, "UTC"))));
        for (valid, system, expected) in [
            (at(), at(), 2), (at(), Default, 2), (at(), All, 30), (All, at(), 30), (Default, Default, 30),
        ] {
            let mut selected = scan.clone();
            selected.valid_time = valid;
            selected.system_time = system;
            let mut counts = TableCounts(BTreeMap::from([("docs", 30)]));
            selected.access.restrict([Iid([1; 16]), Iid([2; 16])].into());
            assert_eq!(estimate_scan(&selected, &full, &mut counts).unwrap(), Some(expected));
            selected.access.restrict(BTreeSet::new());
            assert_eq!(estimate_scan(&selected, &full, &mut counts).unwrap(), Some(0));
        }
    }

    #[test]
    fn shared_between_bounds_cost_the_same_as_their_two_inline_inequalities() {
        let column = field(1).expression();
        let low = Expr::Literal(Value::I64(5));
        let high = Expr::Parameter { index: 0, data_type: column.data_type() };
        let inline = Expr::between(column.clone(), low.clone(), high.clone(), false);
        let shared = Expr::Between {
            operand: Box::new(column), low: Box::new(low), high: Box::new(high), symmetric: false,
            order: rtdb_storage_encoding::order::PredicateOrder::Sql,
        };
        for predicate in [inline, shared] {
            assert_eq!(filtered_rows(Some(101), &predicate, &mut |_| unreachable!()).unwrap(), Some(51));
        }
    }

    #[test]
    fn unknown_sketch_erases_group_product_but_preserves_other_join_sketch() {
        assert_eq!(group_product(None, Some(0)), None);
        assert_eq!(group_product(Some(u64::MAX), Some(2)), Some(u64::MAX));
        assert_eq!(join_cardinality(None, Some(0)), Some(0));
        assert_eq!(join_cardinality(Some(8), Some(20)), Some(20));
    }

    #[test]
    fn an_equijoin_divides_the_full_pair_count_before_saturating() {
        let rows = |a, b, d| joined_rows(Some(a), Some(b), true, Some(d));
        let large = 1u64 << 40;
        assert_eq!(rows(large, large, large), Some(large));
        assert_eq!(rows(large + 1, large + 1, large), Some(large + 3));
        assert_eq!(rows(u64::MAX, 2, u64::MAX), Some(2));
        assert_eq!(rows(u64::MAX, u64::MAX, u64::MAX), Some(u64::MAX));
        assert_eq!(rows(u64::MAX, u64::MAX, 0), Some(u64::MAX));
        assert_eq!(rows(0, u64::MAX, 0), Some(0));
    }

    #[test]
    fn only_a_direct_join_can_swap_an_unknown_build_for_a_known_probe() {
        assert_eq!(step::join_evidence(true, true, false, None, Some(3)), Some(JoinPlanEvidence {
            build_left: true, build_rows: None, probe_rows: Some(3), reason: JoinBuildReason::ExistingOrder,
        }));
        assert_eq!(step::join_evidence(true, true, true, None, Some(3)), Some(JoinPlanEvidence {
            build_left: false, build_rows: Some(3), probe_rows: None, reason: JoinBuildReason::KnownInput,
        }));
        assert_eq!(step::join_evidence(true, false, false, None, Some(3)), None);
    }

    fn prepare(relation: Arc<Relation>) -> Result<Arc<Relation>> {
        super::prepare(relation, true)
    }

    fn prepare_with_statistics(relation: Arc<Relation>, statistics: &mut dyn TableStatistics) -> Result<Arc<PhysicalNode>> {
        order_with_statistics(prepare(relation)?, statistics, |scan| ScanPath::planned(&scan.access))
    }

    fn physical_join(mut node: &PhysicalNode) -> &PhysicalNode {
        while matches!(node.operator(), crate::PhysicalOperator::Project { .. }) { node = &node.children()[0]; }
        node
    }

    fn field(id: u32) -> Field {
        Field {
            id: ColumnId(id), name: format!("column_{id}"), qualifier: None,
            qualified_only: false, unnamed: false, data_type: LogicalType::Scalar(ScalarType::I64),
        }
    }

    fn base_scan(columns: Vec<Field>) -> Arc<Relation> {
        use crate::{QualifiedTable, Scan, TableBinding, TemporalFilter};
        use rtdb_storage_encoding::id::TableRef;
        let table = TableBinding::new(QualifiedTable { database: "xtdb".into(), table: TableRef::new("public", "docs") }, None, columns.iter().map(|field| (field.name.clone(), field.data_type.clone())).collect());
        Arc::new(Relation::scan(Scan {
            table, columns, valid_time: TemporalFilter::Default, system_time: TemporalFilter::Default,
            clamp_valid_time: false, access: crate::ScanAccess::default(), predicates: Vec::new(), nullness: Default::default(), includes_expired: false,
        }).unwrap())
    }

    #[test]
    fn a_join_condition_with_a_nan_keeps_its_place_in_a_new_order() {
        let float = |id| Field { data_type: LogicalType::Scalar(ScalarType::F64).maybe(), ..field(id) };
        let (keys, values) = ([field(1), field(2), field(3)], [float(4), float(5), float(6)]);
        let scans = [0, 1, 2].map(|at| base_scan(vec![keys[at].clone(), values[at].clone()]));
        let [first, second, third] = scans;
        let equal = |a: usize, b: usize| Expr::binary(BinaryOp::Eq, keys[a].expression(), keys[b].expression());
        let filled = Expr::Coalesce(vec![values[0].expression(), Expr::Literal(Value::F64(f64::NAN))]);
        let below = Expr::binary(BinaryOp::Lt, filled, values[1].expression());
        assert!(decides(&below));
        let pair = Arc::new(Relation::join(first, second, JoinKind::Inner, Some(equal(0, 1))).unwrap());
        let run = Arc::new(Relation::join(pair, third, JoinKind::Inner, Some(equal(1, 2))).unwrap());
        let plan = prepare(Arc::new(run.filter(below).unwrap())).unwrap();
        assert!(format!("{plan:?}").contains("NaN"));
    }

    #[test]
    fn a_scan_keeps_two_tests_that_differ_in_the_sign_of_a_zero() {
        let value = Field { data_type: LogicalType::Scalar(ScalarType::F64), ..field(1) };
        let text = |zero| {
            let product = Expr::binary(BinaryOp::Multiply, value.expression(), Expr::Literal(Value::F64(zero)));
            let text = Expr::cast(product, rtdb_lang::CastTarget::fixed(LogicalType::Scalar(ScalarType::Utf8))).unwrap();
            Expr::binary(BinaryOp::Eq, text, Expr::Literal(Value::Utf8("0".into())))
        };
        let query = base_scan(vec![value.clone()]).filter(text(0.0)).unwrap();
        let plan = format!("{:?}", prepare(Arc::new(Arc::new(query).filter(text(-0.0)).unwrap())).unwrap());
        assert!(plan.contains("F64(0.0)") && plan.contains("F64(-0.0)"), "{plan}");
    }

    #[test]
    fn a_join_on_a_bare_parameter_keeps_its_place() {
        let keys = [field(1), field(2), field(3), field(4)];
        let scans = keys.each_ref().map(|key| base_scan(vec![key.clone()]));
        let parameter = |index| Expr::Parameter { index, data_type: LogicalType::Scalar(ScalarType::Bool) };
        let equal = |a: usize, b: usize| Expr::binary(BinaryOp::Eq, keys[a].expression(), keys[b].expression());
        let [a, b, c, d] = scans;
        let on = |left, right, condition| Arc::new(Relation::join(left, right, JoinKind::Inner, Some(condition)).unwrap());
        // A parameter can hold a value that is no truth value, which only a pair of rows may refuse.
        let two = on(on(a, b, parameter(0)), c, parameter(1));
        let three = on(Arc::clone(&two), d, crate::rules::all_of([equal(0, 3), equal(1, 3), equal(2, 3)]).unwrap());
        for query in [two, three] {
            let plan = prepare(Arc::clone(&query)).unwrap();
            assert_eq!(plan.schema(), query.schema());
            assert!([0, 1].iter().all(|index| format!("{plan:?}").contains(&format!("Parameter {{ index: {index}"))));
        }
    }

    #[test]
    fn only_positional_projections_commute_with_an_ordered_slice() {
        let key = field(1);
        let scan = base_scan(vec![key.clone()]);
        let order_by = vec![crate::SortExpr { expr: key.expression(), descending: false, nulls_first: false }];
        let sorted = Arc::new(Relation::new(scan.schema().clone(), RelationNode::Sort { input: scan, order_by }).unwrap());
        let one = Expr::Literal(Value::I64(1));
        for rename in [false, true] {
            for computed in [false, true] {
                let expr = if computed { Expr::binary(BinaryOp::Divide, one.clone(), key.expression()) } else { key.expression() };
                let expressions = vec![NamedExpr { field: field(2), expr }, NamedExpr { field: field(3), expr: key.expression() }];
                let projected = if rename {
                    let schema = Schema::new(expressions.iter().map(|named| named.field.clone()).collect()).unwrap();
                    Relation::new(schema, RelationNode::Rename { input: sorted.clone(), prefix: "p".into(), expressions }).unwrap()
                } else {
                    sorted.clone().project(expressions).unwrap()
                };
                let limited = Relation::new(projected.schema().clone(), RelationNode::Limit {
                    input: Arc::new(projected), offset: Some(one.clone()), fetch: Some(one.clone()),
                }).unwrap();
                let plan = prepare(Arc::new(limited)).unwrap();
                let projection = if computed {
                    let RelationNode::SortLimit { input, order_by, offset: Some(_), fetch: Some(_) } = plan.node() else { panic!() };
                    assert!(order_by.is_empty());
                    input
                } else { &plan };
                let (RelationNode::Project { input, .. } | RelationNode::Rename { input, .. }) = projection.node() else { panic!() };
                let RelationNode::SortLimit { order_by, offset, fetch, .. } = input.node() else { panic!() };
                assert_eq!(order_by.len(), 1);
                assert_eq!(offset.as_ref(), (!computed).then_some(&one));
                assert_eq!(fetch.as_ref(), (!computed).then_some(&one));
            }
        }
    }

    #[test]
    fn selection_and_slice_require_every_extension_to_be_positional() {
        let key = field(1);
        let one = Expr::Literal(Value::I64(1));
        for computed in [false, true] {
            let scan = base_scan(vec![key.clone()]);
            let expr = if computed { Expr::binary(BinaryOp::Divide, one.clone(), key.expression()) } else { key.expression() };
            let outputs = vec![NamedExpr { field: field(2), expr }, NamedExpr { field: field(3), expr: key.expression() }];
            let extended = Arc::new(scan.clone().extend(outputs.clone()).unwrap());
            let selected = prepare(Arc::new(extended.filter(equals(&field(3), 1)).unwrap())).unwrap();
            if computed {
                assert!(matches!(selected.node(), RelationNode::Filter { .. }));
            } else {
                let RelationNode::Extend { input, .. } = selected.node() else { panic!() };
                assert!(matches!(input.node(), RelationNode::Scan(scan) if scan.predicates == [equals(&key, 1)]));
            }

            let order_by = vec![crate::SortExpr { expr: key.expression(), descending: false, nulls_first: false }];
            let sorted = Arc::new(Relation::new(scan.schema().clone(), RelationNode::Sort { input: scan, order_by }).unwrap());
            let extended = Arc::new(sorted.extend(outputs).unwrap());
            let limited = Relation::new(extended.schema().clone(), RelationNode::Limit {
                input: extended, offset: Some(one.clone()), fetch: Some(one.clone()),
            }).unwrap();
            let sliced = prepare(Arc::new(limited)).unwrap();
            if computed {
                assert!(matches!(sliced.node(), RelationNode::SortLimit { order_by, .. } if order_by.is_empty()));
            } else {
                let RelationNode::Extend { input, .. } = sliced.node() else { panic!() };
                assert!(matches!(input.node(), RelationNode::SortLimit { order_by, offset: Some(_), fetch: Some(_), .. }
                    if order_by.len() == 1));
            }
        }
    }

    fn bounds(input: Arc<Relation>, offset: &Option<Expr>, fetch: &Option<Expr>) -> Result<Arc<Relation>> {
        Ok(bound(&Arc::new(input.limit(offset.clone(), fetch.clone())?))?.into_plan())
    }

    #[test]
    fn fusion_keeps_an_inner_offset_and_never_overwrites_a_slice() {
        let scan = base_scan(vec![field(1)]);
        let one = Some(Expr::Literal(Value::I64(1)));
        let inner = bounds(scan, &one, &None).unwrap();
        let page = bounds(inner.clone(), &None, &one).unwrap();
        assert!(matches!(page.node(), RelationNode::SortLimit { input, offset, fetch, .. }
            if offset == &one && fetch == &one && matches!(input.node(), RelationNode::Scan(_))));
        for prior in [inner, page] {
            let outer = bounds(prior.clone(), &one, &one).unwrap();
            assert!(matches!(outer.node(), RelationNode::SortLimit { input, .. } if Arc::ptr_eq(input, &prior)));
        }
    }

    #[test]
    fn sort_limit_above_scan_leaves_access_claim_and_points_intact() {
        let field = field(1);
        let full = base_scan(vec![field.clone()]);
        let RelationNode::Scan(scan) = full.node() else { unreachable!() };
        let mut points = scan.clone();
        let iid = rtdb_storage_encoding::id::Iid([1; 16]);
        points.access.restrict([iid].into());
        let points = Arc::new(Relation::scan(points).unwrap());
        let order = vec![crate::SortExpr { expr: field.expression(), descending: false, nulls_first: false }];
        let limit = Expr::Literal(Value::I64(5));
        let sorted = Arc::new(Relation::new(points.schema().clone(), RelationNode::SortLimit {
            input: Arc::clone(&points), order_by: order, offset: None, fetch: Some(limit),
        }).unwrap());

        let prepared = prepare(sorted).unwrap();
        let RelationNode::SortLimit { input, .. } = prepared.node() else { panic!("expected SortLimit"); };
        assert!(matches!(input.node(), RelationNode::Scan(scan) if scan.access.points().unwrap().contains(&iid)));
    }

    fn equals(field: &Field, value: i64) -> Expr { Expr::binary(BinaryOp::Eq, field.expression(), Expr::Literal(Value::I64(value))) }
    fn conjunction(predicates: Vec<Expr>) -> Expr { predicates.into_iter().reduce(|left, right| Expr::binary(BinaryOp::And, left, right)).unwrap() }
    fn scan_predicates(relation: &Relation) -> &[Expr] {
        match relation.node() { RelationNode::Scan(scan) => &scan.predicates, other => panic!("Expected a scan, found {other:?}") }
    }

    struct TableCounts(BTreeMap<&'static str, u64>);

    impl TableStatistics for TableCounts {
        fn row_count(&mut self, table: &QualifiedTable) -> Result<Option<u64>> {
            Ok(self.0.get(table.table.table.as_str()).copied())
        }
        fn distinct_values(&mut self, _: &QualifiedTable, _: &str) -> Result<Option<u64>> { Ok(None) }
    }

    /// Row counts, with each table's every column holding `distinct` values.
    struct Sketched { rows: BTreeMap<&'static str, u64>, distinct: BTreeMap<&'static str, u64> }

    impl TableStatistics for Sketched {
        fn row_count(&mut self, table: &QualifiedTable) -> Result<Option<u64>> {
            Ok(self.rows.get(table.table.table.as_str()).copied())
        }
        fn distinct_values(&mut self, table: &QualifiedTable, _: &str) -> Result<Option<u64>> {
            Ok(self.distinct.get(table.table.table.as_str()).copied())
        }
    }

    fn named_scan(name: &str, field: &Field) -> Arc<Relation> {
        let base = base_scan(vec![field.clone()]);
        let RelationNode::Scan(scan) = base.node() else { unreachable!() };
        let mut scan = scan.clone();
        let mut table = scan.table.name.clone();
        table.table.table = name.into();
        scan.table = crate::TableBinding::new(table, scan.table.oid, scan.table.columns);
        Arc::new(Relation::scan(scan).unwrap())
    }

    fn equijoin(left: Arc<Relation>, right: Arc<Relation>, a: &Field, b: &Field) -> Arc<Relation> {
        let on = Expr::binary(BinaryOp::Eq, a.expression(), b.expression());
        Arc::new(Relation::join(left, right, JoinKind::Inner, Some(on)).unwrap())
    }

    #[test]
    fn exact_equalities_push_a_literal_through_a_transitive_inner_join() {
        let [a, b, c] = [0, 1, 2].map(field);
        let crossed = Arc::new(Relation::join(named_scan("a", &a), named_scan("b", &b), JoinKind::Cross, None).unwrap());
        let crossed = Arc::new(Relation::join(crossed, named_scan("c", &c), JoinKind::Cross, None).unwrap());
        let equality = |left: &Field, right: &Field| Expr::binary(BinaryOp::Eq, left.expression(), right.expression());
        let predicate = conjunction(vec![equality(&a, &b), equality(&b, &c), equals(&a, 5)]);
        let planned = prepare(Arc::new(crossed.filter(predicate).unwrap())).unwrap();
        let mut pending = vec![planned.as_ref()];
        let mut scanned = 0;
        while let Some(node) = pending.pop() {
            if let RelationNode::Scan(scan) = node.node() {
                assert_eq!(scan.predicates, [equals(&scan.columns[0], 5)]);
                scanned += 1;
            }
            pending.extend(node.children().into_iter().map(Arc::as_ref));
        }
        assert_eq!(scanned, 3);
        assert_eq!(prepare(Arc::clone(&planned)).unwrap(), planned);
    }

    #[test]
    fn a_slice_keeps_the_join_run_and_probe_order_even_through_a_sort_with_ties() {
        let [a, b, c] = [0, 1, 2].map(field);
        let first = Arc::new(Relation::join(named_scan("a", &a), named_scan("b", &b), JoinKind::Cross, None).unwrap());
        let joined = equijoin(first, named_scan("c", &c), &a, &c);
        let key = crate::SortExpr { expr: a.expression(), descending: false, nulls_first: false };
        let sorted = Arc::new(Arc::clone(&joined).sort(vec![key]).unwrap());
        let one = Some(Expr::Literal(Value::I64(1)));
        for input in [joined, sorted] {
            for (offset, fetch) in [(one.clone(), None), (None, one.clone())] {
                let page = Arc::new(Arc::clone(&input).limit(offset, fetch).unwrap());
                let mut statistics = TableCounts(BTreeMap::from([("a", 100), ("b", 20), ("c", 1)]));
                let prepared = prepare_with_statistics(page, &mut statistics).unwrap();
                let join = &prepared.children()[0];
                assert!(matches!(join.logical().node(), RelationNode::Join { kind: JoinKind::Inner, .. }));
                assert_eq!(join.children()[0].schema().ids(), BTreeSet::from([a.id, b.id]));
                assert_eq!(join.children()[1].schema().ids(), BTreeSet::from([c.id]));
                assert_eq!(join_evidence(join), None);
            }
        }
    }

    #[test]
    fn statistics_connect_the_two_small_inputs_through_a_larger_input() {
        let [a, b, c] = [0, 1, 2].map(field);
        let join = equijoin(equijoin(named_scan("a", &a), named_scan("b", &b), &a, &b),
            named_scan("c", &c), &b, &c);
        let mut statistics = TableCounts(BTreeMap::from([("a", 10), ("b", 100), ("c", 20)]));
        let planned = prepare_with_statistics(join.clone(), &mut statistics).unwrap();
        let top = physical_join(&planned);
        let first = physical_join(&top.children()[0]);
        let crate::PhysicalOperator::Join { condition, evidence: Some(_), .. } = first.operator() else {
            panic!("The first pair is an estimated equijoin");
        };
        assert_eq!(condition, &Some(Expr::binary(BinaryOp::Eq, a.expression(), c.expression())));
        assert_eq!(top.children()[0].schema().ids(), BTreeSet::from([a.id, c.id]));
        assert_eq!(top.children()[1].schema().ids(), BTreeSet::from([b.id]));
        assert_eq!(planned.schema(), join.schema());
    }

    #[test]
    fn a_selective_connection_avoids_a_large_intermediate_and_equal_costs_keep_rank_order() {
        let [a, b, c] = [0, 1, 2].map(field);
        for key in [&a, &b] {
            let first = equijoin(named_scan("a", &a), named_scan("b", &b), &a, &b);
            let join = equijoin(first, named_scan("c", &c), key, &c);
            for (b_distinct, second, output) in [(1, c.id, 100), (50, b.id, 200)] {
                let mut stats = Sketched {
                    rows: BTreeMap::from([("a", 100), ("b", 100), ("c", 200)]),
                    distinct: BTreeMap::from([("a", 1), ("b", b_distinct), ("c", 200)]),
                };
                let planned = prepare_with_statistics(Arc::clone(&join), &mut stats).unwrap();
                let top = physical_join(&planned);
                assert_eq!(planned.schema(), join.schema());
                assert_eq!(top.children()[0].schema().ids(), BTreeSet::from([a.id, second]));
                let evidence = join_evidence(top).unwrap();
                let left = if evidence.build_left { evidence.build_rows } else { evidence.probe_rows };
                assert_eq!(left, Some(output));
            }
        }
    }

    #[test]
    fn exact_equalities_push_a_parameter_through_inner_joins_only() {
        let [a, b, c] = [0, 1, 2].map(field);
        let selected = |field: &Field| Expr::binary(BinaryOp::Eq, field.expression(),
            Expr::Parameter { index: 0, data_type: a.data_type.clone() });
        let join = equijoin(equijoin(named_scan("a", &a), named_scan("b", &b), &a, &b),
            named_scan("c", &c), &b, &c);
        let outer = Relation::join(named_scan("a", &a), named_scan("b", &b), JoinKind::Left,
            Some(Expr::binary(BinaryOp::Eq, a.expression(), b.expression()))).unwrap();
        for (plan, expected) in [(join, 3), (Arc::new(outer), 1)] {
            let planned = prepare(Arc::new(plan.filter(selected(&a)).unwrap())).unwrap();
            let mut pending = vec![planned.as_ref()];
            let mut pushed = 0;
            while let Some(node) = pending.pop() {
                if let RelationNode::Scan(scan) = node.node() && !scan.predicates.is_empty() {
                    assert_eq!(scan.predicates, [selected(&scan.columns[0])]);
                    pushed += 1;
                }
                pending.extend(node.children().into_iter().map(Arc::as_ref));
            }
            assert_eq!(pushed, expected);
        }
    }

    #[test]
    fn a_pushed_selection_can_make_the_larger_table_the_smaller_build() {
        let [a, mut b] = [0, 1].map(field);
        b.data_type = LogicalType::Scalar(ScalarType::I32);
        let range = conjunction(vec![
            Expr::binary(BinaryOp::GtEq, a.expression(), Expr::Literal(Value::I64(7))),
            Expr::binary(BinaryOp::Lt, a.expression(), Expr::Literal(Value::I64(12))),
        ]);
        for (predicate, estimate) in [(equals(&a, 7), 26), (range, 51)] {
            let selective = Arc::new(named_scan("a", &a).filter(predicate).unwrap());
            let join = equijoin(named_scan("b", &b), selective, &b, &a);
            let mut statistics = TableCounts(BTreeMap::from([("a", 101), ("b", 75)]));
            let planned = prepare_with_statistics(Arc::clone(&join), &mut statistics).unwrap();
            assert_eq!(planned.schema(), join.schema());
            let hash = physical_join(&planned);
            assert!(matches!(hash.logical().node(), RelationNode::Join { left, .. } if left.schema().get(a.id).is_some()));
            assert_eq!(join_evidence(hash), Some(JoinPlanEvidence {
                build_left: true, build_rows: Some(estimate), probe_rows: Some(75), reason: JoinBuildReason::SmallerInput,
            }));
        }
    }

    #[test]
    fn a_sketched_column_sizes_equality_filters_and_equijoins_by_its_distinct_values() {
        let [a, b] = [0, 1].map(field);
        let mut sketched = Sketched { rows: BTreeMap::from([("a", 100), ("b", 20)]), distinct: BTreeMap::from([("a", 50), ("b", 5)]) };
        let filtered = named_scan("a", &a).filter(equals(&a, 7)).unwrap();
        assert_eq!(estimated_rows(&filtered, &mut sketched).unwrap(), Some(2), "one of the column's 50 values keeps 100 / 50 rows");
        let join = equijoin(named_scan("a", &a), named_scan("b", &b), &a, &b);
        assert_eq!(estimated_rows(&join, &mut sketched).unwrap(), Some(40), "each of 100 rows matches 20 / 50 of the other side");
        let unsketched = estimated_rows(&join, &mut TableCounts(BTreeMap::from([("a", 100), ("b", 20)]))).unwrap();
        assert_eq!(unsketched, Some(100), "without a sketch the join holds the larger input's rows");
    }

    #[test]
    fn a_compound_equijoin_keeps_the_strongest_available_sketch_once() {
        struct Counts;
        impl TableStatistics for Counts {
            fn row_count(&mut self, _: &QualifiedTable) -> Result<Option<u64>> { Ok(Some(100)) }
            fn distinct_values(&mut self, _: &QualifiedTable, column: &str) -> Result<Option<u64>> {
                Ok(match column {
                    "column_0" => Some(10),
                    "column_1" => Some(50),
                    "column_2" => Some(5),
                    _ => None,
                })
            }
        }
        let [a, b, c, d] = [0, 1, 2, 3].map(field);
        let first = Expr::binary(BinaryOp::Eq, a.expression(), c.expression());
        let second = Expr::binary(BinaryOp::Eq, d.expression(), b.expression());
        let left = base_scan(vec![a, b]);
        let right = base_scan(vec![c, d]);
        for keys in [vec![first.clone(), second.clone()], vec![second.clone(), first, second]] {
            assert_eq!(connection_rows(&left, &right, (100, 100), keys.iter(), &mut Counts).unwrap(), Some(200));
            let join = Relation::join(Arc::clone(&left), Arc::clone(&right), JoinKind::Inner, Some(conjunction(keys))).unwrap();
            assert_eq!(estimated_rows(&join, &mut Counts).unwrap(), Some(200));
        }
    }

    #[test]
    fn a_literal_offset_reduces_the_build_before_fetch_and_an_unknown_offset_does_not() {
        let [a, b] = [0, 1].map(field);
        let count = |n| Some(Expr::Literal(Value::I64(n)));
        let parameter = Some(Expr::Parameter { index: 0, data_type: a.data_type.clone() });
        for (offset, fetch, rows) in [
            (count(97), count(60), 3), (count(101), None, 0), (count(1), count(6), 6), (parameter, count(9), 9),
        ] {
            let page = Arc::new(named_scan("a", &a).limit(offset, fetch).unwrap());
            let mut statistics = TableCounts(BTreeMap::from([("a", 100), ("b", 10)]));
            assert_eq!(estimated_rows(&page, &mut statistics).unwrap(), Some(rows));
            let join = equijoin(named_scan("b", &b), page, &b, &a);
            let plan = prepare_with_statistics(join, &mut statistics).unwrap();
            let hash = physical_join(&plan);
            assert_eq!(hash.children()[0].schema().ids(), BTreeSet::from([a.id]));
            assert_eq!(join_evidence(hash).unwrap().build_rows, Some(rows));
        }
    }

    #[test]
    fn zero_and_bounded_unknown_inputs_rank_ahead_of_unbounded_unknown_inputs() {
        let [a, b] = [0, 1].map(field);
        for fetch in [0, 3] {
            let bounded = Arc::new(named_scan("b", &b).limit(None, Some(Expr::Literal(Value::I64(fetch)))).unwrap());
            let join = equijoin(named_scan("a", &a), bounded, &a, &b);
            let planned = prepare_with_statistics(Arc::clone(&join), &mut TableCounts(BTreeMap::new())).unwrap();
            assert_eq!(planned.schema(), join.schema());
            let hash = physical_join(&planned);
            assert!(matches!(hash.logical().node(), RelationNode::Join { left, right, .. }
                if left.schema().get(b.id).is_some() && right.schema().get(a.id).is_some()));
            assert_eq!(join_evidence(hash), Some(JoinPlanEvidence {
                build_left: true, build_rows: Some(fetch as u64), probe_rows: None, reason: JoinBuildReason::KnownInput,
            }));
        }
        assert_eq!(joined_rows(Some(0), None, true, None), Some(0));
        assert_eq!(joined_rows(Some(u64::MAX), Some(2), false, None), Some(u64::MAX));
    }

    #[test]
    fn a_connected_intermediate_keeps_logical_order_and_can_build_on_a_smaller_right_input() {
        let [a, b, mut c] = [0, 1, 2].map(field);
        c.data_type = LogicalType::Scalar(ScalarType::I32);
        let first = equijoin(named_scan("a", &a), named_scan("b", &b), &a, &b);
        let join = equijoin(first, named_scan("c", &c), &b, &c);
        for (b_rows, evidence) in [
            (10, JoinPlanEvidence { build_left: true, build_rows: Some(10), probe_rows: Some(10), reason: JoinBuildReason::StableTie }),
            (10_000, JoinPlanEvidence { build_left: false, build_rows: Some(10), probe_rows: Some(10_000), reason: JoinBuildReason::SmallerInput }),
        ] {
            let mut statistics = TableCounts(BTreeMap::from([("a", 1), ("b", b_rows), ("c", 10)]));
            let planned = prepare_with_statistics(Arc::clone(&join), &mut statistics).unwrap();
            assert_eq!(planned.schema(), join.schema());
            let RelationNode::Join { left, right, .. } = planned.logical().node() else { panic!("Expected the connected join"); };
            assert_eq!(left.schema().ids(), BTreeSet::from([a.id, b.id]));
            assert_eq!(right.schema().ids(), BTreeSet::from([c.id]));
            assert_eq!(join_evidence(&planned), Some(evidence));
        }
    }

    #[test]
    fn direct_join_requires_equality_and_two_supported_keys_in_written_order() {
        let a = field(4);
        let mut b = field(2);
        b.data_type = LogicalType::Scalar(ScalarType::Uuid).maybe();
        let pair = |op, left: &Field, right: &Field| {
            direct_join_columns(&Expr::binary(op, left.expression(), right.expression()))
        };
        assert_eq!(pair(BinaryOp::Eq, &a, &b), Some((a.id, b.id)));
        assert_eq!(pair(BinaryOp::IsNotDistinctFrom, &a, &b), None);
        assert!(step::is_i64_key(key_type(&a.data_type)));
        assert!(!step::is_i64_key(key_type(&b.data_type)));
        b.data_type = LogicalType::Null;
        assert_eq!(pair(BinaryOp::Eq, &b, &a), Some((b.id, a.id)));
        b.data_type = LogicalType::Scalar(ScalarType::U64);
        assert_eq!(pair(BinaryOp::Eq, &a, &b), None);
        assert_eq!(pair(BinaryOp::Eq, &b, &a), None);
    }

    #[test]
    fn a_literal_key_requires_matching_input_expression_and_output_types() {
        let source = field(1);
        let input = base_scan(vec![source.clone()]);
        let output = field(2);
        let projection = |expr| [NamedExpr { field: output.clone(), expr }];
        let other = LogicalType::Scalar(ScalarType::I32);
        assert_eq!(literal_source(&input, &projection(source.expression()), output.id, &output.data_type), Some(source.id));
        assert_eq!(literal_source(&input, &projection(source.expression()), output.id, &other), None);
        assert_eq!(literal_source(&input, &projection(Expr::column(source.id, other.clone())), output.id, &other), None);
    }

    #[test]
    fn exact_join_counts_occurrences_but_never_nulls_or_unused_slots() {
        let keys = |values: &[Option<i64>]| step::literal_keys(values, |value| match value {
            Some(n) => step::LiteralCell::Integer(*n),
            None => step::LiteralCell::Null,
        }).unwrap();
        let full = keys(&[Some(i64::MIN); 16]);
        assert_eq!(step::literal_pairs(&full, &full), 256);
        assert_eq!(step::literal_pairs(&keys(&[]), &full), 0);
        let mixed = keys(&[None, Some(0), Some(0), Some(i64::MIN)]);
        assert_eq!(step::literal_pairs(&mixed, &mixed), 5);
        assert_eq!(step::literal_pairs(&mixed, &full), 16);
        assert!(step::literal_keys(&[(); 17], |_| panic!()).is_none());
        assert!(step::literal_keys(&[1, 2], |n| match n {
            1 => step::LiteralCell::Integer(1),
            _ => step::LiteralCell::Other,
        }).is_none());
    }

    #[test]
    fn literal_key_pairs_drive_the_later_build_choice() {
        let [a, mut b, mut c, source] = [0, 1, 2, 3].map(field);
        c.data_type = LogicalType::Scalar(ScalarType::I32);
        b.data_type = b.data_type.maybe();
        let key = |value| Expr::Literal(Value::I64(value));
        let values = |field: &Field, keys: Vec<Expr>| {
            let schema = Schema::new(vec![field.clone()]).unwrap();
            let rows = keys.into_iter().map(|key| vec![key]).collect();
            Arc::new(Relation::new(schema, RelationNode::Values { rows }).unwrap())
        };
        let projected = Arc::new(values(&source, vec![key(1), key(1)])
            .project(vec![NamedExpr { field: a.clone(), expr: source.expression() }]).unwrap());
        let reversed = Expr::binary(BinaryOp::Eq, a.expression(), b.expression());
        let left = values(&b, vec![key(1), key(2), key(1)]);
        assert_eq!(literal_equijoin_rows(&left, &projected, Some(&reversed)), Some(4));
        let parameter = Expr::Parameter { index: 0, data_type: b.data_type.clone() };
        for (keys, intermediate_rows, build_left) in [
            (vec![key(1); 4], 8, false),
            (vec![key(1), key(2), key(3), Expr::Literal(Value::Null)], 2, true),
            (vec![key(2); 4], 0, true),
            (vec![parameter, key(1), key(1), key(1)], 4, true),
            (vec![key(1); 17], 17, false),
        ] {
            let first = equijoin(values(&b, keys), Arc::clone(&projected), &b, &a);
            let mut statistics = TableCounts(BTreeMap::new());
            assert_eq!(estimated_rows(&first, &mut statistics).unwrap(), Some(intermediate_rows));
            let join = equijoin(first, values(&c, (1..=5).map(key).collect()), &b, &c);
            let planned = prepare_with_statistics(Arc::clone(&join), &mut statistics).unwrap();
            assert_eq!(planned.schema(), join.schema());
            let hash = physical_join(&planned);
            let RelationNode::Join { left, right, kind: JoinKind::Inner, .. } = hash.logical().node() else { panic!("Expected the connected join"); };
            assert_eq!(left.schema().ids(), BTreeSet::from([a.id, b.id]));
            assert_eq!(right.schema().ids(), BTreeSet::from([c.id]));
            let (build_rows, probe_rows) = if build_left { (intermediate_rows, 5) } else { (5, intermediate_rows) };
            assert_eq!(join_evidence(hash), Some(JoinPlanEvidence {
                build_left, build_rows: Some(build_rows), probe_rows: Some(probe_rows), reason: JoinBuildReason::SmallerInput,
            }));
        }
    }

    #[test]
    fn statistics_keep_volatile_inputs_and_outer_join_builds_on_their_existing_paths() {
        let [a, b] = [0, 1].map(field);
        let mut statistics = TableCounts(BTreeMap::from([("a", 1000), ("b", 1)]));
        let random = Expr::call(crate::ScalarId::Random, vec![]).unwrap();
        let pred = Expr::binary(BinaryOp::Lt, random, Expr::Literal(Value::F64(1.0)));
        let volatile = Arc::new(named_scan("a", &a).filter(pred).unwrap());
        let inner = equijoin(volatile, named_scan("b", &b), &a, &b);
        let planned = prepare_with_statistics(Arc::clone(&inner), &mut statistics).unwrap();
        assert_eq!(planned.logical(), &prepare(inner).unwrap());
        assert!(join_evidence(&planned).is_none());

        for kind in [JoinKind::Left, JoinKind::Right, JoinKind::Full] {
            let condition = Expr::binary(BinaryOp::Eq, a.expression(), b.expression());
            let outer = Arc::new(Relation::join(named_scan("a", &a), named_scan("b", &b), kind, Some(condition)).unwrap());
            let planned = prepare_with_statistics(Arc::clone(&outer), &mut statistics).unwrap();
            assert_eq!(planned.schema(), outer.schema());
            assert_eq!(planned.logical(), &prepare(outer).unwrap());
            assert!(join_evidence(&planned).is_none());
        }
    }

    #[test]
    fn no_rule_copies_or_drops_a_volatile_expression() {
        use crate::UnaryOp;
        let [a, b, shown] = [0, 1, 2].map(field);
        let random = || Expr::call(crate::ScalarId::Random, vec![]).unwrap();
        let draws = |relation: &Relation| relation.nodes().into_iter().flat_map(|node| node.expressions()).map(|expression| {
            let mut draws = 0;
            expression.visit(&mut |expression| draws += usize::from(matches!(expression, Expr::Call { .. })));
            draws
        }).sum::<usize>();
        let below = Expr::unary(UnaryOp::IsTrue, Expr::binary(BinaryOp::Lt, random(), Expr::Literal(Value::F64(0.5))));
        let divides = Expr::binary(BinaryOp::Gt, Expr::binary(BinaryOp::Divide, Expr::Literal(Value::I64(1)), b.expression()), Expr::Literal(Value::I64(0)));
        let joined = Relation::join(named_scan("a", &a), named_scan("b", &b), JoinKind::Inner, Some(Expr::binary(BinaryOp::And, below, divides))).unwrap();
        assert_eq!(draws(&prepare(Arc::new(joined)).unwrap()), 1);

        let number = Field { data_type: LogicalType::Scalar(ScalarType::F64), ..shown };
        let drawn = named_scan("a", &a).extend(vec![NamedExpr { field: number.clone(), expr: random() }]).unwrap();
        let both = Arc::new(drawn).project(vec![NamedExpr { field: a.clone(), expr: a.expression() }, NamedExpr { field: number.clone(), expr: number.expression() }]).unwrap();
        let one = Arc::new(both).project(vec![NamedExpr { field: a.clone(), expr: a.expression() }]).unwrap();
        let planned = prepare(Arc::new(one)).unwrap();
        assert_eq!((draws(&planned), planned.schema().ids()), (1, BTreeSet::from([a.id])));
        let projected = named_scan("a", &a).project(vec![NamedExpr { field: a.clone(), expr: a.expression() }, NamedExpr { field: number, expr: random() }]).unwrap();
        let one = Arc::new(projected).project(vec![NamedExpr { field: a.clone(), expr: a.expression() }]).unwrap();
        assert_eq!(draws(&prepare(Arc::new(one)).unwrap()), 1);
    }

    #[test]
    fn single_table_conjuncts_over_a_cross_join_reach_each_table() {
        let [a, b, c] = [0, 1, 2].map(field);
        let joined = Relation::join(Arc::new(Relation::join(base_scan(vec![a.clone()]), base_scan(vec![b.clone()]), JoinKind::Cross, None).unwrap()), base_scan(vec![c.clone()]), JoinKind::Cross, None).unwrap();
        let filtered = Arc::new(joined).filter(conjunction(vec![equals(&a, 1), equals(&b, 2), equals(&c, 3)])).unwrap();
        let prepared = prepare(Arc::new(filtered)).unwrap();
        let RelationNode::Join { left, right, kind: JoinKind::Cross, condition: None } = prepared.node() else { panic!("Expected the cross join on top: {prepared:?}") };
        let RelationNode::Join { left: first, right: second, kind: JoinKind::Cross, .. } = left.node() else { panic!("Expected a nested cross join") };
        assert_eq!(scan_predicates(first), [equals(&a, 1)]);
        assert_eq!(scan_predicates(second), [equals(&b, 2)]);
        assert_eq!(scan_predicates(right), [equals(&c, 3)]);
    }

    #[test]
    fn a_conjunct_reading_both_sides_of_a_cross_join_becomes_its_inner_join_condition() {
        let [a, b] = [0, 1].map(field);
        let both = Expr::binary(BinaryOp::Eq, a.expression(), b.expression());
        let joined = Relation::join(base_scan(vec![a.clone()]), base_scan(vec![b.clone()]), JoinKind::Cross, None).unwrap();
        let prepared = prepare(Arc::new(Arc::new(joined).filter(both.clone()).unwrap())).unwrap();
        assert!(matches!(prepared.node(), RelationNode::Join { kind: JoinKind::Inner, condition: Some(condition), .. } if *condition == both), "{prepared:?}");
    }

    #[test]
    fn outer_join_conjuncts_move_only_into_the_side_whose_rows_they_can_drop() {
        let [a, b] = [0, 1].map(field);
        let on = conjunction(vec![Expr::binary(BinaryOp::Eq, a.expression(), b.expression()), equals(&a, 1), equals(&b, 2)]);
        let joined = Arc::new(Relation::join(base_scan(vec![a.clone()]), base_scan(vec![b.clone()]), JoinKind::Left, Some(on)).unwrap());
        let filtered = joined.filter(conjunction(vec![equals(&a, 3), Expr::binary(BinaryOp::IsDistinctFrom, b.expression(), Expr::Literal(Value::I64(4)))])).unwrap();
        let prepared = prepare(Arc::new(filtered)).unwrap();
        let RelationNode::Filter { input, predicate } = prepared.node() else { panic!("A WHERE conjunct on the null-supplying side stays above the join: {prepared:?}") };
        assert_eq!(predicate.referenced_columns(), BTreeSet::from([b.id]));
        let RelationNode::Join { left, right, kind: JoinKind::Left, condition: Some(condition) } = input.node() else { panic!("Expected the left join") };
        assert_eq!(scan_predicates(left), [equals(&a, 3)], "the preserved side takes the WHERE conjunct but not the ON one");
        assert_eq!(scan_predicates(right), [equals(&b, 2)]);
        assert_eq!(condition, &conjunction(vec![Expr::binary(BinaryOp::Eq, a.expression(), b.expression()), equals(&a, 1)]));
    }

    #[test]
    fn a_join_reads_only_the_columns_its_parent_and_condition_need() {
        let [a, unused_a, b, unused_b] = [0, 1, 2, 3].map(field);
        let joined = Arc::new(Relation::join(base_scan(vec![a.clone(), unused_a]), base_scan(vec![b.clone(), unused_b]), JoinKind::Inner,
            Some(Expr::binary(BinaryOp::Eq, a.expression(), b.expression()))).unwrap());
        let output = joined.project(vec![NamedExpr { field: a.clone(), expr: a.expression() }]).unwrap();
        let prepared = prepare(Arc::new(output)).unwrap();
        let RelationNode::Project { input, .. } = prepared.node() else { panic!("Expected the projection") };
        let RelationNode::Join { left, right, .. } = input.node() else { panic!("Expected the join") };
        assert_eq!(left.schema().ids(), BTreeSet::from([a.id]));
        assert_eq!(right.schema().ids(), BTreeSet::from([b.id]));
    }

    #[test]
    fn a_distinct_keeps_the_columns_that_its_parent_does_not_read() {
        let [a, b, unused] = [0, 1, 2].map(field);
        let named = |field: &Field| NamedExpr { field: field.clone(), expr: field.expression() };
        let pairs = Arc::new(base_scan(vec![a.clone(), b.clone(), unused]).project(vec![named(&a), named(&b)]).unwrap());
        let distinct = Arc::new(Relation::new(pairs.schema().clone(), RelationNode::Distinct { input: pairs }).unwrap());
        let prepared = prepare(Arc::new(distinct.project(vec![named(&a)]).unwrap())).unwrap();
        let scanned: Vec<_> = prepared.nodes().into_iter().filter(|node| matches!(node.node(), RelationNode::Scan(_))).map(|scan| scan.schema().ids()).collect();
        assert_eq!(scanned, [BTreeSet::from([a.id, b.id])]);
    }

    #[test]
    fn a_relation_joins_the_plan_once_a_condition_connects_it_and_the_written_column_order_is_kept() {
        let [a, b, c] = [0, 1, 2].map(field);
        let crossed = Relation::join(Arc::new(Relation::join(base_scan(vec![a.clone()]), base_scan(vec![b.clone()]), JoinKind::Cross, None).unwrap()), base_scan(vec![c.clone()]), JoinKind::Cross, None).unwrap();
        let a_c = Expr::binary(BinaryOp::Eq, a.expression(), c.expression());
        let prepared = prepare(Arc::new(Arc::new(crossed).filter(a_c.clone()).unwrap())).unwrap();
        let RelationNode::Project { input, expressions } = prepared.node() else { panic!("Expected the column order restored: {prepared:?}") };
        assert_eq!(expressions.iter().map(|named| named.field.id).collect::<Vec<_>>(), [a.id, b.id, c.id]);
        let RelationNode::Join { left, right, kind: JoinKind::Cross, .. } = input.node() else { panic!("Expected the unconnected table crossed last") };
        assert_eq!(right.schema().ids(), BTreeSet::from([b.id]));
        assert!(matches!(left.node(), RelationNode::Join { kind: JoinKind::Inner, condition: Some(condition), .. } if *condition == a_c));
    }

    #[test]
    fn an_aggregate_reads_only_the_columns_its_groups_and_arguments_need() {
        use crate::{AggregateExpr, AggregateFunction};
        let [group, argument, unused, count, total] = [0, 1, 2, 3, 4].map(field);
        let scan = base_scan(vec![group.clone(), argument.clone(), unused]);
        let aggregate = |field: Field, function, argument| AggregateExpr { field, function, argument, distinct: false, filter: None, order_by: Vec::new() };
        let schema = Schema::new(vec![group.clone(), count.clone(), total.clone()]).unwrap();
        let grouped = Relation::new(schema, RelationNode::Aggregate { input: scan, groups: vec![NamedExpr { field: group.clone(), expr: group.expression() }],
            aggregates: vec![aggregate(count, AggregateFunction::CountStar, None), aggregate(total, AggregateFunction::Sum, Some(argument.expression()))] }).unwrap();
        let prepared = prepare(Arc::new(grouped)).unwrap();
        let RelationNode::Aggregate { input, .. } = prepared.node() else { panic!("Expected the aggregate") };
        assert_eq!(input.schema().ids(), BTreeSet::from([group.id, argument.id]));
    }

    #[test]
    fn a_match_pushed_into_a_scan_stays_a_row_local_predicate_over_its_column() {
        use crate::{NamedExpr, UnaryOp};
        let id = field(0);
        let body = Field { name: "body".into(), data_type: LogicalType::Scalar(ScalarType::Utf8).maybe(), ..field(1) };
        let matching = Expr::call(crate::ScalarId::Match, vec![body.expression(), Expr::Literal(Value::Utf8("overdue".into()))]).unwrap();
        for projected in [vec![id.clone()], vec![id.clone(), body.clone()]] {
            let filtered = Arc::new(base_scan(vec![id.clone(), body.clone()]).filter(Expr::unary(UnaryOp::Not, matching.clone())).unwrap());
            let output: Vec<_> = projected.iter().map(|field| NamedExpr { field: Field { id: ColumnId(field.id.0 + 10), ..field.clone() }, expr: field.expression() }).collect();
            let prepared = prepare(Arc::new(filtered.project(output).unwrap())).unwrap();
            let RelationNode::Project { input, .. } = prepared.node() else { panic!("Expected the projection") };
            let RelationNode::Scan(scan) = input.node() else { panic!("Expected the filter in the scan, not {:?}", input.node()) };
            assert_eq!(scan.predicates, [Expr::unary(UnaryOp::Not, matching.clone())], "MATCH is an ordinary row-local scalar (pass K K-14)");
            assert!(scan.columns.iter().any(|field| field.id == body.id), "the predicate reads its column: {projected:?}");
        }
    }

    #[test]
    fn a_table_without_scan_match_support_keeps_the_match_predicate() {
        let body = Field { name: "body".into(), data_type: LogicalType::Scalar(ScalarType::Utf8).maybe(), ..field(1) };
        let matching = Expr::call(
            crate::ScalarId::Match,
            vec![body.expression(), Expr::Literal(Value::Utf8("overdue".into()))],
        ).unwrap();
        let input = Arc::new(base_scan(vec![body]).filter(matching.clone()).unwrap());
        let RelationNode::Filter { input, predicate } = input.node() else { unreachable!() };
        let RelationNode::Scan(scan) = input.node() else { unreachable!() };
        let mut scan = scan.clone();
        scan.table = crate::TableBinding::new(crate::QualifiedTable {
            database: "xtdb".into(), table: rtdb_storage_encoding::id::TableRef::new("pg_catalog", "pg_class"),
        }, None, scan.table.columns);
        let input = Arc::new(Arc::new(Relation::scan(scan).unwrap()).filter(predicate.clone()).unwrap());
        let prepared = super::prepare(input, true).unwrap();
        let RelationNode::Scan(scan) = prepared.node() else { panic!("Expected a scan") };
        assert_eq!(scan.predicates, [matching]);
    }

    #[test]
    fn counting_all_rows_needs_no_columns_from_the_scan() {
        let count = crate::AggregateExpr { field: field(5), function: crate::AggregateFunction::CountStar, argument: None, distinct: false, filter: None, order_by: vec![] };
        let aggregate = Arc::new(Relation::new(Schema::new(vec![field(5)]).unwrap(), RelationNode::Aggregate { input: base_scan(vec![field(0), field(1)]), groups: vec![], aggregates: vec![count] }).unwrap());
        let prepared = prepare(aggregate).unwrap();
        let RelationNode::Aggregate { input, .. } = prepared.node() else { panic!("Expected the aggregate") };
        let RelationNode::Scan(scan) = input.node() else { panic!("Expected the scan") };
        assert!(scan.columns.is_empty());
    }

    #[test]
    fn counting_matching_rows_reads_only_the_predicates_column() {
        let body = Field { name: "body".into(), data_type: LogicalType::Scalar(ScalarType::Utf8).maybe(), ..field(1) };
        let matching = Expr::call(crate::ScalarId::Match, vec![body.expression(), Expr::Literal(Value::Utf8("overdue".into()))]).unwrap();
        let filtered = Arc::new(base_scan(vec![field(0), body.clone()]).filter(matching.clone()).unwrap());
        let count = crate::AggregateExpr { field: field(5), function: crate::AggregateFunction::CountStar, argument: None, distinct: false, filter: None, order_by: vec![] };
        let aggregate = Arc::new(Relation::new(Schema::new(vec![field(5)]).unwrap(), RelationNode::Aggregate { input: filtered, groups: vec![], aggregates: vec![count] }).unwrap());
        let prepared = prepare(aggregate).unwrap();
        let RelationNode::Aggregate { input, .. } = prepared.node() else { panic!("Expected the aggregate") };
        let RelationNode::Scan(scan) = input.node() else { panic!("Expected the scan"); };
        assert_eq!(scan.predicates, [matching]);
        assert_eq!(scan.columns, [body]);
    }

    #[test]
    fn a_scans_evaluated_matches_stay_out_of_every_schema_above_it() {
        use crate::JoinKind;
        let body = Field { name: "body".into(), data_type: LogicalType::Scalar(ScalarType::Utf8).maybe(), ..field(1) };
        let matching = Expr::call(crate::ScalarId::Match, vec![body.expression(), Expr::Literal(Value::Utf8("overdue".into()))]).unwrap();
        let left = Arc::new(base_scan(vec![field(0), body.clone()]).filter(matching).unwrap());
        let right = base_scan(vec![field(2)]);
        let schema = left.schema().concat(right.schema()).unwrap();
        let joined = Arc::new(Relation::new(schema.clone(), RelationNode::Join { left: Arc::clone(&left), right, kind: JoinKind::Cross, condition: None }).unwrap());
        let prepared = prepare(joined).unwrap();
        assert_eq!(prepared.schema(), &schema);
        let RelationNode::Join { left: prepared_left, .. } = prepared.node() else { panic!("Expected the join") };
        assert_eq!(prepared_left.schema(), left.schema(), "the filtered side keeps its fields");
        assert_eq!(prepare(Arc::clone(&left)).unwrap().schema(), left.schema(), "so does a filtered scan at the root");
    }

    #[test]
    fn single_column_conjunct_reaches_the_scan_before_multi_column_selection() {
        let [a, b] = [0, 1].map(field);
        let projection = base_scan(vec![a.clone(), b.clone()]);
        let multi = Expr::binary(BinaryOp::Eq, Expr::binary(BinaryOp::Add, a.expression(), b.expression()), Expr::Literal(Value::I64(12)));
        let single = Expr::binary(BinaryOp::Eq, b.expression(), Expr::Literal(Value::I64(1)));
        let input = Arc::new(projection.filter(Expr::binary(BinaryOp::And, multi.clone(), single.clone())).unwrap());
        let prepared = prepare(input).unwrap();
        let RelationNode::Filter { input, predicate } = prepared.node() else { panic!("Expected a remaining selection"); };
        let RelationNode::Scan(scan) = input.node() else { panic!("Expected a scan"); };
        assert_eq!(predicate, &multi);
        assert_eq!(scan.predicates, [single]);
    }

    /// `1 / field = 1`, which fails where the field is zero.
    fn divides(field: &Field) -> Expr {
        let one = Expr::Literal(Value::I64(1));
        Expr::binary(BinaryOp::Eq, Expr::binary(BinaryOp::Divide, one.clone(), field.expression()), one)
    }

    #[test]
    fn a_predicate_that_can_fail_stays_above_the_selection_that_leaves_out_its_row() {
        let [a, b] = [0, 1].map(field);
        let differ = Expr::binary(BinaryOp::NotEq, a.expression(), b.expression());
        let below = Arc::new(base_scan(vec![a.clone(), b.clone()]).filter(differ.clone()).unwrap());
        let prepared = prepare(Arc::new(below.filter(divides(&b)).unwrap())).unwrap();
        let RelationNode::Filter { input, predicate } = prepared.node() else { panic!("Expected the selection: {prepared:?}") };
        assert!(scan_predicates(input).is_empty());
        assert_eq!(predicate, &Expr::binary(BinaryOp::And, Expr::unary(crate::UnaryOp::IsTrue, differ), divides(&b)));
        assert_eq!(prepare(Arc::clone(&prepared)).unwrap(), prepared);
    }

    #[test]
    fn a_scan_asks_a_predicate_that_can_fail_after_those_that_stood_beneath_it() {
        let [a, b] = [0, 1].map(field);
        let below = Arc::new(base_scan(vec![a.clone(), b.clone()]).filter(equals(&b, 1)).unwrap());
        for column in [&a, &b] {
            let prepared = prepare(Arc::new(Arc::clone(&below).filter(divides(column)).unwrap())).unwrap();
            assert_eq!(scan_predicates(&prepared), [equals(&b, 1), divides(column)]);
        }
    }

    #[test]
    fn a_predicate_that_can_fail_stays_above_a_join_that_leaves_out_rows() {
        let [a, b] = [0, 1].map(field);
        let on = Expr::binary(BinaryOp::Eq, a.expression(), b.expression());
        for (kind, moves) in [(JoinKind::Inner, false), (JoinKind::Left, true)] {
            let joined = Arc::new(Relation::join(base_scan(vec![a.clone()]), base_scan(vec![b.clone()]), kind, Some(on.clone())).unwrap());
            let prepared = prepare(Arc::new(joined.filter(divides(&a)).unwrap())).unwrap();
            let left = match prepared.node() {
                RelationNode::Filter { input, .. } if !moves => input.children()[0],
                RelationNode::Join { left, .. } if moves => left,
                other => panic!("{kind:?}: {other:?}"),
            };
            assert_eq!(scan_predicates(left).len(), usize::from(moves), "{kind:?}");
        }
        let condition = Expr::binary(BinaryOp::And, on, divides(&a));
        let joined = Arc::new(Relation::join(base_scan(vec![a.clone()]), base_scan(vec![b]), JoinKind::Inner, Some(condition.clone())).unwrap());
        assert_eq!(prepare(Arc::clone(&joined)).unwrap(), joined, "the condition is asked for pairs only");
    }

    #[test]
    fn conjuncts_that_can_fail_stay_one_selection_above_the_others() {
        let [a, b] = [0, 1].map(field);
        let query = base_scan(vec![a.clone(), b.clone()]).filter(conjunction(vec![divides(&a), divides(&b), equals(&a, 1)])).unwrap();
        let prepared = prepare(Arc::new(query)).unwrap();
        let RelationNode::Filter { input, predicate } = prepared.node() else { panic!("Expected the selection: {prepared:?}") };
        assert_eq!(predicate, &conjunction(vec![divides(&a), divides(&b)]));
        assert_eq!(scan_predicates(input), [equals(&a, 1)]);
        assert_eq!(prepare(Arc::clone(&prepared)).unwrap(), prepared);
    }

    #[test]
    fn a_selection_that_can_fail_lets_the_others_through_to_the_join() {
        let [a, b] = [0, 1].map(field);
        let on = Expr::binary(BinaryOp::Lt, a.expression(), b.expression());
        let joined = Arc::new(Relation::join(base_scan(vec![a.clone()]), base_scan(vec![b.clone()]), JoinKind::Inner, Some(on.clone())).unwrap());
        let key = Expr::binary(BinaryOp::Eq, a.expression(), b.expression());
        let prepared = prepare(Arc::new(joined.filter(conjunction(vec![key.clone(), divides(&a)])).unwrap())).unwrap();
        let RelationNode::Filter { input, predicate } = prepared.node() else { panic!("Expected the selection: {prepared:?}") };
        assert_eq!(predicate, &divides(&a));
        assert!(matches!(input.node(), RelationNode::Join { condition: Some(condition), .. } if *condition == conjunction(vec![on, key])));
    }

    #[test]
    fn window_and_unnest_keep_requested_and_expression_input_columns() {
        use crate::{NamedExpr, SortExpr, WindowExpr};

        let [selected, partition, ordered, list_value, lagged, unused] = [0, 1, 2, 3, 4, 5].map(field);
        let source = vec![selected.clone(), partition.clone(), ordered.clone(), list_value.clone(), lagged.clone(), unused];
        let scan = base_scan(source);
        let list_expr = Expr::List(vec![list_value.expression()]);
        let list = Field { data_type: list_expr.data_type(), ..field(6) };
        let extended = Arc::new(scan.extend(vec![NamedExpr { field: list.clone(), expr: list_expr }]).unwrap());
        let element = field(7);
        let schema = extended.schema().concat(&Schema::new(vec![element.clone()]).unwrap()).unwrap();
        let values = Arc::new(Relation::new(schema, RelationNode::Unnest { input: extended, expr: list.expression(), element, ordinality: None, outer: false }).unwrap());
        let lag = Field { data_type: lagged.data_type.clone().maybe(), ..field(8) };
        let schema = values.schema().concat(&Schema::new(vec![lag.clone()]).unwrap()).unwrap();
        let window = Arc::new(Relation::new(schema, RelationNode::Window {
            input: values, partition_by: vec![partition.id],
            order_by: vec![SortExpr { expr: ordered.expression(), descending: false, nulls_first: false }],
            expressions: vec![WindowExpr { field: lag.clone(), function: WindowFunction::Lag { column: lagged.id, offset: 1 } }],
        }).unwrap());
        let output = window.project([selected, lag].into_iter().map(|field| NamedExpr { expr: field.expression(), field }).collect()).unwrap();
        let optimized = prepare(Arc::new(output)).unwrap();
        let RelationNode::Project { input: window, .. } = optimized.node() else { panic!("Expected output projection"); };
        let RelationNode::Window { input: unnest, .. } = window.node() else { panic!("Expected window"); };
        let RelationNode::Unnest { input: extended, .. } = unnest.node() else { panic!("Expected UNNEST"); };
        let RelationNode::Extend { input: scan, .. } = extended.node() else { panic!("Expected list projection"); };
        assert_eq!(scan.schema().fields().iter().map(|field| field.id).collect::<Vec<_>>(), (0..5).map(ColumnId).collect::<Vec<_>>());
    }

    #[test]
    fn selection_moves_below_unnest_inside_a_dependent_plan() {
        let source_field = field(0);
        let element = field(1);
        let input = Arc::new(Relation::new(
            Schema::new(vec![source_field.clone()]).unwrap(),
            RelationNode::Values { rows: vec![vec![Expr::Literal(Value::I64(1))]] },
        ).unwrap());
        let unnest = Arc::new(Relation::new(
            Schema::new(vec![source_field.clone(), element.clone()]).unwrap(),
            RelationNode::Unnest {
                input, expr: Expr::List(vec![source_field.expression()]), element, ordinality: None, outer: false,
            },
        ).unwrap());
        let predicate = Expr::binary(BinaryOp::Eq, source_field.expression(), Expr::Parameter {
            index: 0, data_type: source_field.data_type,
        });
        let filtered = Arc::new(unnest.filter(predicate).unwrap());
        let external = prepare(Arc::clone(&filtered)).unwrap();
        assert!(matches!(external.node(), RelationNode::Unnest { input, .. } if matches!(input.node(), RelationNode::Filter { .. })));
        let applied = Arc::new(Relation::new(filtered.schema().clone(), RelationNode::Apply {
            input: Arc::new(Relation::unit()), dependent: filtered,
            arguments: vec![(0, Expr::Literal(Value::I64(1)))], kind: ApplyKind::Inner, output: None,
        }).unwrap());
        let prepared = prepare(Arc::clone(&applied)).unwrap();
        let RelationNode::Join { right, .. } = prepared.node() else { panic!("Expected the application decorrelated into a join: {prepared:?}") };
        assert!(matches!(right.node(), RelationNode::Unnest { input, .. } if matches!(input.node(), RelationNode::Filter { .. })));
        let captured = super::prepare(applied, false).unwrap();
        let RelationNode::Apply { dependent, .. } = captured.node() else { panic!("Expected captured application") };
        assert!(matches!(dependent.node(), RelationNode::Unnest { input, .. } if matches!(input.node(), RelationNode::Filter { .. })));
    }

    #[test]
    fn column_selection_over_a_projection_folds_into_one_projection() {
        let [a, b, inner_a, inner_b, outer_b, outer_a] = [0, 1, 2, 3, 4, 5].map(field);
        let doubled = Expr::binary(BinaryOp::Add, a.expression(), a.expression());
        let inner = Arc::new(base_scan(vec![a.clone(), b.clone()]).project(vec![
            NamedExpr { field: inner_a.clone(), expr: doubled.clone() }, NamedExpr { field: inner_b.clone(), expr: b.expression() },
        ]).unwrap());
        let outer = inner.project(vec![
            NamedExpr { field: outer_b.clone(), expr: inner_b.expression() }, NamedExpr { field: outer_a.clone(), expr: inner_a.expression() },
        ]).unwrap();
        let prepared = prepare(Arc::new(outer)).unwrap();
        let RelationNode::Project { input, expressions } = prepared.node() else { panic!("Expected a projection"); };
        assert!(matches!(input.node(), RelationNode::Scan(_)));
        assert_eq!(expressions, &[NamedExpr { field: outer_b.clone(), expr: b.expression() }, NamedExpr { field: outer_a.clone(), expr: doubled }]);

        let repeated = Arc::new(base_scan(vec![a.clone()]).project(vec![NamedExpr { field: inner_a.clone(), expr: a.expression() }]).unwrap())
            .project(vec![NamedExpr { field: outer_a, expr: inner_a.expression() }, NamedExpr { field: outer_b, expr: inner_a.expression() }]).unwrap();
        let prepared = prepare(Arc::new(repeated)).unwrap();
        let RelationNode::Project { input, .. } = prepared.node() else { panic!("Expected a projection"); };
        assert!(matches!(input.node(), RelationNode::Project { .. }), "a column selected twice keeps both projections");
    }

    #[test]
    fn id_in_mark_rewrites_into_scan_equality_disjunction_within_selection_limit() {
        let id_field = Field { name: "_id".into(), ..field(0) };
        let candidate = field(1);
        let mark_out = Field { data_type: LogicalType::Scalar(ScalarType::Bool).maybe(), ..field(2) };
        let scan = base_scan(vec![id_field.clone()]);
        let values = Arc::new(Relation::new(
            Schema::new(vec![candidate.clone()]).unwrap(),
            RelationNode::Values {
                rows: vec![
                    vec![Expr::Literal(Value::I64(1))],
                    vec![Expr::Literal(Value::I64(2))],
                ],
            },
        ).unwrap());
        let schema = scan.schema().concat(&Schema::new(vec![mark_out.clone()]).unwrap()).unwrap();
        let marked = Arc::new(Relation::new(schema, RelationNode::Mark {
            input: scan,
            dependent: values,
            arguments: Vec::new(),
            condition: None,
            comparison: Expr::binary(BinaryOp::Eq, id_field.expression(), candidate.expression()),
            output: mark_out.clone(),
        }).unwrap());
        let filtered = Arc::new(marked.filter(mark_out.expression()).unwrap());
        let prepared = prepare(filtered).unwrap();
        let RelationNode::Extend { input, .. } = prepared.node() else {
            panic!("Expected id_in mark rewrite to eliminate Mark: {prepared:?}");
        };
        let RelationNode::Scan(scan) = input.node() else {
            panic!("Expected rewritten disjunction to push into Scan: {input:?}");
        };
        assert_eq!(scan.predicates.len(), 1);
        assert!(matches!(scan.predicates[0], Expr::Binary { op: BinaryOp::Or, .. }));
    }
}

fn rewrite_selected_mark(query: &Arc<Relation>, input: &Arc<Relation>, ids: &mut Ids) -> Result<Rewrite> {
    if rules::selects_applied_mark(query, input) { selected_apply(query, ids) }
    else { Ok(or_same(query, rules::select_mark(query)?)) }
}

fn push_to_input(query: &Arc<Relation>, input: &Arc<Relation>) -> Result<Option<Rewrite>> {
    match input.node() {
        RelationNode::Project { .. } | RelationNode::Rename { .. } | RelationNode::Extend { .. } => below_projection(query),
        RelationNode::Join { left, right, .. } => below_join(query, left, right),
        RelationNode::Scan(_) => rules::select_in_scan(query),
        _ => push_to_collection(query, input),
    }
}

fn push_to_collection(query: &Arc<Relation>, input: &Arc<Relation>) -> Result<Option<Rewrite>> {
    match input.node() {
        RelationNode::Unnest { .. } => select_beneath(rules::select_below_unnest(query)?),
        RelationNode::Mark { .. } => select_beneath(rules::select_membership(query)?),
        _ => Ok(None),
    }
}

fn fuse_child(plan: &Arc<Relation>) -> Result<Option<Rewrite>> {
    match plan.children().as_slice() {
        [bounded] => stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || fused(bounded)),
        _ => Ok(None),
    }
}

fn linked_origin(relation: &Relation, id: ColumnId) -> Option<(&QualifiedTable, &str)> {
    match relation.node() {
        RelationNode::Join { left, right, .. } =>
            column_origin(step::origin_input(left.schema().get(id).is_some(), left, right), id),
        RelationNode::Let { body, .. } => column_origin(body, id),
        RelationNode::Reference { binding } => column_origin(&binding.relation, id),
        _ => None,
    }
}

fn flatten_conditions(condition: &Option<Expr>, conditions: &mut Vec<Expr>) {
    let mut remaining: Vec<_> = condition.iter().cloned().collect();
    while let Some(expression) = remaining.pop() {
        match expression {
            Expr::Binary { op: BinaryOp::And, left, right } => {
                let (first, second) = step::condition_push(*left, *right);
                remaining.extend([first, second]);
            }
            other => conditions.push(other),
        }
    }
}

fn restore_order<T: JoinTree>(relation: T, reordered: T) -> Result<T> {
    if reordered.logical().schema().fields().iter().map(|field| field.id).eq(relation.logical().schema().fields().iter().map(|field| field.id)) { return Ok(reordered); }
    let expressions = relation.logical().schema().fields().iter().map(|field| NamedExpr { field: field.clone(), expr: field.expression() }).collect();
    Ok(T::build(Arc::clone(reordered.logical()).project(expressions)?, vec![reordered], None))
}

fn connect_group<T: JoinTree>(
    mut plan: JoinInput<T>, remaining: &mut std::collections::VecDeque<JoinInput<T>>,
    conditions: &mut Vec<Condition>, classes: Option<&EqualityClasses>, statistics: &mut Option<&mut dyn TableStatistics>,
) -> Result<JoinInput<T>> {
    let mut planned = plan.plan.logical().schema().ids();
    loop {
        let Some(chosen) = connection(&plan, &planned, remaining, conditions, classes, statistics)? else { break; };
        let Some(candidate) = remaining.remove(chosen.index) else { break; };
        planned.extend(candidate.plan.logical().schema().fields().iter().map(|field| field.id));
        let (used, kept): (Vec<_>, Vec<_>) = std::mem::take(conditions).into_iter().partition(|(columns, _)| step::consume_condition(columns.is_empty(), columns.is_subset(&planned)));
        *conditions = kept;
        let condition = chosen.implied.into_iter().chain(used.into_iter().map(|(_, condition)| condition)).reduce(|first, second| Expr::binary(BinaryOp::And, first, second));
        plan = plan.join(candidate, JoinKind::Inner, condition, chosen.rows, statistics)?;
    }
    Ok(plan)
}

fn finish_groups<T: JoinTree>(
    crossed: Option<JoinInput<T>>, last: JoinInput<T>, condition: Option<Expr>, statistics: &mut Option<&mut dyn TableStatistics>,
) -> Result<T> {
    use step::JoinFinish;
    Ok(match step::finish_join(crossed, condition) {
        JoinFinish::Inner(left, test) => left.join(last, JoinKind::Inner, Some(test), None, statistics)?.plan,
        JoinFinish::Cross(left) => left.join(last, JoinKind::Cross, None, None, statistics)?.plan,
        JoinFinish::Filter(test) => T::build(Arc::clone(last.plan.logical()).filter(test)?, vec![last.plan], None),
        JoinFinish::Done => last.plan,
    })
}

fn ranked_inputs<T: JoinTree>(
    leaves: Vec<T>, conditions: &[Expr], statistics: &mut dyn TableStatistics,
) -> Result<Option<Vec<JoinInput<T>>>> {
    if leaves.iter().any(|leaf| has_volatile_input(leaf.logical())) { return Ok(None); }
    let inputs = leaves.into_iter().map(|plan| {
        let rows = estimated_rows(plan.logical(), statistics)?;
        Ok(JoinInput { plan, rows })
    }).collect::<Result<Vec<_>>>()?;
    let mut chosen = choose_inputs(inputs, conditions);
    if let Some(selected) = &mut chosen { selected.sort_by_key(JoinInput::rank); }
    Ok(chosen)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn optimizer_preserves_priority_and_residual_join_tests() {
    assert_eq!(step::prefer_rewrite(Some(1), || Err(2)), Ok(Some(1)));
    assert!(matches!(step::finish_join(None::<u8>, Some(3)), step::JoinFinish::Filter(3)));
    assert!(matches!(step::input_plan(2, None::<u8>), step::InputPlan::Skip));
    assert!(matches!(step::input_plan(3, None::<u8>), step::InputPlan::Unranked));
}
