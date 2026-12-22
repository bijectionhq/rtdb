use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};
use crate::{AggregateFunction, BinaryOp, ColumnId, Expr, JoinBuildReason, JoinKind, JoinPlanEvidence, NamedExpr, QualifiedTable, Relation, RelationNode, Schema, WindowFunction};
use rtdb_value::{logical::{LogicalType, ScalarType}, error::Result, value::Value};

use crate::{Ids, PhysicalNode, Scan, ScanPath, decorrelate, with_children};
use crate::join_push::{self, Preserved};

pub fn prepare(relation: Arc<Relation>, decorrelates: bool) -> Result<Arc<Relation>> {
    let mut ids = Ids::after(&relation)?;
    let mut relation = if decorrelates {
        decorrelate(rewrite_finite_identity_membership(relation)?, &mut ids)?
    } else {
        relation
    };
    const MAX_PASSES: usize = 6;
    for _ in 0..MAX_PASSES {
        let next = prepare_with(Arc::clone(&relation), &mut ids)?;
        if Arc::ptr_eq(&relation, &next) || stacker::maybe_grow(512 * 1024, 16 * 1024 * 1024, || relation == next) {
            return Ok(next);
        }
        relation = next;
    }
    Ok(relation)
}

/// The row counts of the tables a plan scans, and the distinct values of their columns, which order its joins.
pub fn prepare_with_statistics(
    relation: Arc<Relation>, decorrelates: bool, statistics: &mut dyn TableStatistics,
    scan_path: impl Fn(&Scan) -> ScanPath,
) -> Result<Arc<PhysicalNode>> {
    order_joins(prepare(relation, decorrelates)?, statistics, &scan_path, true)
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
        RelationNode::Scan(scan) => scan.columns.iter().find(|field| field.id == id).map(|field| (&scan.table.name, field.name.as_str())),
        RelationNode::Project { input, expressions } | RelationNode::Rename { input, expressions, .. } => {
            let named = expressions.iter().find(|named| named.field.id == id)?;
            let Expr::Column { id: inner, .. } = &named.expr else { return None };
            column_origin(input, *inner)
        }
        RelationNode::Extend { input, .. } | RelationNode::Filter { input, .. } | RelationNode::Sort { input, .. }
        | RelationNode::SortLimit { input, .. } | RelationNode::Limit { input, .. } | RelationNode::Distinct { input }
        | RelationNode::Ordinality { input, .. } | RelationNode::Window { input, .. } =>
            input.schema().get(id).and_then(|_| column_origin(input, id)),
        RelationNode::Join { left, right, .. } =>
            if left.schema().get(id).is_some() { column_origin(left, id) } else { column_origin(right, id) },
        RelationNode::Let { body, .. } => column_origin(body, id),
        RelationNode::Reference { binding } => column_origin(&binding.relation, id),
        _ => None,
    })
}

/// The distinct values of column `id` of `relation`, where it is a scanned column with a sketch.
fn column_distinct(relation: &Relation, id: ColumnId, statistics: &mut dyn TableStatistics) -> Result<Option<u64>> {
    match column_origin(relation, id) {
        Some((table, column)) => {
            let distinct = statistics.distinct_values(table, column)?;
            Ok(distinct.filter(|_| !rtdb_effects::buggify!("plan::missing_distinct_estimate")))
        }
        None => Ok(None),
    }
}

fn estimated_rows(relation: &Relation, statistics: &mut dyn TableStatistics) -> Result<Option<u64>> {
    stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || match relation.node() {
        RelationNode::Scan(scan) => {
            let table = statistics.row_count(&scan.table.name)?
                .filter(|_| !rtdb_effects::buggify!("plan::missing_row_estimate"));
            let mut rows = table;
            for predicate in &scan.predicates {
                rows = smaller_estimate(rows, filtered_rows(table, predicate, &mut |id| column_distinct(relation, id, statistics))?);
            }
            Ok(if scan.access.points().is_some_and(BTreeSet::is_empty) { Some(0) } else { rows })
        }
        RelationNode::Values { rows } => Ok(Some(rows.len() as u64)),
        RelationNode::LiteralPages { pages } =>
            Ok(Some(pages.iter().fold(0u64, |total, page| total.saturating_add(page.len() as u64)))),
        RelationNode::ArrowLiteralPages { pages } =>
            Ok(Some(pages.pages().iter().fold(0u64, |total, page| total.saturating_add(page.as_record_batch().num_rows() as u64)))),
        RelationNode::Project { input, .. } | RelationNode::Extend { input, .. } | RelationNode::Rename { input, .. }
        | RelationNode::Sort { input, .. } | RelationNode::Ordinality { input, .. } | RelationNode::Window { input, .. }
        | RelationNode::Distinct { input } => estimated_rows(input, statistics),
        RelationNode::Filter { input, predicate } => {
            let rows = estimated_rows(input, statistics)?;
            filtered_rows(rows, predicate, &mut |id| column_distinct(input, id, statistics))
        }
        RelationNode::Limit { input, fetch, .. } | RelationNode::SortLimit { input, fetch, .. } =>
            Ok(smaller_estimate(estimated_rows(input, statistics)?, literal_fetch(fetch.as_ref()))),
        RelationNode::Aggregate { groups, .. } if groups.is_empty() => Ok(Some(1)),
        RelationNode::Aggregate { input, groups, .. } => {
            let rows = estimated_rows(input, statistics)?;
            let mut groups_at_most = Some(1u64);
            for group in groups {
                let values = match &group.expr {
                    Expr::Column { id, .. } => column_distinct(input, *id, statistics)?,
                    _ => None,
                };
                groups_at_most = groups_at_most.zip(values).map(|(product, values)| product.saturating_mul(values));
            }
            Ok(smaller_estimate(rows, groups_at_most))
        }
        RelationNode::Join { left, right, kind: JoinKind::Inner | JoinKind::Cross, condition } => {
            let left_rows = estimated_rows(left, statistics)?;
            let right_rows = estimated_rows(right, statistics)?;
            let equijoin = condition.as_ref().is_some_and(|expr| direct_equijoin(expr, left.schema(), right.schema()));
            let key_values = match condition.as_ref().and_then(direct_join_columns) {
                Some((a, b)) if equijoin => {
                    let (left_key, right_key) = if left.schema().get(a).is_some() { (a, b) } else { (b, a) };
                    let left_values = column_distinct(left, left_key, statistics)?;
                    let right_values = column_distinct(right, right_key, statistics)?;
                    left_values.max(right_values)
                }
                _ => None,
            };
            Ok(literal_equijoin_rows(left, right, condition.as_ref())
                .or_else(|| joined_rows(left_rows, right_rows, equijoin, key_values)))
        }
        RelationNode::Let { body, .. } => estimated_rows(body, statistics),
        RelationNode::Reference { binding } => estimated_rows(&binding.relation, statistics),
        _ => Ok(None),
    })
}

fn literal_fetch(fetch: Option<&Expr>) -> Option<u64> {
    let Expr::Literal(value) = fetch? else { return None };
    u64::try_from(i64::try_from(rtdb_value::numeric_list::NumericCell::from_value(value)?.integer()?).ok()?).ok()
}

fn smaller_estimate(first: Option<u64>, second: Option<u64>) -> Option<u64> {
    match (first, second) {
        (Some(first), Some(second)) => Some(first.min(second)),
        (Some(rows), None) | (None, Some(rows)) => Some(rows),
        (None, None) => None,
    }
}

/// `rows` filtered by `predicate`: an equality with a constant keeps a row per one of the column's `distinct` values,
/// where its sketch gives them. A conjunction is discounted by its strongest term.
fn filtered_rows(rows: Option<u64>, predicate: &Expr, distinct: &mut dyn FnMut(ColumnId) -> Result<Option<u64>>) -> Result<Option<u64>> {
    stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || match predicate {
        Expr::Literal(Value::Bool(false) | Value::Null) => Ok(Some(0)),
        Expr::Binary { op: BinaryOp::And, left, right } =>
            Ok(smaller_estimate(filtered_rows(rows, left, distinct)?, filtered_rows(rows, right, distinct)?)),
        Expr::Binary { op, left, right } if column_constant(left, right) || column_constant(right, left) => {
            let column = match (left.as_ref(), right.as_ref()) {
                (Expr::Column { id, .. }, _) | (_, Expr::Column { id, .. }) => Some(*id),
                _ => None,
            };
            let divisor = match op {
                BinaryOp::Eq => match column { Some(id) => distinct(id)?.unwrap_or(4), None => 4 },
                BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq => 2,
                _ => 1,
            };
            Ok(rows.map(|rows| rows.div_ceil(divisor.max(1))))
        }
        _ => Ok(rows),
    })
}

fn column_constant(column: &Expr, constant: &Expr) -> bool {
    matches!(column, Expr::Column { .. }) && matches!(constant, Expr::Literal(_) | Expr::Parameter { .. })
}

fn direct_equijoin(condition: &Expr, left: &Schema, right: &Schema) -> bool {
    stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || match condition {
        Expr::Binary { op: BinaryOp::And, left: first, right: second } =>
            direct_equijoin(first, left, right) && direct_equijoin(second, left, right),
        _ => direct_join_columns(condition).is_some_and(|(a, b)| {
            (left.get(a).is_some() && right.get(b).is_some()) || (left.get(b).is_some() && right.get(a).is_some())
        }),
    })
}

fn direct_join_columns(condition: &Expr) -> Option<(ColumnId, ColumnId)> {
    let Expr::Binary { op: BinaryOp::Eq, left, right } = condition else { return None };
    let (Expr::Column { id: a, data_type: a_type }, Expr::Column { id: b, data_type: b_type }) =
        (left.as_ref(), right.as_ref()) else { return None };
    (direct_join_key(a_type) && direct_join_key(b_type)).then_some((*a, *b))
}

fn direct_join_key(data_type: &LogicalType) -> bool {
    let ty = match data_type {
        LogicalType::Maybe(inner) => inner.as_ref(),
        ty => ty,
    };
    matches!(ty, LogicalType::Null | LogicalType::Scalar(ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64
        | ScalarType::F32 | ScalarType::F64 | ScalarType::Bool | ScalarType::Utf8 | ScalarType::Uuid))
}

/// An equality join of inputs whose key has `key_values` distinct values, the larger side's, matches each row of one
/// input with `rows / key_values` of the other; without a sketch of either key it holds the larger input's rows.
fn joined_rows(left: Option<u64>, right: Option<u64>, equijoin: bool, key_values: Option<u64>) -> Option<u64> {
    match (left, right) {
        (Some(0), _) | (_, Some(0)) => Some(0),
        (Some(left), Some(right)) if equijoin => Some(match key_values {
            Some(values) => left.saturating_mul(right).div_ceil(values.max(1)),
            None => left.max(right),
        }),
        (Some(left), Some(right)) => Some(left.saturating_mul(right)),
        _ => None,
    }
}

fn literal_equijoin_rows(left: &Relation, right: &Relation, condition: Option<&Expr>) -> Option<u64> {
    let (a, b) = direct_join_columns(condition?)?;
    let (left_key, right_key) = if left.schema().get(a).is_some() { (a, b) } else { (b, a) };
    let (left_rows, left_column) = literal_i64_keys(left, left_key)?;
    let (right_rows, right_column) = literal_i64_keys(right, right_key)?;
    let mut matches = 0;
    for row in left_rows {
        if let Expr::Literal(Value::I64(key)) = &row[left_column] {
            matches += right_rows.iter().filter(|row|
                matches!(&row[right_column], Expr::Literal(Value::I64(other)) if other == key)).count() as u64;
        }
    }
    Some(matches)
}

fn literal_i64_keys(mut relation: &Relation, mut key: ColumnId) -> Option<(&[Vec<Expr>], usize)> {
    const MAX_LITERAL_ROWS: usize = 16;

    loop {
        let field = relation.schema().get(key)?;
        let ty = match &field.data_type {
            LogicalType::Maybe(inner) => inner.as_ref(),
            ty => ty,
        };
        if *ty != LogicalType::Scalar(ScalarType::I64) { return None; }
        match relation.node() {
            RelationNode::Project { input, expressions } | RelationNode::Rename { input, expressions, .. } => {
                let named = expressions.iter().find(|named| named.field.id == key)?;
                let Expr::Column { id, data_type } = &named.expr else { return None; };
                if *data_type != field.data_type || input.schema().get(*id)?.data_type != *data_type { return None; }
                key = *id;
                relation = input;
            }
            RelationNode::Values { rows } if rows.len() <= MAX_LITERAL_ROWS => {
                let column = relation.schema().fields().iter().position(|field| field.id == key)?;
                return rows.iter().all(|row|
                    matches!(row.get(column), Some(Expr::Literal(Value::I64(_) | Value::Null))))
                    .then_some((rows.as_slice(), column));
            }
            _ => return None,
        }
    }
}

/// Reorders each run of inner joins in the plan, dependent plans included, by its inputs' estimated rows.
fn order_joins(
    relation: Arc<Relation>, statistics: &mut dyn TableStatistics, scan_path: &impl Fn(&Scan) -> ScanPath,
    outermost: bool,
) -> Result<Arc<PhysicalNode>> {
    stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || {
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
        if run && outermost { reorder_by(physical, Some(statistics)) } else { Ok(physical) }
    })
}

fn prepare_with(relation: Arc<Relation>, ids: &mut Ids) -> Result<Arc<Relation>> {
    let required = relation.schema().ids();
    prune(relation, &required, ids)
}

fn prune(relation: Arc<Relation>, required: &BTreeSet<ColumnId>, ids: &mut Ids) -> Result<Arc<Relation>> {
    stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || prune_at(relation, required, ids))
}

fn prune_at(relation: Arc<Relation>, required: &BTreeSet<ColumnId>, ids: &mut Ids) -> Result<Arc<Relation>> {
    match relation.node() {
        RelationNode::Project { input, expressions } | RelationNode::Rename { input, expressions, .. } => {
            let all_kept = expressions.iter().all(|named| required.contains(&named.field.id));
            let mut columns = BTreeSet::new();
            for named in expressions {
                if all_kept || required.contains(&named.field.id) {
                    named.expr.visit(&mut |expr| match expr {
                        Expr::Column { id, .. } => { columns.insert(*id); }
                        Expr::RowCopy(fields) => columns.extend(fields.iter().map(|field| field.id)),
                        _ => {}
                    });
                }
            }
            let new_input = prune(Arc::clone(input), &columns, ids)?;
            if all_kept && Arc::ptr_eq(&new_input, input) {
                match relation.node() {
                    RelationNode::Rename { .. } => return Ok(relation),
                    RelationNode::Project { .. } if superseded(expressions, &new_input).is_none() => return Ok(relation),
                    _ => {}
                }
            }
            let expressions = if all_kept {
                expressions.clone()
            } else {
                expressions.iter().filter(|named| required.contains(&named.field.id)).cloned().collect::<Vec<_>>()
            };
            let schema = if all_kept {
                relation.schema().clone()
            } else {
                Schema::new(expressions.iter().map(|named| named.field.clone()).collect())?
            };
            let node = match relation.node() {
                RelationNode::Rename { prefix, .. } => RelationNode::Rename { input: new_input, prefix: prefix.clone(), expressions },
                _ => match superseded(&expressions, &new_input) {
                    Some((input, expressions)) => RelationNode::Project { input, expressions },
                    None => RelationNode::Project { input: new_input, expressions },
                },
            };
            Ok(Arc::new(Relation::new(schema, node)?))
        }
        RelationNode::Extend { input, expressions } => {
            let mut columns = required.clone();
            for named in expressions {
                named.expr.visit(&mut |expr| match expr {
                    Expr::Column { id, .. } => { columns.insert(*id); }
                    Expr::RowCopy(fields) => columns.extend(fields.iter().map(|field| field.id)),
                    _ => {}
                });
            }
            let new_input = prune(Arc::clone(input), &columns, ids)?;
            if Arc::ptr_eq(&new_input, input) {
                return Ok(relation);
            }
            Ok(Arc::new(new_input.extend(expressions.clone())?))
        }
        RelationNode::Filter { input, predicate } => {
            let mut columns = required.clone();
            predicate.visit(&mut |expr| match expr {
                Expr::Column { id, .. } => { columns.insert(*id); }
                Expr::RowCopy(fields) => columns.extend(fields.iter().map(|field| field.id)),
                _ => {}
            });
            let input = prune(Arc::clone(input), &columns, ids)?;
            select(input, predicate.clone())
        }
        RelationNode::Scan(scan) => {
            let mut columns = required.clone();
            for predicate in &scan.predicates {
                predicate.visit(&mut |expr| match expr {
                    Expr::Column { id, .. } => { columns.insert(*id); }
                    Expr::RowCopy(fields) => columns.extend(fields.iter().map(|field| field.id)),
                    _ => {}
                });
            }
            if scan.columns.iter().all(|field| columns.contains(&field.id))
                && scan.nullness.iter().all(|id| columns.contains(id))
            {
                return Ok(relation);
            }
            let mut scan = scan.clone();
            scan.columns.retain(|field| columns.contains(&field.id));
            scan.nullness.retain(|id| columns.contains(id));
            Ok(Arc::new(Relation::scan(scan)?))
        }
        // An opened VALUES table evaluates every cell, including fields discarded by a parent projection.
        RelationNode::Values { .. } | RelationNode::LiteralPages { .. } | RelationNode::ArrowLiteralPages { .. } => Ok(relation),
        RelationNode::Limit { input, offset, fetch } => {
            let child = prune(Arc::clone(input), required, ids)?;
            bounds(child, offset, fetch)
        }
        RelationNode::Sort { input, order_by } => {
            let mut columns = required.clone(); for order in order_by { columns.extend(order.expr.referenced_columns()); }
            let input = prune(Arc::clone(input), &columns, ids)?;
            Ok(Arc::new(Relation::new(input.schema().clone(), RelationNode::SortLimit { input, order_by: order_by.clone(), offset: None, fetch: None })?))
        }
        RelationNode::SortLimit { input, order_by, offset, fetch } => {
            let mut columns = required.clone(); for order in order_by { columns.extend(order.expr.referenced_columns()); }
            let input = prune(Arc::clone(input), &columns, ids)?;
            Ok(Arc::new(Relation::new(input.schema().clone(), RelationNode::SortLimit { input, order_by: order_by.clone(), offset: offset.clone(), fetch: fetch.clone() })?))
        }
        RelationNode::Distinct { input } => {
            let input = prepare_with(Arc::clone(input), ids)?;
            Ok(Arc::new(Relation::new(input.schema().clone(), RelationNode::Distinct { input })?))
        }
        RelationNode::Let { binding, body } => {
            let body = prune(Arc::clone(body), required, ids)?;
            Ok(Arc::new(Relation::new(body.schema().clone(), RelationNode::Let { binding: Arc::clone(binding), body })?))
        }
        RelationNode::Join { .. } => join_tree(&relation, required, true, ids),
        RelationNode::Mark { input, dependent, arguments, condition, comparison, output } => {
            let input = prepare_with(Arc::clone(input), ids)?; let dependent = prepare_with(Arc::clone(dependent), ids)?;
            Ok(Arc::new(Relation::new(relation.schema().clone(), RelationNode::Mark { input, dependent, arguments: arguments.clone(), condition: condition.clone(), comparison: comparison.clone(), output: output.clone() })?))
        }
        RelationNode::Apply { input, dependent, arguments, kind, output } => {
            let input = prepare_with(Arc::clone(input), ids)?; let dependent = prepare_with(Arc::clone(dependent), ids)?;
            Ok(Arc::new(Relation::new(relation.schema().clone(), RelationNode::Apply { input, dependent, arguments: arguments.clone(), kind: *kind, output: output.clone() })?))
        }
        RelationNode::Aggregate { input, groups, aggregates } => {
            let mut columns: BTreeSet<ColumnId> = groups.iter().flat_map(|group| group.expr.referenced_columns()).collect();
            let mut required_values = columns.clone();
            let mut required_nullness = BTreeSet::new();
            for aggregate in aggregates {
                columns.extend(aggregate.argument.iter().chain(&aggregate.filter).flat_map(Expr::referenced_columns));
                columns.extend(aggregate.order_by.iter().flat_map(|order| order.expr.referenced_columns()));
                if aggregate.function == AggregateFunction::Count && !aggregate.distinct
                    && let Some(Expr::Column { id, .. }) = &aggregate.argument
                {
                    required_nullness.insert(*id);
                } else {
                    required_values.extend(aggregate.argument.iter().flat_map(Expr::referenced_columns));
                }
                required_values.extend(aggregate.filter.iter().flat_map(Expr::referenced_columns));
                required_values.extend(aggregate.order_by.iter().flat_map(|order| order.expr.referenced_columns()));
            }
            let input = prune(Arc::clone(input), &columns, ids)?;
            required_nullness.retain(|id| !required_values.contains(id));
            let (input, lowered) = scan_nullness(input, &required_nullness)?;
            let mut aggregates = aggregates.clone();
            for aggregate in &mut aggregates {
                if let Some(Expr::Column { id, data_type }) = &mut aggregate.argument && lowered.contains(id) {
                    *data_type = nullness_type();
                }
            }
            Ok(Arc::new(Relation::new(relation.schema().clone(), RelationNode::Aggregate { input, groups: groups.clone(), aggregates })?))
        }
        RelationNode::Window { input, partition_by, order_by, expressions } => {
            let mut columns = required.clone();
            columns.extend(partition_by);
            columns.extend(order_by.iter().flat_map(|order| order.expr.referenced_columns()));
            columns.extend(expressions.iter().filter_map(|expression| match expression.function {
                WindowFunction::Lead { column, .. } | WindowFunction::Lag { column, .. } => Some(column),
                WindowFunction::RowNumber => None,
            }));
            let input = prune(Arc::clone(input), &columns, ids)?;
            let schema = Schema::new(input.schema().fields().iter().cloned().chain(expressions.iter().map(|expression| expression.field.clone())).collect())?;
            Ok(Arc::new(Relation::new(schema, RelationNode::Window { input, partition_by: partition_by.clone(), order_by: order_by.clone(), expressions: expressions.clone() })?))
        }
        RelationNode::Set { left, right, operator, all } => {
            let left = prepare_with(Arc::clone(left), ids)?; let right = prepare_with(Arc::clone(right), ids)?;
            Ok(Arc::new(Relation::new(relation.schema().clone(), RelationNode::Set { left, right, operator: *operator, all: *all })?))
        }
        RelationNode::Ordinality { input, field, scope } => {
            let input = prepare_with(Arc::clone(input), ids)?;
            Ok(Arc::new(input.with_ordinality(field.clone(), *scope)?))
        }
        RelationNode::Unnest { input, expr, element, ordinality, outer } => {
            let mut columns = required.clone();
            columns.extend(expr.referenced_columns());
            let input = prune(Arc::clone(input), &columns, ids)?;
            let schema = Schema::new(input.schema().fields().iter().cloned().chain([element.clone()]).chain(ordinality.iter().cloned()).collect())?;
            Ok(Arc::new(Relation::new(schema, RelationNode::Unnest { input, expr: expr.clone(), element: element.clone(), ordinality: ordinality.clone(), outer: *outer })?))
        }
        RelationNode::PatchGaps { .. } | RelationNode::Effect { .. } | RelationNode::Reference { .. } | RelationNode::List { .. } | RelationNode::ColumnTable { .. } => Ok(relation),
    }
}

fn nullness_type() -> LogicalType { LogicalType::Scalar(ScalarType::Bool).maybe() }

fn scan_nullness(input: Arc<Relation>, required: &BTreeSet<ColumnId>) -> Result<(Arc<Relation>, BTreeSet<ColumnId>)> {
    if required.is_empty() { return Ok((input, BTreeSet::new())); }
    stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || scan_nullness_at(input, required))
}

fn scan_nullness_at(input: Arc<Relation>, required: &BTreeSet<ColumnId>) -> Result<(Arc<Relation>, BTreeSet<ColumnId>)> {
    match input.node() {
        RelationNode::Scan(scan) if scan.access.is_plain() => {
            let mut scan = scan.clone();
            let predicate_values: BTreeSet<_> = scan.predicates.iter().flat_map(Expr::referenced_columns).collect();
            let mut lowered = BTreeSet::new();
            for field in &mut scan.columns {
                if required.contains(&field.id)
                    && !predicate_values.contains(&field.id)
                    && scan.table.columns.contains_key(&field.name)
                    && !field.name.starts_with('_')
                    && field.name != "user_metadata"
                {
                    field.data_type = nullness_type();
                    lowered.insert(field.id);
                    scan.nullness.insert(field.id);
                }
            }
            Ok((Arc::new(Relation::scan(scan)?), lowered))
        }
        RelationNode::Filter { input, predicate } => {
            let retained = required.difference(&predicate.referenced_columns()).copied().collect();
            let (input, lowered) = scan_nullness(Arc::clone(input), &retained)?;
            Ok((Arc::new(input.filter(predicate.clone())?), lowered))
        }
        RelationNode::Project { input: child, expressions } | RelationNode::Rename { input: child, expressions, .. } => {
            let mut sources = BTreeSet::new();
            let mut values = BTreeSet::new();
            for expression in expressions {
                if required.contains(&expression.field.id) && let Expr::Column { id, .. } = expression.expr {
                    sources.insert(id);
                } else {
                    values.extend(expression.expr.referenced_columns());
                }
            }
            sources.retain(|id| !values.contains(id));
            let (child, lowered_sources) = scan_nullness(Arc::clone(child), &sources)?;
            if lowered_sources.is_empty() { return Ok((input, BTreeSet::new())); }
            let mut lowered = BTreeSet::new();
            let mut expressions = expressions.clone();
            for expression in &mut expressions {
                if let Expr::Column { id, data_type } = &mut expression.expr && lowered_sources.contains(id) {
                    expression.field.data_type = nullness_type();
                    *data_type = expression.field.data_type.clone();
                    lowered.insert(expression.field.id);
                }
            }
            let schema = Schema::new(expressions.iter().map(|expression| expression.field.clone()).collect())?;
            let node = match input.node() {
                RelationNode::Rename { prefix, .. } => RelationNode::Rename { input: child, prefix: prefix.clone(), expressions },
                _ => RelationNode::Project { input: child, expressions },
            };
            Ok((Arc::new(Relation::new(schema, node)?), lowered))
        }
        _ => Ok((input, BTreeSet::new())),
    }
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

/// Selects over a scan's selection by extending its conjunction, as the reference merges selections around a scan.
/// Elsewhere the selections stay stacked, so the lower one drops its rows before the upper one evaluates them.
fn filter(input: Arc<Relation>, predicate: Expr) -> Result<Arc<Relation>> {
    match input.node() {
        RelationNode::Filter { input: child, predicate: existing } if matches!(child.node(), RelationNode::Scan(_)) =>
            Ok(Arc::new(Arc::clone(child).filter(Expr::binary(BinaryOp::And, existing.clone(), predicate))?)),
        _ => Ok(Arc::new(input.filter(predicate)?)),
    }
}

// A finite identity selection can become a single scan predicate before generic decorrelation
// turns its Mark into a semi join.
fn rewrite_finite_identity_membership(relation: Arc<Relation>) -> Result<Arc<Relation>> {
    stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || {
        let relation = with_children(&relation, |child| rewrite_finite_identity_membership(Arc::clone(child)))?;
        if let RelationNode::Filter { input, predicate } = relation.node()
            && let Some(rewritten) = finite_identity_selection(input, predicate)?
        {
            return Ok(rewritten);
        }
        Ok(relation)
    })
}

fn finite_identity_selection(input: &Relation, predicate: &Expr) -> Result<Option<Arc<Relation>>> {
    let RelationNode::Mark { input, dependent, arguments, condition: None, comparison, output } = input.node()
        else { return Ok(None); };
    if !arguments.is_empty() || !matches!(predicate, Expr::Column { id, .. } if *id == output.id) {
        return Ok(None);
    }
    let Some(disjunction) = id_in_mark_disjunction(input, dependent, comparison) else { return Ok(None); };
    let filtered = select(Arc::clone(input), disjunction)?;
    Ok(Some(Arc::new(filtered.extend(vec![NamedExpr { field: output.clone(), expr: Expr::Literal(Value::Bool(true)) }])?)))
}

fn selection_order(predicate: &Expr) -> (usize, usize) {
    let mut nodes = 0;
    predicate.visit(&mut |_| nodes += 1);
    (predicate.referenced_columns().len(), nodes)
}

fn select(input: Arc<Relation>, predicate: Expr) -> Result<Arc<Relation>> {
    stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || select_at(input, predicate))
}

fn select_at(input: Arc<Relation>, predicate: Expr) -> Result<Arc<Relation>> {
    if predicate.volatility().is_volatile() {
        return Ok(Arc::new(input.filter(predicate)?));
    }
    if let Expr::Literal(value) = &predicate {
        match value {
            Value::Bool(true) => return Ok(input),
            Value::Bool(false) | Value::Null
                if matches!(input.node(), RelationNode::Values { rows }
                    if rows.iter().flatten().all(|cell| matches!(cell, Expr::Literal(_)))) =>
            {
                return Ok(Arc::new(Relation::empty(input.schema().clone())));
            }
            _ => {}
        }
    }
    if matches!(predicate, Expr::Binary { op: BinaryOp::And, .. }) {
        let mut conjuncts = conjuncts(predicate);
        let implied = equality_constants(&conjuncts, input.schema());
        conjuncts.extend(implied);
        conjuncts.sort_by_cached_key(selection_order);
        return conjuncts.into_iter().try_fold(input, select);
    }
    let columns = predicate.referenced_columns();
    if columns.is_empty() {
        return filter(input, predicate);
    }
    match input.node() {
        RelationNode::Project { input: child, expressions }
        | RelationNode::Rename { input: child, expressions, .. }
        | RelationNode::Extend { input: child, expressions }
            if expressions.iter().all(NamedExpr::is_positional) => {
            // A sibling output can fail even when the predicate reads only copies.
            let retains_child_fields = matches!(input.node(), RelationNode::Extend { .. });
            let mut replacements = BTreeMap::new();
            for id in &columns {
                match expressions.iter().find(|named| named.field.id == *id) {
                    Some(crate::NamedExpr { expr: Expr::Column { id: source, data_type }, .. }) => {
                        replacements.insert(*id, (*source, data_type.clone()));
                    }
                    None if retains_child_fields && child.schema().get(*id).is_some() => {}
                    _ => return filter(input, predicate),
                }
            }
            let selected = select(Arc::clone(child), replace(predicate, &replacements))?;
            with_children(&input, |_| Ok(Arc::clone(&selected)))
        }
        RelationNode::Filter { predicate: existing, .. }
            if existing.volatility().is_volatile() || matches!(existing, Expr::Literal(Value::Bool(false))) =>
            Ok(Arc::new(input.filter(predicate)?)),
        RelationNode::Filter { predicate: existing, .. } if selection_order(existing) <= selection_order(&predicate) =>
            filter(input, predicate),
        RelationNode::Filter { input: child, predicate: existing } => filter(select(Arc::clone(child), predicate)?, existing.clone()),
        RelationNode::Join { left, right, kind, condition } => {
            if condition.as_ref().is_some_and(|expr| expr.volatility().is_volatile()) {
                return filter(input, predicate);
            }
            let within = |side: &Relation| columns.iter().all(|id| side.schema().get(*id).is_some());
            let (in_left, in_right) = (within(left), within(right));
            if (in_left || in_right) && *kind == JoinKind::Inner && constant_equality(&predicate).is_some()
                && let Some(condition) = condition
                && !has_volatile_input(&input)
            {
                let mut atoms = conjuncts(condition.clone());
                atoms.push(predicate.clone());
                let derived = equality_constants(&atoms, input.schema());
                let mut left = Arc::clone(left);
                let mut right = Arc::clone(right);
                for atom in std::iter::once(predicate).chain(derived) {
                    let Some((id, _)) = constant_equality(&atom) else { unreachable!() };
                    if left.schema().get(id).is_some() { left = select(left, atom)?; }
                    else if right.schema().get(id).is_some() { right = select(right, atom)?; }
                }
                return Ok(Arc::new(Relation::new(input.schema().clone(),
                    RelationNode::Join { left, right, kind: *kind, condition: Some(condition.clone()) })?));
            }
            // A selection on one side moves below the join when the join never extends that side with NULL.
            if in_left && join_push::pushes_into(preserved(*kind), true) {
                let left = select(Arc::clone(left), predicate)?;
                return Ok(Arc::new(Relation::new(input.schema().clone(), RelationNode::Join { left, right: Arc::clone(right), kind: *kind, condition: condition.clone() })?));
            }
            if in_right && join_push::pushes_into(preserved(*kind), false) {
                let right = select(Arc::clone(right), predicate)?;
                return Ok(Arc::new(Relation::new(input.schema().clone(), RelationNode::Join { left: Arc::clone(left), right, kind: *kind, condition: condition.clone() })?));
            }
            let spans = columns.iter().all(|id| left.schema().get(*id).is_some() || right.schema().get(*id).is_some());
            if spans && matches!(kind, JoinKind::Inner | JoinKind::Cross) {
                let condition = Some(match condition { Some(existing) => Expr::binary(BinaryOp::And, existing.clone(), predicate), None => predicate });
                return join(Arc::clone(left), Arc::clone(right), JoinKind::Inner, condition);
            }
            filter(input, predicate)
        }
        RelationNode::Unnest { input: child, expr, element, ordinality, outer }
            if columns.iter().all(|id| child.schema().get(*id).is_some()) => {
            let child = select(Arc::clone(child), predicate)?;
            let node = RelationNode::Unnest {
                input: child, expr: expr.clone(), element: element.clone(), ordinality: ordinality.clone(), outer: *outer,
            };
            Ok(Arc::new(Relation::new(input.schema().clone(), node)?))
        }
        RelationNode::Mark { .. } => match finite_identity_selection(&input, &predicate)? {
            Some(rewritten) => Ok(rewritten),
            None => filter(input, predicate),
        },
        RelationNode::Scan(scan) if columns.len() == 1 => {
            let mut scan = scan.clone();
            if let Some(existing) = scan.predicates.iter_mut().find(|existing| existing.referenced_columns() == columns) {
                if conjuncts(existing.clone()).contains(&predicate) { return Ok(input); }
                *existing = Expr::binary(BinaryOp::And, predicate, existing.clone());
            } else { scan.predicates.push(predicate); }
            scan.predicates.sort_by_key(|predicate| scan.columns.iter().position(|field| predicate.referenced_columns().contains(&field.id)));
            Ok(Arc::new(Relation::scan(scan)?))
        }
        _ => filter(input, predicate),
    }
}

/// The sides a join keeps whole. Semi, anti and single-row joins emit left rows, or left rows with one right row,
/// and never extend the left side with NULL.
fn preserved(kind: JoinKind) -> Preserved {
    match kind {
        JoinKind::Inner | JoinKind::Cross | JoinKind::Semi | JoinKind::Anti => Preserved::Neither,
        JoinKind::Left | JoinKind::Single => Preserved::Left,
        JoinKind::Right => Preserved::Right,
        JoinKind::Full => Preserved::Both,
    }
}

/// The sides whose rows the join emits even where its condition fails. An anti join emits exactly such left rows.
fn kept_whole(kind: JoinKind) -> Preserved {
    match kind {
        JoinKind::Anti => Preserved::Left,
        _ => preserved(kind),
    }
}

fn conjuncts(predicate: Expr) -> Vec<Expr> {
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

fn exact_equality_type(ty: &LogicalType) -> Option<ScalarType> {
    let ty = match ty { LogicalType::Maybe(inner) => inner, ty => ty };
    match ty {
        LogicalType::Scalar(ty @ (ScalarType::Bool | ScalarType::I8 | ScalarType::I16 | ScalarType::I32
            | ScalarType::I64 | ScalarType::Utf8 | ScalarType::Uuid)) => Some(ty.clone()),
        _ => None,
    }
}

fn constant_equality(expr: &Expr) -> Option<(ColumnId, &Expr)> {
    let Expr::Binary { op: BinaryOp::Eq, left, right } = expr else { return None; };
    let (column, constant) = if matches!(left.as_ref(), Expr::Column { .. }) {
        (left.as_ref(), right.as_ref())
    } else {
        (right.as_ref(), left.as_ref())
    };
    let Expr::Column { id, data_type } = column else { return None; };
    let ty = exact_equality_type(data_type)?;
    let constant_type = match constant {
        Expr::Literal(value) => exact_equality_type(&value.logical_type()),
        Expr::Parameter { data_type, .. } => exact_equality_type(data_type),
        _ => return None,
    };
    (constant_type == Some(ty)).then_some((*id, constant))
}

/// Classes of columns whose declared equality is transitive without a coercion.
struct EqualityClasses(BTreeMap<ColumnId, ColumnId>);

impl EqualityClasses {
    fn new<'a>(atoms: impl IntoIterator<Item = &'a Expr>, schema: &Schema) -> Self {
        fn root(parents: &mut BTreeMap<ColumnId, ColumnId>, id: ColumnId) -> ColumnId {
            let mut root = id;
            while let Some(&next) = parents.get(&root) { root = next; }
            let mut member = id;
            while let Some(&next) = parents.get(&member) {
                parents.insert(member, root);
                member = next;
            }
            root
        }

        let mut parents = BTreeMap::new();
        for atom in atoms {
            let Expr::Binary { op: BinaryOp::Eq, left, right } = atom else { continue; };
            let (Expr::Column { id: a, data_type: a_type }, Expr::Column { id: b, data_type: b_type }) =
                (left.as_ref(), right.as_ref()) else { continue; };
            if let Some(ty) = exact_equality_type(a_type)
                && exact_equality_type(b_type) == Some(ty)
                && schema.get(*a).is_some_and(|field| field.data_type == *a_type)
                && schema.get(*b).is_some_and(|field| field.data_type == *b_type)
            {
                let (a, b) = (root(&mut parents, *a), root(&mut parents, *b));
                if a != b { parents.insert(a.max(b), a.min(b)); }
            }
        }
        let classes = schema.fields().iter().filter_map(|field| {
            let representative = root(&mut parents, field.id);
            (representative != field.id).then_some((field.id, representative))
        }).collect();
        Self(classes)
    }

    fn representative(&self, id: ColumnId) -> ColumnId {
        self.0.get(&id).copied().unwrap_or(id)
    }

    fn connection(&self, left: &Schema, right: &Schema) -> Option<Expr> {
        if self.0.is_empty() { return None; }
        let classes: BTreeMap<_, _> = left.fields().iter().map(|field| (self.representative(field.id), field)).collect();
        right.fields().iter().find_map(|field| {
            let other = classes.get(&self.representative(field.id))?;
            Some(Expr::binary(BinaryOp::Eq, other.expression(), field.expression()))
        })
    }
}

fn equality_constants(atoms: &[Expr], schema: &Schema) -> Vec<Expr> {
    let classes = EqualityClasses::new(atoms, schema);
    if classes.0.is_empty() { return Vec::new(); }
    let mut members = BTreeMap::<ColumnId, Vec<_>>::new();
    for field in schema.fields() {
        members.entry(classes.representative(field.id)).or_default().push(field);
    }
    let mut derived = Vec::new();
    let known: Vec<_> = atoms.iter().filter_map(constant_equality).collect();
    for &(id, constant) in &known {
        if let Some(class) = members.get(&classes.representative(id)) {
            for field in class {
                if known.contains(&(field.id, constant)) { continue; }
                let predicate = Expr::binary(BinaryOp::Eq, field.expression(), constant.clone());
                if !derived.contains(&predicate) { derived.push(predicate); }
            }
        }
    }
    derived
}

/// Exact constraints already enforced by the inputs of an inner join.
fn input_equalities(relation: &Relation, known: &mut Vec<Expr>) {
    fn record(predicate: &Expr, known: &mut Vec<Expr>) {
        let mut pending = vec![predicate];
        while let Some(expr) = pending.pop() {
            if let Expr::Binary { op: BinaryOp::And, left, right } = expr {
                pending.extend([left.as_ref(), right.as_ref()]);
            } else if constant_equality(expr).is_some() && !known.contains(expr) {
                known.push(expr.clone());
            }
        }
    }

    let mut pending = vec![relation];
    while let Some(input) = pending.pop() {
        match input.node() {
            RelationNode::Scan(scan) => {
                for predicate in &scan.predicates { record(predicate, known); }
            }
            RelationNode::Filter { input, predicate } => {
                record(predicate, known);
                pending.push(input);
            }
            RelationNode::Join { kind: JoinKind::Inner | JoinKind::Cross, left, right, condition } => {
                if let Some(condition) = condition { record(condition, known); }
                pending.extend([left.as_ref(), right.as_ref()]);
            }
            _ => {}
        }
    }
}

fn reorderable_join(relation: &Relation) -> bool {
    matches!(relation.node(), RelationNode::Join { kind: JoinKind::Inner | JoinKind::Cross, condition, .. }
        if !condition.as_ref().is_some_and(|expr| expr.volatility().is_volatile()))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum IdDomain {
    Integer,
    String,
    Keyword,
    Uuid,
}

fn id_domain(data_type: &LogicalType) -> Option<IdDomain> {
    let inner = match data_type {
        LogicalType::Maybe(inner) => inner.as_ref(),
        other => other,
    };
    match inner {
        LogicalType::Scalar(ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64) => Some(IdDomain::Integer),
        LogicalType::Scalar(ScalarType::Utf8) => Some(IdDomain::String),
        LogicalType::Scalar(ScalarType::Keyword) => Some(IdDomain::Keyword),
        LogicalType::Scalar(ScalarType::Uuid) => Some(IdDomain::Uuid),
        _ => None,
    }
}

fn balanced_disjunction(clauses: &mut Vec<Expr>) -> Expr {
    fn build(clauses: &mut std::vec::Drain<'_, Expr>, count: usize) -> Expr {
        if count == 1 {
            return clauses.next().expect("count matches drained clauses");
        }
        let left = build(clauses, count / 2);
        Expr::binary(BinaryOp::Or, left, build(clauses, count - count / 2))
    }
    let count = clauses.len();
    build(&mut clauses.drain(..), count)
}

/// Planner strategy for `_id IN (...)` point access (Pass J §3.4, §3.6): rewrites a positive `Mark` filter over
/// a literal/parameter single-column `Values` list (within `SELECTION_LIMIT`) into a balanced equality disjunction
/// that pushes directly into `Scan` and `ScanKeys`.
fn id_in_mark_disjunction(child: &Relation, dependent: &Relation, comparison: &Expr) -> Option<Expr> {
    let RelationNode::Values { rows } = dependent.node() else { return None };
    if rows.is_empty() || rows.len() > crate::access::SELECTION_LIMIT {
        return None;
    }
    let [candidate_field] = dependent.schema().fields() else { return None };
    let Expr::Binary { op: BinaryOp::Eq, left, right } = comparison else { return None };
    let needle = match (left.as_ref(), right.as_ref()) {
        (Expr::Column { id: a, data_type: a_ty }, Expr::Column { id: b, .. }) if *b == candidate_field.id => {
            (*a, a_ty)
        }
        (Expr::Column { id: a, .. }, Expr::Column { id: b, data_type: b_ty }) if *a == candidate_field.id => {
            (*b, b_ty)
        }
        _ => return None,
    };
    let needle_id = needle.0;
    let needle_ty = needle.1;
    let is_id_column = child.schema().get(needle_id).is_some_and(|field| field.name == "_id")
        || matches!(
            child.node(),
            RelationNode::Extend { input: base, expressions }
                if expressions.iter().any(|named| {
                    named.field.id == needle_id
                        && matches!(named.expr, Expr::Column { id: src, .. } if base.schema().get(src).is_some_and(|field| field.name == "_id"))
                })
        );
    if !is_id_column {
        return None;
    }
    let domain = id_domain(needle_ty)?;
    let mut equalities = Vec::with_capacity(rows.len());
    for row in rows {
        let [value] = row.as_slice() else { return None };
        if !matches!(value, Expr::Literal(_) | Expr::Parameter { .. }) {
            return None;
        }
        if id_domain(&value.data_type()) != Some(domain) {
            return None;
        }
        equalities.push(Expr::binary(
            BinaryOp::Eq,
            Expr::column(needle_id, needle_ty.clone()),
            value.clone(),
        ));
    }
    Some(balanced_disjunction(&mut equalities))
}

/// Prunes a join's inputs to the columns its parent and condition read; the outermost of a run of inner and cross joins
/// then reorders that run, as the reference's mega-join does.
fn join_tree(relation: &Arc<Relation>, required: &BTreeSet<ColumnId>, outermost: bool, ids: &mut Ids) -> Result<Arc<Relation>> {
    let RelationNode::Join { left, right, kind, condition } = relation.node() else { return prune(Arc::clone(relation), required, ids) };
    let mut columns = required.clone();
    if let Some(condition) = condition { columns.extend(condition.referenced_columns()); }
    let mut side = |input: &Arc<Relation>| -> Result<Arc<Relation>> {
        let mut needed: BTreeSet<ColumnId> = input.schema().ids().intersection(&columns).copied().collect();
        if needed.is_empty() { needed.extend(input.schema().fields().first().map(|field| field.id)); }
        if reorderable_join(relation) && reorderable_join(input) { join_tree(input, &needed, false, ids) } else { prune(Arc::clone(input), &needed, ids) }
    };
    let joined = join(side(left)?, side(right)?, *kind, condition.clone())?;
    if outermost && reorderable_join(&joined) { reorder(joined) } else { Ok(joined) }
}

fn reorder(relation: Arc<Relation>) -> Result<Arc<Relation>> { reorder_by(relation, None) }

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
        PhysicalNode::with_inputs(Arc::new(relation), children, &|_| unreachable!("join ordering does not build scans"), evidence)
    }
}

struct JoinInput<T> { plan: T, rows: Option<u64> }

impl<T: JoinTree> JoinInput<T> {
    fn rank(&self) -> (bool, u64) {
        (self.rows.is_none(), self.rows.unwrap_or_default())
    }

    /// `statistics` is present where the run is ordered by estimates, and gives the join key's distinct values.
    fn join(self, other: Self, kind: JoinKind, condition: Option<Expr>, statistics: &mut Option<&mut dyn TableStatistics>) -> Result<Self> {
        let estimate = statistics.is_some();
        let (left, right) = (self.plan.logical(), other.plan.logical());
        let direct = estimate && condition.as_ref().is_some_and(|expr| direct_equijoin(expr, left.schema(), right.schema()));
        let build_left = !direct || self.rank() <= other.rank();
        let (build_rows, probe_rows) = if build_left { (self.rows, other.rows) } else { (other.rows, self.rows) };
        let literal_rows = if direct { literal_equijoin_rows(left, right, condition.as_ref()) } else { None };
        let key_values = match (statistics.as_mut(), condition.as_ref().and_then(direct_join_columns)) {
            (Some(statistics), Some((a, b))) if direct => {
                let (own, others) = if left.schema().get(a).is_some() { (a, b) } else { (b, a) };
                column_distinct(left, own, &mut **statistics)?.max(column_distinct(right, others, &mut **statistics)?)
            }
            _ => None,
        };
        let rows = literal_rows.or_else(|| joined_rows(self.rows, other.rows, direct, key_values));
        let relation = Relation::join(Arc::clone(left), Arc::clone(right), kind, condition)?;
        let evidence = if estimate && kind == JoinKind::Inner {
            let reason = match (build_rows, probe_rows) {
                (Some(build), Some(probe)) if build < probe => JoinBuildReason::SmallerInput,
                (Some(build), Some(probe)) if build == probe => JoinBuildReason::StableTie,
                (Some(_), None) => JoinBuildReason::KnownInput,
                (None, None) => JoinBuildReason::UnknownInputs,
                _ => JoinBuildReason::ExistingOrder,
            };
            Some(JoinPlanEvidence { build_left, build_rows, probe_rows, reason })
        } else { None };
        Ok(Self { plan: T::build(relation, vec![self.plan, other.plan], evidence), rows })
    }
}

fn has_volatile_input(relation: &Relation) -> bool {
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

/// Greedily joins connected inputs in stable rank order, then crosses the disconnected groups.
fn reorder_by<T: JoinTree>(relation: T, mut statistics: Option<&mut dyn TableStatistics>) -> Result<T> {
    fn flatten<T: JoinTree>(relation: &T, leaves: &mut Vec<T>, conditions: &mut Vec<Expr>) {
        stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || match relation.logical().node() {
            RelationNode::Join { condition, .. } if reorderable_join(relation.logical()) => {
                let (left, right) = relation.join_inputs().expect("a join has two inputs");
                flatten(left, leaves, conditions);
                flatten(right, leaves, conditions);
                let mut remaining: Vec<Expr> = condition.iter().cloned().collect();
                while let Some(expression) = remaining.pop() {
                    if let Expr::Binary { op: BinaryOp::And, left, right } = expression { remaining.push(*right); remaining.push(*left); }
                    else { conditions.push(expression); }
                }
            }
            _ => leaves.push(relation.clone()),
        })
    }
    let (mut leaves, mut conditions) = (Vec::new(), Vec::new());
    flatten(&relation, &mut leaves, &mut conditions);
    let estimate = statistics.is_some();
    let mut inputs = match statistics.as_deref_mut() {
        None => {
            if leaves.len() < 3 { return Ok(relation); }
            leaves.into_iter().map(|plan| JoinInput { plan, rows: None }).collect::<Vec<_>>()
        }
        Some(statistics) => {
            if leaves.iter().any(|leaf| has_volatile_input(leaf.logical())) { return Ok(relation); }
            let inputs = leaves.into_iter().map(|plan| {
                let rows = estimated_rows(plan.logical(), statistics)?;
                Ok(JoinInput { plan, rows })
            }).collect::<Result<Vec<_>>>()?;
            let consider_builds = !conditions.is_empty() && conditions.iter().all(|condition| direct_join_columns(condition).is_some());
            if inputs.iter().all(|input| input.rows.is_none())
                || !consider_builds && inputs.is_sorted_by_key(JoinInput::rank) {
                return Ok(relation);
            }
            inputs
        }
    };
    if estimate {
        inputs.sort_by_key(JoinInput::rank);
    }
    let classes = estimate.then(|| EqualityClasses::new(&conditions, relation.logical().schema()));
    let ids = |relation: &T| relation.logical().schema().ids();
    let mut conditions: Vec<(BTreeSet<ColumnId>, Expr)> = conditions.into_iter().map(|condition| (condition.referenced_columns(), condition)).collect();
    let mut remaining: std::collections::VecDeque<JoinInput<T>> = inputs.into();
    let mut groups = Vec::new();
    while let Some(first) = remaining.pop_front() {
        let mut plan = first;
        loop {
            let planned = ids(&plan.plan);
            let connects = |candidate: &JoinInput<T>, columns: &BTreeSet<ColumnId>| {
                let candidate = ids(&candidate.plan);
                columns.iter().any(|id| planned.contains(id)) && columns.iter().any(|id| candidate.contains(id))
                    && columns.iter().all(|id| planned.contains(id) || candidate.contains(id))
            };
            let Some((index, implied)) = remaining.iter().enumerate().find_map(|(index, candidate)| {
                if conditions.iter().any(|(columns, _)| connects(candidate, columns)) {
                    return Some((index, None));
                }
                let equality = classes.as_ref()?.connection(plan.plan.logical().schema(), candidate.plan.logical().schema())?;
                Some((index, Some(equality)))
            }) else { break; };
            let candidate = remaining.remove(index).expect("candidate index is in range");
            let joined = planned.union(&ids(&candidate.plan)).copied().collect::<BTreeSet<_>>();
            let (used, kept): (Vec<_>, Vec<_>) = conditions.into_iter().partition(|(columns, _)| !columns.is_empty() && columns.is_subset(&joined));
            conditions = kept;
            let condition = implied.into_iter().chain(used.into_iter().map(|(_, condition)| condition)).reduce(|first, second| Expr::binary(BinaryOp::And, first, second));
            plan = plan.join(candidate, JoinKind::Inner, condition, &mut statistics)?;
        }
        groups.push(plan);
    }
    let last = groups.pop().expect("a join has relations");
    let mut groups = groups.into_iter();
    let crossed = match groups.next() {
        Some(first) => Some(groups.try_fold(first, |left, right| left.join(right, JoinKind::Cross, None, &mut statistics))?),
        None => None,
    };
    let condition = conditions.into_iter().map(|(_, condition)| condition).reduce(|first, second| Expr::binary(BinaryOp::And, first, second));
    let reordered = match crossed {
        Some(crossed) => crossed.join(last, if condition.is_some() { JoinKind::Inner } else { JoinKind::Cross }, condition, &mut statistics)?.plan,
        None => match condition { Some(condition) => T::build(Arc::clone(last.plan.logical()).filter(condition)?, vec![last.plan], None), None => last.plan },
    };
    if reordered.logical().schema().fields().iter().map(|field| field.id).eq(relation.logical().schema().fields().iter().map(|field| field.id)) { return Ok(reordered); }
    let expressions = relation.logical().schema().fields().iter().map(|field| NamedExpr { field: field.clone(), expr: field.expression() }).collect();
    Ok(T::build(Arc::clone(reordered.logical()).project(expressions)?, vec![reordered], None))
}

/// Rebuilds a join, moving each condition conjunct that reads only one input into that input where the join kind
/// preserves its meaning: a preserved side's rows are emitted whether or not they satisfy the condition.
fn join(left: Arc<Relation>, right: Arc<Relation>, kind: JoinKind, condition: Option<Expr>) -> Result<Arc<Relation>> {
    if condition.as_ref().is_some_and(|expr| expr.volatility().is_volatile()) {
        return Ok(Arc::new(Relation::join(left, right, kind, condition)?));
    }
    // A single join stops at its second match. Pushing a predicate into
    // the build would evaluate rows beyond that decision.
    let pushes = |left| kind != JoinKind::Single && join_push::condition_pushes_into(kept_whole(kind), left);
    let (push_left, push_right) = (pushes(true), pushes(false));
    let mut atoms = condition.map_or_else(Vec::new, conjuncts);
    if kind == JoinKind::Inner && !has_volatile_input(&left) && !has_volatile_input(&right) {
        let mut known = atoms.clone();
        input_equalities(&left, &mut known);
        input_equalities(&right, &mut known);
        let derived = equality_constants(&known, &left.schema().concat(right.schema())?);
        atoms.extend(derived);
    }
    let (mut left, mut right) = (left, right);
    let mut kept = Vec::new();
    for expression in atoms {
        let columns = expression.referenced_columns();
        let within = |side: &Relation| !columns.is_empty() && columns.iter().all(|id| side.schema().get(*id).is_some());
        if push_left && within(&left) { left = select(left, expression)?; }
        else if push_right && within(&right) { right = select(right, expression)?; }
        else { kept.push(expression); }
    }
    let condition = kept.into_iter().reduce(|first, second| Expr::binary(BinaryOp::And, first, second));
    let kind = if kind == JoinKind::Inner && condition.is_none() { JoinKind::Cross } else { kind };
    Ok(Arc::new(Relation::join(left, right, kind, condition)?))
}

// A positional BatchProject copies one output per input without running a scalar.
// Even an immutable computation can fail on a row discarded by OFFSET.
fn fuse_bounds(relation: &Arc<Relation>, offset: &Option<Expr>, fetch: &Option<Expr>) -> Result<Arc<Relation>> {
    match relation.node() {
        RelationNode::SortLimit { input, order_by, offset: inner, fetch: None }
            if offset.is_none() || inner.is_none() => {
            let node = RelationNode::SortLimit {
                input: Arc::clone(input), order_by: order_by.clone(),
                offset: offset.as_ref().or(inner.as_ref()).cloned(), fetch: fetch.clone(),
            };
            Ok(Arc::new(Relation::new(relation.schema().clone(), node)?))
        }
        RelationNode::Project { expressions, .. } | RelationNode::Rename { expressions, .. }
        | RelationNode::Extend { expressions, .. }
            if expressions.iter().all(NamedExpr::is_positional) =>
            with_children(relation, |child| stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || fuse_bounds(child, offset, fetch))),
        _ => Ok(Arc::clone(relation)),
    }
}

fn bounds(input: Arc<Relation>, offset: &Option<Expr>, fetch: &Option<Expr>) -> Result<Arc<Relation>> {
    let fused = fuse_bounds(&input, offset, fetch)?;
    if !Arc::ptr_eq(&input, &fused) { return Ok(fused); }
    let schema = input.schema().clone();
    let node = RelationNode::SortLimit { input, order_by: Vec::new(), offset: offset.clone(), fetch: fetch.clone() };
    Ok(Arc::new(Relation::new(schema, node)?))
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

#[cfg(test)]
mod tests {
    fn join_evidence(node: &PhysicalNode) -> Option<JoinPlanEvidence> {
        match node.operator() {
            crate::PhysicalOperator::Join { evidence, .. } => evidence,
            _ => None,
        }
    }

    use super::*;
    use crate::{ApplyKind, Field};
    use rtdb_value::{logical::{LogicalType, ScalarType}, value::Value};

    fn prepare(relation: Arc<Relation>) -> Result<Arc<Relation>> {
        super::prepare(relation, true)
    }

    fn prepare_with_statistics(relation: Arc<Relation>, statistics: &mut dyn TableStatistics) -> Result<Arc<PhysicalNode>> {
        super::prepare_with_statistics(relation, true, statistics, |scan| ScanPath::planned(&scan.access))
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
        use rtdb_value::id::TableRef;
        let table = TableBinding::new(QualifiedTable { database: "xtdb".into(), table: TableRef::new("public", "docs") }, None, columns.iter().map(|field| (field.name.clone(), field.data_type.clone())).collect());
        Arc::new(Relation::scan(Scan {
            table, columns, valid_time: TemporalFilter::Default, system_time: TemporalFilter::Default,
            clamp_valid_time: false, access: crate::ScanAccess::default(), predicates: Vec::new(), nullness: Default::default(), includes_expired: false,
        }).unwrap())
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
        let iid = rtdb_value::id::Iid([1; 16]);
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
            database: "xtdb".into(), table: rtdb_value::id::TableRef::new("pg_catalog", "pg_class"),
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
