//! Drops each column that nothing above it reads.
//!
//! `prune` gives a plan that shows its reader the `required` columns of the same rows, as often and in the same order. Each
//! operator asks its input for what it reads and for what its own reader requires. A plan can show more columns than those. Lean `RTDB.Query.Columns` has the law of
//! each (`shows_select`, `shows_project`, `shows_join` and so on). One that compares or counts whole rows asks for every
//! column (`whole`, `a_distinct_needs_every_column`).

use std::{collections::BTreeSet, sync::Arc};
use rtdb_value::error::Result;
use crate::{ColumnId, Expr, NamedExpr, Relation, RelationNode, Schema, WindowFunction};

fn whole(relation: Arc<Relation>) -> Result<Arc<Relation>> {
    let required = relation.schema().ids();
    prune(relation, &required)
}

pub(super) fn prune(relation: Arc<Relation>, required: &BTreeSet<ColumnId>) -> Result<Arc<Relation>> {
    stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || prune_at(relation, required))
}

fn prune_at(relation: Arc<Relation>, required: &BTreeSet<ColumnId>) -> Result<Arc<Relation>> {
    match relation.node() {
        RelationNode::Project { input, expressions } | RelationNode::Rename { input, expressions, .. } => {
            // A volatile output is computed as often as the query says, also where nothing reads it.
            let kept = |named: &NamedExpr| required.contains(&named.field.id) || named.expr.is_volatile();
            let all_kept = expressions.iter().all(kept);
            let mut columns = BTreeSet::new();
            for named in expressions {
                if kept(named) {
                    named.expr.visit(&mut |expr| match expr {
                        Expr::Column { id, .. } => { columns.insert(*id); }
                        Expr::RowCopy(fields) => columns.extend(fields.iter().map(|field| field.id)),
                        _ => {}
                    });
                }
            }
            let new_input = prune(Arc::clone(input), &columns)?;
            if all_kept && Arc::ptr_eq(&new_input, input) {
                return Ok(relation);
            }
            let expressions = if all_kept {
                expressions.clone()
            } else {
                expressions.iter().filter(|named| kept(named)).cloned().collect::<Vec<_>>()
            };
            let schema = if all_kept {
                relation.schema().clone()
            } else {
                Schema::new(expressions.iter().map(|named| named.field.clone()).collect())?
            };
            let node = match relation.node() {
                RelationNode::Rename { prefix, .. } => RelationNode::Rename { input: new_input, prefix: prefix.clone(), expressions },
                _ => RelationNode::Project { input: new_input, expressions },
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
            let new_input = prune(Arc::clone(input), &columns)?;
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
            let new_input = prune(Arc::clone(input), &columns)?;
            if Arc::ptr_eq(&new_input, input) { return Ok(relation); }
            Ok(Arc::new(new_input.filter(predicate.clone())?))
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
            let child = prune(Arc::clone(input), required)?;
            Ok(Arc::new(child.limit(offset.clone(), fetch.clone())?))
        }
        RelationNode::Sort { input, order_by } => {
            let mut columns = required.clone(); for order in order_by { columns.extend(order.expr.referenced_columns()); }
            let input = prune(Arc::clone(input), &columns)?;
            Ok(Arc::new(Relation::new(input.schema().clone(), RelationNode::Sort { input, order_by: order_by.clone() })?))
        }
        RelationNode::SortLimit { input, order_by, offset, fetch } => {
            let mut columns = required.clone(); for order in order_by { columns.extend(order.expr.referenced_columns()); }
            let input = prune(Arc::clone(input), &columns)?;
            Ok(Arc::new(Relation::new(input.schema().clone(), RelationNode::SortLimit { input, order_by: order_by.clone(), offset: offset.clone(), fetch: fetch.clone() })?))
        }
        RelationNode::Distinct { input } => {
            let input = whole(Arc::clone(input))?;
            Ok(Arc::new(Relation::new(input.schema().clone(), RelationNode::Distinct { input })?))
        }
        RelationNode::Let { binding, body } => {
            let body = prune(Arc::clone(body), required)?;
            Ok(Arc::new(Relation::new(body.schema().clone(), RelationNode::Let { binding: Arc::clone(binding), body })?))
        }
        RelationNode::Join { left, right, kind, condition } => {
            let mut columns = required.clone();
            if let Some(condition) = condition { columns.extend(condition.referenced_columns()); }
            let side = |input: &Arc<Relation>| -> Result<Arc<Relation>> {
                let mut needed: BTreeSet<ColumnId> = input.schema().ids().intersection(&columns).copied().collect();
                if needed.is_empty() { needed.extend(input.schema().fields().first().map(|field| field.id)); }
                prune(Arc::clone(input), &needed)
            };
            Ok(Arc::new(Relation::join(side(left)?, side(right)?, *kind, condition.clone())?))
        }
        RelationNode::Mark { input, dependent, arguments, condition, comparison, output } => {
            let input = whole(Arc::clone(input))?; let dependent = whole(Arc::clone(dependent))?;
            Ok(Arc::new(Relation::new(relation.schema().clone(), RelationNode::Mark { input, dependent, arguments: arguments.clone(), condition: condition.clone(), comparison: comparison.clone(), output: output.clone() })?))
        }
        RelationNode::Apply { input, dependent, arguments, kind, output } => {
            let input = whole(Arc::clone(input))?; let dependent = whole(Arc::clone(dependent))?;
            Ok(Arc::new(Relation::new(relation.schema().clone(), RelationNode::Apply { input, dependent, arguments: arguments.clone(), kind: *kind, output: output.clone() })?))
        }
        RelationNode::Aggregate { input, groups, aggregates } => {
            let mut columns: BTreeSet<ColumnId> = groups.iter().flat_map(|group| group.expr.referenced_columns()).collect();
            for aggregate in aggregates {
                columns.extend(aggregate.argument.iter().chain(&aggregate.filter).flat_map(Expr::referenced_columns));
                columns.extend(aggregate.order_by.iter().flat_map(|order| order.expr.referenced_columns()));
            }
            let input = prune(Arc::clone(input), &columns)?;
            Ok(Arc::new(Relation::new(relation.schema().clone(), RelationNode::Aggregate { input, groups: groups.clone(), aggregates: aggregates.clone() })?))
        }
        RelationNode::Window { input, partition_by, order_by, expressions } => {
            let mut columns = required.clone();
            columns.extend(partition_by);
            columns.extend(order_by.iter().flat_map(|order| order.expr.referenced_columns()));
            columns.extend(expressions.iter().filter_map(|expression| match expression.function {
                WindowFunction::Lead { column, .. } | WindowFunction::Lag { column, .. } => Some(column),
                WindowFunction::RowNumber => None,
            }));
            let input = prune(Arc::clone(input), &columns)?;
            let schema = Schema::new(input.schema().fields().iter().cloned().chain(expressions.iter().map(|expression| expression.field.clone())).collect())?;
            Ok(Arc::new(Relation::new(schema, RelationNode::Window { input, partition_by: partition_by.clone(), order_by: order_by.clone(), expressions: expressions.clone() })?))
        }
        RelationNode::Set { left, right, operator, all } => {
            let left = whole(Arc::clone(left))?; let right = whole(Arc::clone(right))?;
            Ok(Arc::new(Relation::new(relation.schema().clone(), RelationNode::Set { left, right, operator: *operator, all: *all })?))
        }
        RelationNode::Ordinality { input, field, scope } => {
            let input = whole(Arc::clone(input))?;
            Ok(Arc::new(input.with_ordinality(field.clone(), *scope)?))
        }
        RelationNode::Unnest { input, expr, element, ordinality, outer } => {
            let mut columns = required.clone();
            columns.extend(expr.referenced_columns());
            let input = prune(Arc::clone(input), &columns)?;
            let schema = Schema::new(input.schema().fields().iter().cloned().chain([element.clone()]).chain(ordinality.iter().cloned()).collect())?;
            Ok(Arc::new(Relation::new(schema, RelationNode::Unnest { input, expr: expr.clone(), element: element.clone(), ordinality: ordinality.clone(), outer: *outer })?))
        }
        RelationNode::PatchGaps { .. } | RelationNode::Effect { .. } | RelationNode::Reference { .. } | RelationNode::List { .. } | RelationNode::ColumnTable { .. } => Ok(relation),
    }
}
