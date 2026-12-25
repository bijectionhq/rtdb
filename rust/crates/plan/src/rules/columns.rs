//! Drops each column that nothing above it reads.
//!
//! `prune` gives a plan that shows its reader the `required` columns of the same rows, as often and in the same order. Each
//! operator asks its input for what it reads and for what its own reader requires (`column_need::asked`). A plan can show
//! more columns than those. Lean `RTDB.Query.Columns` has the law of each (`shows_select`, `shows_project`, `shows_join` and
//! so on).

use std::{collections::BTreeSet, sync::Arc};
use rtdb_value::error::Result;
use crate::{ColumnId, Field, NamedExpr, Relation, RelationNode, Schema, WindowFunction};
use crate::column_need::{Operator, asked, stays};
use crate::rewrite::over_children;
use super::{Rewrite, broken};

/// `Columns.a_pruned_plan_refines`: drops each column that nothing above it reads.
pub(crate) fn without_unused_columns(query: &Arc<Relation>) -> Result<Rewrite> {
    let plan = prune(Arc::clone(query), &query.schema().ids())?;
    if plan.schema() != query.schema() { return Err(broken("A plan without its unused columns lost a column that is read")); }
    Ok(Rewrite::to(query, plan))
}

/// The columns that `operator` asks of `input`. A side of a join that is asked for none gives its first one, because its rows
/// still count.
fn asked_of(operator: Operator, required: &BTreeSet<ColumnId>, read: &BTreeSet<ColumnId>, input: &Relation) -> BTreeSet<ColumnId> {
    let shown = || input.schema().fields().iter().map(|field| field.id);
    let mut columns: BTreeSet<_> = shown().filter(|id| asked(operator, required.contains(id), read.contains(id))).collect();
    if columns.is_empty() && matches!(operator, Operator::Join) { columns.extend(shown().next()); }
    columns
}

fn prune(relation: Arc<Relation>, required: &BTreeSet<ColumnId>) -> Result<Arc<Relation>> {
    stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || prune_at(relation, required))
}

fn prune_at(relation: Arc<Relation>, required: &BTreeSet<ColumnId>) -> Result<Arc<Relation>> {
    let relation = narrowed(relation, required)?;
    let Some(operator) = operator_of(relation.node()) else { return Ok(relation) };
    let read = reads(&relation);
    let pruned = over_children(&relation, |input| prune(Arc::clone(input), &asked_of(operator, required, &read, input)))?;
    match pruned {
        Some(node) => Ok(Arc::new(Relation::new(schema_over(&relation, &node)?, node)?)),
        None => Ok(relation),
    }
}

/// `None` for a node whose inputs stay as they are.
fn operator_of(node: &RelationNode) -> Option<Operator> {
    match node {
        RelationNode::Project { .. } | RelationNode::Rename { .. } => Some(Operator::Projection),
        RelationNode::Aggregate { .. } => Some(Operator::Group),
        // The binding of a `Let` stays as it is, because each of its references reads it.
        RelationNode::Filter { .. } | RelationNode::Extend { .. } | RelationNode::Sort { .. } | RelationNode::SortLimit { .. }
        | RelationNode::Limit { .. } | RelationNode::Let { .. } | RelationNode::Window { .. } | RelationNode::Unnest { .. } => Some(Operator::Passing),
        RelationNode::Join { .. } => Some(Operator::Join),
        RelationNode::Distinct { .. } => Some(Operator::Distinct),
        RelationNode::Set { .. } => Some(Operator::Set),
        RelationNode::Ordinality { .. } => Some(Operator::Numbered),
        RelationNode::Mark { .. } | RelationNode::Apply { .. } => Some(Operator::Applied),
        RelationNode::Scan(_) | RelationNode::PatchGaps { .. } | RelationNode::Effect { .. } | RelationNode::Reference { .. }
        | RelationNode::List { .. } | RelationNode::ColumnTable { .. }
        // An opened VALUES table evaluates every cell, including fields discarded by a parent projection.
        | RelationNode::Values { .. } | RelationNode::LiteralPages { .. } | RelationNode::ArrowLiteralPages { .. } => None,
    }
}

/// The columns that the operator itself reads.
fn reads(relation: &Relation) -> BTreeSet<ColumnId> {
    let mut read = BTreeSet::new();
    relation.for_each_expression(|expression| read.extend(expression.referenced_columns()));
    if let RelationNode::Window { partition_by, expressions, .. } = relation.node() {
        read.extend(partition_by);
        read.extend(expressions.iter().filter_map(|expression| match expression.function {
            WindowFunction::Lead { column, .. } | WindowFunction::Lag { column, .. } => Some(column),
            WindowFunction::RowNumber => None,
        }));
    }
    read
}

/// A projection without the outputs, and a scan without the columns, that nothing reads.
fn narrowed(relation: Arc<Relation>, required: &BTreeSet<ColumnId>) -> Result<Arc<Relation>> {
    match relation.node() {
        RelationNode::Project { input, expressions } | RelationNode::Rename { input, expressions, .. } => {
            let kept = |named: &&NamedExpr| stays(required.contains(&named.field.id), named.expr.is_volatile());
            let expressions: Vec<_> = expressions.iter().filter(kept).cloned().collect();
            if expressions.len() == relation.schema().len() { return Ok(relation); }
            let schema = Schema::new(expressions.iter().map(|named| named.field.clone()).collect())?;
            let input = Arc::clone(input);
            let node = match relation.node() {
                RelationNode::Rename { prefix, .. } => RelationNode::Rename { input, prefix: prefix.clone(), expressions },
                _ => RelationNode::Project { input, expressions },
            };
            Ok(Arc::new(Relation::new(schema, node)?))
        }
        RelationNode::Scan(scan) => {
            // Its predicates read the rows of the table that it shows.
            let columns = asked_of(Operator::Passing, required, &reads(&relation), &relation);
            if scan.columns.iter().map(|field| &field.id).chain(&scan.nullness).all(|id| columns.contains(id)) { return Ok(relation); }
            let mut scan = scan.clone();
            scan.columns.retain(|field| columns.contains(&field.id));
            scan.nullness.retain(|id| columns.contains(id));
            Ok(Arc::new(Relation::scan(scan)?))
        }
        _ => Ok(relation),
    }
}

/// The schema of the operator of `relation` over its new inputs.
fn schema_over(relation: &Relation, node: &RelationNode) -> Result<Schema> {
    let beside = |input: &Relation, added: Vec<Field>| Schema::new(input.schema().fields().iter().cloned().chain(added).collect());
    match node {
        RelationNode::Filter { input, .. } | RelationNode::Sort { input, .. } | RelationNode::SortLimit { input, .. }
        | RelationNode::Limit { input, .. } | RelationNode::Distinct { input } | RelationNode::Let { body: input, .. } => Ok(input.schema().clone()),
        RelationNode::Join { left, right, kind, .. } => kind.result_schema(left.schema(), right.schema()),
        RelationNode::Extend { input, expressions } => beside(input, expressions.iter().map(|named| named.field.clone()).collect()),
        RelationNode::Window { input, expressions, .. } => beside(input, expressions.iter().map(|expression| expression.field.clone()).collect()),
        RelationNode::Unnest { input, element, ordinality, .. } => beside(input, [element].into_iter().chain(ordinality).cloned().collect()),
        RelationNode::Ordinality { input, field, .. } => beside(input, vec![field.clone()]),
        // The others show columns of their own, or have inputs with every column.
        _ => Ok(relation.schema().clone()),
    }
}
