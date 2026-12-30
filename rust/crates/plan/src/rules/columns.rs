//! Drops each column that nothing above it reads.
//!
//! `prune` gives a plan that shows its reader the `required` columns of the same rows, as often and in the same order. Each
//! operator asks its input for what it reads and for what its own reader requires (`column_need::asked`). A plan can show
//! more columns than those. Lean `RTDB.Query.Columns` has the law of each (`shows_select`, `shows_project`, `shows_join` and
//! so on).

#[cfg(verus_keep_ghost)]
use vstd::prelude::verus_spec;

use std::{collections::BTreeSet, sync::Arc};
use rtdb_value::error::Result;
use crate::{ColumnId, Field, NamedExpr, Relation, RelationNode, Schema, WindowFunction};
use crate::column_need::{Operator, asked, needs_witness, stays};
use crate::rewrite::over_children;
use super::{Rewrite, broken};

#[path = "columns_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod columns_step;

/// `Columns.a_pruned_plan_refines`: drops each column that nothing above it reads.
pub(crate) fn without_unused_columns(query: &Arc<Relation>) -> Result<Rewrite> {
    let plan = prune(Arc::clone(query), &query.schema().ids())?;
    let same_schema = plan.schema() == query.schema();
    let plan = columns_step::checked_plan(plan, same_schema)
        .ok_or_else(|| broken("A plan without its unused columns lost a column that is read"))?;
    Ok(Rewrite::to(query, plan))
}

/// The columns that `operator` asks of `input`. A side of a join that is asked for none gives its first one, because its rows
/// still count.
fn asked_of(operator: Operator, required: &BTreeSet<ColumnId>, read: &BTreeSet<ColumnId>, input: &Relation) -> BTreeSet<ColumnId> {
    let shown = || input.schema().fields().iter().map(|field| field.id);
    let mut columns: BTreeSet<_> = shown().filter_map(|id| {
        columns_step::input_column(id, asked(operator, required.contains(&id), read.contains(&id)))
    }).collect();
    columns.extend(columns_step::row_witness(needs_witness(operator, columns.len()), shown().next()));
    columns
}

fn prune(relation: Arc<Relation>, required: &BTreeSet<ColumnId>) -> Result<Arc<Relation>> {
    stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || prune_at(relation, required))
}

fn prune_at(relation: Arc<Relation>, required: &BTreeSet<ColumnId>) -> Result<Arc<Relation>> {
    let relation = narrowed(relation, required)?;
    let Some(operator) = operator_of(relation.node()) else { return Ok(relation) };
    let read = reads(&relation);
    let pruned = over_children(&relation, |input| {
        if let Some(reused) = reuse_child_required(operator, required, &read, input) {
            prune(Arc::clone(input), reused)
        } else {
            prune(Arc::clone(input), &asked_of(operator, required, &read, input))
        }
    })?;
    let rewritten = match pruned {
        Some(node) => Some(Arc::new(Relation::new(schema_over(&relation, &node)?, node)?)),
        None => None,
    };
    Ok(columns_step::with_child(relation, rewritten))
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match matched {
        None => false,
        Some(count) => count != 0 || !(operator is Join),
    }),
))]
fn reusable_demand(operator: Operator, matched: Option<usize>) -> bool {
    match matched {
        None => false,
        Some(count) => !needs_witness(operator, count),
    }
}

fn reuse_child_required<'a>(
    operator: Operator,
    required: &'a BTreeSet<ColumnId>,
    read: &'a BTreeSet<ColumnId>,
    input: &Relation,
) -> Option<&'a BTreeSet<ColumnId>> {
    let matched_count = |candidate: &BTreeSet<ColumnId>| {
        let mut count = 0usize;
        for field in input.schema().fields() {
            let need = asked(operator, required.contains(&field.id), read.contains(&field.id));
            if need != candidate.contains(&field.id) {
                return None;
            }
            if need {
                count += 1;
            }
        }
        Some(count)
    };
    if reusable_demand(operator, matched_count(required)) {
        Some(required)
    } else if reusable_demand(operator, matched_count(read)) {
        Some(read)
    } else {
        None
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
        RelationNode::Distinct { .. } | RelationNode::Set { .. } | RelationNode::Ordinality { .. }
        | RelationNode::Mark { .. } | RelationNode::Apply { .. }
        | RelationNode::Scan(_) | RelationNode::PatchGaps { .. } | RelationNode::Effect { .. } | RelationNode::Reference { .. }
        | RelationNode::List { .. } | RelationNode::ColumnTable { .. }
        // An opened VALUES table evaluates every cell, including fields discarded by a parent projection.
        | RelationNode::Values { .. } | RelationNode::LiteralPages { .. } | RelationNode::ArrowLiteralPages { .. } => whole_row_operator(node),
    }
}

fn whole_row_operator(node: &RelationNode) -> Option<Operator> {
    match node {
        RelationNode::Distinct { .. } => Some(Operator::Distinct),
        RelationNode::Set { .. } => Some(Operator::Set),
        RelationNode::Ordinality { .. } => Some(Operator::Numbered),
        RelationNode::Mark { .. } | RelationNode::Apply { .. } => Some(Operator::Applied),
        _ => None,
    }
}

/// The columns that the operator itself reads.
fn reads(relation: &Relation) -> BTreeSet<ColumnId> {
    let mut read = BTreeSet::new();
    relation.for_each_expression(|expression| {
        expression.visit(&mut |sub| {
            if let crate::Expr::Column { id, .. } | crate::Expr::Correlated { id, .. } = sub {
                read.insert(*id);
            }
        });
    });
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
            let kept = expressions.iter().filter(|named: &&NamedExpr| {
                stays(required.contains(&named.field.id), named.expr.is_volatile())
            }).count();
            if columns_step::reuse_projection(kept, relation.schema().len()) { return Ok(relation); }
            let expressions: Vec<_> = expressions.iter().filter_map(|named: &NamedExpr| {
                let keep = stays(required.contains(&named.field.id), named.expr.is_volatile());
                columns_step::projection_output(named, keep)
            }).cloned().collect();
            let schema = Schema::new(expressions.iter().map(|named| named.field.clone()).collect())?;
            let input = Arc::clone(input);
            let node = match relation.node() {
                RelationNode::Rename { prefix, .. } => RelationNode::Rename { input, prefix: prefix.clone(), expressions },
                _ => RelationNode::Project { input, expressions },
            };
            Ok(Arc::new(Relation::new(schema, node)?))
        }
        RelationNode::Scan(scan) => narrow_scan(&relation, scan, required),
        _ => Ok(relation),
    }
}

fn narrow_scan(relation: &Arc<Relation>, scan: &crate::Scan, required: &BTreeSet<ColumnId>) -> Result<Arc<Relation>> {
    if scan.columns.iter().all(|field| required.contains(&field.id)) && scan.nullness.is_subset(required) {
        return Ok(Arc::clone(relation));
    }
    // Its predicates read the rows of the table that it shows.
    let columns = asked_of(Operator::Passing, required, &reads(relation), relation);
    let values = scan.columns.iter().all(|field| columns.contains(&field.id));
    let nulls = scan.nullness.is_subset(&columns);
    if columns_step::reuse_scan(values, nulls) { return Ok(Arc::clone(relation)); }
    let mut scan = scan.clone();
    scan.columns.retain(|field| columns.contains(&field.id));
    scan.nullness.retain(|id| columns.contains(id));
    Ok(Arc::new(Relation::scan(scan)?))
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
        RelationNode::Unnest { input, element, ordinality, .. } => beside(input, columns_step::unnest_fields(element.clone(), ordinality.clone())),
        RelationNode::Ordinality { input, field, .. } => beside(input, vec![field.clone()]),
        // The others show columns of their own, or have inputs with every column.
        _ => Ok(relation.schema().clone()),
    }
}
