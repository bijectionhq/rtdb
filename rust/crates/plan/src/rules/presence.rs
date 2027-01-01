//! A scan gives only the presence of a column that some `COUNT` reads and whose value nothing reads.

use std::{collections::BTreeSet, sync::Arc};
use {rtdb_value::error::Result, rtdb_storage_encoding::logical::{LogicalType, ScalarType}};
use crate::{AggregateExpr, AggregateFunction, ColumnId, Expr, NamedExpr, Relation, RelationNode, Schema, row_need};
use super::Rewrite;

/// `Aggregates.count_reads_presence`: a scan gives only the presence of a column that `COUNT` alone reads.
pub(crate) fn count_presence(query: &Arc<Relation>) -> Result<Option<Rewrite>> {
    let RelationNode::Aggregate { input, groups, aggregates } = query.node() else { return Ok(None) };
    match of_counted_columns(input, groups, aggregates)? {
        Some((input, aggregates)) => {
            let node = RelationNode::Aggregate { input, groups: groups.clone(), aggregates };
            Ok(Some(Rewrite::to(query, Arc::new(Relation::new(query.schema().clone(), node)?))))
        }
        None => Ok(None),
    }
}

/// The input and the aggregates that read presence, where there is a column to read so.
fn of_counted_columns(
    input: &Arc<Relation>, groups: &[NamedExpr], aggregates: &[AggregateExpr],
) -> Result<Option<(Arc<Relation>, Vec<AggregateExpr>)>> {
    let counted = presence_columns(groups, aggregates);
    let (input, lowered) = scan_nullness(Arc::clone(input), &counted)?;
    if lowered.is_empty() { return Ok(None); }
    let mut aggregates = aggregates.to_vec();
    for aggregate in &mut aggregates {
        lower_argument(aggregate, &lowered);
    }
    Ok(Some((input, aggregates)))
}

fn presence_columns(groups: &[NamedExpr], aggregates: &[AggregateExpr]) -> BTreeSet<ColumnId> {
    let mut valued: BTreeSet<ColumnId> = groups.iter().flat_map(|group| group.expr.referenced_columns()).collect();
    let mut counted = BTreeSet::new();
    for aggregate in aggregates {
        let direct = aggregate.argument.as_ref().and_then(Expr::direct_column_id);
        if let Some(id) = row_need::count_source(aggregate.function == AggregateFunction::Count, aggregate.distinct, direct) {
            counted.insert(id);
        } else {
            valued.extend(aggregate.argument.iter().flat_map(Expr::referenced_columns));
        }
        valued.extend(aggregate.filter.iter().flat_map(Expr::referenced_columns));
        valued.extend(aggregate.order_by.iter().flat_map(|order| order.expr.referenced_columns()));
    }
    counted.retain(|id| row_need::presence_serves(true, valued.contains(id)));
    counted
}

fn nullness_type() -> LogicalType { LogicalType::Scalar(ScalarType::Bool).maybe() }

fn scan_nullness(input: Arc<Relation>, required: &BTreeSet<ColumnId>) -> Result<(Arc<Relation>, BTreeSet<ColumnId>)> {
    if required.is_empty() { return Ok((input, BTreeSet::new())); }
    stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || scan_nullness_at(input, required))
}

fn scan_nullness_at(input: Arc<Relation>, required: &BTreeSet<ColumnId>) -> Result<(Arc<Relation>, BTreeSet<ColumnId>)> {
    match input.node() {
        RelationNode::Scan(scan) if scan.access.is_plain() => {
            lower_scan_fields(scan.clone(), required)
        }
        RelationNode::Filter { input, predicate } => lower_filter(input, predicate, required),
        RelationNode::Project { input: child, expressions } | RelationNode::Rename { input: child, expressions, .. } =>
            lower_sources(&input, child, expressions, required),
        _ => Ok((input, BTreeSet::new())),
    }
}

fn lower_scan_fields(mut scan: crate::Scan, required: &BTreeSet<ColumnId>) -> Result<(Arc<Relation>, BTreeSet<ColumnId>)> {
    let predicate_values: BTreeSet<_> = scan.predicates.iter().flat_map(Expr::referenced_columns).collect();
    let mut lowered = BTreeSet::new();
    for field in &mut scan.columns {
        if row_need::scan_field(
            required.contains(&field.id), predicate_values.contains(&field.id),
            scan.table.columns.contains_key(&field.name), field.name.as_bytes().first().copied(), &field.name,
        ) {
            field.data_type = nullness_type();
            lowered.insert(field.id);
            scan.nullness.insert(field.id);
        }
    }
    Ok((Arc::new(Relation::scan(scan)?), lowered))
}

fn projection_sources(expressions: &[NamedExpr], required: &BTreeSet<ColumnId>) -> BTreeSet<ColumnId> {
    let mut sources = BTreeSet::new();
    let mut values = BTreeSet::new();
    for expression in expressions {
        let requested = required.contains(&expression.field.id);
        if let Some(id) = row_need::presence_source(requested, expression.expr.direct_column_id()) {
            sources.insert(id);
        } else {
            values.extend(expression.expr.referenced_columns());
        }
    }
    sources.retain(|id| row_need::presence_serves(true, values.contains(id)));
    sources
}

fn lower_projection(
    input: &Relation, child: Arc<Relation>, mut expressions: Vec<NamedExpr>, lowered_sources: &BTreeSet<ColumnId>,
) -> Result<(Arc<Relation>, BTreeSet<ColumnId>)> {
    let lowered = expressions.iter_mut().filter_map(|expr| lower_field(expr, lowered_sources)).collect();
    let schema = Schema::new(expressions.iter().map(|expression| expression.field.clone()).collect())?;
    let node = match input.node() {
        RelationNode::Rename { prefix, .. } => RelationNode::Rename { input: child, prefix: prefix.clone(), expressions },
        _ => RelationNode::Project { input: child, expressions },
    };
    Ok((Arc::new(Relation::new(schema, node)?), lowered))
}

fn lower_argument(aggregate: &mut AggregateExpr, lowered: &BTreeSet<ColumnId>) {
    if let Some(Expr::Column { id, data_type }) = &mut aggregate.argument {
        if lowered.contains(id) { *data_type = nullness_type(); }
    }
}

fn lower_filter(
    input: &Arc<Relation>, predicate: &Expr, required: &BTreeSet<ColumnId>,
) -> Result<(Arc<Relation>, BTreeSet<ColumnId>)> {
    let valued = predicate.referenced_columns();
    let retained = required.iter().copied().filter(|id| row_need::presence_serves(true, valued.contains(id))).collect();
    let (input, lowered) = scan_nullness(Arc::clone(input), &retained)?;
    Ok((Arc::new(input.filter(predicate.clone())?), lowered))
}

fn lower_sources(
    input: &Arc<Relation>, child: &Arc<Relation>, expressions: &[NamedExpr], required: &BTreeSet<ColumnId>,
) -> Result<(Arc<Relation>, BTreeSet<ColumnId>)> {
    let sources = projection_sources(expressions, required);
    let (child, lowered) = scan_nullness(Arc::clone(child), &sources)?;
    if lowered.is_empty() { return Ok((Arc::clone(input), lowered)); }
    lower_projection(input, child, expressions.to_vec(), &lowered)
}

fn lower_field(expression: &mut NamedExpr, sources: &BTreeSet<ColumnId>) -> Option<ColumnId> {
    let Expr::Column { id, data_type } = &mut expression.expr else { return None; };
    let output = row_need::lowered_output_step(sources.contains(id), expression.field.id)?;
    expression.field.data_type = nullness_type();
    *data_type = expression.field.data_type.clone();
    Some(output)
}
