//! `_id IN (…)` over a short list of constants, as a disjunction that a scan can seek by, and the candidates of a mark that
//! can fail, asked one by one above it.

use std::sync::Arc;
use {rtdb_value::error::Result, rtdb_storage_encoding::{logical::LogicalType, value::Value}};
use crate::{BinaryOp, ColumnId, Expr, Ids, NamedExpr, Relation, RelationNode, Schema};
use crate::can_fail::infallible;
use crate::tests_beneath::{self, Candidate, IdDomain, id_source, needle, point_operand, scalar_domain};
use crate::test_places::{Place, parted};
use super::{Rewrite, decorrelate::{Correlation, hidden}};

/// `Failures.a_split_list_is_the_written_one`: a candidate that can fail, or whose comparison can, is asked above the mark of
/// the others. The table of a mark computes each candidate before any row asks for it, so one that fails would fail the
/// query beside a candidate that matches. Above the mark it is asked only for a row that no other candidate matches.
///
/// A constant of the statement has its value as the query opens, so here it cannot fail, and it stays in the table. Only the
/// plan of an execution in which one fails asks it above.
pub(crate) fn failing_candidates_apart(query: &Arc<Relation>, ids: &mut Ids) -> Result<Option<Rewrite>> {
    let RelationNode::Mark { input, dependent, arguments, condition: None, comparison, output } = query.node() else { return Ok(None) };
    let Some((above, kept)) = place_candidates(dependent, comparison, arguments) else { return Ok(None) };
    let (marked, mark) = if let Some(kept) = kept {
        let arguments = retained_arguments(arguments, &kept, comparison);
        let mark = hidden(ids.next()?, "_mark", output.data_type.clone());
        let table = RelationNode::Values { rows: kept.into_iter().map(|cell| vec![cell]).collect() };
        let marked = Relation::new(input.schema().concat(&Schema::new(vec![mark.clone()])?)?, RelationNode::Mark {
            input: Arc::clone(input), dependent: Arc::new(Relation::new(dependent.schema().clone(), table)?), arguments,
            condition: None, comparison: comparison.clone(), output: mark.clone(),
        })?;
        (Arc::new(marked), Some(mark.expression()))
    } else {
        (Arc::clone(input), None)
    };
    Ok(finish_mark(input, output, marked, mark, above)?.map(|projected| Rewrite::to(query, Arc::new(projected))))
}

fn place_candidates(
    dependent: &Relation, comparison: &Expr, arguments: &[(usize, Expr)],
) -> Option<(Vec<Expr>, Option<Vec<Expr>>)> {
    let RelationNode::Values { rows } = dependent.node() else { return None };
    let sole = match dependent.schema().fields() { [field] => Some(field), _ => None };
    let volatile = rows.iter().flatten().chain([comparison]).chain(arguments.iter().map(|(_, argument)| argument)).any(Expr::is_volatile);
    let candidate = tests_beneath::mark_column(sole, volatile)?;
    let correlation = Correlation { arguments };
    let placed = rows.iter().map(|row| place_candidate(row, candidate.id, comparison, &correlation)).collect::<Option<Vec<_>>>()?;
    let placed = parted(placed);
    tests_beneath::split_candidates(placed.above, placed.right)
}

fn place_candidate(row: &[Expr], id: ColumnId, comparison: &Expr, correlation: &Correlation<'_>) -> Option<(Place, Expr)> {
    let [cell] = row else { return None };
    let mut compared = comparison.clone();
    compared.rewrite(&mut |expression| {
        if tests_beneath::candidate_slot_step(expression.direct_column_id().map(|column| column.0), id.0) {
            *expression = cell.clone();
        }
    });
    Some(match tests_beneath::candidate(infallible(&compared), cell, compared) {
        Candidate::Keep(value) => (Place::Right, value.clone()),
        Candidate::Ask(test) => (Place::Above, correlation.substitute(test)),
    })
}

fn retained_arguments(arguments: &[(usize, Expr)], kept: &[Expr], comparison: &Expr) -> Vec<(usize, Expr)> {
    let read = |index: usize| {
        let mut read = false;
        for expression in kept.iter().chain([comparison]) {
            expression.visit(&mut |expression| read |= matches!(expression, Expr::Parameter { index: other, .. } if *other == index));
        }
        read
    };
    arguments.iter().filter(|(index, _)| read(*index)).cloned().collect()
}

fn finish_mark(
    input: &Relation, output: &crate::Field, marked: Arc<Relation>, mark: Option<Expr>, above: Vec<Expr>,
) -> Result<Option<Relation>> {
    let Some(listed) = Expr::any_of(mark.into_iter().chain(above).collect()) else { return Ok(None) };
    let listed = if listed.data_type() == output.data_type { listed } else { Expr::Coalesce(vec![listed, Expr::Literal(Value::Null)]) };
    let expressions = input.schema().fields().iter().map(|field| NamedExpr { field: field.clone(), expr: field.expression() })
        .chain([NamedExpr { field: output.clone(), expr: listed }]).collect();
    marked.project(expressions).map(Some)
}

fn id_domain(data_type: &LogicalType) -> Option<IdDomain> {
    let inner = match data_type {
        LogicalType::Maybe(inner) => inner.as_ref(),
        other => other,
    };
    match inner {
        LogicalType::Scalar(ty) => scalar_domain(ty),
        _ => None,
    }
}

/// Planner strategy for `_id IN (...)` point access (Pass J §3.4, §3.6): rewrites a positive `Mark` filter over
/// a literal/parameter single-column `Values` list (within `SELECTION_LIMIT`) into a balanced equality disjunction
/// that pushes directly into `Scan` and `ScanKeys`.
pub(super) fn id_in_mark_disjunction(child: &Relation, dependent: &Relation, comparison: &Expr) -> Option<Expr> {
    let RelationNode::Values { rows } = dependent.node() else { return None };
    if !crate::access_step::disjunction_fits(rows.len()) {
        return None;
    }
    let [candidate_field] = dependent.schema().fields() else { return None };
    let (needle_id, needle_ty) = mark_needle(comparison, candidate_field.id)?;
    if !is_id_source(child, needle_id) { return None; }
    point_equalities(rows, needle_id, needle_ty)
}

fn mark_needle(comparison: &Expr, candidate: ColumnId) -> Option<(ColumnId, &LogicalType)> {
    let Expr::Binary { op: BinaryOp::Eq, left, right } = comparison else { return None };
    let column = |operand: &Expr| operand.direct_column_id().map(|id| id.0);
    let needle_id = ColumnId(needle(column(left), column(right), candidate.0)?);
    let needle_ty = [left, right].into_iter().find_map(|operand| match operand.as_ref() {
        Expr::Column { id, data_type } if *id == needle_id => Some(data_type),
        _ => None,
    })?;
    Some((needle_id, needle_ty))
}

fn is_id_source(child: &Relation, needle_id: ColumnId) -> bool {
    let direct = child.schema().get(needle_id).is_some_and(|field| id_source(field.id.0, needle_id.0, &field.name));
    direct || extended_id(child, needle_id)
}

fn point_equalities(rows: &[Vec<Expr>], needle_id: ColumnId, needle_ty: &LogicalType) -> Option<Expr> {
    let domain = id_domain(needle_ty)?;
    let mut equalities = Vec::with_capacity(rows.len());
    for row in rows {
        let [value] = row.as_slice() else { return None };
        let constant = match value {
            Expr::Literal(_) | Expr::Parameter { .. } => id_domain(&value.data_type()),
            _ => None,
        };
        let value = point_operand(domain, constant, value)?;
        equalities.push(Expr::binary(
            BinaryOp::Eq,
            Expr::column(needle_id, needle_ty.clone()),
            value.clone(),
        ));
    }
    Expr::any_of(equalities)
}

fn extended_id(child: &Relation, needle_id: ColumnId) -> bool {
    let RelationNode::Extend { input, expressions } = child.node() else { return false; };
    expressions.iter().any(|named| {
        named.expr.direct_column_id().and_then(|src| input.schema().get(src))
            .is_some_and(|field| id_source(named.field.id.0, needle_id.0, &field.name))
    })
}
