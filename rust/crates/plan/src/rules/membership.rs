//! `_id IN (…)` over a short list of constants, as a disjunction that a scan can seek by, and the candidates of a mark that
//! can fail, asked one by one above it.

use std::sync::Arc;
use rtdb_value::{error::Result, logical::{LogicalType, ScalarType}, value::Value};
use crate::{BinaryOp, Expr, Ids, NamedExpr, Relation, RelationNode, Schema};
use crate::can_fail::infallible;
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
    let RelationNode::Values { rows } = dependent.node() else { return Ok(None) };
    let [candidate] = dependent.schema().fields() else { return Ok(None) };
    // The table computes a volatile candidate once, for all rows.
    if rows.iter().flatten().chain([comparison]).chain(arguments.iter().map(|(_, argument)| argument)).any(Expr::is_volatile) {
        return Ok(None);
    }
    let correlation = Correlation { arguments };
    let mut placed = Vec::with_capacity(rows.len());
    for row in rows {
        let [cell] = row.as_slice() else { return Ok(None) };
        let mut compared = comparison.clone();
        compared.rewrite(&mut |expression| if matches!(expression, Expr::Column { id, .. } if *id == candidate.id) { *expression = cell.clone(); });
        placed.push(if infallible(&compared) { (Place::Right, cell.clone()) } else { (Place::Above, correlation.substitute(compared)) });
    }
    let placed = parted(placed);
    if placed.above.is_empty() { return Ok(None); }
    let (marked, mark) = if placed.right.is_empty() { (Arc::clone(input), None) } else {
        let read = |index: usize| {
            let mut read = false;
            for expression in placed.right.iter().chain([comparison]) {
                expression.visit(&mut |expression| read |= matches!(expression, Expr::Parameter { index: other, .. } if *other == index));
            }
            read
        };
        let arguments = arguments.iter().filter(|(index, _)| read(*index)).cloned().collect();
        let mark = hidden(ids.next()?, "_mark", output.data_type.clone());
        let table = RelationNode::Values { rows: placed.right.into_iter().map(|cell| vec![cell]).collect() };
        let marked = Relation::new(input.schema().concat(&Schema::new(vec![mark.clone()])?)?, RelationNode::Mark {
            input: Arc::clone(input), dependent: Arc::new(Relation::new(dependent.schema().clone(), table)?), arguments,
            condition: None, comparison: comparison.clone(), output: mark.clone(),
        })?;
        (Arc::new(marked), Some(mark.expression()))
    };
    let Some(listed) = Expr::any_of(mark.into_iter().chain(placed.above).collect()) else { return Ok(None) };
    let listed = if listed.data_type() == output.data_type { listed } else { Expr::Coalesce(vec![listed, Expr::Literal(Value::Null)]) };
    let expressions = input.schema().fields().iter().map(|field| NamedExpr { field: field.clone(), expr: field.expression() })
        .chain([NamedExpr { field: output.clone(), expr: listed }]).collect();
    Ok(Some(Rewrite::to(query, Arc::new(marked.project(expressions)?))))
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

/// Planner strategy for `_id IN (...)` point access (Pass J §3.4, §3.6): rewrites a positive `Mark` filter over
/// a literal/parameter single-column `Values` list (within `SELECTION_LIMIT`) into a balanced equality disjunction
/// that pushes directly into `Scan` and `ScanKeys`.
pub(super) fn id_in_mark_disjunction(child: &Relation, dependent: &Relation, comparison: &Expr) -> Option<Expr> {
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
    Expr::any_of(equalities)
}
