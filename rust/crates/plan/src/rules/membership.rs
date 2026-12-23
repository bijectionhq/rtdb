//! `_id IN (…)` over a short list of constants, as a disjunction that a scan can seek by.

use rtdb_value::logical::{LogicalType, ScalarType};
use crate::{BinaryOp, Expr, Relation, RelationNode};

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

/// `None` where there is no clause.
fn balanced_disjunction(clauses: &mut Vec<Expr>) -> Option<Expr> {
    fn build(clauses: &mut std::vec::Drain<'_, Expr>, count: usize) -> Option<Expr> {
        if count <= 1 {
            return clauses.next();
        }
        let left = build(clauses, count / 2)?;
        Some(Expr::binary(BinaryOp::Or, left, build(clauses, count - count / 2)?))
    }
    let count = clauses.len();
    build(&mut clauses.drain(..), count)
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
    balanced_disjunction(&mut equalities)
}
