use rtdb_value::error::Result;

use crate::{BinaryOp, ColumnId, Expr, Field, NamedExpr, PhysicalOperator, Relation, RelationNode, Scan, Schema};
use crate::{backfill::passes_rows, filter_carry::{Carry, Operator, carry, hands_down}, join_push::filter_passes};

/// The key filters of a join above that one input of an operator may use.
pub struct FilterCarry<'a> {
    carry: Carry,
    /// The columns of the operator.
    output: &'a Schema,
    /// The outputs that a projection, a rename or a grouping computes.
    computed: &'a [NamedExpr],
}

impl FilterCarry<'_> {
    /// The column of `input` that a filter on column `id` of the operator reaches, if it reaches one.
    pub fn column(&self, id: ColumnId, input: &Schema) -> Option<ColumnId> {
        let reached = match self.carry {
            Carry::Copied => self.computed.iter().find(|named| named.field.id == id)?.expr.direct_column_id()?,
            Carry::Nothing | Carry::SameColumn | Carry::SamePlace => id,
        };
        hands_down(self.carry, self.output.position(id), input.position(reached)).then_some(reached)
    }
}

/// Which key filters pass from an operator with the columns `output` to its input `child`.
///
/// `filter_carry` decides it for each operator, and `join_push::filter_passes` for a join. A condition, a list or a total
/// that fails only on rows left out raises nothing. A group is left out whole, because the filter answers for the group key
/// up to equality.
pub fn filter_carry<'a>(operator: &PhysicalOperator<'a>, child: usize, output: &'a Schema) -> FilterCarry<'a> {
    use PhysicalOperator as Op;
    let (over, computed): (Operator, &'a [NamedExpr]) = match operator {
        Op::Join { kind, .. } => (Operator::Join { passes: filter_passes(*kind, child == 0) }, &[]),
        Op::Filter { .. } => (Operator::Filter, &[]),
        Op::Sort { .. } => (Operator::Sort { bounded: false }, &[]),
        Op::SortLimit { offset, fetch, .. } => (Operator::Sort { bounded: offset.is_some() || fetch.is_some() }, &[]),
        Op::Distinct => (Operator::Distinct, &[]),
        Op::Set { .. } => (Operator::Set, &[]),
        Op::Unnest { .. } => (Operator::Unnest, &[]),
        Op::Extend { expressions } => (Operator::Extend { copies: expressions.iter().all(NamedExpr::is_positional) }, &[]),
        Op::Project { expressions } | Op::Rename { expressions, .. } =>
            (Operator::Project { copies: passes_rows(expressions) }, expressions),
        Op::Aggregate { groups, .. } => (Operator::Aggregate, groups),
        Op::Limit { .. } | Op::Window { .. } | Op::Ordinality { .. } | Op::Mark { .. } | Op::Apply { .. }
        | Op::Let { .. } | Op::Effect { .. } | Op::PatchGaps { .. }
        | Op::Values { .. } | Op::LiteralPages { .. } | Op::ArrowLiteralPages { .. } | Op::List { .. }
        | Op::ColumnTable { .. } | Op::Scan { .. } | Op::Reference { .. } => (Operator::Other, &[]),
    };
    FilterCarry { carry: carry(over), output, computed }
}

/// The one scan whose rows the probe side passes on unmerged, if it is one.
pub fn probe_scan(mut relation: &Relation) -> Option<&Scan> {
    loop {
        relation = match relation.node() {
            RelationNode::Scan(scan) => return Some(scan),
            RelationNode::Filter { input, .. } | RelationNode::Project { input, .. }
            | RelationNode::Rename { input, .. } | RelationNode::Extend { input, .. } => input,
            _ => return None,
        };
    }
}

pub fn join_key_bound(expr: &Expr) -> usize {
    match expr {
        Expr::Binary { op: BinaryOp::And, left, right } => join_key_bound(left).saturating_add(join_key_bound(right)),
        _ => 1,
    }
}

pub fn visit_join_keys(expr: &Expr, build: &Schema, probe: &Schema,
    mut accept: impl FnMut(&Expr, &Field) -> Result<bool>,
) -> Result<()> {
    fn visit(expr: &Expr, build: &Schema, probe: &Schema,
        accept: &mut impl FnMut(&Expr, &Field) -> Result<bool>,
    ) -> Result<()> {
        match expr {
            Expr::Binary { op: BinaryOp::And, left, right } => {
                visit(left, build, probe, accept)?;
                visit(right, build, probe, accept)?;
            }
            Expr::Binary { op: BinaryOp::Eq, left, right } => {
                for (expression, candidate) in [(left.as_ref(), right.as_ref()), (right.as_ref(), left.as_ref())] {
                    let Expr::Column { id, .. } = candidate else { continue; };
                    let Some(field) = probe.get(*id) else { continue; };
                    let columns = expression.referenced_columns();
                    if columns.is_empty() || columns.iter().any(|id| build.get(*id).is_none()) { continue; }
                    if accept(expression, field)? { break; }
                }
            }
            _ => {}
        }
        Ok(())
    }
    visit(expr, build, probe, &mut accept)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SetOperator;
    use rtdb_value::logical::{LogicalType, ScalarType};

    fn columns(ids: [u32; 2]) -> Schema {
        Schema::new(ids.map(|id| Field { id: ColumnId(id), name: format!("c{id}"), qualifier: None, qualified_only: false,
            unnamed: false, data_type: LogicalType::Scalar(ScalarType::I64) }).to_vec()).unwrap()
    }

    /// `EXCEPT` compares its inputs by place. A filter for column 1 that reached column 1 of an input with the columns the
    /// other way round would leave out right rows by the wrong value, and the left ones that they match would come back.
    #[test]
    fn a_filter_crosses_a_set_operation_only_at_its_own_place() {
        let output = columns([1, 2]);
        for operator in [SetOperator::Union, SetOperator::Intersect, SetOperator::Except] {
            let carry = filter_carry(&PhysicalOperator::Set { operator, all: true }, 1, &output);
            assert_eq!(carry.column(ColumnId(1), &columns([1, 2])), Some(ColumnId(1)));
            assert_eq!(carry.column(ColumnId(1), &columns([2, 1])), None);
            assert_eq!(carry.column(ColumnId(1), &columns([3, 4])), None);
        }
        let distinct = filter_carry(&PhysicalOperator::Distinct, 0, &output);
        assert_eq!(distinct.column(ColumnId(2), &output), Some(ColumnId(2)));
    }
}
