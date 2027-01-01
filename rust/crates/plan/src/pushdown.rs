use rtdb_value::error::Result;

use crate::{ColumnId, Expr, Field, NamedExpr, PhysicalOperator, Schema};
use crate::{
    backfill::passes_rows,
    filter_carry::{Carry, JoinTerm, Operator, build_operand, carry, hands_down, join_term, key_slots, source_column},
    join_push::filter_passes, physical_step::is_whole_sort,
};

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
        let copied = self.computed.iter().find(|named| named.field.id == id)
            .and_then(|named| named.expr.direct_column_id());
        let reached = source_column(self.carry, id, copied)?;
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
        Op::Project { expressions } | Op::Rename { expressions, .. } =>
            (Operator::Project { copies: passes_rows(expressions) }, expressions),
        Op::Aggregate { groups, .. } => (Operator::Aggregate, groups),
        _ => (input_operator(operator, child), &[]),
    };
    let carry = carry(over);
    let computed = crate::filter_carry::computed_step(carry, computed, &[]);
    FilterCarry { carry, output, computed }
}

fn pass_through_operator(operator: &PhysicalOperator<'_>) -> Operator {
    use PhysicalOperator as Op;
    match operator {
        Op::Filter { .. } => Operator::Filter,
        Op::Sort { .. } => Operator::Sort { bounded: false },
        Op::SortLimit { offset, fetch, .. } =>
            Operator::Sort { bounded: !is_whole_sort(offset.is_some(), fetch.is_some()) },
        _ => set_operator(operator),
    }
}

fn set_operator(operator: &PhysicalOperator<'_>) -> Operator {
    use PhysicalOperator as Op;
    match operator {
        Op::Distinct => Operator::Distinct,
        Op::Set { .. } => Operator::Set,
        Op::Unnest { .. } => Operator::Unnest,
        _ => Operator::Other,
    }
}

pub use crate::relation::relation_node::probe_scan;

pub fn join_key_bound(expr: &Expr) -> usize {
    let Expr::Binary { op, left, right } = expr else { return key_slots(None) };
    key_slots(match join_term(*op, left.as_ref(), right.as_ref()) {
        JoinTerm::Both(a, b) => Some((join_key_bound(a), join_key_bound(b))),
        JoinTerm::Equality(_) | JoinTerm::Other => None,
    })
}

fn probe_field<'a>(candidate: &Expr, expression: &Expr, build: &Schema, probe: &'a Schema) -> Option<&'a Field> {
    let field = probe.get(candidate.direct_column_id()?)?;
    let columns = expression.referenced_columns();
    build_operand(columns.len(), columns.iter().all(|id| build.get(*id).is_some())).then_some(field)
}

pub fn visit_join_keys(expr: &Expr, build: &Schema, probe: &Schema,
    mut accept: impl FnMut(&Expr, &Field) -> Result<bool>,
) -> Result<()> {
    fn visit(expr: &Expr, build: &Schema, probe: &Schema,
        accept: &mut impl FnMut(&Expr, &Field) -> Result<bool>,
    ) -> Result<()> {
        let Expr::Binary { op, left, right } = expr else { return Ok(()) };
        match join_term(*op, left.as_ref(), right.as_ref()) {
            JoinTerm::Both(left, right) => {
                visit(left, build, probe, accept)?;
                visit(right, build, probe, accept)?;
            }
            JoinTerm::Equality(pairs) => visit_equality(pairs, build, probe, accept)?,
            JoinTerm::Other => {}
        }
        Ok(())
    }
    visit(expr, build, probe, &mut accept)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{BinaryOp, SetOperator};
    use rtdb_storage_encoding::logical::{LogicalType, ScalarType};

    fn columns(ids: [u32; 2]) -> Schema {
        Schema::new(ids.map(|id| Field { id: ColumnId(id), name: format!("c{id}"), qualifier: None, qualified_only: false,
            unnamed: false, data_type: LogicalType::Scalar(ScalarType::I64) }).to_vec()).unwrap()
    }

    #[test]
    fn a_disjunction_cannot_supply_independent_join_keys() {
        let build = columns([1, 2]);
        let probe = columns([3, 4]);
        let equality = |a, b| Expr::binary(BinaryOp::Eq,
            build.get(ColumnId(a)).unwrap().expression(), probe.get(ColumnId(b)).unwrap().expression());
        let condition = Expr::binary(BinaryOp::Or, equality(1, 3), equality(2, 4));
        assert_eq!(join_key_bound(&condition), 1);
        visit_join_keys(&condition, &build, &probe, |_, _| panic!("neither equality is required")).unwrap();
    }

    #[test]
    fn only_a_build_expression_against_a_probe_column_supplies_a_key() {
        let build = columns([1, 2]);
        let probe = columns([3, 4]);
        let left = build.get(ColumnId(1)).unwrap().expression();
        let right = probe.get(ColumnId(3)).unwrap().expression();
        let mixed = Expr::binary(BinaryOp::Add, left.clone(), right.clone());
        let constant = Expr::Literal(rtdb_storage_encoding::value::Value::I64(1));
        let equal = |expr| Expr::binary(BinaryOp::Eq, right.clone(), expr);
        let condition = Expr::binary(BinaryOp::And, equal(left.clone()),
            Expr::binary(BinaryOp::And, equal(constant), equal(mixed)));
        assert_eq!(join_key_bound(&condition), 3);
        let mut keys = Vec::new();
        visit_join_keys(&condition, &build, &probe, |expr, field| {
            keys.push((expr.clone(), field.id));
            Ok(true)
        }).unwrap();
        assert_eq!(keys, vec![(left, ColumnId(3))]);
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

fn input_operator(operator: &PhysicalOperator<'_>, child: usize) -> Operator {
    use PhysicalOperator as Op;
    match operator {
        Op::Join { kind, .. } => Operator::Join { passes: filter_passes(*kind, child == 0) },
        Op::Extend { expressions } => Operator::Extend { copies: expressions.iter().all(NamedExpr::is_positional) },
        _ => pass_through_operator(operator),
    }
}

fn visit_equality(
    pairs: [(&Expr, &Expr); 2], build: &Schema, probe: &Schema,
    accept: &mut impl FnMut(&Expr, &Field) -> Result<bool>,
) -> Result<()> {
    for (expression, candidate) in pairs {
        let accepted = probe_field(candidate, expression, build, probe).map(|field| accept(expression, field));
        if !crate::filter_carry::try_other_side(accepted)? { break; }
    }
    Ok(())
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn equality_stops_on_acceptance_or_error() {
    use crate::filter_carry::try_other_side;
    assert_eq!(try_other_side::<u8>(None), Ok(true));
    assert_eq!(try_other_side::<u8>(Some(Ok(true))), Ok(false));
    assert_eq!(try_other_side(Some(Err(7))), Err(7));
}
