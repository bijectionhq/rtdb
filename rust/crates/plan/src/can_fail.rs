//! Which expressions can fail for a row, and predicates that keep one from failing for a row that another left out.

use rtdb_value::{logical::{LogicalType, ScalarType}, value::Value};
use crate::{BinaryOp, Expr, ScalarId, UnaryOp};

/// Whether `expression` has a value for every row. False where that is not known.
///
/// Memory that runs out is no failure of a row.
pub(crate) fn infallible(expression: &Expr) -> bool {
    stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || match expression {
        Expr::Literal(_) | Expr::Column { .. } | Expr::Parameter { .. } | Expr::Correlated { .. } | Expr::DurationLiteral(_) => true,
        Expr::List(items) | Expr::Coalesce(items) => items.iter().all(infallible),
        Expr::Struct(fields) => fields.iter().all(|(_, value)| infallible(value)),
        Expr::Unary { op: UnaryOp::IsNull | UnaryOp::IsNotNull | UnaryOp::IsTrue | UnaryOp::IsFalse | UnaryOp::IsUnknown, expr } => infallible(expr),
        Expr::Unary { op: UnaryOp::Not, expr } => truth(expr),
        Expr::Binary { op: BinaryOp::And | BinaryOp::Or, left, right } => truth(left) && truth(right),
        Expr::Binary { op: BinaryOp::IsDistinctFrom | BinaryOp::IsNotDistinctFrom, left, right } => compared([left.as_ref(), right.as_ref()]),
        Expr::Binary { op, left, right } if op.relation().is_some() => compared([left.as_ref(), right.as_ref()]),
        Expr::In { expr, values, .. } => compared(std::iter::once(expr.as_ref()).chain(values)),
        Expr::Between { operand, low, high, .. } => compared([operand.as_ref(), low.as_ref(), high.as_ref()]),
        Expr::Like { expr, pattern, escape, .. } => text(expr) && matches!(pattern.as_ref(),
            Expr::Literal(Value::Utf8(pattern)) if !escapes_its_end(pattern, *escape)),
        Expr::Call { dispatch, args, .. } if matches!(dispatch.scalar_id(), ScalarId::Lower | ScalarId::Upper | ScalarId::Length) =>
            matches!(args.as_slice(), [arg] if text(arg)),
        _ => crate::backfill::shows_backfill(expression),
    })
}

/// Operands that compare with each other for every row. A comparison of two intervals can fail, and a parameter can hold
/// one whatever its type, but then the other operand is none.
fn compared<'a>(operands: impl IntoIterator<Item = &'a Expr>) -> bool {
    operands.into_iter().all(|operand| infallible(operand) && operand.data_type().all_legs_match(|leg| match leg {
        LogicalType::Null => true,
        LogicalType::Scalar(scalar) => !matches!(scalar, ScalarType::Interval(_) | ScalarType::IntervalMonthDayMicro),
        _ => false,
    }))
}

/// An operand of AND, OR or NOT, which refuse a value that is no truth value. A parameter can hold one.
fn truth(operand: &Expr) -> bool {
    typed(operand, &ScalarType::Bool)
}

fn text(operand: &Expr) -> bool { typed(operand, &ScalarType::Utf8) }

fn typed(operand: &Expr, scalar: &ScalarType) -> bool {
    !matches!(operand, Expr::Parameter { .. } | Expr::Correlated { .. }) && infallible(operand)
        && operand.data_type().all_legs_match(|leg| matches!(leg, LogicalType::Null) || matches!(leg, LogicalType::Scalar(ty) if ty == scalar))
}

/// Whether a LIKE pattern ends with an escape that escapes nothing, which LIKE refuses.
fn escapes_its_end(pattern: &str, escape: Option<char>) -> bool {
    let mut chars = pattern.chars();
    while let Some(ch) = chars.next() {
        if Some(ch) == escape && chars.next().is_none() { return true; }
    }
    false
}

/// `first`, and then `next` for the rows that `first` passes. AND alone also asks `next` where `first` is unknown, so
/// `first` is tested for true wherever `next` can fail.
fn then(first: Expr, next: Expr) -> Expr {
    let first = if infallible(&next) || matches!(first, Expr::Unary { op: UnaryOp::IsTrue, .. }) { first }
        else { Expr::unary(UnaryOp::IsTrue, first) };
    Expr::binary(BinaryOp::And, first, next)
}

/// One predicate that passes the rows that pass each of `conjuncts`, and fails for no row that an earlier one leaves out.
pub fn tested_in_order(conjuncts: impl IntoIterator<Item = Expr>) -> Option<Expr> {
    conjuncts.into_iter().reduce(then)
}

/// The conjuncts of a selection, each with its stage. A conjunct that can fail must be tested after those of an earlier
/// stage. The conjuncts of one WHERE have one stage, so that they may be tested in any order.
pub(crate) fn staged_conjuncts(predicate: Expr) -> Vec<(usize, Expr)> {
    enum Step { Test(Expr), NextStage }
    let (mut stage, mut conjuncts) = (0, Vec::new());
    let mut pending = vec![Step::Test(predicate)];
    while let Some(step) = pending.pop() {
        match step {
            Step::NextStage => stage += 1,
            Step::Test(Expr::Binary { op: BinaryOp::And, left, right }) => pending.extend([Step::Test(*right), Step::Test(*left)]),
            // A selection passes the same rows with the test for true and without it.
            Step::Test(Expr::Unary { op: UnaryOp::IsTrue, expr })
                if matches!(expr.as_ref(), Expr::Binary { op: BinaryOp::And, .. }) || infallible(&expr) =>
                pending.extend([Step::NextStage, Step::Test(*expr)]),
            Step::Test(conjunct) => {
                let after = if infallible(&conjunct) { 0 } else { stage };
                // What stands before a test for true that stays must be asked before what can fail behind it.
                let fence = matches!(conjunct, Expr::Unary { op: UnaryOp::IsTrue, .. });
                conjuncts.push((after, conjunct));
                stage += usize::from(fence);
            }
        }
    }
    conjuncts
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ColumnId;

    fn column(id: u32, scalar: ScalarType) -> Expr { Expr::column(ColumnId(id), LogicalType::Scalar(scalar).maybe()) }
    fn one() -> Expr { Expr::Literal(Value::I64(1)) }
    fn positive(id: u32) -> Expr { Expr::binary(BinaryOp::Gt, column(id, ScalarType::I64), one()) }
    fn divides(id: u32) -> Expr {
        Expr::binary(BinaryOp::Gt, Expr::binary(BinaryOp::Divide, one(), column(id, ScalarType::I64)), one())
    }

    #[test]
    fn comparisons_of_scalars_cannot_fail_and_arithmetic_and_intervals_can() {
        let interval = ScalarType::Interval(rtdb_value::logical::IntervalUnit::YearMonth);
        assert!(infallible(&positive(0)));
        assert!(infallible(&Expr::binary(BinaryOp::Eq, column(0, ScalarType::I64), column(1, ScalarType::Utf8))));
        assert!(!infallible(&divides(0)));
        assert!(!infallible(&Expr::binary(BinaryOp::Lt, column(0, interval.clone()), column(1, interval))));
        assert!(!infallible(&Expr::unary(UnaryOp::Not, column(0, ScalarType::I64))));
        let like = |pattern: &str| Expr::Like {
            expr: Box::new(column(0, ScalarType::Utf8)), pattern: Box::new(Expr::Literal(Value::Utf8(pattern.into()))),
            escape: Some('!'), case_insensitive: false, negated: false,
        };
        assert!(infallible(&like("a!%%")) && infallible(&like("a!!")) && !infallible(&like("a!")));
    }

    #[test]
    fn a_predicate_that_can_fail_is_asked_only_where_the_earlier_ones_are_true() {
        let guarded = Expr::binary(BinaryOp::And, Expr::unary(UnaryOp::IsTrue, positive(0)), divides(1));
        assert_eq!(tested_in_order([positive(0), divides(1)]), Some(guarded.clone()));
        assert_eq!(tested_in_order([positive(0), positive(1)]), Some(Expr::binary(BinaryOp::And, positive(0), positive(1))));
        assert_eq!(staged_conjuncts(guarded), [(0, positive(0)), (1, divides(1))]);
        assert_eq!(staged_conjuncts(Expr::binary(BinaryOp::And, positive(0), divides(1))), [(0, positive(0)), (0, divides(1))]);
    }
}
