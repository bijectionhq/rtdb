//! Which expressions can fail for a row, and predicates that keep one from failing for a row that another left out.

use rtdb_value::{logical::{LogicalType, ScalarType}, value::Value};
use crate::{AggregateExpr, AggregateFunction, BinaryOp, Expr, UnaryOp};

/// Whether `expression` has a value for every row. False where that is not known.
///
/// Memory that runs out and a query that is cancelled are no failure of a row. A function and a cast say for themselves that
/// they have a value for every argument ([`rtdb_lang::ComputeDispatch::is_total`], [`rtdb_lang::CastPlan::is_total_for`]).
pub(crate) fn infallible(expression: &Expr) -> bool {
    stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || match expression {
        Expr::Literal(_) | Expr::Column { .. } | Expr::Parameter { .. } | Expr::Correlated { .. } | Expr::DurationLiteral(_) => true,
        Expr::List(items) | Expr::Coalesce(items) => items.iter().all(infallible),
        Expr::Case { branches, otherwise } =>
            branches.iter().all(|(condition, value)| infallible(condition) && infallible(value)) && infallible(otherwise),
        Expr::SimpleCase { operand, branches, otherwise } => compared(operand, branches.iter().map(|(candidate, _)| candidate))
            && branches.iter().all(|(_, value)| infallible(value)) && infallible(otherwise),
        // A member that is absent is NULL, and so is a member of a value that is no record.
        Expr::Field { expr, .. } => infallible(expr),
        Expr::Cast { expr, plan } => !open(expr) && infallible(expr) && plan.is_total_for(&expr.data_type()),
        Expr::Struct(fields) => fields.iter().all(|(_, value)| infallible(value)),
        Expr::Unary { op: UnaryOp::IsNull | UnaryOp::IsNotNull | UnaryOp::IsTrue | UnaryOp::IsFalse | UnaryOp::IsUnknown, expr } => infallible(expr),
        Expr::Unary { op: UnaryOp::Not, expr } => truth(expr),
        Expr::Binary { op: BinaryOp::And | BinaryOp::Or, left, right } => truth(left) && truth(right),
        Expr::Binary { op: BinaryOp::IsDistinctFrom | BinaryOp::IsNotDistinctFrom, left, right } => compared(left, [right.as_ref()]),
        Expr::Binary { op, left, right } if op.relation().is_some() => compared(left, [right.as_ref()]),
        Expr::In { expr, values, .. } => compared(expr, values),
        // The symmetric form can compare its bounds with each other.
        Expr::Between { operand, low, high, .. } => compared(operand, [low.as_ref(), high.as_ref()]) && !(open(low) && open(high)),
        Expr::Like { expr, pattern, escape, .. } => text(expr) && matches!(pattern.as_ref(),
            Expr::Literal(Value::Utf8(pattern)) if !escapes_its_end(pattern, *escape)),
        Expr::Call { dispatch, args, .. } if dispatch.is_total() => args.iter().all(text),
        _ => crate::backfill::shows_backfill(expression),
    })
}

/// Whether `aggregate` has a value for every group. False where that is not known: a sum can leave the range of its type.
pub(crate) fn aggregates_infallibly(aggregate: &AggregateExpr) -> bool {
    use AggregateFunction as A;
    let mut operands = aggregate.argument.iter().chain(&aggregate.filter).chain(aggregate.order_by.iter().map(|order| &order.expr));
    let holds = |scalars: fn(&ScalarType) -> bool| aggregate.argument.as_ref().is_some_and(|argument| {
        let legs = argument.data_type().legs();
        let mut kinds = legs.iter().filter(|leg| !matches!(leg, LogicalType::Null));
        !open(argument) && kinds.next().is_none_or(|leg| matches!(leg, LogicalType::Scalar(scalar) if scalars(scalar))) && kinds.next().is_none()
    });
    !aggregate.distinct && operands.all(infallible) && match aggregate.function {
        A::Count | A::CountStar | A::ArrayAgg => true,
        A::Min | A::Max => holds(|scalar| matches!(scalar, ScalarType::Bool | ScalarType::I8 | ScalarType::I16 | ScalarType::I32
            | ScalarType::I64 | ScalarType::F32 | ScalarType::F64 | ScalarType::Utf8 | ScalarType::Uuid | ScalarType::DateDay)),
        A::Every | A::Any => holds(|scalar| *scalar == ScalarType::Bool),
        _ => false,
    }
}

/// Whether `operand` compares with each of `others` for every row. Only a comparison of two intervals can fail. A type that
/// is no interval rules one out, except in an open expression, so two open ones do not compare for every row.
fn compared<'a>(operand: &'a Expr, others: impl IntoIterator<Item = &'a Expr>) -> bool {
    let no_interval = |operand: &Expr| infallible(operand) && operand.data_type().all_legs_match(|leg| match leg {
        LogicalType::Null => true,
        LogicalType::Scalar(scalar) => !matches!(scalar, ScalarType::Interval(_) | ScalarType::IntervalMonthDayMicro),
        _ => false,
    });
    let open_operand = open(operand);
    no_interval(operand) && others.into_iter().all(|other| no_interval(other) && !(open_operand && open(other)))
}

/// Whether the type of `expression` does not say what it holds. A parameter can hold any value, whatever its type.
fn open(expression: &Expr) -> bool {
    stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || match expression {
        Expr::Parameter { .. } | Expr::Correlated { .. } => true,
        Expr::List(items) | Expr::Coalesce(items) => items.iter().any(open),
        Expr::Struct(fields) => fields.iter().any(|(_, value)| open(value)),
        Expr::Field { expr, .. } => open(expr),
        Expr::Case { branches, otherwise } | Expr::SimpleCase { branches, otherwise, .. } =>
            branches.iter().any(|(_, value)| open(value)) || open(otherwise),
        _ => expression.data_type() == LogicalType::Nothing,
    })
}

/// An operand of AND, OR or NOT, which refuse a value that is no truth value. A parameter can hold one.
fn truth(operand: &Expr) -> bool {
    typed(operand, &ScalarType::Bool)
}

fn text(operand: &Expr) -> bool { typed(operand, &ScalarType::Utf8) }

fn typed(operand: &Expr, scalar: &ScalarType) -> bool {
    !open(operand) && infallible(operand)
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

/// `tests`, and behind them the conjuncts of `predicate`, which stood above them. The answer may be tested in any order, and
/// each of it on its own: a conjunct that can fail holds the tests that must pass before it. A row passes all of the answer
/// where it passes `tests` and `predicate`, and no conjunct fails for a row that a test before it leaves out.
pub(crate) fn tested_after(tests: Vec<Expr>, predicate: Expr) -> Vec<Expr> {
    let mut tested: Vec<(usize, Expr)> = tests.into_iter().map(|test| (0, test)).collect();
    for (stage, conjunct) in staged_conjuncts(predicate) {
        // Stage 0 is that of `tests`.
        let stage = stage.saturating_add(1);
        let before: Vec<Expr> = if infallible(&conjunct) { Vec::new() } else {
            tested.iter().filter(|(earlier, _)| *earlier < stage).map(|(_, test)| test.clone()).collect()
        };
        let conjunct = if before.is_empty() { Some(conjunct) }
            else { tested_in_order(before.into_iter().chain([conjunct])).map(|guarded| Expr::unary(UnaryOp::IsTrue, guarded)) };
        tested.extend(conjunct.map(|conjunct| (stage, conjunct)));
    }
    tested.into_iter().map(|(_, test)| test).collect()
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
    fn what_a_type_or_a_contract_rules_out_cannot_fail() {
        let parameter = |index| Expr::Parameter { index, data_type: LogicalType::Null };
        let cast = |from, to| Expr::cast(column(0, from), rtdb_lang::CastTarget::fixed(LogicalType::Scalar(to))).unwrap();
        let call = |scalar, args: Vec<Expr>| Expr::call(scalar, args).unwrap();
        let bounds = |symmetric| Expr::Between {
            operand: Box::new(column(0, ScalarType::I64)), low: Box::new(parameter(0)), high: Box::new(one()),
            symmetric, order: rtdb_value::order::PredicateOrder::Shared,
        };
        let name = || column(0, ScalarType::Utf8);
        for total in [
            Expr::binary(BinaryOp::Eq, column(0, ScalarType::I64), parameter(0)),
            bounds(true),
            Expr::Case { branches: vec![(positive(0), one())], otherwise: Box::new(Expr::Coalesce(vec![column(1, ScalarType::I64), one()])) },
            Expr::Field { expr: Box::new(column(0, ScalarType::I64)), name: "a".into(), data_type: LogicalType::Null },
            cast(ScalarType::I32, ScalarType::I64), cast(ScalarType::I64, ScalarType::Utf8), cast(ScalarType::Uuid, ScalarType::Utf8),
            call(rtdb_lang::ScalarId::Trim, vec![name()]), call(rtdb_lang::ScalarId::Lower, vec![name()]),
        ] { assert!(infallible(&total), "{total:?}"); }
        for partial in [
            Expr::binary(BinaryOp::Lt, parameter(0), parameter(1)),
            Expr::binary(BinaryOp::Lt, Expr::Coalesce(vec![column(0, ScalarType::I64), parameter(0)]), parameter(1)),
            Expr::Case { branches: vec![(divides(0), one())], otherwise: Box::new(one()) },
            cast(ScalarType::I64, ScalarType::I32), cast(ScalarType::Utf8, ScalarType::I64),
            call(rtdb_lang::ScalarId::Substring, vec![name(), one(), one()]),
        ] { assert!(!infallible(&partial), "{partial:?}"); }
    }

    #[test]
    fn a_predicate_that_can_fail_is_asked_only_where_the_earlier_ones_are_true() {
        let guarded = Expr::binary(BinaryOp::And, Expr::unary(UnaryOp::IsTrue, positive(0)), divides(1));
        assert_eq!(tested_in_order([positive(0), divides(1)]), Some(guarded.clone()));
        assert_eq!(tested_in_order([positive(0), positive(1)]), Some(Expr::binary(BinaryOp::And, positive(0), positive(1))));
        assert_eq!(staged_conjuncts(guarded.clone()), [(0, positive(0)), (1, divides(1))]);
        // A conjunct that stood above another one holds it, and one of the same selection does not.
        let holds = Expr::unary(UnaryOp::IsTrue, guarded);
        assert_eq!(tested_after(vec![positive(0)], divides(1)), [positive(0), holds]);
        assert_eq!(tested_after(vec![positive(0)], positive(1)), [positive(0), positive(1)]);
        assert_eq!(tested_after(Vec::new(), Expr::binary(BinaryOp::And, positive(0), divides(1))), [positive(0), divides(1)]);
        assert_eq!(staged_conjuncts(Expr::binary(BinaryOp::And, positive(0), divides(1))), [(0, positive(0)), (0, divides(1))]);
    }
}
