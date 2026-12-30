//! Which expressions can fail for a row, and predicates that keep one from failing for a row that another left out.

#[cfg(verus_keep_ghost)]
use vstd::prelude::verus_spec;

use rtdb_storage_encoding::{logical::{ListKind, LogicalType, ScalarType}, value::Value};
use crate::{AggregateExpr, AggregateFunction, BinaryOp, Expr, UnaryOp, failure_step::{Asks, Operand, never_fails}, test_stages::{Rising, Stage, held_before, in_order, rising}};

#[path = "can_fail_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod can_fail_step;
use can_fail_step::{self as step, Totality};

/// Whether `expression` has a value for every row. False where that is not known.
///
/// Memory that runs out and a query that is cancelled are no failure of a row. A function and a cast say for themselves that
/// they have a value for every argument ([`rtdb_lang::ComputeDispatch::is_total`], [`rtdb_lang::CastPlan::is_total_for`]).
/// [`crate::failure_step::never_fails`] decides each operator.
pub fn infallible(expression: &Expr) -> bool {
    stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || {
        if crate::backfill::shows_backfill(expression) {
            return true;
        }
        match expression {
            Expr::Literal(_)
            | Expr::Column { .. }
            | Expr::Parameter { .. }
            | Expr::Correlated { .. }
            | Expr::DurationLiteral(_) => never_fails(Asks::Nothing, &[]),
            Expr::Unary { op, expr } => {
                let asks = asked_of_one(*op);
                never_fails(asks, &[known(asks, expr)])
            }
            Expr::Binary { op, left, right } => match asked_of_two_kind(*op) {
                Asks::Unknown => never_fails(Asks::Unknown, &[]),
                asks => never_fails(asks, &[known(asks, left), known(asks, right)]),
            },
            Expr::Between { operand, low, high, .. } => never_fails(
                Asks::Bounds,
                &[known(Asks::Bounds, operand), known(Asks::Bounds, low), known(Asks::Bounds, high)],
            ),
            Expr::Field { expr, .. } => never_fails(Asks::Values, &[known(Asks::Values, expr)]),
            Expr::Cast { expr, plan } => {
                let asks = Asks::Cast { total: plan.is_total_for(&expr.data_type()) };
                never_fails(asks, &[known(asks, expr)])
            }
            Expr::Like { expr, pattern, escape, .. }
                if matches!(pattern.as_ref(), Expr::Literal(Value::Utf8(pattern)) if !escapes_its_end(pattern, *escape)) =>
            {
                never_fails(Asks::Texts, &[known(Asks::Texts, expr)])
            }
            Expr::Like { .. } => never_fails(Asks::Unknown, &[]),
            _ => asked(expression).into_iter().all(|(asks, operands)| {
                let operands: Vec<_> = operands.into_iter().map(|operand| known(asks, operand)).collect();
                never_fails(asks, &operands)
            }),
        }
    })
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Truths) == logical,
        (out is Comparison) == (!logical && (distinct || relational)),
        (out is Unknown) == (!logical && !distinct && !relational),
))]
fn binary_demand(logical: bool, distinct: bool, relational: bool) -> Asks {
    if logical { Asks::Truths }
    else if distinct || relational { Asks::Comparison }
    else { Asks::Unknown }
}

fn asked_of_two_kind(op: BinaryOp) -> Asks {
    binary_demand(
        matches!(op, BinaryOp::And | BinaryOp::Or),
        matches!(op, BinaryOp::IsDistinctFrom | BinaryOp::IsNotDistinctFrom),
        op.relation().is_some(),
    )
}

/// What `expression` asks of its operands. A CASE with an operand compares it, and then has one of its values.
fn asked(expression: &Expr) -> Vec<(Asks, Vec<&Expr>)> {
    match expression {
        Expr::SimpleCase { operand, branches, otherwise } => vec![
            (Asks::Comparison, [operand.as_ref()].into_iter().chain(branches.iter().map(|(candidate, _)| candidate)).collect()),
            (Asks::Values, branches.iter().map(|(_, value)| value).chain([otherwise.as_ref()]).collect()),
        ],
        Expr::Unary { op, expr } => vec![(asked_of_one(*op), vec![expr.as_ref()])],
        Expr::Binary { op, left, right } => vec![asked_of_two(*op, left, right)],
        Expr::In { .. } | Expr::Between { .. } | Expr::Like { .. } | Expr::Call { .. } => vec![asked_by_test(expression)],
        _ => vec![asked_of_parts(expression)],
    }
}

/// What an operator over one operand asks of it. An arithmetic one can leave the range of its type.
fn asked_of_one(op: UnaryOp) -> Asks {
    match op {
        UnaryOp::IsNull | UnaryOp::IsNotNull | UnaryOp::IsTrue | UnaryOp::IsFalse | UnaryOp::IsUnknown => Asks::Values,
        UnaryOp::Not => Asks::Truths,
        UnaryOp::Negate | UnaryOp::BitNot => Asks::Unknown,
    }
}

fn asked_of_two<'e>(op: BinaryOp, left: &'e Expr, right: &'e Expr) -> (Asks, Vec<&'e Expr>) {
    match asked_of_two_kind(op) {
        Asks::Unknown => (Asks::Unknown, Vec::new()),
        asks => (asks, vec![left, right]),
    }
}

/// What a membership, a range, a pattern or a function asks of its operands.
fn asked_by_test(expression: &Expr) -> (Asks, Vec<&Expr>) {
    match expression {
        Expr::In { expr, values, .. } => (Asks::Comparison, [expr.as_ref()].into_iter().chain(values).collect()),
        // The symmetric form can compare its bounds with each other.
        Expr::Between { operand, low, high, .. } => (Asks::Bounds, vec![operand, low, high]),
        Expr::Like { expr, pattern, escape, .. } if matches!(pattern.as_ref(),
            Expr::Literal(Value::Utf8(pattern)) if !escapes_its_end(pattern, *escape)) => (Asks::Texts, vec![expr]),
        Expr::Call { dispatch, args, .. } if dispatch.is_total() => (Asks::Texts, args.iter().collect()),
        _ => (Asks::Unknown, Vec::new()),
    }
}

/// What an expression that takes its value from its parts asks of them.
fn asked_of_parts(expression: &Expr) -> (Asks, Vec<&Expr>) {
    match expression {
        Expr::Literal(_) | Expr::Column { .. } | Expr::Parameter { .. } | Expr::Correlated { .. } | Expr::DurationLiteral(_) =>
            (Asks::Nothing, Vec::new()),
        Expr::List(items) | Expr::Coalesce(items) => (Asks::Values, items.iter().collect()),
        // A condition that is no truth value is unknown.
        Expr::Case { branches, otherwise } =>
            (Asks::Values, branches.iter().flat_map(|(condition, value)| [condition, value]).chain([otherwise.as_ref()]).collect()),
        // A member that is absent is NULL, and so is a member of a value that is no record.
        Expr::Field { expr, .. } => (Asks::Values, vec![expr]),
        Expr::Cast { expr, plan } => (Asks::Cast { total: plan.is_total_for(&expr.data_type()) }, vec![expr]),
        Expr::Struct(fields) => (Asks::Values, fields.iter().map(|(_, value)| value).collect()),
        _ => (Asks::Unknown, Vec::new()),
    }
}

/// What the plan says of `operand`, as far as an operator that `asks` so looks at it.
fn known(asks: Asks, operand: &Expr) -> Operand {
    let answers = infallible(operand);
    if !step::type_matters(answers, matches!(asks, Asks::Nothing | Asks::Values | Asks::Unknown)) {
        return Operand { answers, open: true, truth: false, text: false, no_interval: false };
    }
    let data_type = operand.data_type();
    Operand {
        answers, open: open(operand), truth: holds_only(&data_type, &ScalarType::Bool), text: holds_only(&data_type, &ScalarType::Utf8),
        no_interval: holds_no_interval(&data_type),
    }
}

/// Whether `aggregate` has a value for every group. False where that is not known: a sum can leave the range of its type, and
/// so can an extremum of integers shorter than BIGINT, because a row can hold a wider one than its planned type.
pub(crate) fn aggregates_infallibly(aggregate: &AggregateExpr) -> bool {
    use AggregateFunction as A;
    let mut operands = aggregate.argument.iter().chain(&aggregate.filter).chain(aggregate.order_by.iter().map(|order| &order.expr));
    let totality = match aggregate.function {
        A::Count | A::CountStar | A::ArrayAgg => Totality::Always,
        // A binary value may fail geometry admission even when the argument is total.
        A::StExtent | A::StCollect | A::StUnion | A::StMakeLine => Totality::Unknown,
        A::Min | A::Max => Totality::WhereKept { held: keeps(aggregate.argument.as_ref(), |scalar| matches!(scalar,
            ScalarType::Bool | ScalarType::I64 | ScalarType::F32 | ScalarType::F64 | ScalarType::Utf8 | ScalarType::Uuid | ScalarType::DateDay)) },
        A::Every | A::Any => Totality::WhereKept { held: keeps(aggregate.argument.as_ref(), |scalar| *scalar == ScalarType::Bool) },
        _ => Totality::Unknown,
    };
    step::aggregate_answers(aggregate.distinct, operands.all(infallible), totality)
}

/// Whether the argument has one kind of value beside NULL, and `scalars` takes it.
fn keeps(argument: Option<&Expr>, scalars: fn(&ScalarType) -> bool) -> bool {
    argument.is_some_and(|argument| {
        let legs = argument.data_type().legs();
        let kinds: Vec<_> = legs.iter().filter(|leg| !matches!(leg, LogicalType::Null)).collect();
        let kept = kinds.first().is_some_and(|leg| matches!(leg, LogicalType::Scalar(scalar) if scalars(scalar)));
        step::surely_of_type(open(argument), step::sole_kind(kinds.len(), kept))
    })
}

/// Whether each value of the type is a `scalar` or NULL.
fn holds_only(data_type: &LogicalType, scalar: &ScalarType) -> bool {
    data_type.all_legs_match(|leg| step::leg_is(matches!(leg, LogicalType::Null), matches!(leg, LogicalType::Scalar(ty) if ty == scalar)))
}

/// Whether a value of the type holds no interval, at any depth of a list or a struct. A set is refused as an operand of `=`,
/// and an element of unknown type can be either.
fn holds_no_interval(data_type: &LogicalType) -> bool {
    let known = |inner: &LogicalType| step::inner_free(*inner == LogicalType::Nothing, holds_no_interval(inner));
    data_type.all_legs_match(|leg| match leg {
        LogicalType::Null => true,
        LogicalType::Scalar(scalar) => !matches!(scalar, ScalarType::Interval(_) | ScalarType::IntervalMonthDayMicro),
        LogicalType::List { kind: ListKind::List | ListKind::FixedSizeList(_), element } => known(element),
        LogicalType::Struct(fields) => fields.into_iter().all(|(_, field)| known(field)),
        _ => false,
    })
}

/// Whether the type of `expression` does not say what it holds. A parameter can hold any value, whatever its type.
fn open(expression: &Expr) -> bool {
    stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || match expression {
        Expr::Parameter { .. } | Expr::Correlated { .. } => true,
        Expr::List(items) | Expr::Coalesce(items) => any_open(items),
        Expr::Struct(fields) => any_open(fields.iter().map(|(_, value)| value)),
        Expr::Field { expr, .. } => open(expr),
        Expr::Case { branches, otherwise } | Expr::SimpleCase { branches, otherwise, .. } =>
            any_open(branches.iter().map(|(_, value)| value).chain([otherwise.as_ref()])),
        _ => expression.data_type() == LogicalType::Nothing,
    })
}

fn any_open<'e>(expressions: impl IntoIterator<Item = &'e Expr>) -> bool { expressions.into_iter().any(open) }

/// Whether `predicate` has a truth value for every row. AND, OR, NOT, a selection and the condition of a join refuse any
/// other value, and a parameter can hold one. Two such predicates have a truth value together exactly where each has one, so
/// a rule may join conditions and take them apart again.
pub fn decides(predicate: &Expr) -> bool { never_fails(Asks::Truths, &[known(Asks::Truths, predicate)]) }

/// Whether each value that `operand` has is a `scalar` or NULL.
fn of_type(operand: &Expr, scalar: &ScalarType) -> bool {
    step::surely_of_type(open(operand), holds_only(&operand.data_type(), scalar))
}

/// Whether a LIKE pattern ends with an escape that escapes nothing, which LIKE refuses.
fn escapes_its_end(pattern: &str, escape: Option<char>) -> bool {
    pattern.chars().fold(false, |open, ch| step::escape_open(open, Some(ch) == escape))
}

/// `first`, and then `next` for the rows that `first` passes. In an expression whose value is asked for, AND also asks
/// `next` where `first` is unknown, so `first` is tested for true wherever `next` can fail.
pub(crate) fn then(first: Expr, next: Expr) -> Expr {
    let tested = matches!(first, Expr::Unary { op: UnaryOp::IsTrue, .. });
    let first = if step::needs_test(decides(&next), tested) { Expr::unary(UnaryOp::IsTrue, first) } else { first };
    Expr::binary(BinaryOp::And, first, next)
}

/// The tests of one stage joined with `And`.
pub(crate) fn stage_expr(stage: Stage<Expr>) -> Expr {
    stage.rest.into_iter().fold(stage.first, |acc, next| Expr::binary(BinaryOp::And, acc, next))
}

/// One predicate that passes the rows that pass each of `conjuncts`, and fails for no row that an earlier one leaves out.
pub fn tested_in_order(conjuncts: impl IntoIterator<Item = Expr>) -> Option<Expr> {
    conjuncts.into_iter().reduce(then)
}

/// The conjuncts of selections that stood one above the other, each with its stage. A conjunct that can fail is tested only
/// for the rows that those of an earlier stage pass. The conjuncts of one WHERE have one stage.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Tests(Vec<(usize, Expr)>);

impl Tests {
    pub(crate) fn of(predicate: Expr) -> Self { Self(staged_conjuncts(predicate)) }

    /// These tests, and `above` for the rows that pass them.
    pub(crate) fn then(mut self, above: Self) -> Self {
        let first = step::first_above(self.0.iter().map(|(stage, _)| *stage).max());
        self.0.extend(above.0.into_iter().map(|(stage, conjunct)| (step::raised_stage(first, stage), conjunct)));
        self
    }

    /// The tests of the two sides of a join, for a pair of their rows.
    pub(crate) fn beside(mut self, other: Self) -> Self {
        self.0.extend(other.0);
        self
    }

    pub(crate) fn each(&self) -> impl Iterator<Item = &Expr> { self.0.iter().map(|(_, conjunct)| conjunct) }

    pub(crate) fn is_empty(&self) -> bool { self.0.is_empty() }

    pub(crate) fn any(&self, holds: impl Fn(&Expr) -> bool) -> bool { self.each().any(holds) }

    pub(crate) fn map(self, mut change: impl FnMut(Expr) -> Expr) -> Self {
        Self(self.0.into_iter().map(|(stage, conjunct)| (stage, change(conjunct))).collect())
    }

    pub(crate) fn try_map(self, mut change: impl FnMut(Expr) -> Option<Expr>) -> Option<Self> {
        self.0.into_iter().map(|(stage, conjunct)| Some((stage, change(conjunct)?))).collect::<Option<Vec<_>>>().map(Self)
    }

    /// The tests that `rises` holds for, with each that can fail beside or behind one of them, and the rest, which run
    /// first. A test that is false for a row keeps those of its own stage from failing for it.
    pub(crate) fn split(mut self, rises: impl Fn(&Expr) -> bool) -> (Self, Self) {
        self.0.sort_by_key(|(stage, _)| *stage);
        let kinds: Vec<_> = self.0.iter()
            .map(|(stage, conjunct)| Rising { stage: *stage, must: rises(conjunct), fails: !decides(conjunct) }).collect();
        let (mut above, mut below) = (Vec::new(), Vec::new());
        for (test, up) in self.0.into_iter().zip(rising(&kinds)) {
            if up { above.push(test); } else { below.push(test); }
        }
        (Self(above), Self(below))
    }

    /// The tests as one predicate that holds each of them once, a stage behind a test for true of those before it. `of`
    /// reads the same stages back, so a condition that is lifted again and again does not grow.
    pub(crate) fn condition(mut self) -> Option<Expr> {
        self.0.sort_by_key(|(stage, _)| *stage);
        in_order(self.0).map(|ordered| ordered.behind.into_iter().map(stage_expr).fold(stage_expr(ordered.first), then))
    }

    /// Whether one of the tests must run after another.
    pub(crate) fn in_stages(&self) -> bool { self.0.iter().any(|(stage, _)| step::runs_behind(*stage)) }

    /// The tests as conjuncts that may run in any order, and each on its own: in a side of a join or in its condition. One
    /// that can fail holds the tests that a row must pass before it, each once: `n` tests give at most `n * n` copies. So
    /// only the last step of decorrelation writes them, and nothing reads them back into stages.
    pub(crate) fn into_conjuncts(mut self) -> Vec<Expr> {
        self.0.sort_by_key(|(stage, _)| *stage);
        let kinds: Vec<_> = self.0.iter().map(|(stage, conjunct)| (*stage, !decides(conjunct))).collect();
        self.0.iter().zip(held_before(&kinds)).filter_map(|((_, conjunct), held)| {
            if step::stands_alone(held) { return Some(conjunct.clone()); }
            let before = self.0.iter().take(held).map(|(_, test)| test.clone());
            tested_in_order(before.chain([conjunct.clone()])).map(|tested| Expr::unary(UnaryOp::IsTrue, tested))
        }).collect()
    }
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
            // A selection passes the same rows with the test for true and without it, where the operand is a truth value. So
            // an equality comes back as itself, and a join can take it for a key.
            Step::Test(Expr::Unary { op: UnaryOp::IsTrue, expr })
                if step::test_falls(matches!(expr.as_ref(), Expr::Binary { op: BinaryOp::And, .. }), of_type(&expr, &ScalarType::Bool)) =>
                pending.extend([Step::NextStage, Step::Test(*expr)]),
            Step::Test(conjunct) => {
                let after = step::conjunct_stage(decides(&conjunct), stage);
                // What stands before a test for true that stays must be asked before what can fail behind it.
                let fence = matches!(conjunct, Expr::Unary { op: UnaryOp::IsTrue, .. });
                conjuncts.push((after, conjunct));
                stage = step::stage_behind(stage, fence);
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
        let interval = ScalarType::Interval(rtdb_storage_encoding::logical::IntervalUnit::YearMonth);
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
    fn a_comparison_of_lists_fails_only_for_what_they_can_hold() {
        let interval = LogicalType::Scalar(ScalarType::Interval(rtdb_storage_encoding::logical::IntervalUnit::YearMonth));
        let of = |kind, element| LogicalType::List { kind, element: Box::new(element) };
        let equal = |ty: LogicalType| Expr::binary(BinaryOp::Eq, Expr::column(ColumnId(0), ty.clone()), Expr::column(ColumnId(1), ty));
        let number = LogicalType::Scalar(ScalarType::I64).maybe();
        assert!(infallible(&equal(of(ListKind::List, number.clone()))));
        assert!(infallible(&equal(of(ListKind::List, of(ListKind::List, number.clone())))));
        for refused in [of(ListKind::Set, number), of(ListKind::List, interval.clone()), of(ListKind::List, of(ListKind::List, interval)),
            of(ListKind::List, LogicalType::Nothing)] {
            assert!(!infallible(&equal(refused.clone())), "{refused:?}");
        }
    }

    #[test]
    fn what_a_type_or_a_contract_rules_out_cannot_fail() {
        let parameter = |index| Expr::Parameter { index, data_type: LogicalType::Null };
        let cast = |from, to| Expr::cast(column(0, from), rtdb_lang::CastTarget::fixed(LogicalType::Scalar(to))).unwrap();
        let call = |scalar, args: Vec<Expr>| Expr::call(scalar, args).unwrap();
        let bounds = |symmetric| Expr::Between {
            operand: Box::new(column(0, ScalarType::I64)), low: Box::new(parameter(0)), high: Box::new(one()),
            symmetric, order: rtdb_storage_encoding::order::PredicateOrder::Shared,
        };
        let name = || column(0, ScalarType::Utf8);
        for total in [
            Expr::binary(BinaryOp::Eq, column(0, ScalarType::I64), parameter(0)),
            bounds(true),
            Expr::Case { branches: vec![(positive(0), one())], otherwise: Box::new(Expr::Coalesce(vec![column(1, ScalarType::I64), one()])) },
            Expr::Field { expr: Box::new(column(0, ScalarType::I64)), name: "a".into(), data_type: LogicalType::Null },
            cast(ScalarType::I32, ScalarType::I64), cast(ScalarType::I64, ScalarType::Utf8), cast(ScalarType::Uuid, ScalarType::Utf8),
            cast(ScalarType::Bool, ScalarType::I16), cast(ScalarType::U32, ScalarType::I64),
            call(rtdb_lang::ScalarId::Trim, vec![name()]), call(rtdb_lang::ScalarId::Lower, vec![name()]),
        ] { assert!(infallible(&total), "{total:?}"); }
        for partial in [
            Expr::binary(BinaryOp::Lt, parameter(0), parameter(1)),
            Expr::binary(BinaryOp::Lt, Expr::Coalesce(vec![column(0, ScalarType::I64), parameter(0)]), parameter(1)),
            Expr::Case { branches: vec![(divides(0), one())], otherwise: Box::new(one()) },
            cast(ScalarType::I64, ScalarType::I32), cast(ScalarType::U64, ScalarType::I64), cast(ScalarType::Utf8, ScalarType::I64),
            call(rtdb_lang::ScalarId::Substring, vec![name(), one(), one()]),
        ] { assert!(!infallible(&partial), "{partial:?}"); }
    }

    /// (Unrun.)
    #[test]
    fn an_extremum_of_integers_shorter_than_bigint_can_fail() {
        for function in [AggregateFunction::Min, AggregateFunction::Max] {
            for (scalar, total) in [(ScalarType::I8, false), (ScalarType::I16, false), (ScalarType::I32, false), (ScalarType::I64, true),
                (ScalarType::F32, true), (ScalarType::Utf8, true)] {
                let aggregate = AggregateExpr {
                    field: crate::Field {
                        id: ColumnId(1), name: "m".into(), qualifier: None, qualified_only: false, unnamed: false,
                        data_type: LogicalType::Scalar(scalar.clone()).maybe(),
                    },
                    function: function.clone(),
                    argument: Some(column(0, scalar.clone())), distinct: false, filter: None, order_by: Vec::new(),
                };
                assert_eq!(aggregates_infallibly(&aggregate), total, "{function:?} {scalar:?}");
            }
        }
    }

    #[test]
    fn a_predicate_that_can_fail_is_asked_only_where_the_earlier_ones_are_true() {
        let guarded = Expr::binary(BinaryOp::And, Expr::unary(UnaryOp::IsTrue, positive(0)), divides(1));
        assert_eq!(tested_in_order([positive(0), divides(1)]), Some(guarded.clone()));
        assert_eq!(tested_in_order([positive(0), positive(1)]), Some(Expr::binary(BinaryOp::And, positive(0), positive(1))));
        assert_eq!(staged_conjuncts(guarded.clone()), [(0, positive(0)), (1, divides(1))]);
        // A conjunct that stood above another one holds it, and one of the same selection does not.
        let holds = Expr::unary(UnaryOp::IsTrue, guarded);
        let stacked = |below, above| Tests::of(below).then(Tests::of(above)).into_conjuncts();
        assert_eq!(stacked(positive(0), divides(1)), [positive(0), holds]);
        assert_eq!(stacked(positive(0), positive(1)), [positive(0), positive(1)]);
        let both = Expr::binary(BinaryOp::And, positive(0), divides(1));
        assert_eq!(Tests::of(both).into_conjuncts(), [positive(0), divides(1)]);
        // One test that can fail comes back as itself from behind another one.
        let key = Expr::binary(BinaryOp::Eq, column(0, ScalarType::I64), Expr::binary(BinaryOp::Divide, one(), column(1, ScalarType::I64)));
        let staged = Tests::of(key.clone()).then(Tests::of(divides(2)));
        assert_eq!(staged_conjuncts(staged.condition().unwrap()), [(0, key), (1, divides(2))]);
        // What can fail rises with a test beside it, because that one can be false for the row.
        let (above, below) = Tests::of(Expr::binary(BinaryOp::And, divides(1), positive(0))).split(|test| *test == positive(0));
        assert_eq!((above.into_conjuncts(), below.is_empty()), (vec![divides(1), positive(0)], true));
        // What can fail rises with a test below it, and what cannot stays.
        let (above, below) = Tests::of(positive(0)).then(Tests::of(divides(1))).then(Tests::of(positive(2))).split(|test| *test == positive(0));
        assert_eq!((above.into_conjuncts().len(), below.into_conjuncts()), (2, vec![positive(2)]));
    }

    #[test]
    fn stacked_conditions_that_can_fail_do_not_double_at_each_level() {
        let conjuncts = (0..40).fold(Tests::default(), |tests, id| tests.then(Tests::of(divides(id)))).into_conjuncts();
        let mut nodes = 0;
        for conjunct in &conjuncts { conjunct.visit(&mut |_| nodes += 1); }
        assert_eq!(conjuncts.len(), 40);
        assert!(nodes < 40 * 40 * 8);
        // Written as one condition and read again, the tests are the same.
        let mut tests = (0..40).fold(Tests::default(), |tests, id| tests.then(Tests::of(Expr::binary(BinaryOp::And, positive(id), divides(id)))));
        let mut written = tests.condition().unwrap();
        let mut nodes = 0;
        written.visit(&mut |_| nodes += 1);
        assert!(nodes < 40 * 12);
        for _ in 0..30 {
            tests = Tests::of(written.clone());
            assert!(tests.in_stages());
            let again = tests.condition().unwrap();
            let mut read = 0;
            again.visit(&mut |_| read += 1);
            assert!(read <= nodes);
            (written, nodes) = (again, read);
        }
        assert_eq!(staged_conjuncts(Expr::binary(BinaryOp::And, positive(0), divides(1))), [(0, positive(0)), (0, divides(1))]);
    }
}
