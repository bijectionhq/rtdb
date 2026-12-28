//! A predicate over the composed tuples of a join, tested after matching.
//!
//! It follows SQL: a comparison with null is unknown, `Not` keeps it unknown, and only a true predicate keeps a tuple,
//! so an unmatched left partner passes no comparison and `IsNull` asks for it. A condition that restricts which partners
//! match belongs to the relation's own read instead, because under a left join the two answer differently. Computed scalar
//! predicates evaluate through [`ScalarExpr`](super::tuple_expr::ScalarExpr) and propagate checked arithmetic or cast errors.
use super::tuple_expr::{Kind, MAX_EXPR_DEPTH, ScalarError, ScalarExpr, compare_truth, connective::Connective, is_comparable_scalar};
use crate::{errors::INVALID_PREDICATE, filter::Compare, model::{MAX_FILTER_TERMS, Value}};
use {rtdb_value::error::{Anomaly, Result}, rtdb_scalar::truth};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod predicate_step;

/// What a column compares with. Both sides share one codec, which the caller has agreed before any read.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Operand<C> {
    Value(Value),
    Column(C),
}

/// A predicate over columns named by `C`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TuplePredicate<C> {
    Compare { left: C, op: Compare, right: Operand<C> },
    /// A computed boolean scalar expression evaluated under exact IR semantics.
    Expr(ScalarExpr<C>),
    All(Vec<Self>),
    Any(Vec<Self>),
    Not(Box<Self>),
}

impl<C> TuplePredicate<C> {
    /// Whether every tuple passes without a test.
    pub fn is_trivial(&self) -> bool {
        predicate_step::is_trivial(match self {
            Self::All(terms) => Some(terms.len()),
            _ => None,
        })
    }

    /// Refuses a predicate of more terms than a row filter may hold, excessive nesting
    /// depth, or an invalid scalar expression.
    pub fn check(&self) -> Result<()> {
        let mut terms = 0usize;
        self.check_within(&mut terms, 1)
    }

    fn check_within(&self, terms: &mut usize, depth: usize) -> Result<()> {
        check_size(terms, depth)?;
        let below = predicate_step::nested_depth(depth);
        match self {
            Self::Compare { right, .. } => check_operand(right),
            Self::Expr(expr) => expr.check_depth(depth).map_err(ScalarError::into_anomaly),
            Self::All(children) | Self::Any(children) => {
                children.iter().try_for_each(|child| child.check_within(terms, below))
            }
            Self::Not(term) => term.check_within(terms, below),
        }
    }

    /// Whether the predicate can fail for a tuple, where `kinds` says what a column can hold ([`ScalarExpr::can_fail`]).
    pub fn can_fail(&self, kinds: &impl Fn(&C) -> Kind) -> bool {
        match self {
            Self::Compare { left, right, .. } => predicate_step::comparison_fails(kinds(left).compares(match right {
                Operand::Value(value) => Kind::of_value(value),
                Operand::Column(column) => kinds(column),
            })),
            Self::Expr(expr) => expr.can_fail_as_truth(kinds),
            Self::All(terms) | Self::Any(terms) => terms.iter().any(|term| term.can_fail(kinds)),
            Self::Not(term) => term.can_fail(kinds),
        }
    }

    /// Every column the predicate names, with repeats.
    pub fn columns(&self) -> Vec<&C> {
        match self {
            Self::Compare { left, right, .. } => match right {
                Operand::Column(right) => vec![left, right],
                Operand::Value(_) => vec![left],
            },
            Self::Expr(expr) => expr.columns(),
            Self::All(terms) | Self::Any(terms) => terms.iter().flat_map(Self::columns).collect(),
            Self::Not(term) => term.columns(),
        }
    }

    /// The same predicate with each column named by `name`.
    pub fn map<D>(self, name: &impl Fn(C) -> D) -> TuplePredicate<D> {
        match self {
            Self::Compare { left, op, right } => TuplePredicate::Compare {
                left: name(left),
                op,
                right: match right {
                    Operand::Value(value) => Operand::Value(value),
                    Operand::Column(column) => Operand::Column(name(column)),
                },
            },
            Self::Expr(expr) => TuplePredicate::Expr(expr.map(name)),
            Self::All(terms) => TuplePredicate::All(terms.into_iter().map(|term| term.map(name)).collect()),
            Self::Any(terms) => TuplePredicate::Any(terms.into_iter().map(|term| term.map(name)).collect()),
            Self::Not(term) => TuplePredicate::Not(Box::new(term.map(name))),
        }
    }

    /// The conjuncts whose conjunction is the predicate, nested `All`s opened.
    pub fn conjuncts(self) -> Vec<Self> {
        match self {
            Self::All(terms) => terms.into_iter().flat_map(Self::conjuncts).collect(),
            term => vec![term],
        }
    }

    /// The predicate's SQL truth, `None` where it is unknown. An absent field or partner resolves to null.
    /// A term that decides a connective decides it also beside one that fails, in every order.
    fn truth<'v>(&self, value: &impl Fn(&C) -> &'v Value) -> std::result::Result<Option<bool>, ScalarError> {
        match self {
            Self::Compare { left, op, right } => {
                let right = match right {
                    Operand::Value(constant) => constant,
                    Operand::Column(column) => value(column),
                };
                compare_truth(*op, value(left), right)
            }
            Self::Expr(expr) => expr.truth(value),
            Self::All(terms) => connected(Connective::and(), terms.iter().map(|term| term.truth(value))),
            Self::Any(terms) => connected(Connective::or(), terms.iter().map(|term| term.truth(value))),
            Self::Not(term) => Ok(truth::not(term.truth(value)?)),
        }
    }

    /// Whether the tuple whose columns `value` resolves passes, propagating checked scalar errors.
    /// One of the [`Self::conjuncts`] that is false or unknown drops the tuple, also beside one that fails. So the tuple fails
    /// only where a conjunct fails and every other one is true, and a join can test them in stages and in any order.
    pub fn holds_checked<'v>(&self, value: &impl Fn(&C) -> &'v Value) -> std::result::Result<bool, ScalarError> {
        match self {
            Self::All(terms) => {
                let held = connected(Connective::and(), terms.iter().map(|term| term.holds_checked(value).map(Some)))?;
                Ok(predicate_step::keeps(held))
            }
            Self::Expr(expr) => expr.keeps(value),
            term => Ok(predicate_step::keeps(term.truth(value)?)),
        }
    }

    /// [`Self::holds_checked`] of a predicate that raises no error, for tests.
    #[cfg(test)]
    pub fn holds<'v>(&self, value: &impl Fn(&C) -> &'v Value) -> bool {
        self.holds_checked(value).unwrap()
    }
}

/// Counts one more term at `depth`, and refuses a predicate that is too deep or holds too many.
fn check_size(terms: &mut usize, depth: usize) -> Result<()> {
    if !predicate_step::within_depth(depth, MAX_EXPR_DEPTH) {
        return Err(Anomaly::from_code(
            INVALID_PREDICATE,
            format!("A tuple predicate exceeds maximum nesting depth {MAX_EXPR_DEPTH}"),
        ));
    }
    *terms = predicate_step::counted(*terms);
    if !predicate_step::within_terms(*terms, MAX_FILTER_TERMS) {
        return Err(Anomaly::from_code(INVALID_PREDICATE, "A tuple predicate holds too many terms"));
    }
    Ok(())
}

fn check_operand<C>(right: &Operand<C>) -> Result<()> {
    match right {
        Operand::Value(value) if predicate_step::refuses_constant(is_comparable_scalar(value)) => Err(Anomaly::from_code(
            INVALID_PREDICATE,
            format!("A tuple comparison does not apply to non-comparable value {value:?}"),
        )),
        Operand::Value(_) | Operand::Column(_) => Ok(()),
    }
}

/// The truth of a connective, which asks no term behind the one that decides it.
fn connected<E>(mut held: Connective<E>, terms: impl Iterator<Item = std::result::Result<Option<bool>, E>>)
    -> std::result::Result<Option<bool>, E> {
    for term in terms {
        if held.take(term) { break; }
    }
    held.finish()
}

#[cfg(test)]
mod tests {
    use super::{Operand, TuplePredicate};
    use crate::{
        filter::Compare,
        model::{MAX_FILTER_TERMS, Value},
        query::tuple_expr::{Kind, ScalarError, ScalarExpr, ScalarOp},
    };

    fn compare(left: usize, op: Compare, right: Operand<usize>) -> TuplePredicate<usize> {
        TuplePredicate::Compare { left, op, right }
    }

    #[test]
    fn a_comparison_with_null_is_unknown_under_every_connective() {
        let row = [Value::Null, Value::Int64(3), Value::Null];
        let holds = |predicate: TuplePredicate<usize>| predicate.holds(&|column: &usize| &row[*column]);
        let not = |predicate| TuplePredicate::Not(Box::new(predicate));
        let (yes, no) = (|| compare(1, Compare::Eq, Operand::Column(1)), || compare(1, Compare::Ne, Operand::Column(1)));
        for op in [Compare::Eq, Compare::Ne, Compare::Lt, Compare::Le, Compare::Gt, Compare::Ge] {
            for right in [Operand::Value(Value::Int64(3)), Operand::Value(Value::Null), Operand::Column(2)] {
                let test = compare(0, op, right);
                assert!(!holds(test.clone()) && !holds(not(test.clone())));
                // An unknown term never decides a connective, and never hides the term that does.
                assert!(!holds(not(TuplePredicate::All(vec![test.clone(), yes()]))));
                assert!(holds(not(TuplePredicate::All(vec![test.clone(), no()]))));
                assert!(!holds(not(TuplePredicate::Any(vec![test.clone(), no()]))));
                assert!(holds(TuplePredicate::Any(vec![test, yes()])));
            }
        }
        let absent = TuplePredicate::Expr(ScalarExpr::Apply { op: ScalarOp::IsNull, args: vec![ScalarExpr::Column(0)] });
        assert!(holds(absent.clone()) && !holds(not(absent)));
    }

    #[test]
    fn empty_connectives_and_nested_conjunctions() {
        let (all, any) = (TuplePredicate::All(vec![]), TuplePredicate::Any(vec![]));
        let nothing = |_: &usize| -> &Value { unreachable!() };
        assert!(all.holds(&nothing));
        assert!(!any.holds(&nothing));
        let term = |at| compare(at, Compare::Eq, Operand::Value(Value::Null));
        let nested = TuplePredicate::All(vec![term(0), TuplePredicate::All(vec![term(1), TuplePredicate::Any(vec![term(2), term(3)])])]);
        assert_eq!(nested.columns(), [&0, &1, &2, &3]);
        assert_eq!(nested.conjuncts(), [term(0), term(1), TuplePredicate::Any(vec![term(2), term(3)])]);
        assert!(TuplePredicate::All(vec![term(0); MAX_FILTER_TERMS]).check().is_err());
    }

    #[test]
    fn computed_scalar_predicate_evaluates_and_surfaces_overflow() {
        let row = [Value::Int64(10), Value::Int64(5), Value::Int64(i64::MAX)];
        let read = |column: &usize| &row[*column];
        let product = ScalarExpr::Apply {
            op: ScalarOp::Multiply,
            args: vec![ScalarExpr::Column(0), ScalarExpr::Column(1)],
        };
        let predicate = TuplePredicate::Expr(ScalarExpr::Apply {
            op: ScalarOp::Gt,
            args: vec![product, ScalarExpr::Literal(Value::Int64(40))],
        });
        assert_eq!(predicate.columns(), [&0, &1]);
        assert!(predicate.holds_checked(&read).unwrap());
        let overflow = TuplePredicate::Expr(ScalarExpr::Apply {
            op: ScalarOp::Gt,
            args: vec![
                ScalarExpr::Apply {
                    op: ScalarOp::Add,
                    args: vec![ScalarExpr::Column(2), ScalarExpr::Literal(Value::Int64(1))],
                },
                ScalarExpr::Literal(Value::Int64(0)),
            ],
        });
        assert!(matches!(overflow.holds_checked(&read), Err(ScalarError::OutOfRange(_))));
        // A conjunct that is false or unknown lets the failure go, in every order, and a true one doesn't.
        let equals = |value| compare(0, Compare::Eq, Operand::Value(value));
        for (other, fails) in [(equals(Value::Int64(9)), false), (equals(Value::Null), false), (equals(Value::Int64(10)), true)] {
            for terms in [vec![other.clone(), overflow.clone()], vec![overflow.clone(), other.clone()]] {
                assert_eq!(TuplePredicate::All(terms).holds_checked(&read).ok(), (!fails).then_some(false));
            }
        }
        // The operands of a scalar AND are conjuncts too.
        let unknown = ScalarExpr::Literal(Value::Null);
        let TuplePredicate::Expr(failing) = overflow.clone() else { unreachable!() };
        for args in [vec![unknown.clone(), failing.clone()], vec![failing, unknown]] {
            let conjunction = TuplePredicate::Expr(ScalarExpr::Apply { op: ScalarOp::And, args });
            assert!(!conjunction.holds_checked(&read).unwrap());
        }
        // Below a NOT an unknown term decides nothing.
        let beside_unknown = TuplePredicate::All(vec![equals(Value::Null), overflow.clone()]);
        assert!(TuplePredicate::Not(Box::new(beside_unknown)).holds_checked(&read).is_err());
    }

    #[test]
    fn not_over_a_nullable_boolean_stays_unknown() {
        let row = [Value::Null, Value::Bool(false)];
        let read = |column: &usize| &row[*column];
        let not = |column| TuplePredicate::Not(Box::new(TuplePredicate::Expr(ScalarExpr::Column(column))));
        assert!(not(0).check().is_ok());
        assert!(!not(0).holds_checked(&read).unwrap());
        assert!(not(1).holds_checked(&read).unwrap());
    }

    #[test]
    fn compare_refuses_cross_domain_and_predicate_enforces_max_depth() {
        use crate::model::{F32, F64};
        use crate::query::tuple_expr::MAX_EXPR_DEPTH;

        let row = [Value::Int64(10), Value::Float64(F64(10.0)), Value::Decimal { scale: 2, unscaled: 1000 }];
        let read = |column: &usize| &row[*column];
        assert!(matches!(
            compare(0, Compare::Eq, Operand::Column(1)).holds_checked(&read),
            Err(ScalarError::Invalid(_))
        ));
        assert!(compare(0, Compare::Eq, Operand::Column(2)).holds_checked(&read).unwrap());
        assert!(compare(0, Compare::Eq, Operand::Value(Value::Vector(vec![F32(1.0)]))).check().is_err());

        let mut nested = compare(0, Compare::Eq, Operand::Value(Value::Int64(10)));
        for _ in 1..MAX_EXPR_DEPTH {
            nested = TuplePredicate::Not(Box::new(nested));
        }
        assert!(nested.check().is_ok());
        assert!(TuplePredicate::Not(Box::new(nested)).check().is_err());
    }

    #[test]
    fn can_fail_propagates_through_connectives_and_asks_the_kinds() {
        use crate::query::tuple_expr::CheckedDecimalCast;

        let safe_cmp = compare(0, Compare::Eq, Operand::Value(Value::Int64(1)));
        let safe_expr = TuplePredicate::Expr(ScalarExpr::Apply {
            op: ScalarOp::IsNull,
            args: vec![ScalarExpr::Column(1)],
        });
        let int = |_: &usize| Kind::Exact;
        assert!(!safe_cmp.can_fail(&int));
        assert!(safe_cmp.can_fail(&|_| Kind::Open), "the values can be of two kinds");
        assert!(compare(0, Compare::Eq, Operand::Value(Value::Bool(true))).can_fail(&int));
        assert!(TuplePredicate::Expr(ScalarExpr::Column(1)).can_fail(&int), "a number is no condition");
        assert!(!safe_expr.can_fail(&int));
        assert!(!TuplePredicate::All(vec![safe_cmp.clone(), safe_expr.clone()]).can_fail(&int));
        assert!(!TuplePredicate::Any(vec![safe_cmp.clone(), safe_expr.clone()]).can_fail(&int));
        assert!(!TuplePredicate::Not(Box::new(safe_cmp.clone())).can_fail(&int));

        let fallible_cast = TuplePredicate::Expr(ScalarExpr::Apply {
            op: ScalarOp::Gt,
            args: vec![
                ScalarExpr::CastDecimal {
                    value: Box::new(ScalarExpr::Column(0)),
                    target: CheckedDecimalCast { precision: 10, scale: 1 },
                },
                ScalarExpr::Literal(Value::Decimal { scale: 1, unscaled: 0 }),
            ],
        });
        assert!(fallible_cast.can_fail(&int));
        assert!(TuplePredicate::All(vec![safe_cmp.clone(), fallible_cast.clone()]).can_fail(&int));
        assert!(TuplePredicate::Any(vec![safe_cmp, fallible_cast.clone()]).can_fail(&int));
        assert!(TuplePredicate::Not(Box::new(fallible_cast)).can_fail(&int));
    }
}
