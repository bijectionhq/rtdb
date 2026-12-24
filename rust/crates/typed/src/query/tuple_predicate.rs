//! A predicate over the composed tuples of a join, tested after matching.
//!
//! It follows SQL: a comparison with null is unknown, `Not` keeps it unknown, and only a true predicate keeps a tuple,
//! so an unmatched left partner passes no comparison and `IsNull` asks for it. A condition that restricts which partners
//! match belongs to the relation's own read instead, because under a left join the two answer differently. Computed scalar
//! predicates evaluate through [`ScalarExpr`](super::tuple_expr::ScalarExpr) and propagate checked arithmetic or cast errors.
use super::tuple_expr::{MAX_EXPR_DEPTH, ScalarError, ScalarExpr, compare_truth, is_comparable_scalar};
use crate::{errors::INVALID_PREDICATE, filter::Compare, model::{MAX_FILTER_TERMS, Value}};
use rtdb_value::{error::{Anomaly, Result}, truth};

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
        matches!(self, Self::All(terms) if terms.is_empty())
    }

    /// Refuses a predicate of more terms than a row filter may hold, excessive nesting
    /// depth, or an invalid scalar expression.
    pub fn check(&self) -> Result<()> {
        let mut terms = 0usize;
        self.check_within(&mut terms, 1)
    }

    fn check_within(&self, terms: &mut usize, depth: usize) -> Result<()> {
        if depth > MAX_EXPR_DEPTH {
            return Err(Anomaly::from_code(
                INVALID_PREDICATE,
                format!("A tuple predicate exceeds maximum nesting depth {MAX_EXPR_DEPTH}"),
            ));
        }
        *terms = terms.saturating_add(1);
        if *terms > MAX_FILTER_TERMS {
            return Err(Anomaly::from_code(INVALID_PREDICATE, "A tuple predicate holds too many terms"));
        }
        let next_depth = depth.saturating_add(1);
        match self {
            Self::Compare { right, .. } => {
                if let Operand::Value(value) = right
                    && !is_comparable_scalar(value)
                {
                    return Err(Anomaly::from_code(
                        INVALID_PREDICATE,
                        format!("A tuple comparison does not apply to non-comparable value {value:?}"),
                    ));
                }
                Ok(())
            }
            Self::Expr(expr) => expr.check_depth(depth).map_err(ScalarError::into_anomaly),
            Self::All(children) | Self::Any(children) => {
                children.iter().try_for_each(|child| child.check_within(terms, next_depth))
            }
            Self::Not(term) => term.check_within(terms, next_depth),
        }
    }

    /// Whether evaluating this predicate can raise a runtime [`ScalarError`].
    pub fn is_fallible(&self) -> bool {
        match self {
            Self::Compare { .. } => false,
            Self::Expr(expr) => expr.is_fallible(),
            Self::All(terms) | Self::Any(terms) => terms.iter().any(Self::is_fallible),
            Self::Not(term) => term.is_fallible(),
        }
    }

    /// Whether no tuple makes the predicate fail, whatever values its columns hold. Unlike [`Self::is_fallible`] it takes
    /// nothing from the caller about types, so a comparison is never safe: it refuses two values of different kinds.
    pub(crate) fn never_fails(&self) -> bool {
        match self {
            Self::Compare { .. } => false,
            Self::Expr(expr) => expr.never_fails_as_truth(),
            Self::All(terms) | Self::Any(terms) => terms.iter().all(Self::never_fails),
            Self::Not(term) => term.never_fails(),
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
    /// A connective stops at the term that decides it. An unknown term decides nothing, so a later term's error surfaces.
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
            Self::All(terms) => {
                let mut held = Some(true);
                for term in terms {
                    held = truth::and(held, term.truth(value)?);
                    if held == Some(false) {
                        break;
                    }
                }
                Ok(held)
            }
            Self::Any(terms) => {
                let mut held = Some(false);
                for term in terms {
                    held = truth::or(held, term.truth(value)?);
                    if held == Some(true) {
                        break;
                    }
                }
                Ok(held)
            }
            Self::Not(term) => Ok(truth::not(term.truth(value)?)),
        }
    }

    /// Whether the tuple whose columns `value` resolves passes, propagating checked scalar errors.
    /// The [`Self::conjuncts`] are tested in order and the first that is not true drops the tuple, so a join that tests
    /// them in stages keeps the same tuples and raises the same errors.
    pub fn holds_checked<'v>(&self, value: &impl Fn(&C) -> &'v Value) -> std::result::Result<bool, ScalarError> {
        match self {
            Self::All(terms) => {
                for term in terms {
                    if !term.holds_checked(value)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            term => Ok(term.truth(value)? == Some(true)),
        }
    }

    /// [`Self::holds_checked`] of a predicate that raises no error, for tests.
    #[cfg(test)]
    pub(crate) fn holds<'v>(&self, value: &impl Fn(&C) -> &'v Value) -> bool {
        self.holds_checked(value).unwrap()
    }
}

#[cfg(test)]
mod tests {
    use super::{Operand, TuplePredicate};
    use crate::{
        filter::Compare,
        model::{MAX_FILTER_TERMS, Value},
        query::tuple_expr::{ScalarError, ScalarExpr, ScalarOp},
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
    fn is_fallible_propagates_through_connectives_and_keeps_plain_compare_safe() {
        use crate::query::tuple_expr::CheckedDecimalCast;

        let safe_cmp = compare(0, Compare::Eq, Operand::Value(Value::Int64(1)));
        let safe_expr = TuplePredicate::Expr(ScalarExpr::Apply {
            op: ScalarOp::IsNull,
            args: vec![ScalarExpr::Column(1)],
        });
        assert!(!safe_cmp.is_fallible());
        assert!(!safe_cmp.never_fails(), "the values can be of two kinds");
        assert!(TuplePredicate::All(vec![safe_expr.clone()]).never_fails());
        assert!(!TuplePredicate::Any(vec![safe_expr.clone(), safe_cmp.clone()]).never_fails());
        assert!(!TuplePredicate::Expr(ScalarExpr::Column(1)).never_fails(), "the column can hold a number");
        assert!(!safe_expr.is_fallible());
        assert!(!TuplePredicate::All(vec![safe_cmp.clone(), safe_expr.clone()]).is_fallible());
        assert!(!TuplePredicate::Any(vec![safe_cmp.clone(), safe_expr.clone()]).is_fallible());
        assert!(!TuplePredicate::Not(Box::new(safe_cmp.clone())).is_fallible());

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
        assert!(fallible_cast.is_fallible());
        assert!(TuplePredicate::All(vec![safe_cmp.clone(), fallible_cast.clone()]).is_fallible());
        assert!(TuplePredicate::Any(vec![safe_cmp, fallible_cast.clone()]).is_fallible());
        assert!(TuplePredicate::Not(Box::new(fallible_cast)).is_fallible());
    }
}
