//! A predicate over the composed tuples of a join, tested after matching.
//!
//! Comparison is total and two-valued: null is below every value and equal to null, so `Not` is exact and an unmatched
//! left partner tests like any other null. A condition that restricts which partners match belongs to the relation's
//! own read instead, because under a left join the two answer differently. Computed scalar predicates evaluate through
//! [`ScalarExpr`](super::tuple_expr::ScalarExpr) and propagate checked arithmetic or cast errors.
use super::tuple_expr::{ScalarError, ScalarExpr, compare_values};
use crate::{errors::INVALID_PREDICATE, filter::Compare, model::{MAX_FILTER_TERMS, Value}};
use rtdb_value::error::{Anomaly, Result};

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

    /// Refuses a predicate of more terms than a row filter may hold, or an invalid scalar expression.
    pub fn check(&self) -> Result<()> {
        if self.terms() > MAX_FILTER_TERMS {
            return Err(Anomaly::from_code(INVALID_PREDICATE, "A tuple predicate holds too many terms"));
        }
        self.check_exprs()
    }

    fn check_exprs(&self) -> Result<()> {
        match self {
            Self::Compare { .. } => Ok(()),
            Self::Expr(expr) => expr.check().map_err(ScalarError::into_anomaly),
            Self::All(terms) | Self::Any(terms) => terms.iter().try_for_each(Self::check_exprs),
            Self::Not(term) => term.check_exprs(),
        }
    }

    fn terms(&self) -> usize {
        match self {
            Self::Compare { .. } | Self::Expr(_) => 1,
            Self::All(terms) | Self::Any(terms) => terms.iter().fold(1, |count, term| count + term.terms()),
            Self::Not(term) => 1 + term.terms(),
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

    /// Whether the tuple whose columns `value` resolves passes, propagating checked scalar errors.
    /// An absent field or partner resolves to null.
    pub fn holds_checked<'v>(&self, value: &impl Fn(&C) -> &'v Value) -> std::result::Result<bool, ScalarError> {
        match self {
            Self::Compare { left, op, right } => {
                let right_val = match right {
                    Operand::Value(constant) => constant,
                    Operand::Column(column) => value(column),
                };
                Ok(op.holds(compare_values(value(left), right_val)))
            }
            Self::Expr(expr) => expr.holds(value),
            Self::All(terms) => {
                for term in terms {
                    if !term.holds_checked(value)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            Self::Any(terms) => {
                for term in terms {
                    if term.holds_checked(value)? {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            Self::Not(term) => Ok(!term.holds_checked(value)?),
        }
    }

    /// Whether the tuple whose columns `value` resolves passes. An absent field or partner resolves to null.
    /// Callers that allow computed scalar expressions should prefer [`Self::holds_checked`] to surface overflow errors.
    pub fn holds<'v>(&self, value: &impl Fn(&C) -> &'v Value) -> bool {
        self.holds_checked(value).unwrap_or(false)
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
    fn null_is_the_lowest_value_and_equals_null() {
        let row = [Value::Null, Value::Int64(3), Value::Null];
        let holds = |predicate: TuplePredicate<usize>| predicate.holds(&|column: &usize| &row[*column]);
        let three = || Operand::Value(Value::Int64(3));
        assert!(holds(compare(0, Compare::Lt, three())));
        assert!(holds(compare(0, Compare::Ne, three())));
        assert!(holds(compare(0, Compare::Eq, Operand::Value(Value::Null))));
        assert!(holds(compare(0, Compare::Eq, Operand::Column(2))));
        assert!(holds(compare(1, Compare::Gt, Operand::Column(0))));
        // Negation is exact: a null never makes both a test and its negation fail.
        for op in [Compare::Eq, Compare::Ne, Compare::Lt, Compare::Le, Compare::Gt, Compare::Ge] {
            let test = compare(0, op, three());
            assert_ne!(holds(test.clone()), holds(TuplePredicate::Not(Box::new(test))));
        }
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
}
