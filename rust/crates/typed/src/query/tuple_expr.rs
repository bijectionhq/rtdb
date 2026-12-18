//! Passive computed scalar expressions over the composed tuples of a join.
//!
//! Expressions evaluate under the relation IR's exact semantics:
//! - Comparisons are total and two-valued: `Null` is below every non-null value and equal to `Null`,
//!   `Float64` uses the binary64 total order (`-0 < +0 < +inf < NaN`), and `Decimal` compares numerically
//!   across scales without rounding.
//! - Logical `And`, `Or` and `Not` follow three-valued SQL logic and short-circuit left-to-right so
//!   unreachable operands never trigger checked arithmetic errors.
//! - `Coalesce` and `Case` short-circuit so unreachable branches never evaluate.
//! - `Membership` tests equality under the total value order, so `Null` matches only a list containing `Null`.
//! - Checked arithmetic (`Add`, `Subtract`, `Multiply`, `Divide`, `AddMicros`) returns `Null` on a `Null`
//!   operand, refuses `Int64`/`Decimal`/`Timestamp` overflow as [`ScalarError::OutOfRange`], returns `Null`
//!   for integer divide-by-zero and non-finite floating results, and refuses rounding in checked decimal casts
//!   as [`ScalarError::TypeInexact`].
use crate::{
    errors::{INVALID_PREDICATE, SCALAR_INEXACT, SCALAR_OVERFLOW},
    model::{F64, MAX_DECIMAL_PRECISION, MAX_FILTER_TERMS, Value},
};
use rtdb_value::error::Anomaly;
use std::cmp::Ordering;

/// The most AST nodes one scalar expression may hold.
pub const MAX_EXPR_NODES: usize = MAX_FILTER_TERMS;

/// The most `when` branches one `Case` expression may hold.
pub const MAX_CASE_BRANCHES: usize = 64;

/// A typed evaluation or validation error from a computed scalar expression.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ScalarError {
    Invalid(String),
    OutOfRange(String),
    TypeInexact(String),
}

impl ScalarError {
    pub fn into_anomaly(self) -> Anomaly {
        match self {
            Self::Invalid(detail) => Anomaly::from_code(INVALID_PREDICATE, detail),
            Self::OutOfRange(detail) => Anomaly::from_code(SCALAR_OVERFLOW, detail),
            Self::TypeInexact(detail) => Anomaly::from_code(SCALAR_INEXACT, detail),
        }
    }
}

/// Scalar operations supported on joined tuples.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ScalarOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    And,
    Or,
    Not,
    IsNull,
    Coalesce,
    Add,
    Subtract,
    Multiply,
    Divide,
    AddMicros,
}

/// Target domain of a checked decimal cast (`on_invalid: "error"`): never rounds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CheckedDecimalCast {
    pub precision: u8,
    pub scale: u8,
}

/// One conditional branch of a [`ScalarExpr::Case`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CaseBranch<C> {
    pub condition: ScalarExpr<C>,
    pub value: ScalarExpr<C>,
}

/// A computed scalar expression over columns named by `C`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ScalarExpr<C> {
    Column(C),
    Literal(Value),
    Apply { op: ScalarOp, args: Vec<Self> },
    Membership { value: Box<Self>, members: Vec<Value> },
    Case { branches: Vec<CaseBranch<C>>, otherwise: Box<Self> },
    CastDecimal { value: Box<Self>, target: CheckedDecimalCast },
}

impl<C> ScalarExpr<C> {
    /// Validate node budget, operator arities, case branch caps and cast domains.
    pub fn check(&self) -> Result<(), ScalarError> {
        let mut nodes = 0usize;
        self.check_within(&mut nodes)
    }

    fn check_within(&self, nodes: &mut usize) -> Result<(), ScalarError> {
        *nodes = nodes.saturating_add(1);
        if *nodes > MAX_EXPR_NODES {
            return Err(ScalarError::Invalid(format!(
                "A scalar expression holds more than {MAX_EXPR_NODES} nodes"
            )));
        }
        match self {
            Self::Column(_) | Self::Literal(_) => Ok(()),
            Self::Apply { op, args } => {
                let valid_arity = match op {
                    ScalarOp::Not | ScalarOp::IsNull => args.len() == 1,
                    ScalarOp::Eq
                    | ScalarOp::Ne
                    | ScalarOp::Lt
                    | ScalarOp::Le
                    | ScalarOp::Gt
                    | ScalarOp::Ge
                    | ScalarOp::Add
                    | ScalarOp::Subtract
                    | ScalarOp::Multiply
                    | ScalarOp::Divide
                    | ScalarOp::AddMicros => args.len() == 2,
                    ScalarOp::And | ScalarOp::Or | ScalarOp::Coalesce => !args.is_empty(),
                };
                if !valid_arity {
                    return Err(ScalarError::Invalid(format!(
                        "Scalar operation {op:?} has invalid arity {}",
                        args.len()
                    )));
                }
                for arg in args {
                    arg.check_within(nodes)?;
                }
                Ok(())
            }
            Self::Membership { value, members } => {
                *nodes = nodes.saturating_add(members.len());
                if *nodes > MAX_EXPR_NODES {
                    return Err(ScalarError::Invalid(format!(
                        "A scalar expression holds more than {MAX_EXPR_NODES} nodes"
                    )));
                }
                value.check_within(nodes)
            }
            Self::Case { branches, otherwise } => {
                if branches.is_empty() || branches.len() > MAX_CASE_BRANCHES {
                    return Err(ScalarError::Invalid(format!(
                        "A conditional holds 1 to {MAX_CASE_BRANCHES} branches"
                    )));
                }
                for branch in branches {
                    branch.condition.check_within(nodes)?;
                    branch.value.check_within(nodes)?;
                }
                otherwise.check_within(nodes)
            }
            Self::CastDecimal { value, target } => {
                if !(1..=MAX_DECIMAL_PRECISION).contains(&target.precision) || target.scale > target.precision {
                    return Err(ScalarError::Invalid(format!(
                        "Invalid decimal cast target DECIMAL({}, {})",
                        target.precision, target.scale
                    )));
                }
                value.check_within(nodes)
            }
        }
    }

    /// Every column the expression references, with repeats.
    pub fn columns(&self) -> Vec<&C> {
        let mut out = Vec::new();
        self.collect_columns(&mut out);
        out
    }

    fn collect_columns<'a>(&'a self, out: &mut Vec<&'a C>) {
        match self {
            Self::Column(column) => out.push(column),
            Self::Literal(_) => {}
            Self::Apply { args, .. } => {
                for arg in args {
                    arg.collect_columns(out);
                }
            }
            Self::Membership { value, .. } | Self::CastDecimal { value, .. } => value.collect_columns(out),
            Self::Case { branches, otherwise } => {
                for branch in branches {
                    branch.condition.collect_columns(out);
                    branch.value.collect_columns(out);
                }
                otherwise.collect_columns(out);
            }
        }
    }

    /// Rename every column reference with `name`.
    pub fn map<D>(self, name: &impl Fn(C) -> D) -> ScalarExpr<D> {
        match self {
            Self::Column(column) => ScalarExpr::Column(name(column)),
            Self::Literal(value) => ScalarExpr::Literal(value),
            Self::Apply { op, args } => ScalarExpr::Apply {
                op,
                args: args.into_iter().map(|arg| arg.map(name)).collect(),
            },
            Self::Membership { value, members } => ScalarExpr::Membership {
                value: Box::new(value.map(name)),
                members,
            },
            Self::Case { branches, otherwise } => ScalarExpr::Case {
                branches: branches
                    .into_iter()
                    .map(|branch| CaseBranch {
                        condition: branch.condition.map(name),
                        value: branch.value.map(name),
                    })
                    .collect(),
                otherwise: Box::new(otherwise.map(name)),
            },
            Self::CastDecimal { value, target } => ScalarExpr::CastDecimal {
                value: Box::new(value.map(name)),
                target,
            },
        }
    }

    /// Evaluate the expression against a tuple whose columns `read` resolves.
    /// Absent fields or partners resolve to `Value::Null`.
    pub fn eval<'v>(&self, read: &impl Fn(&C) -> &'v Value) -> Result<Value, ScalarError> {
        match self {
            Self::Column(column) => Ok(read(column).clone()),
            Self::Literal(value) => Ok(value.clone()),
            Self::Membership { value, members } => {
                let tested = value.eval(read)?;
                Ok(Value::Bool(members.iter().any(|member| compare_values(&tested, member).is_eq())))
            }
            Self::Case { branches, otherwise } => {
                for branch in branches {
                    if branch.condition.holds(read)? {
                        return branch.value.eval(read);
                    }
                }
                otherwise.eval(read)
            }
            Self::CastDecimal { value, target } => cast_decimal(value.eval(read)?, *target),
            Self::Apply { op, args } => eval_apply(*op, args, read),
        }
    }

    /// Whether this expression always evaluates to a present boolean (`Value::Bool(_)`)
    /// and never `Value::Null` under valid inputs.
    ///
    /// Total comparisons (`Eq`..`Ge`), `IsNull`, `Membership`, boolean literals, and
    /// `Not`/`And`/`Or` over two-valued boolean children satisfy this invariant; bare
    /// columns, `Case`, `Coalesce`, and `Literal(Null)` carry three-valued boolean
    /// semantics and must not be negated with two-valued `TuplePredicate::Not`.
    pub fn is_two_valued_bool(&self) -> bool {
        match self {
            Self::Literal(Value::Bool(_)) | Self::Membership { .. } => true,
            Self::Apply { op, args } => match op {
                ScalarOp::Eq
                | ScalarOp::Ne
                | ScalarOp::Lt
                | ScalarOp::Le
                | ScalarOp::Gt
                | ScalarOp::Ge
                | ScalarOp::IsNull => true,
                ScalarOp::Not | ScalarOp::And | ScalarOp::Or => {
                    !args.is_empty() && args.iter().all(Self::is_two_valued_bool)
                }
                ScalarOp::Coalesce
                | ScalarOp::Add
                | ScalarOp::Subtract
                | ScalarOp::Multiply
                | ScalarOp::Divide
                | ScalarOp::AddMicros => false,
            },
            Self::Column(_) | Self::Literal(_) | Self::Case { .. } | Self::CastDecimal { .. } => false,
        }
    }

    /// Whether the expression evaluates to `Value::Bool(true)`.
    pub fn holds<'v>(&self, read: &impl Fn(&C) -> &'v Value) -> Result<bool, ScalarError> {
        Ok(matches!(self.eval(read)?, Value::Bool(true)))
    }
}

/// Exact power of ten for `0..=38`.
fn pow10(exp: u8) -> Option<i128> {
    if exp > MAX_DECIMAL_PRECISION {
        return None;
    }
    10i128.checked_pow(u32::from(exp))
}

/// Whether `unscaled` fits within `precision` signed decimal digits (`1..=38`).
fn fits_decimal(unscaled: i128, precision: u8) -> bool {
    if !(1..=MAX_DECIMAL_PRECISION).contains(&precision) {
        return false;
    }
    unscaled.unsigned_abs() < 10u128.pow(u32::from(precision))
}

/// Compare two decimals numerically across arbitrary scales without overflow.
fn compare_decimals(left_unscaled: i128, left_scale: u8, right_unscaled: i128, right_scale: u8) -> Ordering {
    if left_scale == right_scale {
        return left_unscaled.cmp(&right_unscaled);
    }
    match (left_unscaled.signum(), right_unscaled.signum()) {
        (a, b) if a != b => return a.cmp(&b),
        (0, 0) => return Ordering::Equal,
        _ => {}
    }
    // Split into integer part and fractional part scaled to max(left_scale, right_scale)
    // or compare directly when rescaling fits in i128.
    if left_scale < right_scale {
        let diff = right_scale - left_scale;
        if let Some(factor) = pow10(diff)
            && let Some(scaled) = left_unscaled.checked_mul(factor)
        {
            return scaled.cmp(&right_unscaled);
        }
        // `left_unscaled * 10^diff` overflows i128 while `right_unscaled` fits in i128,
        // so |left| > |right| strictly.
        return if left_unscaled > 0 { Ordering::Greater } else { Ordering::Less };
    }
    let diff = left_scale - right_scale;
    if let Some(factor) = pow10(diff)
        && let Some(scaled) = right_unscaled.checked_mul(factor)
    {
        return left_unscaled.cmp(&scaled);
    }
    if right_unscaled > 0 { Ordering::Less } else { Ordering::Greater }
}

/// Total comparison order matching the relation IR:
/// `Null` is lowest and equals `Null`; decimals compare numerically across scales;
/// floats follow `F64`'s binary64 total order (`-0 < +0 < +inf < NaN`);
/// other same-typed values compare by `Value::cmp`.
pub fn compare_values(left: &Value, right: &Value) -> Ordering {
    match (left, right) {
        (Value::Null, Value::Null) => Ordering::Equal,
        (Value::Null, _) => Ordering::Less,
        (_, Value::Null) => Ordering::Greater,
        (
            Value::Decimal { scale: s1, unscaled: u1 },
            Value::Decimal { scale: s2, unscaled: u2 },
        ) => compare_decimals(*u1, *s1, *u2, *s2),
        (Value::Decimal { scale, unscaled }, Value::Int64(n)) => compare_decimals(*unscaled, *scale, i128::from(*n), 0),
        (Value::Int64(n), Value::Decimal { scale, unscaled }) => compare_decimals(i128::from(*n), 0, *unscaled, *scale),
        _ => left.cmp(right),
    }
}

fn eval_apply<'v, C>(
    op: ScalarOp,
    args: &[ScalarExpr<C>],
    read: &impl Fn(&C) -> &'v Value,
) -> Result<Value, ScalarError> {
    match op {
        ScalarOp::Eq | ScalarOp::Ne | ScalarOp::Lt | ScalarOp::Le | ScalarOp::Gt | ScalarOp::Ge => {
            if args.len() != 2 {
                return Err(ScalarError::Invalid(format!("Comparison {op:?} expects 2 operands")));
            }
            let left = args[0].eval(read)?;
            let right = args[1].eval(read)?;
            let ord = compare_values(&left, &right);
            let holds = match op {
                ScalarOp::Eq => ord.is_eq(),
                ScalarOp::Ne => ord.is_ne(),
                ScalarOp::Lt => ord.is_lt(),
                ScalarOp::Le => ord.is_le(),
                ScalarOp::Gt => ord.is_gt(),
                ScalarOp::Ge => ord.is_ge(),
                _ => unreachable!(),
            };
            Ok(Value::Bool(holds))
        }
        ScalarOp::And | ScalarOp::Or => {
            if args.is_empty() {
                return Err(ScalarError::Invalid(format!("Logical {op:?} expects at least 1 operand")));
            }
            let decisive = op == ScalarOp::Or;
            let mut unknown = false;
            for arg in args {
                match arg.eval(read)? {
                    Value::Bool(value) if value == decisive => return Ok(Value::Bool(decisive)),
                    Value::Bool(_) => {}
                    Value::Null => unknown = true,
                    other => {
                        return Err(ScalarError::Invalid(format!(
                            "Logical {op:?} expects boolean or null, got {other:?}"
                        )));
                    }
                }
            }
            Ok(if unknown { Value::Null } else { Value::Bool(!decisive) })
        }
        ScalarOp::Not => {
            let [arg] = args else {
                return Err(ScalarError::Invalid("Logical Not expects 1 operand".into()));
            };
            match arg.eval(read)? {
                Value::Null => Ok(Value::Null),
                Value::Bool(value) => Ok(Value::Bool(!value)),
                other => Err(ScalarError::Invalid(format!("Logical Not expects boolean or null, got {other:?}"))),
            }
        }
        ScalarOp::IsNull => {
            let [arg] = args else {
                return Err(ScalarError::Invalid("IsNull expects 1 operand".into()));
            };
            Ok(Value::Bool(arg.eval(read)?.is_null()))
        }
        ScalarOp::Coalesce => {
            if args.is_empty() {
                return Err(ScalarError::Invalid("Coalesce expects at least 1 operand".into()));
            }
            for arg in args {
                let value = arg.eval(read)?;
                if !value.is_null() {
                    return Ok(value);
                }
            }
            Ok(Value::Null)
        }
        ScalarOp::Add | ScalarOp::Subtract | ScalarOp::Multiply | ScalarOp::Divide => {
            let [left, right] = args else {
                return Err(ScalarError::Invalid(format!("Arithmetic {op:?} expects 2 operands")));
            };
            let a = left.eval(read)?;
            let b = right.eval(read)?;
            if a.is_null() || b.is_null() {
                return Ok(Value::Null);
            }
            eval_arithmetic(op, a, b)
        }
        ScalarOp::AddMicros => {
            let [left, right] = args else {
                return Err(ScalarError::Invalid("AddMicros expects 2 operands".into()));
            };
            let a = left.eval(read)?;
            let b = right.eval(read)?;
            if a.is_null() || b.is_null() {
                return Ok(Value::Null);
            }
            match (a, b) {
                (Value::Timestamp(instant), Value::Int64(micros)) => instant
                    .checked_add(micros)
                    .map(Value::Timestamp)
                    .ok_or_else(|| ScalarError::OutOfRange("An instant addition leaves Int64 microseconds".into())),
                (a, b) => Err(ScalarError::Invalid(format!(
                    "AddMicros expects (Timestamp, Int64), got ({a:?}, {b:?})"
                ))),
            }
        }
    }
}

fn exact_of(value: &Value) -> Option<(i128, u8)> {
    match *value {
        Value::Int64(n) => Some((i128::from(n), 0)),
        Value::Decimal { scale, unscaled } => Some((unscaled, scale)),
        _ => None,
    }
}

fn decimal_checked(unscaled: i128, scale: u8) -> Result<Value, ScalarError> {
    if scale > MAX_DECIMAL_PRECISION || !fits_decimal(unscaled, MAX_DECIMAL_PRECISION) {
        return Err(ScalarError::OutOfRange(format!(
            "A decimal result exceeds {MAX_DECIMAL_PRECISION} digits"
        )));
    }
    Ok(Value::Decimal { scale, unscaled })
}

fn eval_arithmetic(op: ScalarOp, a: Value, b: Value) -> Result<Value, ScalarError> {
    if matches!(a, Value::Decimal { .. }) || matches!(b, Value::Decimal { .. }) {
        let Some((x_n, x_s)) = exact_of(&a) else {
            return Err(ScalarError::Invalid(format!("{op:?} over {a:?} and {b:?} with a decimal")));
        };
        let Some((y_n, y_s)) = exact_of(&b) else {
            return Err(ScalarError::Invalid(format!("{op:?} over {a:?} and {b:?} with a decimal")));
        };
        return match op {
            ScalarOp::Multiply => {
                let scale = x_s.checked_add(y_s).ok_or_else(|| {
                    ScalarError::OutOfRange("A decimal multiply scale exceeds 38".into())
                })?;
                let product = x_n
                    .checked_mul(y_n)
                    .ok_or_else(|| ScalarError::OutOfRange("A decimal multiply leaves 38 digits".into()))?;
                decimal_checked(product, scale)
            }
            ScalarOp::Add | ScalarOp::Subtract => {
                let scale = x_s.max(y_s);
                let left_factor = pow10(scale - x_s)
                    .ok_or_else(|| ScalarError::OutOfRange("A decimal rescale exceeds 38 digits".into()))?;
                let right_factor = pow10(scale - y_s)
                    .ok_or_else(|| ScalarError::OutOfRange("A decimal rescale exceeds 38 digits".into()))?;
                let left = x_n
                    .checked_mul(left_factor)
                    .ok_or_else(|| ScalarError::OutOfRange("A decimal rescale exceeds 38 digits".into()))?;
                let right = y_n
                    .checked_mul(right_factor)
                    .ok_or_else(|| ScalarError::OutOfRange("A decimal rescale exceeds 38 digits".into()))?;
                let combined = match op {
                    ScalarOp::Add => left.checked_add(right),
                    ScalarOp::Subtract => left.checked_sub(right),
                    _ => unreachable!(),
                }
                .ok_or_else(|| ScalarError::OutOfRange("A decimal sum leaves 38 digits".into()))?;
                decimal_checked(combined, scale)
            }
            ScalarOp::Divide => Err(ScalarError::Invalid("Decimal division is unsupported".into())),
            _ => unreachable!(),
        };
    }
    match (a, b) {
        (Value::Int64(x), Value::Int64(y)) => match op {
            ScalarOp::Add => x
                .checked_add(y)
                .map(Value::Int64)
                .ok_or_else(|| ScalarError::OutOfRange("An Int64 add leaves 64 bits".into())),
            ScalarOp::Subtract => x
                .checked_sub(y)
                .map(Value::Int64)
                .ok_or_else(|| ScalarError::OutOfRange("An Int64 subtract leaves 64 bits".into())),
            ScalarOp::Multiply => x
                .checked_mul(y)
                .map(Value::Int64)
                .ok_or_else(|| ScalarError::OutOfRange("An Int64 multiply leaves 64 bits".into())),
            ScalarOp::Divide => {
                if y == 0 {
                    Ok(Value::Null)
                } else {
                    x.checked_div(y)
                        .map(Value::Int64)
                        .ok_or_else(|| ScalarError::OutOfRange("An Int64 divide leaves 64 bits".into()))
                }
            }
            _ => unreachable!(),
        },
        (Value::Float64(F64(x)), Value::Float64(F64(y))) => {
            let result = match op {
                ScalarOp::Add => x + y,
                ScalarOp::Subtract => x - y,
                ScalarOp::Multiply => x * y,
                ScalarOp::Divide => x / y,
                _ => unreachable!(),
            };
            Ok(if result.is_finite() { Value::Float64(F64(result)) } else { Value::Null })
        }
        (a, b) => Err(ScalarError::Invalid(format!("{op:?} over incompatible values {a:?} and {b:?}"))),
    }
}

fn cast_decimal(value: Value, target: CheckedDecimalCast) -> Result<Value, ScalarError> {
    if value.is_null() {
        return Ok(Value::Null);
    }
    if !(1..=MAX_DECIMAL_PRECISION).contains(&target.precision) || target.scale > target.precision {
        return Err(ScalarError::Invalid(format!(
            "Invalid decimal cast target DECIMAL({}, {})",
            target.precision, target.scale
        )));
    }
    let Some((mut n, s)) = exact_of(&value) else {
        return Err(ScalarError::Invalid(format!("A decimal cast does not apply to {value:?}")));
    };
    if s > target.scale {
        let drop = pow10(s - target.scale)
            .ok_or_else(|| ScalarError::TypeInexact("A checked decimal cast never rounds".into()))?;
        if n % drop != 0 {
            return Err(ScalarError::TypeInexact(format!(
                "Value has more than {} decimal places; a checked cast never rounds",
                target.scale
            )));
        }
        n /= drop;
    } else if s < target.scale {
        let factor = pow10(target.scale - s)
            .ok_or_else(|| ScalarError::OutOfRange("A decimal cast rescale leaves 38 digits".into()))?;
        n = n
            .checked_mul(factor)
            .ok_or_else(|| ScalarError::OutOfRange("A decimal cast rescale leaves 38 digits".into()))?;
    }
    if !fits_decimal(n, target.precision) {
        return Err(ScalarError::OutOfRange(format!(
            "Value exceeds DECIMAL({}, {})",
            target.precision, target.scale
        )));
    }
    Ok(Value::Decimal { scale: target.scale, unscaled: n })
}

#[cfg(test)]
mod tests {
    use super::{CaseBranch, CheckedDecimalCast, ScalarError, ScalarExpr, ScalarOp, compare_values};
    use crate::model::{F64, Value};
    use std::cmp::Ordering;

    fn col(index: usize) -> ScalarExpr<usize> {
        ScalarExpr::Column(index)
    }

    fn lit(value: Value) -> ScalarExpr<usize> {
        ScalarExpr::Literal(value)
    }

    fn apply(op: ScalarOp, args: Vec<ScalarExpr<usize>>) -> ScalarExpr<usize> {
        ScalarExpr::Apply { op, args }
    }

    #[test]
    fn short_circuiting_skips_unreachable_overflow() {
        let row = [Value::Int64(0), Value::Null];
        let read = |at: &usize| &row[*at];
        let overflow = apply(ScalarOp::Add, vec![lit(Value::Int64(i64::MAX)), lit(Value::Int64(1))]);
        let coalesced = apply(ScalarOp::Coalesce, vec![col(0), overflow.clone()]);
        assert_eq!(coalesced.eval(&read).unwrap(), Value::Int64(0));
        let false_and = apply(
            ScalarOp::And,
            vec![apply(ScalarOp::IsNull, vec![col(0)]), apply(ScalarOp::Gt, vec![overflow.clone(), lit(Value::Int64(0))])],
        );
        assert_eq!(false_and.eval(&read).unwrap(), Value::Bool(false));
        let true_or = apply(
            ScalarOp::Or,
            vec![
                apply(ScalarOp::Not, vec![apply(ScalarOp::IsNull, vec![col(0)])]),
                apply(ScalarOp::Gt, vec![overflow.clone(), lit(Value::Int64(0))]),
            ],
        );
        assert_eq!(true_or.eval(&read).unwrap(), Value::Bool(true));
        let reached = apply(
            ScalarOp::And,
            vec![
                apply(ScalarOp::Not, vec![apply(ScalarOp::IsNull, vec![col(0)])]),
                apply(ScalarOp::Gt, vec![overflow.clone(), lit(Value::Int64(0))]),
            ],
        );
        assert!(matches!(reached.eval(&read), Err(ScalarError::OutOfRange(_))));
        let case_expr = ScalarExpr::Case {
            branches: vec![CaseBranch { condition: apply(ScalarOp::Eq, vec![col(0), lit(Value::Int64(0))]), value: lit(Value::Int64(42)) }],
            otherwise: Box::new(overflow),
        };
        assert_eq!(case_expr.eval(&read).unwrap(), Value::Int64(42));
    }

    #[test]
    fn int64_division_by_zero_is_null_and_min_over_neg_one_overflows() {
        let row = [Value::Int64(10), Value::Int64(0), Value::Int64(i64::MIN), Value::Int64(-1)];
        let read = |at: &usize| &row[*at];
        assert_eq!(apply(ScalarOp::Divide, vec![col(0), col(1)]).eval(&read).unwrap(), Value::Null);
        assert_eq!(apply(ScalarOp::Divide, vec![col(0), lit(Value::Int64(3))]).eval(&read).unwrap(), Value::Int64(3));
        assert!(matches!(
            apply(ScalarOp::Divide, vec![col(2), col(3)]).eval(&read),
            Err(ScalarError::OutOfRange(_))
        ));
    }

    #[test]
    fn float_arithmetic_and_total_order_follow_ir_rules() {
        let row = [Value::Float64(F64(1.0)), Value::Float64(F64(0.0)), Value::Float64(F64(f64::MAX))];
        let read = |at: &usize| &row[*at];
        assert_eq!(apply(ScalarOp::Divide, vec![col(0), col(1)]).eval(&read).unwrap(), Value::Null);
        assert_eq!(apply(ScalarOp::Add, vec![col(2), col(2)]).eval(&read).unwrap(), Value::Null);
        assert_eq!(compare_values(&Value::Null, &Value::Float64(F64(f64::NEG_INFINITY))), Ordering::Less);
        assert_eq!(compare_values(&Value::Float64(F64(-0.0)), &Value::Float64(F64(0.0))), Ordering::Less);
        assert_eq!(compare_values(&Value::Float64(F64(f64::INFINITY)), &Value::Float64(F64(f64::NAN))), Ordering::Less);
    }

    #[test]
    fn decimal_arithmetic_cross_scale_comparison_and_checked_cast() {
        let a = Value::Decimal { scale: 2, unscaled: 1250 }; // 12.50
        let b = Value::Decimal { scale: 1, unscaled: 125 }; // 12.5
        let c = Value::Decimal { scale: 2, unscaled: 5 }; // 0.05
        assert_eq!(compare_values(&a, &b), Ordering::Equal);
        assert_eq!(compare_values(&c, &b), Ordering::Less);
        let row = [a.clone(), c.clone(), Value::Int64(2)];
        let read = |at: &usize| &row[*at];
        assert_eq!(
            apply(ScalarOp::Add, vec![col(0), col(1)]).eval(&read).unwrap(),
            Value::Decimal { scale: 2, unscaled: 1255 }
        );
        assert_eq!(
            apply(ScalarOp::Multiply, vec![col(0), col(2)]).eval(&read).unwrap(),
            Value::Decimal { scale: 2, unscaled: 2500 }
        );
        let exact_cast = ScalarExpr::CastDecimal {
            value: Box::new(col(0)),
            target: CheckedDecimalCast { precision: 4, scale: 1 },
        };
        assert_eq!(exact_cast.eval(&read).unwrap(), Value::Decimal { scale: 1, unscaled: 125 });
        let inexact_cast = ScalarExpr::CastDecimal {
            value: Box::new(col(1)),
            target: CheckedDecimalCast { precision: 4, scale: 1 },
        };
        assert!(matches!(inexact_cast.eval(&read), Err(ScalarError::TypeInexact(_))));
        let narrow_cast = ScalarExpr::CastDecimal {
            value: Box::new(col(0)),
            target: CheckedDecimalCast { precision: 3, scale: 2 },
        };
        assert!(matches!(narrow_cast.eval(&read), Err(ScalarError::OutOfRange(_))));
    }

    #[test]
    fn membership_and_three_valued_logic_match_ir() {
        let row = [Value::Null, Value::Bool(true)];
        let read = |at: &usize| &row[*at];
        let null_in = ScalarExpr::Membership { value: Box::new(col(0)), members: vec![Value::Null, Value::Int64(1)] };
        assert_eq!(null_in.eval(&read).unwrap(), Value::Bool(true));
        let null_not_in = ScalarExpr::Membership { value: Box::new(col(0)), members: vec![Value::Int64(1)] };
        assert_eq!(null_not_in.eval(&read).unwrap(), Value::Bool(false));
        // Comparison is two-valued: not (null > 1) is true.
        let not_gt = apply(ScalarOp::Not, vec![apply(ScalarOp::Gt, vec![col(0), lit(Value::Int64(1))])]);
        assert_eq!(not_gt.eval(&read).unwrap(), Value::Bool(true));
        // Bare null boolean under not stays null, so holds() is false.
        let not_null_bool = apply(ScalarOp::Not, vec![col(0)]);
        assert_eq!(not_null_bool.eval(&read).unwrap(), Value::Null);
        assert!(!not_null_bool.holds(&read).unwrap());
        // Empty membership is valid and evaluates to false for null and non-null alike.
        let empty_in = ScalarExpr::Membership { value: Box::new(col(0)), members: vec![] };
        assert!(empty_in.check().is_ok());
        assert_eq!(empty_in.eval(&read).unwrap(), Value::Bool(false));
        assert!(empty_in.is_two_valued_bool());
        assert!(not_gt.is_two_valued_bool());
        assert!(!col(0).is_two_valued_bool());
        assert!(!not_null_bool.is_two_valued_bool());
    }
}
