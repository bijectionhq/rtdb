//! Passive computed scalar expressions over the composed tuples of a join.
//!
//! Expressions evaluate under the relation IR's exact semantics:
//! - A comparison follows SQL: beside a `Null` it is unknown, which is `Null`, and `IsNull` asks for a null.
//!   Two present operands compare in the canonical order below ([`compare_truth`]).
//! - Predicates, row filters, keys, groups, orders, extrema and distinct counts share one canonical order
//!   ([`compare_values`]): `Null` has one place, decimals compare numerically across scales without rounding, `-0` is
//!   below `+0`, and every `NaN` is one value, equal to itself and above `+inf`. This is the native typed
//!   profile. In the SQL profile both zeros are one number (`spec/sql.allium`), and
//!   `rtdb_value::order::OrderKey` decides it, never this module.
//! - Logical `And`, `Or` and `Not` follow three-valued SQL logic. A false operand of `And` and a true one of `Or` decide
//!   also beside an operand that fails, in every order (verified `connective`).
//! - `Coalesce` and `Case` short-circuit so unreachable branches never evaluate.
//! - `Membership` is the disjunction of the same equalities: unknown for a `Null` value, and unknown rather than false
//!   when no member matches and one is `Null`. An empty list holds no value, so it is false.
//! - Checked arithmetic (`Add`, `Subtract`, `Multiply`, `Divide`, `AddMicros`) returns `Null` on a `Null`
//!   operand, refuses `Int64`/`Decimal`/`Timestamp` overflow as [`ScalarError::OutOfRange`], returns `Null`
//!   for non-finite floating results, and refuses rounding in checked decimal casts as
//!   [`ScalarError::TypeInexact`]. `Int64` division is SQL's: it truncates toward zero and refuses a zero divisor as
//!   [`ScalarError::ByZero`] (verified `rtdb_value::division::quotient`, Lean `RTDB.Query.Arithmetic`), as every
//!   integer division in RTDB does.
mod alike;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(super) mod connective;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod kind;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod rescale;
mod value_order;

use alike::alike;
use connective::Connective;
pub use kind::Kind;
pub use value_order::compare_values;

use crate::{
    errors::{INVALID_PREDICATE, SCALAR_BY_ZERO, SCALAR_INEXACT, SCALAR_OVERFLOW},
    filter::Compare,
    model::{ColumnType, F64, MAX_DECIMAL_PRECISION, MAX_FILTER_TERMS, Value},
    ordered_merge::keyset::componentwise,
    query::equijoin::join_key::has_order,
};
use rtdb_value::{decimal_order, division, error::Anomaly, truth};
use std::cmp::Ordering;

/// The most AST nodes one scalar expression may hold.
pub const MAX_EXPR_NODES: usize = MAX_FILTER_TERMS;

/// The maximum nesting depth one scalar expression or predicate tree may hold.
pub const MAX_EXPR_DEPTH: usize = 64;

/// The most `when` branches one `Case` expression may hold.
pub const MAX_CASE_BRANCHES: usize = 64;

/// Earliest UTC instant representable in relation-IR (`0001-01-01T00:00:00Z`), in microseconds.
pub const MIN_TIMESTAMP_MICROS: i64 = -62_135_596_800_000_000;

/// Latest UTC instant representable in relation-IR (`9999-12-31T23:59:59.999999Z`), in microseconds.
pub const MAX_TIMESTAMP_MICROS: i64 = 253_402_300_799_999_999;

/// A typed evaluation or validation error from a computed scalar expression.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ScalarError {
    Invalid(String),
    OutOfRange(String),
    TypeInexact(String),
    /// An integer division by zero.
    ByZero(String),
}

impl ScalarError {
    pub fn into_anomaly(self) -> Anomaly {
        match self {
            Self::Invalid(detail) => Anomaly::from_code(INVALID_PREDICATE, detail),
            Self::OutOfRange(detail) => Anomaly::from_code(SCALAR_OVERFLOW, detail),
            Self::TypeInexact(detail) => Anomaly::from_code(SCALAR_INEXACT, detail),
            Self::ByZero(detail) => Anomaly::from_code(SCALAR_BY_ZERO, detail),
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
    /// Validate node budget, nesting depth, operator arities, membership domains,
    /// case branch caps and cast domains.
    pub fn check(&self) -> Result<(), ScalarError> {
        self.check_depth(1)
    }

    pub(crate) fn check_depth(&self, start_depth: usize) -> Result<(), ScalarError> {
        let mut nodes = 0usize;
        self.check_within(&mut nodes, start_depth)
    }

    fn check_within(&self, nodes: &mut usize, depth: usize) -> Result<(), ScalarError> {
        if depth > MAX_EXPR_DEPTH {
            return Err(ScalarError::Invalid(format!(
                "A scalar expression exceeds maximum nesting depth {MAX_EXPR_DEPTH}"
            )));
        }
        *nodes = nodes.saturating_add(1);
        if *nodes > MAX_EXPR_NODES {
            return Err(ScalarError::Invalid(format!(
                "A scalar expression holds more than {MAX_EXPR_NODES} nodes"
            )));
        }
        let next_depth = depth.saturating_add(1);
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
                    arg.check_within(nodes, next_depth)?;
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
                let mut domain: Option<&Value> = None;
                for member in members {
                    if !is_comparable_scalar(member) {
                        return Err(ScalarError::Invalid(format!(
                            "Membership member is not a comparable scalar: {member:?}"
                        )));
                    }
                    if !member.is_null() {
                        if let Some(prev) = domain {
                            if !same_value_domain(prev, member) {
                                return Err(ScalarError::Invalid(format!(
                                    "Membership members mix incompatible domains: {prev:?} and {member:?}"
                                )));
                            }
                        } else {
                            domain = Some(member);
                        }
                    }
                }
                value.check_within(nodes, next_depth)
            }
            Self::Case { branches, otherwise } => {
                if branches.is_empty() || branches.len() > MAX_CASE_BRANCHES {
                    return Err(ScalarError::Invalid(format!(
                        "A conditional holds 1 to {MAX_CASE_BRANCHES} branches"
                    )));
                }
                for branch in branches {
                    branch.condition.check_within(nodes, next_depth)?;
                    branch.value.check_within(nodes, next_depth)?;
                }
                otherwise.check_within(nodes, next_depth)
            }
            Self::CastDecimal { value, target } => {
                if !(1..=MAX_DECIMAL_PRECISION).contains(&target.precision) || target.scale > target.precision {
                    return Err(ScalarError::Invalid(format!(
                        "Invalid decimal cast target DECIMAL({}, {})",
                        target.precision, target.scale
                    )));
                }
                value.check_within(nodes, next_depth)
            }
        }
    }

    /// Whether the expression can fail for a row, where `kinds` says what a column can hold. True where that is not known.
    ///
    /// The planner of a join, a live join and the early stop of a fresh one all ask this, and a row is judged by the same
    /// table ([`Kind::compares`]).
    pub fn can_fail(&self, kinds: &impl Fn(&C) -> Kind) -> bool { self.outcome(kinds).0 }

    /// Whether the expression can fail as a condition, which has to be true, false or unknown.
    pub(super) fn can_fail_as_truth(&self, kinds: &impl Fn(&C) -> Kind) -> bool {
        let (fails, kind) = self.outcome(kinds);
        fails || !kind.is_truth()
    }

    /// What the value of one of several expressions can be, where each of them can be asked.
    fn one_of<'e>(values: impl Iterator<Item = &'e Self>, kinds: &impl Fn(&C) -> Kind) -> (bool, Kind)
    where
        C: 'e,
    {
        let mut either = (false, Kind::Null);
        for value in values {
            let (fails, kind) = value.outcome(kinds);
            either = (either.0 || fails, either.1.or(kind));
        }
        either
    }

    /// Whether the expression can fail, and what it gives where it doesn't.
    pub(crate) fn outcome(&self, kinds: &impl Fn(&C) -> Kind) -> (bool, Kind) {
        match self {
            Self::Column(column) => (false, kinds(column)),
            Self::Literal(value) => (false, Kind::of_value(value)),
            Self::Membership { value, members } => {
                let (fails, kind) = value.outcome(kinds);
                let compares = kind.compares(Kind::Null) && members.iter().all(|member| kind.compares(Kind::of_value(member)));
                (fails || !compares, Kind::Bool)
            }
            Self::Case { branches, otherwise } => {
                let asked = branches.iter().any(|branch| branch.condition.can_fail_as_truth(kinds));
                let (fails, kind) = Self::one_of(branches.iter().map(|branch| &branch.value).chain([otherwise.as_ref()]), kinds);
                (asked || fails, kind)
            }
            Self::CastDecimal { .. } => (true, Kind::Exact),
            Self::Apply { op, args } => match (op, args.as_slice()) {
                (ScalarOp::Eq | ScalarOp::Ne | ScalarOp::Lt | ScalarOp::Le | ScalarOp::Gt | ScalarOp::Ge, [left, right]) => {
                    let ((left_fails, left), (right_fails, right)) = (left.outcome(kinds), right.outcome(kinds));
                    (left_fails || right_fails || !left.compares(right), Kind::Bool)
                }
                (ScalarOp::And | ScalarOp::Or, [_, ..]) | (ScalarOp::Not, [_]) =>
                    (args.iter().any(|arg| arg.can_fail_as_truth(kinds)), Kind::Bool),
                (ScalarOp::IsNull, [arg]) => (arg.can_fail(kinds), Kind::Bool),
                (ScalarOp::Coalesce, [_, ..]) => Self::one_of(args.iter(), kinds),
                // Arithmetic can overflow. Any other form is refused for its number of operands.
                _ => (true, Kind::Open),
            },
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
                // Always evaluate the tested expression first, even when `members` is empty,
                // so checked arithmetic overflows, inexact casts, and non-comparable values
                // surface identically to non-empty membership and the reference interpreter.
                let tested = value.eval(read)?;
                if !is_comparable_scalar(&tested) {
                    return Err(ScalarError::Invalid(format!(
                        "Membership does not apply to non-comparable value {tested:?}"
                    )));
                }
                // Every member is compared, so a member of another domain refuses whatever matched before it.
                let mut held = Some(false);
                for member in members {
                    held = truth::or(held, compare_truth(Compare::Eq, &tested, member)?);
                }
                Ok(from_truth(held))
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

    /// The truth of a boolean expression, where `Value::Null` is unknown (`None`).
    /// Any other value refuses as [`ScalarError::Invalid`].
    pub fn truth<'v>(&self, read: &impl Fn(&C) -> &'v Value) -> Result<Option<bool>, ScalarError> {
        match self.eval(read)? {
            Value::Bool(flag) => Ok(Some(flag)),
            Value::Null => Ok(None),
            other => Err(ScalarError::Invalid(format!(
                "A boolean condition expects boolean or null, got {other:?}"
            ))),
        }
    }

    /// Whether the expression is true. An unknown condition does not hold.
    pub fn holds<'v>(&self, read: &impl Fn(&C) -> &'v Value) -> Result<bool, ScalarError> {
        Ok(self.truth(read)? == Some(true))
    }
}

impl<C> ScalarExpr<C> {
    /// Whether the expression keeps a tuple as an ON or a WHERE. Each operand of its outermost `And` is a conjunct: one that is
    /// false or unknown drops the tuple, also beside one that fails.
    pub(super) fn keeps<'v>(&self, read: &impl Fn(&C) -> &'v Value) -> Result<bool, ScalarError> {
        match self {
            Self::Apply { op: ScalarOp::And, args } if !args.is_empty() => {
                let mut held = Connective::and();
                for arg in args {
                    if held.take(arg.keeps(read).map(Some)) { break; }
                }
                Ok(held.finish()? == Some(true))
            }
            condition => condition.holds(read),
        }
    }
}

/// The value of a truth: unknown is `Null`.
fn from_truth(truth: Option<bool>) -> Value {
    truth.map_or(Value::Null, Value::Bool)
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

/// Whether `value` belongs to an ordered scalar domain admissible in relation-IR
/// comparisons and membership tests. `Null` is admissible and leaves them unknown; vector, spatial, list, and struct values are not.
pub fn is_comparable_scalar(value: &Value) -> bool { has_order(value) }

/// Whether two values share one relation-IR comparison domain.
/// `Null` is compatible with every comparable scalar domain; exact numerics (`Int64`
/// and `Decimal`) share one exact numeric domain; binary64 (`Float64`) never compares
/// with exact integers or decimals.
pub fn same_value_domain(left: &Value, right: &Value) -> bool {
    Kind::of_value(left).compares(Kind::of_value(right))
}

impl Kind {
    pub fn of_value(value: &Value) -> Self {
        match value {
            Value::Null => Self::Null,
            Value::Bool(_) => Self::Bool,
            Value::Int64(_) | Value::Decimal { .. } => Self::Exact,
            Value::Float64(_) => Self::Float,
            Value::Utf8(_) => Self::Utf8,
            Value::Binary(_) => Self::Binary,
            Value::Timestamp(_) => Self::Timestamp,
            Value::Id(_) => Self::Id,
            Value::Vector(_) | Value::Point { .. } | Value::List(_) | Value::Struct(_) | Value::Geometry(_) => Self::Open,
        }
    }

    /// What a column of the type can hold, or [`Kind::Open`] where the type is not known.
    pub fn of_type(ty: Option<&ColumnType>) -> Self {
        match ty {
            Some(ColumnType::Bool) => Self::Bool,
            Some(ColumnType::Int64 | ColumnType::Decimal { .. }) => Self::Exact,
            Some(ColumnType::Float64) => Self::Float,
            Some(ColumnType::Utf8) => Self::Utf8,
            Some(ColumnType::Binary) => Self::Binary,
            Some(ColumnType::Timestamp) => Self::Timestamp,
            Some(ColumnType::Id) => Self::Id,
            Some(ColumnType::Vector { .. } | ColumnType::Point | ColumnType::List(_) | ColumnType::Struct(_)
                | ColumnType::Geometry) | None => Self::Open,
        }
    }
}

/// The order of two values of one kind that is no number and that no ordered index holds.
fn unkeyed(left: &Value, right: &Value) -> Ordering { left.cmp(right) }

/// The one form of an exact number: an integer where the value is one that `Int64` holds, and otherwise the decimal
/// with no trailing zero (verified `decimal_order::reduced`). Two exact numbers have the same form exactly where
/// [`compare_values`] ties them. Every other value is its own form.
pub fn number_form(value: Value) -> Value {
    let Value::Decimal { scale, unscaled } = value else { return value };
    let (unscaled, scale) = decimal_order::reduced(unscaled, scale);
    match i64::try_from(unscaled) {
        Ok(whole) if scale == 0 => Value::Int64(whole),
        _ => Value::Decimal { scale, unscaled },
    }
}

/// The canonical order of two operands of one domain ([`compare_values`]). A null has its place there; a predicate asks
/// [`compare_truth`]. Refuses non-comparable variants and cross-domain pairs (such as `Int64` vs `Float64`) instead of
/// falling through to enum-discriminant order.
pub fn try_compare_values(left: &Value, right: &Value) -> Result<Ordering, ScalarError> {
    if !same_value_domain(left, right) {
        return Err(ScalarError::Invalid(format!(
            "Cannot compare values of incompatible domains: {left:?} and {right:?}"
        )));
    }
    Ok(compare_values(left, right))
}

/// The SQL truth of a comparison: unknown (`None`) beside a null, and otherwise decided by the canonical order of the
/// operands (verified `rtdb_value::truth::compared`, Lean `Relational.decided`), so a predicate between two tables and a row
/// filter on one of them select alike.
/// Refuses what [`try_compare_values`] refuses, so a null operand hides no operand of a domain that has no order.
pub fn compare_truth(op: Compare, left: &Value, right: &Value) -> Result<Option<bool>, ScalarError> {
    let order = try_compare_values(left, right)?;
    Ok(truth::compared(op.relation(), (!left.is_null() && !right.is_null()).then(|| order.into())))
}

/// Compare two composite key tuples componentwise under [`compare_values`].
pub fn compare_key(left: &[Value], right: &[Value]) -> Ordering {
    componentwise(left, right, compare_values)
}

/// Canonical value wrapper whose `Ord`/`Eq` follows the relation IR's total
/// value order ([`compare_values`]: cross-scale decimals compare numerically
/// equal, floats follow binary64 total order, and `Null` is lowest).
///
/// Shared across snapshot folding (`MeasureFold::CountDistinct`), incremental
/// maintenance (`MaintainedRelation`), and group-key indexing so snapshot and
/// maintained operators always agree on value equality.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct RelationValue(pub Value);

impl RelationValue {
    /// The value in its canonical form, which a group key and a distinct count keep: one NaN, and two zeros.
    pub(crate) fn canonical(value: Value) -> Self { Self(value.canonical()) }

    pub fn as_value(&self) -> &Value {
        &self.0
    }

    pub fn into_inner(self) -> Value {
        self.0
    }

    pub fn held_bytes(&self) -> usize {
        self.0.held_bytes()
    }
}

impl PartialEq for RelationValue {
    fn eq(&self, other: &Self) -> bool {
        compare_values(&self.0, &other.0).is_eq()
    }
}

impl Eq for RelationValue {}

impl PartialOrd for RelationValue {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for RelationValue {
    fn cmp(&self, other: &Self) -> Ordering {
        compare_values(&self.0, &other.0)
    }
}

/// Composite group key comparing componentwise via [`RelationValue`] /
/// [`compare_values`], ensuring numerically equal cross-scale decimals
/// (`12.5` vs `12.50`) collapse into one group in both snapshot and maintained
/// operators.
///
/// This is grouping in the native typed profile: null groups with null, every NaN is one group, and the two zeros are two
/// groups. A SQL group holds both zeros and is another relation (`rtdb_value::order::OrderKey::same_sql_group`).
/// [`Self::from_values`] keeps one form of each NaN, so the bits that a group shows do not depend on which row came first.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
pub struct GroupKey(pub Vec<RelationValue>);

impl GroupKey {
    pub fn empty() -> Self {
        Self(Vec::new())
    }

    pub fn from_values(values: Vec<Value>) -> Self {
        Self(values.into_iter().map(RelationValue::canonical).collect())
    }

    pub fn to_values(&self) -> Vec<Value> {
        self.0.iter().map(|v| v.0.clone()).collect()
    }

    pub fn into_values(self) -> Vec<Value> {
        self.0.into_iter().map(|v| v.0).collect()
    }

    pub fn held_bytes(&self) -> u64 {
        self.0
            .iter()
            .fold(std::mem::size_of::<Vec<RelationValue>>() as u64, |acc, v| {
                acc.saturating_add(v.held_bytes() as u64)
            })
    }

    pub fn checked_held_bytes(&self) -> Option<u64> {
        let base = u64::try_from(std::mem::size_of::<Vec<RelationValue>>()).ok()?;
        self.0.iter().try_fold(base, |acc, v| {
            acc.checked_add(u64::try_from(v.held_bytes()).ok()?)
        })
    }
}

fn eval_apply<'v, C>(
    op: ScalarOp,
    args: &[ScalarExpr<C>],
    read: &impl Fn(&C) -> &'v Value,
) -> Result<Value, ScalarError> {
    match op {
        ScalarOp::Eq | ScalarOp::Ne | ScalarOp::Lt | ScalarOp::Le | ScalarOp::Gt | ScalarOp::Ge => {
            let [left, right] = args else {
                return Err(ScalarError::Invalid(format!("Comparison {op:?} expects 2 operands")));
            };
            let left = left.eval(read)?;
            let right = right.eval(read)?;
            let compare = match op {
                ScalarOp::Eq => Compare::Eq,
                ScalarOp::Ne => Compare::Ne,
                ScalarOp::Lt => Compare::Lt,
                ScalarOp::Le => Compare::Le,
                ScalarOp::Gt => Compare::Gt,
                ScalarOp::Ge => Compare::Ge,
                _ => return Err(ScalarError::Invalid(format!("{op:?} is not a comparison"))),
            };
            Ok(from_truth(compare_truth(compare, &left, &right)?))
        }
        ScalarOp::And | ScalarOp::Or => {
            if args.is_empty() {
                return Err(ScalarError::Invalid(format!("Logical {op:?} expects at least 1 operand")));
            }
            let mut held = if op == ScalarOp::Or { Connective::or() } else { Connective::and() };
            for arg in args {
                if held.take(arg.truth(read)) { break; }
            }
            Ok(from_truth(held.finish()?))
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
                (Value::Timestamp(instant), Value::Int64(micros)) => {
                    let next = instant
                        .checked_add(micros)
                        .ok_or_else(|| ScalarError::OutOfRange("An instant addition leaves Int64 microseconds".into()))?;
                    if !(MIN_TIMESTAMP_MICROS..=MAX_TIMESTAMP_MICROS).contains(&next) {
                        return Err(ScalarError::OutOfRange(
                            "An instant addition leaves UTC years 0001 through 9999".into(),
                        ));
                    }
                    Ok(Value::Timestamp(next))
                }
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

fn normalize_decimal(mut unscaled: i128, mut scale: u8) -> (i128, u8) {
    if unscaled == 0 {
        return (0, 0);
    }
    while scale > 0 && unscaled % 10 == 0 {
        unscaled /= 10;
        scale -= 1;
    }
    (unscaled, scale)
}

fn decimal_checked(unscaled: i128, scale: u8) -> Result<Value, ScalarError> {
    if scale <= MAX_DECIMAL_PRECISION && fits_decimal(unscaled, MAX_DECIMAL_PRECISION) {
        return Ok(Value::Decimal { scale, unscaled });
    }
    let (norm_unscaled, norm_scale) = normalize_decimal(unscaled, scale);
    if norm_scale > MAX_DECIMAL_PRECISION || !fits_decimal(norm_unscaled, MAX_DECIMAL_PRECISION) {
        return Err(ScalarError::OutOfRange(format!(
            "A decimal result exceeds {MAX_DECIMAL_PRECISION} digits"
        )));
    }
    Ok(Value::Decimal { scale: norm_scale, unscaled: norm_unscaled })
}

fn not_arithmetic(op: ScalarOp) -> ScalarError { ScalarError::Invalid(format!("{op:?} is not arithmetic")) }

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
                if let Some(scale) = x_s.checked_add(y_s)
                    && scale <= MAX_DECIMAL_PRECISION
                    && let Some(product) = x_n.checked_mul(y_n)
                    && fits_decimal(product, MAX_DECIMAL_PRECISION)
                {
                    return Ok(Value::Decimal { scale, unscaled: product });
                }
                let (nx, sx) = normalize_decimal(x_n, x_s);
                let (ny, sy) = normalize_decimal(y_n, y_s);
                let scale = sx.checked_add(sy).ok_or_else(|| {
                    ScalarError::OutOfRange("A decimal multiply scale exceeds 38".into())
                })?;
                let product = nx
                    .checked_mul(ny)
                    .ok_or_else(|| ScalarError::OutOfRange("A decimal multiply leaves 38 digits".into()))?;
                decimal_checked(product, scale)
            }
            ScalarOp::Add | ScalarOp::Subtract => {
                let combine = |lx: i128, sx: u8, ry: i128, sy: u8| -> Option<(i128, u8)> {
                    let scale = sx.max(sy);
                    let left = lx.checked_mul(pow10(scale - sx)?)?;
                    let right = ry.checked_mul(pow10(scale - sy)?)?;
                    let combined = match op {
                        ScalarOp::Add => left.checked_add(right)?,
                        ScalarOp::Subtract => left.checked_sub(right)?,
                        _ => return None,
                    };
                    Some((combined, scale))
                };
                if let Some((combined, scale)) = combine(x_n, x_s, y_n, y_s)
                    && scale <= MAX_DECIMAL_PRECISION
                    && fits_decimal(combined, MAX_DECIMAL_PRECISION)
                {
                    return Ok(Value::Decimal { scale, unscaled: combined });
                }
                let (nx, sx) = normalize_decimal(x_n, x_s);
                let (ny, sy) = normalize_decimal(y_n, y_s);
                let (combined, scale) = combine(nx, sx, ny, sy)
                    .ok_or_else(|| ScalarError::OutOfRange("A decimal sum leaves 38 digits".into()))?;
                decimal_checked(combined, scale)
            }
            ScalarOp::Divide => Err(ScalarError::Invalid("Decimal division is unsupported".into())),
            _ => Err(not_arithmetic(op)),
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
            ScalarOp::Divide => int64_quotient(x, y),
            _ => Err(not_arithmetic(op)),
        },
        (Value::Float64(F64(x)), Value::Float64(F64(y))) => {
            let result = match op {
                ScalarOp::Add => x + y,
                ScalarOp::Subtract => x - y,
                ScalarOp::Multiply => x * y,
                ScalarOp::Divide => x / y,
                _ => return Err(not_arithmetic(op)),
            };
            Ok(if result.is_finite() { Value::Float64(F64(result)) } else { Value::Null })
        }
        (a, b) => Err(ScalarError::Invalid(format!("{op:?} over incompatible values {a:?} and {b:?}"))),
    }
}

/// `Int64` division: the truncated quotient of verified `division::quotient`, narrowed once to 64 bits, so a zero
/// divisor is refused and `i64::MIN / -1` is the one overflow.
fn int64_quotient(x: i64, y: i64) -> Result<Value, ScalarError> {
    let overflow = || ScalarError::OutOfRange("An Int64 divide leaves 64 bits".into());
    match division::quotient(i128::from(x), i128::from(y)) {
        Ok(quotient) => i64::try_from(quotient).map(Value::Int64).map_err(|_| overflow()),
        Err(division::Refusal::ByZero) => Err(ScalarError::ByZero("An Int64 divide by zero".into())),
        Err(division::Refusal::Overflow) => Err(overflow()),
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
    let Some((n, s)) = exact_of(&value) else {
        return Err(ScalarError::Invalid(format!("A decimal cast does not apply to {value:?}")));
    };
    let n = rescale::rescaled(n, s, target.scale).map_err(|refused| match refused {
        rescale::Unscaled::Rounds => ScalarError::TypeInexact(format!(
            "Value has more than {} decimal places; a checked cast never rounds",
            target.scale
        )),
        rescale::Unscaled::TooWide => ScalarError::OutOfRange("A decimal cast rescale leaves 38 digits".into()),
    })?;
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
    use super::{CaseBranch, CheckedDecimalCast, Kind, ScalarError, ScalarExpr, ScalarOp, compare_values};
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
        // The term that decides wins in the other order too.
        for decided in [&false_and, &true_or] {
            let ScalarExpr::Apply { op, args } = decided else { unreachable!() };
            let turned = apply(*op, args.iter().rev().cloned().collect());
            assert_eq!(turned.eval(&read).unwrap(), decided.eval(&read).unwrap());
        }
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
    fn int64_division_by_zero_is_refused_and_min_over_neg_one_overflows() {
        let row = [Value::Int64(10), Value::Int64(0), Value::Int64(i64::MIN), Value::Int64(-1)];
        let read = |at: &usize| &row[*at];
        assert!(matches!(apply(ScalarOp::Divide, vec![col(0), col(1)]).eval(&read), Err(ScalarError::ByZero(_))));
        assert_eq!(apply(ScalarOp::Divide, vec![col(0), lit(Value::Int64(3))]).eval(&read).unwrap(), Value::Int64(3));
        assert_eq!(apply(ScalarOp::Divide, vec![lit(Value::Int64(-7)), lit(Value::Int64(2))]).eval(&read).unwrap(), Value::Int64(-3));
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
        let member = |value, members| ScalarExpr::Membership { value: Box::new(value), members };
        // A null is a member of no list, not even of one that holds a null.
        for members in [vec![Value::Null, Value::Int64(1)], vec![Value::Int64(1)]] {
            assert_eq!(member(col(0), members).eval(&read).unwrap(), Value::Null);
        }
        // Beside a null member an unmatched value may still be that member.
        let two = || lit(Value::Int64(2));
        assert_eq!(member(two(), vec![Value::Null, Value::Int64(2)]).eval(&read).unwrap(), Value::Bool(true));
        assert_eq!(member(two(), vec![Value::Null, Value::Int64(1)]).eval(&read).unwrap(), Value::Null);
        assert_eq!(member(two(), vec![Value::Int64(1)]).eval(&read).unwrap(), Value::Bool(false));
        // A comparison with null is unknown, and so is its negation. Only IsNull asks for a null.
        for op in [ScalarOp::Eq, ScalarOp::Ne, ScalarOp::Lt, ScalarOp::Le, ScalarOp::Gt, ScalarOp::Ge] {
            for other in [Value::Int64(1), Value::Null] {
                let test = apply(op, vec![col(0), lit(other)]);
                assert_eq!(test.eval(&read).unwrap(), Value::Null);
                assert!(!apply(ScalarOp::Not, vec![test]).holds(&read).unwrap());
            }
        }
        assert_eq!(apply(ScalarOp::IsNull, vec![col(0)]).eval(&read).unwrap(), Value::Bool(true));
        // Bare null boolean under not stays null, so holds() is false.
        let not_null_bool = apply(ScalarOp::Not, vec![col(0)]);
        assert_eq!(not_null_bool.eval(&read).unwrap(), Value::Null);
        assert!(!not_null_bool.holds(&read).unwrap());
        // Empty membership is valid and evaluates to false for null and non-null alike.
        let empty_in = ScalarExpr::Membership { value: Box::new(col(0)), members: vec![] };
        assert!(empty_in.check().is_ok());
        assert_eq!(empty_in.eval(&read).unwrap(), Value::Bool(false));
    }

    #[test]
    fn empty_membership_evaluates_tested_value_and_propagates_errors() {
        use crate::model::F32;

        let row = [
            Value::Int64(i64::MAX),
            Value::Decimal { scale: 2, unscaled: 5 },
            Value::Vector(vec![F32(1.0)]),
            Value::Int64(7),
        ];
        let read = |at: &usize| &row[*at];

        // Overflow inside empty membership must fail instead of folding to false.
        let overflow_in_empty = ScalarExpr::Membership {
            value: Box::new(apply(ScalarOp::Add, vec![col(0), lit(Value::Int64(1))])),
            members: vec![],
        };
        assert!(overflow_in_empty.check().is_ok());
        assert!(matches!(overflow_in_empty.eval(&read), Err(ScalarError::OutOfRange(_))));

        // Inexact checked decimal cast inside empty membership must fail TypeInexact.
        let inexact_in_empty = ScalarExpr::Membership {
            value: Box::new(ScalarExpr::CastDecimal {
                value: Box::new(col(1)),
                target: CheckedDecimalCast { precision: 4, scale: 1 },
            }),
            members: vec![],
        };
        assert!(inexact_in_empty.check().is_ok());
        assert!(matches!(inexact_in_empty.eval(&read), Err(ScalarError::TypeInexact(_))));

        // Non-comparable scalar tested against empty membership refuses Invalid.
        let vector_in_empty = ScalarExpr::Membership { value: Box::new(col(2)), members: vec![] };
        assert!(matches!(vector_in_empty.eval(&read), Err(ScalarError::Invalid(_))));

        // Valid scalar against empty membership evaluates to false.
        let valid_empty = ScalarExpr::Membership { value: Box::new(col(3)), members: vec![] };
        assert_eq!(valid_empty.eval(&read).unwrap(), Value::Bool(false));
    }

    #[test]
    fn holds_and_case_refuse_non_boolean_conditions() {
        let row = [Value::Int64(1), Value::Utf8("true".into()), Value::Null, Value::Bool(false)];
        let read = |at: &usize| &row[*at];
        assert!(matches!(col(0).holds(&read), Err(ScalarError::Invalid(_))));
        assert!(matches!(col(1).holds(&read), Err(ScalarError::Invalid(_))));
        assert!(!col(2).holds(&read).unwrap());
        assert!(!col(3).holds(&read).unwrap());

        let bad_case = ScalarExpr::Case {
            branches: vec![CaseBranch { condition: col(0), value: lit(Value::Int64(10)) }],
            otherwise: Box::new(lit(Value::Int64(20))),
        };
        assert!(matches!(bad_case.eval(&read), Err(ScalarError::Invalid(_))));

        // Null condition skips branch and falls through to otherwise without error.
        let null_cond_case = ScalarExpr::Case {
            branches: vec![CaseBranch {
                condition: col(2),
                value: apply(ScalarOp::Add, vec![lit(Value::Int64(i64::MAX)), lit(Value::Int64(1))]),
            }],
            otherwise: Box::new(lit(Value::Int64(99))),
        };
        assert_eq!(null_cond_case.eval(&read).unwrap(), Value::Int64(99));
    }

    /// Every comparison of two floats is the canonical one, and membership is its equality: the zeros differ, and a
    /// NaN is one value above every number.
    #[test]
    fn float_comparisons_follow_the_canonical_order() {
        let samples = [f64::NEG_INFINITY, -1.0, -0.0, 0.0, 1.0, f64::INFINITY, f64::NAN];
        for (at, left) in samples.into_iter().enumerate() {
            for (other, right) in samples.into_iter().enumerate() {
                let row = [Value::Float64(F64(left)), Value::Float64(F64(right))];
                let read = |at: &usize| &row[*at];
                for (op, holds) in [
                    (ScalarOp::Eq, at == other), (ScalarOp::Ne, at != other), (ScalarOp::Lt, at < other),
                    (ScalarOp::Le, at <= other), (ScalarOp::Gt, at > other), (ScalarOp::Ge, at >= other),
                ] {
                    assert_eq!(apply(op, vec![col(0), col(1)]).eval(&read).unwrap(), Value::Bool(holds), "{left} {op:?} {right}");
                }
                let member = ScalarExpr::Membership { value: Box::new(col(0)), members: vec![row[1].clone()] };
                assert_eq!(member.eval(&read).unwrap(), Value::Bool(at == other));
            }
        }
    }

    #[test]
    fn cross_domain_and_non_comparable_comparisons_refuse() {
        use super::{is_comparable_scalar, same_value_domain, try_compare_values};
        use crate::model::F32;

        let row = [
            Value::Int64(10),
            Value::Float64(F64(10.0)),
            Value::Decimal { scale: 2, unscaled: 1000 },
            Value::Utf8("10".into()),
            Value::Vector(vec![F32(1.0)]),
            Value::Point { lon: F64(0.0), lat: F64(0.0) },
            Value::Geometry(vec![1, 2, 3]),
            Value::Null,
        ];
        let read = |at: &usize| &row[*at];

        assert!(!is_comparable_scalar(&row[4]));
        assert!(!is_comparable_scalar(&row[5]));
        assert!(!is_comparable_scalar(&row[6]));
        assert!(same_value_domain(&row[0], &row[2]));
        assert!(same_value_domain(&row[0], &row[7]));
        assert!(!same_value_domain(&row[0], &row[1]));
        assert!(!same_value_domain(&row[2], &row[1]));
        assert!(!same_value_domain(&row[0], &row[3]));

        // Exact numeric cross-domain (Int64 vs Decimal) succeeds.
        assert_eq!(try_compare_values(&row[0], &row[2]).unwrap(), Ordering::Equal);
        assert_eq!(apply(ScalarOp::Eq, vec![col(0), col(2)]).eval(&read).unwrap(), Value::Bool(true));

        // Int64 vs Float64 and Decimal vs Float64 refuse instead of enum-discriminant order.
        for (a, b) in [(0, 1), (2, 1), (0, 3), (4, 4), (5, 5), (6, 6)] {
            assert!(matches!(apply(ScalarOp::Eq, vec![col(a), col(b)]).eval(&read), Err(ScalarError::Invalid(_))));
            assert!(matches!(apply(ScalarOp::Lt, vec![col(a), col(b)]).eval(&read), Err(ScalarError::Invalid(_))));
        }

        // Membership refuses cross-domain tested value and mixed-domain member lists.
        let int_in_float = ScalarExpr::Membership {
            value: Box::new(col(0)),
            members: vec![Value::Float64(F64(10.0))],
        };
        assert!(matches!(int_in_float.eval(&read), Err(ScalarError::Invalid(_))));
        let mixed_members = ScalarExpr::Membership {
            value: Box::new(col(0)),
            members: vec![Value::Int64(10), Value::Float64(F64(10.0))],
        };
        assert!(matches!(mixed_members.check(), Err(ScalarError::Invalid(_))));
        let vec_member = ScalarExpr::Membership {
            value: Box::new(col(7)),
            members: vec![Value::Vector(vec![F32(1.0)])],
        };
        assert!(matches!(vec_member.check(), Err(ScalarError::Invalid(_))));
        // Cross-scale Decimal + Int64 membership succeeds.
        let exact_numeric_in = ScalarExpr::Membership {
            value: Box::new(col(0)),
            members: vec![Value::Decimal { scale: 2, unscaled: 1000 }],
        };
        assert!(exact_numeric_in.check().is_ok());
        assert_eq!(exact_numeric_in.eval(&read).unwrap(), Value::Bool(true));
    }

    #[test]
    fn add_micros_enforces_utc_year_bounds() {
        use super::{MAX_TIMESTAMP_MICROS, MIN_TIMESTAMP_MICROS};

        let row = [Value::Timestamp(MIN_TIMESTAMP_MICROS), Value::Timestamp(MAX_TIMESTAMP_MICROS)];
        let read = |at: &usize| &row[*at];

        assert_eq!(
            apply(ScalarOp::AddMicros, vec![col(0), lit(Value::Int64(0))]).eval(&read).unwrap(),
            Value::Timestamp(MIN_TIMESTAMP_MICROS)
        );
        assert_eq!(
            apply(ScalarOp::AddMicros, vec![col(1), lit(Value::Int64(0))]).eval(&read).unwrap(),
            Value::Timestamp(MAX_TIMESTAMP_MICROS)
        );
        assert!(matches!(
            apply(ScalarOp::AddMicros, vec![col(0), lit(Value::Int64(-1))]).eval(&read),
            Err(ScalarError::OutOfRange(_))
        ));
        assert!(matches!(
            apply(ScalarOp::AddMicros, vec![col(1), lit(Value::Int64(1))]).eval(&read),
            Err(ScalarError::OutOfRange(_))
        ));
        assert!(matches!(
            apply(ScalarOp::AddMicros, vec![col(1), lit(Value::Int64(i64::MAX))]).eval(&read),
            Err(ScalarError::OutOfRange(_))
        ));
    }

    #[test]
    fn decimal_arithmetic_normalizes_trailing_zeros_before_overflow() {
        let one_point_five_s20 = Value::Decimal { scale: 20, unscaled: 15 * 10i128.pow(19) };
        let two_s20 = Value::Decimal { scale: 20, unscaled: 2 * 10i128.pow(20) };
        let tiny_s20 = Value::Decimal { scale: 20, unscaled: 1 };
        let one_s30 = Value::Decimal { scale: 30, unscaled: 10i128.pow(30) };
        let hundred_m_s10 = Value::Decimal { scale: 10, unscaled: 10i128.pow(18) };
        let row = [one_point_five_s20, two_s20, tiny_s20, one_s30, hundred_m_s10];
        let read = |at: &usize| &row[*at];

        let prod = apply(ScalarOp::Multiply, vec![col(0), col(1)]).eval(&read).unwrap();
        assert_eq!(compare_values(&prod, &Value::Int64(3)), Ordering::Equal);
        assert!(matches!(
            apply(ScalarOp::Multiply, vec![col(2), col(2)]).eval(&read),
            Err(ScalarError::OutOfRange(_))
        ));
        let sum = apply(ScalarOp::Add, vec![col(3), col(4)]).eval(&read).unwrap();
        assert_eq!(compare_values(&sum, &Value::Int64(100_000_001)), Ordering::Equal);
    }

    #[test]
    fn expr_check_enforces_max_depth() {
        use super::MAX_EXPR_DEPTH;

        let mut at_limit = lit(Value::Bool(true));
        for _ in 1..MAX_EXPR_DEPTH {
            at_limit = apply(ScalarOp::Not, vec![at_limit]);
        }
        assert!(at_limit.check().is_ok());

        let over_limit = apply(ScalarOp::Not, vec![at_limit]);
        assert!(matches!(over_limit.check(), Err(ScalarError::Invalid(_))));
    }

    #[test]
    fn compare_values_obeys_total_preorder_transitivity_across_int_decimal_float_and_text() {
        let samples = [
            Value::Null,
            Value::Bool(false),
            Value::Bool(true),
            Value::Int64(-1),
            Value::Decimal { scale: 2, unscaled: -100 },
            Value::Int64(10),
            Value::Decimal { scale: 1, unscaled: 100 },
            Value::Decimal { scale: 2, unscaled: 1001 },
            Value::Float64(F64(-0.0)),
            Value::Float64(F64(0.0)),
            Value::Float64(F64(10.0)),
            Value::Float64(F64(f64::NAN)),
            Value::Utf8("x".into()),
            Value::Binary(vec![1]),
            Value::Timestamp(0),
            Value::Id(vec![1]),
            Value::Geometry(vec![1]),
        ];
        // Explicitly verify the F12-18 counterexamples: Int64 and Decimal share one rank,
        // so both order strictly below Float64 and Utf8.
        let int10 = Value::Int64(10);
        let dec10 = Value::Decimal { scale: 1, unscaled: 100 };
        let flt10 = Value::Float64(F64(10.0));
        let txt = Value::Utf8("x".into());
        assert_eq!(compare_values(&int10, &dec10), Ordering::Equal);
        assert_eq!(compare_values(&int10, &flt10), Ordering::Less);
        assert_eq!(compare_values(&dec10, &flt10), Ordering::Less);
        assert_eq!(compare_values(&int10, &txt), Ordering::Less);
        assert_eq!(compare_values(&dec10, &txt), Ordering::Less);

        // Verify reflexivity, antisymmetry, and transitivity across all triples in `samples`.
        for a in &samples {
            assert_eq!(compare_values(a, a), Ordering::Equal);
            for b in &samples {
                let ab = compare_values(a, b);
                assert_eq!(ab.reverse(), compare_values(b, a));
                // Values of one column, or beside an absent one, sort as their index keys do.
                let (mut left, mut right) = (Vec::new(), Vec::new());
                let keyed = rtdb_value::index_key::ordered_field(&a.field(), &mut left)
                    && rtdb_value::index_key::ordered_field(&b.field(), &mut right);
                if keyed && (std::mem::discriminant(a) == std::mem::discriminant(b) || a.is_null() || b.is_null()) {
                    assert_eq!(ab, left.cmp(&right), "{a:?} {b:?}");
                }
                for c in &samples {
                    let bc = compare_values(b, c);
                    let ac = compare_values(a, c);
                    if ab.is_le() && bc.is_le() {
                        assert!(ac.is_le(), "transitivity violated for ({a:?}, {b:?}, {c:?})");
                        if ab.is_lt() || bc.is_lt() {
                            assert!(ac.is_lt(), "strict transitivity violated for ({a:?}, {b:?}, {c:?})");
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn can_fail_classifies_arithmetic_casts_nested_case_coalesce_and_membership() {
        let (int, unknown) = (|_: &usize| Kind::Exact, |_: &usize| Kind::Open);
        let safe_cmp = apply(ScalarOp::Gt, vec![col(0), lit(Value::Int64(0))]);
        // An integer beside a float fails at its row, and so can a column of which nothing is known.
        assert!(apply(ScalarOp::Gt, vec![col(0), lit(Value::Float64(F64(0.0)))]).can_fail(&int));
        assert!(safe_cmp.can_fail(&unknown));
        assert!(!apply(ScalarOp::IsNull, vec![col(0)]).can_fail(&unknown));
        assert!(col(0).can_fail_as_truth(&int), "a number is no condition");
        let safe_case = ScalarExpr::Case {
            branches: vec![CaseBranch { condition: safe_cmp.clone(), value: lit(Value::Bool(true)) }],
            otherwise: Box::new(lit(Value::Bool(false))),
        };
        let safe_coalesce = apply(ScalarOp::Coalesce, vec![col(0), lit(Value::Int64(1))]);
        let safe_in = ScalarExpr::Membership { value: Box::new(col(0)), members: vec![Value::Int64(1)] };
        assert!(!col(0).can_fail(&int));
        assert!(!lit(Value::Int64(1)).can_fail(&int));
        assert!(!safe_cmp.can_fail(&int));
        assert!(!safe_case.can_fail(&int));
        assert!(!safe_coalesce.can_fail(&int));
        assert!(!safe_in.can_fail(&int));
        assert!(!apply(ScalarOp::IsNull, vec![col(0)]).can_fail(&int));
        assert!(!apply(ScalarOp::And, vec![safe_cmp.clone(), safe_case.clone()]).can_fail(&int));

        for op in [ScalarOp::Add, ScalarOp::Subtract, ScalarOp::Multiply, ScalarOp::Divide, ScalarOp::AddMicros] {
            assert!(apply(op, vec![col(0), lit(Value::Int64(1))]).can_fail(&int), "{op:?} must be fallible");
        }
        let cast = ScalarExpr::CastDecimal {
            value: Box::new(col(0)),
            target: CheckedDecimalCast { precision: 10, scale: 2 },
        };
        assert!(cast.can_fail(&int));
        assert!(ScalarExpr::Membership { value: Box::new(cast.clone()), members: vec![] }.can_fail(&int));
        assert!(apply(ScalarOp::Coalesce, vec![col(0), cast.clone()]).can_fail(&int));
        let nested_case = ScalarExpr::Case {
            branches: vec![CaseBranch { condition: safe_cmp.clone(), value: lit(Value::Int64(1)) }],
            otherwise: Box::new(ScalarExpr::Case {
                branches: vec![CaseBranch {
                    condition: apply(ScalarOp::Gt, vec![cast, lit(Value::Decimal { scale: 2, unscaled: 0 })]),
                    value: lit(Value::Int64(2)),
                }],
                otherwise: Box::new(lit(Value::Int64(3))),
            }),
        };
        assert!(nested_case.can_fail(&int));
        assert!(apply(ScalarOp::Or, vec![safe_cmp, apply(ScalarOp::Eq, vec![nested_case, lit(Value::Int64(2))])]).can_fail(&int));
    }
}
