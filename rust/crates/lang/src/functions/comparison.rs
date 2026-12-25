//! Comparison, equality, boolean, and type-predicate callables (Pass I §3.2, §3.4).
//!
//! All ordering delegates to `rtdb_value::order` (`OrderKey` and `compare_values`) as the single
//! exact order in the workspace.

use std::{cmp::Ordering, sync::Arc};

use arrow_array::{Array, BooleanArray};
use arrow_schema::DataType;
use rtdb_columnar::{ChargedColumn, FundedBooleanBuilder, FundedColumnBuilder};

use rtdb_value::{
    error::{Anomaly, Result},
    errors::OVERFLOW_ERROR,
    logical::{LogicalType, ScalarType},
    numeric::{integer, number},
    byte_difference, key_order,
    order::{OrderKey, compare_predicate_values, compare_sql_values, compare_values},
    truth::{self, Definite, Relation},
    value::Value,
};

use crate::arrow_kernel::{ArrowInput, check_row, filled_column};
use crate::catalog::{Body, ComputeOverload, FunctionDef, Nameable, Params, ResultRule, ScalarId, TypePattern};
use crate::comparison_step::{self, IdEqAnyStart};
use crate::context::EvalContext;
use crate::kernel::{ColumnFn, Kernel, Operand, RowFn};
use crate::volatility::Volatility;

fn is_null(v: &Value) -> bool {
    matches!(v, Value::Null | Value::Undefined)
}

fn eval_eq(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    if !comparison_step::binary_arity_valid(args.len()) {
        return Err(Anomaly::from_code(crate::errors::ARITY, "= expects 2 arguments"));
    }
    let [a, b] = args else {
        return Err(Anomaly::from_code(crate::errors::ARITY, "= expects 2 arguments"));
    };
    Ok(match crate::value_ops::sql_eq_values(a, b, ctx.timezone)? {
        Some(eq) => Value::Bool(eq),
        None => Value::Null,
    })
}

fn eval_not_eq(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [a, b] = args else {
        return Err(Anomaly::from_code(crate::errors::ARITY, "<> expects 2 arguments"));
    };
    Ok(truth_value(truth::not(crate::value_ops::sql_eq_values(a, b, ctx.timezone)?)))
}

fn eval_null_eq(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [a, b] = args else {
        return Err(Anomaly::from_code(crate::errors::ARITY, "null_eq expects 2 arguments"));
    };
    not_distinct(a, b, ctx).map(Value::Bool)
}

/// `IS NOT DISTINCT FROM`. `IS DISTINCT FROM` is its negation, and neither is ever unknown. `OrderKey::not_distinct`
/// decides it at every depth, NULL beside NULL included, through verified `truth::absent_equality`
/// (`NullEquality::Grouped`, Lean `Operators.absentEquality`).
fn not_distinct(a: &Value, b: &Value, ctx: &EvalContext<'_>) -> Result<bool> {
    Ok(OrderKey::from_value(a, ctx.timezone)?.not_distinct(&OrderKey::from_value(b, ctx.timezone)?))
}

/// `===`, which only XTQL has: `Value`'s own `==`. It converts nothing, so numbers of two types differ, it takes the two zeros
/// for one and a NaN for none, and NULL equals NULL. Two sets are never equal here. It is not [`eval_same_value`], which tells
/// the zeros apart, nor the equality of keys and groups.
fn eval_strict_eq(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a, b] = args else {
        return Err(Anomaly::from_code(crate::errors::ARITY, "=== expects 2 arguments"));
    };
    Ok(Value::Bool(comparison_step::strict_eq_result(
        matches!((a, b), (Value::Set(_), Value::Set(_))),
        a == b,
    )))
}

/// Whether an UPDATE would store what is stored already: `Value::is_same`, by which no expression tells the two apart. A field
/// that the row does not have is null.
fn eval_same_value(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a, b] = args else {
        return Err(Anomaly::from_code(crate::errors::ARITY, "_same_value expects 2 arguments"));
    };
    Ok(Value::Bool(comparison_step::same_value_result(is_null(a), is_null(b), a.is_same(b))))
}

fn eval_distinct_from(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [a, b] = args else {
        return Err(Anomaly::from_code(crate::errors::ARITY, "distinct_from expects 2 arguments"));
    };
    not_distinct(a, b, ctx).map(|same| Value::Bool(comparison_step::distinct_from_result(same)))
}

fn truth_value(truth: Option<bool>) -> Value {
    truth.map_or(Value::Null, Value::Bool)
}

/// An ordered comparison of two values: unknown when either is absent, else decided by their predicate order.
fn eval_cmp(args: &[Value], ctx: &EvalContext<'_>, relation: Relation) -> Result<Value> {
    let [a, b] = args else {
        return Err(Anomaly::from_code(crate::errors::ARITY, "Comparison expects 2 arguments"));
    };
    let order = if comparison_step::cmp_short_circuits_null(is_null(a), is_null(b)) {
        None
    } else {
        Some(compare_predicate_values(a, b, ctx.timezone)?.into())
    };
    Ok(truth_value(truth::compared(relation, order)))
}

fn eval_lt(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    eval_cmp(args, ctx, Relation::Lt)
}

fn eval_lt_eq(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    eval_cmp(args, ctx, Relation::LtEq)
}

fn eval_gt(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    eval_cmp(args, ctx, Relation::Gt)
}

fn eval_gt_eq(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    eval_cmp(args, ctx, Relation::GtEq)
}

fn comparison_arrow_type(operand: Operand<'_>) -> Result<Option<DataType>> {
    let physical = match operand {
        Operand::Column { array, field, .. } if comparison_step::arrow_column_metadata_eligible(field.metadata().is_empty()) => array.data_type().clone(),
        Operand::Constant(value @ (Value::F64(_) | Value::DateDay(_) | Value::DateMilli(_) | Value::Timestamp { .. })) => {
            rtdb_columnar::to_field("value", &value.logical_type())?.data_type().clone()
        }
        _ => return Ok(None),
    };
    Ok(matches!(physical, DataType::Float64 | DataType::Date32 | DataType::Date64 | DataType::Timestamp(..))
        .then_some(physical))
}

fn comparison_key<'a>(operand: Operand<'a>, row: usize, ctx: &EvalContext<'_>) -> Result<OrderKey<'a>> {
    match operand {
        Operand::Column { array, field, .. } => OrderKey::from_arrow(field, array, row, ctx.timezone),
        Operand::Constant(value) => OrderKey::from_value(value, ctx.timezone),
        Operand::Null => Ok(OrderKey::Null),
    }
}

fn operand_is_null(operand: Operand<'_>, row: usize) -> bool {
    match operand {
        Operand::Column { array, .. } => array.is_null(row),
        Operand::Constant(value) => is_null(value),
        Operand::Null => true,
    }
}

fn compare_arrow_row(
    relation: Relation,
    lhs: Operand<'_>,
    rhs: Operand<'_>,
    row: usize,
    ctx: &EvalContext<'_>,
) -> Result<Option<bool>> {
    if comparison_step::cmp_short_circuits_null(operand_is_null(lhs, row), operand_is_null(rhs, row)) {
        return Ok(None);
    }
    // Native Arrow float ordering distinguishes signed zeros and NaN payloads.
    // Temporal keys admit calendar ranges and place a date or local timestamp only beside a zoned one.
    let lhs = comparison_key(lhs, row, ctx)?;
    let rhs = comparison_key(rhs, row, ctx)?;
    Ok(match relation {
        Relation::Eq => lhs.sql_eq(&rhs),
        Relation::NotEq => truth::not(lhs.sql_eq(&rhs)),
        _ => truth::compared(relation, Some(lhs.sql_cmp(&rhs)?.into())),
    })
}

/// Compares matching floating-point or temporal Arrow operands with SQL's equality and ordering.
pub fn try_compare_arrow(
    relation: Relation,
    lhs: Operand<'_>,
    rhs: Operand<'_>,
    len: usize,
    ctx: &EvalContext<'_>,
) -> Result<Option<ChargedColumn>> {
    let left_opt = comparison_arrow_type(lhs)?;
    let right_opt = comparison_arrow_type(rhs)?;
    let same_type = left_opt.is_some() && left_opt == right_opt;
    if !comparison_step::arrow_types_comparable(left_opt.is_some(), right_opt.is_some(), same_type) {
        return Ok(None);
    }
    filled_column(len, ctx, |credit| {
        let mut output = FundedBooleanBuilder::with_capacity(credit, len)?;
        for row in 0..len {
            check_row(row, ctx)?;
            output.append_option(compare_arrow_row(relation, lhs, rhs, row, ctx)?)?;
        }
        output.finish()
    }).map(Some)
}

fn comparison_kernel(
    relation: Relation,
    args: &[Operand<'_>],
    len: usize,
    ty: &LogicalType,
    ctx: &EvalContext<'_>,
    fallback: RowFn,
) -> Result<ChargedColumn> {
    if let [lhs, rhs] = args && let Some(result) = try_compare_arrow(relation, *lhs, *rhs, len, ctx)? {
        return Ok(result);
    }
    crate::lift::lift_elementwise_column(fallback, args, len, ty, ctx)
}

/// XTDB's byte comparator: verified `byte_difference::difference`, whose sign is the lexicographic byte order (Lean
/// `Relational.chunkDifference_sign`).
fn compare_buffers(a: &[u8], b: &[u8]) -> Result<i32> {
    byte_difference::difference(a, b)
        .ok_or_else(|| Anomaly::from_code(OVERFLOW_ERROR, "Comparator length difference exceeds i32"))
}

fn scalar_comparison(a: &Value, b: &Value, ctx: &EvalContext<'_>) -> Result<i32> {
    crate::types::validate_scalar_comparison_types(&a.logical_type(), &b.logical_type())?;
    match (a, b) {
        (Value::Utf8(a), Value::Utf8(b)) => compare_buffers(a.as_bytes(), b.as_bytes()),
        (Value::Keyword(a), Value::Keyword(b)) => compare_buffers(a.as_str().as_bytes(), b.as_str().as_bytes()),
        (Value::Uuid(a), Value::Uuid(b)) => compare_buffers(a, b),
        (Value::Binary(a) | Value::FixedSizeBinary(a), Value::Binary(b) | Value::FixedSizeBinary(b)) => compare_buffers(a, b),
        _ => compare_values(a, b, rtdb_value::order::Direction::ASC_NULLS_LAST, ctx.timezone).map(signum),
    }
}

fn eval_compare(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [a, b] = args else {
        return Err(Anomaly::from_code(crate::errors::ARITY, "compare expects 2 arguments"));
    };
    if is_null(a) || is_null(b) {
        return Ok(Value::Null);
    }
    scalar_comparison(a, b, ctx).map(Value::I32)
}

/// The place of the left operand against the right one in SQL's own order, and null beside a null.
fn eval_sql_compare(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [a, b] = args else {
        return Err(Anomaly::from_code(crate::errors::ARITY, "Comparison expects 2 arguments"));
    };
    if is_null(a) || is_null(b) {
        return Ok(Value::Null);
    }
    compare_sql_values(a, b, ctx.timezone).map(|order| Value::I32(signum(order)))
}

/// `-1`, `0` or `1` as the left operand lies below, at or above the right one.
fn signum(order: Ordering) -> i32 {
    comparison_step::ordering_to_signum(order == Ordering::Less, order == Ordering::Greater)
}

/// `compare_nulls_first` and `compare_nulls_last`: an absent operand is placed by the sort order's verified
/// `key_order::by_absence` (Lean `Relational.byAbsence`), present ones compare as `compare` does.
fn eval_compare_nulls(args: &[Value], ctx: &EvalContext<'_>, nulls_first: bool) -> Result<Value> {
    let [a, b] = args else {
        return Err(Anomaly::from_code(crate::errors::ARITY, "compare expects 2 arguments"));
    };
    let value = match key_order::by_absence(nulls_first, is_null(a), is_null(b)) {
        Some(order) => signum(order.into()),
        None => scalar_comparison(a, b, ctx)?,
    };
    Ok(Value::I32(value))
}

fn comparison_result(args: &[LogicalType]) -> Result<LogicalType> {
    crate::types::validate_scalar_comparison_types(super::operand(args, 0)?, super::operand(args, 1)?)?;
    Ok(LogicalType::Scalar(ScalarType::I32))
}

fn eval_compare_nulls_first(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    eval_compare_nulls(args, ctx, true)
}

fn eval_compare_nulls_last(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    eval_compare_nulls(args, ctx, false)
}

/// A value's SQL truth: every value other than a boolean is unknown.
fn truth_of(value: Option<&Value>) -> Option<bool> {
    match value {
        Some(Value::Bool(held)) => Some(*held),
        _ => None,
    }
}

/// `IS NULL`: `IS UNKNOWN` of the operand's presence (verified `truth::tested`).
fn eval_is_null(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let presence = args.first().filter(|value| !is_null(value)).map(|_| true);
    Ok(Value::Bool(truth::tested(presence, Definite::IsUnknown)))
}

fn eval_is_true(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Bool(truth::tested(truth_of(args.first()), Definite::IsTrue)))
}

fn eval_is_false(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Bool(truth::tested(truth_of(args.first()), Definite::IsFalse)))
}

fn truth_column(
    args: &[Operand<'_>],
    len: usize,
    ty: &LogicalType,
    ctx: &EvalContext<'_>,
    expected: bool,
    fallback: RowFn,
) -> Result<ChargedColumn> {
    let Some(input) = args.first().copied().and_then(|input| {
        ArrowInput::<BooleanArray, bool>::new(input, |value| match value {
            Value::Bool(value) => Some(*value),
            _ => None,
        })
    }) else {
        return crate::lift::lift_elementwise_column(fallback, args, len, ty, ctx);
    };
    // `IS TRUE` or `IS FALSE`, decided row by row by verified `truth::tested`.
    let test = if comparison_step::truth_test_is_true_mode(expected) { Definite::IsTrue } else { Definite::IsFalse };
    if let ArrowInput::Array(array) = input {
        ctx.check_cancelled()?;
        let bytes = comparison_step::truth_column_scratch_bytes(len)
            .ok_or_else(|| Anomaly::from_code(OVERFLOW_ERROR, "Truth column scratch size overflow"))?;
        let _scratch = ctx.budget.reserve(bytes)?;
        let values = (0..array.len())
            .map(|row| truth::tested((!array.is_null(row)).then(|| array.value(row)), test))
            .collect();
        return ChargedColumn::built(Arc::new(BooleanArray::new(values, None)), ctx.budget);
    }
    filled_column(len, ctx, |credit| {
        let mut output = FundedBooleanBuilder::new(credit);
        for row in 0..len {
            check_row(row, ctx)?;
            output.append_value(truth::tested(input.get(row, BooleanArray::value), test))?;
        }
        output.finish()
    })
}

fn is_true_column(args: &[Operand<'_>], len: usize, ty: &LogicalType, ctx: &EvalContext<'_>) -> Result<ChargedColumn> {
    truth_column(args, len, ty, ctx, true, eval_is_true)
}

fn is_false_column(args: &[Operand<'_>], len: usize, ty: &LogicalType, ctx: &EvalContext<'_>) -> Result<ChargedColumn> {
    truth_column(args, len, ty, ctx, false, eval_is_false)
}

/// `NOT`: verified `truth::not` of a boolean or NULL operand.
fn eval_not(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let admissible = matches!(args.first(), None | Some(Value::Null | Value::Undefined | Value::Bool(_)));
    if comparison_step::not_operand_admissible(admissible) {
        Ok(truth_value(truth::not(truth_of(args.first()))))
    } else {
        Err(Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "NOT requires boolean input"))
    }
}

fn eval_boolean(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Bool(comparison_step::boolean_truth_value(matches!(
        args.first(),
        None | Some(Value::Null | Value::Undefined | Value::Bool(false))
    ))))
}

fn eval_boolean_pred(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Bool(matches!(args.first(), Some(Value::Bool(_)))))
}

fn eval_number_pred(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Bool(args.first().is_some_and(|v| number(v).is_some() || matches!(v, Value::Decimal(_)))))
}

fn eval_integer_pred(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Bool(args.first().is_some_and(|v| integer(v).is_some())))
}

fn eval_float_pred(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Bool(matches!(args.first(), Some(Value::F16(_) | Value::F32(_) | Value::F64(_)))))
}

fn eval_keyword_pred(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Bool(matches!(args.first(), Some(Value::Keyword(_)))))
}

fn eval_list_pred(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Bool(matches!(args.first(), Some(Value::List(_) | Value::FixedSizeList(_)))))
}

fn eval_map_pred(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Bool(matches!(args.first(), Some(Value::Struct(_) | Value::Map { .. }))))
}

fn bool_nullable() -> ResultRule {
    ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Bool))
}

fn bool_nonnull() -> ResultRule {
    ResultRule::Fixed(LogicalType::Scalar(ScalarType::Bool))
}

fn binary_pred_def(id: ScalarId, names: Nameable, result: ResultRule, kernel: Kernel) -> FunctionDef {
    pred_def(id, names, result, kernel, Volatility::Immutable)
}

fn pred_def(id: ScalarId, names: Nameable, result: ResultRule, kernel: Kernel, volatility: Volatility) -> FunctionDef {
    FunctionDef {
        id,
        names,
        body: Body::Compute(vec![ComputeOverload {
            params: Params::fixed([TypePattern::Any, TypePattern::Any]),
            result,
            kernel,
            volatility,
        }]),
    }
}

fn unary_pred_def(id: ScalarId, names: Nameable, result: ResultRule, kernel: Kernel) -> FunctionDef {
    FunctionDef {
        id,
        names,
        body: Body::Compute(vec![ComputeOverload {
            params: Params::fixed([TypePattern::Any]),
            result,
            kernel,
            volatility: Volatility::Immutable,
        }]),
    }
}

/// A comparison operator places a date and a local timestamp beside an instant in the session zone.
fn ordered_pred_def(id: ScalarId, batch: ColumnFn, row: RowFn) -> FunctionDef {
    pred_def(id, Nameable::SyntaxOnly, bool_nullable(), Kernel::column(batch, row), Volatility::Stable)
}

fn eval_string_pred(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Bool(matches!(args.first(), Some(Value::Utf8(_)))))
}

fn eval_uuid_pred(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Bool(matches!(args.first(), Some(Value::Uuid(_)))))
}

fn eval_set_pred(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Bool(matches!(args.first(), Some(Value::Set(_)))))
}

fn eval_id_eq_any_scan(needle: &Value, items: &rtdb_value::list_value::ListValue, ctx: &EvalContext<'_>) -> Result<Value> {
    let key = OrderKey::from_value(needle, ctx.timezone)?;
    let mut found = Some(false);
    for item in items.iter() {
        let equal = if is_null(&item) {
            None
        } else {
            key.sql_eq(&OrderKey::from_value(&item, ctx.timezone)?)
        };
        let step = comparison_step::id_eq_any_fold_step(found, equal);
        found = step.next_found;
        if step.stop_early {
            break;
        }
    }
    Ok(found.map_or(Value::Null, Value::Bool))
}

fn eval_id_eq_any(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [needle, array] = args else {
        return Err(Anomaly::from_code(crate::errors::INVALID_FUNCTION_ARITY, "ID comparison requires two operands"));
    };
    let items_opt = match array { Value::List(items) | Value::FixedSizeList(items) => Some(items), _ => None };
    match comparison_step::id_eq_any_start(is_null(array), items_opt.is_some(), items_opt.is_some_and(|items| items.is_empty()), is_null(needle)) {
        IdEqAnyStart::NullArray | IdEqAnyStart::NullNeedle => Ok(Value::Null),
        IdEqAnyStart::NonList => Err(Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "Quantified comparison requires an array")),
        IdEqAnyStart::EmptyList => Ok(Value::Bool(false)),
        IdEqAnyStart::Scan => items_opt.map_or_else(
            || Err(Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "Quantified comparison requires an array")),
            |items| eval_id_eq_any_scan(needle, items, ctx),
        ),
    }
}

fn ordered_comparison_defs() -> Vec<FunctionDef> {
    vec![
        ordered_pred_def(ScalarId::Eq, |args, len, ty, ctx| {
            comparison_kernel(Relation::Eq, args, len, ty, ctx, eval_eq)
        }, eval_eq),
        ordered_pred_def(ScalarId::NotEq, |args, len, ty, ctx| {
            comparison_kernel(Relation::NotEq, args, len, ty, ctx, eval_not_eq)
        }, eval_not_eq),
        ordered_pred_def(ScalarId::Lt, |args, len, ty, ctx| {
            comparison_kernel(Relation::Lt, args, len, ty, ctx, eval_lt)
        }, eval_lt),
        ordered_pred_def(ScalarId::LtEq, |args, len, ty, ctx| {
            comparison_kernel(Relation::LtEq, args, len, ty, ctx, eval_lt_eq)
        }, eval_lt_eq),
        ordered_pred_def(ScalarId::Gt, |args, len, ty, ctx| {
            comparison_kernel(Relation::Gt, args, len, ty, ctx, eval_gt)
        }, eval_gt),
        ordered_pred_def(ScalarId::GtEq, |args, len, ty, ctx| {
            comparison_kernel(Relation::GtEq, args, len, ty, ctx, eval_gt_eq)
        }, eval_gt_eq),
    ]
}

fn equality_and_compare_defs() -> Vec<FunctionDef> {
    vec![
        binary_pred_def(ScalarId::StrictEq, Nameable::named("strict_eq"), bool_nonnull(), Kernel::Elementwise(eval_strict_eq)),
        binary_pred_def(ScalarId::SameValue, Nameable::SyntaxOnly, bool_nonnull(), Kernel::Elementwise(eval_same_value)),
        binary_pred_def(ScalarId::NullEq, Nameable::named("null_eq"), ResultRule::Derived(|args| {
            crate::validate_equality_types(super::operand(args, 0)?, super::operand(args, 1)?)?;
            Ok(LogicalType::Scalar(ScalarType::Bool))
        }), Kernel::Elementwise(eval_null_eq)),
        binary_pred_def(ScalarId::DistinctFrom, Nameable::named("distinct_from"), ResultRule::Derived(|args| {
            crate::validate_equality_types(super::operand(args, 0)?, super::operand(args, 1)?)?;
            Ok(LogicalType::Scalar(ScalarType::Bool).maybe())
        }), Kernel::Elementwise(eval_distinct_from)),
        binary_pred_def(ScalarId::Compare, Nameable::named("compare"), ResultRule::Derived(|args| {
            ResultRule::FixedNullable(comparison_result(args)?).derive(args)
        }), Kernel::Elementwise(eval_compare)),
        binary_pred_def(ScalarId::CompareNullsFirst, Nameable::named("compare_nulls_first"), ResultRule::Derived(comparison_result), Kernel::Elementwise(eval_compare_nulls_first)),
        binary_pred_def(ScalarId::CompareNullsLast, Nameable::named("compare_nulls_last"), ResultRule::Derived(comparison_result), Kernel::Elementwise(eval_compare_nulls_last)),
        binary_pred_def(ScalarId::SqlCompare, Nameable::SyntaxOnly, ResultRule::Derived(|args| {
            crate::validate_predicate_comparison_types(super::operand(args, 0)?, super::operand(args, 1)?)?;
            ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::I32)).derive(args)
        }), Kernel::Elementwise(eval_sql_compare)),
        binary_pred_def(ScalarId::IdEqAny, Nameable::named("_id_eq_any"), ResultRule::Fixed(LogicalType::Scalar(ScalarType::Bool).maybe()), Kernel::Elementwise(eval_id_eq_any)),
    ]
}

fn unary_predicate_defs() -> Vec<FunctionDef> {
    vec![
        unary_pred_def(ScalarId::IsNull, Nameable::SyntaxOnly, bool_nonnull(), Kernel::Elementwise(eval_is_null)),
        unary_pred_def(ScalarId::IsTrue, Nameable::SyntaxOnly, bool_nonnull(), Kernel::column(is_true_column, eval_is_true)),
        unary_pred_def(ScalarId::IsFalse, Nameable::SyntaxOnly, bool_nonnull(), Kernel::column(is_false_column, eval_is_false)),
        unary_pred_def(ScalarId::Not, Nameable::named("not"), bool_nullable(), Kernel::Elementwise(eval_not)),
        unary_pred_def(ScalarId::Boolean, Nameable::named("boolean"), bool_nonnull(), Kernel::Elementwise(eval_boolean)),
        unary_pred_def(ScalarId::BooleanPred, Nameable::named("boolean?"), bool_nonnull(), Kernel::Elementwise(eval_boolean_pred)),
        unary_pred_def(ScalarId::NilPred, Nameable::named("nil?"), bool_nonnull(), Kernel::Elementwise(eval_is_null)),
        unary_pred_def(ScalarId::NumberPred, Nameable::named("number?"), bool_nonnull(), Kernel::Elementwise(eval_number_pred)),
        unary_pred_def(ScalarId::IntegerPred, Nameable::named("integer?"), bool_nonnull(), Kernel::Elementwise(eval_integer_pred)),
        unary_pred_def(ScalarId::FloatPred, Nameable::named("float?"), bool_nonnull(), Kernel::Elementwise(eval_float_pred)),
        unary_pred_def(ScalarId::KeywordPred, Nameable::named("keyword?"), bool_nonnull(), Kernel::Elementwise(eval_keyword_pred)),
        unary_pred_def(ScalarId::ListPred, Nameable::named("list?"), bool_nonnull(), Kernel::Elementwise(eval_list_pred)),
        unary_pred_def(ScalarId::MapPred, Nameable::named("map?"), bool_nonnull(), Kernel::Elementwise(eval_map_pred)),
        unary_pred_def(ScalarId::FalsePred, Nameable::named("false?"), bool_nonnull(), Kernel::Elementwise(eval_is_false)),
        unary_pred_def(ScalarId::TruePred, Nameable::named("true?"), bool_nonnull(), Kernel::Elementwise(eval_is_true)),
        unary_pred_def(ScalarId::StringPred, Nameable::named("string?"), bool_nonnull(), Kernel::Elementwise(eval_string_pred)),
        unary_pred_def(ScalarId::UuidPred, Nameable::named("uuid?"), bool_nonnull(), Kernel::Elementwise(eval_uuid_pred)),
        unary_pred_def(ScalarId::SetPred, Nameable::named("set?"), bool_nonnull(), Kernel::Elementwise(eval_set_pred)),
    ]
}

pub fn defs() -> Vec<FunctionDef> {
    let mut out = ordered_comparison_defs();
    out.extend(equality_and_compare_defs());
    out.extend(unary_predicate_defs());
    out
}
