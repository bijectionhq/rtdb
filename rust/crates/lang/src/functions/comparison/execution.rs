use std::{cmp::Ordering, sync::Arc};

use arrow_array::{Array, BooleanArray};
use arrow_schema::DataType;
use rtdb_columnar::{ChargedColumn, FundedBooleanBuilder, FundedColumnBuilder};

use {
    rtdb_value::{
        error::{Anomaly, Result},
        errors::OVERFLOW_ERROR,
    },
    rtdb_scalar::truth::{self, Definite, Relation},
    rtdb_storage_encoding::{
        logical::LogicalType,
        numeric::{integer, number},
        order::{OrderKey, compare_predicate_values, compare_sql_values, compare_values},
        value::Value,
    },
    rtdb_scalar::{
        byte_difference, key_order,
    },
};

use crate::lift::check_row;
use crate::arrow_kernel::{ArrowInput, filled_column};
use crate::comparison_step::{self, IdEqAnyStart, IdEqAnyStep, IdEqArray, TruthInput, sql_truth};
use crate::context::EvalContext;
use crate::kernel::{Operand, RowFn};

fn is_null(v: &Value) -> bool {
    matches!(v, Value::Null | Value::Undefined)
}

pub(super) fn eval_eq(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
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

pub(super) fn eval_not_eq(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [a, b] = args else {
        return Err(Anomaly::from_code(crate::errors::ARITY, "<> expects 2 arguments"));
    };
    Ok(truth_value(truth::not(crate::value_ops::sql_eq_values(a, b, ctx.timezone)?)))
}

pub(super) fn eval_null_eq(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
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
pub(super) fn eval_strict_eq(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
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
pub(super) fn eval_same_value(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a, b] = args else {
        return Err(Anomaly::from_code(crate::errors::ARITY, "_same_value expects 2 arguments"));
    };
    Ok(Value::Bool(comparison_step::same_value_result(is_null(a), is_null(b), a.is_same(b))))
}

pub(super) fn eval_distinct_from(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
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

pub(super) fn eval_lt(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    eval_cmp(args, ctx, Relation::Lt)
}

pub(super) fn eval_lt_eq(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    eval_cmp(args, ctx, Relation::LtEq)
}

pub(super) fn eval_gt(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    eval_cmp(args, ctx, Relation::Gt)
}

pub(super) fn eval_gt_eq(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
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
    Ok(supported_comparison_type(physical))
}

fn supported_comparison_type(physical: DataType) -> Option<DataType> {
    matches!(physical, DataType::Float64 | DataType::Date32 | DataType::Date64 | DataType::Timestamp(..))
        .then_some(physical)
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

pub(super) fn comparison_kernel(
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
        _ => compare_values(a, b, rtdb_storage_encoding::order::Direction::ASC_NULLS_LAST, ctx.timezone).map(signum),
    }
}

pub(super) fn eval_compare(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [a, b] = args else {
        return Err(Anomaly::from_code(crate::errors::ARITY, "compare expects 2 arguments"));
    };
    if crate::kernel_step::strict_pair_null(is_null(a), is_null(b)) {
        return Ok(Value::Null);
    }
    scalar_comparison(a, b, ctx).map(Value::I32)
}

/// The place of the left operand against the right one in SQL's own order, and null beside a null.
pub(super) fn eval_sql_compare(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [a, b] = args else {
        return Err(Anomaly::from_code(crate::errors::ARITY, "Comparison expects 2 arguments"));
    };
    if crate::kernel_step::strict_pair_null(is_null(a), is_null(b)) {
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

pub(super) fn eval_compare_nulls_first(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    eval_compare_nulls(args, ctx, true)
}

pub(super) fn eval_compare_nulls_last(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    eval_compare_nulls(args, ctx, false)
}

fn truth_of(value: Option<&Value>) -> TruthInput {
    match value {
        None | Some(Value::Null | Value::Undefined) => TruthInput::Absent,
        Some(Value::Bool(held)) => TruthInput::Boolean(*held),
        Some(_) => TruthInput::Other,
    }
}

/// `IS NULL`: `IS UNKNOWN` of the operand's presence (verified `truth::tested`).
pub(super) fn eval_is_null(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let presence = (!matches!(truth_of(args.first()), TruthInput::Absent)).then_some(true);
    Ok(Value::Bool(truth::tested(presence, Definite::IsUnknown)))
}

pub(super) fn eval_is_true(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Bool(truth::tested(sql_truth(truth_of(args.first())), Definite::IsTrue)))
}

pub(super) fn eval_is_false(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Bool(truth::tested(sql_truth(truth_of(args.first())), Definite::IsFalse)))
}

fn truth_input(operand: Operand<'_>) -> Option<ArrowInput<'_, BooleanArray, bool>> {
    ArrowInput::new(operand, |value| match value {
        Value::Bool(value) => Some(*value),
        _ => None,
    })
}

fn truth_column(
    args: &[Operand<'_>],
    len: usize,
    ty: &LogicalType,
    ctx: &EvalContext<'_>,
    expected: bool,
    fallback: RowFn,
) -> Result<ChargedColumn> {
    let Some(input) = args.first().copied().and_then(truth_input) else {
        return crate::lift::lift_elementwise_column(fallback, args, len, ty, ctx);
    };
    // `IS TRUE` or `IS FALSE`, decided row by row by verified `truth::tested`.
    let test = if comparison_step::truth_test_is_true_mode(expected) { Definite::IsTrue } else { Definite::IsFalse };
    if let ArrowInput::Array(array) = input {
        return truth_array(array, len, ctx, test);
    }
    truth_constant(input, len, ctx, test)
}

fn truth_array(array: &BooleanArray, len: usize, ctx: &EvalContext<'_>, test: Definite) -> Result<ChargedColumn> {
    ctx.check_cancelled()?;
    let bytes = comparison_step::truth_column_scratch_bytes(len)
        .ok_or_else(|| Anomaly::from_code(OVERFLOW_ERROR, "Truth column scratch size overflow"))?;
    let _scratch = ctx.budget.reserve(bytes)?;
    let values = (0..array.len())
        .map(|row| truth::tested((!array.is_null(row)).then(|| array.value(row)), test))
        .collect();
    ChargedColumn::built(Arc::new(BooleanArray::new(values, None)), ctx.budget)
}

fn truth_constant(
    input: ArrowInput<'_, BooleanArray, bool>, len: usize, ctx: &EvalContext<'_>, test: Definite,
) -> Result<ChargedColumn> {
    filled_column(len, ctx, |credit| {
        let mut output = FundedBooleanBuilder::new(credit);
        for row in 0..len {
            check_row(row, ctx)?;
            output.append_value(truth::tested(input.get(row, BooleanArray::value), test))?;
        }
        output.finish()
    })
}

pub(super) fn is_true_column(args: &[Operand<'_>], len: usize, ty: &LogicalType, ctx: &EvalContext<'_>) -> Result<ChargedColumn> {
    truth_column(args, len, ty, ctx, true, eval_is_true)
}

pub(super) fn is_false_column(args: &[Operand<'_>], len: usize, ty: &LogicalType, ctx: &EvalContext<'_>) -> Result<ChargedColumn> {
    truth_column(args, len, ty, ctx, false, eval_is_false)
}

/// `NOT`: verified `truth::not` of a boolean or NULL operand.
pub(super) fn eval_not(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let input = truth_of(args.first());
    if comparison_step::not_operand_admissible(input) {
        Ok(truth_value(truth::not(sql_truth(input))))
    } else {
        Err(Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "NOT requires boolean input"))
    }
}

pub(super) fn eval_boolean(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Bool(comparison_step::boolean_truth_value(truth_of(args.first()))))
}

pub(super) fn eval_boolean_pred(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Bool(sql_truth(truth_of(args.first())).is_some()))
}

pub(super) fn eval_number_pred(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Bool(args.first().is_some_and(|v| number(v).is_some() || matches!(v, Value::Decimal(_)))))
}

pub(super) fn eval_integer_pred(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Bool(args.first().is_some_and(|v| integer(v).is_some())))
}

pub(super) fn eval_float_pred(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Bool(matches!(args.first(), Some(Value::F16(_) | Value::F32(_) | Value::F64(_)))))
}

pub(super) fn eval_keyword_pred(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Bool(matches!(args.first(), Some(Value::Keyword(_)))))
}

pub(super) fn eval_list_pred(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Bool(matches!(args.first(), Some(Value::List(_) | Value::FixedSizeList(_)))))
}

pub(super) fn eval_map_pred(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Bool(matches!(args.first(), Some(Value::Struct(_) | Value::Map { .. }))))
}

pub(super) fn eval_string_pred(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Bool(matches!(args.first(), Some(Value::Utf8(_)))))
}

pub(super) fn eval_uuid_pred(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Bool(matches!(args.first(), Some(Value::Uuid(_)))))
}

pub(super) fn eval_set_pred(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Bool(matches!(args.first(), Some(Value::Set(_)))))
}

fn item_equality(key: &OrderKey<'_>, item: &Value, ctx: &EvalContext<'_>) -> Result<Option<bool>> {
    if is_null(item) { return Ok(None); }
    Ok(key.sql_eq(&OrderKey::from_value(item, ctx.timezone)?))
}

fn eval_id_eq_any_scan(needle: &Value, items: &rtdb_storage_encoding::list_value::ListValue, ctx: &EvalContext<'_>) -> Result<Value> {
    let key = OrderKey::from_value(needle, ctx.timezone)?;
    let mut found = IdEqAnyStep::NoMatch;
    for item in items.iter() {
        let equal = item_equality(&key, &item, ctx)?;
        found = comparison_step::id_eq_any_fold_step(found, equal);
        if found == IdEqAnyStep::Matched {
            break;
        }
    }
    Ok(comparison_step::membership_truth(found).map_or(Value::Null, Value::Bool))
}

fn membership_start<'a>(
    needle: &'a Value, array: &'a Value,
) -> IdEqAnyStart<&'a Value, &'a rtdb_storage_encoding::list_value::ListValue> {
    let array = match array {
        Value::Null | Value::Undefined => IdEqArray::Null,
        Value::List(items) | Value::FixedSizeList(items) => IdEqArray::List { items, len: items.len() },
        _ => IdEqArray::NonList,
    };
    comparison_step::id_eq_any_start((!is_null(needle)).then_some(needle), array)
}

pub(super) fn eval_id_eq_any(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [needle, array] = args else {
        return Err(Anomaly::from_code(crate::errors::INVALID_FUNCTION_ARITY, "ID comparison requires two operands"));
    };
    match membership_start(needle, array) {
        IdEqAnyStart::NullArray | IdEqAnyStart::NullNeedle => Ok(Value::Null),
        IdEqAnyStart::NonList => Err(Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "Quantified comparison requires an array")),
        IdEqAnyStart::EmptyList => Ok(Value::Bool(false)),
        IdEqAnyStart::Scan { needle, items } => eval_id_eq_any_scan(needle, items, ctx),
    }
}
