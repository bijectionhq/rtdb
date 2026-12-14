//! Comparison, equality, boolean, and type-predicate callables (Pass I §3.2, §3.4).
//!
//! All ordering delegates to `rtdb_value::order` (`OrderKey` and `compare_values`) as the single
//! exact order in the workspace.

use std::cmp::Ordering;

use rtdb_value::{
    error::{Anomaly, Result},
    errors::OVERFLOW_ERROR,
    logical::{LogicalType, ScalarType},
    numeric::{integer, number},
    order::{OrderKey, compare_predicate_values, compare_values},
    value::Value,
};

use crate::catalog::{Body, ComputeOverload, FunctionDef, Nameable, Params, ResultRule, ScalarId, TypePattern};
use crate::context::EvalContext;
use crate::kernel::Kernel;
use crate::volatility::Volatility;

fn is_null(v: &Value) -> bool {
    matches!(v, Value::Null | Value::Undefined)
}

fn eval_eq(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [a, b] = args else {
        return Err(Anomaly::from_code(crate::errors::ARITY, "= expects 2 arguments"));
    };
    Ok(match crate::value_ops::sql_eq_values(a, b, ctx.timezone)? {
        Some(eq) => Value::Bool(eq),
        None => Value::Null,
    })
}

fn eval_not_eq(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    match eval_eq(args, ctx)? {
        Value::Bool(b) => Ok(Value::Bool(!b)),
        other => Ok(other),
    }
}

fn eval_null_eq(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [a, b] = args else {
        return Err(Anomaly::from_code(crate::errors::ARITY, "null_eq expects 2 arguments"));
    };
    if is_null(a) && is_null(b) {
        return Ok(Value::Bool(true));
    }
    if is_null(a) || is_null(b) {
        return Ok(Value::Bool(false));
    }
    let ka = OrderKey::from_value(a, ctx.timezone)?;
    let kb = OrderKey::from_value(b, ctx.timezone)?;
    Ok(Value::Bool(ka == kb || ka.sql_eq(&kb) == Some(true)))
}

fn eval_strict_eq(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a, b] = args else {
        return Err(Anomaly::from_code(crate::errors::ARITY, "=== expects 2 arguments"));
    };
    Ok(Value::Bool(!matches!((a, b), (Value::Set(_), Value::Set(_))) && a == b))
}

fn eval_distinct_from(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [a, b] = args else {
        return Err(Anomaly::from_code(crate::errors::ARITY, "distinct_from expects 2 arguments"));
    };
    if is_null(a) || is_null(b) {
        return Ok(Value::Bool(is_null(a) != is_null(b)));
    }
    Ok(crate::value_ops::sql_eq_values(a, b, ctx.timezone)?
        .map_or(Value::Null, |equal| Value::Bool(!equal)))
}

fn eval_cmp(args: &[Value], ctx: &EvalContext<'_>, pred: fn(Ordering) -> bool) -> Result<Value> {
    let [a, b] = args else {
        return Err(Anomaly::from_code(crate::errors::ARITY, "Comparison expects 2 arguments"));
    };
    if is_null(a) || is_null(b) {
        return Ok(Value::Null);
    }
    let ord = compare_predicate_values(a, b, ctx.timezone)?;
    Ok(Value::Bool(pred(ord)))
}

fn eval_lt(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    eval_cmp(args, ctx, |o| o == Ordering::Less)
}

fn eval_lt_eq(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    eval_cmp(args, ctx, |o| o != Ordering::Greater)
}

fn eval_gt(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    eval_cmp(args, ctx, |o| o == Ordering::Greater)
}

fn eval_gt_eq(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    eval_cmp(args, ctx, |o| o != Ordering::Less)
}

fn compare_buffers(a: &[u8], b: &[u8]) -> Result<i32> {
    let common = a.len().min(b.len());
    let paired = common & !1;
    for (a, b) in a[..paired].chunks_exact(2).zip(b[..paired].chunks_exact(2)) {
        let difference = i32::from(u16::from_be_bytes([a[0], a[1]]))
            - i32::from(u16::from_be_bytes([b[0], b[1]]));
        if difference != 0 {
            return Ok(difference);
        }
    }
    if paired != common {
        let difference = i32::from(a[paired]) - i32::from(b[paired]);
        if difference != 0 {
            return Ok(difference);
        }
    }
    i32::try_from(a.len() as i128 - b.len() as i128)
        .map_err(|_| Anomaly::from_code(OVERFLOW_ERROR, "Comparator length difference exceeds i32"))
}

fn scalar_comparison(a: &Value, b: &Value, ctx: &EvalContext<'_>) -> Result<i32> {
    crate::types::validate_scalar_comparison_types(&a.logical_type(), &b.logical_type())?;
    match (a, b) {
        (Value::Utf8(a), Value::Utf8(b)) | (Value::Uri(a), Value::Uri(b)) => compare_buffers(a.as_bytes(), b.as_bytes()),
        (Value::Keyword(a), Value::Keyword(b)) => compare_buffers(a.as_str().as_bytes(), b.as_str().as_bytes()),
        (Value::Uuid(a), Value::Uuid(b)) => compare_buffers(a, b),
        (Value::Binary(a) | Value::FixedSizeBinary(a), Value::Binary(b) | Value::FixedSizeBinary(b)) => compare_buffers(a, b),
        _ => compare_values(a, b, rtdb_value::order::Direction::ASC_NULLS_LAST, ctx.timezone)
            .map(|order| match order { Ordering::Less => -1, Ordering::Equal => 0, Ordering::Greater => 1 }),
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

fn eval_compare_nulls(args: &[Value], ctx: &EvalContext<'_>, nulls_first: bool) -> Result<Value> {
    let [a, b] = args else {
        return Err(Anomaly::from_code(crate::errors::ARITY, "compare expects 2 arguments"));
    };
    let value = match (is_null(a), is_null(b)) {
        (true, true) => 0,
        (true, false) => if nulls_first { -1 } else { 1 },
        (false, true) => if nulls_first { 1 } else { -1 },
        (false, false) => scalar_comparison(a, b, ctx)?,
    };
    Ok(Value::I32(value))
}

fn comparison_result(args: &[LogicalType]) -> Result<LogicalType> {
    crate::types::validate_scalar_comparison_types(&args[0], &args[1])?;
    Ok(LogicalType::Scalar(ScalarType::I32))
}

fn eval_compare_nulls_first(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    eval_compare_nulls(args, ctx, true)
}

fn eval_compare_nulls_last(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    eval_compare_nulls(args, ctx, false)
}

fn eval_float_sort_key(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [value] = args else { return Err(Anomaly::from_code(crate::errors::ARITY, "A float sort key takes one operand")); };
    if is_null(value) { return Ok(Value::Null); }
    let value = number(value).ok_or_else(|| Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "A float sort key requires a float"))?;
    let value = if value.is_nan() { f64::NAN } else { value };
    // Encode IEEE total order in an integer so SQL sorts -0.0 before +0.0 and all NaNs tie.
    let bits = value.to_bits() as i64;
    let low_bits = ((bits >> 63) as u64) >> 1;
    Ok(Value::I64(bits ^ low_bits as i64))
}

fn eval_is_null(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Bool(args.first().is_none_or(is_null)))
}

fn eval_is_true(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Bool(matches!(args.first(), Some(Value::Bool(true)))))
}

fn eval_is_false(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Bool(matches!(args.first(), Some(Value::Bool(false)))))
}

fn eval_not(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    match args.first() {
        None | Some(Value::Null | Value::Undefined) => Ok(Value::Null),
        Some(Value::Bool(b)) => Ok(Value::Bool(!b)),
        _ => Err(Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "NOT requires boolean input")),
    }
}

fn eval_boolean(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Ok(Value::Bool(!matches!(
        args.first(),
        None | Some(Value::Null | Value::Undefined | Value::Bool(false))
    )))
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

fn binary_pred_def(id: ScalarId, names: Nameable, result: ResultRule, func: crate::kernel::RowFn) -> FunctionDef {
    FunctionDef {
        id,
        names,
        body: Body::Compute(vec![ComputeOverload {
            params: Params::fixed([TypePattern::Any, TypePattern::Any]),
            result,
            kernel: Kernel::Elementwise(func),
            volatility: Volatility::Immutable,
        }]),
    }
}

fn unary_pred_def(id: ScalarId, names: Nameable, result: ResultRule, func: crate::kernel::RowFn) -> FunctionDef {
    FunctionDef {
        id,
        names,
        body: Body::Compute(vec![ComputeOverload {
            params: Params::fixed([TypePattern::Any]),
            result,
            kernel: Kernel::Elementwise(func),
            volatility: Volatility::Immutable,
        }]),
    }
}

pub fn defs() -> Vec<FunctionDef> {
    vec![
        binary_pred_def(ScalarId::Eq, Nameable::SyntaxOnly, bool_nullable(), eval_eq),
        binary_pred_def(ScalarId::NotEq, Nameable::SyntaxOnly, bool_nullable(), eval_not_eq),
        binary_pred_def(ScalarId::Lt, Nameable::SyntaxOnly, bool_nullable(), eval_lt),
        binary_pred_def(ScalarId::LtEq, Nameable::SyntaxOnly, bool_nullable(), eval_lt_eq),
        binary_pred_def(ScalarId::Gt, Nameable::SyntaxOnly, bool_nullable(), eval_gt),
        binary_pred_def(ScalarId::GtEq, Nameable::SyntaxOnly, bool_nullable(), eval_gt_eq),
        binary_pred_def(ScalarId::StrictEq, Nameable::named("strict_eq"), bool_nonnull(), eval_strict_eq),
        binary_pred_def(ScalarId::NullEq, Nameable::named("null_eq"), ResultRule::Derived(|args| {
            crate::validate_equality_types(&args[0], &args[1])?;
            Ok(LogicalType::Scalar(ScalarType::Bool))
        }), eval_null_eq),
        binary_pred_def(ScalarId::DistinctFrom, Nameable::named("distinct_from"), ResultRule::Derived(|args| {
            crate::validate_equality_types(&args[0], &args[1])?;
            Ok(LogicalType::Scalar(ScalarType::Bool).maybe())
        }), eval_distinct_from),
        FunctionDef {
            id: ScalarId::Compare,
            names: Nameable::named("compare"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Any, TypePattern::Any]),
                result: ResultRule::Derived(|args| ResultRule::FixedNullable(comparison_result(args)?).derive(args)),
                kernel: Kernel::Elementwise(eval_compare),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::CompareNullsFirst,
            names: Nameable::named("compare_nulls_first"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Any, TypePattern::Any]),
                result: ResultRule::Derived(comparison_result),
                kernel: Kernel::Elementwise(eval_compare_nulls_first),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::CompareNullsLast,
            names: Nameable::named("compare_nulls_last"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Any, TypePattern::Any]),
                result: ResultRule::Derived(comparison_result),
                kernel: Kernel::Elementwise(eval_compare_nulls_last),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::FloatSortKey,
            names: Nameable::SyntaxOnly,
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Float]),
                result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::I64)),
                kernel: Kernel::Elementwise(eval_float_sort_key),
                volatility: Volatility::Immutable,
            }]),
        },
        unary_pred_def(ScalarId::IsNull, Nameable::SyntaxOnly, bool_nonnull(), eval_is_null),
        unary_pred_def(ScalarId::IsTrue, Nameable::SyntaxOnly, bool_nonnull(), eval_is_true),
        unary_pred_def(ScalarId::IsFalse, Nameable::SyntaxOnly, bool_nonnull(), eval_is_false),
        unary_pred_def(ScalarId::Not, Nameable::named("not"), bool_nullable(), eval_not),
        unary_pred_def(ScalarId::Boolean, Nameable::named("boolean"), bool_nonnull(), eval_boolean),
        unary_pred_def(ScalarId::BooleanPred, Nameable::named("boolean?"), bool_nonnull(), eval_boolean_pred),
        unary_pred_def(ScalarId::NilPred, Nameable::named("nil?"), bool_nonnull(), eval_is_null),
        unary_pred_def(ScalarId::NumberPred, Nameable::named("number?"), bool_nonnull(), eval_number_pred),
        unary_pred_def(ScalarId::IntegerPred, Nameable::named("integer?"), bool_nonnull(), eval_integer_pred),
        unary_pred_def(ScalarId::FloatPred, Nameable::named("float?"), bool_nonnull(), eval_float_pred),
        unary_pred_def(ScalarId::KeywordPred, Nameable::named("keyword?"), bool_nonnull(), eval_keyword_pred),
        unary_pred_def(ScalarId::ListPred, Nameable::named("list?"), bool_nonnull(), eval_list_pred),
        unary_pred_def(ScalarId::MapPred, Nameable::named("map?"), bool_nonnull(), eval_map_pred),
        unary_pred_def(ScalarId::FalsePred, Nameable::named("false?"), bool_nonnull(), eval_is_false),
        unary_pred_def(ScalarId::TruePred, Nameable::named("true?"), bool_nonnull(), eval_is_true),
        unary_pred_def(ScalarId::StringPred, Nameable::named("string?"), bool_nonnull(), |args, _| Ok(Value::Bool(matches!(args.first(), Some(Value::Utf8(_)))))),
        unary_pred_def(ScalarId::UuidPred, Nameable::named("uuid?"), bool_nonnull(), |args, _| Ok(Value::Bool(matches!(args.first(), Some(Value::Uuid(_)))))),
        unary_pred_def(ScalarId::SetPred, Nameable::named("set?"), bool_nonnull(), |args, _| Ok(Value::Bool(matches!(args.first(), Some(Value::Set(_)))))),
        FunctionDef {
            id: ScalarId::IdEqAny,
            names: Nameable::named("_id_eq_any"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Any, TypePattern::Any]),
                result: ResultRule::Fixed(LogicalType::Scalar(ScalarType::Bool).maybe()),
                kernel: Kernel::Elementwise(|args, ctx| {
                    let [needle, array] = args else { unreachable!("Fixed-arity ID comparison") };
                    if is_null(array) { return Ok(Value::Null); }
                    let (Value::List(items) | Value::FixedSizeList(items)) = array else {
                        return Err(Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH,
                            "Quantified comparison requires an array"));
                    };
                    if items.is_empty() { return Ok(Value::Bool(false)); }
                    if is_null(needle) { return Ok(Value::Null); }
                    let key = OrderKey::from_value(needle, ctx.timezone)?;
                    let mut saw_unknown = false;
                    for item in items.iter() {
                        if is_null(&item) {
                            saw_unknown = true;
                            continue;
                        }
                        match key.sql_eq(&OrderKey::from_value(&item, ctx.timezone)?) {
                            Some(true) => return Ok(Value::Bool(true)),
                            Some(false) => {},
                            None => saw_unknown = true,
                        }
                    }
                    Ok(if saw_unknown { Value::Null } else { Value::Bool(false) })
                }),
                volatility: Volatility::Immutable,
            }]),
        },
    ]
}
