//! Bitwise integer scalar callables (Pass I §3.2).

use rtdb_value::{
    error::{Anomaly, Result},
    errors::OVERFLOW_ERROR,
    logical::LogicalType,
    numeric::{integer, integer_value},
    value::Value,
};

use crate::catalog::{Body, ComputeOverload, FunctionDef, Nameable, Params, ResultRule, ScalarId, TypePattern};
use crate::context::EvalContext;
use crate::kernel::Kernel;
use crate::volatility::Volatility;

fn is_null(v: &Value) -> bool {
    matches!(v, Value::Null | Value::Undefined)
}

fn bit_err(msg: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, msg)
}

fn binary_bit(args: &[Value], op: fn(i64, i64) -> i64) -> Result<Value> {
    let [a, b] = args else {
        return Err(bit_err("Bitwise operator expects 2 arguments"));
    };
    if is_null(a) || is_null(b) {
        return Ok(Value::Null);
    }
    let (Some(ia), Some(ib)) = (integer(a), integer(b)) else {
        return Err(bit_err("Bitwise operator requires integer operands"));
    };
    let result = ResultRule::PromoteArgs.derive(&[a.logical_type(), b.logical_type()])?;
    let LogicalType::Scalar(result) = result else {
        return Err(bit_err("Bitwise operator requires compatible integer operands"));
    };
    integer_value(i128::from(op(ia as i64, ib as i64)), &result)
}

fn eval_bit_and(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    binary_bit(args, |a, b| a & b)
}

fn eval_bit_or(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    binary_bit(args, |a, b| a | b)
}

fn eval_bit_xor(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    binary_bit(args, |a, b| a ^ b)
}

fn eval_bit_not(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a] = args else {
        return Err(bit_err("Bitwise NOT expects 1 argument"));
    };
    if is_null(a) {
        return Ok(Value::Null);
    }
    match a {
        Value::I8(v) => Ok(Value::I8(!v)),
        Value::I16(v) => Ok(Value::I16(!v)),
        Value::I32(v) => Ok(Value::I32(!v)),
        Value::I64(v) => Ok(Value::I64(!v)),
        _ => Err(bit_err("Bitwise NOT requires integer operand")),
    }
}

fn shift_bit(args: &[Value], shift: fn(i64, u32) -> i64) -> Result<Value> {
    let [left, count] = args else {
        return Err(bit_err("Bitwise shift expects 2 arguments"));
    };
    if is_null(left) || is_null(count) {
        return Ok(Value::Null);
    }
    let (Some(value), Some(count)) = (integer(left), integer(count)) else {
        return Err(bit_err("Bitwise shift requires integer operands"));
    };
    if matches!(left, Value::I64(_)) {
        return Ok(Value::I64(shift(value as i64, count as u32)));
    }
    let count = i32::try_from(count).map_err(|_| {
        Anomaly::from_code(OVERFLOW_ERROR, "data exception - overflow error")
    })?;
    let out = shift(value as i64, (count as u32) & 31);
    match left {
        Value::I8(_) => Ok(Value::I8(out as i8)),
        Value::I16(_) => Ok(Value::I16(out as i16)),
        Value::I32(_) => Ok(Value::I32(out as i32)),
        _ => Err(bit_err("Bitwise shift requires a signed integer left operand")),
    }
}

fn eval_bit_shl(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    shift_bit(args, i64::wrapping_shl)
}

fn eval_bit_shr(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    shift_bit(args, i64::wrapping_shr)
}

fn bit_binary_def(id: ScalarId, name: &'static str, result: ResultRule, func: crate::kernel::RowFn) -> FunctionDef {
    FunctionDef {
        id,
        names: Nameable::named(name),
        body: Body::Compute(vec![ComputeOverload {
            params: Params::fixed([TypePattern::SignedInt, TypePattern::SignedInt]),
            result,
            kernel: Kernel::Elementwise(func),
            volatility: Volatility::Immutable,
        }]),
    }
}

pub fn defs() -> Vec<FunctionDef> {
    vec![
        bit_binary_def(ScalarId::BitAnd, "bit_and", ResultRule::PromoteArgs, eval_bit_and),
        bit_binary_def(ScalarId::BitOr, "bit_or", ResultRule::PromoteArgs, eval_bit_or),
        bit_binary_def(ScalarId::BitXor, "bit_xor", ResultRule::PromoteArgs, eval_bit_xor),
        FunctionDef {
            id: ScalarId::BitNot,
            names: Nameable::named("bit_not"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::SignedInt]),
                result: ResultRule::SameAsArg(0),
                kernel: Kernel::Elementwise(eval_bit_not),
                volatility: Volatility::Immutable,
            }]),
        },
        bit_binary_def(ScalarId::BitShiftLeft, "bit_shift_left", ResultRule::SameAsArg(0), eval_bit_shl),
        bit_binary_def(ScalarId::BitShiftRight, "bit_shift_right", ResultRule::SameAsArg(0), eval_bit_shr),
    ]
}
