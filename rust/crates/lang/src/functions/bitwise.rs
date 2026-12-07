//! Bitwise integer scalar callables (Pass I §3.2).

use rtdb_value::{
    error::{Anomaly, Result},
    numeric::integer,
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
    Anomaly::incorrect("xtdb.expression/function-type-mismatch", msg)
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
    let out = op(ia as i64, ib as i64);
    Ok(match (a, b) {
        (Value::I32(_), Value::I32(_)) => Value::I32(out as i32),
        _ => Value::I64(out),
    })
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

fn eval_bit_shl(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    binary_bit(args, |a, b| a.wrapping_shl(b as u32))
}

fn eval_bit_shr(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    binary_bit(args, |a, b| a.wrapping_shr(b as u32))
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
