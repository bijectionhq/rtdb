//! Bitwise integer scalar callables (Pass I §3.2).

use rtdb_value::{
    coercion::Width,
    error::{Anomaly, Result},
    logical::LogicalType,
    numeric::{integer, integer_value},
    value::Value,
};

use crate::bits::{self, BitInput, BitOp, BitPair, ShiftCount};
use crate::catalog::{Body, ComputeOverload, FunctionDef, Nameable, Params, ResultRule, ScalarId, TypePattern};
use crate::context::EvalContext;
use crate::kernel::Kernel;
use crate::volatility::Volatility;

fn bit_input(value: &Value) -> BitInput {
    match value {
        Value::Null | Value::Undefined => BitInput::Null,
        value => integer(value).map_or(BitInput::Other, BitInput::Integer),
    }
}

fn bit_err(msg: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, msg)
}

fn binary_bit(args: &[Value], op: BitOp) -> Result<Value> {
    let [a, b] = args else {
        return Err(bit_err("Bitwise operator expects 2 arguments"));
    };
    let (left, right) = match bits::bit_pair(bit_input(a), bit_input(b)) {
        BitPair::Null => return Ok(Value::Null),
        BitPair::Mismatch => return Err(bit_err("Bitwise operator requires integer operands")),
        BitPair::Integers(left, right) => (left, right),
    };
    let result = ResultRule::PromoteArgs.derive(&[a.logical_type(), b.logical_type()])?;
    let LogicalType::Scalar(result) = result else {
        return Err(bit_err("Bitwise operator requires compatible integer operands"));
    };
    integer_value(bits::combined(op, left, right), &result)
}

fn eval_bit_and(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { binary_bit(args, BitOp::And) }

fn eval_bit_or(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { binary_bit(args, BitOp::Or) }

fn eval_bit_xor(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { binary_bit(args, BitOp::Xor) }

fn eval_bit_not(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a] = args else {
        return Err(bit_err("Bitwise NOT expects 1 argument"));
    };
    match a {
        Value::Null | Value::Undefined => Ok(Value::Null),
        Value::I8(v) => Ok(Value::I8(bits::complemented(i64::from(*v)) as i8)),
        Value::I16(v) => Ok(Value::I16(bits::complemented(i64::from(*v)) as i16)),
        Value::I32(v) => Ok(Value::I32(bits::complemented(i64::from(*v)) as i32)),
        Value::I64(v) => Ok(Value::I64(bits::complemented(*v))),
        _ => Err(bit_err("Bitwise NOT requires integer operand")),
    }
}

fn shift_bit(args: &[Value], left: bool) -> Result<Value> {
    let [operand, count] = args else {
        return Err(bit_err("Bitwise shift expects 2 arguments"));
    };
    let count = match bits::shift_count(matches!(operand, Value::Null | Value::Undefined), bit_input(count)) {
        ShiftCount::Null => return Ok(Value::Null),
        ShiftCount::Mismatch => return Err(bit_err("Bitwise shift requires integer operands")),
        ShiftCount::Overflow => return Err(crate::errors::overflow()),
        ShiftCount::Count(count) => count,
    };
    shift_operand(operand, left, count)
}

fn shift_operand(operand: &Value, left: bool, count: i64) -> Result<Value> {
    let shifted = |value, width| bits::shifted(left, value, width, count).ok_or_else(crate::errors::overflow);
    match operand {
        Value::I8(v) => Ok(Value::I8(shifted(i64::from(*v), Width::W8)? as i8)),
        Value::I16(v) => Ok(Value::I16(shifted(i64::from(*v), Width::W16)? as i16)),
        Value::I32(v) => Ok(Value::I32(shifted(i64::from(*v), Width::W32)? as i32)),
        Value::I64(v) => Ok(Value::I64(shifted(*v, Width::W64)?)),
        _ => Err(bit_err("Bitwise shift requires a signed integer left operand")),
    }
}

fn eval_bit_shl(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { shift_bit(args, true) }

fn eval_bit_shr(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { shift_bit(args, false) }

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
