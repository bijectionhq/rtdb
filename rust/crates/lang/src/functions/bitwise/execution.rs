use {rtdb_storage_encoding::{
    coercion::Width,
    logical::LogicalType,
    numeric::{integer, integer_value},
    value::Value,
}, rtdb_value::error::{Anomaly, Result}};

use crate::bits::{self, BitInput, BitOp, BitPair, ShiftCount};
use crate::catalog::ResultRule;
use crate::context::EvalContext;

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
    bit_result(a, b, bits::combined(op, left, right))
}

fn bit_result(a: &Value, b: &Value, value: i128) -> Result<Value> {
    let result = ResultRule::PromoteArgs.derive(&[a.logical_type(), b.logical_type()])?;
    let LogicalType::Scalar(result) = result else {
        return Err(bit_err("Bitwise operator requires compatible integer operands"));
    };
    integer_value(value, &result)
}

pub(super) fn eval_bit_and(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { binary_bit(args, BitOp::And) }

pub(super) fn eval_bit_or(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { binary_bit(args, BitOp::Or) }

pub(super) fn eval_bit_xor(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { binary_bit(args, BitOp::Xor) }

pub(super) fn eval_bit_not(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a] = args else {
        return Err(bit_err("Bitwise NOT expects 1 argument"));
    };
    match a {
        Value::Null | Value::Undefined => Ok(Value::Null),
        other => complement_integer(other),
    }
}

fn complement_integer(a: &Value) -> Result<Value> {
    match a {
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
    let count = bits::shift_count(matches!(operand, Value::Null | Value::Undefined), bit_input(count));
    apply_shift(operand, left, count)
}

fn apply_shift(operand: &Value, left: bool, count: ShiftCount) -> Result<Value> {
    let count = match count {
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

pub(super) fn eval_bit_shl(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { shift_bit(args, true) }

pub(super) fn eval_bit_shr(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { shift_bit(args, false) }
