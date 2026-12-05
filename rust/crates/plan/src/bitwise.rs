use crate::{BinaryOp, BuiltinFunction as B};
use rtdb_value::{error::{Anomaly, Result}, logical::{LogicalType as L, ScalarType as S}};

pub(crate) fn binary_function(op: BinaryOp) -> Option<B> {
    Some(match op {
        BinaryOp::BitAnd => B::BitAnd,
        BinaryOp::BitOr => B::BitOr,
        BinaryOp::BitXor => B::BitXor,
        BinaryOp::ShiftLeft => B::BitShiftLeft,
        BinaryOp::ShiftRight => B::BitShiftRight,
        _ => return None,
    })
}

pub(crate) fn bit_not_type(function: B, arguments: &[L]) -> Result<L> {
    let mut output = L::Nothing;
    for argument in arguments[0].legs() {
        if argument != L::Null && !signed(&argument) { return Err(invalid(function)); }
        output = output.join(&argument);
    }
    Ok(output)
}

pub(crate) fn binary_type(function: B, arguments: &[L]) -> Result<L> {
    let mut output = L::Nothing;
    for left in arguments[0].legs() {
        for right in arguments[1].legs() {
            let result = if left == L::Null || right == L::Null {
                L::Null
            } else if !signed(&left) || !signed(&right) {
                return Err(invalid(function));
            } else if matches!(function, B::BitShiftLeft | B::BitShiftRight) {
                left.clone()
            } else {
                L::least_upper_bound(&[left.clone(), right]).ok_or_else(|| invalid(function))?
            };
            output = output.join(&result);
        }
    }
    Ok(output)
}

fn signed(ty: &L) -> bool { matches!(ty, L::Scalar(S::I8 | S::I16 | S::I32 | S::I64)) }

fn invalid(function: B) -> Anomaly {
    Anomaly::incorrect("xtdb.expression/function-type-mismatch", format!("{function} requires signed integer arguments"))
}
