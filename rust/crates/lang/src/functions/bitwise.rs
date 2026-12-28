//! Bitwise integer scalar callables (Pass I §3.2).

#[cfg(feature = "eval")]
mod execution;
#[cfg(feature = "eval")]
use execution::{eval_bit_and, eval_bit_or, eval_bit_xor, eval_bit_not, eval_bit_shl, eval_bit_shr};
use crate::catalog::{Body, ComputeOverload, FunctionDef, Nameable, Params, ResultRule, ScalarId, TypePattern};
use crate::kernel::Kernel;
use crate::volatility::Volatility;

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
        bit_binary_def(ScalarId::BitAnd, "bit_and", ResultRule::PromoteArgs, callback!(eval_bit_and)),
        bit_binary_def(ScalarId::BitOr, "bit_or", ResultRule::PromoteArgs, callback!(eval_bit_or)),
        bit_binary_def(ScalarId::BitXor, "bit_xor", ResultRule::PromoteArgs, callback!(eval_bit_xor)),
        FunctionDef {
            id: ScalarId::BitNot,
            names: Nameable::named("bit_not"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::SignedInt]),
                result: ResultRule::SameAsArg(0),
                kernel: Kernel::Elementwise(callback!(eval_bit_not)),
                volatility: Volatility::Immutable,
            }]),
        },
        bit_binary_def(ScalarId::BitShiftLeft, "bit_shift_left", ResultRule::SameAsArg(0), callback!(eval_bit_shl)),
        bit_binary_def(ScalarId::BitShiftRight, "bit_shift_right", ResultRule::SameAsArg(0), callback!(eval_bit_shr)),
    ]
}
