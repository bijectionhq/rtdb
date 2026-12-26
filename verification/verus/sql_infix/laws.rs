//! The punctuation reader, Pratt parser and expression binder share the decoded operator.

use crate::{infix, infix_step, precedence};
use vstd::prelude::*;

verus! {

/// A symbol that can take a comparison quantifier always lowers to an ordinary comparison.
/// Only JSON and regex punctuation take the special lowering path.
fn bound_operand(symbol: infix::Punct, floor: u8) {
    if let Some(op) = infix::infix(symbol) {
        let level = infix::level(op);
        let lowering = infix_step::operator(op);
        let plan = infix_step::plan_operator(op);
        assert(level is Comparison <==> lowering is Comparison);
        assert(level is Comparison ==> plan is Some);
        assert(plan is None <==> (level is Json || level is Pattern));
        assert(lowering matches infix_step::Lowering::Comparison(bound) ==> plan == Some(bound));
        assert(lowering matches infix_step::Lowering::Arithmetic(bound) ==> plan == Some(bound));
        assert(lowering matches infix_step::Lowering::Direct(bound) ==> plan == Some(bound));
        assert((symbol is NotEqual || symbol is LtGt) ==> plan == Some(crate::BinaryOp::NotEq));
        let next = precedence::operand_floor(level, floor);
        if let Some(rhs) = next {
            let repeated = precedence::operand_floor(level, rhs);
            assert(repeated is None && floor < rhs);
        } else {
            assert(precedence::power(level) < floor);
        }
    }
}

}
