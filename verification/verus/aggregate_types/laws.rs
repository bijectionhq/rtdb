//! What an aggregate over flat cells reads.

use crate::aggregate_types::{computes, same_fold, Fold, VectorizedKind};
use crate::{expression_step::SumInputs, logical::ScalarType, sum_step::{cast_shape, include_scalar}};
use vstd::prelude::*;

verus! {

/// AGGREGATE-TYPES-1. The function and the type of its argument name one kind, so two workers that compute one aggregate have
/// the same states, and their merge adds sums to sums.
pub proof fn an_aggregate_has_one_kind(a: VectorizedKind, b: VectorizedKind, fold: Fold)
    requires same_fold(a, fold), same_fold(b, fold), computes(a).1 == computes(b).1,
    ensures a == b,
{
}

/// Once a signed leg and a decimal leg occur, any further exact leg preserves the mixed cast.
fn mixed_sum_keeps_its_promoted_digits(leg: &ScalarType, precision: i32, scale: i32, bit_width: u16) {
    let decimal = ScalarType::Decimal { precision, scale, bit_width };
    let first = include_scalar(None, &decimal);
    let mixed = include_scalar(first, &ScalarType::I64);
    assert(mixed == Some(SumInputs::Mixed));
    match include_scalar(mixed, leg) {
        Some(inputs) => {
            let shape = cast_shape(inputs, &decimal);
            assert(shape == Some((precision, scale)));
        }
        None => {
            assert(!((*leg) is Decimal || (*leg) is I8 || (*leg) is I16 || (*leg) is I32 || (*leg) is I64));
        }
    }
}

} // verus!
