//! What an aggregate over flat cells reads.

use crate::aggregate_types::{computes, same_fold, Fold, VectorizedKind};
use vstd::prelude::*;

verus! {

/// AGGREGATE-TYPES-1. The function and the type of its argument name one kind, so two workers that compute one aggregate have
/// the same states, and their merge adds sums to sums.
pub proof fn an_aggregate_has_one_kind(a: VectorizedKind, b: VectorizedKind, fold: Fold)
    requires same_fold(a, fold), same_fold(b, fold), computes(a).1 == computes(b).1,
    ensures a == b,
{
}

} // verus!
