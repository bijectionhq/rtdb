//! Which weight of a BM25 query one admitted corpus term sets. Weights travel as their exact bit patterns.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn weighed_at(held: Seq<u64>, operand: Option<usize>, bits: u64) -> Seq<u64> {
    match operand {
        Some(term) => held.update(term as int, bits),
        None => held,
    }
}

} // verus!

/// Gives the scored term its weight and leaves the weight of every other term.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires operand matches Some(term) ==> term < old(weights)@.len(),
    ensures final(weights)@ =~= weighed_at(old(weights)@, operand, bits),
))]
pub(crate) fn weigh_operand(weights: &mut Vec<u64>, operand: Option<usize>, bits: u64) {
    if let Some(term) = operand {
        weights[term] = bits;
    }
}
