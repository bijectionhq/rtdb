//! When a request names no fence premise.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether `FencePremises` carries neither claims nor an expected incarnation.
#[cfg_attr(verus_keep_ghost, verus_spec(empty =>
    ensures
        empty == (claims_len == 0usize && !has_expected_incarnation),
))]
pub fn fence_premises_empty(claims_len: usize, has_expected_incarnation: bool) -> bool {
    claims_len == 0 && !has_expected_incarnation
}
