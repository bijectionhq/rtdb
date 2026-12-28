//! When a request names no fence premise.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether `FencePremises` carries neither claims nor an expected incarnation.
#[cfg_attr(verus_keep_ghost, verus_spec(empty =>
    ensures empty <==> (claims@.len() == 0 && *expected_incarnation is None),
))]
pub(super) fn fence_premises_empty<C, I>(claims: &[C], expected_incarnation: &Option<I>) -> bool {
    claims.is_empty() && expected_incarnation.is_none()
}

#[cfg(test)]
#[test]
fn either_fence_requirement_makes_the_request_nonempty() {
    assert!(fence_premises_empty::<u8, u8>(&[], &None));
    assert!(!fence_premises_empty(&[1], &None::<u8>));
    assert!(!fence_premises_empty::<u8, _>(&[], &Some(1)));
    assert!(!fence_premises_empty(&[1], &Some(1)));
}
