//! Reuse a scratch allocation up to and including the retention limit.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn fits(capacity: usize, limit: usize) -> bool {
    limit >= capacity
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> fits(capacity, limit)))]
pub(super) fn retain_buffer(capacity: usize, limit: usize) -> bool {
    capacity <= limit
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn the_limit_is_inclusive() {
    assert!(retain_buffer(128, 128));
    assert!(!retain_buffer(129, 128));
}
