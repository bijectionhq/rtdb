//! Which predicate of a guard may reserve its own footprint.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A test of membership has a footprint only once it is resolved to its literal places.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (membership && !resolved),
))]
pub(super) fn names_footprint(resolved: bool, membership: bool) -> bool {
    resolved || !membership
}
