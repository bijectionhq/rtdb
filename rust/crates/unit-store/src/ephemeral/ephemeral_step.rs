//! Which spaces of the store the holder of leases reaches: it lists leases and reads registers, and never touches a unit.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The space that a family of keys stands in.
#[derive(Clone, Copy)]
pub(super) enum Space {
    Unit,
    Immutable,
    Register,
    Lease,
}

/// Whether a directory in `space` may be listed for its leases. A directory of no known family has no space.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> space == Some(Space::Lease),
))]
pub(super) fn lists_leases(space: Option<Space>) -> bool {
    matches!(space, Some(Space::Lease))
}

/// Whether a key in `space` is a durable register, the only durable record that a lease is judged by.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out ==> space is Register,
        !out ==> space is Unit || space is Immutable || space is Lease,
))]
pub(super) fn reads_register(space: Space) -> bool {
    matches!(space, Space::Register)
}
