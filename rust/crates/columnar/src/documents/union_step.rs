//! What the normalized legs of a dense union change about it.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn replaced(before: bool, same: bool) -> bool { before || !same }
}

/// Whether a leg's field must admit nulls. A null type or a nested union states its own nulls.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!states_nulls && nulls > 0)))]
pub(super) fn needs_nullable(states_nulls: bool, nulls: usize) -> bool {
    !states_nulls && nulls > 0
}

/// Whether the union needs new children after one more leg: one leg that was rewritten is enough.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == replaced(before, same)))]
pub(super) fn replaces_children(before: bool, same: bool) -> bool {
    before || !same
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!union && !nothing),
))]
pub(crate) fn flat_type(union: bool, nothing: bool) -> bool {
    !union && !nothing
}
