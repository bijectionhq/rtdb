//! Admission and birth catalog probes for walks over the readers of a file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A re-read consumes no new slot, even at the family limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!known && members >= limit),
))]
pub(super) fn may_read(known: bool, members: usize, limit: usize) -> bool {
    known || members < limit
}

/// No probe means follow unconditionally. Only a new relative with a named catalog can be ruled out.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        known ==> out is None,
        !known ==> out == root,
        out is None <==> (known || root is None),
))]
pub(super) fn sharing_probe<T>(known: bool, root: Option<T>) -> Option<T> {
    if known { None } else { root }
}
