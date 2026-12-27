//! A relation outside the literal operators may read tables without a stable expression.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn local_read(observation: Option<bool>) -> bool {
    observation != Some(false)
}
}

// None means the operator itself can read tables, so the expression scan was skipped.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == local_read(stable),
))]
pub(super) fn reads_here(stable: Option<bool>) -> bool {
    !matches!(stable, Some(false))
}
