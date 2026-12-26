//! Which line of history the basis of a scoped hold is a version of.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a basis is of another line than the restored one, which the restore does not touch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> basis == line,
))]
pub(super) fn is_other_line(basis: u128, line: u128) -> bool {
    basis != line
}
