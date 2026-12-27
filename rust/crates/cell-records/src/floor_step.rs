//! Which evidence shows that a log without a restorable floor began empty.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn empty_image(through: u64, empty_basis: bool) -> bool { through == 0 && empty_basis }
}

/// Whether a root is of a log that never held a record and inherited none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == empty_image(through, empty_basis)))]
pub(crate) fn is_empty_image(through: u64, empty_basis: bool) -> bool {
    through == 0 && empty_basis
}
