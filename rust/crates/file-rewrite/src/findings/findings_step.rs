//! Which of the missed units a report names.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (closed > 0, open > 0),
))]
pub(super) fn unit_details(closed: usize, open: usize) -> (bool, bool) {
    (closed != 0, open != 0)
}
