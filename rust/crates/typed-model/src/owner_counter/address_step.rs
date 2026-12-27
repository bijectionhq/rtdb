//! What the outermost counters of an ordered set say about the tenure of all of them.
//! Verus area `w21_c07_steps`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the counter at one end allows that all are of one tenure, given whether it is of that tenure. A set without
/// counters has no end that says otherwise.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same != Some(false)))]
pub(crate) fn end_agrees(same: Option<bool>) -> bool {
    match same {
        Some(same) => same,
        None => true,
    }
}
