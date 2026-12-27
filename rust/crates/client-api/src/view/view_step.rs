//! When the rows of a view are all read.
//!
//! `verification/verus/w39_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn filled(rows: usize, limit: usize) -> bool { rows >= limit }

}

/// Whether the view has as many rows as it keeps, so that no later page can add one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> filled(rows, limit)))]
pub(super) fn is_filled(rows: usize, limit: usize) -> bool {
    rows >= limit
}
