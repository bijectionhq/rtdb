//! Which journals hold the image of one derived copy.
//!
//! `verification/verus/w39_c03_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a journal holds whole images alone. One with `records` turns after its image belongs to something else.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> records > 0))]
pub(super) fn has_whole_images(records: u64) -> bool {
    records == 0
}
