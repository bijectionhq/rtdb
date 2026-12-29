//! Where the sums of a section answer for a window of valid time.
//!
//! `verification/verus/w35_c09_steps` mounts this file and `rust/crates/index` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether signed sums give the total of a window `width` wide. In a wider one a retraction can meet the window where the
/// slice that it ends does not, so the entries are netted one by one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> width == 1,
))]
pub(super) fn sums_answer(width: i128) -> bool {
    width == 1
}
