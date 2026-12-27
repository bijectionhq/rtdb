//! Whether a replay told every decision of a journal.
//!
//! `verification/verus/w34_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a replay that told the decisions through `previous` reached the end of the journal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (previous < end || previous > end)))]
pub(super) fn replays_whole(previous: u64, end: u64) -> bool {
    previous == end
}
