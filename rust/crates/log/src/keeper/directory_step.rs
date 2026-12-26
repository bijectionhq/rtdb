//! What a keeper directory needs before it looks for hints, and the time by which it judges them.
//!
//! `verification/verus/w28_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether there is a zone in which to look. Without one, no hint is ever found.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> zones > 0))]
pub(super) fn can_discover(zones: usize) -> bool {
    zones != 0
}

/// The wall time in the width that a hint states. A time past that width reads as the epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        millis as int <= u64::MAX as int ==> out as int == millis as int,
        millis as int > u64::MAX as int ==> out == 0,
))]
pub(super) fn wall_millis(millis: u128) -> u64 {
    if millis <= u64::MAX as u128 { millis as u64 } else { 0 }
}
