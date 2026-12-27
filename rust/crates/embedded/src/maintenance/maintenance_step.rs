//! When a worker tries again, and which sequence it waits to see changed.
//!
//! `verification/verus/w39_c10_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn after_pause(rotated: bool, pause: u64, first: u64, last: u64) -> int {
    if rotated { first as int } else if pause * 2 <= last { pause * 2 } else { last as int }
}

pub(super) open spec fn blocks(at: u64, capacity: bool) -> Option<u64> {
    if capacity { Some(at) } else { None }
}

}

/// The seconds until the turn after next. A rotation starts again at `first`, and every other turn doubles the pause up to
/// `last`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == after_pause(rotated, pause, first, last)))]
pub(super) fn next_pause(rotated: bool, pause: u64, first: u64, last: u64) -> u64 {
    if rotated {
        first
    } else if pause <= last / 2 {
        pause * 2
    } else {
        last
    }
}

/// Whether the journal still ends where an image did not fit, so that another image would fail as well.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> blocks(blocked, true) == Some(collected)))]
pub(super) fn is_unchanged(blocked: u64, collected: u64) -> bool {
    blocked == collected
}

/// The sequence that must change before the next image. Only a full image waits: every other failure is tried again as it is.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == blocks(at, capacity)))]
pub(super) fn blocked_after(at: u64, capacity: bool) -> Option<u64> {
    if capacity { Some(at) } else { None }
}
