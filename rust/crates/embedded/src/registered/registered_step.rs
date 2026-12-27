//! How a registered writer settles its clock work before it projects a turn.
//!
//! `verification/verus/w37_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Which barrier the clock work of a turn waits for.
pub(super) enum ClockWork {
    /// The group writes it, and its answers stay deferred.
    Group,
    /// It is durable before the turn goes on.
    Alone,
}

/// A turn in a group leaves its barrier to the group. Any other turn has one of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Group <==> grouping,
    out is Alone <==> !grouping,
))]
pub(super) fn clock_work(grouping: bool) -> ClockWork {
    if grouping { ClockWork::Group } else { ClockWork::Alone }
}
