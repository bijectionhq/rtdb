//! The size of a parallel wave, and what an admitted serial decision still owes before its append.
//!
//! `verification/verus/w29_c11_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// The fewest members that repay a wave.
pub(crate) open spec fn least() -> int { 4 }

pub(crate) open spec fn room(most: usize, in_flight: usize) -> Option<usize> {
    if most - in_flight >= least() { Some((most - in_flight) as usize) } else { None }
}

pub(crate) open spec fn takes(members: usize, room: usize, eligible: bool) -> bool {
    members < room && eligible
}
}

/// Only the generation checked before clock acquisition may grant its remaining places to this wave.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if current { room(most, in_flight) } else { None }),
))]
pub(super) fn wave_room(current: bool, most: usize, in_flight: usize) -> Option<usize> {
    if !current || most < in_flight {
        return None;
    }
    let left = most - in_flight;
    if left < 4 { None } else { Some(left) }
}

/// Whether a wave of `members` takes one more. The first that it leaves closes it, since a wave is a prefix of the group.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == takes(members, room, eligible),
))]
pub(super) fn wave_takes(members: usize, room: usize, eligible: bool) -> bool {
    members < room && eligible
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (members >= least()),
))]
pub(super) fn wave_repays(members: usize) -> bool {
    members >= 4
}

/// The lapse of a ticket is exclusive: at that moment it is over.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (now >= lapse),
))]
pub(super) fn ticket_lapsed(now: i64, lapse: i64) -> bool {
    now >= lapse
}
