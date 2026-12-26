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

pub(crate) open spec fn erases(asked: bool, refused: bool) -> bool {
    asked && !refused
}
}

/// The places left in flight for a wave, or `None` where too few are left for one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == room(most, in_flight),
))]
pub(super) fn wave_room(most: usize, in_flight: usize) -> Option<usize> {
    if most < in_flight {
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

/// A refusal that the firing gate recorded commits no effect, so it erases nothing however the Submit was written.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == erases(asked, refused),
))]
pub(super) fn erases_now(asked: bool, refused: bool) -> bool {
    asked && !refused
}

/// Reads that were resolved before an erase or a reaction edit may not decide anything after it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (erases || reaction_edits),
))]
pub(super) fn opens_generation(erases: bool, reaction_edits: bool) -> bool {
    erases || reaction_edits
}

/// The lapse of a ticket is exclusive: at that moment it is over.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (now >= lapse),
))]
pub(super) fn ticket_lapsed(now: i64, lapse: i64) -> bool {
    now >= lapse
}
