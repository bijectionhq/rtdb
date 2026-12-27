//! What a serial decision does behind a failure, and which members a wave takes.
//!
//! `verification/verus/w31_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A wave has one witness for all its members, and decides none of them itself.
pub(super) open spec fn joins(same: bool, stamped: bool, prepared: bool) -> bool { same && prepared && !stamped }

}

/// What follows a serial decision that failed, once the writer has recovered from it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Failed {
    /// Another erase holds the memory. The erase may wait and be decided again.
    Waits,
    /// The failure is the answer.
    Answers,
}

/// `lent` says that the memory of the erase is lent to another one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Waits <==> lent, out is Answers <==> !lent))]
pub(super) fn after_failure(lent: bool) -> Failed {
    if lent { Failed::Waits } else { Failed::Answers }
}

/// Whether a member fits the wave: it has the `same` witness as the first one and none of its own, and its decision is prepared.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> joins(same, stamped, prepared)))]
pub(super) fn fits_wave(same: bool, stamped: bool, prepared: bool) -> bool {
    same && !stamped && prepared
}

/// Whether a rebuilt payload still fits the room that its member holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> bytes > room))]
pub(super) fn fits_room(bytes: u64, room: u64) -> bool {
    bytes <= room
}
