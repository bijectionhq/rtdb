//! What a park makes of a refused roll, how long it waits between two seals, and whether its end arms a pass.
//!
//! `verification/verus/w35_c02_steps` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The wait after an attempt to seal, in milliseconds. It grows by as much after each one.
pub open spec fn waited(attempt: int) -> int { 200 * attempt }

pub open spec fn spent(exhausted: bool, held: bool) -> bool { exhausted && held }

}

/// Whether a park goes on without the roll that was refused: the log has no room for it, and this node still holds the writer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> spent(exhausted, held)))]
pub(super) fn is_spent(exhausted: bool, held: bool) -> bool {
    held && exhausted
}

/// The pause after this many attempts to seal, in milliseconds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == waited(attempt as int)))]
pub(super) fn pause_millis(attempt: u32) -> u64 {
    200 * attempt as u64
}

/// Whether a parked database needs a pass that comes back: it is suspended, or stays so after an erase.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !suspends && !erases))]
pub(super) fn arms_pass(suspends: bool, erases: bool) -> bool {
    suspends || erases
}
