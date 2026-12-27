//! What the slots that a fork inherits need beside them.
//!
//! `verification/verus/w35_c03_steps` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The lane wakes, and it is a keyed one whose place says nothing.
pub open spec fn unplaced_wake(started: Option<bool>, wakes: bool) -> bool { wakes && started == Some(false) }

}

/// Whether a keyed lane has a wake and its place does not say where the lane starts. `started` is `None` for a slot that is no
/// keyed lane, which needs no place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> unplaced_wake(started, wakes)))]
pub(crate) fn lacks_progress(started: Option<bool>, wakes: bool) -> bool {
    match started {
        Some(started) => wakes && !started,
        None => false,
    }
}
