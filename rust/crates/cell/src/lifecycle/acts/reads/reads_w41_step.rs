//! How a lifecycle read runs for a caller that may leave.
//!
//! `verification/verus/w41_c06_steps` mounts this file and `rust/crates/cell` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whose task a read runs on.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Course {
    /// The caller's. It ends when the caller leaves.
    Direct,
    /// Its own. It goes on without the caller so that the writer finishes parking.
    Started,
}

/// `seats` says that the read can take or release a writer seat.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Started <==> seats, out is Direct <==> !seats))]
pub(super) fn course(seats: bool) -> Course {
    if seats { Course::Started } else { Course::Direct }
}
