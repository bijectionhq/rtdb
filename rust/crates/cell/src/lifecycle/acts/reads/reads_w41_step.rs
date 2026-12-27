//! How a lifecycle read runs for a caller that may leave.
//!
//! `verification/verus/w41_c06_steps` mounts this file and `rust/crates/cell` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whose task a read runs on.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Course {
    /// The caller's. It ends when the caller leaves.
    Direct,
    /// Its own. It goes on without the caller, so that a writer which it seated is parked again.
    Started,
}

/// `seats` says that the read can seat a writer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Started <==> seats, out is Direct <==> !seats))]
pub(super) fn course(seats: bool) -> Course {
    if seats { Course::Started } else { Course::Direct }
}
