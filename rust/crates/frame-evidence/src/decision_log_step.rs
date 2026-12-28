//! Where the tip of a decision log stands behind one more decision.
//!
//! `verification/verus/w32_c03_steps` mounts this file and `rust/crates/frame-evidence` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::Version;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The last decision of a log. `sequence` counts every decision, and `ordinal` those that left `version` as it was.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Tip {
    pub sequence: u64,
    pub version: Version,
    pub ordinal: u32,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Tip {
    /// The tip of a new log over an image at `version`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.version == version, out.sequence == 0, out.ordinal == 0,
    ))]
    pub fn birth(version: Version) -> Self { Self { sequence: 0, version, ordinal: 0 } }
}

/// What a decision does to the version of its database.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Movement {
    /// No decision does this.
    Back,
    Stays,
    Forward,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn moved(held: u64, next: u64) -> Movement {
    if next < held { Movement::Back } else if next == held { Movement::Stays } else { Movement::Forward }
}

/// The counters behind one more decision: it is one further in the log, and one further behind its version or the first of it.
pub open spec fn counted(sequence: u64, held: u64, ordinal: u32, next: u64) -> Option<(int, int)> {
    if next < held || sequence == u64::MAX || (next == held && ordinal == u32::MAX) {
        None
    } else {
        Some((sequence + 1, if next == held { ordinal + 1 } else { 0 }))
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == moved(held, next)))]
pub(super) fn movement(held: u64, next: u64) -> Movement {
    if next < held {
        Movement::Back
    } else if next == held {
        Movement::Stays
    } else {
        Movement::Forward
    }
}

/// How many decisions stand behind the one that made the version. `None` where the version goes back or the count is used up.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> by is Back || (by is Stays && ordinal == u32::MAX),
    out matches Some(behind) ==> behind == if by is Stays { ordinal + 1 } else { 0 },
))]
pub(super) fn next_ordinal(by: Movement, ordinal: u32) -> Option<u32> {
    match by {
        Movement::Back => None,
        Movement::Stays => if ordinal < u32::MAX { Some(ordinal + 1) } else { None },
        Movement::Forward => Some(0),
    }
}

/// The sequence and the ordinal behind a decision that leaves the database at `next`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> counted(sequence, held, ordinal, next) is Some,
    out matches Some(at) ==> counted(sequence, held, ordinal, next) == Some((at.0 as int, at.1 as int)),
))]
pub(super) fn counters_after(sequence: u64, held: u64, ordinal: u32, next: u64) -> Option<(u64, u32)> {
    if sequence == u64::MAX { return None; }
    match next_ordinal(movement(held, next), ordinal) {
        Some(behind) => Some((sequence + 1, behind)),
        None => None,
    }
}
