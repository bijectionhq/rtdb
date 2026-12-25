//! What a roll that failed leaves its writer to do.
//!
//! `verification/verus/roll_step` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a writer does after its roll failed.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum AfterFailure {
    /// The seat holds no capability and writes no more.
    Lost,
    /// The head is quarantined: the writer is withdrawn.
    Withdraw,
    /// Another writer took the head, or the segment is fenced: the writer seals onward by teardown.
    TearDown,
    /// The writer stays on its segment, and the caller reads the error.
    Stay,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Lost == !holds,
        out is Withdraw == (holds && quarantined),
        out is TearDown == (holds && !quarantined && overtaken),
))]
pub(super) fn after_failure(holds: bool, quarantined: bool, overtaken: bool) -> AfterFailure {
    if !holds {
        AfterFailure::Lost
    } else if quarantined {
        AfterFailure::Withdraw
    } else if overtaken {
        AfterFailure::TearDown
    } else {
        AfterFailure::Stay
    }
}
