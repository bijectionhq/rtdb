//! When the successor of a lost database finishes that loss, and what the timer of a fork hears of an end.
//!
//! `verification/verus/w29_c04_steps` mounts this file and `rust/crates/cell` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the timer of a fork does after it tried to end the fork.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum TimerEnd {
    /// This call ended the fork.
    Ended,
    /// An import holds the id, so the timer stays.
    Stays,
    Left,
}

/// A successor finishes the loss that it continues while the lost database still has its birth record.
/// The disposal deletes that record long after the loss was finished.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (accepted && recorded)))]
pub(super) fn owes_loss_finish(accepted: bool, recorded: bool) -> bool {
    accepted && recorded
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ended <==> ended,
        out is Stays <==> !ended && held,
        out is Left <==> !ended && !held,
))]
pub(super) fn timer_end(ended: bool, held: bool) -> TimerEnd {
    if ended {
        TimerEnd::Ended
    } else if held {
        TimerEnd::Stays
    } else {
        TimerEnd::Left
    }
}

/// A named deletion can select only the head observed by its caller.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (expected == current)))]
pub(super) fn selects_head(expected: u64, current: u64) -> bool {
    expected == current
}
