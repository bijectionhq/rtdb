//! What one edit of a deadline slot does to the timers of the append.
//!
//! `verification/verus/w40_c03_steps` mounts this file, and `rust/crates/writer` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What becomes of the timer of one slot.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct TimerTurn {
    /// The timer that this append would have armed is not armed.
    pub(super) drops: bool,
    /// The pool may hold a timer from before this append, and is told that it ended.
    pub(super) ends: bool,
    pub(super) arms: bool,
}

/// `before` and `after` say whether the slot was armed, `same` that nothing changed, and `staged` that this append is to arm the
/// timer that stood before.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    same ==> !out.drops && !out.ends && !out.arms,
    !same ==> out.arms == after && (before <==> (out.drops || out.ends)),
    out.drops ==> staged && !out.ends,
    out.ends ==> !staged,
))]
pub(super) fn timer_turn(same: bool, before: bool, after: bool, staged: bool) -> TimerTurn {
    TimerTurn { drops: !same && before && staged, ends: !same && before && !staged, arms: !same && after }
}
