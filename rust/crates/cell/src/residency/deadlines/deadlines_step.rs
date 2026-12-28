//! Which of two instants a key of the deadline queue keeps.
//!
//! `verification/verus/w10_wte_steps` mounts this file and `rust/crates/cell` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Action taken by `Deadlines::schedule` when comparing a new instant against an existing slot.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DeadlineScheduleAction {
    KeepCurrent,
    Replace,
    Insert,
}

/// Decides whether `Deadlines::schedule` keeps the current earlier slot, replaces it, or inserts fresh.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        (has_current && current_le_at) ==> (action is KeepCurrent),
        (has_current && !current_le_at) ==> (action is Replace),
        !has_current ==> (action is Insert),
))]
pub fn deadline_schedule_action(has_current: bool, current_le_at: bool) -> DeadlineScheduleAction {
    if has_current {
        if current_le_at {
            DeadlineScheduleAction::KeepCurrent
        } else {
            DeadlineScheduleAction::Replace
        }
    } else {
        DeadlineScheduleAction::Insert
    }
}
