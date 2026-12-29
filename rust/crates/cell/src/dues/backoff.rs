//! How long a failing due item waits before its next attempt (T34): the one rule the due runner backs off and escalates
//! by.
//!
//! Attempt `n` of a failing item (counted from 1) waits the initial backoff times `2^(n-1)`, the factor capped at
//! `2^16`, until the item has failed `max_attempts` times; from then on it is escalated and refires at the escalation
//! ceiling. `verification/verus/due_backoff` mounts this file; there is no Lean rule (a schedule contract).
//!
//! The count it reads is kept here too: `failures_after` is what each attempt does to an item's consecutive failures
//! (kept, restarted by a success, one more for a failure, stopping at the count's width), and `failure_phase` is the
//! phase a failure is counted in (`overdue` when an operator is told, `capped` from the `CAPPED_ATTEMPT`th failure in
//! a row, else `backoff`).

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The largest doubling a backoff reaches: the factor stops at `2^16`.
pub const MAX_DOUBLINGS: u32 = 16;

/// The failure in a row from which an item's failures count in the `capped` phase: the tenth.
pub const CAPPED_ATTEMPT: u8 = 10;

/// What one attempt does to an item's count of consecutive failures.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FailureStep {
    /// The item is claimed, waits, or its act still runs: the count is kept.
    Kept,
    /// The fire completed: the count restarts.
    Succeeded,
    /// The fire failed: the count grows by one.
    Failed,
}

/// The phase a failure is counted in, as an index into the runner's failure counters.
pub const BACKOFF_PHASE: usize = 0;
pub const CAPPED_PHASE: usize = 1;
pub const OVERDUE_PHASE: usize = 2;

#[cfg(verus_keep_ghost)]
verus! {
    /// The doublings attempt `attempts` has earned: one fewer than the attempt, at most `MAX_DOUBLINGS`.
    pub open spec fn doublings_of(attempts: u32) -> u32 {
        if attempts == 0 { 0 } else if attempts - 1 > 16 { 16 } else { (attempts - 1) as u32 }
    }

    /// The consecutive failures after `step`: kept, zero after a success, one more after a failure, at most 255.
    pub open spec fn failures_of(prior: u8, step: FailureStep) -> u8 {
        match step {
            FailureStep::Kept => prior,
            FailureStep::Succeeded => 0,
            FailureStep::Failed => if prior == 255 { 255 } else { (prior + 1) as u8 },
        }
    }

    /// The phase a failure counts in: overdue when an operator is told, capped from the tenth in a row, else backoff.
    pub open spec fn phase_of(attempt: u8, overdue: bool) -> usize {
        if overdue { 2 } else if attempt >= 10 { 1 } else { 0 }
    }
}

/// The consecutive failures of an item that had `prior` of them after an attempt that does `step`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == failures_of(prior, step)))]
pub fn failures_after(prior: u8, step: FailureStep) -> u8 {
    match step {
        FailureStep::Kept => prior,
        FailureStep::Succeeded => 0,
        FailureStep::Failed => if prior == 255 { prior } else { prior + 1 },
    }
}

/// The phase the failure of an item that has failed `attempt` times in a row is counted in.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == phase_of(attempt, overdue)))]
pub fn failure_phase(attempt: u8, overdue: bool) -> usize {
    if overdue {
        OVERDUE_PHASE
    } else if attempt >= CAPPED_ATTEMPT {
        CAPPED_PHASE
    } else {
        BACKOFF_PHASE
    }
}

/// Whether an item that has failed `attempts` times is escalated: it refires at the escalation ceiling from then on.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (attempts >= max_attempts)))]
pub fn escalated(attempts: u32, max_attempts: u32) -> bool {
    attempts >= max_attempts
}

/// The factor the initial backoff is multiplied by before attempt `attempts + 1`, or `None` once the item is escalated.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_none() == (attempts >= max_attempts),
        out.is_some() ==> out.unwrap() == (1u32 << doublings_of(attempts)),
))]
pub fn backoff_factor(attempts: u32, max_attempts: u32) -> Option<u32> {
    if escalated(attempts, max_attempts) {
        return None;
    }
    let doublings = if attempts == 0 {
        0
    } else if attempts - 1 > MAX_DOUBLINGS {
        MAX_DOUBLINGS
    } else {
        attempts - 1
    };
    Some(1u32 << doublings)
}

#[test]
fn a_backoff_doubles_to_its_cap_and_then_escalates() {
    assert_eq!([0, 1, 2, 3, 17, 18, 40].map(|attempts| backoff_factor(attempts, 50)), [1, 1, 2, 4, 1 << 16, 1 << 16, 1 << 16].map(Some));
    assert_eq!(backoff_factor(5, 5), None);
    assert!(escalated(5, 5) && !escalated(4, 5));
}

#[test]
fn failures_count_up_to_the_cap_and_restart_after_a_success() {
    assert_eq!([0, 9, 254, 255].map(|prior| failures_after(prior, FailureStep::Failed)), [1, 10, 255, 255]);
    assert_eq!((failures_after(7, FailureStep::Kept), failures_after(7, FailureStep::Succeeded)), (7, 0));
    assert_eq!([(9, false), (10, false), (200, false), (3, true)].map(|(attempt, overdue)| failure_phase(attempt, overdue)),
        [BACKOFF_PHASE, CAPPED_PHASE, CAPPED_PHASE, OVERDUE_PHASE]);
}
