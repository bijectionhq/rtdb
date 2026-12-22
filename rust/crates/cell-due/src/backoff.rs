//! How long a failing due item waits before its next attempt (T34): the one rule the due runner backs off and escalates
//! by.
//!
//! Attempt `n` of a failing item (counted from 1) waits the initial backoff times `2^(n-1)`, the factor capped at
//! `2^16`, until the item has failed `max_attempts` times; from then on it is escalated and refires at the escalation
//! ceiling. `verification/verus/due_backoff` mounts this file; there is no Lean rule (a schedule contract).

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The largest doubling a backoff reaches: the factor stops at `2^16`.
pub const MAX_DOUBLINGS: u32 = 16;

#[cfg(verus_keep_ghost)]
verus! {
    /// The doublings attempt `attempts` has earned: one fewer than the attempt, at most `MAX_DOUBLINGS`.
    pub open spec fn doublings_of(attempts: u32) -> u32 {
        if attempts == 0 { 0 } else if attempts - 1 > 16 { 16 } else { (attempts - 1) as u32 }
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
