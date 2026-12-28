//! When a node of the pool works on the logs of an ended one, and when an operator is told.
//!
//! `verification/verus/w23_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// The turn of four hours that holds a time in milliseconds. It rounds down, also before the epoch.
pub open spec fn turn(now: int) -> int { now / 14_400_000 }

/// What has held for `elapsed` has held for `least`.
pub open spec fn lasted(elapsed: u128, least: u128) -> bool { elapsed >= least }

/// An operator hears of work that got nowhere for `least`, and only once.
pub open spec fn reported(told: bool, elapsed: u128, least: u128) -> bool { !told && lasted(elapsed, least) }
}

/// Whether something has held for long enough. Both are in nanoseconds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> lasted(elapsed, least)))]
pub(super) fn has_lasted(elapsed: u128, least: u128) -> bool {
    elapsed >= least
}

/// The turn that decides which node of the pool works. It changes every four hours.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == turn(now as int)))]
pub(super) fn turn_of(now: i64) -> i64 {
    if now >= 0 {
        (now as u64 / 14_400_000) as i64
    } else {
        -1 - ((-1 - now) as u64 / 14_400_000) as i64
    }
}

/// Whether this node is the one that works. A pool that is not seen names nobody.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> first == Some(true)))]
pub(super) fn is_named(first: Option<bool>) -> bool {
    match first {
        Some(first) => first,
        None => false,
    }
}

/// Whether an operator is told now.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> reported(told, elapsed, least)))]
pub(super) fn tells_operator(told: bool, elapsed: u128, least: u128) -> bool {
    !told && has_lasted(elapsed, least)
}

/// What a request is answered with: `yes` only if it was done.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if done { yes } else { no }))]
pub(super) fn answer<T>(done: bool, yes: T, no: T) -> T {
    if done { yes } else { no }
}

/// A permanent refusal supersedes every earlier failure. Otherwise retain the first one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if blocked || prior is None { current } else { prior->Some_0 },
))]
pub(super) fn remember<E>(prior: Option<E>, current: E, blocked: bool) -> E {
    match prior {
        Some(first) if !blocked => first,
        _ => current,
    }
}

/// A permitted give-up can pass a transient miss and still finish the plan.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match (end, failure) {
        (Err(_), Some(e)) => out == Err::<Result<(), S>, E>(e),
        _ => out == Ok::<Result<(), S>, E>(end),
    },
))]
pub(super) fn settled<S, E>(end: Result<(), S>, failure: Option<E>) -> Result<Result<(), S>, E> {
    match (end, failure) {
        (Err(_), Some(error)) => Err(error),
        (end, _) => Ok(end),
    }
}

/// A failed read supplies no operator decision, even when the previous choice was false.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match *decision { Ok(value) => Some(value), Err(_) => None },
))]
pub(super) fn assignment_step<E>(decision: &Result<bool, E>) -> Option<bool> {
    match decision {
        Ok(value) => Some(*value),
        Err(_) => None,
    }
}

/// Only a new turn or a known change of decision releases a permanent refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (held == turn && (decision is None || prior == decision)),
))]
pub(super) fn remains_blocked(held: i64, prior: Option<bool>, turn: i64, decision: Option<bool>) -> bool {
    held == turn && match decision {
        None => true,
        Some(now) => matches!(prior, Some(then) if then == now),
    }
}

#[cfg(test)]
mod tests {
    use super::remains_blocked;

    #[test]
    fn only_a_new_turn_or_a_known_change_releases_a_refusal() {
        for prior in [None, Some(false), Some(true)] {
            for decision in [None, Some(false), Some(true)] {
                assert_eq!(remains_blocked(1, prior, 1, decision), decision.is_none() || decision == prior);
                assert!(!remains_blocked(1, prior, 2, decision));
            }
        }
    }
}
