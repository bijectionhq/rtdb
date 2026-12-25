//! A clean pass arms a candidate. Only a later clean pass covering
//! that candidate can collect it once its deadline is past.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) type Past<D> = spec_fn(D) -> bool;

pub(super) open spec fn models_release<D, E, J: Fn(D) -> bool, A: Fn() -> Result<D, E>>(
    expired: J, arm: A, past: Past<D>, armed: Result<D, E>,
) -> bool {
    &&& forall|d: D, b: bool| #[trigger] call_ensures(expired, (d,), b) ==> b == past(d)
    &&& forall|r: Result<D, E>| #[trigger] call_ensures(arm, (), r) ==> r == armed
}

pub(super) open spec fn step<D, E>(
    floor: u64, before: u64, pending: Option<(u64, D)>, candidate: u64,
    invalid: E, past: Past<D>, armed: Result<D, E>,
) -> (Result<bool, E>, u64, Option<(u64, D)>) {
    let claim = match pending { None => before, Some((at, _)) => at };
    let ready = match pending { None => true, Some((_, until)) => past(until) };
    if candidate > floor {
        (Err(invalid), before, pending)
    } else if candidate <= before || claim > candidate || !ready {
        (Ok(false), before, pending)
    } else if claim == candidate {
        (Ok(true), claim, None)
    } else {
        match armed {
            Err(why) => (Err(why), before, pending),
            Ok(until) => (Ok(true), claim, Some((candidate, until))),
        }
    }
}

}

/// Stage both fields before writing either one. An unrepresentable
/// deadline leaves the previous claim available to a later retry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|d: D| #[trigger] call_requires(expired, (d,)),
        call_requires(arm, ()),
    ensures
        forall|past: Past<D>, armed: Result<D, E>| #[trigger] models_release(expired, arm, past, armed) ==>
            (out, *final(collected), *final(pending)) ==
                step(floor, *old(collected), *old(pending), candidate, invalid, past, armed),
))]
pub(super) fn advance<D: Copy, E, J: Fn(D) -> bool, A: Fn() -> Result<D, E>>(
    floor: u64,
    collected: &mut u64,
    pending: &mut Option<(u64, D)>,
    candidate: u64,
    invalid: E,
    expired: J,
    arm: A,
) -> Result<bool, E> {
    if candidate > floor {
        return Err(invalid);
    }
    if candidate <= *collected {
        return Ok(false);
    }
    let released = match *pending {
        Some((at, until)) => {
            if at > candidate || !expired(until) {
                return Ok(false);
            }
            at
        }
        None => *collected,
    };
    let next = if candidate == released { None } else { Some((candidate, arm()?)) };
    *collected = released;
    *pending = next;
    Ok(true)
}
