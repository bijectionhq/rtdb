//! Cache accounting and bounded retry decisions of root reads.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Debug, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum ReadFailure<E> {
    Store(E),
    TimedOut,
}

/// Only a completed store read can report that a root is absent.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Ok(None) <==> reply == Ok(Ok(None)),
    match reply {
        Ok(Ok(image)) => out == Ok(image),
        Ok(Err(error)) => out == Err(ReadFailure::Store(error)),
        Err(()) => out == Err(ReadFailure::TimedOut),
    },
))]
pub(super) fn bounded_read_step<T, E>(reply: Result<Result<Option<T>, E>, ()>) -> Result<Option<T>, ReadFailure<E>> {
    match reply {
        Ok(Ok(image)) => Ok(image),
        Ok(Err(error)) => Err(ReadFailure::Store(error)),
        Err(()) => Err(ReadFailure::TimedOut),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures pause is Stop ==> out is None,
        pause is Minimum ==> out == Some(minimum),
        pause is Requested ==> out == Some(requested),
))]
pub(super) fn pause_duration<T>(pause: Pause, minimum: T, requested: T) -> Option<T> {
    match pause {
        Pause::Stop => None,
        Pause::Minimum => Some(minimum),
        Pause::Requested => Some(requested),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> actual != requested || !owned,
))]
pub(super) fn readback_matches(actual: u64, requested: u64, owned: bool) -> bool {
    actual == requested && owned
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures database != owner ==> out == Err(()),
    database == owner ==> out == Ok(if zero_digest { None } else { Some(cut) }),
))]
pub(super) fn named_checkpoint<C>(database: u128, owner: u128, zero_digest: bool, cut: C) -> Result<Option<C>, ()> {
    if database != owner { Err(()) } else if zero_digest { Ok(None) } else { Ok(Some(cut)) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub enum Pause { Stop, Minimum, Requested }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn charged(bytes: usize, extra: usize) -> usize {
    if bytes + extra <= usize::MAX { (bytes + extra) as usize } else { usize::MAX }
}

pub open spec fn wait_for(requested: u128, minimum: u128) -> u128 {
    if minimum > requested { minimum } else { requested }
}

pub open spec fn pause(again: bool, requested: u128, minimum: u128, bound: u128) -> Pause {
    if !again || wait_for(requested, minimum) > bound { Pause::Stop }
    else if requested < minimum { Pause::Minimum }
    else { Pause::Requested }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bytes + extra <= usize::MAX),
))]
pub(crate) fn fits(bytes: usize, extra: usize) -> bool {
    extra <= usize::MAX - bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires bytes + extra <= usize::MAX,
    ensures out == bytes + extra,
))]
pub(crate) fn sum(bytes: usize, extra: usize) -> usize {
    bytes + extra
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == charged(bytes, extra),
))]
pub(crate) fn add_weight(bytes: usize, extra: usize) -> usize {
    if fits(bytes, extra) { sum(bytes, extra) } else { usize::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == charged(charged(bytes, basis), 1024),
))]
pub(crate) fn cache_weight(bytes: usize, basis: usize) -> usize {
    add_weight(add_weight(bytes, basis), 1024)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (requested < minimum),
))]
pub(crate) fn minimum_needed(requested: u128, minimum: u128) -> bool {
    requested < minimum
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == wait_for(requested, minimum),
))]
pub(crate) fn bounded_delay(requested: u128, minimum: u128) -> u128 {
    if minimum_needed(requested, minimum) { minimum } else { requested }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (delay <= bound),
))]
pub(crate) fn within_bound(delay: u128, bound: u128) -> bool {
    delay <= bound
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == pause(again, requested, minimum, bound),
))]
pub(crate) fn retry_pause(again: bool, requested: u128, minimum: u128, bound: u128) -> Pause {
    if !again || !within_bound(bounded_delay(requested, minimum), bound) {
        Pause::Stop
    } else if minimum_needed(requested, minimum) {
        Pause::Minimum
    } else {
        Pause::Requested
    }
}
