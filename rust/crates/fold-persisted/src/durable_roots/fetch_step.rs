//! Parent checkpoint admission, cache accounting and bounded retry decisions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub enum Pause { Stop, Minimum, Requested }

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub enum Answer<T> { Found(T), Absent, Unavailable }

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
    ensures out <==> (owner && masking),
))]
pub(crate) fn checkpoint_matches(owner: bool, masking: bool) -> bool {
    owner && masking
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

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match read {
        Ok(Ok(Some(value))) => Answer::Found(value),
        Ok(Ok(None)) => Answer::Absent,
        Ok(Err(_)) | Err(_) => Answer::Unavailable,
    },
))]
pub(crate) fn stored_answer<T, E, D>(read: Result<Result<Option<T>, E>, D>) -> Answer<T> {
    match read {
        Ok(Ok(Some(root))) => Answer::Found(root),
        Ok(Ok(None)) => Answer::Absent,
        Ok(Err(_)) | Err(_) => Answer::Unavailable,
    }
}
