//! Pool KEK answer routing and bounded dispatch.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Observation {
    Newest(u32),
    Replaced(u32),
    Other(u32),
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn bound(live: usize, limit: usize) -> usize {
    if live <= limit { live } else { limit }
}

pub open spec fn eligible(index: usize, count: usize, expired: bool) -> bool {
    !expired && index < count
}

pub open spec fn current(answer: Observation) -> Option<u32> {
    match answer {
        Observation::Replaced(_) | Observation::Other(_) => None,
        Observation::Newest(generation) => Some(generation),
    }
}

pub open spec fn rotation(answer: Observation) -> Option<Result<u32, u32>> {
    match answer {
        Observation::Replaced(by) => Some(Ok(by)),
        Observation::Newest(_) => None,
        Observation::Other(newest) => Some(Err(newest)),
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == current(answer),
))]
pub(crate) fn read_answer(answer: Observation) -> Option<u32> {
    match answer {
        Observation::Newest(generation) => Some(generation),
        Observation::Replaced(_) | Observation::Other(_) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == rotation(answer),
))]
pub(crate) fn rotation_answer(answer: Observation) -> Option<Result<u32, u32>> {
    match answer {
        Observation::Newest(_) => None,
        Observation::Replaced(by) => Some(Ok(by)),
        Observation::Other(newest) => Some(Err(newest)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !settled,
))]
pub(crate) fn unsettled(settled: bool) -> bool {
    !settled
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bound(live, limit),
))]
pub(crate) fn candidate_count(live: usize, limit: usize) -> usize {
    if live < limit { live } else { limit }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if count == 0 { None } else { Some(0usize) },
))]
pub(crate) fn first_candidate(count: usize) -> Option<usize> {
    if count == 0 { None } else { Some(0) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == eligible(index, count, expired),
))]
pub(crate) fn can_send(index: usize, count: usize, expired: bool) -> bool {
    index < count && !expired
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out matches Some(i) ==> i == index + 1 && i < count,
        out is None ==> index + 1 >= count,
))]
pub(crate) fn next_candidate(index: usize, count: usize) -> Option<usize> {
    if index < count && index + 1 < count { Some(index + 1) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match order { Some(value) => out == Ok(value), None => out == Err(()) },
))]
pub(crate) fn settlement<T>(order: Option<T>) -> Result<T, ()> {
    match order { Some(value) => Ok(value), None => Err(()) }
}
