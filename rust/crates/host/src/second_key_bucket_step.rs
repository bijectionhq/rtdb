//! How replies and probe timeouts affect the second bucket's health reading.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Observation {
    Answered,
    Failed(u64),
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn answered(lost: Option<bool>) -> bool { lost != Some(false) }

pub open spec fn failures(answer: bool) -> u64 { if answer { 0 } else { 1 } }

pub open spec fn wait_seconds(probing: bool) -> u64 { if probing { 10 } else { 15 } }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (0u64, now),
))]
pub(crate) fn opened<T>(now: T) -> (u64, T) {
    (0, now)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match reply { Ok(_) => None, Err(error) => Some(error) },
))]
pub(crate) fn refusal<T, E>(reply: Result<T, E>) -> Option<E> {
    match reply { Ok(_) => None, Err(error) => Some(error) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == answered(lost),
))]
pub(crate) fn answers(lost: Option<bool>) -> bool {
    match lost { None => true, Some(compared) => compared }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == failures(answer),
))]
pub(crate) fn failure_count(answer: bool) -> u64 {
    if answer { 0 } else { 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if answer { Observation::Answered } else { Observation::Failed(1) },
))]
pub(crate) fn observation(answer: bool) -> Observation {
    let count = failure_count(answer);
    if count == 0 { Observation::Answered } else { Observation::Failed(count) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Observation::Failed(1),
))]
pub(crate) fn timeout_observation() -> Observation {
    observation(false)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == wait_seconds(true),
))]
pub(crate) fn probe_limit_seconds() -> u64 {
    10
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == wait_seconds(false),
))]
pub(crate) fn probe_interval_seconds() -> u64 {
    15
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires nanos / 1_000_000_000 <= u64::MAX,
    ensures out == nanos / 1_000_000_000,
))]
pub(crate) fn seconds_part(nanos: u128) -> u64 {
    (nanos / 1_000_000_000) as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == nanos % 1_000_000_000,
))]
pub(crate) fn nanos_part(nanos: u128) -> u32 {
    (nanos % 1_000_000_000) as u32
}
