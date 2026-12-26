//! Writer clock admission, transaction attachments and staged ownership.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn clock_allowed<T>(requested: Option<T>) -> bool {
    requested is None
}

pub open spec fn after<T>(stage: T, success: bool) -> Option<T> {
    if !success { None } else { Some(stage) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> clock_allowed(requested),
))]
pub(crate) fn writer_assigns<T>(requested: Option<T>) -> bool {
    requested.is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == after(now, clock_allowed(requested)),
))]
pub(crate) fn observed_time<T>(requested: Option<T>, now: i64) -> Option<i64> {
    if writer_assigns(requested) { Some(now) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Some(micros),
))]
pub(crate) fn lead_limit(micros: u64) -> Option<u64> {
    Some(micros)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Some(fresh),
))]
pub(crate) fn initial_stage<T>(fresh: T) -> Option<T> {
    Some(fresh)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match held {
        Some(stage) => out == Ok::<T, ()>(stage),
        None => out == Err::<T, ()>(()),
    },
))]
pub(crate) fn require_stage<T>(held: Option<T>) -> Result<T, ()> {
    match held {
        Some(stage) => Ok(stage),
        None => Err(()),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (Some(plans), Some(claims)),
))]
pub(crate) fn attachments<P, C>(plans: P, claims: C) -> (Option<P>, Option<C>) {
    (Some(plans), Some(claims))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == after(stage, success),
))]
pub(crate) fn stage_after<T>(stage: T, success: bool) -> Option<T> {
    if success { Some(stage) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == after(stage, result is Ok), out.1 == result,
))]
pub(crate) fn complete<T, R, E>(stage: T, result: Result<R, E>) -> (Option<T>, Result<R, E>) {
    (stage_after(stage, result.is_ok()), result)
}
