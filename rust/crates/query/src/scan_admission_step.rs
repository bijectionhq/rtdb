//! Deadline precedence, permit propagation and optional point inference.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn live(before: Option<bool>) -> bool { before != Some(false) }

pub open spec fn infer(points: bool, captured: bool) -> bool { !points && captured }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == live(before),
))]
pub(crate) fn deadline_live(before: Option<bool>) -> bool {
    match before { Some(early) => early, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Ok) == live(before),
))]
pub(crate) fn deadline_result(before: Option<bool>) -> Result<(), ()> {
    if deadline_live(before) { Ok(()) } else { Err(()) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match permit { Ok(p) => Ok(Some(p)), Err(e) => Err(e) },
))]
pub(crate) fn metered<T, E>(permit: Result<T, E>) -> Result<Option<T>, E> {
    match permit { Ok(p) => Ok(Some(p)), Err(e) => Err(e) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match deadline { Ok(()) => Ok(None), Err(e) => Err(e) },
))]
pub(crate) fn unmetered<T, E>(deadline: Result<(), E>) -> Result<Option<T>, E> {
    match deadline { Ok(()) => Ok(None), Err(e) => Err(e) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == infer(points, captured),
))]
pub(crate) fn should_infer(points: bool, captured: bool) -> bool {
    !points && captured
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if points { None } else { first },
))]
pub(crate) fn inference_source<T>(points: bool, first: Option<T>) -> Option<T> {
    if should_infer(points, first.is_some()) { first } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match rows { Ok(ids) => Some(ids), Err(_) => None },
))]
pub(crate) fn known_rows<T, E>(rows: Result<T, E>) -> Option<T> {
    match rows { Ok(ids) => Some(ids), Err(_) => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (points is Some),
))]
pub(crate) fn has_points<T>(points: Option<T>) -> bool {
    points.is_some()
}
