//! Deadline precedence, permit propagation, identity parameters and optional point inference.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum IdSource<T> {
    Value { cast_uuid: bool },
    Uuid(T),
    Typed(T),
}

pub(super) enum ArraySource<T> {
    Value,
    Null,
    Cells(T),
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn live(before: Option<bool>) -> bool { before != Some(false) }

pub open spec fn infer(points: bool, captured: bool) -> bool { !points && captured }

// lean-link: plan_access = RTDB.Query.ReadAdmission.castArrow
pub open spec fn cast_arrow(present: bool, requested: bool) -> bool {
    present && requested
}

// lean-link: plan_access = RTDB.Query.ReadAdmission.readListCells
pub open spec fn read_list_cells(null: Option<bool>) -> bool {
    null == Some(false)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Uuid <==> cast_arrow(cell is Some, cast),
        out == match cell {
            None => IdSource::<T>::Value { cast_uuid: cast },
            Some(c) => if cast { IdSource::Uuid(c) } else { IdSource::Typed(c) },
        },
))]
pub(super) fn id_source<T>(cell: Option<T>, cast: bool) -> IdSource<T> {
    match cell {
        Some(c) if cast => IdSource::Uuid(c),
        Some(c) => IdSource::Typed(c),
        None => IdSource::Value { cast_uuid: cast },
    }
}

/// Only an absent Arrow binding can fall back to a known parameter.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == match cell {
            None => Some(ArraySource::<T>::Value),
            Some((c, null)) => if read_list_cells(null) { Some(ArraySource::Cells(c)) }
                else if null is Some { Some(ArraySource::Null) } else { None },
        },
))]
pub(super) fn array_source<T>(cell: Option<(T, Option<bool>)>) -> Option<ArraySource<T>> {
    match cell {
        None => Some(ArraySource::Value),
        Some((_, None)) => None,
        Some((_, Some(true))) => Some(ArraySource::Null),
        Some((c, Some(false))) => Some(ArraySource::Cells(c)),
    }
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
