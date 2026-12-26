//! Time order, contribution selection and valid-time index boundaries.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn advances(at: i64, time: i64) -> bool { at <= time < i64::MAX }

pub open spec fn reached(change: i64, time: i64) -> bool { change <= time }

pub open spec fn future(start: i64, at: i64) -> bool {
    at < start
}

pub open spec fn contains(start: i64, end: i64, time: i64) -> bool { start <= time < end }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (time < i64::MAX),
))]
pub(super) fn committed(time: i64) -> bool {
    time != i64::MAX
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (advances(at, time)),
))]
pub(super) fn can_advance(at: i64, time: i64) -> bool {
    time >= at && committed(time)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (reached(change, time)),
))]
pub(super) fn change_due(change: i64, time: i64) -> bool {
    time >= change
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match edge { None => current, Some(value) => value },
))]
pub(super) fn contribution_at<T>(current: Option<T>, edge: Option<Option<T>>) -> Option<T> {
    match edge {
        None => current,
        Some(value) => value,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (future(start, at)),
))]
pub(super) fn future_boundary(start: i64, at: i64) -> bool {
    start > at
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (contains(start, end, time)),
))]
pub(super) fn in_segment(start: i64, end: i64, time: i64) -> bool {
    start <= time && time < end
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match segment { Some(bytes) => bytes, None => 0u64 },
))]
pub(super) fn index_bytes(segment: Option<u64>) -> u64 {
    match segment {
        Some(bytes) => bytes,
        None => 0,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (0i64, system_from, 0u64, 0u64),
))]
pub(super) fn unversioned(system_from: i64) -> (i64, i64, u64, u64) {
    (0, system_from, 0, 0)
}
