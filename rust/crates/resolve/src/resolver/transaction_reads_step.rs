//! Ordered insert reads, point claims and the projection of valid-time intervals.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum QueryKind {
    Statement,
    Intervals,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum IntervalRead<C> {
    Absent(Option<C>),
    Scan(Option<C>),
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn routed<C>(present: bool, claims: Option<C>) -> IntervalRead<C> {
    if !present { IntervalRead::Absent(claims) } else { IntervalRead::Scan(claims) }
}

pub open spec fn scan_points<T>(iids: T) -> Option<T> {
    Option::Some(iids)
}

pub open spec fn finished<T, E>(result: Result<T, E>) -> Result<Option<T>, E> {
    match result {
        Ok(cursor) => Ok(Some(cursor)),
        Err(error) => Err(error),
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match kind {
        QueryKind::Statement => Some(shared),
        QueryKind::Intervals => None,
    },
))]
pub(crate) fn side_indexes<T>(kind: QueryKind, shared: T) -> Option<T> {
    match kind {
        QueryKind::Statement => Some(shared),
        QueryKind::Intervals => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == routed(present, claims),
))]
pub(crate) fn interval_read<C>(present: bool, claims: Option<C>) -> IntervalRead<C> {
    if present { IntervalRead::Scan(claims) } else { IntervalRead::Absent(claims) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match binding {
        Some(table) => Ok(table),
        None => Err(()),
    },
))]
pub(crate) fn ordered_table<T>(binding: Option<T>) -> Result<T, ()> {
    match binding {
        Some(table) => Ok(table),
        None => Err(()),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == index as u32, !out.1, !out.2,
))]
pub(crate) fn projection(index: usize) -> (u32, bool, bool) {
    (index as u32, false, false)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == lower, out.1 == upper,
))]
pub(crate) fn valid_bounds(lower: i64, upper: i64) -> (i64, i64) {
    (lower, upper)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == scan_points(iids),
))]
pub(crate) fn point_access<T>(iids: T) -> Option<T> {
    Some(iids)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out.0, !out.1,
))]
pub(crate) fn interval_flags() -> (bool, bool) {
    (false, false)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == finished(result),
))]
pub(crate) fn scan_result<T, E>(result: Result<T, E>) -> Result<Option<T>, E> {
    match result {
        Err(error) => Err(error),
        Ok(cursor) => Ok(Some(cursor)),
    }
}
