//! Admission of fresh replies and projection of the two log positions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub(crate) enum Point {
    Hot(u64, u64),
    Cold(u64, u64),
}

pub(crate) enum Settled<T> {
    Image(T),
    End,
    Hot,
}

pub(crate) enum Rejection {
    Ended,
    StillHot,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn head(point: Point) -> u64 {
    match point {
        Point::Hot(target, _) => target,
        Point::Cold(through, _) => through,
    }
}

pub(crate) open spec fn mask(point: Point) -> u64 {
    match point {
        Point::Hot(_, last) => last,
        Point::Cold(_, last) => last,
    }
}

pub(crate) open spec fn mirror(point: Point) -> (u64, u64) {
    (head(point), mask(point))
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Point::Hot(target, last),
))]
pub(crate) fn hot(target: u64, last: u64) -> Point {
    Point::Hot(target, last)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Point::Cold(through, last),
))]
pub(crate) fn cold(through: u64, last: u64) -> Point {
    Point::Cold(through, last)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == head(point),
))]
pub(crate) fn position(point: Point) -> u64 {
    match point {
        Point::Hot(target, _) => target,
        Point::Cold(through, _) => through,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == mask(point),
))]
pub(crate) fn last_masking(point: Point) -> u64 {
    match point {
        Point::Hot(_, last) => last,
        Point::Cold(_, last) => last,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == mirror(point),
))]
pub(crate) fn quorum(point: Point) -> (u64, u64) {
    (position(point), last_masking(point))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if committed { Some(cut) } else { None },
))]
pub(crate) fn committed_cut<T>(committed: bool, cut: T) -> Option<T> {
    if committed { Some(cut) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures reply matches Settled::Image(cut) ==> out == Ok(cut),
        reply is End ==> out == Err(Rejection::Ended),
        reply is Hot ==> out == Err(Rejection::StillHot),
))]
pub(crate) fn settled_cut<T>(reply: Settled<T>) -> Result<T, Rejection> {
    match reply {
        Settled::Image(cut) => Ok(cut),
        Settled::End => Err(Rejection::Ended),
        Settled::Hot => Err(Rejection::StillHot),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires inner matches Some(live) ==> call_requires(wrap, (live,)),
    ensures inner is None ==> out is None,
        inner matches Some(live) ==> out is Some && call_ensures(wrap, (live,), out->Some_0),
))]
pub(crate) fn upgrade_probe<T, P, F: FnOnce(T) -> P>(inner: Option<T>, wrap: F) -> Option<P> {
    match inner {
        Some(live) => Some(wrap(live)),
        None => None,
    }
}
