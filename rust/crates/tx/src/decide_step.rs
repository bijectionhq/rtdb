//! Request read plans, history bounds and progress across decision rounds.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub enum Source<W, R, C> {
    Write(W), Publication, Resolution, HeldCopies, Router(R), Calibration(C),
}

pub enum First<W, R, C> { Write(W), Router(R), Calibration(C), Empty }

pub enum Dispatch<W> {
    Publication,
    Transaction(Option<W>),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Publication) <==> (source is Publication),
        out matches Dispatch::Transaction(write) ==> write == bounded(source),
))]
pub(super) fn dispatch_route<W, R, C>(source: Source<W, R, C>) -> Dispatch<W> {
    match source {
        Source::Publication => Dispatch::Publication,
        Source::Write(write) => Dispatch::Transaction(Some(write)),
        Source::Resolution | Source::HeldCopies | Source::Router(_) | Source::Calibration(_) => Dispatch::Transaction(None),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match asking { Some(view) => view, None => head },
))]
pub(super) fn dispatch_head<'a, H>(asking: Option<&'a H>, head: &'a H) -> &'a H {
    match asking {
        Some(view) => view,
        None => head,
    }
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn plan<W, R, C>(source: Source<W, R, C>) -> First<W, R, C> {
    match source {
        Source::Write(w) => First::Write(w),
        Source::Router(r) => First::Router(r),
        Source::Calibration(c) => First::Calibration(c),
        Source::Publication | Source::Resolution | Source::HeldCopies => First::Empty,
    }
}

pub open spec fn bounded<W, R, C>(source: Source<W, R, C>) -> Option<W> {
    match source {
        Source::Write(w) => Some(w),
        Source::Router(_) | Source::Calibration(_) | Source::Publication
            | Source::Resolution | Source::HeldCopies => None,
    }
}

pub open spec fn advances(count: usize, awaits: bool) -> bool {
    count > 0 || awaits
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == plan(source),
))]
pub(super) fn first_reads<W, R, C>(source: Source<W, R, C>) -> First<W, R, C> {
    match source {
        Source::Write(write) => First::Write(write),
        Source::Publication | Source::Resolution | Source::HeldCopies => First::Empty,
        Source::Router(router) => First::Router(router),
        Source::Calibration(calibration) => First::Calibration(calibration),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bounded(source),
))]
pub(super) fn bounded_write<W, R, C>(source: Source<W, R, C>) -> Option<W> {
    match source {
        Source::Write(write) => Some(write),
        Source::Publication | Source::Resolution | Source::HeldCopies
            | Source::Router(_) | Source::Calibration(_) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if deferred { None } else { Some(write) },
))]
pub(super) fn prefetch_write<W>(write: W, deferred: bool) -> Option<W> {
    if !deferred { Some(write) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match bound { Some(at) => at, None => earliest },
))]
pub(super) fn valid_from(bound: Option<i64>, earliest: i64) -> i64 {
    match bound {
        Some(time) => time,
        None => earliest,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count > 0),
))]
pub(super) fn has_reads(count: usize) -> bool {
    count != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> advances(count, awaits),
))]
pub(super) fn progress(count: usize, awaits: bool) -> bool {
    has_reads(count) || awaits
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if advances(count, awaits) { Some(keys) } else { None },
))]
pub(super) fn next_round<T>(keys: T, count: usize, awaits: bool) -> Option<T> {
    if progress(count, awaits) { Some(keys) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == lower, out.1 == upper,
))]
pub(super) fn witness<T>(lower: Option<T>, upper: Option<T>) -> (Option<T>, Option<T>) {
    (lower, upper)
}
