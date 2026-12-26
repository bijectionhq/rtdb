//! Pool feed sampling, sweep clock bounds and eligibility of individual head reads.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn bounded(time: int) -> int {
    if time < i64::MIN { i64::MIN as int }
    else if time > i64::MAX { i64::MAX as int }
    else { time }
}

pub open spec fn before(bound: int) -> int {
    bounded(bound - 1)
}

pub open spec fn sample(empty: Option<bool>) -> bool {
    empty != Some(false)
}

pub open spec fn keep_sample(empty: bool) -> bool {
    empty == false
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bounded(now - spread),
))]
pub(super) fn earliest_clock(now: i64, spread: i64) -> i64 {
    let time = now as i128 - spread as i128;
    if time < i64::MIN as i128 { i64::MIN }
    else if time > i64::MAX as i128 { i64::MAX }
    else { time as i64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == before(bounded(now - spread)),
))]
pub(super) fn sweep_cut(now: i64, spread: i64) -> i64 {
    let bound = earliest_clock(now, spread);
    if bound == i64::MIN { bound } else { bound - 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == sample(empty),
))]
pub(super) fn sample_tail(empty: Option<bool>) -> bool {
    match empty {
        None => true,
        Some(is_empty) => is_empty,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == keep_sample(empty),
))]
pub(super) fn retain_sample(empty: bool) -> bool {
    !empty
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (cursors == 0),
))]
pub(super) fn empty_sweep(cursors: usize) -> bool {
    cursors == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (requested > 0),
))]
pub(super) fn read_immediately(requested: usize) -> bool {
    requested != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (ended != Some(true)),
))]
// lean-link: watch_opening = RTDB.Read.WatchOpening.canAdvance
pub(super) fn can_advance(ended: Option<bool>) -> bool {
    match ended {
        Some(terminal) => !terminal,
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (admitted == Some(false)),
))]
// lean-link: watch_opening = RTDB.Read.WatchOpening.needsProof
pub(super) fn needs_proof(admitted: Option<bool>) -> bool {
    match admitted {
        Some(known) => !known,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (absent && requested),
))]
// lean-link: watch_opening = RTDB.Read.WatchOpening.reportMissing
pub(super) fn report_missing(absent: bool, requested: bool) -> bool {
    absent && requested
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (databases > 0),
))]
pub(super) fn send_changes(databases: usize) -> bool {
    databases > 0
}

/// A subscription continues only after a page. An unexplained close is a refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match received {
        Some(Ok(page)) => out == (Ok::<T, E>(page), Some(live)),
        Some(Err(reason)) => out == (Err::<T, E>(reason), None::<S>),
        None => out == (Err::<T, E>(closed), None::<S>),
    },
))]
pub(super) fn receive<T, E, S>(received: Option<Result<T, E>>, live: S, closed: E) -> (Result<T, E>, Option<S>) {
    match received {
        Some(Ok(page)) => (Ok(page), Some(live)),
        Some(Err(reason)) => (Err(reason), None),
        None => (Err(closed), None),
    }
}
