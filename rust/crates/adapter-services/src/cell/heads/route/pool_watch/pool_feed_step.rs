//! Sweep clock bounds and eligibility of individual head reads.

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
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bounded(now - spread),
))]
pub(super) fn earliest_clock(now: i64, spread: u64) -> i64 {
    let time = now as i128 - spread as i128;
    if time < i64::MIN as i128 { i64::MIN }
    else if time > i64::MAX as i128 { i64::MAX }
    else { time as i64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == before(bounded(now - spread)),
))]
pub(super) fn sweep_cut(now: i64, spread: u64) -> i64 {
    let bound = earliest_clock(now, spread);
    if bound == i64::MIN { bound } else { bound - 1 }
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

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum FirstRead<T> {
    Open(T),
    Missing,
    Retry,
}

/// A read failure says nothing about coverage. An absence is news only once, until a head reopens the id.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match read {
        Ok(Some(head)) => FirstRead::Open(head),
        Ok(None) => if told { FirstRead::Retry } else { FirstRead::Missing },
        Err(_) => FirstRead::Retry,
    },
))]
pub(super) fn first_read<T, E>(read: Result<Option<T>, E>, told: bool) -> FirstRead<T> {
    match read {
        Ok(Some(head)) => FirstRead::Open(head),
        Ok(None) if !told => FirstRead::Missing,
        Ok(None) | Err(_) => FirstRead::Retry,
    }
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

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_missing_id_is_told_once_and_a_failure_can_never_report_it() {
    use FirstRead::*;
    assert_eq!(first_read::<u8, ()>(Ok(None), false), Missing);
    assert_eq!(first_read::<u8, ()>(Ok(None), true), Retry);
    for told in [false, true] {
        assert_eq!(first_read::<u8, _>(Err(()), told), Retry);
        assert_eq!(first_read::<_, ()>(Ok(Some(7)), told), Open(7));
    }
}

/// An unread head is not evidence that a requested id was absent.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> requested && *read == Ok::<Option<T>, E>(None),
))]
pub(super) fn missing_followed<T, E>(read: &Result<Option<T>, E>, requested: bool) -> bool {
    report_missing(matches!(read, Ok(None)), requested)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if followed { None } else { Some(database) },
))]
pub(super) fn unopened_request<T>(database: T, followed: bool) -> Option<T> {
    if followed { None } else { Some(database) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn missing_requires_a_successful_lookup_of_a_requested_id() {
    assert!(!missing_followed::<u8, _>(&Err(()), true));
    assert!(missing_followed::<u8, ()>(&Ok(None), true));
    assert!(!missing_followed::<u8, ()>(&Ok(None), false));
    assert_eq!(unopened_request(7, true), None);
}
