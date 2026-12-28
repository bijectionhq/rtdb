//! At which times a read stands: its cut, the newest time that its head has seen, and the window of one scan.
//!
//! Times are microseconds. `verification/verus/w17_c03_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a read takes its times from.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Times {
    /// The transaction whose own writes it sees.
    Own(i64),
    /// The recorded times of its cut and its head.
    Recorded,
    /// The last transaction of a snapshot that has no log behind it.
    Snapshot(i64),
    /// Nothing was applied.
    Genesis,
}

/// The times of one scan window.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Window {
    Applied { cut: i64, seen: i64 },
    /// The empty window of a prefix without a time.
    Genesis,
    /// It does not start from the captured prefix.
    Refused,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn latest(one: i64, other: i64) -> i64 {
    if one >= other { one } else { other }
}

pub(crate) open spec fn earliest(one: i64, other: i64) -> i64 {
    if one <= other { one } else { other }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == latest(one, other)))]
fn later(one: i64, other: i64) -> i64 {
    if one < other { other } else { one }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == earliest(one, other)))]
fn earlier(one: i64, other: i64) -> i64 {
    if other < one { other } else { one }
}

/// The newest time that a read at `cut` has seen. It is never before the cut, also where the head tells an older one or none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= cut,
        seen matches Some(seen) ==> out == latest(seen, cut),
        seen is None ==> out == cut,
))]
pub(super) fn latest_seen(cut: i64, seen: Option<i64>) -> i64 {
    match seen {
        Some(seen) => later(seen, cut),
        None => cut,
    }
}

/// The cut of a snapshot whose last transaction is at `seen`. A cap can only lower it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= seen,
        cap matches Some(cap) ==> out == earliest(cap, seen),
        cap is None ==> out == seen,
))]
pub(super) fn capped_cut(cap: Option<i64>, seen: i64) -> i64 {
    match cap {
        Some(cap) => earlier(cap, seen),
        None => seen,
    }
}

/// A statement installs a new cap only when it strictly lowers a recorded time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (cap matches Some(limit) && recorded matches Some(time) && limit < time),
        out is Some ==> out == cap,
))]
pub(super) fn tighter_cap(cap: Option<i64>, recorded: Option<i64>) -> Option<i64> {
    match (cap, recorded) {
        (Some(limit), Some(time)) if limit < time => Some(limit),
        _ => None,
    }
}

/// Whether the log behind a read holds a record, at its cut or at its head.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> cut == 0 && head == 0))]
fn has_log(cut: u64, head: u64) -> bool {
    cut > 0 || head > 0
}

/// Where a read takes its times from. `own`: it sees writes of its own. `last` is the time of the snapshot's last transaction.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Times::Own(time) ==> own && last == Some(time),
        out matches Times::Snapshot(time) ==> last == Some(time) && cut == 0 && head == 0,
        out is Own <==> own && last is Some,
        out is Recorded <==> !(own && last is Some) && (cut > 0 || head > 0),
        out is Genesis <==> last is None && cut == 0 && head == 0,
))]
pub(super) fn times_from(own: bool, last: Option<i64>, cut: u64, head: u64) -> Times {
    match last {
        Some(time) => if own {
            Times::Own(time)
        } else if has_log(cut, head) {
            Times::Recorded
        } else {
            Times::Snapshot(time)
        },
        None => if has_log(cut, head) { Times::Recorded } else { Times::Genesis },
    }
}

/// The times of a scan window that ends before `end`. A prefix without a time has only the empty window.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Window::Applied { cut: at, seen: newest } ==> cut == Some(at) && seen == Some(newest),
        out is Applied <==> cut is Some && seen is Some,
        out is Genesis <==> cut is None && end == i64::MIN,
))]
pub(super) fn window_times(cut: Option<i64>, seen: Option<i64>, end: i64) -> Window {
    match (cut, seen) {
        (Some(cut), Some(seen)) => Window::Applied { cut, seen },
        (Some(_), None) => Window::Refused,
        (None, _) => if end == i64::MIN { Window::Genesis } else { Window::Refused },
    }
}
