//! When one event is judged by its cohort, and what a merge says of it.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// An erase that was met before covers an event that has no answer.
pub open spec fn told(erase: bool, answer: Option<Option<i64>>) -> (bool, bool, Option<i64>) {
    match answer {
        None => (true, erase, None),
        Some(until) => (false, erase, until),
    }
}

pub open spec fn marked(erase: bool, cohort_erases: Option<bool>) -> bool {
    erase || cohort_erases == Some(true)
}
}

/// Whether the cohort has to be asked: an erase is a marker by itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !marked(erase, None),
))]
pub(crate) fn asks_cohort(erase: bool) -> bool {
    !erase
}

/// Whether the event stays with the current rows, as an erase or beside one of its time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> marked(erase, cohort_erases),
))]
pub(crate) fn marker(erase: bool, cohort_erases: Option<bool>) -> bool {
    match cohort_erases {
        Some(erases) => erase || erases,
        None => erase,
    }
}

/// The time at which file precedence, not time, may choose the event.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> positioned,
        out matches Some(time) ==> time == at,
))]
pub(crate) fn tied_time(positioned: bool, at: i64) -> Option<i64> {
    if positioned { Some(at) } else { None }
}

/// Whether the event is behind, whether it erases and until when it can be current.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == told(erase, answer),
))]
pub(crate) fn merged(erase: bool, answer: Option<Option<i64>>) -> (bool, bool, Option<i64>) {
    match answer {
        None => (true, erase, None),
        Some(until) => (false, erase, until),
    }
}

/// Whether an event carries the last time there is.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> at < i64::MAX,
))]
pub(crate) fn at_last_time(at: i64) -> bool {
    at == i64::MAX
}
