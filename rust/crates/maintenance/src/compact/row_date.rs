//! The date a merge gives a row, and the file it goes to by that date.
//!
//! A read skips a historical file whose date it passed, so the date must not precede the last time a row in the file can
//! be current (Lean `RTDB.Read.DatedFile.Bounds`). [`of`] starts from the last end over the row's cells
//! (`fold-core` `event_step::recency`) and only raises it. [`place`] gives a row to a dated file only when the file's own
//! date passes the row's.
//!
//! `verification/verus/compaction_step` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// What bounds the date of a row that stays: the last end over its cells, and the version's own system time when it
/// needs one output with the events of its cohort.
pub open spec fn passes(date: i64, last_end: i64, cohort: Option<i64>) -> bool {
    last_end <= date && (cohort matches Some(system_from) ==> system_from <= date)
}

}

/// The date of a row, or `None` for one that no readable time needs. A marker is always current. `last_end` bounds each
/// of the row's cells, `closed` says that each of them ended below the horizon, and `cohort` is the system time of a
/// version whose operation order a later merge still resolves.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> (closed && !marker),
        marker ==> out == Some(i64::MAX),
        out matches Some(date) ==> passes(date, last_end, cohort),
))]
pub fn of(marker: bool, closed: bool, last_end: i64, cohort: Option<i64>) -> Option<i64> {
    if marker { return Some(i64::MAX); }
    if closed { return None; }
    match cohort {
        Some(system_from) if system_from > last_end => Some(system_from),
        _ => Some(last_end),
    }
}

/// Where a row dated `date` goes.
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Copy, Debug, PartialEq, Eq))]
pub enum Place {
    /// The undated file, which every read opens.
    Current,
    /// The file dated by the partition's end.
    Dated,
    /// The partition's end precedes the row's date. No file may take the row under it.
    Short,
}

/// `end` is the end of the partition chosen for `date`, or `None` when no file key can write it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Current <==> (date == i64::MAX || end is None),
        out is Dated ==> (end matches Some(end) && date <= end),
))]
pub fn place(date: i64, end: Option<i64>) -> Place {
    if date == i64::MAX { return Place::Current; }
    match end {
        None => Place::Current,
        Some(end) => if date <= end { Place::Dated } else { Place::Short },
    }
}
