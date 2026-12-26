//! Which text statistics updates a section admits, what they cover, and their mandatory wire fields.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A commit has a position above zero and a time before the end of time.
pub open spec fn committed(position: int, clock: int) -> bool { position > 0 && clock != i64::MAX }

pub open spec fn encoded_cut(version: u64, clock: i64) -> (Option<u64>, Option<i64>) { (Some(version), Some(clock)) }

pub open spec fn decoded_cut(version: Option<u64>, clock: Option<i64>) -> Option<(u64, i64)> {
    if version is Some && clock is Some { Some((version->0, clock->0)) } else { None }
}

/// No SQL updates are written as no bytes, and never as an empty map.
pub open spec fn one_form(bytes: int, entries: int) -> bool { bytes == 0 <==> entries == 0 }

}

/// Whether updates can belong to a commit at this position and time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> committed(position as int, clock as int)))]
pub(crate) fn admits_cut(position: u64, clock: i64) -> bool {
    position > 0 && clock < i64::MAX
}

/// Whether a section has updates of either kind.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> projections + sql > 0))]
pub(crate) fn has_evidence(projections: usize, sql: usize) -> bool {
    projections > 0 || sql > 0
}

/// Whether a map of updates names anything.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count > 0))]
pub(crate) fn has_entries(count: usize) -> bool {
    count > 0
}

/// Whether an update goes on from its seed. `None` stands for an update without one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> seed != Some(false)))]
pub(crate) fn follows_seed(seed: Option<bool>) -> bool {
    match seed { Some(goes_on) => goes_on, None => true }
}

/// Whether a place is covered. `None` stands for a section that is not named.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> named == Some(true)))]
pub(crate) fn covers_place(named: Option<bool>) -> bool {
    match named { Some(holds) => holds, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == encoded_cut(version, clock)))]
pub(crate) fn wire_cut(version: u64, clock: i64) -> (Option<u64>, Option<i64>) {
    (Some(version), Some(clock))
}

/// The position and the time of a frame. `None` where it lacks one of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == decoded_cut(version, clock)))]
pub(crate) fn stated_cut(version: Option<u64>, clock: Option<i64>) -> Option<(u64, i64)> {
    match (version, clock) {
        (Some(version), Some(clock)) => Some((version, clock)),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> stated == Some(revision)))]
pub(crate) fn accepts_revision(stated: Option<u32>, revision: u32) -> bool {
    match stated { Some(stated) => stated == revision, None => false }
}

/// Whether SQL updates that were read from this many bytes have the one form that is written.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> one_form(bytes as int, entries as int)))]
pub(crate) fn accepts_sql(bytes: usize, entries: usize) -> bool {
    (bytes == 0) == (entries == 0)
}
