//! The frame of the observed versions, and the time of the cut that they were observed at.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Never truncate a longer reply or silently drop a missing observation at the zip.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> expected == observed,
))]
pub(super) fn same_count(expected: usize, observed: usize) -> bool {
    observed == expected
}

/// Bind the two complete slices before pairing their entries in either wire direction.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> entries@.len() == observations@.len(),
        out matches Some(pair) ==> pair.0@ == entries@ && pair.1@ == observations@,
))]
pub(super) fn exact_frame<'a, E, O>(entries: &'a [E], observations: &'a [O]) -> Option<(&'a [E], &'a [O])> {
    if same_count(entries.len(), observations.len()) {
        Some((entries, observations))
    } else {
        None
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum TimeProblem {
    DatedGenesis,
    UndatedCommit,
}

/// The empty database has no batch time to send.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if position == 0 { None::<i64> } else { Some(time) },
))]
pub(super) fn write_cut_time(position: u64, time: i64) -> Option<i64> {
    if position == 0 { None } else { Some(time) }
}

/// Only genesis supplies its own time. An explicit zero on a later cut is still a timestamp.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Err(TimeProblem::DatedGenesis) <==> (position == 0 && time is Some),
        out == Err(TimeProblem::UndatedCommit) <==> (position > 0 && time is None),
        out matches Ok(value) ==> (
            (position == 0 && time is None && value == 0)
            || (position > 0 && time == Some(value))
        ),
))]
pub(super) fn cut_time(position: u64, time: Option<i64>) -> Result<i64, TimeProblem> {
    match (position, time) {
        (0, None) => Ok(0),
        (0, Some(_)) => Err(TimeProblem::DatedGenesis),
        (_, Some(value)) => Ok(value),
        (_, None) => Err(TimeProblem::UndatedCommit),
    }
}
