#![allow(unexpected_cfgs)]

//! When a read may skip a historical file by its date.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The first coordinate at which no part of a version is current any more: its valid time ends at `valid_to`, or a
/// later version closes it at `closed`.
// lean-link: dated_file = RTDB.Read.DatedFile.Cell.lastEnd
pub open spec fn last_end(valid_to: i64, closed: i64) -> i64 {
    if valid_to < closed { valid_to } else { closed }
}

// lean-link: dated_file = RTDB.Read.DatedFile.MayHold
pub open spec fn holds(end: Option<i64>, floor: i64) -> bool {
    match end {
        Some(end) => floor < end,
        None => true,
    }
}

/// A file whose date passes each of its versions is read whenever one of them can answer.
pub proof fn a_current_version_is_never_skipped(end: Option<i64>, floor: i64, valid_to: i64, closed: i64, valid: i64, system: i64)
    requires
        end matches Some(end) ==> last_end(valid_to, closed) <= end,
        floor <= valid < valid_to,
        floor <= system < closed,
    ensures holds(end, floor),
{
}

}

/// Whether a file dated `end` may hold a version current at a valid and a system time both at or after `floor`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == holds(end, floor)))]
pub(crate) fn may_hold(end: Option<i64>, floor: i64) -> bool {
    match end {
        Some(end) => floor < end,
        None => true,
    }
}

/// The instant the date of a file names, from the days since the epoch that the file's key spells. A date past the last
/// timestamp bounds nothing, as no date does.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(end) ==> days is Some && end == days->0 * 86_400_000_000,
    out is None ==> days is None || days->0 * 86_400_000_000 > i64::MAX || days->0 * 86_400_000_000 < i64::MIN,
))]
pub(crate) fn date_end(days: Option<i64>) -> Option<i64> {
    match days {
        Some(days) => {
            let micros = days as i128 * 86_400_000_000;
            if i64::MIN as i128 <= micros && micros <= i64::MAX as i128 { Some(micros as i64) } else { None }
        }
        None => None,
    }
}
