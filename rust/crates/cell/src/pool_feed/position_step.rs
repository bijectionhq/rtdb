//! The end tag of a stored cursor, the clock spread, the first seal of a segment and the bounds of a time scan.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where the first seal that a watch hears of stands against the start of its segment.
pub(crate) enum FirstSeal {
    /// It continues the start.
    Follows,
    /// Seals between the start and this one are still to be read.
    Gap,
    /// It names a start that the segment does not have.
    Conflicts,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn tagged(present: bool) -> u8 { if present { 1 } else { 0 } }

pub open spec fn told(tag: u8) -> Option<bool> {
    if tag == 0 { Some(false) } else if tag == 1 { Some(true) } else { None }
}

pub open spec fn spread(behind: u64, ahead: u64) -> int {
    if behind + ahead <= i64::MAX { behind + ahead } else { i64::MAX as int }
}

pub open spec fn floor_of(before: u64, start: u64) -> u64 { if before < start { start } else { before } }

pub open spec fn whole(before: u64, floor: u64) -> bool { before == floor }
}

/// The byte that says whether an interval has an end key after it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == tagged(present)))]
pub(crate) fn end_tag(present: bool) -> u8 {
    if present { 1 } else { 0 }
}

/// Whether an end key follows the tag. `None` for a byte that no writer writes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == told(tag)))]
pub(crate) fn end_follows(tag: u8) -> Option<bool> {
    if tag == 0 {
        Some(false)
    } else if tag == 1 {
        Some(true)
    } else {
        None
    }
}

/// How far apart two clocks of the fleet can read, at most `i64::MAX`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == spread(behind, ahead)))]
pub(crate) fn spread_us(behind: u64, ahead: u64) -> i64 {
    let most = i64::MAX as u64;
    if behind <= most && ahead <= most - behind { (behind + ahead) as i64 } else { i64::MAX }
}

/// Judges a seal by the batch before it, where the watch holds no seal of the segment yet.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Follows <==> (previous == start && same_chain),
    out is Gap <==> start < previous,
    out is Conflicts <==> (previous < start || (previous == start && !same_chain)),
))]
pub(crate) fn first_seal(previous: u64, start: u64, same_chain: bool) -> FirstSeal {
    if start < previous {
        FirstSeal::Gap
    } else if previous == start && same_chain {
        FirstSeal::Follows
    } else {
        FirstSeal::Conflicts
    }
}

/// Whether a head reports row deadlines that fired since the head before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (fired && !same_root)))]
pub(crate) fn fires_rows(fired: bool, same_root: bool) -> bool {
    fired && !same_root
}

/// Whether a page tells more of its completeness than the one delivered last.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!same && given)))]
pub(crate) fn advances_horizon(same: bool, given: bool) -> bool {
    !same && given
}

/// The position after which a scan for a batch time reads: no segment holds a record before its start.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == floor_of(before, start)))]
pub(crate) fn scan_floor(before: u64, start: u64) -> u64 {
    if before < start { start } else { before }
}

/// Whether a scan down to `floor` read everything after `before`, so that finding no batch means there is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> whole(before, floor)))]
pub(crate) fn read_whole_span(before: u64, floor: u64) -> bool {
    before == floor
}

/// Whether the answer to a read of one record holds that record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (from == asked && records > 0)))]
pub(crate) fn holds_record(from: u64, asked: u64, records: usize) -> bool {
    from == asked && records > 0
}

/// Whether the database still writes the segment that a seal is of.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!lost && hot_here)))]
pub(crate) fn still_writes(lost: bool, hot_here: bool) -> bool {
    !lost && hot_here
}
