//! What an erase leaves of a row's versions, and how much room the evidence of a masked row takes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What one stored version does to the versions of its row that an erase could still take.
#[derive(Clone, Copy)]
pub(crate) enum Fate {
    /// It erased the row, so no version before it counts.
    Clears,
    /// It belongs to an earlier table of the name, or it is a removal of its own.
    Hidden,
    Counts,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn fate(erase: bool, left_out: bool, at: u64, shown_from: u64) -> Fate {
    if erase { Fate::Clears } else if left_out || at < shown_from { Fate::Hidden } else { Fate::Counts }
}

pub(crate) open spec fn capped(bytes: int) -> int {
    if bytes > usize::MAX { usize::MAX as int } else { bytes }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fate(erase, left_out, at, shown_from),
))]
pub(crate) fn version_fate(erase: bool, left_out: bool, at: u64, shown_from: u64) -> Fate {
    if erase {
        Fate::Clears
    } else if left_out || at < shown_from {
        Fate::Hidden
    } else {
        Fate::Counts
    }
}

/// The time from which an erase takes a version, where `named` is the time that a mask names it at.
/// A redacted version that no mask names any more was taken before every arm that still stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if removal { None } else if named is None && redacted { Some(i64::MIN) } else { named },
))]
pub(crate) fn taken_at(removal: bool, redacted: bool, named: Option<i64>) -> Option<i64> {
    if removal {
        return None;
    }
    match named {
        Some(time) => Some(time),
        None => if redacted { Some(i64::MIN) } else { None },
    }
}

/// Whether two names, each a system time, a transaction version and an ordinal, are of one version.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> held == named,
))]
pub(crate) fn same_version(held: (i64, u64, u64), named: (i64, u64, u64)) -> bool {
    held.0 == named.0 && held.1 == named.1 && held.2 == named.2
}

/// Whether a total keeps the count of a row that ended.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!on_erase && !on_expiry),
))]
pub(crate) fn keeps_count(on_erase: bool, on_expiry: bool) -> bool {
    on_erase || on_expiry
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> spent < room,
))]
pub(crate) fn has_room(spent: u64, room: u64) -> bool {
    spent < room
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= spent, out == if spent + bytes > u64::MAX { u64::MAX as int } else { spent + bytes },
))]
pub(crate) fn spent_after(spent: u64, bytes: u64) -> u64 {
    if bytes > u64::MAX - spent { u64::MAX } else { spent + bytes }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(left + right),
))]
fn sum(left: usize, right: usize) -> usize {
    if right > usize::MAX - left { usize::MAX } else { left + right }
}

/// The bytes of the evidence so far and of one more group: its fixed part, its key and 18 bytes for each sum.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(bytes + 48 + key + 18 * sums),
))]
pub(crate) fn group_bytes(bytes: usize, key: usize, sums: usize) -> usize {
    let sums = if sums > usize::MAX / 18 { usize::MAX } else { sums * 18 };
    sum(sum(bytes, 48), sum(key, sums))
}

/// The bytes of one row's evidence: its fixed part, its names, 34 bytes for each projection, and its groups.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(96 + schema + table + place + 34 * projections + groups),
))]
pub(crate) fn row_bytes(schema: usize, table: usize, place: usize, projections: usize, groups: usize) -> usize {
    let projections = if projections > usize::MAX / 34 { usize::MAX } else { projections * 34 };
    sum(sum(sum(96, schema), sum(table, place)), sum(projections, groups))
}
