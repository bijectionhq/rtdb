//! What a removal scan keeps of the files that hold a closed unit, and by when it owes their rewrite.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The rewrite that one file owes.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Owing {
    pub(super) bytes: u64,
    /// The legal deadline of the erase in microseconds.
    pub(super) erase_by: i64,
    /// The time by which the rewrite is taken up.
    pub(super) rewrite: i64,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn least(one: i64, other: i64) -> i64 { if one <= other { one } else { other } }

/// One rewrite that settles both.
pub(super) open spec fn joined(one: Owing, other: Owing) -> Owing {
    Owing {
        bytes: if one.bytes >= other.bytes { one.bytes } else { other.bytes },
        erase_by: least(one.erase_by, other.erase_by),
        rewrite: least(one.rewrite, other.rewrite),
    }
}

/// The table was reconciled at a later version than that of the snapshot.
pub open spec fn later(at: Option<u64>, snapshot: u64) -> bool { at matches Some(at) && at > snapshot }

}

/// A known hit in a sorted batch needs another probe only across distinct deadlines.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> count < 2 || first == last,
        out matches Some(mid) ==> 0 < mid < count && mid == count / 2,
))]
pub(super) fn probe_split(count: usize, first: i64, last: i64) -> Option<usize> {
    if count < 2 || first == last { None } else { Some(count / 2) }
}

/// Discard the earlier half only when the filter excludes it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if admits_early { early } else { late },
))]
pub(super) fn admitted_half<T>(admits_early: bool, early: T, late: T) -> T {
    if admits_early { early } else { late }
}

/// An absent entry or a replacement must survive a stale scan.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_index == Some(true)))]
pub(super) fn forget_index(same_index: Option<bool>) -> bool {
    match same_index {
        Some(current) => current,
        None => false,
    }
}

/// The earlier of the deadline found so far and one more.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures held matches Some(held) ==> out == least(held, at), held is None ==> out == at,
))]
pub(super) fn earlier(held: Option<i64>, at: i64) -> i64 {
    match held {
        Some(held) if held <= at => held,
        _ => at,
    }
}

/// What a file owes once another part of the scan has found it too. No part relaxes the deadline that another one found.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures held matches Some(held) ==> out == joined(held, found), held is None ==> out == found,
))]
pub(super) fn owing(held: Option<Owing>, found: Owing) -> Owing {
    let Some(held) = held else { return found };
    Owing {
        bytes: if held.bytes >= found.bytes { held.bytes } else { found.bytes },
        erase_by: if held.erase_by <= found.erase_by { held.erase_by } else { found.erase_by },
        rewrite: if held.rewrite <= found.rewrite { held.rewrite } else { found.rewrite },
    }
}

/// Whether a file stands under the evidence that it was registered with. `same_filter` is none for a file that its exact set judges.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_evidence && same_length && same_filter != Some(false)))]
pub(super) fn is_current(same_evidence: bool, same_filter: Option<bool>, same_length: bool) -> bool {
    same_evidence && same_length && match same_filter {
        Some(same) => same,
        None => true,
    }
}

/// Whether evidence lets a file hold a unit. An answer that could not be read rules out nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> answer != Some(false)))]
pub(super) fn may_hold(answer: Option<bool>) -> bool {
    match answer {
        Some(holds) => holds,
        None => true,
    }
}

/// Whether the index of a table is ahead of the snapshot, which then judges its misses by itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> later(at, snapshot)))]
pub(super) fn is_ahead(at: Option<u64>, snapshot: u64) -> bool {
    match at {
        Some(at) => at > snapshot,
        None => false,
    }
}

/// Whether the index of a table outlives a scan: the catalog names the table, or a later catalog may.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> named || ahead))]
pub(super) fn keeps_table(named: bool, ahead: bool) -> bool {
    named || ahead
}

/// The bytes that a rewrite of a file reads. A file that does not say its length counts for none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures length matches Some(length) ==> out == length, length is None ==> out == 0,
))]
pub(super) fn bytes_of(length: Option<u64>) -> u64 {
    match length {
        Some(length) => length,
        None => 0,
    }
}
