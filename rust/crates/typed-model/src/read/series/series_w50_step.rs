//! Which starts a series probe must visit and which visible samples need a row.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn done_with_cover(replay: bool, more: bool) -> bool { replay || more }

pub open spec fn can_resume(point: bool, streaming: bool) -> bool { !point && !streaming }

pub open spec fn needs_row(deliver: bool, point: bool, recorded: bool) -> bool { deliver || (point && recorded) }
}

/// The checked support excludes its upper endpoint. A seek includes both bounds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires from < to,
    ensures out.0 == from, out.1 == to - 1, out.0 <= out.1, !out.2,
))]
pub(super) fn support_probe(from: i64, to: i64) -> (i64, i64, bool) {
    (from, to - 1, false)
}

/// A range cover supplies the entire witness. Only unfinished delivery can still need the rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == done_with_cover(replay, more),
))]
pub(super) fn covered(replay: bool, more: bool) -> bool {
    replay || more
}

/// A point needs its winner, and a streaming witness needs its entire range.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == can_resume(point, streaming),
))]
pub(super) fn seek_cursor(point: bool, streaming: bool) -> bool {
    !point && !streaming
}

/// A recorded point hashes its winning row even outside the delivered page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == needs_row(deliver, point, recorded),
))]
pub(super) fn materialize(deliver: bool, point: bool, recorded: bool) -> bool {
    deliver || (point && recorded)
}
