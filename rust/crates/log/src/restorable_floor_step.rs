//! Read the logical floor, physical archive boundary and settled prefix from one annex.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) type Snapshot = ((u64, Option<i64>), Option<u64>, u64);

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn consistent(position: u64, archive: Option<u64>, settled: u64) -> bool {
    settled <= position && (position > 0 || archive is None)
}

pub open spec fn origin() -> (u64, Option<i64>) {
    (0u64, None)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == origin(),
))]
pub(crate) fn empty_floor() -> (u64, Option<i64>) {
    (0, None)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (origin(), 0u64),
))]
pub(crate) fn empty_history() -> ((u64, Option<i64>), u64) {
    (empty_floor(), 0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (position > 0 || archive is None),
))]
pub(crate) fn archive_allowed(position: u64, archive: Option<u64>) -> bool {
    position != 0 || archive.is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (settled <= position),
))]
pub(crate) fn prefix_allowed(position: u64, settled: u64) -> bool {
    settled <= position
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if consistent(position, archive, settled) {
        Some(((position, time), archive, settled))
    } else { None },
))]
pub(crate) fn snapshot(
    position: u64, time: Option<i64>, archive: Option<u64>, settled: u64,
) -> Option<Snapshot> {
    if archive_allowed(position, archive) && prefix_allowed(position, settled) {
        Some(((position, time), archive, settled))
    } else {
        None
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match decoded { Some(s) => Some(s.0), None => None },
))]
pub(crate) fn floor(decoded: Option<Snapshot>) -> Option<(u64, Option<i64>)> {
    match decoded { Some(s) => Some(s.0), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match decoded { Some(s) => Some(s.1), None => None },
))]
pub(crate) fn archive(decoded: Option<Snapshot>) -> Option<Option<u64>> {
    match decoded { Some(s) => Some(s.1), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match decoded { Some(s) => Some((s.0, s.2)), None => None },
))]
pub(crate) fn history(decoded: Option<Snapshot>) -> Option<((u64, Option<i64>), u64)> {
    match decoded { Some(s) => Some((s.0, s.2)), None => None }
}
