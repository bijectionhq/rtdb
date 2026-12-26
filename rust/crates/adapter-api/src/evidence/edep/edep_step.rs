//! Which log a custody observation can name, and how far a consumer must wait.
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Opening {
    SingleLog,
    CriticalPlaced,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is CriticalPlaced <==> placed,
))]
pub(super) fn opening_of(placed: bool) -> Opening {
    if placed { Opening::CriticalPlaced } else { Opening::SingleLog }
}

/// The wire has no observation for a placed log.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> opening is SingleLog,
))]
pub(super) fn has_wire_form(opening: Opening) -> bool {
    match opening {
        Opening::SingleLog => true,
        Opening::CriticalPlaced => false,
    }
}

/// A missing expectation leaves the opening to the evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (expected is None || expected == Some(Opening::SingleLog)),
))]
pub(super) fn opened(expected: Option<Opening>) -> bool {
    match expected {
        None => true,
        Some(opening) => has_wire_form(opening),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        version is None ==> out is None,
        version matches Some(v) ==> out == Some((Opening::SingleLog, v)),
))]
pub(super) fn seen(version: Option<u64>) -> Option<(Opening, u64)> {
    match version {
        None => None,
        Some(v) => Some((Opening::SingleLog, v)),
    }
}

/// Refusals may predate any read. Only an explicit observation needs opening.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if present { Some(0u64) } else { None }),
))]
pub(super) fn refusal_cut(present: bool) -> Option<u64> {
    if present { Some(0) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count > 0 && all_family),
))]
pub(super) fn spans_databases(count: usize, all_family: bool) -> bool {
    count != 0 && all_family
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct DifferentLogs;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= x, out >= y, out == x || out == y,
))]
fn later(x: u64, y: u64) -> u64 {
    if x < y { y } else { x }
}

/// Wait for the higher of the two versions only after both observations opened on the same log.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match (page, progress) {
        (None, _) => Ok(progress),
        (_, None) => Ok(page),
        (Some((a, x)), Some((b, y))) =>
            if a != b { Err(DifferentLogs) } else { Ok(Some((a, if x >= y { x } else { y }))) },
    },
))]
pub(super) fn newest(
    page: Option<(Opening, u64)>, progress: Option<(Opening, u64)>,
) -> Result<Option<(Opening, u64)>, DifferentLogs> {
    match (page, progress) {
        (None, other) | (other, None) => Ok(other),
        (Some((a, x)), Some((b, y))) => match (a, b) {
            (Opening::SingleLog, Opening::SingleLog) | (Opening::CriticalPlaced, Opening::CriticalPlaced) =>
                Ok(Some((a, later(x, y)))),
            (Opening::SingleLog, Opening::CriticalPlaced) | (Opening::CriticalPlaced, Opening::SingleLog) =>
                Err(DifferentLogs),
        },
    }
}
