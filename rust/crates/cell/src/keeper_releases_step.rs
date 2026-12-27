//! Bounded round-robin keeper release and settlement accounting.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn remaining(rows: int, settled: int) -> int {
    if rows > settled { rows - settled } else { 0 }
}
}

/// Pages can be short and repeat names during a traversal. This diagnostic
/// counts unsuccessful attempts, saturating even on a changing listing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if prior + page <= usize::MAX { prior + page } else { usize::MAX as int },
))]
pub(super) fn cycle_total(prior: usize, page: usize) -> usize {
    if page > usize::MAX - prior { usize::MAX } else { prior + page }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if outcome == Some(true) { 1usize } else { 0usize },
))]
pub(super) fn credit(outcome: Option<bool>) -> usize {
    match outcome {
        Some(true) => 1,
        Some(false) | None => 0,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires total + one <= usize::MAX,
    ensures out == total + one,
))]
pub(super) fn accumulate(total: usize, one: usize) -> usize {
    total + one
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        None => rows <= settled,
        Some(n) => n > 0 && n == remaining(rows as int, settled as int),
    },
))]
pub(super) fn outstanding(rows: usize, settled: usize) -> Option<usize> {
    if rows > settled { Some(rows - settled) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> live == Some(false),
))]
pub(super) fn inspect_ledger(live: Option<bool>) -> bool {
    matches!(live, Some(false))
}
