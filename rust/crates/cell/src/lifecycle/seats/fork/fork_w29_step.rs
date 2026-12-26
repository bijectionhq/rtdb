//! What the seal, the time and the order of a fork cut have to agree on.
//!
//! `verification/verus/w29_c17_steps` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A sum of milliseconds, held within the clock's range.
pub open spec fn clamped(sum: int) -> int {
    if sum > i64::MAX { i64::MAX as int } else if sum < i64::MIN { i64::MIN as int } else { sum }
}

/// The first time that is told.
pub open spec fn first(one: Option<i64>, other: Option<i64>) -> Option<i64> { if one is Some { one } else { other } }

}

/// The time that a discard order has to name: that of the filter, else that of the exact cut, else the recorded one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == first(filtered, first(exact, recorded)),
))]
pub(super) fn discard_cut_time(filtered: Option<i64>, exact: Option<i64>, recorded: Option<i64>) -> Option<i64> {
    match (filtered, exact) {
        (Some(time), _) => Some(time),
        (None, Some(time)) => Some(time),
        (None, None) => recorded,
    }
}

/// Whether the parent keeps the time that a fork names for its cut. An unknown time agrees only with none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> kept == asked,
))]
pub(super) fn cut_time_agrees(kept: Option<i64>, asked: Option<i64>) -> bool {
    match (kept, asked) {
        (Some(kept), Some(asked)) => kept == asked,
        (None, None) => true,
        _ => false,
    }
}

/// Whether a signed birth is the one that a discard order names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (same_database && same_feed && same_parent && same_version && same_time),
))]
pub(super) fn signed_birth_matches(same_database: bool, same_feed: bool, same_parent: bool, same_version: bool, same_time: bool) -> bool {
    same_database && same_feed && same_parent && same_version && same_time
}

/// Whether a cut is that of a database without a commit, which has no time and no seal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> version == 0,
))]
pub(super) fn cut_is_empty(version: u64) -> bool {
    version == 0
}

/// When a staging attempt expires on the clock of the keepers.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out as int == clamped(hi_ms as int + bound_ms as int),
))]
pub(super) fn staging_deadline_ms(hi_ms: i64, bound_ms: i64) -> i64 {
    if bound_ms >= 0 {
        if hi_ms > i64::MAX - bound_ms { i64::MAX } else { hi_ms + bound_ms }
    } else if hi_ms < i64::MIN - bound_ms {
        i64::MIN
    } else {
        hi_ms + bound_ms
    }
}

/// Whether a staged image keeps the window that was asked for. `same` is `None` where the fork keeps that of its parent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> same != Some(false),
))]
pub(super) fn window_is_kept(same: Option<bool>) -> bool {
    match same {
        Some(same) => same,
        None => true,
    }
}

/// Whether a kept seal proves the cut. `holds` is `None` for a writer that sealed nothing, whose record proves none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> holds == Some(true),
))]
pub(super) fn seal_proves_cut(holds: Option<bool>) -> bool {
    match holds {
        Some(holds) => holds,
        None => false,
    }
}

/// Whether the filter of a staged image is of this child, at the cut and time that were asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (same_child && same_position && same_time),
))]
pub(super) fn filter_names_cut(same_child: bool, same_position: bool, same_time: bool) -> bool {
    same_position && same_child && same_time
}
