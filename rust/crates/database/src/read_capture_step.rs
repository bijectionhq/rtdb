//! Pure Verus-verified read-capture admission, residency, floor, and feed-hold decisions
//! for `database/src/read_capture.rs`.
//!
//! `verification/verus/w10_admr_steps` mounts this file and `rust/crates/database` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Action taken after evaluating a read selector's floor against the opened cut.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FloorAction {
    Allow,
    ReturnUndone,
    ReturnBasisAhead,
    ReturnBeforeFloor,
}

/// Whether loading `loading` additional tables stays within the unknown-residency `budget`.
#[cfg_attr(verus_keep_ghost, verus_spec(within =>
    ensures
        within == (loading <= budget),
))]
pub fn residency_within_budget(loading: usize, budget: usize) -> bool {
    loading <= budget
}

/// Whether a history pin started strictly before `limit_time`.
#[cfg_attr(verus_keep_ghost, verus_spec(before =>
    ensures
        before == (pin_time < limit_time),
))]
pub fn pin_precedes_time(pin_time: i64, limit_time: i64) -> bool {
    pin_time < limit_time
}

/// Whether a history pin sits at or above the database's retained history floor.
#[cfg_attr(verus_keep_ghost, verus_spec(above =>
    ensures
        above == (pin_time >= floor_time),
))]
pub fn pin_above_floor(pin_time: i64, floor_time: i64) -> bool {
    pin_time >= floor_time
}

/// Whether an erasure mask digest check admits the analytical query.
#[cfg_attr(verus_keep_ghost, verus_spec(admitted =>
    ensures
        admitted == (has_actual && digests_equal),
))]
pub fn erasure_digest_matches(has_actual: bool, digests_equal: bool) -> bool {
    has_actual && digests_equal
}

/// Whether a candidate named hold matches the reader's bound hold (always true if unbound).
#[cfg_attr(verus_keep_ghost, verus_spec(same =>
    ensures
        same == (!has_bound || matches_bound),
))]
pub fn feed_hold_same_bound(has_bound: bool, matches_bound: bool) -> bool {
    !has_bound || matches_bound
}

/// Whether `CapturedHead::telling` must reload erased rows left in the ledger for requested tables.
#[cfg_attr(verus_keep_ghost, verus_spec(reload =>
    ensures
        reload == (left_count > 0),
))]
pub fn needs_left_rows_reload(left_count: usize) -> bool {
    left_count > 0
}

/// Whether `HeadAt::resident` must load unresident tables before returning.
#[cfg_attr(verus_keep_ghost, verus_spec(load =>
    ensures
        load == (unresident_count > 0),
))]
pub fn needs_residency_load(unresident_count: usize) -> bool {
    unresident_count > 0
}

/// Maps mutually exclusive `FloorHeld` outcomes to the read-capture floor action.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    requires
        !((held && undone) || (held && head_behind) || (undone && head_behind)),
    ensures
        action is Allow <==> held,
        action is ReturnUndone <==> undone,
        action is ReturnBasisAhead <==> head_behind,
        action is ReturnBeforeFloor <==> (!held && !undone && !head_behind),
))]
pub fn floor_check_action(held: bool, undone: bool, head_behind: bool) -> FloorAction {
    if held {
        FloorAction::Allow
    } else if undone {
        FloorAction::ReturnUndone
    } else if head_behind {
        FloorAction::ReturnBasisAhead
    } else {
        FloorAction::ReturnBeforeFloor
    }
}
