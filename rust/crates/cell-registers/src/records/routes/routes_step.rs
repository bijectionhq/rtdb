//! Pure route guard, pool retirement, journal page bounds, and move recovery decisions
//! for `cell-registers/src/records/routes.rs`.
//!
//! `verification/verus/w8_acs_steps` mounts this file and `rust/crates/cell-registers` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RetirePoolAction {
    AlreadyClosed,
    RefuseNotEmpty,
    StartDrain,
    ClosePool,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ForgetRouteAction {
    Vacate,
    Conflict,
    Done,
}

/// Whether a `PreparedFork` move guard authorizes the current route slot for Adopt or MarkSource.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == ((is_adopt && is_birth_reserved && pool_matches)
            || (!is_adopt && is_routed && first_generation && pool_matches)),
))]
pub fn move_guard_fork_authorized(
    is_adopt: bool,
    is_birth_reserved: bool,
    is_routed: bool,
    first_generation: bool,
    pool_matches: bool,
) -> bool {
    (is_adopt && is_birth_reserved && pool_matches)
        || (!is_adopt && is_routed && first_generation && pool_matches)
}

/// Whether a route slot state still carries the original import reservation reference.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (is_birth_reserved || (is_routed && first_generation && incarnation_eq_admitted)),
))]
pub fn import_reference_admitted(
    is_birth_reserved: bool,
    is_routed: bool,
    first_generation: bool,
    incarnation_eq_admitted: bool,
) -> bool {
    is_birth_reserved || (is_routed && first_generation && incarnation_eq_admitted)
}

/// Whether a pool is open for new route claims and moves (neither draining nor retired).
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (!is_draining && !is_retired),
))]
pub fn route_pool_is_open(is_draining: bool, is_retired: bool) -> bool {
    !is_draining && !is_retired
}

/// Advances a route journal tip position by one, returning `None` on `u64::MAX` exhaustion.
#[cfg_attr(verus_keep_ghost, verus_spec(next =>
    ensures
        tip < u64::MAX ==> (next matches Some(n) && n == tip + 1),
        tip == u64::MAX ==> (next is None),
))]
pub fn next_route_position(tip: u64) -> Option<u64> {
    if tip < u64::MAX {
        Some(tip + 1)
    } else {
        None
    }
}

/// Whether a route journal page fits within the entry ceiling and has strictly consecutive positions.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (following_len < max_entries && consecutive),
))]
pub fn route_page_within_budget(following_len: usize, max_entries: usize, consecutive: bool) -> bool {
    following_len < max_entries && consecutive
}

/// Whether raising the route journal floor requires trimming older archived journal pages.
#[cfg_attr(verus_keep_ghost, verus_spec(trim =>
    ensures
        trim == (floor > 1),
))]
pub fn should_trim_journal(floor: u64) -> bool {
    floor > 1
}

/// Whether a route slot holds incoming dues for `pool` (birth reservation or admitted managed move).
#[cfg_attr(verus_keep_ghost, verus_spec(holds =>
    ensures
        holds == ((is_birth_reserved && dest_matches)
            || (is_admitted_move && is_managed_relocation && (dest_matches || src_matches))),
))]
pub fn holds_incoming_dues_decision(
    is_birth_reserved: bool,
    is_admitted_move: bool,
    is_managed_relocation: bool,
    dest_matches: bool,
    src_matches: bool,
) -> bool {
    (is_birth_reserved && dest_matches)
        || (is_admitted_move && is_managed_relocation && (dest_matches || src_matches))
}

/// Selects the next step of pool retirement from closure, remaining work, and drain state.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        already_closed ==> (action is AlreadyClosed),
        (!already_closed && has_work_left) ==> (action is RefuseNotEmpty),
        (!already_closed && !has_work_left && !is_draining) ==> (action is StartDrain),
        (!already_closed && !has_work_left && is_draining) ==> (action is ClosePool),
))]
pub fn retire_pool_action(
    already_closed: bool,
    has_work_left: bool,
    is_draining: bool,
) -> RetirePoolAction {
    if already_closed {
        RetirePoolAction::AlreadyClosed
    } else if has_work_left {
        RetirePoolAction::RefuseNotEmpty
    } else if !is_draining {
        RetirePoolAction::StartDrain
    } else {
        RetirePoolAction::ClosePool
    }
}

/// Selects the route transition for `forget_route`: vacate an exact routed match, conflict on matching move, else done.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        (is_routed && pool_matches && stamp_matches) ==> (action is Vacate),
        (!is_routed && is_moving && stamp_matches) ==> (action is Conflict),
        (!(is_routed && pool_matches && stamp_matches) && !(!is_routed && is_moving && stamp_matches)) ==> (action is Done),
))]
pub fn forget_route_action(
    is_routed: bool,
    is_moving: bool,
    pool_matches: bool,
    stamp_matches: bool,
) -> ForgetRouteAction {
    if is_routed && pool_matches && stamp_matches {
        ForgetRouteAction::Vacate
    } else if !is_routed && is_moving && stamp_matches {
        ForgetRouteAction::Conflict
    } else {
        ForgetRouteAction::Done
    }
}

/// Whether a published move's source reference release matches both source pool and relocation owner.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (from_matches && owner_matches),
))]
pub fn release_route_move_matches(from_matches: bool, owner_matches: bool) -> bool {
    from_matches && owner_matches
}
