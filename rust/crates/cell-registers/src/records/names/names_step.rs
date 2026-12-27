//! Pure name-generation, bind conflict, replacement authority, drop-target, succession,
//! named-move, directory-move, and forget-name state machines carved from `cell-records::records::names`.
//!
//! `verification/verus/w9_cilq_steps` mounts this file and `rust/crates/cell-registers` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Action for `ControlRecords::succeed_name` given the currently serving database of the pool name.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SucceedNameAction {
    BindSuccessor,
    AlreadySuccessor,
    LeaveUnchanged,
}

/// Action for `ControlRecords::select_named_move`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum NamedMoveAction {
    AtTarget,
    Open,
    Selected,
    Conflict,
}

/// Tag of a `RouteState` variant for directory-move classification.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DirRouteKind {
    Vacant,
    Routed,
    Moving,
    Other,
}

/// Tag of an `Admission` variant for directory-move progression.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DirAdmissionKind {
    SourceReserved,
    DestinationAdmitted,
    Published,
}

/// Route transition selected by `ControlRecords::move_registered_route`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DirectoryMoveStep {
    Done,
    Reserve,
    Admit,
    Finish,
    UnknownDatabase,
    Conflict,
}

/// Action for `ControlRecords::forget_route_name`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ForgetNameAction {
    Vacate,
    RestoreBound,
    Keep,
}

/// Advances a nonzero durable name generation by one, returning `None` on exhaustion (`u64::MAX`) or zero.
#[cfg_attr(verus_keep_ghost, verus_spec(next =>
    ensures
        (prior >= 1 && prior < u64::MAX) ==> (next matches Some(n) && n == prior + 1),
        (prior == 0 || prior == u64::MAX) ==> (next is None),
))]
pub fn next_generation_u64(prior: u64) -> Option<u64> {
    if prior >= 1 && prior < u64::MAX {
        Some(prior + 1)
    } else {
        None
    }
}

/// Whether binding a pool name is blocked because the observed record is retiring or serves another database.
#[cfg_attr(verus_keep_ghost, verus_spec(blocked =>
    ensures
        blocked == (is_retiring || serves_other),
))]
pub fn bind_name_blocked(is_retiring: bool, serves_other: bool) -> bool {
    is_retiring || serves_other
}

/// Whether a CAS conflict during `bind_name` or `bind_adopted_name` means another bind won the name.
#[cfg_attr(verus_keep_ghost, verus_spec(taken =>
    ensures
        taken == (cas_conflict && !reread_serves_target),
))]
pub fn bind_conflict_taken(cas_conflict: bool, reread_serves_target: bool) -> bool {
    cas_conflict && !reread_serves_target
}

/// Whether local authority may replace an existing `Bound` route-name record.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (!has_old_pool || (!vacant && same_pool) || ended_unbound),
))]
pub fn local_bound_replaceable(
    has_old_pool: bool,
    vacant: bool,
    same_pool: bool,
    ended_unbound: bool,
) -> bool {
    !has_old_pool || (!vacant && same_pool) || ended_unbound
}

/// Whether loss-succession authority may replace an existing `Bound` route-name record.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (same_lost && (!has_old_pool || same_pool)),
))]
pub fn succession_bound_replaceable(
    same_lost: bool,
    has_old_pool: bool,
    same_pool: bool,
) -> bool {
    same_lost && (!has_old_pool || same_pool)
}

/// Whether an unserved database already has durable End evidence (drop, decided loss, or ended record).
#[cfg_attr(verus_keep_ghost, verus_spec(ended =>
    ensures
        ended == (dropped || loss_decided || ended_record),
))]
pub fn unserved_database_ended(
    dropped: bool,
    loss_decided: bool,
    ended_record: bool,
) -> bool {
    dropped || loss_decided || ended_record
}

/// Whether an unserved birth may be ended directly by an operator drop of `name` (not a fork attach or loss successor).
#[cfg_attr(verus_keep_ghost, verus_spec(admitted =>
    ensures
        admitted == (name_matches && !has_succeeds && !has_fork_reservation),
))]
pub fn drop_target_unserved_admitted(
    name_matches: bool,
    has_succeeds: bool,
    has_fork_reservation: bool,
) -> bool {
    name_matches && !has_succeeds && !has_fork_reservation
}

/// Whether a failed claim during `Act::Claim` releases the temporary route-name reservation rather than failing hard.
#[cfg_attr(verus_keep_ghost, verus_spec(release =>
    ensures
        release == ((is_claiming && (is_pool_closed || is_move_conflict))
            || (!is_claiming && is_pool_closed && !is_lost_predecessor)),
))]
pub fn claim_error_releases_reservation(
    is_claiming: bool,
    is_pool_closed: bool,
    is_move_conflict: bool,
    is_lost_predecessor: bool,
) -> bool {
    (is_claiming && (is_pool_closed || is_move_conflict))
        || (!is_claiming && is_pool_closed && !is_lost_predecessor)
}

/// Selects the pool-name update for `ControlRecords::succeed_name`.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        serves_lost ==> (action is BindSuccessor),
        (!serves_lost && serves_successor) ==> (action is AlreadySuccessor),
        (!serves_lost && !serves_successor) ==> (action is LeaveUnchanged),
))]
pub fn succeed_name_action(serves_lost: bool, serves_successor: bool) -> SucceedNameAction {
    if serves_lost {
        SucceedNameAction::BindSuccessor
    } else if serves_successor {
        SucceedNameAction::AlreadySuccessor
    } else {
        SucceedNameAction::LeaveUnchanged
    }
}

/// Selects the `NamedMove` outcome for `ControlRecords::select_named_move`.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        (is_routed && incarnation_matches && pool_eq_to) ==> (action is AtTarget),
        (is_routed && incarnation_matches && !pool_eq_to) ==> (action is Open),
        (!is_routed && is_moving_lifecycle && incarnation_matches && pool_eq_to && principal_matches) ==> (action is Selected),
        (!(is_routed && incarnation_matches)
            && !(!is_routed && is_moving_lifecycle && incarnation_matches && pool_eq_to && principal_matches)) ==> (action is Conflict),
))]
pub fn named_move_action(
    is_routed: bool,
    is_moving_lifecycle: bool,
    incarnation_matches: bool,
    pool_eq_to: bool,
    principal_matches: bool,
) -> NamedMoveAction {
    if is_routed && incarnation_matches {
        if pool_eq_to {
            NamedMoveAction::AtTarget
        } else {
            NamedMoveAction::Open
        }
    } else if !is_routed && is_moving_lifecycle && incarnation_matches && pool_eq_to && principal_matches {
        NamedMoveAction::Selected
    } else {
        NamedMoveAction::Conflict
    }
}

/// Selects the route transition step for `ControlRecords::move_registered_route`.
#[cfg_attr(verus_keep_ghost, verus_spec(step =>
    ensures
        (state_kind is Routed && pool_eq_to) ==> (step is Done),
        (state_kind is Routed && !pool_eq_to && from_matches) ==> (step is Reserve),
        (state_kind is Routed && !pool_eq_to && !from_matches) ==> (step is Conflict),
        (state_kind is Moving && is_directory_reloc && from_matches && to_matches && admission_kind is SourceReserved) ==> (step is Admit),
        (state_kind is Moving && is_directory_reloc && from_matches && to_matches && admission_kind is DestinationAdmitted) ==> (step is Finish),
        (state_kind is Moving && (!is_directory_reloc || !from_matches || !to_matches || admission_kind is Published)) ==> (step is Conflict),
        (state_kind is Vacant) ==> (step is UnknownDatabase),
        (state_kind is Other) ==> (step is Conflict),
))]
pub fn directory_move_step(
    state_kind: DirRouteKind,
    pool_eq_to: bool,
    from_matches: bool,
    to_matches: bool,
    is_directory_reloc: bool,
    admission_kind: DirAdmissionKind,
) -> DirectoryMoveStep {
    match state_kind {
        DirRouteKind::Routed => {
            if pool_eq_to {
                DirectoryMoveStep::Done
            } else if from_matches {
                DirectoryMoveStep::Reserve
            } else {
                DirectoryMoveStep::Conflict
            }
        }
        DirRouteKind::Moving => {
            if !is_directory_reloc || !from_matches || !to_matches {
                DirectoryMoveStep::Conflict
            } else {
                match admission_kind {
                    DirAdmissionKind::SourceReserved => DirectoryMoveStep::Admit,
                    DirAdmissionKind::DestinationAdmitted => DirectoryMoveStep::Finish,
                    DirAdmissionKind::Published => DirectoryMoveStep::Conflict,
                }
            }
        }
        DirRouteKind::Vacant => DirectoryMoveStep::UnknownDatabase,
        DirRouteKind::Other => DirectoryMoveStep::Conflict,
    }
}

/// Selects the CAS action for `ControlRecords::forget_route_name`.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        (!has_route && is_bound_or_claiming && db_matches) ==> (action is Vacate),
        (!has_route && !is_bound_or_claiming && is_replacing_retained && db_matches) ==> (action is RestoreBound),
        (has_route || !db_matches || (!is_bound_or_claiming && !is_replacing_retained)) ==> (action is Keep),
))]
pub fn forget_route_name_action(
    has_route: bool,
    is_bound_or_claiming: bool,
    is_replacing_retained: bool,
    db_matches: bool,
) -> ForgetNameAction {
    if has_route || !db_matches {
        ForgetNameAction::Keep
    } else if is_bound_or_claiming {
        ForgetNameAction::Vacate
    } else if is_replacing_retained {
        ForgetNameAction::RestoreBound
    } else {
        ForgetNameAction::Keep
    }
}
