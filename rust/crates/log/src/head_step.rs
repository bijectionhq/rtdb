//! Pure verified decision steps for `scoped_head.rs`.
//!
//! Covers move-evidence validation, exact-control conflict classification, resume-seal admission,
//! private restore exposure and sealing checks, replication policy fit combination, and cut dispatch.
//!
//! `verification/verus/log_engine_steps` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Precheck for `HeadObservation::verify_move_evidence` before inspecting floor and lineage evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> same_pool && is_cold,
))]
pub fn move_head_precheck(same_pool: bool, is_cold: bool) -> bool {
    same_pool && is_cold
}

/// Presence check matching `annex.floor.position` against an optional signed home boundary.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FloorPresence {
    NoFloor,
    HasFloor,
    Invalid,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is NoFloor <==> floor_position == 0 && !has_boundary,
        out is HasFloor <==> floor_position > 0 && has_boundary,
        out is Invalid <==> (floor_position == 0 && has_boundary) || (floor_position > 0 && !has_boundary),
))]
pub fn check_floor_presence(floor_position: u64, has_boundary: bool) -> FloorPresence {
    if floor_position == 0 && !has_boundary {
        FloorPresence::NoFloor
    } else if floor_position > 0 && has_boundary {
        FloorPresence::HasFloor
    } else {
        FloorPresence::Invalid
    }
}

/// Bounds check for a signed floor boundary against the parked head's `through` and `floor_lsn`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> at <= through && !(floor_lsn matches Some(b) && b > at) && same_database,
))]
pub fn floor_boundary_bounds(
    at: u64,
    through: u64,
    floor_lsn: Option<u64>,
    same_database: bool,
) -> bool {
    let lsn_ok = match floor_lsn {
        Some(bound) => bound <= at,
        None => true,
    };
    at <= through && lsn_ok && same_database
}

/// Checks whether signed birth/restore positions remain within the moved parked cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> signed_matches_inherited && !birth_exceeds_through && !restore_exceeds_through,
))]
pub fn move_lineage_bounds(
    signed_matches_inherited: bool,
    birth_exceeds_through: bool,
    restore_exceeds_through: bool,
) -> bool {
    signed_matches_inherited && !birth_exceeds_through && !restore_exceeds_through
}

/// Conflict classification when `annex_step::selects` rejects `commit_exact_control`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ControlRejection {
    Moving,
    HeadMoved,
    Resuming,
    InvalidBasis,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Moving <==> actual_moving,
        out is HeadMoved <==> !actual_moving && actual_unfenced && expected_moving,
        out is Resuming <==> !actual_moving && !(actual_unfenced && expected_moving) && actual_resuming && next_is_move,
        out is InvalidBasis <==> !actual_moving && !(actual_unfenced && expected_moving) && !(actual_resuming && next_is_move),
))]
pub fn control_rejection(
    actual_moving: bool,
    actual_unfenced: bool,
    expected_moving: bool,
    actual_resuming: bool,
    next_is_move: bool,
) -> ControlRejection {
    if actual_moving {
        ControlRejection::Moving
    } else if actual_unfenced && expected_moving {
        ControlRejection::HeadMoved
    } else if actual_resuming && next_is_move {
        ControlRejection::Resuming
    } else {
        ControlRejection::InvalidBasis
    }
}

/// Outcome classification when `admit_resume_seal` inspects the current head and envelope.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ResumeAdmit {
    ResumeRefused,
    Prepare,
    Allowed,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Allowed <==> !has_resume_control,
        out is Prepare <==> has_resume_control && same_pool && is_cold && is_hot_wake && annex_matches,
        out is ResumeRefused <==> has_resume_control && !(same_pool && is_cold && is_hot_wake && annex_matches),
))]
pub fn admit_resume_decision(
    has_resume_control: bool,
    same_pool: bool,
    is_cold: bool,
    is_hot_wake: bool,
    annex_matches: bool,
) -> ResumeAdmit {
    if !has_resume_control {
        ResumeAdmit::Allowed
    } else if same_pool && is_cold && is_hot_wake && annex_matches {
        ResumeAdmit::Prepare
    } else {
        ResumeAdmit::ResumeRefused
    }
}

/// Checks whether an ambiguous control commit matches the expected seal lineage.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> last_seal_differs && version_matches,
))]
pub fn ambiguous_control_conflict(last_seal_differs: bool, version_matches: bool) -> bool {
    last_seal_differs && version_matches
}

/// Whether `expose_restore` owns the pending mark and matches the caller's expected working head.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> owns_pending && same_retry && same_version && same_pool && same_head && same_annex,
))]
pub fn expose_matches_expected(
    owns_pending: bool,
    same_retry: bool,
    same_version: bool,
    same_pool: bool,
    same_head: bool,
    same_annex: bool,
) -> bool {
    owns_pending && same_retry && same_version && same_pool && same_head && same_annex
}

/// Whether a private seal's proposed head keeps the database and feed key unchanged.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> same_db && same_feed_key,
))]
pub fn private_seal_keeps_identity(same_db: bool, same_feed_key: bool) -> bool {
    same_db && same_feed_key
}

/// Whether a park-on-receipt read found the expected Hot head version.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> version_matches && is_hot,
))]
pub fn park_receipt_matches_hot(version_matches: bool, is_hot: bool) -> bool {
    version_matches && is_hot
}

/// Whether a birth proof is eligible for publication into the head register.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> is_created || is_forked,
))]
pub fn publish_birth_eligible(is_created: bool, is_forked: bool) -> bool {
    is_created || is_forked
}

/// Fit of one member list against the reader's replication policy.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PolicyFit {
    None,
    Here,
    Other,
    Nowhere,
}

/// Combined policy fit of the last segment and parked checkpoint of a head record.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CombinedFit {
    Here,
    Other,
    Conflict,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Conflict <==> (
            last is Nowhere || parked is Nowhere
            || (last is Here && parked is Other)
            || (last is Other && parked is Here)
        ),
        out is Other <==> (
            !(last is Nowhere || parked is Nowhere)
            && ((last is Other && !(parked is Here)) || (parked is Other && !(last is Here)))
        ),
        out is Here <==> (
            (last is None || last is Here) && (parked is None || parked is Here)
        ),
))]
pub fn combine_policy_fits(last: PolicyFit, parked: PolicyFit) -> CombinedFit {
    match (last, parked) {
        (PolicyFit::Nowhere, _)
        | (_, PolicyFit::Nowhere)
        | (PolicyFit::Here, PolicyFit::Other)
        | (PolicyFit::Other, PolicyFit::Here) => CombinedFit::Conflict,
        (PolicyFit::Other, _) | (_, PolicyFit::Other) => CombinedFit::Other,
        (PolicyFit::Here | PolicyFit::None, PolicyFit::Here | PolicyFit::None) => CombinedFit::Here,
    }
}

/// Decision for an `UnbornFenceReceipt` found in `read_head_slot`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ReceiptSlotAction {
    Malformed,
    Busy,
    ReturnReceipt,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Malformed <==> !key_matches,
        out is Busy <==> key_matches && has_turn,
        out is ReturnReceipt <==> key_matches && !has_turn,
))]
pub fn read_slot_receipt(key_matches: bool, has_turn: bool) -> ReceiptSlotAction {
    if !key_matches {
        ReceiptSlotAction::Malformed
    } else if has_turn {
        ReceiptSlotAction::Busy
    } else {
        ReceiptSlotAction::ReturnReceipt
    }
}

/// Validation for a maintenance cursor conditional write.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> !is_absent && decoded,
))]
pub fn cursor_put_valid(is_absent: bool, decoded: bool) -> bool {
    !is_absent && decoded
}

/// Checks whether a recovered-cut segment base admits position `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> at >= base,
))]
pub fn recovered_cut_in_range(at: u64, base: u64) -> bool {
    at >= base
}
