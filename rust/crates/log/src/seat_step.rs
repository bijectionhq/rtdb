//! Pure verified decision steps for `seat.rs`.
//!
//! Covers send prechecks, append-error marking, capacity accounting, roll prechecks,
//! recovery start dispatch, live-settlement deadline verdicts, and post-registration checks.
//!
//! `verification/verus/log_engine_steps` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Pre-send validation outcome in `Seat::send_on` after capability and frame checks.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SendPrecheck {
    Outgrows,
    Unregistered,
    SegmentMoved,
    Ready,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Outgrows <==> outgrows,
        out is Unregistered <==> !outgrows && !registered,
        out is SegmentMoved <==> !outgrows && registered && !same_segment,
        out is Ready <==> !outgrows && registered && same_segment,
))]
pub fn send_precheck(
    outgrows: bool,
    registered: bool,
    same_segment: bool,
) -> SendPrecheck {
    if outgrows {
        SendPrecheck::Outgrows
    } else if !registered {
        SendPrecheck::Unregistered
    } else if !same_segment {
        SendPrecheck::SegmentMoved
    } else {
        SendPrecheck::Ready
    }
}

/// Marking action for an immediate send error before a pending handle is returned.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SendFailureMark {
    Unknown,
    KeyRefused,
    Other,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unknown <==> is_unknown,
        out is KeyRefused <==> !is_unknown && is_key_unavailable,
        out is Other <==> !is_unknown && !is_key_unavailable,
))]
pub fn send_failure_mark(is_unknown: bool, is_key_unavailable: bool) -> SendFailureMark {
    if is_unknown {
        SendFailureMark::Unknown
    } else if is_key_unavailable {
        SendFailureMark::KeyRefused
    } else {
        SendFailureMark::Other
    }
}

/// Capacity accounting action after a pending append settles.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CapacityUpdate {
    Acknowledge,
    Nothing,
    Unknown,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Acknowledge <==> is_stored,
        out is Nothing <==> !is_stored && is_not_stored,
        out is Unknown <==> !is_stored && !is_not_stored,
))]
pub fn capacity_update(is_stored: bool, is_not_stored: bool) -> CapacityUpdate {
    if is_stored {
        CapacityUpdate::Acknowledge
    } else if is_not_stored {
        CapacityUpdate::Nothing
    } else {
        CapacityUpdate::Unknown
    }
}

/// Precheck before `Seat::roll_from` invokes `Writer::reseal`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RollGate {
    PriorRoll,
    Fenced,
    Doubtful,
    Ready,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is PriorRoll <==> !same_segment,
        out is Fenced <==> same_segment && standing_fenced,
        out is Doubtful <==> same_segment && !standing_fenced && standing_doubtful,
        out is Ready <==> same_segment && !standing_fenced && !standing_doubtful,
))]
pub fn roll_gate(
    same_segment: bool,
    standing_fenced: bool,
    standing_doubtful: bool,
) -> RollGate {
    if !same_segment {
        RollGate::PriorRoll
    } else if standing_fenced {
        RollGate::Fenced
    } else if standing_doubtful {
        RollGate::Doubtful
    } else {
        RollGate::Ready
    }
}

/// Whether an unbound seat with retained claims refuses an in-place roll as Busy.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> !has_origin && has_claims,
))]
pub fn roll_refused_unbound_claims(has_origin: bool, has_claims: bool) -> bool {
    !has_origin && has_claims
}

/// Whether `RollGuard` is disarmed after `Writer::reseal` returns.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> has_writer || fence_seen,
))]
pub fn roll_disarms_guard(has_writer: bool, fence_seen: bool) -> bool {
    has_writer || fence_seen
}

/// Dispatch at the start of `Seat::begin_resolution` under the exclusive lock.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RecoverGate {
    Fenced,
    PriorSegment,
    AlreadyOpen,
    Recover,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Fenced <==> standing_fenced,
        out is PriorSegment <==> !standing_fenced && !same_segment,
        out is AlreadyOpen <==> !standing_fenced && same_segment && standing_open,
        out is Recover <==> !standing_fenced && same_segment && !standing_open,
))]
pub fn recover_gate(
    standing_fenced: bool,
    same_segment: bool,
    standing_open: bool,
) -> RecoverGate {
    if standing_fenced {
        RecoverGate::Fenced
    } else if !same_segment {
        RecoverGate::PriorSegment
    } else if standing_open {
        RecoverGate::AlreadyOpen
    } else {
        RecoverGate::Recover
    }
}

/// Whether a live resumption quorum matches the active segment and all retained claims agree.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> same_segment && claims_agree,
))]
pub fn live_resumption_valid(same_segment: bool, claims_agree: bool) -> bool {
    same_segment && claims_agree
}

/// Whether an undecided live-settlement round should fence immediately.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> deadline_overflow || verdict_past,
))]
pub fn live_wait_fences(deadline_overflow: bool, verdict_past: bool) -> bool {
    deadline_overflow || verdict_past
}

/// Whether `install_rolled` must refuse publication because authority was lost during registration.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> fence_seen || withdrawn,
))]
pub fn install_blocked(fence_seen: bool, withdrawn: bool) -> bool {
    fence_seen || withdrawn
}

/// Classification of `SegmentReads::query` for `Seat::unfenced`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum QueryClass {
    Open,
    Fenced,
    Silent,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Open <==> ok && !query_fenced,
        out is Fenced <==> (ok && query_fenced) || (!ok && err_fenced),
        out is Silent <==> !ok && !err_fenced,
))]
pub fn classify_unfenced_query(ok: bool, query_fenced: bool, err_fenced: bool) -> QueryClass {
    if ok {
        if !query_fenced {
            QueryClass::Open
        } else {
            QueryClass::Fenced
        }
    } else if err_fenced {
        QueryClass::Fenced
    } else {
        QueryClass::Silent
    }
}
