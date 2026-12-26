//! Pure verified decision steps for `memory/submissions.rs`.
//!
//! Covers strictly advancing memory cuts, retry-route dispatch, reservation
//! admission and guard-count envelopes, pin-settlement routing after a decision,
//! predecessor timestamp ordering, and procedure-epoch gating.
//!
//! `verification/verus/w7_typed_mem_steps` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Gate verdict for `MemoryDatabase::reserve_after_conflict`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ReserveGateVerdict {
    Allowed,
    InvalidTicket,
    Disabled,
}

/// Pin-settlement action after `decide_unsettled` returns.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PinSettlementAction {
    SettlePrimary,
    SettleNonPrimary,
    RefuseRequest,
    NoOp,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: key_admission = RTDB.Core.KeyHorizon.localLower
pub open spec fn local_lower(stamp: i64, folded: Option<i64>, incoming: Option<i64>) -> i64 {
    match incoming {
        Some(sample) => match folded {
            Some(known) => if sample < known { known } else { sample },
            None => sample,
        },
        None => match folded {
            Some(known) => known,
            None => stamp,
        },
    }
}
}

/// A logical fixture uses the proposed stamp only in the absence of both
/// physical samples. Once observed, a lower bound can only advance.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == local_lower(stamp, folded, incoming),
        folded is None && incoming is None ==> out == stamp,
        (folded matches Some(f) ==> out >= f),
        (incoming matches Some(i) ==> out >= i),
        (folded is Some || incoming is Some) ==> (folded == Some(out) || incoming == Some(out)),
))]
pub fn submission_lower(stamp: i64, folded: Option<i64>, incoming: Option<i64>) -> i64 {
    match (folded, incoming) {
        (None, None) => stamp,
        (Some(t), None) | (None, Some(t)) => t,
        (Some(a), Some(b)) => if a >= b { a } else { b },
    }
}

/// Computes the next memory cut position, requiring no `u64` overflow and strictly advancing time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(next) ==> (
            head < u64::MAX
            && next == head + 1u64
            && (last_time matches Some(prev) ==> time > prev)
        ),
        (head == u64::MAX || (last_time matches Some(prev) && time <= prev))
            ==> out is None,
        (head < u64::MAX && (last_time matches Some(prev) ==> time > prev))
            ==> out is Some,
))]
pub fn next_cut_position(head: u64, last_time: Option<i64>, time: i64) -> Option<u64> {
    if head == u64::MAX {
        return None;
    }
    let time_ok = match last_time {
        Some(prev) => time > prev,
        None => true,
    };
    if time_ok {
        Some(head + 1)
    } else {
        None
    }
}

/// Gates `reserve_after_conflict`: member presence is checked before reservation limits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is InvalidTicket <==> !has_member,
        out is Disabled <==> (has_member && !has_limits),
        out is Allowed <==> (has_member && has_limits),
))]
pub fn reserve_member_admitted(has_member: bool, has_limits: bool) -> ReserveGateVerdict {
    if !has_member {
        ReserveGateVerdict::InvalidTicket
    } else if !has_limits {
        ReserveGateVerdict::Disabled
    } else {
        ReserveGateVerdict::Allowed
    }
}

/// Checks whether a submission's total guard count lies within the submit envelope maximum.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count <= max_guards,
))]
pub fn guard_count_within_envelope(count: usize, max_guards: usize) -> bool {
    count <= max_guards
}

/// Decides how history pins armed on a submission settle after `decide_unsettled`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is SettlePrimary <==> (is_decided && is_primary),
        out is SettleNonPrimary <==> (is_decided && !is_primary),
        out is NoOp <==> (!is_decided && (is_deferred || prior_use_unknown)),
        out is RefuseRequest <==> (!is_decided && !is_deferred && !prior_use_unknown),
))]
pub fn pin_settlement_outcome(
    is_decided: bool,
    is_primary: bool,
    is_deferred: bool,
    prior_use_unknown: bool,
) -> PinSettlementAction {
    if is_decided {
        if is_primary {
            PinSettlementAction::SettlePrimary
        } else {
            PinSettlementAction::SettleNonPrimary
        }
    } else if is_deferred || prior_use_unknown {
        PinSettlementAction::NoOp
    } else {
        PinSettlementAction::RefuseRequest
    }
}

/// Checks whether a procedure call's epoch matches the database's current incarnation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> call_epoch == current_epoch,
))]
pub fn procedure_epoch_matches(call_epoch: u64, current_epoch: u64) -> bool {
    call_epoch == current_epoch
}

/// Checks whether a submission's database id matches this database's log id.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same_database_id,
))]
pub fn submit_database_matches(same_database_id: bool) -> bool {
    same_database_id
}

/// Checks whether an unsettled submission is admitted for unlabelled writes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> admits_unlabelled,
))]
pub fn unlabelled_write_admitted(admits_unlabelled: bool) -> bool {
    admits_unlabelled
}
