//! Session decisions over the domain's floor verdicts and the writer's actual receipt types.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_domain::cut_selection::FloorHeld;
use rtdb_schema_vocab::control_modes::{AccessMode, CommitMode};
use rtdb_tx_contract::transaction_result::{SubmittedTx, TransactionResult};

use crate::session::CommitResult;
use crate::txn::{
    access_step::{Opens, takes_writes},
    basis::{Declares, FailedBy, Stands, Zone, moves_zone},
    unasked_step::{Found, ends_as_rollback, unasked},
};
use rtdb_value::{error::Key, outcome::OutcomeEffect};
use super::session_state_step::{KeyLookupClass, attach_recorded_tx_id, classify_key_lookup, key_at_risk, next_key_open};
use super::end_step::Heard;
use super::session_state_step::{SubmitReplyClass, classify_submit_reply, resolve_commit_async};

/// A retained transaction snapshot cannot catch up. Only a restore has its own refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match verdict {
        FloorHeld::Held => out == Ok(()),
        FloorHeld::Undone(error) => out == Err(Some(error)),
        FloorHeld::HeadBehind | FloorHeld::AskedBefore => out == Err(None),
    },
))]
pub(super) fn floor_seen<E>(verdict: FloorHeld<E>) -> Result<(), Option<E>> {
    match verdict {
        FloorHeld::Held => Ok(()),
        FloorHeld::Undone(error) => Err(Some(error)),
        FloorHeld::HeadBehind | FloorHeld::AskedBefore => Err(None),
    }
}

/// A fresh capture checks only for a restore, independently of how far its head has advanced.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> !(verdict is Undone),
    verdict matches FloorHeld::Undone(error) ==> out == Err(error),
))]
pub(super) fn floor_survived<E>(verdict: FloorHeld<E>) -> Result<(), E> {
    match verdict {
        FloorHeld::Undone(error) => Err(error),
        FloorHeld::Held | FloorHeld::HeadBehind | FloorHeld::AskedBefore => Ok(()),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> access is None,
    out == Some(true) <==> access == Some(AccessMode::ReadOnly),
    out == Some(false) <==> access == Some(AccessMode::ReadWrite),
))]
pub(super) fn default_read_only(access: Option<AccessMode>) -> Option<bool> {
    match access {
        None => None,
        Some(AccessMode::ReadOnly) => Some(true),
        Some(AccessMode::ReadWrite) => Some(false),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match mode {
        Some(explicit) => out == explicit,
        None => (out is Async) == asynchronous,
    },
))]
pub(super) fn resolved_mode(mode: Option<CommitMode>, asynchronous: bool) -> CommitMode {
    let explicit = match mode {
        Some(CommitMode::Async) => Some(true),
        Some(CommitMode::Sync) => Some(false),
        None => None,
    };
    if resolve_commit_async(explicit, asynchronous) { CommitMode::Async } else { CommitMode::Sync }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    mode is Async ==> out == submit,
    mode is Sync ==> out == execute,
))]
pub(super) fn commit_timer<T>(mode: CommitMode, submit: T, execute: T) -> T {
    match mode {
        CommitMode::Async => submit,
        CommitMode::Sync => execute,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    mode is Async ==> out == CommitResult::Submitted(sent),
    mode is Sync ==> out == CommitResult::Executed(sent.result),
))]
pub(super) fn commit_reply<E>(mode: CommitMode, sent: SubmittedTx<E>) -> CommitResult<E> {
    match mode {
        CommitMode::Async => CommitResult::Submitted(sent),
        CommitMode::Sync => CommitResult::Executed(sent.result),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> reply is Submitted,
    reply matches CommitResult::Submitted(sent) ==> out == Some(sent),
))]
pub(super) fn submitted_result<E>(reply: CommitResult<E>) -> Option<SubmittedTx<E>> {
    match reply {
        CommitResult::Submitted(sent) => Some(sent),
        CommitResult::Executed(_) | CommitResult::NoTransaction => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> reply is Executed,
    reply matches CommitResult::Executed(result) ==> out == Some(result),
))]
pub(super) fn executed_result<E>(reply: CommitResult<E>) -> Option<TransactionResult<E>> {
    match reply {
        CommitResult::Executed(result) => Some(result),
        CommitResult::Submitted(_) | CommitResult::NoTransaction => None,
    }
}

/// Only a definite refusal leaves the previous decision available to SHOW.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Decided <==> success,
    out is NotApplied <==> !success && not_applied,
    out is Unknown <==> !success && !not_applied,
))]
pub(super) fn submission_heard(success: bool, not_applied: bool) -> Heard {
    match classify_submit_reply(success, not_applied) {
        SubmitReplyClass::Decided => Heard::Decided,
        SubmitReplyClass::NotApplied => Heard::NotApplied,
        SubmitReplyClass::Unknown => Heard::Unknown,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Err <==> access is ReadOnly,
))]
pub(super) fn write_access(access: Opens) -> Result<(), ()> {
    if takes_writes(access) { Ok(()) } else { Err(()) }
}

/// Staged operations have already been resolved under the old zone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Err <==> stands is Staged,
))]
pub(super) fn zone_change(stands: Stands) -> Result<(), ()> {
    match moves_zone(stands) {
        Zone::Fixed => Err(()),
        Zone::Session | Zone::Transaction => Ok(()),
    }
}

/// Changing the declaration never closes an unresolved key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match declaration {
        Declares::Zone => out == (access, unresolved),
        Declares::ReadOnly => out == (Opens::ReadOnly, unresolved),
        Declares::ReadWrite { keyed } => out == (Opens::ReadWrite, unresolved || keyed),
    },
))]
pub(super) fn scope_access(access: Opens, unresolved: bool, declaration: Declares) -> (Opens, bool) {
    match declaration {
        Declares::Zone => (access, unresolved),
        Declares::ReadOnly => (Opens::ReadOnly, unresolved),
        Declares::ReadWrite { keyed } => (Opens::ReadWrite, next_key_open(unresolved, true, keyed)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Uncompared <==> unresolved || declaration == (Declares::ReadWrite { keyed: true }),
    out is Absent <==> !unresolved && declaration != (Declares::ReadWrite { keyed: true }),
))]
pub(super) fn refusal_key(declaration: Declares, unresolved: bool) -> Key {
    let named = matches!(declaration, Declares::ReadWrite { keyed: true });
    unasked(key_at_risk(named, unresolved))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> failure == Some(FailedBy::Statement) && !unresolved,
))]
pub(super) fn told_failure(failure: Option<FailedBy>, unresolved: bool) -> bool {
    ends_as_rollback(matches!(failure, Some(FailedBy::Statement)), unresolved)
}

/// A failed lookup supplies no transaction ID. Only a definite miss closes the question.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match reply {
        Ok(Some((applied, id))) => out == (Found::Decided { committed: applied }, Some(id)),
        Ok(None) | Err(OutcomeEffect::NotApplied) => out == (Found::Nothing, None),
        Err(OutcomeEffect::MayHaveApplied) => out == (Found::Unread, None),
    },
))]
pub(super) fn lookup_result<T>(reply: Result<Option<(bool, T)>, OutcomeEffect>) -> (Found, Option<T>) {
    let (class, recorded) = match reply {
        Ok(Some((applied, id))) => (classify_key_lookup(true, true, applied, false), Some(id)),
        Ok(None) => (classify_key_lookup(true, false, false, false), None),
        Err(effect) => (classify_key_lookup(false, false, false, matches!(effect, OutcomeEffect::NotApplied)), None),
    };
    let found = match class {
        KeyLookupClass::Nothing => Found::Nothing,
        KeyLookupClass::Decided { committed } => Found::Decided { committed },
        KeyLookupClass::Unread => Found::Unread,
    };
    (found, recorded)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    unresolved ==> out == recorded,
    !unresolved ==> out is None,
))]
pub(super) fn reported_id<T>(recorded: Option<T>, unresolved: bool) -> Option<T> {
    if attach_recorded_tx_id(recorded.is_some(), unresolved) { recorded } else { None }
}

/// SHOW must not mistake an earlier decision for an unanswered submission.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match reply {
        Ok(result) => out == Some(result),
        Err(OutcomeEffect::NotApplied) => out == earlier,
        Err(OutcomeEffect::MayHaveApplied) => out is None,
    },
))]
pub(super) fn submission_decision<T>(earlier: Option<T>, reply: Result<T, OutcomeEffect>) -> Option<T> {
    let (heard, decided) = match reply {
        Ok(result) => (submission_heard(true, false), Some(result)),
        Err(effect) => (submission_heard(false, matches!(effect, OutcomeEffect::NotApplied)), None),
    };
    super::end_step::last_decision(earlier, decided, heard)
}

/// A fresh instant is observed, never an explicit pin.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match sampled {
        Some(Ok(now)) => out == Ok((None, now)),
        Some(Err(error)) => out == Err(Some(error)),
        None => out == Err(None),
    },
))]
pub(super) fn fresh_instant<T, E>(sampled: Option<Result<T, E>>) -> Result<(Option<T>, T), Option<E>> {
    match sampled {
        Some(Ok(now)) => Ok((None, now)),
        Some(Err(error)) => Err(Some(error)),
        None => Err(None),
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) enum ReadRefusal {
    OutsideWrite,
    Unopened,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match writing {
        None => out == Err(ReadRefusal::OutsideWrite),
        Some(None) => out == Err(ReadRefusal::Unopened),
        Some(Some(open)) => out == Ok(open),
    },
))]
pub(super) fn read_target<T>(writing: Option<Option<T>>) -> Result<T, ReadRefusal> {
    match writing {
        None => Err(ReadRefusal::OutsideWrite),
        Some(None) => Err(ReadRefusal::Unopened),
        Some(Some(open)) => Ok(open),
    }
}
