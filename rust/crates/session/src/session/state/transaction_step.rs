//! Session decisions over the domain's floor verdicts and the writer's actual receipt types.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_domain::cut_selection::FloorHeld;
use rtdb_schema_vocab::control_modes::{AccessMode, CommitMode};
use rtdb_tx_contract::transaction_result::{SubmittedTx, TransactionResult};

use crate::session::CommitResult;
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
