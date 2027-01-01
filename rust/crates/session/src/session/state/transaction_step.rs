//! Session decisions over the domain's floor verdicts and the writer's actual receipt types.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_domain::cut_selection::FloorHeld;
use rtdb_schema_vocab::control_modes::{AccessMode, CommitMode};
use rtdb_tx_contract::transaction_result::{SubmittedTx, TransactionResult};

use crate::session::{CommitResult, OptionUpdate};
use crate::txn::{
    access_step::{Lone, Opens, lone_opens, opens, takes_writes},
    basis::{Declares, FailedBy, Shape, Stage, Stands, Zone, moves_zone, shape, stage},
    unasked_step::{Found, ends_as_rollback, stays_open, unasked},
};
use rtdb_value::{error::Key, outcome::OutcomeEffect};
use super::session_state_step::{KeyLookupClass, attach_recorded_tx_id, classify_key_lookup, key_at_risk, next_key_open};
use super::end_step::Heard;
use super::session_state_step::{SubmitReplyClass, classify_submit_reply, resolve_commit_async};

use crate::txn::basis::{Asks, Confirm, Heard as Reply, ReadAt, Rows, confirm, hears, read_at, rows};
use super::session_state_step::{
    CommitAction, CommitPhase, FixedPinTarget, PinFetchAction, ReadBasisDispatch, ReturningGate, StageApplyAction, returning_gate,
    commit_action, fixed_pin_target, pin_fetch_action, read_basis_dispatch, should_retry_linearizable, stage_apply_action,
};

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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match writing {
        None => out == Err(outside),
        Some(None) => out == Err(unopened),
        Some(Some(open)) => out == Ok(open),
    },
))]
pub(super) fn read_access<T, E>(writing: Option<Option<T>>, outside: E, unopened: E) -> Result<T, E> {
    match read_target(writing) {
        Ok(open) => Ok(open),
        Err(ReadRefusal::OutsideWrite) => Err(outside),
        Err(ReadRefusal::Unopened) => Err(unopened),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is TokenOnly <==> token,
    out is FreshPrepare <==> !token && prepare,
    out is FreshSnapshot <==> !token && !prepare,
    out matches PinFetchAction::FreshPrepare { default_sql_clock: d } ==> d == (!time && !clock),
    out matches PinFetchAction::FreshSnapshot { default_sql_clock: d } ==> d == (!time && !clock),
))]
pub(super) fn snapshot_fetch(token: bool, time: bool, clock: bool, prepare: bool) -> PinFetchAction {
    let source = rows(token, time, clock);
    pin_fetch_action(matches!(source, Rows::Token), matches!(source, Rows::Newest), prepare)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) enum Opening {
    DeclareRead,
    BeginWrite,
    AwaitStatement,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is DeclareRead <==> access is ReadOnly,
    out is BeginWrite <==> access is ReadWrite,
    out is AwaitStatement <==> access is Undeclared,
))]
pub(super) fn opening_phase(access: Opens) -> Opening {
    match access {
        Opens::ReadOnly => Opening::DeclareRead,
        Opens::ReadWrite => Opening::BeginWrite,
        Opens::Undeclared => Opening::AwaitStatement,
    }
}

/// What the transaction already supplies before a statement requests a basis.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) enum ReadSource<D, P, W> {
    Fresh,
    Declared(D),
    Pinned(P),
    Staged(W),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> source is Declared,
    source matches ReadSource::Declared(options) ==> out == Some(options),
))]
pub(super) fn declared_options<D, P, W>(source: ReadSource<D, P, W>) -> Option<D> {
    match source {
        ReadSource::Declared(options) => Some(options),
        ReadSource::Fresh | ReadSource::Pinned(_) | ReadSource::Staged(_) => None,
    }
}

/// Inspection can reuse a pinned snapshot but must never resolve staged writes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> source is Pinned,
    source matches ReadSource::Pinned(basis) ==> out == Some(basis),
))]
pub(super) fn pinned_basis<D, P, W>(source: ReadSource<D, P, W>) -> Option<P> {
    match source {
        ReadSource::Pinned(basis) => Some(basis),
        ReadSource::Fresh | ReadSource::Declared(_) | ReadSource::Staged(_) => None,
    }
}

/// A declaration alone holds no snapshot for the watch to judge.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) enum HeldSource<P, W> {
    Pinned(P),
    Staged(W),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match source {
        ReadSource::Fresh | ReadSource::Declared(_) => out is None,
        ReadSource::Pinned(p) => out == Some(HeldSource::Pinned(p)),
        ReadSource::Staged(w) => out == Some(HeldSource::Staged(w)),
    },
))]
pub(super) fn held_source<D, P, W>(source: ReadSource<D, P, W>) -> Option<HeldSource<P, W>> {
    match source {
        ReadSource::Fresh | ReadSource::Declared(_) => None,
        ReadSource::Pinned(p) => Some(HeldSource::Pinned(p)),
        ReadSource::Staged(w) => Some(HeldSource::Staged(w)),
    }
}

/// After confirmation, only an open writer can prepare an unchecked read in place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> source is Staged,
    source matches ReadSource::Staged(writer) ==> out == Some(writer),
))]
pub(super) fn staged_writer<D, P, W>(source: ReadSource<D, P, W>) -> Option<W> {
    match source {
        ReadSource::Staged(writer) => Some(writer),
        ReadSource::Fresh | ReadSource::Declared(_) | ReadSource::Pinned(_) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) enum Preparation<D, P, W> {
    Fetch(Option<D>),
    Reuse(P),
    PrepareStaged(W),
}

/// A fresh or declared read needs a fetch, but only the latter supplies options.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match source {
        ReadSource::Fresh => out == Preparation::Fetch(None),
        ReadSource::Declared(d) => out == Preparation::Fetch(Some(d)),
        ReadSource::Pinned(p) => out == Preparation::Reuse(p),
        ReadSource::Staged(w) => out == Preparation::PrepareStaged(w),
    },
))]
pub(super) fn preparation<D, P, W>(source: ReadSource<D, P, W>) -> Preparation<D, P, W> {
    match source {
        ReadSource::Fresh => Preparation::Fetch(None),
        ReadSource::Declared(d) => Preparation::Fetch(Some(d)),
        ReadSource::Pinned(p) => Preparation::Reuse(p),
        ReadSource::Staged(w) => Preparation::PrepareStaged(w),
    }
}

/// Only a fresh read that fixes the transaction's basis needs retention.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 is ReadStaged <==> stands is Unopened || stands is Staged,
    out.0 is ReusePinned <==> stands is Pinned,
    out.0 is PinFresh <==> stands is Idle || stands is Undeclared || stands is Declared || stands is Failed,
    out.1 <==> stands is Undeclared || stands is Declared || (stands is Idle && !auto_commit),
))]
pub(super) fn read_plan(stands: Stands, auto_commit: bool) -> (ReadBasisDispatch, bool) {
    let at = read_at(stands, auto_commit);
    (read_basis_dispatch(matches!(at, ReadAt::Staged), matches!(at, ReadAt::Kept)), matches!(at, ReadAt::Fixed))
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) enum UncheckedRead {
    ReadOnly,
    ConfirmStaged,
    Fresh,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is ReadOnly <==> stands is Declared || stands is Pinned,
    out is ConfirmStaged <==> stands is Staged,
    out is Fresh <==> stands is Idle || stands is Undeclared || stands is Unopened || stands is Failed,
))]
pub(super) fn unchecked_read(stands: Stands) -> UncheckedRead {
    match stands {
        Stands::Declared | Stands::Pinned => UncheckedRead::ReadOnly,
        Stands::Staged { .. } => UncheckedRead::ConfirmStaged,
        Stands::Idle | Stands::Undeclared | Stands::Unopened { .. } | Stands::Failed => UncheckedRead::Fresh,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is StoppedWriting <==> !(stands is Unopened || stands is Staged),
    out is NoOpUnopened <==> stands is Unopened && !returning,
    out is MissingOpenForReturning <==> stands is Unopened && returning,
    out is ApplyPlain <==> stands is Staged && !returning,
    out is ApplyReturning <==> stands is Staged && returning,
))]
pub(super) fn staged_application(stands: Stands, returning: bool) -> StageApplyAction {
    let staged = matches!(stands, Stands::Staged { .. });
    stage_apply_action(staged || matches!(stands, Stands::Unopened { .. }), staged, returning)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !confirmed_first && failed && !cancelled && stands == (Stands::Staged { confirmed: false }),
))]
pub(super) fn retry_staged(stands: Stands, confirmed_first: bool, failed: bool, cancelled: bool) -> bool {
    should_retry_linearizable(confirmed_first, failed, cancelled, matches!(confirm(stands), Confirm::Reopen))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Idle <==> stands is Idle,
    out is Reading <==> stands is Undeclared || stands is Declared || stands is Pinned,
    out is Writing <==> stands is Unopened || stands is Staged,
    out is Failed <==> stands is Failed,
))]
pub(super) fn commit_phase(stands: Stands) -> CommitPhase {
    match stands {
        Stands::Idle => CommitPhase::Idle,
        Stands::Undeclared | Stands::Declared | Stands::Pinned => CommitPhase::Reading,
        Stands::Unopened { .. } | Stands::Staged { .. } => CommitPhase::Writing,
        Stands::Failed => CommitPhase::Failed,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is ReturnNoTransaction <==> stands is Idle,
    out is FinishRead <==> stands is Undeclared || stands is Declared || stands is Pinned,
    out is CommitWrite <==> stands is Unopened || stands is Staged,
    out is FailOvertaken <==> stands is Failed && failure == Some(FailedBy::Snapshot),
    out is FailAborted <==> stands is Failed && failure != Some(FailedBy::Snapshot),
))]
pub(super) fn commit_plan(stands: Stands, failure: Option<FailedBy>) -> CommitAction {
    let overtaken = matches!(hears(failure, Asks::Commit), Reply::Overtaken);
    commit_action(commit_phase(stands), overtaken)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) enum WriteRefusal {
    Pinned,
    ReadOnly,
    TransactionReadOnly,
}

/// An open transaction overrides the session default, but never a pinned clock.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Err(WriteRefusal::Pinned) <==> pinned,
    out == Err(WriteRefusal::TransactionReadOnly) <==> !pinned && current == Some(Opens::ReadOnly),
    out == Err(WriteRefusal::ReadOnly) <==> !pinned && current is None && default_ro == Some(true),
    out is Ok <==> !pinned && match current {
        Some(access) => !(access is ReadOnly),
        None => default_ro != Some(true),
    },
))]
pub(super) fn write_permission(current: Option<Opens>, pinned: bool, default_ro: Option<bool>) -> Result<(), WriteRefusal> {
    match current {
        None => match lone_permission(Lone::Writes, pinned, default_ro) {
            Ok(_) => Ok(()),
            Err(reason) => Err(reason),
        },
        Some(_) if pinned => Err(WriteRefusal::Pinned),
        Some(access) => match write_access(access) {
            Ok(()) => Ok(()),
            Err(()) => Err(WriteRefusal::TransactionReadOnly),
        },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    reason is Pinned ==> out == clock,
    reason is ReadOnly ==> out == session,
    reason is TransactionReadOnly ==> out == transaction,
))]
pub(super) fn refusal_message<T>(reason: WriteRefusal, clock: T, session: T, transaction: T) -> T {
    match reason {
        WriteRefusal::Pinned => clock,
        WriteRefusal::ReadOnly => session,
        WriteRefusal::TransactionReadOnly => transaction,
    }
}

/// When both restrictions apply the pinned clock explains the refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Err(WriteRefusal::Pinned) <==> work is Writes && pinned,
    out == Err(WriteRefusal::ReadOnly) <==> work is Writes && !pinned && default_ro == Some(true),
    work is Reads ==> out == Ok(Opens::ReadOnly),
    work is Writes && !pinned && default_ro != Some(true) ==> out == Ok(Opens::ReadWrite),
    work is Unknown ==> out == Ok(if pinned || default_ro == Some(true) {
        Opens::ReadOnly
    } else if default_ro == Some(false) { Opens::ReadWrite } else { Opens::Undeclared }),
))]
pub(super) fn lone_permission(work: Lone, pinned: bool, default_ro: Option<bool>) -> Result<Opens, WriteRefusal> {
    #[cfg(verus_keep_ghost)]
    proof! {
        if let Some(flag) = default_ro {
            assert(default_ro == Some(true) || default_ro == Some(false));
        }
    }
    match lone_opens(work, pinned, default_ro) {
        Some(access) => Ok(access),
        None if pinned => Err(WriteRefusal::Pinned),
        None => Err(WriteRefusal::ReadOnly),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> if txn_open { current } else { pinned || default_ro == Some(true) },
))]
pub(super) fn visible_read_only(txn_open: bool, current: bool, pinned: bool, default_ro: Option<bool>) -> bool {
    let next = opens(pinned, default_ro);
    super::session_state_step::reported_read_only(txn_open, current, matches!(next, Opens::ReadOnly))
}

/// A failed write reports an earlier committed transaction only while its scope still holds the key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 <==> scoped && (found is Unread || found == (Found::Decided { committed: true })),
    out.1 == if out.0 { recorded } else { None },
))]
pub(super) fn failed_lookup<T>(scoped: bool, found: Found, recorded: Option<T>) -> (bool, Option<T>) {
    let unresolved = scoped && stays_open(found);
    (unresolved, reported_id(recorded, unresolved))
}

/// Only a supplied replacement needs normalization, decoding or a new reservation.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) enum Retention<T, U> {
    Ready(Option<T>),
    Acquire(U),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match *update {
        OptionUpdate::Unchanged => out == Retention::Ready(previous),
        OptionUpdate::Clear => out == Retention::Ready(None),
        OptionUpdate::Set(value) => match out {
            Retention::Acquire(request) => *request == value,
            Retention::Ready(_) => false,
        },
    },
))]
pub(super) fn retention<T, U>(update: &OptionUpdate<U>, previous: Option<T>) -> Retention<T, &U> {
    match update {
        OptionUpdate::Unchanged => Retention::Ready(previous),
        OptionUpdate::Clear => Retention::Ready(None),
        OptionUpdate::Set(value) => Retention::Acquire(value),
    }
}

/// A newly opened pin has no transaction floor to inherit.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) enum PinInstall<T> {
    Open,
    Update(Option<T>),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> !fixed,
    fixed && !open ==> out == Some(PinInstall::Open),
    fixed && open ==> out == Some(PinInstall::Update(floor)),
))]
pub(super) fn pin_install<T>(fixed: bool, open: bool, floor: Option<T>) -> Option<PinInstall<T>> {
    match fixed_pin_target(fixed, open) {
        FixedPinTarget::NoRetain => None,
        FixedPinTarget::OpenNewPinned => Some(PinInstall::Open),
        FixedPinTarget::UpdateReadingPin => Some(PinInstall::Update(floor)),
    }
}

/// Every refusal reports the unresolved key, including loss of a held snapshot.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> failure is None || asks is End || (failure == Some(FailedBy::Statement) && asks is Inspection),
    out matches Err((cause, key)) ==> failure == Some(cause) && key == if unresolved { Key::Uncompared } else { Key::Absent },
))]
pub(super) fn request_access(failure: Option<FailedBy>, asks: Asks, unresolved: bool) -> Result<(), (FailedBy, Key)> {
    match hears(failure, asks) {
        Reply::Accepted => Ok(()),
        Reply::Overtaken => Err((FailedBy::Snapshot, unasked(unresolved))),
        Reply::Failed => Err((FailedBy::Statement, unasked(unresolved))),
    }
}

/// Keep late declaration and loss of a retry key distinct from an ordinary fixed characteristic.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match verdict {
        Shape::Takes => out == Ok(()),
        Shape::Outside => out == Err(outside),
        Shape::Fixed => out == Err(fixed),
        Shape::LateKey => out == Err(late),
        Shape::DropsKey => out == Err(dropped),
    },
))]
pub(super) fn characteristic_reply<E>(verdict: Shape, outside: E, fixed: E, late: E, dropped: E) -> Result<(), E> {
    match verdict {
        Shape::Takes => Ok(()),
        Shape::Outside => Err(outside),
        Shape::Fixed => Err(fixed),
        Shape::LateKey => Err(late),
        Shape::DropsKey => Err(dropped),
    }
}

/// A read-only scope vetoes a write even before the transaction fixes its basis.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Begins <==> !(access is ReadOnly) && (stands is Idle || stands is Undeclared),
    out is Continues <==> !(access is ReadOnly) && (stands is Unopened || stands is Staged),
    out is ReadOnly <==> access is ReadOnly || stands is Declared || stands is Pinned || stands is Failed,
))]
pub(super) fn stage_access(access: Opens, stands: Stands) -> Stage {
    match write_access(access) {
        Err(()) => Stage::ReadOnly,
        Ok(()) => stage(stands),
    }
}

/// Check the schema before scheduling and the key after transaction admission.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if !schema { Err(missing) } else if keyed { Err(retry) } else { Ok(()) },
))]
pub(super) fn returning_access<E>(schema: bool, keyed: bool, missing: E, retry: E) -> Result<(), E> {
    match returning_gate(schema, keyed) {
        ReturningGate::MissingSchema => Err(missing),
        ReturningGate::HasRetryKey => Err(retry),
        ReturningGate::Proceed => Ok(()),
    }
}

/// A fixed transaction rejects a new key specifically, even when the ordinary refusal has the same SQLSTATE.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match stands {
        Stands::Idle if auto_commit => Err(errors.0),
        Stands::Pinned | Stands::Staged { .. } | Stands::Failed =>
            if to == (Declares::ReadWrite { keyed: true }) { Err(errors.2) } else { Err(errors.1) },
        Stands::Unopened { keyed: true } if to is ReadOnly => Err(errors.3),
        _ => Ok(()),
    },
))]
pub(super) fn characteristic_access<E>(stands: Stands, auto_commit: bool, to: Declares, errors: (E, E, E, E)) -> Result<(), E> {
    characteristic_reply(shape(stands, auto_commit, to), errors.0, errors.1, errors.2, errors.3)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Uncompared <==> scoped == Some(true),
    out is Absent <==> scoped != Some(true),
))]
pub(super) fn scope_key(scoped: Option<bool>) -> Key {
    unasked(super::session_state_step::unresolved_key(scoped))
}

/// A floor is handed off only after the placement check and any restore handling succeed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    checked is Ok ==> out == Ok(Some(floor)),
    checked matches Err(reason) ==> out == Err(reason),
))]
pub(super) fn handed_floor<T, E>(floor: T, checked: Result<(), E>) -> Result<Option<T>, E> {
    match checked {
        Ok(()) => Ok(Some(floor)),
        Err(reason) => Err(reason),
    }
}

/// A capture contributes a clock floor only if it can be represented in microseconds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match converted {
        Some(Ok(micros)) => out == Some(micros),
        Some(Err(_)) | None => out is None,
    },
))]
pub(super) fn observed_floor<T, E>(converted: Option<Result<T, E>>) -> Option<T> {
    match converted {
        Some(Ok(micros)) => Some(micros),
        Some(Err(_)) | None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    rows matches Some(value) ==> out == Ok(value),
    rows is None ==> out == Err(missing),
))]
pub(super) fn returning_rows<T, E>(rows: Option<T>, missing: E) -> Result<T, E> {
    match rows {
        Some(value) => Ok(value),
        None => Err(missing),
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) enum Application<W> {
    Stopped,
    MissingWriter,
    Buffered,
    Plain(W),
    Returning(W),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match action {
        StageApplyAction::StoppedWriting => out is Stopped,
        StageApplyAction::MissingOpenForReturning => out is MissingWriter,
        StageApplyAction::NoOpUnopened => out is Buffered,
        StageApplyAction::ApplyPlain => match writer {
            Some(w) => out == Application::Plain(w),
            None => out is Stopped,
        },
        StageApplyAction::ApplyReturning => match writer {
            Some(w) => out == Application::Returning(w),
            None => out is Stopped,
        },
    },
))]
pub(super) fn application<W>(action: StageApplyAction, writer: Option<W>) -> Application<W> {
    match (action, writer) {
        (StageApplyAction::NoOpUnopened, _) => Application::Buffered,
        (StageApplyAction::MissingOpenForReturning, _) => Application::MissingWriter,
        (StageApplyAction::ApplyPlain, Some(w)) => Application::Plain(w),
        (StageApplyAction::ApplyReturning, Some(w)) => Application::Returning(w),
        (StageApplyAction::StoppedWriting, _) | (StageApplyAction::ApplyPlain | StageApplyAction::ApplyReturning, None) => Application::Stopped,
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) enum Taken<R, S, W> {
    Idle,
    Read(R),
    Failed(S),
    Write(W),
}

/// Why a commit sends nothing and fails.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) enum CommitRefusal<S> {
    Overtaken(S),
    Aborted(S),
    Changed,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) enum CommitTarget<R, S, W> {
    Empty,
    Finish(R),
    Submit(W),
    Refused(CommitRefusal<S>),
}

/// Only a matching phase may supply the rollback scope or the write to submit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match (plan, taken) {
        (CommitAction::ReturnNoTransaction, _) => out is Empty,
        (CommitAction::FinishRead, Taken::Read(read)) => out == CommitTarget::Finish(read),
        (CommitAction::FailOvertaken, Taken::Failed(scope)) => out == CommitTarget::Refused(CommitRefusal::Overtaken(scope)),
        (CommitAction::FailAborted, Taken::Failed(scope)) => out == CommitTarget::Refused(CommitRefusal::Aborted(scope)),
        (CommitAction::CommitWrite, Taken::Write(tx)) => out == CommitTarget::Submit(tx),
        _ => out == CommitTarget::Refused(CommitRefusal::Changed),
    },
))]
pub(super) fn commit_target<R, S, W>(plan: CommitAction, taken: Taken<R, S, W>) -> CommitTarget<R, S, W> {
    match (plan, taken) {
        (CommitAction::ReturnNoTransaction, _) => CommitTarget::Empty,
        (CommitAction::FinishRead, Taken::Read(read)) => CommitTarget::Finish(read),
        (CommitAction::FailOvertaken, Taken::Failed(scope)) => CommitTarget::Refused(CommitRefusal::Overtaken(scope)),
        (CommitAction::FailAborted, Taken::Failed(scope)) => CommitTarget::Refused(CommitRefusal::Aborted(scope)),
        (CommitAction::CommitWrite, Taken::Write(tx)) => CommitTarget::Submit(tx),
        _ => CommitTarget::Refused(CommitRefusal::Changed),
    }
}

/// Only an otherwise usable connection can report a nested transaction.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires usable is Ok && open ==> call_requires(busy, ()),
    ensures match usable {
        Err(reason) => out == Err(reason),
        Ok(()) => if open {
            out matches Err(reason) && call_ensures(busy, (), reason)
        } else { out is Ok },
    },
))]
pub(super) fn idle_result<E, F: FnOnce() -> E>(usable: Result<(), E>, open: bool, busy: F) -> Result<(), E> {
    match super::session_state_step::begin_gate(usable, open) {
        Ok(()) => Ok(()),
        Err(Some(reason)) => Err(reason),
        Err(None) => Err(busy()),
    }
}

/// A completed refresh owns its answer, including a refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires refresh is None ==> call_requires(cancelled, ()),
    ensures match refresh {
        Some(answer) => out == answer,
        None => out matches Err(reason) && call_ensures(cancelled, (), reason),
    },
))]
pub(super) fn refresh_reply<E, F: FnOnce() -> E>(refresh: Option<Result<(), E>>, cancelled: F) -> Result<(), E> {
    #[cfg(verus_keep_ghost)]
    proof! {
        if let Some(Ok(unit)) = refresh {
            assert(unit == ());
            assert(refresh == Some(Ok::<(), E>(())));
        }
    }
    match super::session_state_step::refresh_result(refresh) {
        Ok(()) => Ok(()),
        Err(Some(reason)) => Err(reason),
        Err(None) => Err(cancelled()),
    }
}

/// A cancelled sample has no timestamp. A successful one never pins the clock.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires sampled is None ==> call_requires(cancelled, ()),
    ensures match sampled {
        Some(Ok(now)) => out == Ok((None, now)),
        Some(Err(reason)) => out == Err(reason),
        None => out matches Err(reason) && call_ensures(cancelled, (), reason),
    },
))]
pub(super) fn clock_reply<T: Copy, E, F: FnOnce() -> E>(
    sampled: Option<Result<T, E>>, cancelled: F,
) -> Result<(Option<T>, T), E> {
    match fresh_instant(sampled) {
        Ok(times) => Ok(times),
        Err(Some(reason)) => Err(reason),
        Err(None) => Err(cancelled()),
    }
}

/// Only a shortfall needs a serialization failure. A restore keeps its own diagnosis.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires (verdict is HeadBehind || verdict is AskedBefore) ==> call_requires(shortfall, ()),
    ensures match verdict {
        FloorHeld::Held => out is Ok,
        FloorHeld::Undone(reason) => out == Err(reason),
        FloorHeld::HeadBehind | FloorHeld::AskedBefore =>
            out matches Err(reason) && call_ensures(shortfall, (), reason),
    },
))]
pub(super) fn snapshot_access<E, F: FnOnce() -> E>(verdict: FloorHeld<E>, shortfall: F) -> Result<(), E> {
    match floor_seen(verdict) {
        Ok(()) => Ok(()),
        Err(Some(reason)) => Err(reason),
        Err(None) => Err(shortfall()),
    }
}

/// A malformed token must never clear the current floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match decoded {
        None => out == Ok(None),
        Some(Ok(floor)) => out == Ok(Some(floor)),
        Some(Err(reason)) => out == Err(reason),
    },
))]
pub(super) fn decoded_floor<T, E>(decoded: Option<Result<T, E>>) -> Result<Option<T>, E> {
    match decoded {
        None => Ok(None),
        Some(Ok(floor)) => Ok(Some(floor)),
        Some(Err(reason)) => Err(reason),
    }
}

/// RESET TIME ZONE uses the opening zone, even inside a transaction with its own zone.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires requested is None ==> call_requires(initial, ()),
    ensures match requested {
        Some(zone) => out == zone,
        None => call_ensures(initial, (), out),
    },
))]
pub(super) fn requested_zone<T, F: FnOnce() -> T>(requested: Option<T>, initial: F) -> T {
    match requested {
        Some(zone) => zone,
        None => initial(),
    }
}

/// Keep the writer's options, but let a newly declared retry key take precedence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == match writing { Some((options, _)) => options, None => defaults },
    out.1 == match declared {
        Some(key) => Some(key),
        None => match writing { Some((_, previous)) => previous, None => None },
    },
))]
pub(super) fn write_settings<O, K>(writing: Option<(O, Option<K>)>, defaults: O, declared: Option<K>) -> (O, Option<K>) {
    let (options, previous) = match writing {
        Some(pair) => pair,
        None => (defaults, None),
    };
    (options, super::session_state_step::write_key(declared, previous))
}

/// The same settings allocation has no changes to report.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !same ==> call_requires(diff, ()),
    ensures
        same ==> out@.len() == 0,
        !same ==> call_ensures(diff, (), out),
))]
pub(super) fn settings_delta<T, F: FnOnce() -> Vec<T>>(same: bool, diff: F) -> Vec<T> {
    if same { Vec::new() } else { diff() }
}

/// Only an explicit transaction zone overrides the session setting.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match scoped {
        Some(Some(zone)) => out == zone,
        Some(None) | None => out == session,
    },
))]
pub(super) fn effective_zone<'a>(scoped: Option<Option<&'a str>>, session: &'a str) -> &'a str {
    match scoped {
        Some(zone) => super::session_state_step::setting_or(zone, session),
        None => session,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    supplied matches Some(name) ==> out == name,
    supplied is None ==> out == "XTDB",
))]
pub(super) fn application_name(supplied: Option<&str>) -> &str {
    super::session_state_step::setting_or(supplied, "XTDB")
}

/// A new value is installed only if acquisition succeeds, with its exact refusal otherwise.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires plan matches Retention::Acquire(input) ==> call_requires(acquire, (input,)),
    ensures match plan {
        Retention::Ready(previous) => out == Ok(previous),
        Retention::Acquire(input) => match out {
            Ok(Some(value)) => call_ensures(acquire, (input,), Ok::<T, E>(value)),
            Ok(None) => false,
            Err(reason) => call_ensures(acquire, (input,), Err::<T, E>(reason)),
        },
    },
))]
pub(super) fn retain_with<T, U, E, F: FnOnce(U) -> Result<T, E>>(
    plan: Retention<T, U>, acquire: F,
) -> Result<Option<T>, E> {
    match plan {
        Retention::Ready(previous) => Ok(previous),
        Retention::Acquire(input) => match acquire(input) {
            Ok(value) => Ok(Some(value)),
            Err(reason) => Err(reason),
        },
    }
}

/// Snapshot loss must stay distinguishable from a failed statement.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        cause is Snapshot ==> call_requires(snapshot, ()),
        cause is Statement ==> call_requires(statement, ()),
    ensures
        cause is Snapshot ==> call_ensures(snapshot, (), out),
        cause is Statement ==> call_ensures(statement, (), out),
))]
pub(super) fn failure_reason<E, S: FnOnce() -> E, F: FnOnce() -> E>(cause: FailedBy, snapshot: S, statement: F) -> E {
    match cause {
        FailedBy::Snapshot => snapshot(),
        FailedBy::Statement => statement(),
    }
}

/// No writer decision leaves the already installed rollback baseline in place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match committed {
        None => out is None,
        Some(true) => out == Some(now),
        Some(false) => out == Some(before),
    },
))]
pub(super) fn decided_settings<T>(before: T, now: T, committed: Option<bool>) -> Option<T> {
    use super::end_step::{Ended, stand_after};
    match committed {
        Some(applied) => Some(stand_after(before, now, Ended::Decided { committed: applied })),
        None => None,
    }
}

/// A collected settings allocation can no longer identify the session.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> identity == Some(true)))]
pub(super) fn settings_match(identity: Option<bool>) -> bool {
    matches!(identity, Some(true))
}

/// A merged operation needs no additional buffer entry or reservation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match remaining {
        Some(operation) => out == Some((operation, reservation)),
        None => out is None,
    },
))]
pub(super) fn buffer_entry<T, R>(remaining: Option<T>, reservation: R) -> Option<(T, R)> {
    match remaining {
        Some(operation) => Some((operation, reservation)),
        None => None,
    }
}

/// Use the session database or sample the service clock only for a missing override.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires supplied is None ==> call_requires(default_value, ()),
    ensures match supplied {
        Some(value) => out == value,
        None => call_ensures(default_value, (), out),
    },
))]
pub(super) fn session_default<T, F: FnOnce() -> T>(supplied: Option<T>, default_value: F) -> T {
    match supplied {
        Some(value) => value,
        None => default_value(),
    }
}

/// A live token stays attached to work already in progress.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires cancelled ==> call_requires(child, ()),
    ensures
        out is Some <==> cancelled,
        out matches Some(token) ==> call_ensures(child, (), token),
))]
pub(super) fn renewed_work<T, F: FnOnce() -> T>(cancelled: bool, child: F) -> Option<T> {
    if cancelled { Some(child()) } else { None }
}

/// Only an image carrying progress needs authority to import it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !empty ==> call_requires(authorize, ()),
    ensures
        empty ==> out == Ok(()),
        !empty ==> call_ensures(authorize, (), out),
))]
pub(super) fn restore_progress<E, F: FnOnce() -> Result<(), E>>(empty: bool, authorize: F) -> Result<(), E> {
    if empty { Ok(()) } else { authorize() }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !(reply is Submitted) ==> call_requires(missing, ()),
    ensures match reply {
        CommitResult::Submitted(sent) => out == Ok(sent),
        CommitResult::NoTransaction | CommitResult::Executed(_) =>
            out matches Err(reason) && call_ensures(missing, (), reason),
    },
))]
pub(super) fn require_submission<E, R, F: FnOnce() -> R>(reply: CommitResult<E>, missing: F) -> Result<SubmittedTx<E>, R> {
    match submitted_result(reply) {
        Some(sent) => Ok(sent),
        None => Err(missing()),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !(reply is Executed) ==> call_requires(missing, ()),
    ensures match reply {
        CommitResult::Executed(result) => out == Ok(result),
        CommitResult::NoTransaction | CommitResult::Submitted(_) =>
            out matches Err(reason) && call_ensures(missing, (), reason),
    },
))]
pub(super) fn require_execution<E, R, F: FnOnce() -> R>(reply: CommitResult<E>, missing: F) -> Result<TransactionResult<E>, R> {
    match executed_result(reply) {
        Some(executed) => Ok(executed),
        None => Err(missing()),
    }
}

/// A missing synchronous result cannot look like a successfully staged write.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !(reply is Executed) ==> call_requires(missing, ()),
    ensures match reply {
        CommitResult::Executed(result) => out == Ok(Some(result)),
        CommitResult::NoTransaction | CommitResult::Submitted(_) =>
            out matches Err(reason) && call_ensures(missing, (), reason),
    },
))]
pub(super) fn autocommit_result<E, R, F: FnOnce() -> R>(
    reply: CommitResult<E>, missing: F,
) -> Result<Option<TransactionResult<E>>, R> {
    match require_execution(reply, missing) {
        Ok(executed) => Ok(Some(executed)),
        Err(reason) => Err(reason),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !(source is Pinned) ==> call_requires(missing, ()),
    ensures match source {
        ReadSource::Pinned(basis) => out == Ok(basis),
        ReadSource::Fresh | ReadSource::Declared(_) | ReadSource::Staged(_) =>
            out matches Err(reason) && call_ensures(missing, (), reason),
    },
))]
pub(super) fn require_pin<D, P, W, E, F: FnOnce() -> E>(source: ReadSource<D, P, W>, missing: F) -> Result<P, E> {
    match pinned_basis(source) {
        Some(retained) => Ok(retained),
        None => Err(missing()),
    }
}

/// Application failure takes precedence over losing the transaction's buffer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires applied is Ok && buffer is None ==> call_requires(stopped, ()),
    ensures match applied {
        Err(reason) => out == Err(reason),
        Ok(rows) => match buffer {
            Some(target) => out == Ok((target, rows)),
            None => out matches Err(reason) && call_ensures(stopped, (), reason),
        },
    },
))]
pub(super) fn buffer_after_apply<B, T, E, F: FnOnce() -> E>(
    applied: Result<T, E>, buffer: Option<B>, stopped: F,
) -> Result<(B, T), E> {
    match (applied, buffer) {
        (Err(reason), _) => Err(reason),
        (Ok(rows), Some(target)) => Ok((target, rows)),
        (Ok(_), None) => Err(stopped()),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires recorded matches Some(at) ==> call_requires(attach, (error, at)),
    ensures match recorded {
        None => out == error,
        Some(at) => call_ensures(attach, (error, at), out),
    },
))]
pub(super) fn recorded_error<E, T, F: FnOnce(E, T) -> E>(error: E, recorded: Option<T>, attach: F) -> E {
    match recorded {
        Some(at) => attach(error, at),
        None => error,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if !schema { Err(missing) } else if key is Some { Err(retry) } else { Ok(()) },
))]
pub(super) fn returning_permission<K, E>(schema: bool, key: Option<K>, missing: E, retry: E) -> Result<(), E> {
    returning_access(schema, key.is_some(), missing, retry)
}

/// Only the last buffered entry can absorb an incoming operation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires last matches Some(entry) ==> call_requires(merge, (entry, operation)),
    ensures match last {
        None => out == Ok(Some(operation)),
        Some(entry) => call_ensures(merge, (entry, operation), out),
    },
))]
pub(super) fn append_operation<B, T, E, F: FnOnce(B, T) -> Result<Option<T>, E>>(
    last: Option<B>, operation: T, merge: F,
) -> Result<Option<T>, E> {
    match last {
        None => Ok(Some(operation)),
        Some(entry) => merge(entry, operation),
    }
}

/// A missing floor has no token. A present floor keeps the encoder's refusal or token.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires floor matches Some(held) ==> call_requires(encode, (held,)),
    ensures match floor {
        None => out == Ok(None),
        Some(held) => call_ensures(encode, (held,), out),
    },
))]
pub(super) fn encoded_floor<T, U, E, F: FnOnce(T) -> Result<Option<U>, E>>(
    floor: Option<T>, encode: F,
) -> Result<Option<U>, E> {
    match floor {
        Some(held) => encode(held),
        None => Ok(None),
    }
}

/// Pruning and restoring both release an empty floor and propagate any reservation failure.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !empty ==> call_requires(charge, (floor,)),
    ensures
        empty ==> out == Ok(None),
        !empty ==> match out {
            Ok(Some(held)) => call_ensures(charge, (floor,), Ok::<U, E>(held)),
            Ok(None) => false,
            Err(reason) => call_ensures(charge, (floor,), Err::<U, E>(reason)),
        },
))]
pub(super) fn charge_floor<T, U, E, F: FnOnce(T) -> Result<U, E>>(
    empty: bool, floor: T, charge: F,
) -> Result<Option<U>, E> {
    match super::session_state_step::retained_floor(empty, floor) {
        None => Ok(None),
        Some(kept) => match charge(kept) {
            Ok(held) => Ok(Some(held)),
            Err(reason) => Err(reason),
        },
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Parameter<T> {
    Zone(T),
    Setting(Option<T>),
}

/// Only RESET TIME ZONE needs the original zone before dispatch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires timezone && value is None ==> call_requires(initial, ()),
    ensures
        !timezone ==> out == Parameter::Setting(value),
        timezone ==> match value {
            Some(zone) => out == Parameter::Zone(zone),
            None => out matches Parameter::Zone(zone) && call_ensures(initial, (), zone),
        },
))]
pub(super) fn parameter_target<T, F: FnOnce() -> T>(timezone: bool, value: Option<T>, initial: F) -> Parameter<T> {
    if timezone {
        Parameter::Zone(requested_zone(value, initial))
    } else {
        Parameter::Setting(value)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match judgement {
        Some(Err(_)) => out == Some(FailedBy::Snapshot),
        Some(Ok(())) | None => out is None,
    },
))]
pub(super) fn snapshot_failure<E>(judgement: Option<Result<(), E>>) -> Option<FailedBy> {
    if super::session_state_step::snapshot_refused(judgement) { Some(FailedBy::Snapshot) } else { None }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Submission<W> {
    Commit(W),
    Schedule,
}

/// A staged transaction must commit through its own open writer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match open {
        Some(writer) => out == Submission::Commit(writer),
        None => out is Schedule,
    },
))]
pub(super) fn submission_route<W>(open: Option<W>) -> Submission<W> {
    match open {
        Some(writer) => Submission::Commit(writer),
        None => Submission::Schedule,
    }
}

/// Only a refused declaration rolls back the transaction just opened.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match configured {
        Ok(()) => out is Ok,
        Err(reason) => out == Err((session, reason)),
    },
))]
pub(super) fn begin_result<S, E>(configured: Result<(), E>, session: S) -> Result<(), (S, E)> {
    match configured {
        Ok(()) => Ok(()),
        Err(reason) => Err((session, reason)),
    }
}

/// A dropped write must fail its transaction until staging has settled.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if under_way { Some(session) } else { None },
))]
pub(super) fn interrupted_stage<S>(under_way: bool, session: S) -> Option<S> {
    if under_way { Some(session) } else { None }
}

/// Both RETURNING and failure recovery consult only the current writer's key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match writer { Some(key) => key, None => None },
))]
pub(super) fn writer_key<K>(writer: Option<Option<K>>) -> Option<K> {
    match writer {
        Some(client_key) => client_key,
        None => None,
    }
}

/// Keep the scope flag, the key on the refusal and the recorded ID consistent.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 <==> scoped && (found is Unread || found == (Found::Decided { committed: true })),
    out.1 == if out.0 { Key::Uncompared } else { Key::Absent },
    out.2 == if out.0 { recorded } else { None },
))]
pub(super) fn failed_key<T>(scoped: bool, found: Found, recorded: Option<T>) -> (bool, Key, Option<T>) {
    let (open, report) = failed_lookup(scoped, found, recorded);
    (open, unasked(open), report)
}

/// A restore can release only the placed cut named by the refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires placement matches Ok(Some(cut)) ==> call_requires(named, (cut,)),
    ensures match placement {
        Ok(Some(cut)) => (out == Some(cut) && call_ensures(named, (cut,), true))
            || (out is None && call_ensures(named, (cut,), false)),
        Ok(None) | Err(_) => out is None,
    },
))]
pub(super) fn released_cut<C: Copy, E, F: FnOnce(C) -> bool>(placement: Result<Option<C>, E>, named: F) -> Option<C> {
    match super::session_state_step::placed_cut(placement) {
        Some(cut) => if named(cut) { Some(cut) } else { None },
        None => None,
    }
}

/// A refused commit restores the pre-transaction settings and preserves the refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match access {
        Ok(()) => out == Ok((before, now)),
        Err(reason) => out == Err((before, reason)),
    },
))]
pub(super) fn commit_access<S, E>(access: Result<(), E>, before: S, now: S) -> Result<(S, S), (S, E)> {
    use super::end_step::{Ended, stand_after};
    match access {
        Ok(()) => Ok((before, now)),
        Err(reason) => Err((stand_after(before, now, Ended::RolledBack), reason)),
    }
}
