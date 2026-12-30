//! Pure verified decision steps for `session/state.rs`.
//!
//! Covers transaction characteristic transitions, staged write opening/retry decisions,
//! key-lookup failure handling, snapshot pinning dispatch, commit/submit outcome classification,
//! and settings/image admission gates.
//!
//! `verification/verus/infra_engine_steps` mounts this file and Cargo Verus checks it in-place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a `SET TRANSACTION` access declaration requires an unpinned (live) clock.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == declares_read_write,
))]
pub fn characteristics_needs_live_clock(declares_read_write: bool) -> bool {
    declares_read_write
}

/// Whether `SET TRANSACTION` is a no-op because neither access mode nor timezone changes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!has_access && timezone_unchanged),
))]
pub fn characteristics_is_noop(has_access: bool, timezone_unchanged: bool) -> bool {
    !has_access && timezone_unchanged
}

/// Next `key_open` flag after applying `SET TRANSACTION` characteristics.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (prev_key_open || (is_read_write && declares_key)),
))]
pub fn next_key_open(prev_key_open: bool, is_read_write: bool, declares_key: bool) -> bool {
    prev_key_open || (is_read_write && declares_key)
}

/// Where `set_characteristics` writes the updated transaction state.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CharacteristicsTarget {
    ReplaceTxn,
    UpdateScope,
    OpenFromScope,
}

/// Selects whether `set_characteristics` installs a new `TxnState`, updates the open scope, or opens a fresh transaction.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is ReplaceTxn <==> has_next_txn,
        out is UpdateScope <==> !has_next_txn && has_open_scope,
        out is OpenFromScope <==> !has_next_txn && !has_open_scope,
))]
pub fn characteristics_target(has_next_txn: bool, has_open_scope: bool) -> CharacteristicsTarget {
    if has_next_txn {
        CharacteristicsTarget::ReplaceTxn
    } else if has_open_scope {
        CharacteristicsTarget::UpdateScope
    } else {
        CharacteristicsTarget::OpenFromScope
    }
}

/// Effective boolean `asynchronous` option after applying an optional override.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match updated { Some(v) => v, None => false },
))]
pub fn effective_async_flag(updated: Option<bool>) -> bool {
    match updated {
        Some(v) => v,
        None => false,
    }
}

/// Classification of a writer key lookup after a staged write fails.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyLookupClass {
    Nothing,
    Decided { committed: bool },
    Unread,
}

/// Classifies the result of `look_key_up` into the key-doubt `Found` vocabulary.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Nothing <==> ((is_ok && !has_result) || (!is_ok && not_applied)),
        out is Decided <==> (is_ok && has_result),
        out matches KeyLookupClass::Decided { committed: c } ==> c == committed,
        out is Unread <==> (!is_ok && !not_applied),
))]
pub fn classify_key_lookup(
    is_ok: bool,
    has_result: bool,
    committed: bool,
    not_applied: bool,
) -> KeyLookupClass {
    if is_ok {
        if has_result {
            KeyLookupClass::Decided { committed }
        } else {
            KeyLookupClass::Nothing
        }
    } else if not_applied {
        KeyLookupClass::Nothing
    } else {
        KeyLookupClass::Unread
    }
}

/// Whether a failed write attaches `recorded-tx-id` context to the returned anomaly.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (has_recorded && key_open),
))]
pub fn attach_recorded_tx_id(has_recorded: bool, key_open: bool) -> bool {
    has_recorded && key_open
}

/// Source of the statement clock instant during snapshot pinning.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PinClockSource {
    SessionClock,
    OptionClock,
    FreshQueryInstant,
}

/// Selects the clock instant source for `pin_mode` (session clock takes precedence over option clock).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is SessionClock <==> has_session_clock,
        out is OptionClock <==> !has_session_clock && has_option_clock,
        out is FreshQueryInstant <==> !has_session_clock && !has_option_clock,
))]
pub fn pin_clock_source(has_session_clock: bool, has_option_clock: bool) -> PinClockSource {
    if has_session_clock {
        PinClockSource::SessionClock
    } else if has_option_clock {
        PinClockSource::OptionClock
    } else {
        PinClockSource::FreshQueryInstant
    }
}

/// How `pin_mode` obtains the snapshot basis from the service.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PinFetchAction {
    TokenOnly,
    FreshPrepare { default_sql_clock: bool },
    FreshSnapshot { default_sql_clock: bool },
}

/// Decides whether `pin_mode` skips snapshot capture (token), prepares, or captures a fresh snapshot.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is TokenOnly <==> is_token,
        out is FreshPrepare <==> (!is_token && prepare_only),
        out matches PinFetchAction::FreshPrepare { default_sql_clock: d } ==> d == is_newest,
        out is FreshSnapshot <==> (!is_token && !prepare_only),
        out matches PinFetchAction::FreshSnapshot { default_sql_clock: d } ==> d == is_newest,
))]
pub fn pin_fetch_action(
    is_token: bool,
    is_newest: bool,
    prepare_only: bool,
) -> PinFetchAction {
    if is_token {
        PinFetchAction::TokenOnly
    } else if prepare_only {
        PinFetchAction::FreshPrepare {
            default_sql_clock: is_newest,
        }
    } else {
        PinFetchAction::FreshSnapshot {
            default_sql_clock: is_newest,
        }
    }
}

/// Dispatch step inside `opened_read_basis`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadBasisDispatch {
    ReadStaged,
    ReusePinned,
    PinFresh,
}

/// Decides whether `opened_read_basis` reads staged writes, reuses a pinned snapshot, or pins anew.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is ReadStaged <==> is_staged,
        out is ReusePinned <==> !is_staged && is_pinned,
        out is PinFresh <==> !is_staged && !is_pinned,
))]
pub fn read_basis_dispatch(is_staged: bool, is_pinned: bool) -> ReadBasisDispatch {
    if is_staged {
        ReadBasisDispatch::ReadStaged
    } else if is_pinned {
        ReadBasisDispatch::ReusePinned
    } else {
        ReadBasisDispatch::PinFresh
    }
}

/// Where `opened_read_basis` retains a newly pinned snapshot when `at == ReadAt::Fixed`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FixedPinTarget {
    NoRetain,
    OpenNewPinned,
    UpdateReadingPin,
}

/// Decides whether a newly pinned basis is discarded, opens a pinned read txn, or updates an open reading txn.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is NoRetain <==> !is_fixed,
        out is OpenNewPinned <==> is_fixed && !txn_open,
        out is UpdateReadingPin <==> is_fixed && txn_open,
))]
pub fn fixed_pin_target(is_fixed: bool, txn_open: bool) -> FixedPinTarget {
    if !is_fixed {
        FixedPinTarget::NoRetain
    } else if !txn_open {
        FixedPinTarget::OpenNewPinned
    } else {
        FixedPinTarget::UpdateReadingPin
    }
}

/// Action to apply a staged operation against the open write transaction.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StageApplyAction {
    StoppedWriting,
    ApplyReturning,
    ApplyPlain,
    MissingOpenForReturning,
    NoOpUnopened,
}

/// Selects how `stage_whole` applies an operation based on write state, open snapshot, and `RETURNING`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is StoppedWriting <==> !is_writing,
        out is ApplyReturning <==> is_writing && has_open && returning,
        out is ApplyPlain <==> is_writing && has_open && !returning,
        out is MissingOpenForReturning <==> is_writing && !has_open && returning,
        out is NoOpUnopened <==> is_writing && !has_open && !returning,
))]
pub fn stage_apply_action(
    is_writing: bool,
    has_open: bool,
    returning: bool,
) -> StageApplyAction {
    if !is_writing {
        StageApplyAction::StoppedWriting
    } else if has_open {
        if returning {
            StageApplyAction::ApplyReturning
        } else {
            StageApplyAction::ApplyPlain
        }
    } else if returning {
        StageApplyAction::MissingOpenForReturning
    } else {
        StageApplyAction::NoOpUnopened
    }
}

/// Whether `stage_whole` retries a failed optimistic write by reopening at a linearizable basis.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!confirmed_first && apply_failed && !work_cancelled && confirm_reopen),
))]
pub fn should_retry_linearizable(
    confirmed_first: bool,
    apply_failed: bool,
    work_cancelled: bool,
    confirm_reopen: bool,
) -> bool {
    !confirmed_first && apply_failed && !work_cancelled && confirm_reopen
}

/// Reply class produced by a writer submission for `last_decision`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SubmitReplyClass {
    Decided,
    NotApplied,
    Unknown,
}

/// Classifies a writer submission outcome into `Decided`, `NotApplied`, or `Unknown`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Decided <==> is_ok,
        out is NotApplied <==> !is_ok && not_applied,
        out is Unknown <==> !is_ok && !not_applied,
))]
pub fn classify_submit_reply(is_ok: bool, not_applied: bool) -> SubmitReplyClass {
    if is_ok {
        SubmitReplyClass::Decided
    } else if not_applied {
        SubmitReplyClass::NotApplied
    } else {
        SubmitReplyClass::Unknown
    }
}

/// Whether `submit_to` fills in the session timezone because `options.default_tz` is empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == default_tz_empty,
))]
pub fn submit_needs_default_tz(default_tz_empty: bool) -> bool {
    default_tz_empty
}

/// Coarse transaction phase used to dispatch `end_by_commit`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommitPhase {
    Idle,
    Reading,
    Failed,
    Writing,
}

/// Action taken by `end_by_commit` on the session's current transaction state.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommitAction {
    ReturnNoTransaction,
    FinishRead,
    FailOvertaken,
    FailAborted,
    CommitWrite,
}

/// Selects how `end_by_commit` finishes the transaction according to its phase and overtaken state.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is ReturnNoTransaction <==> phase is Idle,
        out is FinishRead <==> phase is Reading,
        out is FailOvertaken <==> phase is Failed && overtaken,
        out is FailAborted <==> phase is Failed && !overtaken,
        out is CommitWrite <==> phase is Writing,
))]
pub fn commit_action(phase: CommitPhase, overtaken: bool) -> CommitAction {
    match phase {
        CommitPhase::Idle => CommitAction::ReturnNoTransaction,
        CommitPhase::Reading => CommitAction::FinishRead,
        CommitPhase::Failed => {
            if overtaken {
                CommitAction::FailOvertaken
            } else {
                CommitAction::FailAborted
            }
        }
        CommitPhase::Writing => CommitAction::CommitWrite,
    }
}

/// Resolves whether a write transaction commits asynchronously given an optional explicit mode.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match explicit_async { Some(v) => v, None => option_async },
))]
pub fn resolve_commit_async(explicit_async: Option<bool>, option_async: bool) -> bool {
    match explicit_async {
        Some(v) => v,
        None => option_async,
    }
}

/// Whether a session database change is permitted (`replace_settings`).
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DatabaseChangeGate {
    SameDatabase,
    RejectNotIdle,
    Rebind,
}

/// Permits database rebinding only when the database changed and neither a transaction nor a unit is open.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is SameDatabase <==> same_database,
        out is RejectNotIdle <==> !same_database && (txn_open || has_unit),
        out is Rebind <==> !same_database && !txn_open && !has_unit,
))]
pub fn database_change_gate(
    same_database: bool,
    txn_open: bool,
    has_unit: bool,
) -> DatabaseChangeGate {
    if same_database {
        DatabaseChangeGate::SameDatabase
    } else if txn_open || has_unit {
        DatabaseChangeGate::RejectNotIdle
    } else {
        DatabaseChangeGate::Rebind
    }
}

/// Whether `write_session_operation` submits immediately as a standalone autocommit transaction.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (auto_commit && !txn_open),
))]
pub fn executes_as_autocommit(auto_commit: bool, txn_open: bool) -> bool {
    auto_commit && !txn_open
}

/// Precheck before staging a `RETURNING` DML statement.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReturningGate {
    MissingSchema,
    HasRetryKey,
    Proceed,
}

/// Refuses `RETURNING` statements that lack a prepared schema or run in a client-keyed transaction.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is MissingSchema <==> !has_schema,
        out is HasRetryKey <==> has_schema && has_client_key,
        out is Proceed <==> has_schema && !has_client_key,
))]
pub fn returning_gate(has_schema: bool, has_client_key: bool) -> ReturningGate {
    if !has_schema {
        ReturningGate::MissingSchema
    } else if has_client_key {
        ReturningGate::HasRetryKey
    } else {
        ReturningGate::Proceed
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> payload + 128 > usize::MAX,
    out matches Some(total) ==> total == payload + 128,
))]
pub(super) fn retained_bytes(payload: usize) -> Option<usize> {
    payload.checked_add(128)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (held + additional > usize::MAX || (held + additional) * entry_bytes + 128 > usize::MAX),
    out matches Some(total) ==> total == (held + additional) * entry_bytes + 128,
))]
pub(super) fn floor_bytes(held: usize, additional: usize, entry_bytes: usize) -> Option<usize> {
    let Some(entries) = held.checked_add(additional) else { return None };
    let Some(payload) = entries.checked_mul(entry_bytes) else { return None };
    retained_bytes(payload)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> payload + 2 * slot + 128 > usize::MAX,
    out matches Some(total) ==> total == payload + 2 * slot + 128,
))]
pub(super) fn buffered_bytes(payload: usize, slot: usize) -> Option<usize> {
    let Some(slots) = slot.checked_mul(2) else { return None };
    let Some(bytes) = payload.checked_add(slots) else { return None };
    retained_bytes(bytes)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> id < 0,
    out matches Some(position) ==> position as int == id as int,
))]
pub(super) fn submitted_position(id: i64) -> Option<u64> {
    if id < 0 { None } else { Some(id as u64) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !current && requested,
))]
pub(super) fn commit_before_switch(current: bool, requested: bool) -> bool {
    requested && !current
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    declared is Some ==> out == declared,
    declared is None ==> out == previous,
))]
pub(super) fn write_key<K>(declared: Option<K>, previous: Option<K>) -> Option<K> {
    match declared {
        Some(key) => Some(key),
        None => previous,
    }
}

/// Only an open scope can carry an unresolved client key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> scoped == Some(true)))]
pub(super) fn unresolved_key(scoped: Option<bool>) -> bool {
    matches!(scoped, Some(true))
}

/// A transaction's pinned floor takes precedence over a later session floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    pinned is Some ==> out == pinned,
    pinned is None ==> out == session,
))]
pub(super) fn read_floor<T>(pinned: Option<T>, session: Option<T>) -> Option<T> {
    match pinned {
        Some(floor) => Some(floor),
        None => session,
    }
}

/// A supplied setting wins even when it is the empty string.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    supplied matches Some(value) ==> out == value,
    supplied is None ==> out == default_value,
))]
pub(super) fn setting_or<'a>(supplied: Option<&'a str>, default_value: &'a str) -> &'a str {
    match supplied {
        Some(value) => value,
        None => default_value,
    }
}

/// SHOW reports the current transaction when open and the next transaction otherwise.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (txn_open && current) || (!txn_open && next),
))]
pub(super) fn reported_read_only(txn_open: bool, current: bool, next: bool) -> bool {
    if txn_open { current } else { next }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !txn_open && !has_baseline,
))]
pub(super) fn start_unit(txn_open: bool, has_baseline: bool) -> bool {
    !txn_open && !has_baseline
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) enum SettingsChange {
    RefuseClock,
    CheckZone,
    Apply,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is RefuseClock <==> clock_changes && txn_open,
    out is CheckZone <==> named_zone && !(clock_changes && txn_open),
    out is Apply <==> !named_zone && !(clock_changes && txn_open),
))]
pub(super) fn settings_change(clock_changes: bool, txn_open: bool, named_zone: bool) -> SettingsChange {
    if clock_changes && txn_open {
        SettingsChange::RefuseClock
    } else if named_zone {
        SettingsChange::CheckZone
    } else {
        SettingsChange::Apply
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> !txn_open,
    out is Err <==> txn_open,
))]
pub(super) fn image_gate(txn_open: bool) -> Result<(), ()> {
    if txn_open { Err(()) } else { Ok(()) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    authorized ==> out == held,
    !authorized ==> out is None,
))]
pub(super) fn portable_floor<T>(authorized: bool, held: Option<T>) -> Option<T> {
    if authorized { held } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match (capture, floor) {
        (Some(c), Some(f)) => out == Some((c, f)),
        _ => out is None,
    },
))]
pub(super) fn capture_check<C, F>(capture: Option<C>, floor: Option<F>) -> Option<(C, F)> {
    match (capture, floor) {
        (Some(c), Some(f)) => Some((c, f)),
        _ => None,
    }
}

/// Only an identity setting naming the connected user can be elided.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (identity && same_user),
))]
pub(super) fn own_identity(identity: bool, same_user: bool) -> bool {
    identity && same_user
}

/// Either a newly named key or an unresolved transaction key survives a refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> (!named && !unresolved),
))]
pub(super) fn key_at_risk(named: bool, unresolved: bool) -> bool {
    named || unresolved
}

/// A failed placement cannot identify a floor to forget.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match placement {
        Ok(cut) => out == cut,
        Err(_) => out is None,
    },
))]
pub(super) fn placed_cut<T, E>(placement: Result<Option<T>, E>) -> Option<T> {
    match placement {
        Ok(cut) => cut,
        Err(_) => None,
    }
}

/// A missing held read needs no judgement.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match judgement {
        Some(answer) => out == (answer is Err),
        None => !out,
    },
))]
pub(super) fn snapshot_refused<E>(judgement: Option<Result<(), E>>) -> bool {
    match judgement {
        Some(Err(_)) => true,
        Some(Ok(())) | None => false,
    }
}

/// Explicit commit and rollback share the same mode restriction.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Err <==> auto_commit,
    out is Ok <==> !auto_commit,
))]
pub(super) fn manual_end(auto_commit: bool) -> Result<(), ()> {
    if auto_commit { Err(()) } else { Ok(()) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    committed ==> out is None,
    !committed ==> out == observer,
))]
pub(super) fn failure_observer<T>(committed: bool, observer: Option<T>) -> Option<T> {
    if committed { None } else { observer }
}

/// Charge the fixed basis header and both retained text buffers.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> zone + 256 + token > usize::MAX,
    out matches Some(total) ==> total == zone + 256 + token,
))]
pub(super) fn basis_bytes(zone: usize, token: usize) -> Option<usize> {
    let Some(header) = zone.checked_add(256) else { return None };
    header.checked_add(token)
}

/// Each search path entry owns both its text and a String slot.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> previous + text + slot > usize::MAX,
    out matches Some(total) ==> total == previous + text + slot,
))]
pub(super) fn schema_bytes(previous: usize, text: usize, slot: usize) -> Option<usize> {
    let Some(with_text) = previous.checked_add(text) else { return None };
    with_text.checked_add(slot)
}

/// Snapshot capacity counts allocated instant slots, including unused ones.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> previous + name + capacity * slot + 256 > usize::MAX,
    out matches Some(total) ==> total == previous + name + capacity * slot + 256,
))]
pub(super) fn snapshot_bytes(previous: usize, name: usize, capacity: usize, slot: usize) -> Option<usize> {
    let Some(named) = previous.checked_add(name) else { return None };
    let Some(payload) = capacity.checked_mul(slot) else { return None };
    let Some(with_values) = named.checked_add(payload) else { return None };
    with_values.checked_add(256)
}

/// Settings changed before the implicit unit opened its transaction must also roll back.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    unit matches Some(before) ==> out == before,
    unit is None ==> out == current,
))]
pub(super) fn rollback_baseline<T>(unit: Option<T>, current: T) -> T {
    match unit {
        Some(before) => before,
        None => current,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    use_default ==> out == Some(now),
    !use_default ==> out is None,
))]
pub(super) fn default_sql_instant<T>(use_default: bool, now: T) -> Option<T> {
    if use_default { Some(now) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> !fixed,
    out is Err <==> fixed,
))]
pub(super) fn live_write_clock(fixed: bool) -> Result<(), ()> {
    if fixed { Err(()) } else { Ok(()) }
}

/// Only a failed read with a held floor needs a placement lookup.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match (read, held) {
        (Err(refusal), Some(floor)) => out == Some((refusal, floor)),
        _ => out is None,
    },
))]
pub(super) fn undo_candidate<T, E, F>(read: Result<T, E>, held: Option<F>) -> Option<(E, F)> {
    match (read, held) {
        (Err(refusal), Some(floor)) => Some((refusal, floor)),
        _ => None,
    }
}

/// A merged or pruned floor keeps a reservation only while it has entries.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    empty ==> out is None,
    !empty ==> out == Some(floor),
))]
pub(super) fn retained_floor<T>(empty: bool, floor: T) -> Option<T> {
    if empty { None } else { Some(floor) }
}

/// Only the first statement of an unopened write may create its snapshot.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match unopened {
        Some((options, empty)) => if empty { out == Some(options) } else { out is None },
        None => out is None,
    },
))]
pub(super) fn first_write<T>(unopened: Option<(T, bool)>) -> Option<T> {
    match unopened {
        Some((options, true)) => Some(options),
        Some((_, false)) | None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) enum StatementFailure {
    FailTransaction,
    AbandonUnit,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is FailTransaction <==> txn_open,
    out is AbandonUnit <==> !txn_open,
))]
pub(super) fn statement_failure(txn_open: bool) -> StatementFailure {
    if txn_open { StatementFailure::FailTransaction } else { StatementFailure::AbandonUnit }
}

/// An existing refusal takes precedence over a nested BEGIN.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match usable {
        Err(error) => out == Err(Some(error)),
        Ok(()) => if txn_open { out == Err(None) } else { out is Ok },
    },
))]
pub(super) fn begin_gate<E>(usable: Result<(), E>, txn_open: bool) -> Result<(), Option<E>> {
    match usable {
        Err(error) => Err(Some(error)),
        Ok(()) if txn_open => Err(None),
        Ok(()) => Ok(()),
    }
}

/// Cancellation prevents even the placement check.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Err <==> cancelled,
    out is Ok <==> !cancelled,
))]
pub(super) fn connection_gate(cancelled: bool) -> Result<(), ()> {
    if cancelled { Err(()) } else { Ok(()) }
}

/// A completed refresh keeps its own refusal, distinct from cancellation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match refresh {
        None => out == Err(None),
        Some(Ok(())) => out is Ok,
        Some(Err(error)) => out == Err(Some(error)),
    },
))]
pub(super) fn refresh_result<E>(refresh: Option<Result<(), E>>) -> Result<(), Option<E>> {
    match refresh {
        None => Err(None),
        Some(Ok(())) => Ok(()),
        Some(Err(error)) => Err(Some(error)),
    }
}

/// A clear needs no grant. A replacement needs the successful check for that floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match update {
        None => out == Ok(None),
        Some((floor, Ok(()))) => out == Ok(Some(floor)),
        Some((_, Err(error))) => out == Err(error),
    },
))]
pub(super) fn floor_update<T, E>(update: Option<(T, Result<(), E>)>) -> Result<Option<T>, E> {
    match update {
        None => Ok(None),
        Some((floor, Ok(()))) => Ok(Some(floor)),
        Some((_, Err(error))) => Err(error),
    }
}

/// Repeating the session's own identity clears any override.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match requested {
        None => out is None,
        Some((value, own)) => if own { out is None } else { out == Some(value) },
    },
))]
pub(super) fn parameter_override<T>(requested: Option<(T, bool)>) -> Option<T> {
    match requested {
        Some((value, false)) => Some(value),
        Some((_, true)) | None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) enum StatementClock<T> {
    Pinned(T),
    Observed(T),
}

/// Only an observed clock may be raised to the capture floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match explicit {
        Some(at) => out == StatementClock::Pinned(at),
        None => out == StatementClock::Observed(current),
    },
))]
pub(super) fn statement_clock<T>(explicit: Option<T>, current: T) -> StatementClock<T> {
    match explicit {
        Some(at) => StatementClock::Pinned(at),
        None => StatementClock::Observed(current),
    }
}

/// An unchanged settings object keeps its identity, even inside a transaction.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> unchanged,
    out == Some(DatabaseChangeGate::SameDatabase) <==> !unchanged && same_database,
    out == Some(DatabaseChangeGate::RejectNotIdle) <==> !unchanged && !same_database && (txn_open || unit),
    out == Some(DatabaseChangeGate::Rebind) <==> !unchanged && !same_database && !txn_open && !unit,
))]
pub(super) fn replacement(unchanged: bool, same_database: bool, txn_open: bool, unit: bool) -> Option<DatabaseChangeGate> {
    if unchanged { None } else { Some(database_change_gate(same_database, txn_open, unit)) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) enum SettingsPlan {
    Keep,
    Replace,
    Rebind,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Ok(SettingsPlan::Keep) <==> unchanged,
    out == Ok(SettingsPlan::Replace) <==> !unchanged && same_database,
    out == Ok(SettingsPlan::Rebind) <==> !unchanged && !same_database && !txn_open && !unit,
    out is Err <==> !unchanged && !same_database && (txn_open || unit),
))]
pub(super) fn settings_plan(unchanged: bool, same_database: bool, txn_open: bool, unit: bool) -> Result<SettingsPlan, ()> {
    match replacement(unchanged, same_database, txn_open, unit) {
        None => Ok(SettingsPlan::Keep),
        Some(DatabaseChangeGate::SameDatabase) => Ok(SettingsPlan::Replace),
        Some(DatabaseChangeGate::Rebind) => Ok(SettingsPlan::Rebind),
        Some(DatabaseChangeGate::RejectNotIdle) => Err(()),
    }
}

/// A floor outside this placement contributes no cut. A placement failure still refuses the read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match placed {
        None => out == Ok(None),
        Some(answer) => out == answer,
    },
))]
pub(super) fn pin_floor<T, E>(placed: Option<Result<Option<T>, E>>) -> Result<Option<T>, E> {
    match placed {
        Some(answer) => answer,
        None => Ok(None),
    }
}

/// The same pinned instant determines both the explicit clock and the query time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match session {
        Some(time) => out == Some((Some(time), time)),
        None => match option {
            Some(time) => out == Some((Some(time), time)),
            None => out is None,
        },
    },
))]
pub(super) fn pinned_times<T: Copy>(session: Option<T>, option: Option<T>) -> Option<(Option<T>, T)> {
    use PinClockSource::{FreshQueryInstant, OptionClock, SessionClock};
    let selected = match pin_clock_source(session.is_some(), option.is_some()) {
        SessionClock => session,
        OptionClock => option,
        FreshQueryInstant => None,
    };
    match selected {
        Some(time) => Some((Some(time), time)),
        None => None,
    }
}
