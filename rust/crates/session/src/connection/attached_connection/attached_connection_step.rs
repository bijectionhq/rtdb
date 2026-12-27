//! Pure verified decision steps and state machines for `rtdb-session::connection::attached_connection`.
//!
//! Covers writable-session admission, snapshot-token issuance and restoration checking,
//! read-selector source routing, key-lookup receipt sourcing, reopen continuation
//! admission, linearizable inspection detection, await-token encoding,
//! open-placement vacancy checking, submission-basis checks, scheduled placement mode,
//! and linearizable no-writer error mapping.
//!
//! `verification/verus/w12_csde_steps` mounts this file and `rust/crates/session` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Source of the `ReadSelector` chosen when opening a log SQL capture.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SelectorSourceKind {
    RestoredToken,
    ExplicitSelector,
    AsOfTime,
}

/// Source of the receipt returned by `Node::look_key_up`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum LookupReceiptSource {
    Elsewhere,
    OwnLedger,
}

/// How `SessionPlacement::submit_scheduled` obtains its target attachment.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ScheduledPlacementMode {
    SessionOwn,
    AdmitTarget,
}

/// Whether `Node::may_write` admits opening a write transaction on the attachment.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (node_writable && db_writable && auth_ok),
))]
pub fn may_write_admitted(node_writable: bool, db_writable: bool, auth_ok: bool) -> bool {
    node_writable && db_writable && auth_ok
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: token_of_statement = RTDB.Query.ExplicitSession.rejectsSnapshot
pub open spec fn restored_token_rejected_spec(restored: bool, matches_read: bool) -> bool {
    restored && !matches_read
}

// lean-link: token_of_statement = RTDB.Query.ExplicitSession.issuesSnapshot
pub open spec fn caller_issues_snapshot_token_spec(session: bool, unrestricted: bool, captured: bool, keys: bool) -> bool {
    session && unrestricted && captured && keys
}
}

/// Whether a restored snapshot token fails to match the admitted database cut and history.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == restored_token_rejected_spec(has_restored, token_names_admitted),
        out <==> (has_restored && !token_names_admitted),
))]
pub fn restored_token_rejected(has_restored: bool, token_names_admitted: bool) -> bool {
    has_restored && !token_names_admitted
}

/// Whether a captured session read issues a snapshot token for later resumption.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == caller_issues_snapshot_token_spec(is_session_caller, unrestricted, has_read_and_history, has_keyring),
        out <==> (is_session_caller && unrestricted && has_read_and_history && has_keyring),
))]
pub fn caller_issues_snapshot_token(
    is_session_caller: bool,
    unrestricted: bool,
    has_read_and_history: bool,
    has_keyring: bool,
) -> bool {
    is_session_caller && unrestricted && has_read_and_history && has_keyring
}

/// Selects the source of the `ReadSelector` used when opening a log SQL capture.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        has_restored ==> (out is RestoredToken),
        (!has_restored && has_explicit_selector) ==> (out is ExplicitSelector),
        (!has_restored && !has_explicit_selector) ==> (out is AsOfTime),
))]
pub fn selector_source_kind(
    has_restored: bool,
    has_explicit_selector: bool,
) -> SelectorSourceKind {
    if has_restored {
        SelectorSourceKind::RestoredToken
    } else if has_explicit_selector {
        SelectorSourceKind::ExplicitSelector
    } else {
        SelectorSourceKind::AsOfTime
    }
}

/// Decides whether `Node::look_key_up` answers from a resolved origin receipt or queries the own ledger.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        has_elsewhere ==> (out is Elsewhere),
        !has_elsewhere ==> (out is OwnLedger),
))]
pub fn lookup_receipt_source(has_elsewhere: bool) -> LookupReceiptSource {
    if has_elsewhere {
        LookupReceiptSource::Elsewhere
    } else {
        LookupReceiptSource::OwnLedger
    }
}

/// Whether a reopened attachment continues the session's token and remains read-authorized.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (generation_continues && read_authorized),
))]
pub fn reopen_continues_admitted(generation_continues: bool, read_authorized: bool) -> bool {
    generation_continues && read_authorized
}

/// Whether `inspection_context` opens a linearizable selector (no existing capture or resume token).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!has_capture && !has_resume_token),
))]
pub fn inspection_is_linearizable(has_capture: bool, has_resume_token: bool) -> bool {
    !has_capture && !has_resume_token
}

/// Whether `encode_await_token` produces a non-empty token string.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!floor_empty && mapped_count > 0usize),
))]
pub fn encoded_await_token_present(floor_empty: bool, mapped_count: usize) -> bool {
    !floor_empty && mapped_count > 0
}

/// Whether `check_open` accepts the session as open (attached, or vacant while reopening its own tenure).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (attached_ok || (catalog_absent && reopens_tenure)),
))]
pub fn check_open_vacant_reopen(
    attached_ok: bool,
    catalog_absent: bool,
    reopens_tenure: bool,
) -> bool {
    attached_ok || (catalog_absent && reopens_tenure)
}

/// Whether `check_submission_basis` must verify the session's current attachment.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_floor && same_database),
))]
pub fn submission_basis_checks_attachment(has_floor: bool, same_database: bool) -> bool {
    has_floor && same_database
}

/// Selects whether `submit_scheduled` reuses the session's own placement or admits a foreign target.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        same_database ==> (out is SessionOwn),
        !same_database ==> (out is AdmitTarget),
))]
pub fn scheduled_placement_mode(same_database: bool) -> ScheduledPlacementMode {
    if same_database {
        ScheduledPlacementMode::SessionOwn
    } else {
        ScheduledPlacementMode::AdmitTarget
    }
}

/// Whether `open_log_sql` maps a `NoWriter` error on a linearizable read to `lost_placement`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_linearizable && is_no_writer),
))]
pub fn log_sql_lost_placement(is_linearizable: bool, is_no_writer: bool) -> bool {
    is_linearizable && is_no_writer
}

/// Cancellation and deadline expiry both rule out another admission attempt.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> result == Some(Ok(true))))]
pub(super) fn reopen_completed<E>(result: Option<Result<bool, E>>) -> bool {
    match result {
        Some(Ok(settled)) => settled,
        Some(Err(_)) | None => false,
    }
}

#[cfg(test)]
#[test]
fn reopening_requires_a_settled_wait_before_cancellation_or_timeout() {
    assert!(!reopen_completed::<()>(None));
    assert!(!reopen_completed(Some(Err(()))));
    assert!(!reopen_completed::<()>(Some(Ok(false))));
    assert!(reopen_completed::<()>(Some(Ok(true))));
}
