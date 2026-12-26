//! Pure verified decision steps and state machines for `query::context`.
//!
//! Covers operator evidence gating, statement instant mode selection, session
//! and application-name memory reservations, settled-settings no-op checks,
//! one-read error wrapping, lazy catalog opening, delivery judgement routing,
//! and per-row/dual-token cancellation decisions.
//!
//! `verification/verus/w12_qtqtls_steps` mounts this file and `rust/crates/query` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a statement's clock instant is wrapped when constructing `StatementInstant`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum InstantMode {
    Pinned,
    Observed,
}

/// How `QueryContext::ended_by` transforms a terminal query error.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum EndedByAction {
    PassThrough,
    EndRead { sees_every_row: bool },
}

/// Whether a statement's delivery path must consult a `QueryDeliveryGuard`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum DeliveryStep {
    ServeWithGuard,
    ServeDirect,
}

/// Whether operator-level tracing evidence is enabled for a query context.
#[cfg_attr(verus_keep_ghost, verus_spec(active =>
    ensures
        active <==> (has_parent && has_query_tracer),
))]
pub(crate) fn operator_evidence_active(has_parent: bool, has_query_tracer: bool) -> bool {
    has_parent && has_query_tracer
}

/// Selects pinned vs observed statement instant mode.
#[cfg_attr(verus_keep_ghost, verus_spec(mode =>
    ensures
        pinned ==> (mode is Pinned),
        !pinned ==> (mode is Observed),
))]
pub(crate) fn statement_instant_mode(pinned: bool) -> InstantMode {
    if pinned {
        InstantMode::Pinned
    } else {
        InstantMode::Observed
    }
}

/// Computes `mib * 1_048_576` bytes for a session memory budget, or `None` on overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> (total as int == mib as int * 1_048_576),
        out is None ==> (mib as int * 1_048_576 > usize::MAX as int),
))]
pub(crate) fn session_budget_bytes(mib: usize) -> Option<usize> {
    mib.checked_mul(1_048_576)
}

/// Computes `name_len + 64` bytes to reserve for a traced application name, or `None` on overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> (total as int == name_len as int + 64),
        out is None ==> (name_len as int + 64 > usize::MAX as int),
))]
pub(crate) fn application_name_reservation_bytes(name_len: usize) -> Option<usize> {
    name_len.checked_add(64)
}

/// Whether the query start path should reserve memory for a traced application name.
#[cfg_attr(verus_keep_ghost, verus_spec(reserve =>
    ensures
        reserve <==> (has_query_tracer && has_name),
))]
pub(crate) fn should_reserve_application_name(has_query_tracer: bool, has_name: bool) -> bool {
    has_query_tracer && has_name
}

/// Whether a `StatementSettings` update is a complete no-op.
#[cfg_attr(verus_keep_ghost, verus_spec(noop =>
    ensures
        noop <==> (!has_clock && !has_cap && !clears_token),
))]
pub(crate) fn statement_settings_noop(has_clock: bool, has_cap: bool, clears_token: bool) -> bool {
    !has_clock && !has_cap && !clears_token
}

/// Decides whether `ended_by` passes the error through or maps it as a one-read terminal error.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        !one_read ==> (action is PassThrough),
        one_read ==> (action == EndedByAction::EndRead { sees_every_row: unrestricted }),
))]
pub(crate) fn ended_by_action(one_read: bool, unrestricted: bool) -> EndedByAction {
    if !one_read {
        EndedByAction::PassThrough
    } else {
        EndedByAction::EndRead { sees_every_row: unrestricted }
    }
}

/// Whether a stored scan's database must be queued for lazy partition opening.
#[cfg_attr(verus_keep_ghost, verus_spec(open =>
    ensures
        open <==> (has_database && !already_opened),
))]
pub(crate) fn database_needs_open(has_database: bool, already_opened: bool) -> bool {
    has_database && !already_opened
}

/// Whether `open_statement` collected any unopened databases to open.
#[cfg_attr(verus_keep_ghost, verus_spec(has_work =>
    ensures
        has_work <==> (table_count > 0),
))]
pub(crate) fn has_tables_to_open(table_count: usize) -> bool {
    table_count > 0
}

/// Routes delivery checks between guarded judgement and direct unguarded execution.
#[cfg_attr(verus_keep_ghost, verus_spec(step =>
    ensures
        is_judged ==> (step is ServeWithGuard),
        !is_judged ==> (step is ServeDirect),
))]
pub(crate) fn delivery_step(is_judged: bool) -> DeliveryStep {
    if is_judged {
        DeliveryStep::ServeWithGuard
    } else {
        DeliveryStep::ServeDirect
    }
}

/// Whether `check_cancelled_at` must check cancellation at `index` (every 1024th row).
#[cfg_attr(verus_keep_ghost, verus_spec(due =>
    ensures
        due <==> (index % 1024 == 0),
))]
pub(crate) fn check_cancelled_due_at(index: usize) -> bool {
    index % 1024 == 0
}

/// Whether either the statement token or its owner token has been cancelled.
#[cfg_attr(verus_keep_ghost, verus_spec(cancelled =>
    ensures
        cancelled <==> (query_cancelled || owner_cancelled),
))]
pub(crate) fn cancellation_triggered(query_cancelled: bool, owner_cancelled: bool) -> bool {
    query_cancelled || owner_cancelled
}
