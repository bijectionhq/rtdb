//! Pure Verus-verified decision predicates for `tx/src/model.rs`.
//!
//! `verification/verus/w12_ta_steps` mounts this file and `rust/crates/tx` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Resolution kind for a native row cell value.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CellKind {
    Literal,
    TxTime,
    TxBasis,
}

/// Classification of reservation refusals into static-message vs dynamic-payload forms.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ReservationRefusalForm {
    StaticCode,
    StockExhausted,
    Restored,
    Succeeded,
}

/// Whether `FencePremises` carries neither claims nor an expected incarnation.
#[cfg_attr(verus_keep_ghost, verus_spec(empty =>
    ensures
        empty == (claims_len == 0usize && !has_expected_incarnation),
))]
pub fn fence_premises_empty(claims_len: usize, has_expected_incarnation: bool) -> bool {
    claims_len == 0 && !has_expected_incarnation
}

/// Whether a cut at `position` lies strictly below the shared answer floor `floor`.
#[cfg_attr(verus_keep_ghost, verus_spec(passed =>
    ensures
        passed == (position < floor),
))]
pub fn answer_floor_passed(position: u64, floor: u64) -> bool {
    position < floor
}

/// Whether a reservation refusal tag belongs to a static-code refusal or a structured payload refusal.
///
/// Tag mapping:
/// - `0..=4`: Disabled / Footprint / SequenceExhausted / InvalidTicket / Expired -> `StaticCode`
/// - `5`: StockExhausted -> `StockExhausted`
/// - `6`: Restored -> `Restored`
/// - `_`: Succeeded -> `Succeeded`
#[cfg_attr(verus_keep_ghost, verus_spec(form =>
    ensures
        form is StaticCode <==> tag <= 4u8,
        form is StockExhausted <==> tag == 5u8,
        form is Restored <==> tag == 6u8,
        form is Succeeded <==> tag > 6u8,
))]
pub fn reservation_refusal_form(tag: u8) -> ReservationRefusalForm {
    if tag <= 4 {
        ReservationRefusalForm::StaticCode
    } else if tag == 5 {
        ReservationRefusalForm::StockExhausted
    } else if tag == 6 {
        ReservationRefusalForm::Restored
    } else {
        ReservationRefusalForm::Succeeded
    }
}

/// Whether an exhausted reservation stock limit is the `Count` limit rather than `LeaseTime`.
#[cfg_attr(verus_keep_ghost, verus_spec(is_count_limit =>
    ensures
        is_count_limit == is_count,
))]
pub fn stock_exhausted_is_count(is_count: bool) -> bool {
    is_count
}

/// Whether an optional fingerprint input is present and must be mixed into the retry digest.
#[cfg_attr(verus_keep_ghost, verus_spec(bind =>
    ensures
        bind == has_input,
))]
pub fn should_bind_fingerprint(has_input: bool) -> bool {
    has_input
}

/// Whether a supplied fence actor should be kept on an adapter submission.
#[cfg_attr(verus_keep_ghost, verus_spec(keep =>
    ensures
        keep == (has_actor && needs_actor),
))]
pub fn retain_fence_actor(has_actor: bool, needs_actor: bool) -> bool {
    has_actor && needs_actor
}

/// Whether `HeldCopiesAhead::Planned` clears the adapter's append tracker.
#[cfg_attr(verus_keep_ghost, verus_spec(clear =>
    ensures
        clear == is_planned,
))]
pub fn planned_copies_clear_append(is_planned: bool) -> bool {
    is_planned
}

/// Whether a hold family version's copy presence should be promoted to `Present`.
#[cfg_attr(verus_keep_ghost, verus_spec(promote =>
    ensures
        promote == copied,
))]
pub fn copy_presence_promoted(copied: bool) -> bool {
    copied
}

/// Whether any guard, answer, or witness of a guarded write reads the retention-hold table.
#[cfg_attr(verus_keep_ghost, verus_spec(reads_hold =>
    ensures
        reads_hold == (has_adapter && (guard_reads_hold || answer_reads_hold || witness_reads_hold)),
))]
pub fn guards_held_copies_decision(
    has_adapter: bool,
    guard_reads_hold: bool,
    answer_reads_hold: bool,
    witness_reads_hold: bool,
) -> bool {
    has_adapter && (guard_reads_hold || answer_reads_hold || witness_reads_hold)
}

/// Whether a guarded write admits fence writes given whether an adapter is present and admits them.
#[cfg_attr(verus_keep_ghost, verus_spec(admits =>
    ensures
        admits == (!has_adapter || adapter_admits),
))]
pub fn fence_writes_admitted(has_adapter: bool, adapter_admits: bool) -> bool {
    !has_adapter || adapter_admits
}

/// Whether an adapter submission itself requires predecessor reads to decide unique/fit constraints.
#[cfg_attr(verus_keep_ghost, verus_spec(reads =>
    ensures
        reads == (has_unique_conditions || has_fit_condition || has_scoped_unique || has_require_unique_op),
))]
pub fn adapter_reads_for_decision(
    has_unique_conditions: bool,
    has_fit_condition: bool,
    has_scoped_unique: bool,
    has_require_unique_op: bool,
) -> bool {
    has_unique_conditions || has_fit_condition || has_scoped_unique || has_require_unique_op
}

/// Whether a guarded write requires predecessor reads before deciding its branch.
#[cfg_attr(verus_keep_ghost, verus_spec(reads =>
    ensures
        reads == (has_guards || has_requires || adapter_reads || has_if_absent_put),
))]
pub fn write_reads_for_decision(
    has_guards: bool,
    has_requires: bool,
    adapter_reads: bool,
    has_if_absent_put: bool,
) -> bool {
    has_guards || has_requires || adapter_reads || has_if_absent_put
}

/// Byte count charged for an optional client admission tag (only `Payload` carries bytes).
#[cfg_attr(verus_keep_ghost, verus_spec(bytes =>
    ensures
        is_payload ==> bytes == payload_len,
        !is_payload ==> bytes == 0usize,
))]
pub fn client_admission_payload_len(is_payload: bool, payload_len: usize) -> usize {
    if is_payload { payload_len } else { 0 }
}

/// Whether a `Grant` refusal was `Ungranted::Uncovered` rather than a time-refusal reason.
#[cfg_attr(verus_keep_ghost, verus_spec(uncovered =>
    ensures
        uncovered == is_uncovered,
))]
pub fn ungranted_is_uncovered(is_uncovered: bool) -> bool {
    is_uncovered
}

/// Resolves a native `Cell` variant into its concrete `CellKind`.
#[cfg_attr(verus_keep_ghost, verus_spec(kind =>
    ensures
        kind is Literal <==> is_value,
        kind is TxTime <==> (!is_value && is_tx_time),
        kind is TxBasis <==> (!is_value && !is_tx_time),
))]
pub fn cell_resolution_kind(is_value: bool, is_tx_time: bool) -> CellKind {
    if is_value {
        CellKind::Literal
    } else if is_tx_time {
        CellKind::TxTime
    } else {
        CellKind::TxBasis
    }
}
