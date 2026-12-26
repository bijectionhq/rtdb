//! Pure verified decision steps and state machines for `rtdb-cell-records::fences`.
//!
//! Covers namespace and database hex validation, preceding-directory cleanup filtering,
//! disposal-index cutover progression and cycle detection, installation-state read gating,
//! linearizable lineage read consistency, initial-install trigger detection, successor
//! sealed-below composition, create-only ensure retry transitions, and pre-write error mapping.
//!
//! `verification/verus/w11_cchb_steps` mounts this file and `rust/crates/cell-records` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Exact hex length of a 32-byte `FenceNamespace`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const NAMESPACE_HEX_LEN: usize = 64;

/// Pure tag mirroring `EnrollmentCutover`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CutoverKind {
    Complete,
    Scanning,
    RestartOrNone,
}

/// Step taken by `complete_disposal_index` for an observed cutover record.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CutoverAction {
    Done,
    ResumeFromCursor,
    StartFromBeginning,
}

/// Pure tag mirroring `Option<InstallationState>`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum InstallRecordKind {
    Installed,
    Missing,
    Installing,
}

/// How `successor` updates `sealed_below` and `sealed_ids` for a lineage transition.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SealedBelowAction {
    Invalid,
    MaxCurrentAndProposal,
    InsertPrevAndUseProposal,
}

/// Pure tag mirroring `Exchanged` outcomes inside `ensure`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ExchangeKind {
    WrittenOrKept,
    Unsettled,
    RefusedOrContended,
}

/// Next step of the `ensure` retry loop after one register exchange.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum EnsureStep {
    Done,
    RetryMarkedWrote,
    StopFail { wrote: bool },
}

/// Whether a namespace hex string has the exact byte length of 32 hex-encoded bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> len == NAMESPACE_HEX_LEN,
))]
pub fn namespace_hex_len_valid(len: usize) -> bool {
    len == NAMESPACE_HEX_LEN
}

/// Whether a decoded namespace re-encodes canonically to the input text.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> canonical_eq,
))]
pub fn namespace_hex_roundtrip_matches(canonical_eq: bool) -> bool {
    canonical_eq
}

/// Whether a parsed database id re-encodes canonically to the input text.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> canonical_eq,
))]
pub fn database_hex_roundtrip_matches(canonical_eq: bool) -> bool {
    canonical_eq
}

/// Whether a directory entry precedes the active rebuild and should be removed during directory cleanup.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !is_active_rebuild,
))]
pub fn preceding_entry_removable(is_active_rebuild: bool) -> bool {
    !is_active_rebuild
}

/// Decides the next disposal-index cutover step from the observed checkpoint variant.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (kind is Complete) ==> (out is Done),
        (kind is Scanning) ==> (out is ResumeFromCursor),
        (kind is RestartOrNone) ==> (out is StartFromBeginning),
))]
pub fn disposal_cutover_action(kind: CutoverKind) -> CutoverAction {
    match kind {
        CutoverKind::Complete => CutoverAction::Done,
        CutoverKind::Scanning => CutoverAction::ResumeFromCursor,
        CutoverKind::RestartOrNone => CutoverAction::StartFromBeginning,
    }
}

/// Whether a disposal-index cursor was already seen in this scan (indicating a provider cycle).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !inserted_new,
))]
pub fn disposal_cursor_cycle_detected(inserted_new: bool) -> bool {
    !inserted_new
}

/// Whether the next continuation returned by a disposal-index page scan repeats an already-seen cursor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_next && next_already_seen),
))]
pub fn disposal_next_cursor_seen(has_next: bool, next_already_seen: bool) -> bool {
    has_next && next_already_seen
}

/// Whether a key encountered during disposal backfill belongs to the `by-database` index itself and is skipped.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> is_by_database_prefix,
))]
pub fn disposal_entry_skipped(is_by_database_prefix: bool) -> bool {
    is_by_database_prefix
}

/// Whether a disposal-index cutover iteration finished and committed `Complete`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!has_next_cursor && cas_applied),
))]
pub fn disposal_cutover_finished(has_next_cursor: bool, cas_applied: bool) -> bool {
    !has_next_cursor && cas_applied
}

/// Whether an observed installation-state record admits reading the current lineage.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(state is Installing),
))]
pub fn install_record_admitted(state: InstallRecordKind) -> bool {
    match state {
        InstallRecordKind::Installed | InstallRecordKind::Missing => true,
        InstallRecordKind::Installing => false,
    }
}

/// Whether the bracketed availability and installation tags remained unchanged across a lineage read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (avail_matches && install_matches),
))]
pub fn current_read_consistent(avail_matches: bool, install_matches: bool) -> bool {
    avail_matches && install_matches
}

/// Whether a swap request must first run `install` to establish the initial lineage record.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (is_installation_auth && is_first_lineage && sealed_ids_empty && sealed_below_eq_next),
))]
pub fn swap_needs_initial_install(
    is_installation_auth: bool,
    is_first_lineage: bool,
    sealed_ids_empty: bool,
    sealed_below_eq_next: bool,
) -> bool {
    is_installation_auth && is_first_lineage && sealed_ids_empty && sealed_below_eq_next
}

/// Decides how `successor` combines `sealed_below` and `sealed_ids` across same-ledger vs cross-ledger swaps.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (same_ledger && !proposal_below_same_ledger) ==> (out is Invalid),
        (same_ledger && proposal_below_same_ledger) ==> (out is MaxCurrentAndProposal),
        !same_ledger ==> (out is InsertPrevAndUseProposal),
))]
pub fn successor_sealed_below_action(
    same_ledger: bool,
    proposal_below_same_ledger: bool,
) -> SealedBelowAction {
    if same_ledger {
        if proposal_below_same_ledger {
            SealedBelowAction::MaxCurrentAndProposal
        } else {
            SealedBelowAction::Invalid
        }
    } else {
        SealedBelowAction::InsertPrevAndUseProposal
    }
}

/// Transitions the create-only `ensure` loop after one register exchange outcome.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (outcome is WrittenOrKept) ==> (out is Done),
        (outcome is Unsettled) ==> (out is RetryMarkedWrote),
        (outcome is RefusedOrContended) ==> out == (EnsureStep::StopFail { wrote }),
))]
pub fn ensure_exchange_step(outcome: ExchangeKind, wrote: bool) -> EnsureStep {
    match outcome {
        ExchangeKind::WrittenOrKept => EnsureStep::Done,
        ExchangeKind::Unsettled => EnsureStep::RetryMarkedWrote,
        ExchangeKind::RefusedOrContended => EnsureStep::StopFail { wrote },
    }
}

/// Whether an enrollment error before the caller's own write is remapped to `registers_unavailable`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> may_have_applied,
))]
pub fn before_own_write_maps_unavailable(may_have_applied: bool) -> bool {
    may_have_applied
}
