//! Pure verified decision steps and state machines for `rtdb-cell::lifecycle::acts::terminal`.
//!
//! Covers loss-declaration order matching, terminal outcome classification, split vs seal
//! decision routing, left-this-pool error recognition, drop outcome and quarantined-scope
//! validation, winner digest verification, post-clearance seating, import-end verdict and
//! retirement routing, unsealed loss failure classification, unbound drop finish gating,
//! quarantine evidence matching, and unbound import-hold checks.
//!
//! `verification/verus/w11_cchb_steps` mounts this file and `rust/crates/cell` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Pure tag mirroring `TerminalDecision`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum TerminalDecisionTag {
    Sealed,
    Split,
    DroppedOrLost,
}

/// Outcome route for `terminal_outcome`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum TerminalOutcomeKind {
    Sealed,
    Split,
    Over,
}

/// Pure tag mirroring `import_end_step::Watch`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ImportWatchTag {
    Wait,
    Over,
    Tell,
    Fence,
}

/// Outcome route for `end_unborn_import` after consulting `import_end_step::watch`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ImportEndOutcome {
    Open,
    Settled,
    Unrecorded,
    Unpublished,
    RetireUnborn,
}

/// Whether a declared-loss call matches the sealed `LossOrder` on every order-defining field.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (same_name && same_succ_name && same_succ && same_window
            && same_edep && same_evidence && same_holds),
))]
pub fn declaration_matches_order(
    same_name: bool,
    same_succ_name: bool,
    same_succ: bool,
    same_window: bool,
    same_edep: bool,
    same_evidence: bool,
    same_holds: bool,
) -> bool {
    same_name && same_succ_name && same_succ && same_window && same_edep && same_evidence && same_holds
}

/// Classifies a `TerminalDecision` into `Sealed`, `Split`, or `Over` (`Dropped`/`Lost`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (kind is Sealed) ==> (out is Sealed),
        (kind is Split) ==> (out is Split),
        (kind is DroppedOrLost) ==> (out is Over),
))]
pub fn terminal_outcome_kind(kind: TerminalDecisionTag) -> TerminalOutcomeKind {
    match kind {
        TerminalDecisionTag::Sealed => TerminalOutcomeKind::Sealed,
        TerminalDecisionTag::Split => TerminalOutcomeKind::Split,
        TerminalDecisionTag::DroppedOrLost => TerminalOutcomeKind::Over,
    }
}

/// Whether `asked_decision` builds a `TerminalDecision::Split` rather than `Sealed`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> is_split,
))]
pub fn asked_decision_is_split(is_split: bool) -> bool {
    is_split
}

/// Whether an error from reading a prepared fork's head means the fork has left this pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_gone || is_not_here || has_moved_to || is_moving_code),
))]
pub fn left_this_pool_error(
    is_gone: bool,
    is_not_here: bool,
    has_moved_to: bool,
    is_moving_code: bool,
) -> bool {
    is_gone || is_not_here || has_moved_to || is_moving_code
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum DropProof<T> {
    Unbound { managed: Option<bool> },
    Ordered { listed: T, admitted: bool },
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum DropRoute<T> {
    Refuse,
    Unbound,
    Trace(T),
}

/// Only an admitted order can name a chain to follow.
/// A managed birth always needs an order, even during cleanup.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match evidence {
        DropProof::Unbound { managed } => if managed == Some(true) { DropRoute::Refuse } else { DropRoute::Unbound },
        DropProof::Ordered { listed, admitted } => if admitted { DropRoute::Trace(listed) } else { DropRoute::Refuse },
    },
))]
pub(super) fn drop_route<T>(evidence: DropProof<T>) -> DropRoute<T> {
    match evidence {
        DropProof::Unbound { managed: Some(true) } => DropRoute::Refuse,
        DropProof::Unbound { .. } => DropRoute::Unbound,
        DropProof::Ordered { listed, admitted: true } => DropRoute::Trace(listed),
        DropProof::Ordered { admitted: false, .. } => DropRoute::Refuse,
    }
}

/// The traversal advances only on a signed predecessor it has not visited.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match signed { Some((prior, fresh)) => if fresh { Some(prior) } else { None }, None => None },
))]
pub(super) fn next_link<T>(signed: Option<(T, bool)>) -> Option<T> {
    match signed {
        Some((prior, true)) => Some(prior),
        Some((_, false)) | None => None,
    }
}

#[cfg(test)]
#[test]
fn a_managed_drop_needs_authority_and_a_chain_without_repeats() {
    assert_eq!(drop_route::<u64>(DropProof::Unbound { managed: Some(true) }), DropRoute::Refuse);
    assert_eq!(drop_route::<u64>(DropProof::Unbound { managed: Some(false) }), DropRoute::Unbound);
    assert_eq!(drop_route::<u64>(DropProof::Unbound { managed: None }), DropRoute::Unbound);
    assert_eq!(drop_route(DropProof::Ordered { listed: 7, admitted: false }), DropRoute::Refuse);
    assert_eq!(drop_route(DropProof::Ordered { listed: 7, admitted: true }), DropRoute::Trace(7));
    assert_eq!(next_link(Some((7, true))), Some(7));
    assert_eq!(next_link(Some((7, false))), None);
    assert_eq!(next_link::<u64>(None), None);
}

/// Whether `drop_outcome` admits the sealed evidence as matching the requested named drop.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_named && same_name),
))]
pub fn drop_outcome_valid(is_named: bool, same_name: bool) -> bool {
    is_named && same_name
}

/// Whether a quarantined drop's selected evidence matches the requested `DropScope::Quarantined`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!is_quarantined_scope || is_named_matching_scope),
))]
pub fn quarantined_drop_scope_matches(
    is_quarantined_scope: bool,
    is_named_matching_scope: bool,
) -> bool {
    !is_quarantined_scope || is_named_matching_scope
}

/// Whether a terminal winner's evidence digest matches the requested digest (always true for non-seal/split).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!is_sealed_or_split || digest_eq),
))]
pub fn terminal_winner_digest_matches(is_sealed_or_split: bool, digest_eq: bool) -> bool {
    !is_sealed_or_split || digest_eq
}

/// Whether `seat_after_clearance` must wake a serving database whose head epoch is still retired.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_serving && standing_eq && writer_epoch <= retired_through),
))]
pub fn seat_after_clearance_needed(
    is_serving: bool,
    standing_eq: bool,
    writer_epoch: u64,
    retired_through: u64,
) -> bool {
    is_serving && standing_eq && writer_epoch <= retired_through
}

/// Maps `import_end_step::Watch` and unrecorded-head flag to `end_unborn_import`'s action.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (watch is Wait) ==> (out is Open),
        (watch is Over) ==> (out is Settled),
        (watch is Tell && is_unrecorded) ==> (out is Unrecorded),
        (watch is Tell && !is_unrecorded) ==> (out is Unpublished),
        (watch is Fence) ==> (out is RetireUnborn),
))]
pub fn import_end_outcome(watch: ImportWatchTag, is_unrecorded: bool) -> ImportEndOutcome {
    match watch {
        ImportWatchTag::Wait => ImportEndOutcome::Open,
        ImportWatchTag::Over => ImportEndOutcome::Settled,
        ImportWatchTag::Tell => {
            if is_unrecorded {
                ImportEndOutcome::Unrecorded
            } else {
                ImportEndOutcome::Unpublished
            }
        }
        ImportWatchTag::Fence => ImportEndOutcome::RetireUnborn,
    }
}

/// Whether `retire_abandoned_unborn` retired the unborn slot (arming disposal) vs found it occupied.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> is_retired,
))]
pub fn import_unborn_retired(is_retired: bool) -> bool {
    is_retired
}

/// Whether a declared-loss failure proves that the loss seal did not land.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_loss_refuted || is_loss_durable || is_head_moved),
))]
pub fn loss_failure_is_unsealed(
    is_loss_refuted: bool,
    is_loss_durable: bool,
    is_head_moved: bool,
) -> bool {
    is_loss_refuted || is_loss_durable || is_head_moved
}

/// Whether `finish_unbound_drop_locked` should run post-seal cleanup for an unbound drop.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_dropped && is_unbound_evidence),
))]
pub fn drop_finished_is_unbound_drop(is_dropped: bool, is_unbound_evidence: bool) -> bool {
    is_dropped && is_unbound_evidence
}

/// Whether recorded quarantine evidence carries the exact held batch seal submitted for clearance.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_held && seal_eq),
))]
pub fn quarantine_evidence_matches(has_held: bool, seal_eq: bool) -> bool {
    has_held && seal_eq
}

/// Whether a settled unbound end should instead answer `Held` because a lost-region import holds the id.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_settled && has_import_reservation),
))]
pub fn end_unbound_held_by_import(is_settled: bool, has_import_reservation: bool) -> bool {
    is_settled && has_import_reservation
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (failed && reopened),
))]
pub(super) fn release_signer(failed: bool, reopened: bool) -> bool {
    failed && reopened
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (seconds > 0 && !armed),
))]
pub(super) fn arm_retention(seconds: u64, armed: bool) -> bool {
    seconds > 0 && !armed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> micros <= i64::MAX,
))]
pub(super) fn retention_fits(micros: u128) -> bool {
    micros <= i64::MAX as u128
}
