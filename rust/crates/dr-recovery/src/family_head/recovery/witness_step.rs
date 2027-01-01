//! Pure verified decision steps carved from `family_head/recovery/witness.rs` and
//! `family_head/recovery/family_state.rs`.
//!
//! Covers witness record size bounds, park-binding and monotonic parked-record transitions,
//! barrier census validation, loss-grant coverage checks, exposure relinquishment transitions,
//! publication digest/replay checks, barrier numbering, witness clock bounds, and canonical
//! family-state ordering and closure-chain validation.
//!
//! `verification/verus/auth_db_engine_steps` mounts this file and `rust/crates/keys` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Decision for recording a parked cut certificate in the recovery witness.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ParkedRecordStep {
    Done,
    Write,
    Refuse,
}

/// Decision for relinquishing an exposure slot on a recovery witness.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GiveUpStep {
    CorruptScope,
    DoneKeep,
    DoneNone,
    WriteGiveUp,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: witness_record = RTDB.System.RegionReturn.checkedBarrier
pub open spec fn checked_barrier<T>(digest_eq: bool, barrier: T) -> Option<T> {
    if digest_eq { Some(barrier) } else { None }
}

// lean-link: witness_record = RTDB.System.RegionReturn.replayMark
pub open spec fn replay_mark_spec<T>(previous: Option<(bool, T)>) -> Option<T> {
    match previous {
        Some(entry) => if entry.0 { Some(entry.1) } else { None },
        None => None,
    }
}
}

/// Overall structural validation verdict for a canonical `FamilyState`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FamilyStateVerdict {
    InvalidOrder,
    BrokenChain,
    MarkMismatch,
    Valid,
}

/// Resolution after a create-only immutable witness put was superseded by an existing item.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ImmutableCreateOutcome {
    Matched,
    Diverged,
    Missing,
}

/// The signed certificate must name both the requested bucket and a covered cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_bucket && covered),
))]
pub(super) fn certificate_scope_step(same_bucket: bool, covered: bool) -> bool {
    same_bucket && covered
}

/// Whether a serialized witness record fits within the conditional-register item bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (len <= max_bytes),
))]
pub fn record_size_admitted(len: usize, max_bytes: usize) -> bool {
    len <= max_bytes
}

/// Whether a recovery cut matches its Cold park binding (database and covered position).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (same_database && same_through),
))]
pub fn park_binding_matches(same_database: bool, same_through: bool) -> bool {
    same_database && same_through
}

/// Monotonicity and idempotency transition for recording a parked database cut.
///
/// An identical `(bucket, certified)` replay completes idempotently; a regression on either
/// bucket epoch or family revision (or a distinct payload at equal `(epoch, revision)`) is
/// refused; a strict advance on at least one axis with no regression on the other writes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Done <==> has_held && same_bucket_and_cert,
        out is Refuse <==> (
            has_held
            && !same_bucket_and_cert
            && (held_epoch > new_epoch
                || held_revision > new_revision
                || (held_epoch == new_epoch && held_revision == new_revision))
        ),
        out is Write <==> (
            !has_held
            || (!same_bucket_and_cert
                && held_epoch <= new_epoch
                && held_revision <= new_revision
                && (held_epoch < new_epoch || held_revision < new_revision))
        ),
))]
pub fn parked_record_step(
    has_held: bool,
    same_bucket_and_cert: bool,
    held_epoch: u64,
    new_epoch: u64,
    held_revision: u64,
    new_revision: u64,
) -> ParkedRecordStep {
    if !has_held {
        ParkedRecordStep::Write
    } else if same_bucket_and_cert {
        ParkedRecordStep::Done
    } else if held_epoch > new_epoch
        || held_revision > new_revision
        || (held_epoch == new_epoch && held_revision == new_revision)
    {
        ParkedRecordStep::Refuse
    } else {
        ParkedRecordStep::Write
    }
}

/// Whether a Cell barrier's complete census is well-formed before reservation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (cell_nonempty && databases_sorted && no_unread_overlap && all_parked_admitted),
))]
pub fn barrier_census_valid(
    cell_nonempty: bool,
    databases_sorted: bool,
    no_unread_overlap: bool,
    all_parked_admitted: bool,
) -> bool {
    cell_nonempty && databases_sorted && no_unread_overlap && all_parked_admitted
}

/// Whether an existing admitted loss or retired grant already covers `requested_expiry`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (same_loss && current_expiry >= requested_expiry),
))]
pub fn loss_already_covered(same_loss: bool, current_expiry: i64, requested_expiry: i64) -> bool {
    same_loss && current_expiry >= requested_expiry
}

/// Whether a named exposure record belongs to the expected `(cell, operation, source)` scope.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (same_cell && same_operation && same_source),
))]
pub fn exposure_scope_matches(same_cell: bool, same_operation: bool, same_source: bool) -> bool {
    same_cell && same_operation && same_source
}

/// Pure transition for `RecoveryWitness::give_up_exposure`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is CorruptScope <==> has_named && !scope_matches,
        out is DoneKeep <==> (!has_named || scope_matches) && !should_give_up,
        out is DoneNone <==> !has_named && should_give_up && already_given_up,
        out is WriteGiveUp <==> (
            (!has_named || scope_matches)
            && should_give_up
            && (has_named || !already_given_up)
        ),
))]
pub fn give_up_exposure_step(
    has_named: bool,
    scope_matches: bool,
    should_give_up: bool,
    already_given_up: bool,
) -> GiveUpStep {
    if has_named && !scope_matches {
        GiveUpStep::CorruptScope
    } else if !should_give_up {
        GiveUpStep::DoneKeep
    } else if !has_named && already_given_up {
        GiveUpStep::DoneNone
    } else {
        GiveUpStep::WriteGiveUp
    }
}

/// A malformed publication cannot read or replay a reserved barrier.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == checked_barrier(digest_eq, barrier)))]
pub fn publish_precheck<T>(digest_eq: bool, barrier: T) -> Option<T> {
    if !digest_eq { None } else { Some(barrier) }
}

/// Both the initial read and a competing publication return the original predecessor on an exact replay.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == replay_mark_spec(previous)))]
pub fn replay_mark<T>(previous: Option<(bool, T)>) -> Option<T> {
    match previous {
        Some((true, before)) => Some(before),
        Some((false, _)) | None => None,
    }
}

/// Whether a decoded barrier record matches the requested Cell and barrier number.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (same_cell && same_barrier),
))]
pub fn barrier_record_matches(same_cell: bool, same_barrier: bool) -> bool {
    same_cell && same_barrier
}

/// Whether a decoded publication record matches the requested database and writer generation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (same_database && same_writer),
))]
pub fn publication_record_matches(same_database: bool, same_writer: bool) -> bool {
    same_database && same_writer
}

/// Classifies the read-back after a create-only immutable witness put is superseded.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Matched <==> has_stored && same_bytes,
        out is Diverged <==> has_stored && !same_bytes,
        out is Missing <==> !has_stored,
))]
pub fn immutable_create_step(has_stored: bool, same_bytes: bool) -> ImmutableCreateOutcome {
    if !has_stored {
        ImmutableCreateOutcome::Missing
    } else if same_bytes {
        ImmutableCreateOutcome::Matched
    } else {
        ImmutableCreateOutcome::Diverged
    }
}

/// Checked strictly-increasing publication revision (`current + 1`, nonzero).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(next) <==> current < u64::MAX,
        out matches Some(next) ==> next as int == current as int + 1 && next > 0,
))]
pub fn next_revision_number(current: u64) -> Option<u64> {
    if current < u64::MAX {
        Some(current + 1)
    } else {
        None
    }
}

/// Whether a `FamilyState`'s collections satisfy canonical ordering and non-nil issuer invariants.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (marks_sorted && !has_nil_issuer && effects_sorted && closures_sorted),
))]
pub fn family_state_order_valid(
    marks_sorted: bool,
    has_nil_issuer: bool,
    effects_sorted: bool,
    closures_sorted: bool,
) -> bool {
    marks_sorted && !has_nil_issuer && effects_sorted && closures_sorted
}

/// Whether a closure continues its issuer's previous mark within a `FamilyState`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!has_previous || previous_matches_before),
))]
pub fn closure_chain_continues(has_previous: bool, previous_matches_before: bool) -> bool {
    !has_previous || previous_matches_before
}

/// Combines ordering, closure-chain continuity, and mark consistency for `FamilyState::check`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is InvalidOrder <==> !order_valid,
        out is BrokenChain <==> order_valid && !chain_valid,
        out is MarkMismatch <==> order_valid && chain_valid && !all_marks_present,
        out is Valid <==> order_valid && chain_valid && all_marks_present,
))]
pub fn family_state_verdict(order_valid: bool, chain_valid: bool, all_marks_present: bool) -> FamilyStateVerdict {
    if !order_valid {
        FamilyStateVerdict::InvalidOrder
    } else if !chain_valid {
        FamilyStateVerdict::BrokenChain
    } else if !all_marks_present {
        FamilyStateVerdict::MarkMismatch
    } else {
        FamilyStateVerdict::Valid
    }
}

/// Only a stable publication can release the result of opening its image.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out == Some(true)) <==> identical,
        (out == Some(false)) <==> (!identical && !same_revision),
        (out is None) <==> (!identical && same_revision),
))]
pub(super) fn settled_publication(identical: bool, same_revision: bool) -> Option<bool> {
    if identical { Some(true) } else if same_revision { None } else { Some(false) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> recorded && consecutive,
))]
pub(super) fn committed_link(recorded: bool, consecutive: bool) -> bool {
    recorded && consecutive
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> covered && listed,
))]
pub(super) fn shipment_signer(covered: bool, listed: bool) -> bool {
    covered && listed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        answer matches Ok(body) ==> out == Some(body),
        answer is Err ==> out is None,
))]
pub(super) fn signature_candidate<T, E>(answer: Result<T, E>) -> Option<T> {
    match answer {
        Ok(body) => Some(body),
        Err(_rejected) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        previous matches Some(mark) ==> out == mark,
        previous is None ==> out == genesis,
))]
pub(super) fn closure_base<T>(previous: Option<T>, genesis: T) -> T {
    match previous {
        Some(mark) => mark,
        None => genesis,
    }
}

#[cfg(test)]
mod recovery_decisions {
    use super::*;

    #[test]
    fn only_a_new_revision_restarts_publication_selection() {
        assert_eq!(settled_publication(true, true), Some(true));
        assert_eq!(settled_publication(false, true), None);
        assert_eq!(settled_publication(false, false), Some(false));
    }

    #[test]
    fn a_listed_signer_cannot_extend_the_tenure() {
        assert!(!shipment_signer(false, true));
        assert!(!shipment_signer(true, false));
        assert!(shipment_signer(true, true));
        assert_eq!(signature_candidate(Err::<u8, _>(2)), None);
        assert_eq!(signature_candidate(Ok::<_, u8>(3)), Some(3));
    }

    #[test]
    fn replay_uses_an_existing_mark_and_rejects_journal_gaps() {
        assert_eq!(closure_base(Some(7), 0), 7);
        assert_eq!(closure_base(None, 0), 0);
        assert!(!committed_link(true, false));
        assert!(!committed_link(false, true));
        assert!(committed_link(true, true));
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_issuer && base <= target),
))]
pub(super) fn closure_interval_valid(same_issuer: bool, base: u64, target: u64) -> bool {
    same_issuer && base <= target
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        field matches Ok(value) ==> out == Some(value),
        field is Err ==> out is None,
))]
pub(super) fn decoded_field<T, E>(field: Result<T, E>) -> Option<T> {
    match field { Ok(value) => Some(value), Err(_invalid) => None }
}

#[cfg(test)]
#[test]
fn intervals_allow_stationary_marks_only_within_one_issuer() {
    assert!(closure_interval_valid(true, 7, 7));
    assert!(!closure_interval_valid(false, 7, 7));
    assert!(!closure_interval_valid(true, 8, 7));
    assert_eq!(decoded_field(Err::<u8, _>(1)), None);
    assert_eq!(decoded_field(Ok::<_, u8>(2)), Some(2));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is None) <==> (done || remaining == 0),
        out matches Some(left) ==> left + 1 == remaining,
))]
pub(super) fn next_attempt(remaining: usize, done: bool) -> Option<usize> {
    if done || remaining == 0 { None } else { Some(remaining - 1) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> !empty && !nil,
))]
pub(super) fn enrollment_valid(empty: bool, nil: bool) -> bool {
    !empty && !nil
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (cell && issuer),
))]
pub(super) fn same_enrollment(cell: bool, issuer: bool) -> bool {
    cell && issuer
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (bucket && certified),
))]
pub(super) fn parked_identity(bucket: bool, certified: bool) -> bool {
    bucket && certified
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) <==> (same_fence == Some(true)),
))]
pub(super) fn retired_receipt(same_fence: Option<bool>) -> Option<()> {
    match same_fence { Some(true) => Some(()), Some(false) | None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        applied ==> out == Some(outcome),
        !applied ==> out is None,
))]
pub(super) fn confirmed_update<T>(applied: bool, outcome: T) -> Option<T> {
    if applied { Some(outcome) } else { None }
}

#[cfg(test)]
mod register_decisions {
    use super::*;

    #[test]
    fn only_a_superseded_decision_with_budget_can_retry() {
        assert_eq!(next_attempt(0, false), None);
        assert_eq!(next_attempt(1, false), Some(0));
        assert_eq!(next_attempt(1, true), None);
        assert_eq!(confirmed_update(false, 7), None);
        assert_eq!(confirmed_update(true, 7), Some(7));
    }

    #[test]
    fn enrollment_and_replay_require_both_coordinates() {
        assert!(!enrollment_valid(true, false));
        assert!(!enrollment_valid(false, true));
        assert!(!same_enrollment(false, true));
        assert!(!parked_identity(true, false));
        assert_eq!(retired_receipt(None), None);
        assert_eq!(retired_receipt(Some(false)), None);
        assert_eq!(retired_receipt(Some(true)), Some(()));
    }
}
