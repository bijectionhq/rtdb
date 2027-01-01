//! Pure Verus-verified authorization, replay, fork-source, and standing-read decisions
//! for `adapter-services/src/cell/lifecycle/hosted.rs`.
//!
//! `verification/verus/w11_awmhc_steps` mounts this file and `rust/crates/adapter-server` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Route check verdict for `authorize_copy_parent`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CopyParentRoute {
    Forbidden,
    MissingRoute,
    Admitted,
}

/// Replay statement/audience check verdict in `Request::Fork` `ReplayOnly`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ForkTermsCheck {
    MissingSalt,
    Conflict,
    Ok,
}

/// Whether a created outcome carries non-empty sealed birth bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(has_birth =>
    ensures
        has_birth == (birth_len > 0usize),
))]
pub fn created_has_birth_bytes(birth_len: usize) -> bool {
    birth_len > 0
}

/// Whether a Control placement refusal must be masked as `Unavailable` when prior use is unknown.
#[cfg_attr(verus_keep_ghost, verus_spec(masked =>
    ensures
        masked == (is_auth_or_no_pool && prior_use_unknown),
))]
pub fn placement_refusal_masked(is_auth_or_no_pool: bool, prior_use_unknown: bool) -> bool {
    is_auth_or_no_pool && prior_use_unknown
}

/// Whether a desk seal refusal carries an inherited-cut `CutUnsealable` detail.
#[cfg_attr(verus_keep_ghost, verus_spec(inherited =>
    ensures
        inherited == (has_inherited_through && is_cut_unsealable),
))]
pub fn seal_refusal_is_inherited(has_inherited_through: bool, is_cut_unsealable: bool) -> bool {
    has_inherited_through && is_cut_unsealable
}

/// Whether a replay query error is settled (`NotApplied`) rather than open.
#[cfg_attr(verus_keep_ghost, verus_spec(settled =>
    ensures
        settled == is_not_applied,
))]
pub fn replay_refusal_is_settled(is_not_applied: bool) -> bool {
    is_not_applied
}

/// Clamps a wall-clock millisecond reading to be non-negative.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 0i64,
        raw_millis < 0i64 ==> out == 0i64,
        raw_millis >= 0i64 ==> out == raw_millis,
))]
pub fn clamp_wall_millis(raw_millis: i64) -> i64 {
    if raw_millis < 0 { 0 } else { raw_millis }
}

/// Evaluates whether a copy-export parent binding and route admit export on this pool.
#[cfg_attr(verus_keep_ghost, verus_spec(verdict =>
    ensures
        verdict is Forbidden <==> (!reaches_parent || (has_route && !same_pool)),
        verdict is MissingRoute <==> (reaches_parent && !has_route),
        verdict is Admitted <==> (reaches_parent && has_route && same_pool),
))]
pub fn copy_parent_route_admitted(
    reaches_parent: bool,
    has_route: bool,
    same_pool: bool,
) -> CopyParentRoute {
    if !reaches_parent {
        CopyParentRoute::Forbidden
    } else if !has_route {
        CopyParentRoute::MissingRoute
    } else if !same_pool {
        CopyParentRoute::Forbidden
    } else {
        CopyParentRoute::Admitted
    }
}

/// Whether a split-source reachability check is bypassed because the caller carries no capability.
#[cfg_attr(verus_keep_ghost, verus_spec(bypass =>
    ensures
        bypass == !has_capability,
))]
pub fn split_source_unrestricted(has_capability: bool) -> bool {
    !has_capability
}

/// Whether a terminal sealed receipt renders a split cause rather than a single successor.
#[cfg_attr(verus_keep_ghost, verus_spec(split =>
    ensures
        split == is_split,
))]
pub fn terminal_cause_is_split(is_split: bool) -> bool {
    is_split
}

/// Whether a birth refusal requires checking caller reachability to decide whether to reveal `IdTaken`.
#[cfg_attr(verus_keep_ghost, verus_spec(check =>
    ensures
        check == is_id_taken,
))]
pub fn refused_birth_needs_reach(is_id_taken: bool) -> bool {
    is_id_taken
}

/// Whether a created outcome fetches an audience receipt salt (only when carrying birth evidence).
#[cfg_attr(verus_keep_ghost, verus_spec(fetch =>
    ensures
        fetch == has_birth,
))]
pub fn created_reads_receipt_salt(has_birth: bool) -> bool {
    has_birth
}

/// Checks whether a `ReplayOnly` fork request's statement and audience match the signed birth.
#[cfg_attr(verus_keep_ghost, verus_spec(verdict =>
    ensures
        verdict is MissingSalt <==> (has_audience && !has_salt),
        verdict is Conflict <==> (!(has_audience && !has_salt) && (statement_mismatch || audience_mismatch)),
        verdict is Ok <==> (!(has_audience && !has_salt) && !statement_mismatch && !audience_mismatch),
))]
pub fn fork_replay_terms_conflict(
    has_audience: bool,
    has_salt: bool,
    statement_mismatch: bool,
    audience_mismatch: bool,
) -> ForkTermsCheck {
    if has_audience && !has_salt {
        ForkTermsCheck::MissingSalt
    } else if statement_mismatch || audience_mismatch {
        ForkTermsCheck::Conflict
    } else {
        ForkTermsCheck::Ok
    }
}

/// Whether a recorded fork source may be revealed to the caller.
#[cfg_attr(verus_keep_ghost, verus_spec(admitted =>
    ensures
        admitted == (!has_capability || matches_expected),
))]
pub fn recorded_source_admitted(has_capability: bool, matches_expected: bool) -> bool {
    !has_capability || matches_expected
}

/// Whether a conflicting fork discard target returns `Forbidden` (for hosted callers) vs `FORK_DISPOSITION`.
#[cfg_attr(verus_keep_ghost, verus_spec(forbid =>
    ensures
        forbid == has_capability,
))]
pub fn discard_another_is_forbidden(has_capability: bool) -> bool {
    has_capability
}

/// In the gap before publication a hosted replay must establish its parent from the signed birth.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!hosted || recorded || signed_parent == Some(true)),
))]
pub(super) fn replay_parent(hosted: bool, recorded: bool, signed_parent: Option<bool>) -> bool {
    if !hosted || recorded { return true; }
    match signed_parent {
        Some(true) => true,
        Some(false) | None => false,
    }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum EndReplay<T> {
    Disclose(T),
    Spent,
    Unsettled,
}

/// Only a confirmed parent may learn the end. Loss and unread evidence do not prove an unrelated id spent.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    ours ==> out == EndReplay::Disclose(end),
    (out is Spent) <==> !ours && !unread && !lost,
    (out is Unsettled) <==> !ours && (unread || lost),
))]
pub(super) fn replay_end<T>(end: T, ours: bool, unread: bool, lost: bool) -> EndReplay<T> {
    if ours { return EndReplay::Disclose(end); }
    if unread || lost { EndReplay::Unsettled } else { EndReplay::Spent }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn an_unproven_parent_cannot_learn_of_loss_or_spend_an_unread_id() {
    let ours = replay_parent(true, false, Some(true));
    let unrelated = replay_parent(true, false, Some(false));
    assert_eq!(replay_end(7, ours, false, true), EndReplay::Disclose(7));
    assert_eq!(replay_end(7, unrelated, false, true), EndReplay::Unsettled);
    assert_eq!(replay_end(7, unrelated, true, false), EndReplay::Unsettled);
    assert_eq!(replay_end(7, unrelated, false, false), EndReplay::Spent);
}

/// Whether an imported declared-loss birth belongs to the current restore receipt.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid == (same_child && same_cell && cap_matches && import_open),
))]
pub fn restore_import_valid(
    same_child: bool,
    same_cell: bool,
    cap_matches: bool,
    import_open: bool,
) -> bool {
    same_child && same_cell && cap_matches && import_open
}

/// Whether a suspension receipt cut anchor is `Genesis` (head position 0) rather than a `Record`.
#[cfg_attr(verus_keep_ghost, verus_spec(genesis =>
    ensures
        genesis == (head_position == 0u64),
))]
pub fn suspension_anchor_is_genesis(head_position: u64) -> bool {
    head_position == 0
}

/// A prepared source permits a reach check only for the granted parent.
/// Otherwise only the caller's own reservation can authorize attachment.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (prepared == Some(parent)),
))]
pub(super) fn prepared_by(prepared: Option<u128>, parent: u128) -> bool {
    match prepared { Some(source) => source == parent, None => false }
}

/// An omitted request term imposes no comparison. A requested term must have a matching signed value.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (comparison != None && comparison != Some(Some(true))),
))]
pub(super) fn term_mismatch(comparison: Option<Option<bool>>) -> bool {
    match comparison {
        None => false,
        Some(None) => true,
        Some(Some(equal)) => !equal,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod replay_tests {
    use super::{prepared_by, term_mismatch};

    #[test]
    fn only_a_matching_source_allows_reach_instead_of_ownership() {
        assert!(prepared_by(Some(3), 3));
        assert!(!prepared_by(Some(2), 3));
        assert!(!prepared_by(None, 3));
    }

    #[test]
    fn an_absent_signature_conflicts_only_with_an_explicit_term() {
        assert!(!term_mismatch(None));
        assert!(term_mismatch(Some(None)));
        assert!(term_mismatch(Some(Some(false))));
        assert!(!term_mismatch(Some(Some(true))));
    }
}

/// A terminal seal must bind the requested database and every commitment in the ended head.
#[cfg_attr(verus_keep_ghost, verus_spec(agrees => ensures
    agrees == (database && successor && capture && digest),
))]
pub(crate) fn terminal_evidence_agrees(database: bool, successor: bool, capture: bool, digest: bool) -> bool {
    database && successor && capture && digest
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn terminal_seal_requires_each_binding() {
    assert!(terminal_evidence_agrees(true, true, true, true));
    assert!(!terminal_evidence_agrees(false, true, true, true));
    assert!(!terminal_evidence_agrees(true, false, true, true));
    assert!(!terminal_evidence_agrees(true, true, false, true));
    assert!(!terminal_evidence_agrees(true, true, true, false));
}

/// Only a live, unquarantined head reports its service state.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    live is None ==> out == ended,
    live matches Some((service, held)) ==> out == (if held { quarantined } else { service }),
))]
pub(crate) fn database_state<T>(live: Option<(T, bool)>, ended: T, quarantined: T) -> T {
    match live {
        None => ended,
        Some((_, true)) => quarantined,
        Some((service, false)) => service,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn quarantine_masks_each_live_service_state() {
    for state in 1..=4 {
        assert_eq!(database_state(Some((state, true)), 6, 5), 5);
        assert_eq!(database_state(Some((state, false)), 6, 5), state);
    }
    assert_eq!(database_state(None, 6, 5), 6);
}

/// Membership alone is insufficient for unrestricted attachments.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (restricted && member == Some(true)),
))]
pub(super) fn acts_as_custodian(restricted: bool, member: Option<bool>) -> bool {
    restricted && matches!(member, Some(true))
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum Reservation { Created, AlreadyBorn, Unavailable }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Created <==> owned && same,
    out is AlreadyBorn <==> owned && !same,
    out is Unavailable <==> !owned,
))]
pub(super) fn reservation(owned: bool, same: bool) -> Reservation {
    if !owned { return Reservation::Unavailable; }
    if same { Reservation::Created } else { Reservation::AlreadyBorn }
}

/// A database-wide suspension is available only without a scoped capability.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if scoped { None } else { Some(request) },
))]
pub(super) fn database_suspension<T>(scoped: bool, request: T) -> Option<T> {
    if scoped { None } else { Some(request) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if local { Ok::<T, R>(database) } else { Err::<T, R>(route) },
))]
pub(super) fn installed_at<T, R>(local: bool, database: T, route: R) -> Result<T, R> {
    if local { Ok(database) } else { Err(route) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> comparison == Some((true, true)),
))]
pub(super) fn import_cap(comparison: Option<(bool, bool)>) -> bool {
    matches!(comparison, Some((true, true)))
}

/// A replay with no recorded order cannot start a fresh restore.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match outcome {
        Some(value) => out == Ok::<T, E>(value),
        None => out == Err::<T, E>(missing),
    },
))]
pub(super) fn replayed_restore<T, E>(outcome: Option<T>, missing: E) -> Result<T, E> {
    match outcome { Some(value) => Ok(value), None => Err(missing) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if pending { Ok::<(), E>(()) } else { Err::<(), E>(error) },
))]
pub(super) fn pending_seal<E>(pending: bool, error: E) -> Result<(), E> {
    if pending { Ok(()) } else { Err(error) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_scoped_caller_cannot_suspend_a_database_or_claim_another_reservation() {
    assert_eq!(database_suspension(true, 7), None);
    assert!(!acts_as_custodian(false, Some(true)));
    assert!(matches!(reservation(false, true), Reservation::Unavailable));
    assert!(matches!(reservation(true, false), Reservation::AlreadyBorn));
    assert_eq!(installed_at(false, 7, 9), Err(9));
    assert!(!import_cap(Some((true, false))));
    assert_eq!(replayed_restore(None::<u8>, 8), Err(8));
    assert_eq!(pending_seal(false, 7), Err(7));
}
