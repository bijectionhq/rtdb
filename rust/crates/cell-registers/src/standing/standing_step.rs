//! Pure verified decision steps and state machines for `rtdb-cell-records::standing`.
//!
//! Covers receipt-key timestamp clamping, live-head standing validation and completed-resume
//! binding, relied-on suspension gating, retired-epoch floor projection, carried-field
//! optional equality checks, restore-change and quarantine-access predicates, resuming-order
//! and retired-move matching, and annex encode/decode validation.
//!
//! `verification/verus/w11_cchb_steps` mounts this file and `rust/crates/cell-registers` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Pure check result for a decoded live-head `Standing` place before cover checks.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum LivePlaceCheck {
    Admitted,
    UnexpectedEnded,
    UnsealedSuspension,
}

/// Non-negative millisecond value formatted into a `ReceiptKey` suffix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 0i64,
        issued_at_millis >= 0i64 ==> out == issued_at_millis,
        issued_at_millis < 0i64 ==> out == 0i64,
))]
pub fn receipt_key_clamped_millis(issued_at_millis: i64) -> i64 {
    if issued_at_millis < 0 {
        0
    } else {
        issued_at_millis
    }
}

/// Whether the observation is terminal, which `Standing::read_live` refuses immediately.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> is_end_head,
))]
pub fn live_head_is_ended(is_end_head: bool) -> bool {
    is_end_head
}

/// Prechecks that a live head's decoded standing is neither `Ended` nor unsealed `Suspending`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        is_ended ==> (out is UnexpectedEnded),
        (!is_ended && is_suspending) ==> (out is UnsealedSuspension),
        (!is_ended && !is_suspending) ==> (out is Admitted),
))]
pub fn live_standing_place_valid(is_ended: bool, is_suspending: bool) -> LivePlaceCheck {
    if is_ended {
        LivePlaceCheck::UnexpectedEnded
    } else if is_suspending {
        LivePlaceCheck::UnsealedSuspension
    } else {
        LivePlaceCheck::Admitted
    }
}

/// Whether a `CompletedResume` retained in `Serving` belongs to the observed head.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_db && completion_version <= head_version),
))]
pub fn completed_resume_belongs_to_head(
    same_db: bool,
    completion_version: u64,
    head_version: u64,
) -> bool {
    same_db && completion_version <= head_version
}

/// Whether `relied_on_by` needs to record reliance on an unrelied suspended standing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_suspended_unrelied && order_relies),
))]
pub fn relied_on_update_needed(is_suspended_unrelied: bool, order_relies: bool) -> bool {
    is_suspended_unrelied && order_relies
}

/// Retired-epoch floor exposed by `Standing::stand` and `Standing::retired_through` (`u64::MAX` when ended).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        is_ended ==> out == u64::MAX,
        !is_ended ==> out == service_retired,
))]
pub fn stand_retired_floor(is_ended: bool, service_retired: u64) -> u64 {
    if is_ended {
        u64::MAX
    } else {
        service_retired
    }
}

/// Optional carried-field equality: vacuously true when either side is absent, otherwise requires equality.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!both_present || eq),
))]
pub fn carried_optional_matches(both_present: bool, eq: bool) -> bool {
    !both_present || eq
}

/// Whether `after_restore` produced a distinct standing that must be persisted.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> standing_changed,
))]
pub fn after_restore_changed(standing_changed: bool) -> bool {
    standing_changed
}

/// Whether a `Standing` is resuming for a different `ResumeOrder` than the caller's.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_resuming && !order_eq),
))]
pub fn resuming_for_another_order(is_resuming: bool, order_eq: bool) -> bool {
    is_resuming && !order_eq
}

/// Whether a `Standing` records `id` as its retired pool move.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_retired && id_eq),
))]
pub fn retired_move_matches(has_retired: bool, id_eq: bool) -> bool {
    has_retired && id_eq
}

/// Whether `require_unquarantined` must refuse access for a quarantined standing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> is_quarantined,
))]
pub fn quarantine_refuses_access(is_quarantined: bool) -> bool {
    is_quarantined
}

/// Whether a `Standing` encodes to empty annex bytes (default untouched live state).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> is_default,
))]
pub fn standing_encode_is_empty(is_default: bool) -> bool {
    is_default
}

/// Whether an empty control annex decodes directly to `Standing::default()`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> is_empty,
))]
pub fn standing_decode_is_empty(is_empty: bool) -> bool {
    is_empty
}

/// Whether a decoded `Service::Resuming` standing satisfies its invariants (unquarantined and ordered).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!is_quarantined && ordered),
))]
pub fn decoded_resuming_valid(is_quarantined: bool, ordered: bool) -> bool {
    !is_quarantined && ordered
}

/// Whether a decoded `Service::Serving` with `CompletedResume` satisfies ordering and continuity.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (ordered && follows_successor),
))]
pub fn decoded_completed_resume_valid(ordered: bool, follows_successor: bool) -> bool {
    ordered && follows_successor
}
