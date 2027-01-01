//! Pure verified decision steps and state machines for `rtdb-cell::lifecycle::acts::birth`.
//!
//! Covers birth admission classification, unbound-timer cleanup and post-birth wake
//! gating, bound-head standing projection, standing-publication error suppression,
//! finish-birth conflict handling, inherited tenant access mapping, and unborn error routing.
//!
//! `verification/verus/w12_csde_steps` mounts this file and `rust/crates/cell` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (takes_name && !genesis && replay),
))]
pub(super) fn check_replay(takes_name: bool, genesis: bool, replay: bool) -> bool {
    replay && takes_name && !genesis
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!ended && !unbound),
))]
pub(super) fn published_head(ended: bool, unbound: bool) -> bool {
    !(ended || unbound)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!(takes_name && empty)),
))]
pub(super) fn may_report_birth(takes_name: bool, empty: bool) -> bool {
    !takes_name || !empty
}

/// What to report after trying to settle a refused fork.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ForkRefusal<E> {
    Spent,
    Report(E),
    Unsettled { refused: E, cause: E },
}

/// An id held by another origin supersedes the first refusal. An inconclusive read leaves it intact.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match settlement {
        Ok(spent) => if spent { ForkRefusal::Spent } else { ForkRefusal::Report(refused) },
        Err((taken, cause)) => if taken { ForkRefusal::Report(cause) }
            else { ForkRefusal::Unsettled { refused, cause } },
    },
))]
pub(super) fn fork_refusal<E>(refused: E, settlement: Result<bool, (bool, E)>) -> ForkRefusal<E> {
    match settlement {
        Ok(true) => ForkRefusal::Spent,
        Ok(false) => ForkRefusal::Report(refused),
        Err((true, taken)) => ForkRefusal::Report(taken),
        Err((false, cause)) => ForkRefusal::Unsettled { refused, cause },
    }
}

/// Pure tag mirroring `BirthAdmission`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BirthAdmissionTag {
    Fresh,
    Replay,
}

/// Pure tag mirroring `Option<&Standing>` for `bound_head`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StandingBoundTag {
    Absent,
    Live,
    Dropped,
    Sealed,
    Lost,
}

/// Projected head status for `bound_head`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BoundHeadKind {
    Absent,
    Living,
    Dropped,
    Sealed,
    Lost,
}

/// Pure tag mirroring `Option<AttachmentAccess>` for `inherited_tenant_access`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AttachmentAccessTag {
    Open,
    Restricted,
    ClosedOrAbsent,
}

/// Pure tag mirroring `TenantAccess` output of `inherited_tenant_access`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TenantAccessTag {
    Open,
    Restricted,
    Hidden,
}

/// The publication outcome, carrying the original failure only when the act failed.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum Unpublished<E> {
    Over,
    Moving,
    Unsettled,
    Failed(E),
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum BirthRefusal<E> {
    LifecycleConflict,
    ActOutcome,
    Propagate(E),
}

/// Classifies a birth attempt as `Fresh` (first claim on unbound name) or `Replay`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (is_first_claim && !already_bound) ==> (out is Fresh),
        (!is_first_claim || already_bound) ==> (out is Replay),
))]
pub fn birth_admission_kind(is_first_claim: bool, already_bound: bool) -> BirthAdmissionTag {
    if is_first_claim && !already_bound {
        BirthAdmissionTag::Fresh
    } else {
        BirthAdmissionTag::Replay
    }
}

/// Whether `birth_under_turn` should clear the armed unbound-birth timer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (cleared && has_timer),
))]
pub fn clear_unbound_timer_needed(cleared: bool, has_timer: bool) -> bool {
    cleared && has_timer
}

/// Whether `birth_under_turn` must wake a creation or branch to sign its birth evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (takes_name && birth_bytes_empty),
))]
pub fn post_birth_wake_needed(takes_name: bool, birth_bytes_empty: bool) -> bool {
    takes_name && birth_bytes_empty
}

/// Projects a standing tag to its `BoundHeadKind` for `bound_head`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (tag is Absent) ==> (out is Absent),
        (tag is Live) ==> (out is Living),
        (tag is Dropped) ==> (out is Dropped),
        (tag is Sealed) ==> (out is Sealed),
        (tag is Lost) ==> (out is Lost),
))]
pub fn bound_head_kind(tag: StandingBoundTag) -> BoundHeadKind {
    match tag {
        StandingBoundTag::Absent => BoundHeadKind::Absent,
        StandingBoundTag::Live => BoundHeadKind::Living,
        StandingBoundTag::Dropped => BoundHeadKind::Dropped,
        StandingBoundTag::Sealed => BoundHeadKind::Sealed,
        StandingBoundTag::Lost => BoundHeadKind::Lost,
    }
}

/// Whether `publish_standing` treats a failure as a benign already-gone/moved database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_gone || left_this_pool),
))]
pub fn standing_publish_ignores_error(is_gone: bool, left_this_pool: bool) -> bool {
    is_gone || left_this_pool
}

/// Whether `finish_birth_locked` returns `Ok(false)` on a `bind_born` conflict.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_name_taken || is_pool_closed),
))]
pub fn finish_birth_conflict_returns_false(is_name_taken: bool, is_pool_closed: bool) -> bool {
    is_name_taken || is_pool_closed
}

/// Maps a parent's `AttachmentAccess` category to the child's inherited `TenantAccess` category.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (tag is Open) ==> (out is Open),
        (tag is Restricted) ==> (out is Restricted),
        (tag is ClosedOrAbsent) ==> (out is Hidden),
))]
pub fn inherited_access_kind(tag: AttachmentAccessTag) -> TenantAccessTag {
    match tag {
        AttachmentAccessTag::Open => TenantAccessTag::Open,
        AttachmentAccessTag::Restricted => TenantAccessTag::Restricted,
        AttachmentAccessTag::ClosedOrAbsent => TenantAccessTag::Hidden,
    }
}

/// A failed act reports its exact cause. Only an ended database establishes a lifecycle conflict.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is LifecycleConflict <==> why is Over,
    out is ActOutcome <==> (why is Moving || why is Unsettled),
    why matches Unpublished::Failed(error) ==> out == BirthRefusal::Propagate(error),
))]
pub(super) fn unborn_step<E>(why: Unpublished<E>) -> BirthRefusal<E> {
    match why {
        Unpublished::Over => BirthRefusal::LifecycleConflict,
        Unpublished::Moving | Unpublished::Unsettled => BirthRefusal::ActOutcome,
        Unpublished::Failed(error) => BirthRefusal::Propagate(error),
    }
}

/// Whether a recorded birth states every term of the birth that is asked for. Each argument says that one term is the same.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (name && source && access && statement && audience && lost && lost_at),
))]
pub(super) fn same_terms(
    name: bool, source: bool, access: bool, statement: bool, audience: bool, lost: bool, lost_at: bool,
) -> bool {
    name && source && access && statement && audience && lost && lost_at
}
