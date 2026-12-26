//! Pure verified decision steps and state machines for `rtdb-cell::lifecycle::acts::birth`.
//!
//! Covers birth admission classification, unbound-timer cleanup and post-birth wake
//! gating, bound-head standing projection, standing-publication error suppression,
//! finish-birth conflict handling, inherited tenant access mapping, fork preparation
//! prechecks, prepared-record equality and conflict classification, prepare-blocking
//! disposition filtering, unborn error routing, and undiscarded error routing.
//!
//! `verification/verus/w12_csde_steps` mounts this file and `rust/crates/cell` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Pure tag mirroring `BirthAdmission`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum BirthAdmissionTag {
    Fresh,
    Replay,
}

/// Pure tag mirroring `Option<&Standing>` for `bound_head`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum StandingBoundTag {
    Absent,
    Live,
    Dropped,
    Sealed,
    Split,
    Lost,
}

/// Projected head status for `bound_head`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum BoundHeadKind {
    Absent,
    Living,
    Dropped,
    Sealed,
    Split,
    Lost,
}

/// Pure tag mirroring `Option<AttachmentAccess>` for `inherited_tenant_access`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum AttachmentAccessTag {
    Open,
    Restricted,
    ClosedOrAbsent,
}

/// Pure tag mirroring `TenantAccess` output of `inherited_tenant_access`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum TenantAccessTag {
    Open,
    Restricted,
    Hidden,
}

/// Precheck verdict shared by `prepare_fork` and `discard_fork`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ForkPrecheckVerdict {
    Admitted,
    SameDatabase,
    MissingCutTime,
}

/// Pure tag mirroring `ForkDisposition` variants for `prepare_fork_under_turn`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ForkDispositionTag {
    Active,
    Ended,
    Expired,
    Discarding,
    Discarded,
}

/// Pure tag mirroring `bind_run::Unborn`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum UnbornTag {
    Over,
    Moving,
    Unsettled,
    Failed,
}

/// Error category mapped by `unborn`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum UnbornErrorKind {
    LifecycleConflict,
    ActOutcome,
    Propagate,
}

/// Pure tag mirroring `discard_run::Undone`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum UndoneTag {
    Spent,
    EndsItself,
    Attached,
    Another,
    Moved,
    Unsettled,
    Failed,
}

/// Error category mapped by `undiscarded`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum UndiscardedErrorKind {
    ForkIdSpent,
    EndsItself,
    AttachSelected,
    AnotherReservation,
    DispositionMoved,
    ActOutcome,
    Propagate,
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

/// Whether `birth_under_turn` must wake the newly created database to sign its birth evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_created && birth_bytes_empty),
))]
pub fn post_birth_wake_needed(is_created: bool, birth_bytes_empty: bool) -> bool {
    is_created && birth_bytes_empty
}

/// Projects a standing tag to its `BoundHeadKind` for `bound_head`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (tag is Absent) ==> (out is Absent),
        (tag is Live) ==> (out is Living),
        (tag is Dropped) ==> (out is Dropped),
        (tag is Sealed) ==> (out is Sealed),
        (tag is Split) ==> (out is Split),
        (tag is Lost) ==> (out is Lost),
))]
pub fn bound_head_kind(tag: StandingBoundTag) -> BoundHeadKind {
    match tag {
        StandingBoundTag::Absent => BoundHeadKind::Absent,
        StandingBoundTag::Live => BoundHeadKind::Living,
        StandingBoundTag::Dropped => BoundHeadKind::Dropped,
        StandingBoundTag::Sealed => BoundHeadKind::Sealed,
        StandingBoundTag::Split => BoundHeadKind::Split,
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

/// Validates distinct parent/child identity and required cut time for filtered forks.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        same_database ==> (out is SameDatabase),
        (!same_database && is_filtered && !has_cut_time) ==> (out is MissingCutTime),
        (!same_database && (!is_filtered || has_cut_time)) ==> (out is Admitted),
))]
pub fn fork_precheck(
    same_database: bool,
    is_filtered: bool,
    has_cut_time: bool,
) -> ForkPrecheckVerdict {
    if same_database {
        ForkPrecheckVerdict::SameDatabase
    } else if is_filtered && !has_cut_time {
        ForkPrecheckVerdict::MissingCutTime
    } else {
        ForkPrecheckVerdict::Admitted
    }
}

/// Whether an existing `NamedRecord` matches a prepared fork's expected fields.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (has_bound && same_source && same_feed_key && same_pool
            && same_statement && same_preparation && same_seed),
))]
pub fn prepared_record_matches(
    has_bound: bool,
    same_source: bool,
    same_feed_key: bool,
    same_pool: bool,
    same_statement: bool,
    same_preparation: bool,
    same_seed: bool,
) -> bool {
    has_bound && same_source && same_feed_key && same_pool && same_statement && same_preparation && same_seed
}

/// Whether a conflict in `record_prepared` reports `fork_conflict` rather than `birth_conflict`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_bound && has_reservation_pool),
))]
pub fn prepared_conflict_is_fork(has_bound: bool, has_reservation_pool: bool) -> bool {
    has_bound && has_reservation_pool
}

/// Whether a `ForkDisposition` blocks `prepare_fork_under_turn` because discard/end owns the reservation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(tag is Active),
))]
pub fn fork_disposition_blocks_prepare(tag: ForkDispositionTag) -> bool {
    match tag {
        ForkDispositionTag::Active => false,
        ForkDispositionTag::Ended
        | ForkDispositionTag::Expired
        | ForkDispositionTag::Discarding
        | ForkDispositionTag::Discarded => true,
    }
}

/// Maps `bind_run::Unborn` to its refusal category.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (tag is Over) ==> (out is LifecycleConflict),
        (tag is Moving || tag is Unsettled) ==> (out is ActOutcome),
        (tag is Failed) ==> (out is Propagate),
))]
pub fn unborn_error_kind(tag: UnbornTag) -> UnbornErrorKind {
    match tag {
        UnbornTag::Over => UnbornErrorKind::LifecycleConflict,
        UnbornTag::Moving | UnbornTag::Unsettled => UnbornErrorKind::ActOutcome,
        UnbornTag::Failed => UnbornErrorKind::Propagate,
    }
}

/// Maps `discard_run::Undone` to its refusal category.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (tag is Spent) ==> (out is ForkIdSpent),
        (tag is EndsItself) ==> (out is EndsItself),
        (tag is Attached) ==> (out is AttachSelected),
        (tag is Another) ==> (out is AnotherReservation),
        (tag is Moved) ==> (out is DispositionMoved),
        (tag is Unsettled) ==> (out is ActOutcome),
        (tag is Failed) ==> (out is Propagate),
))]
pub fn undiscarded_error_kind(tag: UndoneTag) -> UndiscardedErrorKind {
    match tag {
        UndoneTag::Spent => UndiscardedErrorKind::ForkIdSpent,
        UndoneTag::EndsItself => UndiscardedErrorKind::EndsItself,
        UndoneTag::Attached => UndiscardedErrorKind::AttachSelected,
        UndoneTag::Another => UndiscardedErrorKind::AnotherReservation,
        UndoneTag::Moved => UndiscardedErrorKind::DispositionMoved,
        UndoneTag::Unsettled => UndiscardedErrorKind::ActOutcome,
        UndoneTag::Failed => UndiscardedErrorKind::Propagate,
    }
}
