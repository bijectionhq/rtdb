//! Pure verified decision steps and state machines for `rtdb-database::replica`.
//!
//! Covers push-notification construction and rejection validation, bounded push-feed
//! capacity clamping, burst coalescing and lag accounting, applied-head admission,
//! cut-wait wake readiness, served-claim coverage, replica following and tail-publish
//! eligibility, mask-backoff ceiling detection, certified-hint monotonicity, targeted
//! catch-up abort gating, and fenced-progress end detection.
//!
//! `verification/verus/w12_csde_steps` mounts this file and `rust/crates/database` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Construction verdict for `PushBatchNotification::new`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PushBuildVerdict {
    Valid,
    ZeroLsn,
    ForeignCut,
    InvalidProof,
}

/// Pure tag mirroring `PushRejection`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PushRejectionTag {
    DatabaseMismatch,
    CutDatabaseMismatch,
    ZeroLsn,
    InvalidQuorumProof,
}

/// Validates fields of `PushBatchNotification::new` in priority order (LSN, cut database, quorum proof).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        lsn == 0u64 ==> (out is ZeroLsn),
        (lsn != 0u64 && !cut_db_eq) ==> (out is ForeignCut),
        (lsn != 0u64 && cut_db_eq && !proof_well_formed) ==> (out is InvalidProof),
        (lsn != 0u64 && cut_db_eq && proof_well_formed) ==> (out is Valid),
))]
pub fn push_batch_validation(
    lsn: u64,
    cut_db_eq: bool,
    proof_well_formed: bool,
) -> PushBuildVerdict {
    if lsn == 0 {
        PushBuildVerdict::ZeroLsn
    } else if !cut_db_eq {
        PushBuildVerdict::ForeignCut
    } else if !proof_well_formed {
        PushBuildVerdict::InvalidProof
    } else {
        PushBuildVerdict::Valid
    }
}

/// Validates a push notification for `verify_for`, returning the highest-priority rejection if invalid.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !db_eq ==> (out matches Some(PushRejectionTag::DatabaseMismatch)),
        (db_eq && !cut_db_eq) ==> (out matches Some(PushRejectionTag::CutDatabaseMismatch)),
        (db_eq && cut_db_eq && lsn == 0u64) ==> (out matches Some(PushRejectionTag::ZeroLsn)),
        (db_eq && cut_db_eq && lsn != 0u64 && !proof_well_formed) ==> (out matches Some(PushRejectionTag::InvalidQuorumProof)),
        (db_eq && cut_db_eq && lsn != 0u64 && proof_well_formed) ==> (out is None),
))]
pub fn push_rejection_check(
    db_eq: bool,
    cut_db_eq: bool,
    lsn: u64,
    proof_well_formed: bool,
) -> Option<PushRejectionTag> {
    if !db_eq {
        Some(PushRejectionTag::DatabaseMismatch)
    } else if !cut_db_eq {
        Some(PushRejectionTag::CutDatabaseMismatch)
    } else if lsn == 0 {
        Some(PushRejectionTag::ZeroLsn)
    } else if !proof_well_formed {
        Some(PushRejectionTag::InvalidQuorumProof)
    } else {
        None
    }
}

/// Clamps push-feed channel capacity to at least 1.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 1usize,
        requested >= 1usize ==> out == requested,
        requested == 0usize ==> out == 1usize,
))]
pub fn push_feed_capacity(requested: usize) -> usize {
    if requested >= 1 {
        requested
    } else {
        1
    }
}

/// Whether `next` replaces `latest` during push-burst coalescing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (same_db && proof_well_formed && (!same_segment || next_lsn > latest_lsn)),
))]
pub fn coalesce_replaces_latest(
    same_db: bool,
    proof_well_formed: bool,
    same_segment: bool,
    next_lsn: u64,
    latest_lsn: u64,
) -> bool {
    same_db && proof_well_formed && (!same_segment || next_lsn > latest_lsn)
}

/// Saturating addition of skipped push notification counts across coalesced lag events.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (total as int + skipped as int <= u64::MAX as int) ==> out as int == total as int + skipped as int,
        (total as int + skipped as int > u64::MAX as int) ==> out == u64::MAX,
))]
pub fn coalesced_skipped_add(total: u64, skipped: u64) -> u64 {
    if total <= u64::MAX - skipped {
        total + skipped
    } else {
        u64::MAX
    }
}

/// Whether an `AppliedHead` admits a read requiring `min_cut`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_head && cut_position >= min_cut),
))]
pub fn applied_head_admits(has_head: bool, cut_position: u64, min_cut: u64) -> bool {
    has_head && cut_position >= min_cut
}

/// Whether `wait_for_cut` stops waiting on the watch update (ended, head reached, or faulted).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (ended || is_head_or_faulted),
))]
pub fn wait_cut_ready(ended: bool, is_head_or_faulted: bool) -> bool {
    ended || is_head_or_faulted
}

/// Whether a kept `Claimed` record still covers `position` without needing renewal or re-checking.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_asked && same_position && before_renew && !lapsed),
))]
pub fn claimed_covers_position(
    is_asked: bool,
    same_position: bool,
    before_renew: bool,
    lapsed: bool,
) -> bool {
    is_asked && same_position && before_renew && !lapsed
}

/// Whether a replica turn still actively follows its log (neither regressed nor ended).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!has_regressed && !ended),
))]
pub fn replica_following(has_regressed: bool, ended: bool) -> bool {
    !has_regressed && !ended
}

/// Whether mask-refresh backoff just reached `ceiling` for the first time (triggering a warning).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (pause == ceiling && !(before matches Some(b) && b == ceiling)),
))]
pub fn mask_backoff_hit_ceiling(pause: u64, before: Option<u64>, ceiling: u64) -> bool {
    match before {
        Some(b) => pause == ceiling && b != ceiling,
        None => pause == ceiling,
    }
}

/// Whether `publish` treats the replica as still following the unended tail.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!ended && !has_fault),
))]
pub fn publish_follows_tail(ended: bool, has_fault: bool) -> bool {
    !ended && !has_fault
}

/// Whether a certified position strictly advances the watch high-water mark.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> position > highest,
))]
pub fn hint_should_advance(position: u64, highest: u64) -> bool {
    position > highest
}

/// Whether a targeted catch-up failure must abort immediately rather than falling back to head catch-up.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_fenced || has_regressed),
))]
pub fn target_catch_up_aborts(is_fenced: bool, has_regressed: bool) -> bool {
    is_fenced || has_regressed
}

/// Whether a `Fenced` error during `progress()` ends the replica while returning its committed prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_fenced && has_committed),
))]
pub fn progress_fenced_ends(is_fenced: bool, has_committed: bool) -> bool {
    is_fenced && has_committed
}
