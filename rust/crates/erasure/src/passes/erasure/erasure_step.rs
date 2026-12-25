//! Pure Verus-verified state machines and decision rules for `erasure/src/passes/erasure.rs`:
//! successor chain bounds, leased-read refresh, removal retirement state, recovery confirmation,
//! archive review scheduling, and follow-up review expansion.
//!
//! `verification/verus/w9_we_steps` mounts this file and `rust/crates/erasure` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Scheduling visit outcome for a disposed issuer's archive invitation based on its lease deadline.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DisposedArchiveAction {
    Done,
    Pending,
}

/// Whether a metadata successor walk exceeded the maximum chain length `limit`.
#[cfg_attr(verus_keep_ghost, verus_spec(exceeded =>
    ensures
        exceeded == (links > limit),
))]
pub fn successor_chain_exceeded(links: usize, limit: usize) -> bool {
    links > limit
}

/// Whether a page-overlay successor hop reached the chain length bound `limit`.
#[cfg_attr(verus_keep_ghost, verus_spec(exhausted =>
    ensures
        exhausted == (hop >= limit),
))]
pub fn successor_hop_exhausted(hop: usize, limit: usize) -> bool {
    hop >= limit
}

/// Whether `LineageSuccessors::follow` must re-resolve fresh after observing a successor on a leased read.
#[cfg_attr(verus_keep_ghost, verus_spec(reread =>
    ensures
        reread == (followed_some && is_leased),
))]
pub fn should_reread_fresh(followed_some: bool, is_leased: bool) -> bool {
    followed_some && is_leased
}

/// Whether collection has already closed an object for removal (`Owed` or `Settled`).
#[cfg_attr(verus_keep_ghost, verus_spec(began =>
    ensures
        began == (is_owed || is_settled),
))]
pub fn removal_state_began(is_owed: bool, is_settled: bool) -> bool {
    is_owed || is_settled
}

/// Whether a disposal successor walk skips an unfollowed object because collection already began removing it.
#[cfg_attr(verus_keep_ghost, verus_spec(accounted =>
    ensures
        accounted == (is_disposal && (claimed || removal_began)),
))]
pub fn disposal_walk_accounts_for(is_disposal: bool, claimed: bool, removal_began: bool) -> bool {
    is_disposal && (claimed || removal_began)
}

/// Whether a disposal walk ignores a missing keyring or patch because removal already began.
#[cfg_attr(verus_keep_ghost, verus_spec(removed =>
    ensures
        removed == (is_disposal && removal_began),
))]
pub fn disposal_walk_removed(is_disposal: bool, removal_began: bool) -> bool {
    is_disposal && removal_began
}

/// Whether follow-up frame reviews must also re-arm previously covered members.
#[cfg_attr(verus_keep_ghost, verus_spec(expand =>
    ensures
        expand == (!recovery_settled || patched > 0 || punctured > 0),
))]
pub fn follow_up_reviews_need_prior(
    recovery_settled: bool,
    patched: usize,
    punctured: usize,
) -> bool {
    !recovery_settled || patched > 0 || punctured > 0
}

/// Whether a covered member still needs frame/image review during `settle_archived`.
#[cfg_attr(verus_keep_ghost, verus_spec(needs =>
    ensures
        needs == (!images_retired || (has_follow_ups && !frames_destroyed)),
))]
pub fn member_needs_archive_review(
    images_retired: bool,
    has_follow_ups: bool,
    frames_destroyed: bool,
) -> bool {
    !images_retired || (has_follow_ups && !frames_destroyed)
}

/// Maps a disposed issuer's lease verdict (`Past` vs not past) to `Done` or `Pending`.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        lease_past ==> (action is Done),
        !lease_past ==> (action is Pending),
))]
pub fn disposed_archive_action(lease_past: bool) -> DisposedArchiveAction {
    if lease_past {
        DisposedArchiveAction::Done
    } else {
        DisposedArchiveAction::Pending
    }
}

