//! Pure Verus-verified state machines and decision rules for `erasure/src/passes/erasure.rs`:
//! successor chain bounds, leased-read refresh, removal retirement state, recovery confirmation,
//! archive review scheduling, and follow-up review expansion.
//!
//! `verification/verus/w9_we_steps` mounts this file and `rust/crates/erasure` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Count actual work even after page loss. Without work only a lossless claim needs a record.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (patched > 0 || punctured > 0 || sketches > 0 || sections > 0 || (claimed && !lost)),
))]
// lean-link: erase_review = RTDB.Erase.Review.RecordSweep
pub(super) fn record_sweep(
    patched: usize, punctured: usize, sketches: usize, sections: usize, claimed: bool, lost: bool,
) -> bool {
    patched != 0 || punctured != 0 || sketches != 0 || sections != 0 || (claimed && !lost)
}

/// The root answers for keys it protects. A lost predecessor has no root in this window.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!held && intersects)))]
// lean-link: erase_review = RTDB.Erase.Review.StagingHit
pub(super) fn staging_hit(held: bool, intersects: bool) -> bool {
    intersects && !held
}

/// Only an earlier claimant absent from both current root sets needs disposal evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!holding && !clear)))]
// lean-link: erase_review = RTDB.Erase.Review.Departed
pub(super) fn departed(holding: bool, clear: bool) -> bool {
    !(holding || clear)
}

/// An interrupted birth may acquire an image again until its disposal has begun.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (admitted || settled)))]
// lean-link: erase_review = RTDB.Erase.Review.CanRetire
pub(super) fn can_retire(admitted: bool, settled: bool) -> bool {
    admitted || settled
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: erase_review = RTDB.Erase.Review.overlayAfter
pub(super) open spec fn overlay_after_spec<T>(previous: Option<T>, patch: Option<T>, writes_data: bool) -> Option<T> {
    if writes_data { None } else {
        match patch { Some(current) => Some(current), None => previous }
    }
}

// lean-link: erase_review = RTDB.Erase.Review.disposalCredit
pub(super) open spec fn disposal_credit_spec<T>(database: T, through: u64, cleared: Option<bool>) -> Option<(T, u64)> {
    match cleared {
        Some(complete) => if complete { Some((database, through)) } else { None },
        None => None,
    }
}

}

/// After all leases expire, credit this member's terminal position only when its late writes
/// and deadline copies have both cleared. An incomplete sweep has no deadline reading.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == disposal_credit_spec(database, end, cleared),
))]
pub(super) fn disposal_credit<T>(database: T, end: u64, cleared: Option<bool>) -> Option<(T, u64)> {
    match cleared {
        Some(true) => Some((database, end)),
        Some(false) | None => None,
    }
}

/// Scheduling visit outcome for a disposed issuer's archive invitation based on its lease deadline.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DisposedArchiveAction {
    Done,
    Pending,
}

/// An explicitly empty overlay ends the search without installing a page view.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (pages > 0)))]
// lean-link: erase_review = RTDB.Erase.Review.AttachOverlay
pub(super) fn attach_overlay(pages: usize) -> bool {
    pages != 0
}

/// A new data object starts its own chain, even if its metadata also supplies an overlay.
/// A metadata-only patch can replace the overlay with an explicitly empty one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == overlay_after_spec(previous, patch, writes_data)))]
pub(super) fn overlay_after<T>(previous: Option<T>, patch: Option<T>, writes_data: bool) -> Option<T> {
    if writes_data { return None; }
    match patch {
        Some(overlay) => Some(overlay),
        None => previous,
    }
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
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (followed_some && is_leased)))]
// lean-link: erase_review = RTDB.Erase.Review.RefreshView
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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!(!root && !unsearched))))]
pub(super) fn owes_discharge(root: bool, unsearched: bool) -> bool {
    root || unsearched
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (audited || passed)))]
pub(super) fn attests_mask(audited: bool, passed: bool) -> bool {
    audited || passed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (same_digest && settled)))]
pub(super) fn recovery_confirmed(same_digest: bool, settled: bool) -> bool {
    same_digest && settled
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (covered && origins && losses)))]
pub(super) fn stable_coverage(covered: bool, losses: bool, origins: bool) -> bool {
    covered && losses && origins
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (passed && same_failures)))]
pub(super) fn archive_audit_stands(passed: bool, same_failures: bool) -> bool {
    passed && same_failures
}

/// The second reading must still certify the same recovery step and every member of the cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (recovered && same_step && expired && stable && audited && cleared)))]
// lean-link: erase_review = RTDB.Erase.Review.ArchiveBarrier
pub(super) fn archive_barrier(
    recovered: bool, same_step: bool, expired: bool, stable: bool, audited: bool, cleared: bool,
) -> bool {
    recovered && same_step && expired && stable && audited && cleared
}

/// No member clears the archive while either frames or images remain.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (frames && images)))]
// lean-link: erase_review = RTDB.Erase.Review.MemberCleared
pub(super) fn member_cleared(frames: bool, images: bool) -> bool {
    frames && images
}

/// A specific outstanding reason takes precedence over swap contention.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!blocked && moved)))]
// lean-link: erase_review = RTDB.Erase.Review.PassContended
pub(super) fn pass_contended(blocked: bool, moved: bool) -> bool {
    !blocked && moved
}

/// Only a missing patch or lost key can be excused by a recorded removal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (missing || lost || unavailable)))]
// lean-link: erase_review = RTDB.Erase.Review.PatchLost
pub(super) fn patch_lost(missing: bool, lost: bool, unavailable: bool) -> bool {
    missing || lost || unavailable
}

/// Only disposal can proceed past a corrupt metadata patch, retaining a gap.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (disposal && corrupt)))]
// lean-link: erase_review = RTDB.Erase.Review.SkipDamagedPatch
pub(super) fn skip_damaged_patch(disposal: bool, corrupt: bool) -> bool {
    disposal && corrupt
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lost_and_corrupt_patches_need_different_evidence() {
        assert!(patch_lost(false, true, false));
        assert!(!patch_lost(false, false, false));
        assert!(!skip_damaged_patch(false, true));
        assert!(skip_damaged_patch(true, true));
    }

    #[test]
    fn archive_evidence_must_still_agree_after_recovery() {
        assert!(archive_barrier(true, true, true, true, true, member_cleared(true, true)));
        assert!(!archive_barrier(true, false, true, true, true, true));
        assert!(!archive_barrier(true, true, true, true, true, member_cleared(true, false)));
        assert!(pass_contended(false, true));
        assert!(!pass_contended(true, true));
        assert!(recovery_confirmed(true, true));
        assert!(!recovery_confirmed(false, true));
        assert!(!recovery_confirmed(true, false));
        assert!(stable_coverage(true, true, true));
        assert!(!stable_coverage(false, true, true));
        assert!(!stable_coverage(true, false, true));
        assert!(!stable_coverage(true, true, false));
        assert!(archive_audit_stands(true, true));
        assert!(!archive_audit_stands(true, false));
        assert!(!archive_audit_stands(false, true));
    }

    #[test]
    fn lost_pages_never_count_as_an_empty_sweep_and_unprotected_keys_still_count() {
        for claimed in [false, true] {
            assert!(!record_sweep(0, 0, 0, 0, claimed, true));
            assert_eq!(record_sweep(0, 0, 0, 0, claimed, false), claimed);
            assert!(record_sweep(0, 0, 0, usize::MAX, claimed, true));
            assert!(record_sweep(0, 0, 1, 0, claimed, true));
            assert!(record_sweep(0, 1, 0, 0, claimed, true));
            assert!(record_sweep(1, 0, 0, 0, claimed, true));
        }
        assert!(staging_hit(false, true));
        assert!(!staging_hit(true, true));
        assert!(!staging_hit(false, false));
        assert!(!staging_hit(true, false));
    }

    #[test]
    fn a_data_replacement_severs_every_earlier_page_link() {
        let held = overlay_after(None, Some(vec![7]), false);
        let held = overlay_after(held, None, false);
        assert_eq!(held, Some(vec![7]));
        assert!(attach_overlay(held.as_ref().unwrap().len()));
        let empty = overlay_after(held, Some(Vec::new()), false);
        assert_eq!(empty, Some(Vec::new()));
        assert!(!attach_overlay(empty.as_ref().unwrap().len()));
        let fresh = overlay_after(empty, Some(vec![9]), true);
        assert_eq!(fresh, None);
        assert_eq!(overlay_after(fresh, None, false), None);
    }

    #[test]
    fn a_departed_member_needs_disposal_and_both_late_readings() {
        assert!(departed(false, false));
        assert!(!departed(true, false));
        assert!(!departed(false, true));
        assert!(!can_retire(false, false));
        assert!(can_retire(true, false));
        assert!(can_retire(false, true));
        for held in [None, Some(false)] {
            assert_eq!(disposal_credit(13, 0, held), None);
        }
        assert_eq!(disposal_credit(13, u64::MAX, Some(true)), Some((13, u64::MAX)));
    }
}
