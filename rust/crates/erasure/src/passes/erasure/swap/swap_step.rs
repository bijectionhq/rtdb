//! Pure verified decision steps and state machines for `rtdb-erasure::passes::erasure::swap`.
//!
//! Covers closed-swap floor tracking and generation coverage, attempt lease sizing and
//! tightening, margin-spent retry escalation, failed-attempt upload disposal gating,
//! positive lease-deadline validation, keyring settlement classification, publisher-ring
//! admission, discard-claim bucketing, overlay-repair target terminality, swap admission
//! decision mapping, and sketch-page puncture eligibility.
//!
//! `verification/verus/w12_csde_steps` mounts this file and `rust/crates/erasure` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Pure tag mirroring `KeyringRegions` for `require_ring_settled`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyringRegionTag {
    Retired,
    Live,
    Absent,
    Behind,
}

/// Verdict of `require_ring_settled`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RingSettledVerdict {
    OkRetired,
    OkLive,
    KeyMissing,
    HomeBusy,
    HomeConflict,
}

/// Classification bucket for a single upload claim inside `discard_claims`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiscardClaimBucket {
    RetireRing,
    PunctureShared,
    UnsealedObject,
}

/// Pure tag mirroring `SwapAdmission`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SwapAdmissionTag {
    Send,
    Rebuild,
}

/// Whether a newly observed `closed_through` strictly raises the recorded maximum.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> observed > current,
))]
pub fn closed_swap_higher(observed: u64, current: u64) -> bool {
    observed > current
}

/// Whether a ring's closed swap floor covers (refuses) `generation`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> floor >= generation,
))]
pub fn closed_floor_covers_generation(floor: u64, generation: u64) -> bool {
    floor >= generation
}

/// Selects the attempt lease duration in seconds (`long_secs` after a prior `MarginSpent`, else `short_secs`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        outlasted ==> out == long_secs,
        !outlasted ==> out == short_secs,
))]
pub fn lease_duration_select(outlasted: bool, short_secs: u64, long_secs: u64) -> u64 {
    if outlasted {
        long_secs
    } else {
        short_secs
    }
}

/// Clamps the tightened test lease duration to never exceed the chosen attempt lease.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= tight_secs && out <= lease_secs,
        out == tight_secs || out == lease_secs,
))]
pub fn tight_lease_clamp(tight_secs: u64, lease_secs: u64) -> u64 {
    if tight_secs <= lease_secs {
        tight_secs
    } else {
        lease_secs
    }
}

/// Whether `SwapAttempt::MarginSpent` escalates to a second (long-lease) retry rather than failing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !already_outlasted,
))]
pub fn margin_spent_retries(already_outlasted: bool) -> bool {
    !already_outlasted
}

/// Whether an unsuccessful attempt that never entered the swap loop must discard its uploads.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!is_done && !swapped),
))]
pub fn failed_attempt_discards(is_done: bool, swapped: bool) -> bool {
    !is_done && !swapped
}

/// Validates a strictly positive signed microsecond deadline as a `u64` natural lease.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(v) ==> (micros > 0i64 && v as int == micros as int),
        out is None ==> micros <= 0i64,
))]
pub fn natural_lease_positive(micros: i64) -> Option<u64> {
    if micros > 0 {
        Some(micros as u64)
    } else {
        None
    }
}

/// Classifies `KeyringRegions` settlement under `allow_live`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (kind is Retired) ==> (out is OkRetired),
        (kind is Live && allow_live) ==> (out is OkLive),
        (kind is Live && !allow_live) ==> (out is HomeConflict),
        (kind is Absent) ==> (out is KeyMissing),
        (kind is Behind) ==> (out is HomeBusy),
))]
pub fn ring_settled_outcome(kind: KeyringRegionTag, allow_live: bool) -> RingSettledVerdict {
    match kind {
        KeyringRegionTag::Retired => RingSettledVerdict::OkRetired,
        KeyringRegionTag::Live => {
            if allow_live {
                RingSettledVerdict::OkLive
            } else {
                RingSettledVerdict::HomeConflict
            }
        }
        KeyringRegionTag::Absent => RingSettledVerdict::KeyMissing,
        KeyringRegionTag::Behind => RingSettledVerdict::HomeBusy,
    }
}

/// Whether a settled publisher ring is still live (retired rings cannot confirm a publisher).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !is_retired,
))]
pub fn publisher_ring_admitted(is_retired: bool) -> bool {
    !is_retired
}

/// Buckets a claim during `discard_claims` into whole-ring retirement, shared-ring puncture, or unsealed removal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !has_ring ==> (out is UnsealedObject),
        (has_ring && !ring_is_live) ==> (out is RetireRing),
        (has_ring && ring_is_live) ==> (out is PunctureShared),
))]
pub fn discard_claim_bucket(has_ring: bool, ring_is_live: bool) -> DiscardClaimBucket {
    if !has_ring {
        DiscardClaimBucket::UnsealedObject
    } else if ring_is_live {
        DiscardClaimBucket::PunctureShared
    } else {
        DiscardClaimBucket::RetireRing
    }
}

/// Whether an overlay-repair target page is in bounds and has no further successor link.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (target_page < page_count && !has_successor),
))]
pub fn repair_target_terminal(
    target_page: u32,
    page_count: u32,
    has_successor: bool,
) -> bool {
    target_page < page_count && !has_successor
}

/// Maps `lapse::before(deadline, minimum)` to `SwapAdmissionTag::Send` or `Rebuild`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        is_before ==> (out is Send),
        !is_before ==> (out is Rebuild),
))]
pub fn swap_admission_from_before(is_before: bool) -> SwapAdmissionTag {
    if is_before {
        SwapAdmissionTag::Send
    } else {
        SwapAdmissionTag::Rebuild
    }
}

/// Whether a candidate sketch page object is eligible for whole-object puncture.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_puncture && is_unit),
))]
pub fn sketch_object_eligible(has_puncture: bool, is_unit: bool) -> bool {
    has_puncture && is_unit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (moved && !unknown && rebuilds < limit)))]
pub(super) fn retry_moved(moved: bool, unknown: bool, rebuilds: usize, limit: usize) -> bool {
    moved && !unknown && rebuilds < limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!(deferred == 0 || dependencies == 0))))]
pub(super) fn requires_publisher(deferred: usize, dependencies: usize) -> bool {
    deferred != 0 && dependencies != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (unknown || damaged)))]
pub(super) fn retain_dependencies(unknown: bool, damaged: bool) -> bool {
    unknown || damaged
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (reached && !overlaid)))]
pub(super) fn patch_original_page(reached: bool, overlaid: bool) -> bool {
    reached && !overlaid
}

/// Both the closed-floor and moved-successor guards admit only a retry below their budget.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires used < usize::MAX,
    ensures out == used + 1,
))]
pub(super) fn charge_retry(used: usize) -> usize {
    used + 1
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn retry_consumes_the_last_slot() {
    let used = charge_retry(2);
    assert_eq!(used, 3);
    assert!(!retry_moved(true, false, used, 3));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if !allowed { Some(false) } else if edited { Some(true) } else { None }),
))]
pub fn original_known(allowed: bool, edited: bool) -> Option<bool> {
    if !allowed { Some(false) } else if edited { Some(true) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (pages > 0 && allowed),
))]
pub fn repair_allowed(pages: usize, allowed: bool) -> bool {
    pages != 0 && allowed
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn outside_reads_prevent_repair_and_retirement() {
    assert_eq!(original_known(false, true), Some(false));
    assert_eq!(original_known(true, false), None);
    assert_eq!(original_known(true, true), Some(true));
    assert!(!repair_allowed(1, false));
    assert!(!repair_allowed(0, true));
    assert!(repair_allowed(1, true));
}
