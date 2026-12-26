//! Pure verified decision steps and state machines for `rtdb-cell::decide`.
//!
//! Covers place-to-head-at projection, head-stage tagging, parked-segment ownership,
//! loss-evidence completeness admission, declared-loss successor matching, certified-loss
//! attestation checking, quorum-sealed predecessor coverage, keeper-silence error
//! classification, undecided-predecessor routing, loss-coverage basis gating, uncovered
//! frontier calculation, replaced-member predecessor gating, and wake-permit reachability.
//!
//! `verification/verus/w12_csde_steps` mounts this file and `rust/crates/cell` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Pure tag mirroring `Place`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PlaceTag {
    EndedNoMove,
    EndedMoved,
    Writer,
    Here,
    Parked,
}

/// Pure tag mirroring `HeadAt`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum HeadAtTag {
    Ended,
    OtherPool,
    OtherWriter,
    Here,
    Parked,
}

/// Pure tag mirroring `Head` variants for stage classification.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum HeadKindTag {
    Hot,
    Cold,
    End,
}

/// Pure tag mirroring `Stage`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum StageTag {
    Hot,
    Cold,
    End,
}

/// Pre-verification outcome for `certified_loss`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CertifiedLossCheck {
    Admitted,
    NotDeclaredLoss,
    OtherAttestation,
}

/// Error classification for `replaced_stands`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ReplacedStandsKind {
    Refuted,
    SilentUnlisted,
    OtherPool,
}

/// Projects a `Place` tag to its `HeadAt` tag for `wake_step` and `refused_step`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (place is EndedNoMove) ==> (out is Ended),
        (place is EndedMoved) ==> (out is OtherPool),
        (place is Writer) ==> (out is OtherWriter),
        (place is Here) ==> (out is Here),
        (place is Parked) ==> (out is Parked),
))]
pub fn place_head_at(place: PlaceTag) -> HeadAtTag {
    match place {
        PlaceTag::EndedNoMove => HeadAtTag::Ended,
        PlaceTag::EndedMoved => HeadAtTag::OtherPool,
        PlaceTag::Writer => HeadAtTag::OtherWriter,
        PlaceTag::Here => HeadAtTag::Here,
        PlaceTag::Parked => HeadAtTag::Parked,
    }
}

/// Maps a `Head` variant tag to its lifecycle `Stage` tag.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (head is Hot) ==> (out is Hot),
        (head is Cold) ==> (out is Cold),
        (head is End) ==> (out is End),
))]
pub fn head_stage_tag(head: HeadKindTag) -> StageTag {
    match head {
        HeadKindTag::Hot => StageTag::Hot,
        HeadKindTag::Cold => StageTag::Cold,
        HeadKindTag::End => StageTag::End,
    }
}

/// Whether `parked_segment` extracts a segment from a head (hot head owned by `me`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_hot && writer_eq_me),
))]
pub fn parked_segment_owned(is_hot: bool, writer_eq_me: bool) -> bool {
    is_hot && writer_eq_me
}

/// Whether a wake permit reaches the current head's writer (only when `place` is `Writer`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_writer && permit_reaches),
))]
pub fn wake_permit_reaches(is_writer: bool, permit_reaches: bool) -> bool {
    is_writer && permit_reaches
}

/// Whether `names_members_of` accepts `replaced` against a predecessor (must be a segment predecessor).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_segment_predecessor && all_named),
))]
pub fn names_members_predecessor_admitted(is_segment_predecessor: bool, all_named: bool) -> bool {
    is_segment_predecessor && all_named
}

/// Whether `loss` sees a head already sealed lost to the requested `successor`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_lost_end && has_named_successor && successor_eq),
))]
pub fn loss_successor_matches(
    is_lost_end: bool,
    has_named_successor: bool,
    successor_eq: bool,
) -> bool {
    is_lost_end && has_named_successor && successor_eq
}

/// Pre-verification check for `certified_loss` before running cryptographic certificate verification.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !is_lost_end_with_cert ==> (out is NotDeclaredLoss),
        (is_lost_end_with_cert && !evidence_eq) ==> (out is OtherAttestation),
        (is_lost_end_with_cert && evidence_eq) ==> (out is Admitted),
))]
pub fn certified_loss_check(
    is_lost_end_with_cert: bool,
    evidence_eq: bool,
) -> CertifiedLossCheck {
    if !is_lost_end_with_cert {
        CertifiedLossCheck::NotDeclaredLoss
    } else if !evidence_eq {
        CertifiedLossCheck::OtherAttestation
    } else {
        CertifiedLossCheck::Admitted
    }
}

/// Whether `sealed_by_quorum` finds the predecessor segment covered by `evidence`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_segment_predecessor && covered),
))]
pub fn sealed_by_quorum_covered(is_segment_predecessor: bool, covered: bool) -> bool {
    is_segment_predecessor && covered
}

/// Whether a boundary recovery error means no keeper supplied the sealed segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_log_unavailable || is_genesis_missing),
))]
pub fn keepers_gave_nothing_code(is_log_unavailable: bool, is_genesis_missing: bool) -> bool {
    is_log_unavailable || is_genesis_missing
}

/// Classifies an undecided predecessor segment into refuted, silent-unlisted, or other-pool refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !is_members ==> (out is OtherPool),
        (is_members && has_answering) ==> (out is Refuted),
        (is_members && !has_answering) ==> (out is SilentUnlisted),
))]
pub fn replaced_stands_kind(is_members: bool, has_answering: bool) -> ReplacedStandsKind {
    if !is_members {
        ReplacedStandsKind::OtherPool
    } else if has_answering {
        ReplacedStandsKind::Refuted
    } else {
        ReplacedStandsKind::SilentUnlisted
    }
}

/// Whether a durable point covers an optional segment base (`None` is always covered).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!has_base || durable_covers),
))]
pub fn loss_covers_base(has_base: bool, durable_covers: bool) -> bool {
    !has_base || durable_covers
}

/// Computes the predecessor frontier `base.saturating_sub(1)` reported by `loss_uncovered`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        base > 0u64 ==> out == base - 1u64,
        base == 0u64 ==> out == 0u64,
))]
pub fn loss_uncovered_frontier(base: u64) -> u64 {
    if base > 0 {
        base - 1
    } else {
        0
    }
}
