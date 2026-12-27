//! Pure submission admission, scoping, sweep, guard and refusal decisions.
//!
//! Verified in the `typed_engine_steps` Verus area.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Valid-time coverage of a whole-row delete.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DeleteCoverage {
    FromCommit,
    All,
}

/// Whether a split `(place, id)` sweep key has non-empty parts within `max_key_bytes`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (place_len > 0 && place_len <= max_key_bytes && id_len > 0 && id_len <= max_key_bytes),
))]
pub fn valid_sweep_key_parts(place_len: usize, id_len: usize, max_key_bytes: usize) -> bool {
    place_len > 0 && place_len <= max_key_bytes && id_len > 0 && id_len <= max_key_bytes
}

/// Whether a canonical sweep or reclaim page submission is admissible.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (alone && filled && ascends && all_valid),
))]
pub fn admits_canonical_page(alone: bool, filled: bool, ascends: bool, all_valid: bool) -> bool {
    alone && filled && ascends && all_valid
}

/// Whether a bound-seed page is well-formed within `max_keys`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (keys_len <= max_keys && bounds_non_empty && lies_between),
))]
pub fn valid_seed_page(keys_len: usize, max_keys: usize, bounds_non_empty: bool, lies_between: bool) -> bool {
    keys_len <= max_keys && bounds_non_empty && lies_between
}

/// Whether a fence lineage declaration matches the presence of fence writes in the submission.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (has_lineage == has_fence_writes),
))]
pub fn fence_lineage_matches(has_lineage: bool, has_fence_writes: bool) -> bool {
    has_lineage == has_fence_writes
}

/// Whether a submission contains only fence writes with no guards.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (guards_len == 0 && ops_len > 0 && all_fence),
))]
pub fn is_fence_only(
    guards_len: usize,
    ops_len: usize,
    all_fence: bool,
) -> bool {
    guards_len == 0 && ops_len > 0 && all_fence
}

/// Saturating scheduling record estimate across guards and operations.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= ops,
        guards as int + ops as int <= usize::MAX as int
            ==> out as int == guards as int + ops as int,
        guards as int + ops as int > usize::MAX as int
            ==> out == usize::MAX,
))]
pub fn decision_record_total(guards: usize, ops: usize) -> usize {
    if guards <= usize::MAX - ops { guards + ops } else { usize::MAX }
}

/// Valid-time coverage of a whole-row delete based on whether the table tracks valid time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        valid_time ==> out is FromCommit,
        !valid_time ==> out is All,
))]
pub fn delete_coverage(valid_time: bool) -> DeleteCoverage {
    if valid_time { DeleteCoverage::FromCommit } else { DeleteCoverage::All }
}

/// Whether an actor identity is required for this submission.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (has_fence_lineage || adds_owner_counters),
))]
pub fn requires_actor(has_fence_lineage: bool, adds_owner_counters: bool) -> bool {
    has_fence_lineage || adds_owner_counters
}

/// Whether a stage-expiry submission is alone and matches the perpetual retry key's stamp.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (alone && stamp_matches),
))]
pub fn admits_stage_expiry(alone: bool, stamp_matches: bool) -> bool {
    alone && stamp_matches
}

/// Only an unrecorded refusal can leave prior use of the retry key undecided.
#[derive(Clone, Copy)]
pub(super) enum EvidenceKind {
    Applied,
    Validated,
    Refused,
    IncarnationChanged,
    FencesUnenrolled,
    OtherUnrecorded,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn applied(kind: EvidenceKind) -> bool {
    kind is Applied
}

pub(super) open spec fn uncertain(kind: EvidenceKind) -> bool {
    kind is IncarnationChanged || kind is FencesUnenrolled
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == applied(kind)))]
pub(super) fn is_applied(kind: EvidenceKind) -> bool {
    matches!(kind, EvidenceKind::Applied)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == uncertain(kind)))]
pub(super) fn prior_use_unknown(kind: EvidenceKind) -> bool {
    matches!(kind, EvidenceKind::IncarnationChanged | EvidenceKind::FencesUnenrolled)
}

#[cfg(test)]
mod evidence_tests {
    use super::{EvidenceKind::*, is_applied, prior_use_unknown};

    #[test]
    fn application_and_prior_use_are_distinct() {
        for (kind, applied, unknown) in [
            (Applied, true, false), (Validated, false, false), (Refused, false, false),
            (IncarnationChanged, false, true), (FencesUnenrolled, false, true), (OtherUnrecorded, false, false),
        ] {
            assert_eq!(is_applied(kind), applied);
            assert_eq!(prior_use_unknown(kind), unknown);
        }
    }
}
