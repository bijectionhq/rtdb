//! Pure verified state-decision, version-window, and snapshot-validation steps for `history/text_epochs.rs`.
//!
//! Covers inherited erase prefix bounds, restore-cap rewinding, validation bounds,
//! floor-based correction compaction, sample-correction admission, checkpoint currency,
//! mask admission, unbacked note classification, and snapshot schema revision/legacy guards.
//!
//! `verification/verus/w11_fccfv_steps` mounts this file and `rust/crates/fold-persisted` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether an inherited erase mark's version lies at or below the reflected issuer prefix `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (mark_version <= through),
))]
pub fn mark_within_prefix(mark_version: u64, through: u64) -> bool {
    mark_version <= through
}

/// Whether an owed correction or settled sample at `version` survives a rewind to `cap`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (version <= cap),
))]
pub fn keep_rewound_version(version: u64, cap: u64) -> bool {
    version <= cap
}

/// Whether an owed decision or settled sample version exceeds the validated head `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (version > through),
))]
pub fn correction_exceeds_through(version: u64, through: u64) -> bool {
    version > through
}

/// Whether a history floor is non-zero and can compact settled/owed text erase corrections.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (floor != 0u64),
))]
pub fn compact_floor_active(floor: u64) -> bool {
    floor != 0
}

/// Whether a correction authored at `decision` lies at or below the history `floor`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (decision <= floor),
))]
pub fn correction_below_floor(decision: u64, floor: u64) -> bool {
    decision <= floor
}

/// Whether a sample's correction is strictly above `floor`, at or below `sample_pos`, and not yet settled.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (decision > floor && decision <= sample_pos && !already_settled),
))]
pub fn sample_correction_valid(
    decision: u64,
    floor: u64,
    sample_pos: u64,
    already_settled: bool,
) -> bool {
    decision > floor && decision <= sample_pos && !already_settled
}

/// Whether a text checkpoint's `through` version reaches the incarnation `marker` and matches visibility.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (epochs_through >= marker && vis_matches),
))]
pub fn checkpoint_is_current(epochs_through: u64, marker: u64, vis_matches: bool) -> bool {
    epochs_through >= marker && vis_matches
}

/// Whether text statistics are admitted under ancestor masks (no inherited erase or already reflected).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!inherits_erase || inherited_through),
))]
pub fn admits_text_stats(inherits_erase: bool, inherited_through: bool) -> bool {
    !inherits_erase || inherited_through
}

/// Whether a place image is marked unbacked (lacks live source history and is not a shared published history).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!has_live_sources && !is_history),
))]
pub fn noted_is_unbacked(has_live_sources: bool, is_history: bool) -> bool {
    !has_live_sources && !is_history
}

/// Whether a decoded `TextEpochsSnapshot` carries the expected revision and no legacy absorbed partials.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (absorbed_empty && match revision {
            Some(r) => r == expected,
            None => false,
        }),
))]
pub fn snapshot_revision_valid(revision: Option<u32>, expected: u32, absorbed_empty: bool) -> bool {
    if !absorbed_empty {
        return false;
    }
    match revision {
        Some(r) => r == expected,
        None => false,
    }
}

/// Whether all five retired legacy fields on `TextEpochsSnapshot` are empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (places_empty && partitions_empty && expiry_empty && axes_empty && clocks_empty),
))]
pub fn legacy_snapshot_fields_empty(
    places_empty: bool,
    partitions_empty: bool,
    expiry_empty: bool,
    axes_empty: bool,
    clocks_empty: bool,
) -> bool {
    places_empty && partitions_empty && expiry_empty && axes_empty && clocks_empty
}

/// Whether both the owed and settled correction maps are empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (owed_empty && settled_empty),
))]
pub fn corrections_payload_empty(owed_empty: bool, settled_empty: bool) -> bool {
    owed_empty && settled_empty
}
