//! Pure Verus-verified row-deadline staging, reaction-cursor, automatic-expiry, and history-trim
//! decisions for `writer/src/pipeline/writer/row_deadlines.rs`.
//!
//! `verification/verus/w10_wte_steps` mounts this file and `rust/crates/writer` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether `DeadlineEdits::from_append` can skip decoding a frame entirely.
#[cfg_attr(verus_keep_ghost, verus_spec(skip =>
    ensures
        skip == (skip_decode && !reaction_edits && auto_empty && removals_empty && registry_empty),
))]
pub fn can_skip_deadline_decode(
    skip_decode: bool,
    reaction_edits: bool,
    auto_empty: bool,
    removals_empty: bool,
    registry_empty: bool,
) -> bool {
    skip_decode && !reaction_edits && auto_empty && removals_empty && registry_empty
}

/// Whether a control record's `Restored` section matches its attached rewind payload when a deadline index exists.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (!has_index || restores == has_rewind),
))]
pub fn control_restore_consistent(has_index: bool, restores: bool, has_rewind: bool) -> bool {
    !has_index || restores == has_rewind
}

/// Whether a non-application control record constructs a `DeadlineEdits` carrying rewind or head removals.
#[cfg_attr(verus_keep_ghost, verus_spec(needed =>
    ensures
        needed == (has_rewind || !head_removals_empty),
))]
pub fn control_edits_needed(has_rewind: bool, head_removals_empty: bool) -> bool {
    has_rewind || !head_removals_empty
}

/// Whether `AutomaticExpiryEdits` carries neither table removals nor deadline entries.
#[cfg_attr(verus_keep_ghost, verus_spec(empty =>
    ensures
        empty == (removals_empty && entries_empty),
))]
pub fn automatic_expiry_is_empty(removals_empty: bool, entries_empty: bool) -> bool {
    removals_empty && entries_empty
}

/// Whether staging automatic-expiry edits must initialize coverage at the restore marker.
#[cfg_attr(verus_keep_ghost, verus_spec(needs =>
    ensures
        needs == (has_armed && !has_coverage),
))]
pub fn needs_automatic_expiry_coverage(has_armed: bool, has_coverage: bool) -> bool {
    has_armed && !has_coverage
}

/// Whether `trim_row_deadline_history` stops immediately (zero floor or terminal `Head::End`).
#[cfg_attr(verus_keep_ghost, verus_spec(stop =>
    ensures
        stop == (floor == 0 || is_end),
))]
pub fn trim_should_stop(floor: u64, is_end: bool) -> bool {
    floor == 0 || is_end
}

/// Whether `OwnerLaneEdit::require_cursor` must enforce the retained-version check on `through_version`.
#[cfg_attr(verus_keep_ghost, verus_spec(check =>
    ensures
        check == (!has_lost || lost_through < through_version),
))]
pub fn lane_cursor_needs_retained_check(
    has_lost: bool,
    lost_through: u64,
    through_version: u64,
) -> bool {
    !has_lost || lost_through < through_version
}

/// Whether a restore rewind must be staged against `roots` (non-empty roots or non-empty restored rows).
#[cfg_attr(verus_keep_ghost, verus_spec(apply =>
    ensures
        apply == (!roots_default || !folded_rows_empty),
))]
pub fn rewind_applicable(roots_default: bool, folded_rows_empty: bool) -> bool {
    !roots_default || !folded_rows_empty
}

/// Whether `DeadlineWriter::reserve` must refuse because armed timers or conversions lack a due reporter.
#[cfg_attr(verus_keep_ghost, verus_spec(refuse =>
    ensures
        refuse == (!has_reporter && (!timers_empty || !conversions_empty)),
))]
pub fn reserve_missing_reporter(
    has_reporter: bool,
    timers_empty: bool,
    conversions_empty: bool,
) -> bool {
    !has_reporter && (!timers_empty || !conversions_empty)
}

/// Whether a looked-up reaction layout's generation lies at or before the read head version `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid == (generation <= at),
))]
pub fn reaction_layout_valid(generation: u64, at: u64) -> bool {
    generation <= at
}

/// Whether the observed head's writer epoch still matches the caller's append authority epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(matches =>
    ensures
        matches == (observed_epoch == authority_epoch),
))]
pub fn head_epoch_matches(observed_epoch: u64, authority_epoch: u64) -> bool {
    observed_epoch == authority_epoch
}

/// Whether keyed reaction custody is admitted (never-placed database with `RowAddresses` admitted).
#[cfg_attr(verus_keep_ghost, verus_spec(admitted =>
    ensures
        admitted == (!is_placed && has_row_addresses_schema),
))]
pub fn keyed_custody_admitted(is_placed: bool, has_row_addresses_schema: bool) -> bool {
    !is_placed && has_row_addresses_schema
}

/// Whether `DeadlineBatch::from_writes` requires a deadline store for a frame's edits.
#[cfg_attr(verus_keep_ghost, verus_spec(needs =>
    ensures
        needs == (!edits_empty || !auto_entries_empty || has_reactions || has_keyed || !lanes_empty),
))]
pub fn edits_require_deadline_store(
    edits_empty: bool,
    auto_entries_empty: bool,
    has_reactions: bool,
    has_keyed: bool,
    lanes_empty: bool,
) -> bool {
    !edits_empty || !auto_entries_empty || has_reactions || has_keyed || !lanes_empty
}
