//! Pure Verus-verified row-deadline staging, automatic-expiry, and history-trim
//! decisions for `writer/src/pipeline/writer/row_deadlines.rs`.
//!
//! `verification/verus/w10_wte_steps` mounts this file and `rust/crates/writer` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether `DeadlineEdits::from_append` can skip decoding a frame entirely.
#[cfg_attr(verus_keep_ghost, verus_spec(skip =>
    ensures
        skip == (skip_decode && !interest_edits && auto_empty && removals_empty && registry_empty),
))]
pub fn can_skip_deadline_decode(
    skip_decode: bool,
    interest_edits: bool,
    auto_empty: bool,
    removals_empty: bool,
    registry_empty: bool,
) -> bool {
    skip_decode && !interest_edits && auto_empty && removals_empty && registry_empty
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

/// Whether `trim_row_deadline_history` stops immediately (zero floor or an ended head).
#[cfg_attr(verus_keep_ghost, verus_spec(stop =>
    ensures
        stop == (floor == 0 || is_end),
))]
pub fn trim_should_stop(floor: u64, is_end: bool) -> bool {
    floor == 0 || is_end
}

/// Whether a restore rewind must be staged against `roots` (non-empty roots or non-empty restored rows).
#[cfg_attr(verus_keep_ghost, verus_spec(apply =>
    ensures
        apply == (!roots_default || !folded_rows_empty),
))]
pub fn rewind_applicable(roots_default: bool, folded_rows_empty: bool) -> bool {
    !roots_default || !folded_rows_empty
}

/// Whether `DeadlineWriter::reserve` must refuse because armed timers lack a due reporter.
#[cfg_attr(verus_keep_ghost, verus_spec(refuse =>
    ensures
        refuse == (!has_reporter && !timers_empty),
))]
pub fn reserve_missing_reporter(has_reporter: bool, timers_empty: bool) -> bool {
    !has_reporter && !timers_empty
}

/// Whether `DeadlineBatch::from_writes` requires a deadline store for a frame's edits.
#[cfg_attr(verus_keep_ghost, verus_spec(needs =>
    ensures
        needs == (!edits_empty || !auto_entries_empty || has_interests),
))]
pub fn edits_require_deadline_store(edits_empty: bool, auto_entries_empty: bool, has_interests: bool) -> bool {
    !edits_empty || !auto_entries_empty || has_interests
}
