//! Pure restore receipt identity, attempt staging, record validation and answer-floor decisions.
//!
//! `verification/verus/writer_pipeline_steps` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a stored receipt or given-up word names the requested database and retry digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_database && same_retry)))]
pub(super) fn receipt_identity_matches(same_database: bool, same_retry: bool) -> bool {
    same_database && same_retry
}

/// Whether a fenced private restore segment page holds exactly the single record at `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same_segment && same_lsn && record_count == 1),
))]
pub(super) fn committed_page_valid(same_segment: bool, same_lsn: bool, record_count: usize) -> bool {
    same_segment && same_lsn && record_count == 1
}

/// Whether a newly constructed restore attempt resumes an earlier reserved segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (has_claim && has_segment)))]
pub(super) fn starts_resumed(has_claim: bool, has_segment: bool) -> bool {
    has_claim && has_segment
}

/// Whether a private restore's scope matches the target database, pool and cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_database && same_pool && same_cell)))]
pub(super) fn private_scope_valid(same_database: bool, same_pool: bool, same_cell: bool) -> bool {
    same_database && same_pool && same_cell
}

/// Whether a decoded rewind record is masked and matches the parked root and previous restore marker.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (masking && same_through && same_root && same_previous),
))]
pub(super) fn rewind_record_valid(
    masking: bool, same_through: bool, same_root: bool, same_previous: bool,
) -> bool {
    masking && same_through && same_root && same_previous
}

/// Whether a decoded head-stamp record is an unmasked beacon carrying the expected marker.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!masking && is_beacon && marker_matches),
))]
pub(super) fn stamp_record_valid(masking: bool, is_beacon: bool, marker_matches: bool) -> bool {
    !masking && is_beacon && marker_matches
}

/// Whether a parked restore base has a Cold checkpoint whose segment must be settled before claiming.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (is_cold && has_checkpoint)))]
pub(super) fn base_needs_settle(is_cold: bool, has_checkpoint: bool) -> bool {
    is_cold && has_checkpoint
}

/// Whether an explicitly requested cut timestamp agrees with the cut's recorded time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match asked { Some(t) => recorded == Some(t), None => true },
))]
pub(super) fn cut_time_agrees(asked: Option<i64>, recorded: Option<i64>) -> bool {
    match asked {
        Some(t) => match recorded {
            Some(r) => r == t,
            None => false,
        },
        None => true,
    }
}

/// Whether a public head at `recorded_lsn` already shows a stamp committed at `stamp_at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (recorded_lsn >= stamp_at)))]
pub(super) fn head_shows_stamp(recorded_lsn: u64, stamp_at: u64) -> bool {
    recorded_lsn >= stamp_at
}

/// Whether an observed sealed head stands at an unwoken birth root matching `root_lsn`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (is_cold_birth && head_recorded == root_lsn && state_head == root_lsn),
))]
pub(super) fn unwoken_birth_matches(
    is_cold_birth: bool, head_recorded: u64, state_head: u64, root_lsn: u64,
) -> bool {
    is_cold_birth && head_recorded == root_lsn && state_head == root_lsn
}

/// Whether a restored lane's feed history stands at or above the keeper floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match after { Some(v) => v >= floor, None => true },
))]
pub(super) fn lane_history_kept(after: Option<u64>, floor: u64) -> bool {
    match after {
        Some(v) => v >= floor,
        None => true,
    }
}

/// Whether a parked restore has no pre-existing deadlines, no folded deadline rows, and no expiry indexes to stage.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (pre_roots_default && folded_empty && !has_expiry_indexes),
))]
pub(super) fn restore_deadlines_empty(
    pre_roots_default: bool, folded_empty: bool, has_expiry_indexes: bool,
) -> bool {
    pre_roots_default && folded_empty && !has_expiry_indexes
}

/// The floor below which answers are unreadable: the higher of the newest restore incarnation and raised history floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= restored && out >= raised && (out == restored || out == raised),
))]
pub(super) fn unreadable_answer_floor(restored: u64, raised: u64) -> u64 {
    if restored >= raised { restored } else { raised }
}

/// Whether `end_passed_answers` should search for a surviving cut to raise the answer floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (in_force != 0 && !readable_is_min)))]
pub(super) fn passed_answers_due(in_force: u64, readable_is_min: bool) -> bool {
    in_force != 0 && !readable_is_min
}

/// Whether the restore scope's successor epoch matches the exposing writer authority's epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (scope_successor == writer_epoch)))]
pub(super) fn restore_epoch_matches(scope_successor: u64, writer_epoch: u64) -> bool {
    scope_successor == writer_epoch
}

/// Whether an unscoped public head at `recorded_lsn` holds a restore marker at `marker_lsn`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (recorded_lsn >= marker_lsn)))]
pub(super) fn unscoped_head_shows_restore(recorded_lsn: u64, marker_lsn: u64) -> bool {
    recorded_lsn >= marker_lsn
}
