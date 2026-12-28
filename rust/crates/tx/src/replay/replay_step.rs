//! Pure verified decision steps for `replay.rs`.
//!
//! Covers replay error resume eligibility, deferred batch encoding, staged binding renewal,
//! schema/fence/custody admission gates, publication folding/reuse, census transition dispatch,
//! staged-group adoption prechecks, and standalone control-frame validation.
//!
//! `verification/verus/fold_tx_engine_steps` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a failed replay carries a seeded state that a later replay can resume from.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> !records_empty || has_root,
))]
pub fn resume_state_seeded(records_empty: bool, has_root: bool) -> bool {
    !records_empty || has_root
}

/// Whether a retained `RootCovered` observation lies at or above the log `floor` and belongs in `RootHistory`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> publication >= floor,
))]
pub fn root_covered_at_or_above_floor(publication: u64, floor: u64) -> bool {
    publication >= floor
}

/// Whether a published root releases log segments below it (blocked only when batch times stay live).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> !is_times_live,
))]
pub fn root_releases_log(is_times_live: bool) -> bool {
    !is_times_live
}

/// Whether `Committed::require_depth` agrees between fold metadata and the opened root.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> fold_depth == root_depth,
))]
pub fn fork_depth_matches(fold_depth: u32, root_depth: u32) -> bool {
    fold_depth == root_depth
}

/// A record of at most one MiB leaves room for framing within one append.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> bytes <= 1_048_576,
))]
pub(super) fn small_record(bytes: usize) -> bool {
    bytes <= 1024 * 1024
}

/// Keep the exact prefix size only while it can still avoid full measurement.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if prefix + section <= 1_048_576 {
        Some((prefix + section) as usize)
    } else { None },
))]
pub(super) fn extend_small_record(prefix: usize, section: usize) -> Option<usize> {
    let Some(total) = prefix.checked_add(section) else { return None; };
    if small_record(total) { Some(total) } else { None }
}

/// Only a batch eligible for deferred encoding has a size estimate here.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match eligible_bytes {
        Some(bytes) => bytes <= 1_048_576,
        None => false,
    },
))]
pub(super) fn defer_record(eligible_bytes: Option<usize>) -> bool {
    match eligible_bytes {
        Some(bytes) => small_record(bytes),
        None => false,
    }
}

/// Whether settling erased staging preserves the receipt and renews the section binding.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> receipt_preserved && entry_matches,
))]
pub fn renews_staged_binding(receipt_preserved: bool, entry_matches: bool) -> bool {
    receipt_preserved && entry_matches
}

/// Validates a standalone `FencesEnrolled` Home frame against the entry's writer epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> is_beacon && section_count == 1 && enrolled_epoch == entry_epoch,
))]
pub fn fence_enrollment_valid(
    is_beacon: bool,
    section_count: usize,
    enrolled_epoch: u64,
    entry_epoch: u64,
) -> bool {
    is_beacon && section_count == 1 && enrolled_epoch == entry_epoch
}

/// Whether a frame carrying `CustodyEdep` admits that schema in `CheckedEntry::next_admissions`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> has_edep && (has_app_batch || has_restored || has_edep_restore),
))]
pub fn custody_edep_admits(
    has_edep: bool,
    has_app_batch: bool,
    has_restored: bool,
    has_edep_restore: bool,
) -> bool {
    has_edep && (has_app_batch || has_restored || has_edep_restore)
}

/// Whether a `RootPublish` is already folded into the opened root state.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> rooted_catalog || (opened_before_publish && matches_own_root),
))]
pub fn publication_already_folded(
    rooted_catalog: bool,
    opened_before_publish: bool,
    matches_own_root: bool,
) -> bool {
    rooted_catalog || (opened_before_publish && matches_own_root)
}

/// Whether a `RootPublish` conflicts with the facts of an already-folded root.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (opened_before_publish || rooted_catalog) && matches_own_root && publish_differs,
))]
pub fn publication_conflicts_existing(
    opened_before_publish: bool,
    rooted_catalog: bool,
    matches_own_root: bool,
    publish_differs: bool,
) -> bool {
    (opened_before_publish || rooted_catalog) && matches_own_root && publish_differs
}

/// Whether the newest published root still covers both catalog pages and head metadata.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> has_root_publishes && !has_pending_cut && !catalog_dirty && !has_uncheckpointed_meta,
))]
pub fn names_newest_root_state(
    has_root_publishes: bool,
    has_pending_cut: bool,
    catalog_dirty: bool,
    has_uncheckpointed_meta: bool,
) -> bool {
    has_root_publishes && !has_pending_cut && !catalog_dirty && !has_uncheckpointed_meta
}

/// Whether `Committed::publication_at` can reuse the installed catalog publication at `requested_through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> root_through == requested_through && !catalog_dirty,
))]
pub fn publication_reusable_at(
    root_through: u64,
    requested_through: u64,
    catalog_dirty: bool,
) -> bool {
    root_through == requested_through && !catalog_dirty
}

/// Whether a retained log entry carries non-upkeep work (`Committed::holds_work_from`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> !is_beacon || (!sections_empty && !is_flush_work),
))]
pub fn holds_non_upkeep_work(is_beacon: bool, sections_empty: bool, is_flush_work: bool) -> bool {
    !is_beacon || (!sections_empty && !is_flush_work)
}

/// Whether an opening at log floor 1 with no root and no fork fixes an ordinary zero-offset genesis stream.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> floor_lsn == 1 && !has_root && !has_forked,
))]
pub fn zero_offset_genesis_fixed(floor_lsn: u64, has_root: bool, has_forked: bool) -> bool {
    floor_lsn == 1 && !has_root && !has_forked
}

/// Whether `ForkMaterialized` may localize inherited fork pages in `make_resident`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> edge_settled && caps_settled,
))]
pub fn fork_materialization_ready(edge_settled: bool, caps_settled: bool) -> bool {
    edge_settled && caps_settled
}

/// Classification of the census control transition carried by an entry in `prepare_census`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CensusTransitionKind {
    Birth,
    None,
    Restore,
    LineageMask,
    Invalid,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Birth <==> !has_restore && !has_mask && has_fork_deferred,
        out is None <==> !has_restore && !has_mask && !has_fork_deferred && !has_snapshot,
        out is Restore <==> has_restore && !has_mask,
        out is LineageMask <==> !has_restore && has_mask && !has_tx_batch,
        out is Invalid <==>
            !(!has_restore && !has_mask && has_fork_deferred)
            && !(!has_restore && !has_mask && !has_fork_deferred && !has_snapshot)
            && !(has_restore && !has_mask)
            && !(!has_restore && has_mask && !has_tx_batch),
))]
pub fn census_transition_kind(
    has_restore: bool,
    has_mask: bool,
    has_fork_deferred: bool,
    has_snapshot: bool,
    has_tx_batch: bool,
) -> CensusTransitionKind {
    if !has_restore && !has_mask {
        if has_fork_deferred {
            CensusTransitionKind::Birth
        } else if !has_snapshot {
            CensusTransitionKind::None
        } else {
            CensusTransitionKind::Invalid
        }
    } else if has_restore && !has_mask {
        CensusTransitionKind::Restore
    } else if !has_restore && has_mask && !has_tx_batch {
        CensusTransitionKind::LineageMask
    } else {
        CensusTransitionKind::Invalid
    }
}

/// Time-ordering validation for a `Restored` marker against head time and predecessor census moment.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RestoreMarkerOrder {
    Valid,
    TimeNotAdvanced,
    MomentRegressed,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is TimeNotAdvanced <==> marker_micros <= head_time_micros,
        out is MomentRegressed <==> marker_micros > head_time_micros && marker_micros < census_moment_micros,
        out is Valid <==> marker_micros > head_time_micros && marker_micros >= census_moment_micros,
))]
pub fn restore_marker_order(
    marker_micros: i64,
    head_time_micros: i64,
    census_moment_micros: i64,
) -> RestoreMarkerOrder {
    if marker_micros <= head_time_micros {
        RestoreMarkerOrder::TimeNotAdvanced
    } else if marker_micros < census_moment_micros {
        RestoreMarkerOrder::MomentRegressed
    } else {
        RestoreMarkerOrder::Valid
    }
}

/// Without a root, the floor frame must first establish the stream by ordinary replay.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> ((!root && floor) || fork || !beacon),
))]
pub(super) fn staged_carrier(root: bool, floor: bool, fork: bool, beacon: bool) -> bool {
    (root || !floor) && !fork && beacon
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!base || !same_stream || !aligned || rooted),
))]
pub(super) fn staged_coordinates(base: bool, same_stream: bool, aligned: bool, rooted: bool) -> bool {
    base && same_stream && aligned && !rooted
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (boundary || !same_staging),
))]
pub(super) fn staged_boundary(boundary: bool, same_staging: bool) -> bool {
    !boundary && same_staging
}

/// Precheck before adopting a group of staged frames on the fast path.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> !has_prepared_census && stream_fixed && !multi_with_erase,
))]
pub fn staged_group_precheck(
    has_prepared_census: bool,
    stream_fixed: bool,
    multi_with_erase: bool,
) -> bool {
    !has_prepared_census && stream_fixed && !multi_with_erase
}

/// Validates a staging root settlement edit during staged-group fast-path adoption.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> !has_decision_time && predecessor_matches && root_changed,
))]
pub fn staged_settlement_valid(
    has_decision_time: bool,
    predecessor_matches: bool,
    root_changed: bool,
) -> bool {
    !has_decision_time && predecessor_matches && root_changed
}

/// Validates that a `RootPublish` or `RootCovered` observation stands alone on a `Beacon` frame.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> is_beacon && section_count == 1,
))]
pub fn standalone_root_observation_valid(is_beacon: bool, section_count: usize) -> bool {
    is_beacon && section_count == 1
}

/// Validates an `EdepHeadRestore` stamped restore beacon against its frame version.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> is_beacon && marker_cut < frame_version,
))]
pub fn edep_head_restore_valid(is_beacon: bool, marker_cut: u64, frame_version: u64) -> bool {
    is_beacon && marker_cut < frame_version
}

/// Validates that `TextEraseCorrections` accompanies either a `TxBatch` or a `LineageMask`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> carries_tx_batch || carries_lineage_mask,
))]
pub fn text_erase_carrier_valid(carries_tx_batch: bool, carries_lineage_mask: bool) -> bool {
    carries_tx_batch || carries_lineage_mask
}

/// Validates base-stream frame coordinates (`Home` stream and ordinal 0).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> is_home_stream && ordinal == 0,
))]
pub fn base_entry_coordinates_valid(is_home_stream: bool, ordinal: u64) -> bool {
    is_home_stream && ordinal == 0
}

/// Whether an applied entry leaves metadata dirty outside the newest checkpoint.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> !rooted && (is_reservation || !all_keep_metadata),
))]
pub fn metadata_dirty_after_entry(
    rooted: bool,
    is_reservation: bool,
    all_keep_metadata: bool,
) -> bool {
    !rooted && (is_reservation || !all_keep_metadata)
}
