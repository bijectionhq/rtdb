//! Pure verified state-decision steps for `head.rs`.
//!
//! Covers cold-archive replacement/successor admission, successor-scope reuse,
//! restore emptiness preconditions, census snapshot consistency gates,
//! write-candidate disjunction, tail-sketch marking, batch-history clearing,
//! cold metadata dispatch, and restore-line checks for held readers.
//!
//! `verification/verus/w8_ffc_steps` mounts this file and `rust/crates/fold-persisted` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a cold-archive replacement passes manifest-uniqueness and restore-ordering prechecks.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!manifest_reused && !predates_restore),
))]
pub fn cold_archive_precheck_valid(manifest_reused: bool, predates_restore: bool) -> bool {
    !manifest_reused && !predates_restore
}

/// Admission verdict for a cold-manifest successor publication.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ColdSuccessorVerdict {
    Admit,
    MissingPredecessor,
    PredatesRestore,
}

/// Validates a cold-manifest successor against the head's archive and restore frontier.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is MissingPredecessor <==> !holds_summary,
        out is PredatesRestore <==> (holds_summary && predates_restore),
        out is Admit <==> (holds_summary && !predates_restore),
))]
pub fn cold_successor_verdict(holds_summary: bool, predates_restore: bool) -> ColdSuccessorVerdict {
    if !holds_summary {
        ColdSuccessorVerdict::MissingPredecessor
    } else if predates_restore {
        ColdSuccessorVerdict::PredatesRestore
    } else {
        ColdSuccessorVerdict::Admit
    }
}

/// Whether the archive already holds the published successor in place of its predecessor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_successor && !has_predecessor),
))]
pub fn holds_cold_successor_state(has_successor: bool, has_predecessor: bool) -> bool {
    has_successor && !has_predecessor
}

/// Whether `HeadState::following` can reuse the current head without rebuilding its view.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_ptr || (prior_none_apply && next_none_apply)),
))]
pub fn reuse_successors(same_ptr: bool, prior_none_apply: bool, next_none_apply: bool) -> bool {
    same_ptr || (prior_none_apply && next_none_apply)
}

/// Whether a head's live index is empty as required before folding an in-place restore.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (live_rows == 0u64),
))]
pub fn restore_live_empty(live_rows: u64) -> bool {
    live_rows == 0
}

/// Whether the head's own erasure log has an erase strictly above `position`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (own_last_erase > position),
))]
pub fn has_own_erase_above(own_last_erase: u64, position: u64) -> bool {
    own_last_erase > position
}

/// Whether a persisted birth census agrees with the deferred cut and moment time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_deferred && time_matches && moment_matches),
))]
pub fn birth_census_matches(
    has_deferred: bool,
    time_matches: bool,
    moment_matches: bool,
) -> bool {
    has_deferred && time_matches && moment_matches
}

/// Whether the totals of an answer name every table that its census counts.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> named == counted,
))]
pub fn names_every_table(named: usize, counted: usize) -> bool {
    named == counted
}

/// Whether a persisted lineage-mask census agrees with the cut time and a non-regressing moment time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (time_matches && census_moment >= before_moment),
))]
pub fn lineage_mask_census_matches(
    time_matches: bool,
    census_moment: i64,
    before_moment: i64,
) -> bool {
    time_matches && census_moment >= before_moment
}

/// Disjunction over live, flushed, and overlay write indicators for `may_have_written_since`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (live_newer || catalog_newer || has_overlay),
))]
pub fn may_have_written_since_any(
    live_newer: bool,
    catalog_newer: bool,
    has_overlay: bool,
) -> bool {
    live_newer || catalog_newer || has_overlay
}

/// Whether a publish event clears the live index's batch-time history.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!has_tail && is_batches_table),
))]
pub fn publish_clears_batch_history(has_tail: bool, is_batches_table: bool) -> bool {
    !has_tail && is_batches_table
}

/// Metadata update triggered by a folded catalog publish record.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ColdMetaUpdate {
    Replacement,
    Successor,
    Unchanged,
}

/// Selects the metadata transition for a catalog event's optional cold archive record.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Replacement <==> has_replacement,
        out is Successor <==> (!has_replacement && has_successor),
        out is Unchanged <==> (!has_replacement && !has_successor),
))]
pub fn cold_meta_update(has_replacement: bool, has_successor: bool) -> ColdMetaUpdate {
    if has_replacement {
        ColdMetaUpdate::Replacement
    } else if has_successor {
        ColdMetaUpdate::Successor
    } else {
        ColdMetaUpdate::Unchanged
    }
}

/// Whether attaching cold archives onto a snapshot is a no-op because both sides are empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (meta_empty && snapshot_empty),
))]
pub fn cold_archives_already_empty(meta_empty: bool, snapshot_empty: bool) -> bool {
    meta_empty && snapshot_empty
}

/// Whether an erase took effect on this history above `position` (own or reflected lineage).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (own_last_erase > position || reflects_lineage),
))]
pub fn reflects_any_erase_above(
    own_last_erase: u64,
    position: u64,
    reflects_lineage: bool,
) -> bool {
    own_last_erase > position || reflects_lineage
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Compaction { Advance, InspectSeries, Keep }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Advance <==> raised,
    out is InspectSeries <==> !raised && requested,
    out is Keep <==> !raised && !requested,
))]
pub(super) fn compaction_plan(raised: bool, requested: bool) -> Compaction {
    if raised { Compaction::Advance }
    else if requested { Compaction::InspectSeries }
    else { Compaction::Keep }
}
